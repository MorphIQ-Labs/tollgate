# Usage ingestion and database guards

`UsageSink::ingest` classifies each input as accepted, duplicate or rejected.
`UsageSink::ingest_deferring`, which the usage writer calls, may instead
[defer an account](#a-row-another-session-holds), whose events are then none of
the three.
Only accepted events affect billing, lease usage and credential activity.
Duplicate detection precedes payload validation, including when a replay changes
its units or funding source. A rejected input does not claim its request ID;
a corrected event with that ID can still be accepted.

MemoryStore's unit domain is `0..=u64::MAX`. PostgreSQL uses nonnegative
`BIGINT`, `0..=i64::MAX`. Both admit zero-unit events. PostgreSQL rejects an
individual event outside its domain while retaining valid neighbors. Memory's
larger range remains supported; moving workloads between backends requires
values that fit the destination's existing domain.

A batch of individually representable events can still overflow an aggregate
or a monotonic accounting counter. Both backends then return
`IngestError::Refused` and apply none of the batch, including request IDs and
credential activity. This is terminal for the unchanged batch: the usage writer
accounts for undelivered events through its existing loss reporting instead of
retrying forever. Operational errors and stored corruption remain retryable;
corruption needs explicit repair before retries can succeed. A lease whose
recorded consumption cannot fit its grant is stored corruption: neither backend
answers it by rejecting the event.

The request path, wire DTOs and accepted-event ledger equations are unchanged.
PostgreSQL's oversized-event outcome changes from a failed batch to an individual
rejection. Its accounting-overflow outcome becomes a permanent refusal.
MemoryStore's leased-usage overflow becomes a refusal instead of a panic.

## When a batch is given up

A batch the usage writer discards is counted in `WriterStats::lost`, and its
charges are never billed. The writer does so only when the sink refused it, or
at shutdown after three attempts or at `shutdown_drain_deadline`. A call that
exceeds `ingest_timeout` counts as one attempt.

The writer only holds events in memory. While a fault lasts nothing is
discarded, but a shutdown counts what is still undelivered as lost after its
attempts, and a crash loses it. Usage that arrives after its lease was released
or reclaimed is still billed against what that settlement recorded as loss.

Over HTTP, only a client error with one of these problem codes is a refusal:
`batch-too-large`, `invalid-json` or `usage-refused`. Everything else is
retried, including a `404` or `405` with no body, a proxy's error page and any
unlisted code. A fault on the ingest route alone, such as an ingress rule or a
server mid-rollout, is therefore retried: the writer warns that the sink is
failing, with the status as its `cause`, its queue fills, and requests are shed
with `AccountingBackpressure` until the route works again. No restart is needed.
A fault that also reaches lease acquisition, such as a wrong base path, denies
requests sooner, once the held lease is spent or expires. A server older than a
code answers with something unlisted, which is retried.

## A row another session holds

PostgreSQL ingest locks the batch's lease and account rows. When another session
holds one, ingest waits at most two seconds for it, or less under a shorter
configured `lock_timeout` or `statement_timeout`. What follows depends on the
call. Nothing is recorded twice and no event is dropped in either case.

| Call | After the wait runs out |
| --- | --- |
| `ingest` | The whole batch is rolled back and `IngestError::Unavailable` returned. A warning with `operation=ingest` and `held` names the batch's accounts held at that moment; over HTTP the caller receives the ordinary unavailable response. |
| `ingest_deferring` | A second transaction records the events of every account whose rows can be locked at once, and defers the others. A warning with `operation=ingest`, `held_accounts` and `account_ids` names the deferred accounts. |

An account is deferred when its account row, a lease the batch names for it, or
a credential or activity row its events name for it is held. A wait that
deferral cannot avoid, behind an uncommitted event with the same request id or
behind a table lock, fails either call with nothing recorded.

### What the usage writer does

The writer keeps the deferred events beside its queue, puts the account's later
events with them, and goes on billing every other account. A second call, running
beside the first, retries one held account at a time through `ingest`, which
queues for the row, every `retry_backoff` until it is recorded. Nothing needs to
be restarted once the row is free.

- `WriterHealth::deferred` and `deferred_accounts` show what is held. A warning
  with `account` marks an account becoming held, and an information event with
  `held_ms` that nothing of it is held any longer, recorded or counted lost.
- Held events stay in memory only, like queued ones, and are bounded at
  `queue_capacity`. At the bound the writer warns with `deferred` and `limit`
  and stops draining: the queue fills and requests of every account are shed
  with `AccountingBackpressure`, charged nothing. A row held for long enough
  under traffic therefore still ends in backpressure.
- At shutdown each held account gets three more attempts within
  `shutdown_drain_deadline`; what is not recorded is counted in
  `WriterStats::lost`.
- `ingest_timeout` must exceed the sink's wait, which for PostgreSQL is up to
  two waits of two seconds, and so must the HTTP client's request timeout.
  Below that the writer abandons the call before the deferral is answered, and
  retries the whole batch.

A warning that persists means a session is keeping the row: find it in
`pg_stat_activity` with `pg_blocking_pids`, and end it if it is not doing
legitimate work.

### Mixed versions

Deferral is asked for by the client. Upgrading either side first is safe, and
billing continues unchanged until both are upgraded.

| Client | Server | Behaviour |
| --- | --- | --- |
| Earlier | Current | The request does not ask; the batch is applied whole or refused whole. |
| Current | Earlier | The server ignores the request; the batch is applied whole or refused whole. |
| Current | Current | Held accounts are deferred. |

While both server releases serve the same clients, a retry may reach either:
retries use the all-or-nothing call, which both implement.

## Migration and rollout

0015 installs checks for nonnegative `tollgate_usage_events.units` and positive
fences in usage events, leases and the account's `next_fence` counter. Overage
retains a null lease and fence; the existing all-or-nothing capability check
still applies. All legitimate prior writers already use positive fences.

0015 uses `NOT VALID` to install guards without scanning usage history under an
exclusive lock. It still needs brief exclusive locks for the catalogue changes;
plan deployment around long-running transactions that could delay them. 0016
validates the guards in a separate transaction with `SHARE UPDATE EXCLUSIVE`,
which permits ordinary row reads and writes during the scan. Validation time and
I/O scale with existing table contents. These lock modes follow
[PostgreSQL's constraint validation rules](https://www.postgresql.org/docs/16/sql-altertable.html).

Before deployment, inspect existing data without changing it:

```sql
SELECT request_id, units, fencing_token FROM tollgate_usage_events
WHERE units < 0 OR fencing_token <= 0;
SELECT lease_id, fencing_token FROM tollgate_leases WHERE fencing_token <= 0;
SELECT account_id, next_fence FROM tollgate_accounts WHERE next_fence <= 0;
```

Prepare migration-aware deployment and rollback binaries with both unchanged
migration files. `PostgresStore::connect` runs SQLx migration validation before
serving. A binary whose embedded catalogue ends at 0014 refuses a cold start
after 0015 is applied. Already-running old binaries retain compatible SQL write
shapes, but keep the old batch-failure behavior until upgraded. Prevent old
binaries from restarting or scaling out during the transition.

If 0016 finds invalid history, startup fails and 0015 remains committed. Its
guards continue checking new writes; the invalid historical rows are preserved.
Reconcile affected rows from authoritative usage and lease evidence, preserving
the audit trail, then rerun startup to validate. Do not clamp negative units,
invent replacement fences, drop guards or delete migration history to make
startup pass. In particular, repairing a counter requires establishing the
account's allocation sequence, not merely replacing zero with one.

Rollback retains the schema and migration history and uses a rollback build
that knows both migrations. An unmodified older binary is not a cold-rollback
artifact. Any later schema change requires a new forward migration.

## Evidence

The mirrored store suites test mixed-batch classification, duplicate precedence,
zero and maximum representable units, and atomic refusal in both event orders.
PostgreSQL cases additionally exercise out-of-range inputs, negative and zero
stored fences, and schema write rejection. Isolated-schema migration tests
upgrade populated 0014 tables, preserve leased/overage rows, reject an old startup
catalogue, and exercise validation failure followed by evidence-based fixture
repair without removing migration history.

The natural-number conservation proofs in `formal/lean/Tollgate/Conservation.lean`
continue to describe accepted transitions. These changes do not add a ledger
term or change those equations. The finite-width limits, rejection partition and
transaction rollback are implementation obligations covered by these tests and
the mutation gate; the exact model does not prove SQL locking or overflow behavior.

## Credit accounting schema (0021-0024)

A [compensating credit](USAGE_CREDITS.md) returns the units of one committed
charge. These migrations and the readers of them ship first, in a release that
records no credit; the operation that writes follows in a later release.

| Migration | Adds |
| --- | --- |
| 0021 | `tollgate_accounts.restored` and `overage_forgiven`, bounded by the usage they offset |
| 0022 | `tollgate_leases.restored` and `restored_topup`, with guards installed `NOT VALID` |
| 0023 | validation of the lease guards |
| 0024 | `tollgate_usage_credits`, one row per credited event |

Every column defaults to zero and no existing figure changes. 0021 and 0022 take
brief exclusive locks; 0021 validates against the account table, which holds one
row per account. 0023 scans lease history under `SHARE UPDATE EXCLUSIVE`, so
its time scales with that table. 0024's foreign key briefly takes `SHARE ROW
EXCLUSIVE` on `tollgate_usage_events`, delaying ingest while it does. Plan
deployment around long-running transactions that could delay any of them.

### Rollout

While no credit is recorded, servers on this release and on the previous one
read the same ledger and may run together. A server already running keeps
working after the migrations, but a binary whose embedded catalogue ends at 0020
refuses a cold start against them, so prepare rollback binaries that carry
0021-0024.

Upgrade every instance to this release before deploying a release that records
credits. An older server does not read `restored`: after the first credit it
reports a conservation violation for that account and can fail to grant it a
lease. **Never roll back past this release once a credit has been recorded.**

### Recovery

Each migration is one transaction. If 0023 finds a lease whose credit counters
its recorded usage cannot support, startup fails with 0022 committed and its
guards still checking new writes; reconcile the row from usage evidence and
retry. To remove the schema, provided no credit has ever been recorded (verify
first, because dropping these destroys billing evidence):

```sql
SELECT count(*) FROM tollgate_usage_credits;
SELECT count(*) FROM tollgate_accounts WHERE restored <> 0 OR overage_forgiven <> 0;
DROP TABLE tollgate_usage_credits;
ALTER TABLE tollgate_leases DROP COLUMN restored, DROP COLUMN restored_topup;
ALTER TABLE tollgate_accounts DROP COLUMN restored, DROP COLUMN overage_forgiven;
DELETE FROM _sqlx_migrations WHERE version BETWEEN 21 AND 24;
```

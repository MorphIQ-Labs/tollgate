# Migrations

Forward-only, applied by `sqlx::migrate!("./migrations")` at
`PostgresStore::connect`, tracked in `_sqlx_migrations`.

## Starting several instances at once

Instances may start together. One takes sqlx's per-database advisory lock and
migrates; the others ask for it with `pg_try_advisory_lock` until it is free,
holding no snapshot meanwhile, then find nothing left to apply. Waiting inside
`pg_advisory_lock`, as sqlx's migrator does by itself, deadlocks against a
`CREATE INDEX CONCURRENTLY` run by the holder (INVARIANTS.md 42), so do not run
this catalogue through a migrator that takes the lock that way while another
instance may be migrating, and expect the `sqlx` command line to be subject to
the same deadlock when run beside a starting instance on a database that still
needs a `no-transaction` migration.

A startup waiting its turn logs `waiting for another session to finish
migrating this database` with the advisory key, which finds the holder:

```sql
SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted
  AND ((classid::bigint << 32) | objid::bigint) = <advisory_key>;
```

A session `lock_timeout` or `statement_timeout` ends the wait with a startup
error naming the setting; with neither, the startup waits as long as the holder
keeps the lock.

## An applied migration is immutable, comments included

sqlx checksums each file. Change one byte of a migration some deployment has
already run and that deployment stops starting:

```
migrate: migration 5 was previously applied but has been modified
```

That is the intended behaviour, not an obstacle to work around: startup fails
closed on any divergence between this directory and the recorded history, which
is what `postgres_startup_never_ignores_an_unknown_applied_migration` and
`older_migration_catalogues_refuse_restart_without_erasing_history` exist to
enforce. Never edit an applied file, and never delete rows from
`_sqlx_migrations` to make one apply again.

The consequence worth stating: **a comment in an applied migration is frozen at
whatever was believed when it was written.** Some of them have since turned out
to be wrong. Correct them here rather than in place.

## Corrections to historical migration comments

### 0005 — "The sweep path was already fine"

`0005_leases_account_active_index.sql` says:

> The sweep path was already fine — `tollgate_leases_expiry` covers it.

It covered the `WHERE`. It did not cover the `ORDER BY`, and that is what
decided the plan. Until GL-65 the expiry sweep ordered by `(account_id,
lease_id)`, which no index answers, so PostgreSQL read and sorted every expired
row to return one bounded page — the `LIMIT` could not stop an index walk, and a
drain's read work was quadratic in the backlog it existed to clear. The index
named in that sentence was right all along; the query was not.

Fixed in GL-65 by ordering the sweep on `(expires_at_floor_us,
expires_at_submicro_ns)` — the index's own columns — with
`the_expiry_sweep_stops_at_its_batch_instead_of_sorting_the_backlog` pinning the
plan. See `docs/DESIGN.md`, "The sweep's ORDER BY defeated its own index (GL-65)".

### 0032 — "re-issuing it as an operator records the hold"

`0032_budget_and_snapshot_authority.sql` says of a schedule or policy an
operator set on a provisioner's account before the migration:

> re-issuing it as an operator records the hold

For a schedule it does: every operator write records the operator as its
author, a repeat included. For a key policy it does not. An operator's
publication carries its own generation, and one at or below the stored
generation is a no-op that writes nothing, author included; republication of
the account's facts has usually raised the stored generation since, so
re-sending the audited request changes nothing. Publish the policy at a
generation above the stored one, and confirm the receipt's `published_by` is
`Operator`. `docs/CONTROL_PLANE_SECURITY.md` gives the procedure.

The paragraph's attribution is also incomplete: it credits every snapshot of a
provisioner's account's credential to the provisioner, including an `Elastic`
one, which only an operator can publish. `0033_elastic_snapshots_are_operators.sql`
re-attributes those to the operator and extends the insert trigger to read them
the same way.

### 0030 — compatibility and recovery

`0030_account_creators.sql` states neither, unlike the migrations after it.

**Compatibility.** Additive. A server from an earlier release neither reads nor
writes `created_by`: it checks only that *a* provisioner created an account, so
through it any provisioner identity reaches every provisioner-created account,
and the accounts it creates have no recorded creator and pass to the owner of
unattributed accounts. Per-identity isolation therefore holds only once every
server runs a release that has it; `docs/CONTROL_PLANE_SECURITY.md` gives the
rollout order that keeps the window from exposing one identity's accounts to
another.

**Recovery.** Reversible once no server that enforces ownership is running,
since those rely on the column:

```sql
ALTER TABLE tollgate_accounts
    DROP CONSTRAINT IF EXISTS tollgate_accounts_created_by_is_a_provisioner,
    DROP COLUMN IF EXISTS created_by;
DELETE FROM _sqlx_migrations WHERE version = 30;
```

Dropping it forgets which identity created each provisioned account; every one
becomes unattributed. Balances, statuses and usage are untouched.

# tollgate-store-postgres

The PostgreSQL backend of [Tollgate](https://github.com/MorphIQ-Labs/tollgate):
transactional fenced lease allocation, idempotent usage ingest, snapshot and
credential storage, and bounded expiry reclaim, implementing the
[`tollgate-store`](https://crates.io/crates/tollgate-store) traits.

It reproduces `MemoryStore`'s settlement rules exactly. A mirrored test suite,
matched to the in-memory backend's scenario by scenario, is the proof, and
repository checks keep the two suites driving one contract.

- **Concurrency** is row-level: `SELECT … FOR UPDATE` on the account row for
  acquisition, and on the lease row to serialise release, ingest, and reclaim.
- **Fencing tokens** come from a per-account counter, so allocation is
  strictly monotonic per account across any number of servers sharing the
  database.
- **Arithmetic** is checked in both directions: units are `BIGINT` with
  checked conversion, a caller's balance, allowance or snapshot generation
  beyond `i64::MAX` is permanently refused rather than wrapped, and schema
  constraints keep every unit column non-negative.
- **Usage ingest** is set-wise; **expiry reclaim** runs in bounded,
  set-wise `SKIP LOCKED` batches, oldest due first, in index order.
- **Held rows** do not park background work: reclaim settles the other accounts,
  waits a few seconds per call for held ones and names those it left, and ingest
  waits at most two seconds for a row, then either rolls the batch back as
  retryable or, for a caller that accepts it, records the other accounts'
  events and defers the held accounts'.
- **Budget rollover** crosses the free accounts of a bounded page set-wise,
  then queues for each held one within a few seconds per call, so an account in
  constant use is still crossed and one held for good is reported, not waited
  on.
- **Migrations** are embedded and run on connect. Instances starting together
  take turns, waiting without a snapshot so a concurrent index build cannot
  deadlock against them; see
  [`migrations/README.md`](https://github.com/MorphIQ-Labs/tollgate/blob/main/crates/tollgate-store-postgres/migrations/README.md).

The conservation equation holds on this backend as on every other, and a
reconciliation query checks it on a live database.

## Connecting

`PostgresStore::connect` takes a PostgreSQL URL, which
[sqlx](https://docs.rs/sqlx/0.9/sqlx/postgres/struct.PgConnectOptions.html)
reads together with the `PG*` environment variables and the password file.

- TLS is rustls with ring. `sslmode=verify-full` with `sslrootcert` requires
  TLS and authenticates the server. The default, `prefer`, does neither: it
  encrypts when the server offers TLS, to any certificate, and otherwise
  connects in plaintext. `require` encrypts without verifying.
- `sslrootcert` adds to the bundled Mozilla roots, so `verify-ca` also accepts a
  publicly issued certificate for any name.
- A non-loopback database under any mode but `verify-full` is connected to as
  configured and reported with a `tracing` warning.
- [Control-plane security](https://github.com/MorphIQ-Labs/tollgate/blob/main/docs/CONTROL_PLANE_SECURITY.md#postgresql-connections)
  lists each mode, the differences from libpq, and certificate rotation.
- If another dependency of the same build enables sqlx's native-TLS feature,
  sqlx uses that in place of rustls.
- `hostaddr` and `PGHOSTADDR` give the address to connect to without replacing
  the host name. `PGHOSTADDR` applies even when the URL names a host.
- A password or user name that SASLprep prohibits, such as one containing a
  control character, is refused under SCRAM authentication.
- Values given as `options[name]=value` are escaped for the server, so write
  them unescaped. A raw `options=` value is passed through.

## Rows another session holds

No write waits for a row another session holds for more than two seconds, or a
shorter `lock_timeout` or `statement_timeout` the connection sets. A write that
gives up changes nothing and fails with a storage error, which is safe to retry.
A long transaction run beside the store, such as a bulk correction, therefore
makes the writes that need its rows fail until it ends, and no others. The same
limit covers table locks, so a write fails rather than waits behind a schema
change. Reclaim
and ingest report which accounts were held; see
[usage accounting](https://github.com/MorphIQ-Labs/tollgate/blob/main/docs/USAGE_ACCOUNTING.md).
Reads and migrations follow the connection's own settings.

## Features

- `test-support`: destructive fixture reset and query-plan inspection, for
  tests. Not for production builds, and not covered by semantic versioning: it
  may change in any release.

## Documentation

[`docs/USAGE_ACCOUNTING.md`](https://github.com/MorphIQ-Labs/tollgate/blob/main/docs/USAGE_ACCOUNTING.md)
covers batch rejection semantics, PostgreSQL numeric limits, and
database-guard migration and recovery;
[`docs/LEASE_OWNERSHIP.md`](https://github.com/MorphIQ-Labs/tollgate/blob/main/docs/LEASE_OWNERSHIP.md)
covers grant retirement. The contract is
[`INVARIANTS.md`](https://github.com/MorphIQ-Labs/tollgate/blob/main/INVARIANTS.md).

## License

MIT OR Apache-2.0, at your option. Tollgate is a product of MorphIQ Labs, a
trade name of Prophetizo LLC.

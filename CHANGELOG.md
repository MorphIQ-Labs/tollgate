# Changelog

All notable Tollgate changes are recorded here. After each merge to `main`, the
release workflow's `prepare` job opens or refreshes a release pull request that
bumps the workspace version and writes the section below from the commit
subjects. When that pull request lands, its `tag` job cuts the `v{version}` tag
and the GitHub release from that section.

## [Unreleased]

## [0.42.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.41.1...v0.42.0) - 2026-12-26

### Added

- *(control)* [**breaking**] read account status and usage by verified principal and project credential owners

### Other

- add morphiqlabs.com homepage metadata and README links (#223)

## [0.41.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.41.0...v0.41.1) - 2026-12-17

### Other

- *(admission)* verify refusal outcomes throughout benchmark sampling (#221)

## [0.41.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.40.0...v0.41.0) - 2026-12-17

### Fixed

- *(limits)* [**breaking**] preserve fractional fleet refill through allocation and admission (#218)

## [0.40.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.39.0...v0.40.0) - 2026-12-16

### Added

- *(limits)* [**breaking**] share account rates and concurrency across the fleet (#216)

## [0.39.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.38.1...v0.39.0) - 2026-12-12

### Added

- *(control)* [**breaking**] let a provisioner change an account's limits to an approved template's (#205) (#206)

## [0.38.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.38.0...v0.38.1) - 2026-12-09

### Added

- *(tls)* move every TLS user to aws-lc-rs for post-quantum key exchange (#200)

### Fixed

- *(store)* an upgrade that resets the billing date funds the full allowance (#202)

## [0.38.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.37.0...v0.38.0) - 2026-12-09

### Fixed

- *(core)* [**breaking**] refuse rates governor cannot enforce; keep stored ones serving (#199)
- *(store)* never refuse an upgrade late in a billing cycle (#193)
- *(deps)* update dependencies; serde 1.0.229 was yanked (#196)

### Other

- *(store)* correct stale billing-cycle doc comments (#192)

## [0.37.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.36.2...v0.37.0) - 2026-12-08

### Added

- *(control)* [**breaking**] billing-cycle allowance periods a provisioner can start (#189)
- *(control)* [**breaking**] scope provisioners to their own accounts, grant listed classes, and hold operator settings (#187)

### Fixed

- *(deps)* bump serde_json to 1.0.157 for RUSTSEC-2026-0649 and -0650 (#190)

## [0.36.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.36.1...v0.36.2) - 2026-12-04

### Upgrading

- No API, wire, schema or configuration change. Upgrade in any order.
- **Faster credential verification on aarch64** (#176). `tollgate-auth` moves to `sha2` 0.11 and `hmac` 0.13, whose aarch64 SHA-256 hardware backend is on by default; 0.10 compiled it only with a feature the workspace never enabled. On an Apple M1 Pro the HMAC-SHA-256 digest went from 750 ns to 126 ns, the uncached credential check from 800 ns to 190 ns, and a cold session from 1,017 ns to 402 ns. The cached paths are unchanged (16 ns and 38 ns). x86-64 already had a hardware backend and was not measured. Stored credential digests, Google principals and pinned certificate fingerprints are unchanged: known-answer tests pin them against RFC 4231, FIPS 180-4 and `openssl`.
- **No more contention on the execution-capacity gate** (#166). A permit held a reference count shared by every thread of every account, and the shed counters were two shared lines. Eight threads through the gate went from 1.3 µs to about 150 ns a request, and eight threads shedding from 640 ns to 96 ns; one thread is within 2 ns of before. The exported shed totals and per-class counts are the same numbers.
- For maintainers: the pinned toolchain is Rust 1.100.1 (#181; the minimum supported Rust is still 1.94), and the performance baseline is re-recorded and enforced on the controlled host. The recording was taken on a busier host than the previous one, so its allowances are about 3.5% looser; the pull request for #176 has the figures.

### Other

- *(auth)* #176 move the credential step to the RustCrypto 0.11 line sqlx already builds (#185)
- *(admission)* #166 stop every permit and every shed contending on one shared line (#184)
- #181 move the pinned toolchain to Rust 1.100.1 (#182)

## [0.36.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.36.0...v0.36.1) - 2026-12-04

### Upgrading

- No API, wire, schema or configuration change. Upgrade in any order.
- A snapshot write that the generation order refuses, such as a source restating the generation an entry already holds, no longer counts as a use of that entry in the Moka snapshot map, so it no longer keeps a cold entry cached ahead of ones requests are asking for (#160). The request path is unchanged.
- Documentation now installs the crates with `cargo add` instead of a version pin, which had said `0.30` (#175). `AGENTS.md` now says to repeat the `Closes` keyword for every issue a pull request resolves, because GitHub closes only the first.
- For maintainers: the `tollgate-axum` first-publication bootstrap is gone (#178). Every crate publishes under the release workflow's own credential, so a crate name that does not yet exist on crates.io needs its first publication done by hand with a scoped token before this job can release it.
- No recorded performance baseline was enforced for this release.

### Fixed

- *(admission)* #160 a refused snapshot write is not a cache use (#174)

### Other

- *(release)* #178 remove the tollgate-axum first-publication bootstrap (#179)
- #175 small corrections found during v0.36.0 (#177)

## [0.36.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.35.2...v0.36.0) - 2026-12-03

### Upgrading

- Upgrade every server before any account limit is changed or any other writer is pointed at the new one. An older server bills a charge its holder marks as failed without crediting it, and does not know the account limits.
- **Accounts own their limits** (#162). The first start of this release adopts the newest snapshot's limits onto each account (migration 0025) and restamps every live snapshot once, which moves its generation up by one and logs a `differing` warning when an account's snapshots disagreed. A publication whose generation is not above the stored one is not applied, so publish above it after upgrading. Change an account's limits only through `POST /v1/admin/accounts/{account}/limits`; a snapshot carrying different limits is refused with `409 snapshot-account-limits-mismatch`.
- **Publishing requires an existing account** (#163): a publication for an unknown account is refused with `404 unknown-account`. A Google key outage no longer blocks snapshot reloads, and consolidation runs once per poll interval.
- **Failed charges are credited** (#140). A holder marks a charge failed with `Committed::mark_failed(FailureCode)`; the server credits it when it ingests the event, under the instance's own authority. Migrations 0026 and 0027 add the columns and their validation. Breaking for embedders: `UsageEvent.failure`, `IngestReport.failures`, `RecordedCharge.failure`, the new `WriterStats` fields, `UsageCredit.authority` now a `CreditAuthority` (operator tooling must decode `Instance`), and `UsageSink::ingest_from`.
- **Forfeited units can be restored** (#141). Two operator routes, `POST /v1/admin/accounts/{account}/leases/{lease_id}/restore-forfeited` and `POST /v1/admin/accounts/{account}/restore-forfeited`, return what a reclaimed lease left unaccounted. Migrations 0028 and 0029 (a table and a concurrent index). Breaking for implementors: `AdminStore::restore_forfeited` and `AdminState::Forfeit`. Nothing restores automatically.
- **No earlier release can be rolled back to** once this one has migrated the database: an older binary refuses a schema holding migrations it does not know. Roll back with a build that knows migrations 0025 to 0029.
- No recorded performance baseline was enforced for this release, and the request path is unchanged.

### Added

- *(store)* #141 restore the units a dead holder forfeited (#172)
- *(store)* [**breaking**] #140 credit a charge its holder reports as failed (#171)

### Fixed

- *(admission)* [**breaking**] #162 give account limits one writer and one order (#169)
- *(store)* [**breaking**] #163 require an account to publish, reload through a key outage, pace consolidation (#168)

### Other

- *(e2e)* publish above the restamped generation, and stop rolling back past migration 0025 (#173)

## [0.35.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.35.1...v0.35.2) - 2026-12-01

### Upgrading

- A usage batch is now discarded as refused only on a client error carrying `batch-too-large`, `invalid-json` or `usage-refused`. Any other failed ingest is retried. If an ingest route stays broken, the usage queue fills and requests are denied with `AccountingBackpressure` until it works again. Usage still queued at shutdown or in a crash is lost.
- During shutdown a timed-out ingest is retried within the drain deadline, and the usage sink warning now names the failure as `cause`.
- `BearerAuth` now accepts the `Bearer` scheme in any case and denies a request with more than one `Authorization` header.
- On PostgreSQL, a shorter configured `statement_timeout` now applies to queued rollovers, and rollover no longer waits without bound for a locked table.
- Leases are read for release only after an ordered quiescence check, and shutdown releases idle leases even while another is held.
- A pushed snapshot that needs a read can wait behind a read already in progress, up to `fetch_timeout`, and no longer delays other principals' revocations.
- Added `tollgate_core::LocalLease::quiesced`, `Quiesced` and `tollgate_store::wire::USAGE_BATCH_REFUSALS`. No wire, schema or configuration change.
- No recorded performance baseline was enforced for this release.

### Fixed

- #155 read leases for settlement through one proof, and hold nothing back (#167)
- #147 keep undelivered usage, bound every lock and read one credential (#153)

## [0.35.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.35.0...v0.35.1) - 2026-12-01

### Upgrading

- The usage writer now allocates all `queue_capacity` slots when it starts, so an oversized value costs that memory immediately. Size it for the backlog you intend to hold.
- Reserving and recording usage no longer take a lock, and a busy queue lane no longer delays billing in the others.
- The lockfile moves off the yanked `sha2` 0.11.2. There is no public API, wire, schema or configuration change.
- No recorded performance baseline was enforced for this release.

### Fixed

- *(client)* #142 serve every usage lane without locks, and finish partial releases (#145)

## [0.35.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.34.2...v0.35.0) - 2026-11-30

### Upgrading

- Deploy 0.34.0 or later to every server, and every process that opens the store directly, before deploying this release. It writes usage credits, which older releases cannot account for.
- Once a credit is recorded, never roll back older than 0.34.0. Rolling back to 0.34.x is safe.
- Breaking for Rust embedders: `AdminStore` gains `credit_usage` and `recorded_charge`, and `AdminState` gains a `Credits` variant.
- Two operator-only HTTP routes read a recorded charge and credit it, with new error codes. There is no database migration. See [crediting a committed charge](https://github.com/MorphIQ-Labs/tollgate/blob/v0.35.0/docs/USAGE_CREDITS.md).
- No recorded performance baseline was enforced for this release (#85).

### Added

- *(store)* [**breaking**] #98 credit a committed charge exactly once (#138)

## [0.34.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.34.1...v0.34.2) - 2026-11-29

### Upgrading

- A PostgreSQL write now waits at most two seconds for a row or table another session holds, or a shorter `lock_timeout` or `statement_timeout` the connection sets. It then changes nothing and fails with a retryable storage error, where it used to wait. This applies to administrative writes too, such as deposits and key, status and budget changes.
- Writes that need rows held by a long transaction run beside the store fail until it ends. So can writes made while a schema change, including a newer instance's migration, holds a table.
- Reads and migrations still follow the connection's own settings. There is no schema, wire or API change.

### Fixed

- *(store-postgres)* #130 bound every write's wait for a held row (#136)

## [0.34.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.34.0...v0.34.1) - 2026-11-29

### Upgrading

- An instance tracking all principals, with none yet tracked, now reports not ready until its source has answered an enumeration. A failed or timed-out first enumeration used to report ready. A source that cannot enumerate still counts as an answer.
- Usage naming a lease whose recorded consumption exceeds its grant now fails the ingest batch with a retryable error, in both backends. It used to be rejected, which lost the charge. The writer keeps retrying that batch until the lease record is repaired.
- Lowering an account's rate burst no longer leaves a principal with a heavier quote refused although the new burst holds its request.

### Fixed

- #121 hold readiness until enumeration, and close the assurance gaps (#114, #115) (#134)

## [0.34.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.33.0...v0.34.0) - 2026-11-28

### Upgrading

- The minimum Rust version of every published crate is now 1.94 (was 1.89).
- Forward PostgreSQL migrations 0021–0024 add four defaulted counters and an empty usage-credit table.
- Upgrade the control plane before instances.
- This release reads compensating credits and writes none. The release that writes them must follow a published and deployed 0.34.0.
- Ingest bounds its wait for a locked row. A usage writer then records the other accounts' events and retries the held account's; over HTTP this needs both sides on 0.34.0. `ingest_timeout` and the HTTP request timeout must exceed that wait.
- A writer holds at most `queue_capacity` deferred events. Past that it stops draining and the instance sheds every account without charge.
- No recorded performance baseline was enforced for this release (#85).

### Added

- *(postgres)* #100 TLS to PostgreSQL over rustls, with a warning for a non-loopback database that is not authenticated (#132)
- *(store)* [**breaking**] #98 reader support for compensating credits: `Conservation` gains `restored`, `AccountView` gains `overage_forgiven`, with matching wire fields (#132)
- *(axum)* #81 read the budget estimate without abandoning an admission context (#97)

### Fixed

- [**breaking**] #102 withdraw a principal whose stored snapshot does not decode; `SnapshotResolution` gains `Unreadable` and `SnapshotStats` gains `unreadable_snapshots` (#132)
- *(client)* #106 one unanswered principal no longer delays refresh, discovery or pushes for the others (#132)
- [**breaking**] #107 withhold an unreadable credential instead of stalling the feed; `KeysResponse` and `KeyManagerStats` gain fields (#132)
- *(store)* [**breaking**] #120 refuse a credential whose principal its digest does not name; `KeyError` gains a variant (#132)
- *(store)* #110 refuse a funding total that does not fit instead of panicking a later budget read (#132)
- *(store)* #125 refuse an unfundable allowance for its account alone, so the others still cross (#132)
- *(store)* [**breaking**] #126 refuse values outside PostgreSQL's range for good; `CreateAccountError`, `BudgetError` and `PublishSnapshotError` gain variants (#132)
- *(store)* [**breaking**] #113 a failed rollover or reclaim reports what it had committed, through `RolloverError` and `ReclaimError` (#132)
- *(postgres)* #112 instances starting together migrate without deadlocking (#132)
- *(postgres)* #109 reclaim passes over held accounts and reports them, and ingest bounds its row waits (#132)
- *(ingest)* [**breaking**] #131 one held account no longer delays other accounts' billing; `WriterHealth`, `IngestRequest` and `IngestRequestRef` gain fields (#133)
- *(store)* [**breaking**] #120 bad credential rows are withheld and named instead of failing listings or the refresh, including every key sharing a principal; `active_keys` and `account_keys` return new types, `AccountKeysResponse` gains fields and `CredentialActivityState` gains `Unreadable` (#133)
- *(postgres)* #119 report a malformed stored identifier instead of panicking (#132)
- *(postgres)* [**breaking**] #101 keep a cancelled begin from stranding later writes, on sqlx 0.9 (#99)
- *(store)* #91 cross a memory rollover batch whole or not at all, and kill the sweep survivors (#116)
- *(postgres)* #80 cross a budget boundary on an account that is in use (#108)

### Other

- #103 gate that each background mechanism has a witness that fails without it (#128)
- *(admission)* #123 wait for a new lost race before asserting one was counted (#124)
- #83 witness convergence claims with production components alone (#104)
- *(client)* #93 keep the recording benchmark inside its queue (#95)
- #91 sweep the whole workspace for mutation survivors and coverage (#94)
- #80 end-to-end scenarios for elastic overage, outages, partitions and TLS (#92)

## [0.33.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.32.2...v0.33.0) - 2026-11-27

### Fixed

- *(gates)* #85 enforce the baseline only in the environment that recorded it (#90)
- *(gates)* #86 give no timed verdict for a run on battery (#87)
- *(core)* [**breaking**] #77 converge budget estimates through snapshot refresh (#78)
- *(deps)* update rustls, rustls-webpki, webpki-roots and quinn-proto for RustSec advisories (#74)

### Other

- #88 require every CI job, checked against a declared list (#89)
- #79 end-to-end suite that runs Tollgate as deployed (#84)

## [0.32.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.32.1...v0.32.2) - 2026-09-30

### Added

- *(axum)* add reusable metered route integration (#70)

## [0.32.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.32.0...v0.32.1) - 2026-09-29

### Other

- highlight the fast lane capacity feature (#57)

## [0.32.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.31.0...v0.32.0) - 2026-09-28

### Added

- *(server)* [**breaking**] scoped provisioner role for self-service signup (#44)

### Fixed

- *(server)* [**breaking**] constrain provisioners to approved policy templates (#54)

### Changed

- **Breaking:** provisioner identities require a nonempty allowlist of approved
  manifest policy templates. Key-snapshot publication outside an approved
  cost table, limits, permissions and policy revision returns audited
  `403 scope-forbidden` (#43). Missing/invalid template configuration fails
  closed; `ProvisionerLimits::new` now takes templates and returns `Result`.

## [0.31.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.30.3...v0.31.0) - 2026-09-28

### Fixed

- *(store)* [**breaking**] reject key listings for unknown accounts (#51)
- *(server)* keep body-limit advice specific to the route (#52)

### Fixed

- Account key listing now returns `404 unknown-account` for an absent account,
  replacing `200` with an empty page (#41). Existing accounts with no matching
  credentials still return an empty page. `KeyDirectory::account_keys` now
  returns `KeyError` instead of `StoreError`; custom backends and Rust callers
  must update their signatures and handle `UnknownAccount`.

- Oversized request bodies now receive a route-neutral error title; only usage
  ingest includes the usage-batch event cap. `413 batch-too-large` is unchanged
  (#42).

## [0.30.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.30.2...v0.30.3) - 2026-09-28

### Fixed

- *(store)* classify deposit overflow as a permanent refusal (#50)

### Fixed

- Deposit overflow now returns the additive `422 balance-overflow` problem
  code instead of retryable `503 storage`, in both backends (#40). Deposits
  outside PostgreSQL's unit range are refused the same way; neither funding
  counter changes. Rust callers matching `AllocateError` exhaustively must
  handle the new `BalanceOverflow` variant.

## [0.30.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.30.1...v0.30.2) - 2026-09-28

### Other

- prepare the public launch (#36)

## [0.30.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.30.0...v0.30.1) - 2026-09-27

### Fixed

- *(release)* build the release commit safely at real size (#9)
- *(release)* create the release commit through the API so it is signed (#8)

### Other

- release on GitHub: prepare, tag, publish (#6)
- make the seven library crates publishable to crates.io (#5)
- describe the GitHub process, and add a security policy (#4)
- a README for every published crate (#3)
- move the gates to GitHub Actions (#2)
- publish the design record
- prepare the public release

## [0.30.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.29.3...v0.30.0) - 2026-09-25

### Added

- *(server)* [**breaking**] #143 manifest-configured credential issuer and key-bound snapshots

## [0.29.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.29.2...v0.29.3) - 2026-09-25

### Fixed

- *(release)* #142 tag the release commit, not the release merge

## [0.29.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.29.1...v0.29.2) - 2026-09-25

### Added

- *(gates)* #141 derive per-row allowances from retained run history

## [0.29.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.29.0...v0.29.1) - 2026-09-25

### Fixed

- *(auth)* export the types CredentialIssuer names; rustdoc the whole workspace

## [0.29.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.28.1...v0.29.0) - 2026-09-25

### Added

- *(admission)* [**breaking**] #139 count contention in the overage and gauge loops

## [0.28.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.28.0...v0.28.1) - 2026-09-24

### Other

- *(admission)* #140 gate per-account line migration, keep the layout

## [0.28.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.27.0...v0.28.0) - 2026-09-24

### Added

- *(admission)* [**breaking**] #134 report per-account lease contention

### Other

- *(admission)* #138 attribute cross-account admit cost to line migration
- *(client)* #137 partition the usage queue into lanes
- *(gates)* #125 size the pinned contended rows to controlled-host envelopes
- *(admission)* #134 correct why lease sharding is opt-in
- *(admission)* [**breaking**] #132 shard outcome tallies under every layout

## [0.27.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.26.0...v0.27.0) - 2026-09-24

### Fixed

- *(allocator)* [**breaking**] forfeit unreleased leases at reclaim

## [0.26.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.25.1...v0.26.0) - 2026-09-23

### Fixed

- *(allocator)* [**breaking**] #131 grow consolidation to a proven quote

## [0.25.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.25.0...v0.25.1) - 2026-09-23

### Other

- *(admission)* #129 recalibrate after account exhaustion evidence

## [0.25.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.24.0...v0.25.0) - 2026-09-23

### Added

- *(admission)* [**breaking**] confirm when remaining funding cannot cover a quote

## [0.24.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.23.3...v0.24.0) - 2026-09-23

### Fixed

- *(admission)* [**breaking**] distinguish account exhaustion from lease gaps

## [0.23.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.23.2...v0.23.3) - 2026-09-22

### Added

- *(core)* report shard occupancy and preserve request affinities

### Fixed

- *(docs)* declare the published seam, and give its rule a backstop

## [0.23.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.23.1...v0.23.2) - 2026-09-22

### Other

- add the embedder integration guide for the request-path seam

## [0.23.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.23.0...v0.23.1) - 2026-09-22

### Fixed

- *(test)* make the sharded benchmark and audit-capture fixtures deterministic

## [0.23.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.5...v0.23.0) - 2026-09-15

### Fixed

- *(admin)* [**breaking**] preserve mutation intent and audit predecessors

## [0.22.5](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.4...v0.22.5) - 2026-09-15

### Added

- *(server)* administer accounts, budgets, and credentials over HTTP

## [0.22.4](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.3...v0.22.4) - 2026-09-15

### Other

- *(ci)* #114 #119 pin the benchmark profile and record the baseline whole

## [0.22.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.2...v0.22.3) - 2026-09-14

### Other

- *(store)* make the backends' mirrored scenarios drive the same contract
- *(lint)* deny nondeterministic APIs, and fix the two outputs that depended on a hash seed

## [0.22.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.1...v0.22.2) - 2026-09-14

### Other

- *(admission)* record SnapshotMap's forward-or-inherit rule on the trait

## [0.22.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.22.0...v0.22.1) - 2026-09-14

### Other

- *(store)* one delegating test double, and the trait-default rule it encodes

## [0.22.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.21.3...v0.22.0) - 2026-09-14

### Fixed

- *(store)* [**breaking**] order the expiry sweep by the index it already had

### Other

- *(deps)* centralize shared declarations and make allow reasons mechanical
- *(design)* correct the at-capacity map-gap claim
- *(admission)* move the lease handle into the reservation

## [0.21.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.21.2...v0.21.3) - 2026-09-14

### Fixed

- *(admission)* state the request path's real lock budget, and measure the cache full

## [0.21.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.21.1...v0.21.2) - 2026-09-14

### Fixed

- *(docs)* align rate retry contract and core validation

## [0.21.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.21.0...v0.21.1) - 2026-09-14

### Fixed

- *(load-gate)* report execution failures without panicking
- *(ci)* validate invariant witness references

## [0.21.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.20.0...v0.21.0) - 2026-09-13

### Fixed

- *(client)* [**breaking**] report snapshot refusals and clear exited task health

## [0.20.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.19.0...v0.20.0) - 2026-09-13

### Fixed

- *(store)* [**breaking**] preserve credential expiry through projections
- *(store)* [**breaking**] preserve durable lease expiry and reclaim precision

## [0.19.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.18.2...v0.19.0) - 2026-09-12

### Fixed

- *(http)* [**breaking**] preserve exact lease TTLs across transports
- *(test)* observe funding before requiring elastic lease admissions
- *(test)* reconcile unanswered grants after shutdown
- *(server)* supervise maintenance and withdraw unhealthy readiness

## [0.18.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.18.1...v0.18.2) - 2026-09-12

### Fixed

- *(server)* keep backend details out of public diagnostics
- *(store)* isolate invalid usage and enforce accounting domains

## [0.18.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.18.0...v0.18.1) - 2026-09-11

### Fixed

- *(gates)* enforce baseline provenance and restore direct quoting

## [0.18.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.17.0...v0.18.0) - 2026-09-10

### Added

- *(core/store)* [**breaking**] #105 derive credential last-committed from usage

### Changed

- Run timed Criterion and loopback load validation locally; CI retains benchmark compilation, allocation assertions, and formal/mutation assurance.

## [0.17.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.16.0...v0.17.0) - 2026-09-09

### Added

- *(server/client)* [**breaking**] #108 expose active credential digests to data-plane instances

## [0.16.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.15.0...v0.16.0) - 2026-09-09

### Added

- *(server)* [**breaking**] secure the control-plane link (#98)
- *(client)* #107 drive periodic budget rollover

## [0.15.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.7...v0.15.0) - 2026-09-08

### Added

- *(client)* [**breaking**] #95 orchestrate the multi-account admission lifecycle

### Fixed

- *(client)* [**breaking**] #109 fold a refused lease's unspent units into its replacement

## [0.14.7](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.6...v0.14.7) - 2026-09-07

### Added

- *(example)* #99 measure the reserve under mixed-class load

### Other

- *(core)* #111 decide the shard reduction once instead of per lookup
- *(ci)* #99 measure the capacity gate enabled and disabled

## [0.14.6](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.5...v0.14.6) - 2026-09-05

### Added

- *(admission)* #99 reserve execution capacity for assured work

### Fixed

- *(ci)* #112 stop the perf gate ruling on measurements it called unreadable

## [0.14.5](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.4...v0.14.5) - 2026-09-05

### Added

- *(core)* #99 make execution capacity class an account-owned fact

## [0.14.4](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.3...v0.14.4) - 2026-09-04

### Fixed

- *(ci)* #110 stop a dependency's housekeeping failing the allocation gate

## [0.14.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.2...v0.14.3) - 2026-09-04

### Added

- *(core)* #94 carry an opaque policy revision through admission

## [0.14.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.1...v0.14.2) - 2026-09-04

### Added

- *(admission)* #93 count every post-admission transition

## [0.14.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.14.0...v0.14.1) - 2026-09-04

### Added

- *(admission)* #93 share the charge state with a cancel handle
- *(core)* #93 commit a lapsed lease as overage in one transition

## [0.14.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.13.0...v0.14.0) - 2026-09-04

### Added

- *(core)* #97 instance-visible budget and remaining estimate
- *(store)* #97 periodic budgets with period-end expiry

### Fixed

- *(store)* [**breaking**] #61 bound the usage batch and stop a refusal wedging the writer

### Other

- #106 run the blocking assurance gates on every merge request

## [0.13.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.12.1...v0.13.0) - 2026-09-03

### Fixed

- *(client)* #63 bound the final flush's backoff by the drain deadline
- *(client)* #62 keep every lease on the books until released or reported
- *(ci)* #60 stop the formal gate passing over a sorry
- *(client)* [**breaking**] #59 bound principal enumeration on the wall clock
- *(store)* #58 hold one guard across publish_snapshot's check and write

## [0.12.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.12.0...v0.12.1) - 2026-09-03

### Fixed

- *(store)* #57 make MemoryStore's failing operations move nothing
- *(store)* #56 read the conservation equation at one instant

## [0.12.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.11.0...v0.12.0) - 2026-09-03

### Added

- *(store)* #104 durable credential directory with a PostgreSQL backend
- *(auth)* [**breaking**] #104 make the credential digest table a durable-backed projection

## [0.11.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.10.2...v0.11.0) - 2026-09-03

### Fixed

- *(client)* [**breaking**] #103 abandon a hung snapshot fetch so the sweep can return

## [0.10.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.10.1...v0.10.2) - 2026-09-03

### Fixed

- *(client)* #78 bound the release pass, not just its calls

## [0.10.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.10.0...v0.10.1) - 2026-09-02

### Other

- *(client)* #102 remove the stale deprecation allow in readiness_scaling

## [0.10.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.9.0...v0.10.0) - 2026-09-02

### Added

- *(core)* [**breaking**] check per-class work permissions over a heterogeneous workload

## [0.9.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.6...v0.9.0) - 2026-09-02

### Added

- *(core)* export DiscardedUsage, the reference UsageSlot

### Other

- *(admission)* [**breaking**] #102 drop the deprecated one-shot and ChargeGuard surfaces

## [0.8.6](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.5...v0.8.6) - 2026-09-02

### Added

- *(admission)* #91 add staged admission contexts
- *(admission)* #91 enforce request-rate and concurrency guards

## [0.8.5](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.4...v0.8.5) - 2026-09-01

### Added

- *(core)* #91 establish staged admission data contracts

## [0.8.4](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.3...v0.8.4) - 2026-08-28

### Other

- *(gates)* #90 establish embedding regression gates
- *(gates)* #90 add allocation and structural assertions

## [0.8.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.2...v0.8.3) - 2026-08-28

### Other

- *(design)* #96 fix the staged admission interface shape

## [0.8.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.1...v0.8.2) - 2026-08-25

### Fixed

- *(release)* sync path dependency bumps

## [0.8.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.8.0...v0.8.1) - 2026-08-25

### Fixed

- *(ci)* synchronize release preparation

## [0.8.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.7.0...v0.8.0) - 2026-08-25

### Added

- *(auth)* [**breaking**] #2 credential verification in the library, cached per session

### Fixed

- *(ci)* prepare releases after every merge

## [0.7.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.6.0...v0.7.0) - 2026-08-25

### Added

- *(core)* [**breaking**] #1 elastic enforcement mode
- *(ci)* restore the version-bump half of the release mechanism

### Fixed

- *(ci)* stage only the files prepare-release edits

## [0.6.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.5.0...v0.6.0) - 2026-08-24

### Fixed

- *(admission)* [**breaking**] #53 an absence is not a revocation. Only a
  generation the source published a revocation at may refuse that same
  generation back. A generation this instance merely observed still orders
  snapshots — a strictly older one is refused — but asserts nothing about the
  principal being dead, so the same generation arriving again is a
  re-observation. Conflating the two stranded any principal whose row went
  briefly absent: the absence inherited the positive's generation and then
  refused it back forever. This is #17's rule — keyed on what the source
  answered, never on what the instance remembers — applied to admission rather
  than to TTL selection. Invariant 15 and `formal/lean/Tollgate/SnapshotCache.lean`
  are updated to match.
- *(ci)* add `dependencies: []` so jobs do not fetch artifacts they never read.

### Documentation

- carry the Repository and Branch Settings section into the engineering contract.

## [0.5.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.4.0...v0.5.0) - 2026-08-24

### Fixed

- reject only the publish registry list, and restore the manifest guard

### Other

- Merge branch 'refactor/51-unify-account-suspension' into 'main'
- *(store)* [**breaking**] #51 unify account suspension into one status

## [0.4.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.3.1...v0.4.0) - 2026-08-24

### Other

- Merge branch 'perf/52-churned-catalogue-sweep' into 'main'
- *(client)* [**breaking**] #52 stop refetching churned principals every sweep
- release v0.3.1
- update Cargo.lock dependencies
- Merge branch 'test/27-set-active-parity' into 'main'
- *(postgres)* baseline existing mutation surface

## [0.3.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.3.0...v0.3.1) - 2026-08-24

### Other

- *(postgres)* baseline existing mutation surface

## [0.3.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.14...v0.3.0) - 2026-08-24

### Other

- *(wire)* [**breaking**] standardize 128-bit ID encoding

## [0.2.14](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.13...v0.2.14) - 2026-08-24

### Added

- *(client)* #48 discover the tracked principal set at runtime

## [0.2.13](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.12...v0.2.13) - 2026-08-24

### Other

- *(store)* define lease-scoped fencing contract

## [0.2.12](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.11...v0.2.12) - 2026-08-24

### Other

- #43 mutation-test core, admission and store
- harden dependency and load assurance gates
- *(client)* #20 serialize the usage batch without copying it

## [0.2.11](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.10...v0.2.11) - 2026-08-23

### Other

- Merge branch 'ci/17-gate-load-ratios' into 'main'
- gate load overhead ratios
- *(store)* #12 index the reconciliation query's account filter

## [0.2.10](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.9...v0.2.10) - 2026-08-23

### Other

- *(store)* #23 index active leases and report memory growth

## [0.2.9](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.8...v0.2.9) - 2026-08-23

### Other

- Merge branch 'perf/11-concurrent-load-gate' into 'main'

## [0.2.8](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.7...v0.2.8) - 2026-08-23

### Other

- *(admission)* #9 hash principals with foldhash, not SipHash

## [0.2.7](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.6...v0.2.7) - 2026-08-23

### Other

- *(pricing-api)* #16 one Option instead of five and a flag
- *(store)* decouple shared types from memory backend

## [0.2.6](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.5...v0.2.6) - 2026-08-23

### Other

- #49 let the perf gate report an untrusted run
- *(postgres)* use set-wise usage updates

## [0.2.5](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.4...v0.2.5) - 2026-08-23

### Other

- *(admission)* #8 stop rescanning the limiter registry on every install

## [0.2.4](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.3...v0.2.4) - 2026-08-23

### Other

- *(client)* #22 index the resolution deadlines instead of rescanning them

## [0.2.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.2...v0.2.3) - 2026-08-23

### Other

- *(store)* bound expired lease reclaim

## [0.2.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.1...v0.2.2) - 2026-08-23

### Added

- *(client)* #10 refill on the debit that crosses low water, not the next tick

## [0.2.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.2.0...v0.2.1) - 2026-08-23

### Added

- *(client)* #4 make the refill and snapshot planes scrapeable

### Fixed

- *(store-postgres)* await rollback before returning

## [0.2.0](https://github.com/MorphIQ-Labs/tollgate/compare/v0.1.4...v0.2.0) - 2026-08-23

### Added

- *(client)* #38 export accounting health continuously, not only at shutdown

### Fixed

- *(snapshot)* [**breaking**] validate batch quotes against burst

### Other

- *(server)* feature-gate postgres backend

## [0.1.4](https://github.com/MorphIQ-Labs/tollgate/compare/v0.1.3...v0.1.4) - 2026-08-23

### Added

- *(admission)* #37 count admissions and denials without touching the request-path budget

### Other

- *(client)* batch usage events with recv_many

## [0.1.3](https://github.com/MorphIQ-Labs/tollgate/compare/v0.1.2...v0.1.3) - 2026-08-23

### Added

- *(client)* #36 replace every silent control-plane discard with a structured event

## [0.1.2](https://github.com/MorphIQ-Labs/tollgate/compare/v0.1.1...v0.1.2) - 2026-08-23

### Fixed

- *(admission)* #40 distinguish an unadmittable schedule from throttling
- *(client)* #34 #42 bound background store calls and surface release refusals

## [0.1.1](https://github.com/MorphIQ-Labs/tollgate/compare/v0.1.0...v0.1.1) - 2026-08-23

### Fixed

- #28 examine every parked lease during release quiescence
- #32 drain outstanding usage permits during bounded shutdown
- #41 report unaccounted charges when the usage writer dies

### Other

- #44 restore a packageable canonical release baseline
- #46 remove the manifest-level registry guard that broke packaging

## [0.1.0](https://github.com/MorphIQ-Labs/tollgate/releases/tag/v0.1.0) - 2026-08-22

### Fixed

- *(admission)* #14 bound and refresh negative snapshot cache
- address follow-up review findings

### Other

- lease lifecycle: safety margin, commit expiry recheck, reclaim grace (review #1)
- Rename project: quota-service -> tollgate

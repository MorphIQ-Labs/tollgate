# HTTP API reference

The control-plane HTTP API that `tollgate-server` serves: every route, the role
that may call it, its request and response bodies, and the problem codes it can
return. Instances reach it through `HttpStore` in `tollgate-client`; operators
and application backends call the administrative routes directly.

The router is `router_with_maintenance` in
[`crates/tollgate-server/src/lib.rs`](../crates/tollgate-server/src/lib.rs).
The request and response types are the wire DTOs in
[`crates/tollgate-store/src/wire.rs`](../crates/tollgate-store/src/wire.rs),
plus the store and core types they embed. Every problem code is described in
the [error reference](ERRORS.md).

## Transport and authentication

The [control-plane security runbook](CONTROL_PLANE_SECURITY.md) is the
authority for deployment; this is a summary.

- **TLS off loopback.** The server refuses to start a plaintext listener on a
  non-loopback address. TLS is terminated by the server itself.
- **Three kinds of evidence.** A request authenticates with a client
  certificate verified by mutual TLS, a static bearer token
  (`Authorization: Bearer <token>`), or a Google service-account ID token
  presented as a bearer. The [security manifest](CONTROL_PLANE_SECURITY.md#security-manifest)
  maps each certificate fingerprint, token file or token subject to a named
  identity with one role. A request that presents both a certificate and a
  bearer must resolve both to the same identity.
- **Four disjoint roles.** `instance` calls the lease, snapshot,
  credential-feed and usage routes. `reader` can only look up a verified
  principal’s account. `operator` calls everything under
  `/v1/admin`. `provisioner` calls the self-service subset of `/v1/admin` —
  every account route except `deposit` and the usage and credit routes, and no
  principal-snapshot route — and
  only with the arguments and on the accounts
  [its scope](#the-provisioner-scope) allows. A credential on a route its role
  does not reach answers `403 scope-forbidden`, and the refusal is audited.
- **Probes are open.** `/livez` and `/readyz` take no credential.

Missing, malformed, unverifiable or expired evidence answers
`401 authentication-required` with
`WWW-Authenticate: Bearer realm="tollgate-control"`. Evidence that verifies
but maps to no identity, or to an identity whose role the route does not admit,
answers `403 scope-forbidden`. Authorization runs before the body or path is decoded,
so an unauthenticated request never reaches validation.

## Conventions

- **Prefix.** Every route except the probes is under `/v1`
  (`API_PREFIX` in `wire.rs`).
- **Identifiers.** Every 128-bit identifier — `account_id`, `lease_id`,
  `key_id`, `request_id`, a principal — is exactly 32 lowercase hexadecimal
  characters, in JSON strings and in path segments. A path segment in any
  other form answers `400 invalid-id`.
- **Units.** `CostUnits` and fencing tokens are JSON integers. Timestamps are
  RFC 3339 strings.
- **Bodies.** Requests are `application/json`. Every error is an RFC 7807
  `application/problem+json` body with a stable machine `code`:

  ```json
  {"status": 409, "code": "insufficient-balance",
   "title": "insufficient balance (5 units remain, all held in leases)",
   "balance_shortfall": {"remaining": 5, "period_end": null}}
  ```

  `status`, `code` and `title` are always present. `generation`,
  `balance_exhaustion`, `balance_shortfall` and `error_id` appear only where the
  [error reference](ERRORS.md#the-problem-body) says. Classify by `status` and
  `code`; the `title` is for people.
- **Body limits.** `POST /v1/usage/ingest` accepts bodies up to 2 MiB
  (`MAX_INGEST_BODY_BYTES`), both snapshot `PUT` routes up to 4 MiB
  (`MAX_SNAPSHOT_BODY_BYTES`), and every other route axum's 2 MiB default. A
  larger body answers `413 batch-too-large`.
- **Common errors.** Every protected route can answer
  `401 authentication-required`, `403 scope-forbidden` and `503 storage`. Every
  route with a JSON body can answer `invalid-json` and `413 batch-too-large`;
  every route with a path identifier can answer `400 invalid-id`. The per-route
  lists below name only the codes particular to each route.
- **Unmatched requests.** A path the router does not serve answers `404`, and a
  method it does not serve on a known path answers `405`, both with an empty
  body rather than a problem.

## Routes

The table is checked against the router by `tollgate-repo-check`
([`src/http_routes.rs`](../crates/tollgate-repo-check/src/http_routes.rs)):
a route added, removed or re-roled without updating it fails the build.

A provisioner's argument and account limits are listed under
[the provisioner scope](#the-provisioner-scope).

<!-- http-routes:start -->
| Method | Path | Role |
|---|---|---|
| GET | /livez | none |
| GET | /readyz | none |
| POST | /v1/account-read | reader |
| POST | /v1/leases/acquire | instance |
| POST | /v1/leases/release | instance |
| POST | /v1/leases/consolidate | instance |
| POST | /v1/leases/reclaim | instance |
| POST | /v1/shares/claim | instance |
| POST | /v1/shares/release | instance |
| GET | /v1/snapshots | instance |
| GET | /v1/snapshots/{principal} | instance |
| GET | /v1/keys | instance |
| POST | /v1/usage/ingest | instance |
| POST | /v1/admin/accounts | operator, provisioner |
| GET | /v1/admin/accounts/{account} | operator, provisioner |
| PUT | /v1/admin/accounts/{account}/budget | operator, provisioner |
| POST | /v1/admin/accounts/{account}/budget/periods | operator, provisioner |
| POST | /v1/admin/accounts/{account}/deposit | operator |
| GET | /v1/admin/accounts/{account}/usage/{request_id} | operator |
| POST | /v1/admin/accounts/{account}/usage/{request_id}/credit | operator |
| POST | /v1/admin/accounts/{account}/leases/{lease_id}/restore-forfeited | operator |
| POST | /v1/admin/accounts/{account}/restore-forfeited | operator |
| POST | /v1/admin/accounts/{account}/status | operator, provisioner |
| POST | /v1/admin/accounts/{account}/capacity-class | operator, provisioner |
| POST | /v1/admin/accounts/{account}/limits | operator, provisioner |
| POST | /v1/admin/accounts/{account}/keys | operator, provisioner |
| GET | /v1/admin/accounts/{account}/keys | operator, provisioner |
| DELETE | /v1/admin/accounts/{account}/keys/{key} | operator, provisioner |
| PUT | /v1/admin/accounts/{account}/keys/{key}/snapshot | operator, provisioner |
| DELETE | /v1/admin/accounts/{account}/keys/{key}/snapshot | operator, provisioner |
| PUT | /v1/admin/snapshots/{principal} | operator |
| DELETE | /v1/admin/snapshots/{principal} | operator |
<!-- http-routes:end -->

## Probes

### `GET /livez`

`200` with an empty body while the process can serve HTTP. No role.

### `GET /readyz`

`200` with an empty body when the store answers `ping` and the server's
maintenance task is healthy: both the reclaim and the budget-rollover passes
have completed and their latest outcomes succeeded. Otherwise `503` with an
empty body. No role. A router built with `tollgate_server::router` rather than
`serve` has no maintenance task and always answers `503`. See
[maintenance readiness and recovery](CONTROL_PLANE_SECURITY.md#maintenance-readiness-and-recovery).

## Account summary

### `POST /v1/account-read`

Role `reader`. A trusted application verifies the customer credential and sends
the resulting principal in the JSON body. POST keeps the principal out of URLs.
The operation is read-only. It never admits work, modifies funding or records
usage. Configure a [separate reader identity](CONTROL_PLANE_SECURITY.md#account-reader)
for this call.

```json
{"principal":"00000000000000000000000000000011"}
```

The body accepts only `principal` and is limited to 256 bytes. The server chooses
the clock and resolves the owner from the live credential directory. It needs
no compute snapshot. A policy withdrawal or expiry can stop computations while
leaving this read available. Revoke the key to stop both. Active and suspended
accounts remain readable at zero balance. Unknown, revoked and expired credentials
and closed accounts all yield `404 no-live-account`. An ambiguous or corrupt
credential binding fails with `503 storage`.

A successful response has this shape. All counters are exact unsigned integers.

```json
{
  "account_id": "00000000000000000000000000000001",
  "as_of": "2026-12-25T12:00:00Z",
  "status": "Suspended",
  "schedule": {"allowance": 1000, "period": "UtcCalendarMonth", "rollover": "None"},
  "period_start": "2026-12-01T00:00:00Z",
  "billing_period_end": null,
  "conservation": {
    "deposited": 1000, "balance": 600, "active_lease_grants": 300,
    "settled_usage": 100, "settlement_loss": 0, "expired": 0,
    "overage_recorded": 0, "restored": 0
  },
  "overage_forgiven": 0
}
```

`as_of` is the server time sampled for credential expiry just before the store
read. The credential, status, funding and grants share one store snapshot.
A revocation or suspension committed after that snapshot affects subsequent
reads. There is no wait for other instances to report or settle.

`schedule` is null for manual funding. The period marker applies to scheduled
funding. `billing_period_end` is present as a timestamp only for an open billing
cycle. `balance` excludes all outstanding grants. `active_lease_grants` includes
both consumed and unconsumed units. `settled_usage` is gross lifetime usage
including overage and subsequently credited charges. `restored` counts lifetime
leased-charge credits, which can arrive before settlement. `overage_forgiven`
reduces the amount owed without increasing balance. Deposits, recorded overage
and expired allowance are lifetime totals. Late usage can reduce
`settlement_loss`. Treat usage as provisional while there are outstanding
grants or settlement losses. These counters cannot determine monthly spend.

The router admits four simultaneous reads, with no queue and a five-second
deadline covering body and backend work after authentication. Saturation yields
`503 account-read-busy`, deadline expiry `503 account-read-timeout`, and a
backend error `503 storage`. Responses carry `Cache-Control: no-store`.
`HttpStore::account_for_principal` bounds its response to 4096 bytes, validates
funding conservation and returns `None` only for a confirmed `no-live-account`.
The client reports server authorization, saturation and deadline refusals as
`AccountReadError::{Unauthorized, Busy, Timeout}`. Backend and transport
failures including local timeouts return `Unavailable`. An older server's
unrecognized 404 returns `InvalidResponse`.

## Leases

The lease lifecycle. Semantics are `LeaseAllocator`'s in
[`crates/tollgate-store/src/traits.rs`](../crates/tollgate-store/src/traits.rs);
the [concepts page](CONCEPTS.md#leases) introduces them.

### `POST /v1/leases/acquire`

Role `instance`. Debit a grant from the account's balance.

Request `AcquireRequest`. `requested` is a ceiling: the backend's grant policy
may grant less. The TTL is `ttl_seconds` (whole seconds), or `ttl_seconds: 0`
with an exact duration string in `ttl`; see
[lease TTL compatibility](CONTROL_PLANE_SECURITY.md#lease-ttl-compatibility).

```json
{"account_id": "…32 hex…", "requested": 1000, "ttl_seconds": 60}
```

`200` with `AcquireResponse` (an `Allocation`): the `LeaseGrant` fields, and
`funding`, the ledger's remaining funding after the grant, when the backend
attests it.

```json
{"lease_id": "…", "account_id": "…", "fencing_token": 7, "units": 1000,
 "expires_at": "2026-09-28T12:01:00Z",
 "funding": {"remaining": 4000, "period_end": null}}
```

Errors: `404 unknown-account`, `409 account-inactive`,
`409 insufficient-balance`, `409 balance-exhausted`, `422 invalid-ttl`.

### `POST /v1/leases/release`

Role `instance`. Return a lease's unspent units and close it.

Request `ReleaseRequest`:

```json
{"lease_id": "…", "fencing_token": 7, "unspent": 120}
```

`204` with no body.

Errors: `404 unknown-lease`, `409 fenced`, `409 lease-not-active`,
`422 invalid-release`.

### `POST /v1/leases/consolidate`

Role `instance`. Return an active lease's unspent units and re-grant against
the restored balance, in one backend transaction. The new grant is for the
account the returned lease names.

Request `ConsolidateRequest`: the release half (`lease_id`, `fencing_token`,
`unspent`), the grant half (`requested`, and the TTL fields as for acquire),
and `needed`, the largest quote the returned lease refused. `needed` is omitted
when zero, and reads as zero when absent.

```json
{"lease_id": "…", "fencing_token": 7, "unspent": 30, "requested": 1000,
 "needed": 51, "ttl_seconds": 60}
```

`200` with `ConsolidateResponse` (an `Allocation`, as for acquire).

Errors: every acquire and release code above. A domain refusal leaves the
original lease unchanged; `503 storage` leaves the outcome unknown, and the
caller must not resume spending from the old lease.

### `POST /v1/leases/reclaim`

Role `instance`. Settle every lease whose TTL and reclaim grace have lapsed,
exactly as the server's own maintenance sweep does. No request body.

`200` with a JSON array of `ReclaimedLease`. `forfeited` is recorded as
settlement loss, not credited back.

```json
[{"lease_id": "…", "account_id": "…", "forfeited": 880}]
```

Errors: only the common ones. A `503 storage` after some settlements
committed leaves them committed. The response does not list them; the server
logs a warning with `reclaimed_leases` and `forfeited_units`.


### `POST /v1/shares/claim`

Role `instance`. Claim the calling instance's share of the limits of each
fleet-scoped account it is serving, one batch per call. An account's limits are
fleet-scoped when they carry `"limit_scope": "fleet"`; any other account is
answered `unshared` and is enforced per instance, as its snapshot states.

Request `ClaimSharesRequest`: `holder_id`, the 32-hex-digit id the instance
drew when it started; `claims`, at most 1024, each naming an `account`, its
`sequence`, the share the instance is `enforcing` as it sends, and its
`demand`; and the TTL fields as for acquire. `sequence` is required and
numbers the instance's claims for the account: each carries a number greater
than the one before. A claim numbered at or below the instance's last settled
one was delayed and overtaken, or is that claim delivered again; it changes
nothing and returns the latest settled answer with its original expiry,
revision and pending flags. During upgrade, rows written without an answer
require a fresh sequence after a storage error. `enforcing` is an attestation: what it gives up against
the instance's last grant becomes grantable to other instances, so it must not
understate what the instance still admits. `demand` is what the instance
needs of each limit, in the limit's own units: requests a second, cost units a
second, and in-flight slots. Each instance is given its need where the limit
allows and an equal part where it does not; zero gives the share up. `weighted_needed` is the largest single quote the weighted share must
hold: the heaviest the instance has been presented lately.

A fractional client includes `demand.rates_256` with integer `requests`
and `weighted` counts in 256ths of a unit per second. It also supplies
whole demand for older peers. Omitting the object requests whole grants.
For fractional grants and attestations, `rate` is the whole ceiling and
`fraction` is the number of 256ths in the last partial unit. An absent
or zero fraction means an exact whole rate. For example,
`{"rate":1,"fraction":128,"burst":1}` refills one request every two
seconds. Echo both fields when attesting that share. Burst, quote bounds
and concurrency remain whole counts.

```json
{"holder_id": "…", "ttl_seconds": 10, "claims": [
  {"account": "…", "sequence": 41,
   "enforcing": {"requests": {"rate": 25, "burst": 75},
                 "weighted": {"rate": 0, "burst": 0}, "concurrency": 5},
   "demand": {"requests": 40, "weighted": 0, "weighted_needed": 0,
              "concurrency": 3}}]}
```

`200` with `ClaimSharesResponse`: `outcomes`, one per claim in order, each
naming its `account` and an `answer` of `"unshared"` or `{"granted": …}`. A
grant carries the `limits_revision` it was cut from, the `share` the instance
may enforce from now on, `pending`, and `expires_at`. A `share` smaller than
what the instance attested tells it to shrink; the difference is granted to
others only after its next claim attests the smaller share. `pending` names the
limits where the instance still needs capacity and cannot obtain its fair
part, including when it has no seat. Missing headroom alone leaves it clear.

```json
{"outcomes": [{"account": "…", "answer": {"granted": {
  "limits_revision": 3,
  "share": {"requests": {"rate": 25, "burst": 75},
            "weighted": {"rate": 0, "burst": 0}, "concurrency": 5},
  "pending": {"requests": false, "weighted": false, "concurrency": false},
  "expires_at": "2026-01-01T00:00:10Z"}}}]}
```

Errors: `422 invalid-ttl`, `422 too-many-share-claims`,
`422 duplicate-share-claim`. An error changes nothing.

### `POST /v1/shares/release`

Role `instance`. Give up everything the instance holds, on every account. An
instance calls it once it has stopped admitting. Request
`ReleaseSharesRequest`: `holder_id`.

`204` with no body. Releasing nothing is not an error.

## Snapshots

### `GET /v1/snapshots`

Role `instance`. The principal catalogue, revoked principals included.

`200` with `PrincipalsResponse`:

```json
{"principals": ["…32 hex…", "…32 hex…"]}
```

Errors: `501 enumeration-unsupported` when the backend cannot enumerate
principals. That is not an empty catalogue.

### `GET /v1/snapshots/{principal}`

Role `instance`. One principal's compiled snapshot.

`200` with the whole `AccountSnapshot`, cost table included. Its fields are
defined in
[`crates/tollgate-core/src/snapshot.rs`](../crates/tollgate-core/src/snapshot.rs).

Errors: `404 unknown-principal` when no snapshot was ever published;
`410 revoked-principal`, with the tombstone's `generation`, when it was
withdrawn.

A live snapshot that does not decode is answered `404 unknown-principal` **with
its `generation`**. An instance withdraws the principal and refuses anything
older than that generation; one that predates the extension reads an unknown
principal, which also denies. It is not a `503`, which would leave instances
serving the snapshot they hold. See
[unreadable snapshots](SNAPSHOT_OPERATIONS.md#unreadable-snapshots).

## Credential feed

### `GET /v1/keys`

Role `instance`. One page of active customer credential digests, for instance
verifiers. Query: `after`, an exclusive key-ID cursor, and `limit`, 1–4096
(default 256). The response carries `Cache-Control: no-store`.

`200` with `KeysResponse`:

```json
{"revision": 12, "as_of": "2026-09-09T12:00:00Z",
 "keys": [{"key_id": "…", "account_id": "…", "principal": "…", "digest": "…64 hex…",
           "not_after": null}],
 "next_after": null}
```

The required `account_id` identifies the owner for local rate limiting.
See [projected ownership and version adoption](CREDENTIAL_PROJECTION.md#projected-ownership-and-version-adoption)
before upgrading credential consumers.

Two further fields appear only when there is damage to report. `unreadable` lists
the ids of active credentials in the page's range that the server withholds,
because it cannot decode them, their digest does not name their principal, or
another active credential states the same principal. They are in increasing
order and at most `limit` of them. `unnamed_unreadable`, on the first page,
counts those whose id does not decode either. Neither kind is in `keys`.

Errors: `400 invalid-query`, `422 invalid-limit`,
`503 credential-source-unavailable` in place of `storage`. The
[credential projection](CREDENTIAL_PROJECTION.md) page states the paging and
revision contract.

## Usage

### `POST /v1/usage/ingest`

Role `instance`. Record a batch of committed usage events, idempotently by
`request_id`. A batch holds at most 4096 events (`MAX_INGEST_BATCH`), within a
2 MiB body.

Request `IngestRequest`:

```json
{"events": [{"request_id": "…", "account_id": "…",
             "source": {"Leased": {"lease_id": "…", "fencing_token": 7}},
             "units": 64, "occurred_at": "2026-09-28T12:00:00Z",
             "policy_revision": "…64 hex…", "key_id": "…"}]}
```

`source` is `{"Leased": {…}}` for units spent from a lease, or `"Overage"` for
units admitted under elastic enforcement without one. `policy_revision` and
`key_id` may be omitted.

`failure`, an integer from 0 to 65535 on an event, is the application's code for
work that [failed on its side](USAGE_CREDITS.md#reporting-a-failure-from-the-application).
A newly recorded event that carries it is credited in the same transaction, under
the caller's identity. When a batch newly records such events, the report adds
`"failures": {"credited": 1, "credited_units": 64, "declined": 0}`. A server
that predates the field ignores it and bills the event.

`defer_held`, a boolean beside `events`, may be omitted and is then `false`.
`true` says the caller accepts a response that
[defers accounts](USAGE_ACCOUNTING.md#a-row-another-session-holds) and will send
their events again. Without it every `200` classifies every event. A server that
predates the field ignores it.

`200` with an `IngestResponse`: the fields of an `IngestReport` and, only when
the request set `defer_held` and something was deferred, `deferred_accounts`.
None of a deferred account's events was recorded. `accepted + duplicate +
rejected` equals the number of events sent for every other account. `unattributed` counts newly accepted events whose key
attribution was absent, unknown or for another account; it is `null` from a
sink that does not report attribution.

```json
{"accepted": 63, "duplicate": 1, "rejected": 0, "unattributed": 0}
```

```json
{"accepted": 60, "duplicate": 0, "rejected": 0, "unattributed": 0,
 "deferred_accounts": ["…32 hex…"]}
```

Errors: `422 usage-refused` when the store examined the batch and will refuse
it again unchanged; `413 batch-too-large`. See
[usage accounting](USAGE_ACCOUNTING.md) for what `rejected` means for billing.

## Account administration

Every route in this section admits `operator`; all but `deposit` and the usage
and credit routes also admit `provisioner`, within [its scope](#the-provisioner-scope). Mutations are
audited with a receipt captured by the backend; see
[administrative audit](CONTROL_PLANE_SECURITY.md#administrative-audit). The
[account administration](ACCOUNT_ADMINISTRATION.md) page is the provisioning
guide these routes serve.

### The provisioner scope

A `provisioner` credential is what an internet-facing signup service holds, so
compromising it must not fund, close, grant a capacity class the operator has
not listed for it, or reach an account an operator or another provisioner
identity made. Its limits are enforced before any write, and every refusal is
written to the audit log with the actor, the role and the action.

| Route | A provisioner may | Refused with `403 scope-forbidden` |
|---|---|---|
| `POST /accounts` | `initial_balance: 0` and `status: "Suspended"`; the account is created `BestEffort` | any other balance or status |
| `POST …/status` | `Active` | `Suspended`, `Closed` |
| `POST …/capacity-class` | a class its identity's `allowed_capacity_classes` lists; `BestEffort` alone by default | any other class |
| `POST …/limits` | the exact account-wide limits from one template its identity approves | any other limits |
| `PUT …/budget` | an allowance up to its `max_budget_allowance`, or `null` | a larger allowance |
| `POST …/budget/periods` | a period whose schedule's allowance is at most its `max_budget_allowance`; a cycle funds at most its highest such allowance | a larger allowance, compared under the deposit's lock |
| `PUT …/keys/{key}/snapshot` | a `Strict` snapshot with a store-allocated generation | `Elastic`, which extends unfunded credit |
| `POST …/deposit`, `…/usage/{request_id}`, `…/credit`, `…/restore-forfeited`, `/snapshots/{principal}` | nothing | every call |

Every route that names an account also requires that this provisioner
identity created it (#187). An account an operator created — every account that
predates the role included — answers `403 account-not-provisioned`; one another
provisioner identity created answers `403 account-not-owned`; and one that does
not exist answers `404 unknown-account`. A provisioner's account created before
creators were recorded has no `created_by`, and only the identity the security
manifest marks `owns_unattributed_accounts` reaches it; every other provisioner
gets `403 account-not-owned`. Activation additionally answers
`403 operator-hold` when an operator set the account's current status: an
operator's suspension holds until an operator lifts it. The same kind of hold
covers what else an operator can set on a provisioned account (#186): once an
operator has set the class, schedule or account limits (#205), a provisioner asking for a
different one gets `403 operator-hold`, and once an operator has published or
withdrawn any of the account's credential policies, every provisioner
publication, and every withdrawal of a live policy, on any of its credentials
gets it. Repeating the operator's class or limits within the identity's grant,
repeating the schedule, or withdrawing an already withdrawn policy succeeds and changes
nothing. Issuing and revoking credentials are never held. The account's
`origin`, `created_by`, `status_set_by`, `capacity_class_held`, `limits_held`, `budget_held`
and `key_policy_held` report these facts.

A provisioner's snapshot must match one complete operator-approved template
from its identity's `allowed_policy_templates` in the security manifest:
`cost_table`, `limits`, `permissions` and `policy_revision` are compared exactly
as typed values. `Strict` enforcement is mandatory. Mismatches return audited
`403 scope-forbidden` before any store call. Account/key binding and
status/class remain subject to the existing store checks; the caller chooses
`valid_until`, and the store owns generations and budget views. Templates do
not revoke previously published snapshots. See the
[security manifest](CONTROL_PLANE_SECURITY.md#security-manifest) for configuration,
reload semantics and the fail-closed rollout.

### `POST /v1/admin/accounts`

Create an account. An operator's is always `Assured`; a provisioner's is
always `BestEffort`, unfunded and suspended.

Request `CreateAccountRequest`:

```json
{"account_id": "…", "initial_balance": 0, "status": "Suspended"}
```

`201` with no body. Errors: `409 account-exists`, `422 units-out-of-range` for
an `initial_balance` outside the backend's unit domain (nonnegative `BIGINT`
through `i64::MAX` for PostgreSQL), and for a provisioner `403 scope-forbidden`.

### `GET /v1/admin/accounts/{account}`

One account's administrative state and funding position, read from one
consistent backend snapshot as of `as_of`.

`200` with `AccountResponse`:

```json
{"account_id": "…", "as_of": "…", "status": "Active",
 "capacity_class": "Assured", "origin": "Operator", "status_set_by": "Operator",
 "capacity_class_held": false, "limits_held": false, "budget_held": false, "key_policy_held": false,
 "created_by": null, "budget": null, "period_start": "…",
 "billing_period_end": null, "balance": 600, "outstanding_lease_grants": 400, "settled_usage": 0,
 "expired_allowance": 0, "settlement_loss": 0, "deposited": 1000,
 "overage_recorded": 0, "restored": 0, "overage_forgiven": 0}
```

`origin` is the authority that created the account, `Operator` or
`Provisioner`, and never changes. `status_set_by` is the authority that set
the current status; a client reading a server that predates it sees
`Operator`. `capacity_class_held`, `limits_held`, `budget_held` and `key_policy_held` say
whether an operator has set the class, the account limits, the schedule or
any credential policy, which holds it against a provisioner. A server that predates them omits
them, which reads as `false`. `created_by` is the provisioner identity that created the
account (#187), or `null` for an operator's account and for a provisioner's
account created before creators were recorded; a server that predates it omits
it.

`billing_period_end` is set only for a `BillingCycle` schedule (#186): when its
allowance expires if no new cycle starts, either the open cycle's `ends_at` or
the end of the calendar period carried into the cycle. It is `null` otherwise,
and a server that predates it omits it.

`restored` is the third funding term and `overage_forgiven` is overage no
longer owed ([reading an account](ACCOUNT_ADMINISTRATION.md#reading-an-account)).
A client reading a server that predates them sees zero for both.

Errors: `404 unknown-account`; for a provisioner, `403 account-not-provisioned` or `403 account-not-owned`.

### `PUT /v1/admin/accounts/{account}/budget`

Set or clear the periodic allowance. The `budget` field is required;
`null` clears the schedule.

Request `SetBudgetRequest`:

```json
{"budget": {"allowance": 500, "period": "UtcCalendarMonth", "rollover": "None"}}
```

`200` with `SetBudgetResponse`, the schedule the call replaced and the one now
in force; equal values mean the call changed nothing.

```json
{"previous": null, "current": {"allowance": 500, "period": "UtcCalendarMonth", "rollover": "None"}}
```

An operator's schedule, a repeat included, is recorded as an operator hold: a
provisioner may repeat it, which changes nothing, but not change or clear it
(#186).

Errors: `404 unknown-account`; for a provisioner, `403 scope-forbidden` above
its ceiling, `403 account-not-provisioned` or `403 account-not-owned`, and
`403 operator-hold` for a schedule other than the one an operator set. An absent `budget` field or an
unknown field is `422 invalid-json`. An allowance outside the backend's unit
domain is `422 units-out-of-range` and leaves the schedule unchanged.

`"period": "BillingCycle"` (#186) follows an external billing system instead of
the calendar. Setting it deposits nothing; each period starts with
[`POST …/budget/periods`](#post-v1adminaccountsaccountbudgetperiods), and the
rollover never deposits for it. Moving into a billing cycle keeps a calendar
allowance until that calendar period's end unless a billing period starts
first. Re-entering a cycle that is still open uses that cycle's end instead, so
a carried allowance expires there. Moving out expires the allowance at once and
deposits nothing. A provisioner may not move out of an open cycle an operator's
start opened or amended (`403 operator-hold`); the allowance its own starts
funded is its to expire. A calendar target is funded by the rollover at the first
boundary after the account's `period_start`: on its next pass if it lies in an
earlier month, otherwise at the next boundary. The start is, for example the open cycle's start, a closed cycle's end, or a calendar boundary the rollover crossed after an earlier exit. A cycle's funding bound survives
the exit.

### `POST /v1/admin/accounts/{account}/budget/periods`

Start one period of a `BillingCycle` account's allowance (#186), for example
when the billing system reports a paid invoice. The allowance is the account's
schedule's, so a plan change sets the schedule first and then starts the period
that pays for it. **A billing cycle funds at most its highest allowance**,
however many starts it receives:

- **When no cycle is open** (none yet, or the last one's end has passed), a
  start opens a new cycle. The unspent allowance expires, top-ups are kept, and
  the schedule's allowance is deposited in its place, never beside it. The
  cycle starts at the server's time, or one microsecond after the previous
  period's start if that is later.
- **While a cycle is open**, an **upgrade that resets the billing date**, a
  start whose schedule allowance is above the cycle's highest and whose
  `ends_at` is later than the cycle's, opens a new cycle at the server's time,
  as a billing system charges a full new period: it has the effect of any new
  cycle above, and answers `started`. Its end must be within 45 days of its
  start but is not spaced from the open cycle's, so an upgrade is never
  refused as the next cycle arriving early, however late in the cycle it
  comes. Any other start amends the cycle. It deposits only the increase of
  the schedule's allowance over the cycle's highest so far (an upgrade that
  keeps the billing date), nothing for an equal or lower one, and keeps or
  extends the cycle's end. Nothing expires. An amendment's end more than 45
  days after the cycle began re-anchors the cycle at the server's time, as a
  billing-date change on the same plan does; the account's `period_start`
  does not move. A cycle records at most 64 starts, and a reset's new cycle
  carries its count over.

Request `StartBillingPeriodRequest`:

```json
{"period_id": "in_1QXa2b", "ends_at": "2027-01-06T00:00:00Z"}
```

- `period_id` is 1 to 128 visible ASCII bytes and is the idempotency key for
  the account's lifetime. Repeating a started id with the same `ends_at`
  answers `already_started` and moves nothing.
- `ends_at` is when the cycle's allowance expires if no new cycle starts. A new
  cycle's end is after its start, within 45 days of it and, after a first
  cycle, at least 27 days after the previous cycle's end, so cycles are
  monthly and short cycles cannot refill an account. The spacing is between
  ends, so a renewal processed late still starts. A subscription that stops
  renewing stops funding the account within weeks.
  When it passes, the rollover expires the allowance and deposits nothing.
- A cycle's end never moves earlier: an `ends_at` before the open cycle's (the
  account's `billing_period_end`), or no later than an ended cycle's, is a late
  event and is refused. An end 27 days or more past the open cycle's, from a
  start that does not raise the cycle's allowance, is the next cycle arriving
  early and is refused while the cycle is open (one that raises it is a reset
  upgrade, above); a retry
  succeeds once the cycle has ended and `ends_at` is within 45 days of the
  retry. An amendment more than 45 days after both the cycle's start and the
  server's time is refused; a retry nearer that end re-anchors the cycle.

`200` with `StartBillingPeriodResponse`:

```json
{"outcome": "started", "period": {"period_id": "in_1QXa2b", "started_at": "2026-12-06T10:00:00Z",
 "ends_at": "2027-01-06T00:00:00Z", "allowance": 500}, "expired": 120}
```

`expired` is the unspent allowance the previous period lost, for a reset
upgrade as for a renewal. An amendment
answers `{"outcome": "amended", "period": {…}, "deposited": 400}`. Its `period`
is the cycle after it: the cycle's `started_at` (the start's own time when it
re-anchored the cycle), its new `ends_at`, and its highest `allowance`. A repeat answers `{"outcome": "already_started", "period":
{…}}` with the start as first recorded.

Errors: `404 unknown-account`; `409 not-billing-cycle` when the schedule is not
`BillingCycle`; `409 billing-period-conflict` for a started id with a different
`ends_at`; `409 billing-period-superseded` for a late event; `409
billing-cycle-open` when the next cycle arrives before the open one has ended,
which an upgrade never does;
`409 billing-cycle-full` when the open cycle has recorded 64 starts; `422
invalid-period-end`; `422 units-out-of-range`. For a provisioner, `403
scope-forbidden` when the schedule's allowance is above its ceiling, and `403
account-not-provisioned` or `403 account-not-owned`, which the store also
decides under the start's own lock. A refusal moves nothing.

### `POST /v1/admin/accounts/{account}/deposit`

Role `operator` only. Add units to the account's balance once, as a top-up that survives period
boundaries.

Request `DepositRequest`: `{"units": 1000}`. `204` with no body.

Errors: `400 zero-deposit`, `404 unknown-account`. A deposit that would
overflow the account's balance, deposited total or funding total
(`deposited + overage_recorded + restored`, at most `u64::MAX`) is refused as
`422 balance-overflow` and changes nothing. An amount outside the backend's
unit domain is refused the same way (`u64` for memory, nonnegative `BIGINT`
through `i64::MAX` for PostgreSQL). Never retry the unchanged request.
Backend outages remain `503 storage`.

### `GET /v1/admin/accounts/{account}/usage/{request_id}`

Role `operator` only. One committed charge and its credit, if it has one, from
one consistent read.

`200` with `UsageResponse`:

```json
{"request_id": "…", "account_id": "…", "units": 40,
 "occurred_at": "…", "lease_id": "…", "policy_revision": "…", "key_id": null,
 "failure": null, "credit": null}
```

`lease_id` is `null` for overage. `failure` is the code the event declared, or
`null`; a credit's `authority` is `Operator`, or `Instance` for a reported
failure. `occurred_at` is at microsecond precision.
Errors, checked in this order: `404 unknown-account`; `409 usage-not-recorded`
while no event with this request ID has been ingested; `404 unknown-usage` when
it belongs to another account.

### `POST /v1/admin/accounts/{account}/leases/{lease_id}/restore-forfeited`

Role `operator` only. Return the units an expiry reclaim forfeited on one lease
([restoring forfeited units](FORFEITED_UNITS.md)): the grant less recorded
usage, once. Usage reaching the lease afterwards is refused.

Request `RestoreLeaseRequest`: `{"reason": "…"}`, bounded as a credit's reason.

`200` with `RestoreResponse`:

```json
{"leases": [{"lease_id": "…", "account_id": "…", "units": 100,
             "to_topup": 100, "to_allowance": 0, "expired": 0,
             "actor": "billing-operator", "reason": "…",
             "restored_at": "…", "applied": true}],
 "more": false}
```

A repeat answers `200` with `applied: false` and the original record. Errors:
`404 unknown-account`, `404 unknown-lease` (also another account's lease),
`409 lease-not-reclaimed`, `409 nothing-forfeited`, `422 invalid-reason`.

### `POST /v1/admin/accounts/{account}/restore-forfeited`

Role `operator` only. Restore every reclaimed lease of the account whose expiry
is before `expired_before`, oldest first, at most 100 per call.

Request `RestoreExpiredRequest`: `{"expired_before": "…", "reason": "…"}`.
`200` with `RestoreResponse`, listing the leases this call restored; `more` is
`true` when it stopped at its limit, so repeat the call. Leases already restored
or with nothing left are skipped.

### `POST /v1/admin/accounts/{account}/usage/{request_id}/credit`

Role `operator` only. Credit the charge back to the account, once, for exactly
its recorded units ([crediting a charge](USAGE_CREDITS.md)).

Request `CreditRequest`: `{"reason": "worker crashed after commit"}` — 1 to 512
bytes, not blank, no control characters. No other field is accepted, so a body
naming `units` is `422 invalid-json`.

`200` with `CreditResponse`:

```json
{"applied": true,
 "credit": {"request_id": "…", "account_id": "…", "units": 40,
            "to_topup": 40, "to_allowance": 0, "expired": 0, "forgiven": 0,
            "authority": "Operator", "actor": "billing-operator",
            "reason": "worker crashed after commit", "credited_at": "…"}}
```

A repeat answers `200` with `applied: false` and the original record. The four
destinations add up to `units`. `actor` is the verified identity's name.

Errors: those of the read above, in the same order; `422 invalid-reason`; and
`422 balance-overflow` when the restored units do not fit the account's funding
total, which only the in-memory backend can meet. `503 storage` may conceal a
commit: repeat the call to learn the outcome.

### `POST /v1/admin/accounts/{account}/status`

Set the account's status and republish every live snapshot of the account with
it.

Request `SetStatusRequest`: `{"status": "Active"}` — `Active`, `Suspended` or
`Closed`.

`200` with `SetStatusResponse`: `republished` is the number of live snapshots
rewritten; `unreadable` is the number of those rows that could not be decoded.
Instances withdraw those principals at their next refresh and deny them,
whatever the new status permits. To repair one, publish a valid snapshot above
its new generation; the server's `restamped snapshot does not decode` warnings
name them. See
[unreadable snapshots](SNAPSHOT_OPERATIONS.md#unreadable-snapshots).

```json
{"republished": 2, "unreadable": 0}
```

An operator's status is recorded as an operator hold: a provisioner cannot
change it.

Errors: `404 unknown-account`, `409 account-closed`; for a provisioner,
`403 scope-forbidden` for anything but `Active`, `403 account-not-provisioned` or
`403 account-not-owned`
and `403 operator-hold`.

### `POST /v1/admin/accounts/{account}/capacity-class`

Set the account's execution-capacity class and republish its live snapshots.

Request `SetCapacityClassRequest`: `{"capacity_class": "BestEffort"}` —
`Assured` or `BestEffort`. `200` with `SetStatusResponse`, as for status.

An operator's class, a repeat included, is recorded as an operator hold: a
provisioner whose grant lists that class may repeat it, which changes nothing,
but not change it (#186). A class the grant does not list is refused
`403 scope-forbidden` before the hold is consulted, even when it is the one the
account holds.

Errors: `404 unknown-account`, `409 account-closed`; for a provisioner,
`403 scope-forbidden` for a class its identity does not list,
`403 account-not-provisioned` or `403 account-not-owned`, and
`403 operator-hold` for a class other than the one an operator set.

## Credential administration

### `POST /v1/admin/accounts/{account}/limits`

Roles `operator` and `provisioner`. Replace the limits the account owns, which every one of its
principals' snapshots carries: the weighted rate, the request rate and the
account concurrency ceiling. The batch cap and the per-principal ceiling are
each snapshot's own.

The first published snapshot initializes these if the account has no
limits yet. Afterwards a publication
carrying different ones is refused, and this route is how they change. It
raises the account's limits revision and republishes every live snapshot at its
next generation. Instances enforce the newest revision, whatever order the
snapshots reach them in.

For a provisioner, the entire account-wide limits value must match a single
template from that identity's `allowed_policy_templates`. The server checks
this before reading the account. The identity must own the account under the
usual [provisioner scope](#the-provisioner-scope). After an explicit operator
write, including a repeat, a provisioner may only repeat those limits while
they are still granted. Snapshot publication can initialize account limits.
Only the explicit limits write establishes the limits hold.

The body names the account's members of a snapshot's `limits` object. Omit a
request rate or the concurrency ceiling to have none. An enabled rate,
`rate_units_per_second` or `request_rate_per_second`, is at most 1,000,000,000
a second: the rate buckets refill at most once a nanosecond, so a faster rate
could not be enforced as written.

```json
{"rate_units_per_second": 1000, "rate_burst_units": 2000,
 "request_rate_per_second": 100, "request_burst": 200,
 "max_concurrent_requests": 32}
```

`200` with `{"republished": 2, "unreadable": 0}`; setting the limits the account
already holds answers zeroes. An operator repeat sets `limits_held` without
advancing the revision. A provisioner's change is refused with
`403 operator-hold` while `limits_held` or `key_policy_held` is set; repeating
the current limits succeeds. The route restamps only the account-wide members
of each live snapshot, so rebind each credential to the matching template
afterwards. The audit receipt records the role and both limits
states, including the hold and revision. Here `unreadable` counts live snapshots that do
not decode: they are left as they are, and are not part of `republished`.

Errors: `404 unknown-account`, `409 account-closed`, and
`422 invalid-snapshot-limits` when an enabled rate refills faster than
1,000,000,000 a second (`MAX_RATE_PER_SECOND`, the most the rate buckets
enforce), checked before the account is read, or when a live snapshot could not
carry the new limits, because its principal ceiling would not fit or its
largest quote would exceed the burst. Nothing changes in either case; in the
second the title names the principal. Provisioner errors are
`403 scope-forbidden` for limits outside the template grant,
`403 account-not-provisioned` or `403 account-not-owned` for ownership, and
`403 operator-hold` when approved limits differ from the operator's.

### `POST /v1/admin/accounts/{account}/keys`

Roles `operator` and `provisioner`. Issue a credential. The response is the only time its secret
is disclosed.

Request `IssueKeyRequest`. The caller chooses `key_id`; `max_active_keys` is
the caller's bound on the account's live credentials; `not_after` is optional.

```json
{"key_id": "…", "max_active_keys": 3, "not_after": "2027-01-01T00:00:00Z"}
```

`201` with `IssuedKeyResponse`:

```json
{"key_id": "…", "secret": "…64 hex…", "not_after": "2027-01-01T00:00:00Z"}
```

Errors: `404 unknown-account`, `409 credential-exists`,
`409 active-key-limit`, `501 issuance-unsupported` when the server has no
credential issuer, `503 entropy-unavailable`, `500 issuer-misconfigured`; for
a provisioner, `404 unknown-account` and `403 account-not-provisioned` or `403 account-not-owned`, checked
before anything is minted.

### `GET /v1/admin/accounts/{account}/keys`

Roles `operator` and `provisioner`. One page of the account's credentials,
revoked and expired ones included: metadata only, never a secret, digest or
principal. Query: `after` and `limit`, as for `GET /v1/keys`. An existing account
with no matching credentials answers an empty page. An unknown account returns
`404 unknown-account`; existence and the page are read in one store operation.

`200` with `AccountKeysResponse`, whose entries are `AccountKeyResponse`.
`next_after` is `null` on the last page, and only that says a page is the last:
a page can list fewer than `limit` credentials, or none, and continue.

Two further fields appear only when there is damage to report. `unreadable` lists
the account's credentials in the page's range whose metadata the server cannot
read, in increasing order; they count towards `limit`, and the `DELETE` below
accepts their ids. `unnamed_unreadable`, on the first page, counts the account's
rows whose id cannot be read either. See
[unreadable credentials](CREDENTIAL_PROJECTION.md#unreadable-credentials).

```json
{"as_of": "…", "keys": [{"key_id": "…", "not_after": null,
  "revoked_at": null, "live": true}], "next_after": null}
```

Errors: `400 invalid-query`, `422 invalid-limit`, `404 unknown-account`;
for a provisioner, `403 account-not-provisioned` or `403 account-not-owned`.

### `DELETE /v1/admin/accounts/{account}/keys/{key}`

Roles `operator` and `provisioner`. Revoke one of the account's credentials. Revocation leaves its
bound snapshot in place; withdraw that with the `DELETE` below.

`200` with `RevokeKeyResponse`. `retired: false` means it was already revoked.

```json
{"key_id": "…", "retired": true}
```

Errors: `404 unknown-credential`, including for another account's key; for a
provisioner, `404 unknown-account` and `403 account-not-provisioned` or `403 account-not-owned`.

### `PUT /v1/admin/accounts/{account}/keys/{key}/snapshot`

Roles `operator` and `provisioner`. Publish the snapshot one credential
authorizes against. The
server resolves the principal from its own key record, and fills in the
snapshot's `key_id` when it is unset.

Request `PublishSnapshotRequest`: `{"snapshot": { … }}`, an `AccountSnapshot`.
`204` with no body. For an operator, a generation at or below the stored one
changes nothing and still answers `204`.

For a provisioner, the submitted `generation` is ignored. The store assigns 1
on first publication, then the stored live snapshot or tombstone's generation
plus one, atomically with publication. Repeats receive a fresh generation;
concurrent writes are ordered by the store, so a retry can replace a newer
policy. Serialize policy updates per key when their order matters. The audit
receipt records the allocated generation. Arbitrary caller-selected jumps
cannot exhaust the counter and obstruct operator suspension, closure or
capacity-class changes. Exhaustion of the stored counter returns `503 storage`
without a publication; the generation never wraps or resets.

An operator's publication that writes holds every credential policy of the
account against the provisioner (#186), those of credentials issued later
included. One at or below the stored generation writes nothing, the hold
included.

Errors: `404 unknown-credential`, `409 credential-retired`,
`422 invalid-credential-binding`, `422 invalid-snapshot-limits`, for an operator
`422 generation-out-of-range` for a generation outside the backend's domain
(`i64::MAX` on PostgreSQL),
`409 snapshot-status-mismatch`, `409 snapshot-capacity-class-mismatch`,
`409 snapshot-account-limits-mismatch`; for a
provisioner, `403 scope-forbidden` for a snapshot outside its approved templates
(including `Elastic` enforcement),
`404 unknown-account`, `403 account-not-provisioned` or `403 account-not-owned`,
and `403 operator-hold` once an operator has written any of the account's
credential policies.

### `DELETE /v1/admin/accounts/{account}/keys/{key}/snapshot`

Roles `operator` and `provisioner`. Withdraw the snapshot bound to one
credential, revoked or not. `204` with no body.

An operator's withdrawal, a repeat included, holds every credential policy of
the account, as its publication does (#186). Withdrawing a credential that
never had a policy records nothing.

Errors: `404 unknown-credential`; for a provisioner, `404 unknown-account`,
`403 account-not-provisioned` or `403 account-not-owned`, and
`403 operator-hold` for a live policy of a held account; withdrawing an already
withdrawn policy answers `204` and changes nothing.

## Principal snapshots

For embedders that derive principals themselves. The key-bound routes above are
the supported path for credentials this server issues.

### `PUT /v1/admin/snapshots/{principal}`

Role `operator` only. Publish a principal's snapshot, generation-monotonically.

Request `PublishSnapshotRequest`. `204` with no body.

Errors: `422 invalid-snapshot-limits`, `422 invalid-credential-binding` when the
snapshot names a `key_id` that does not bind this principal and account, or
names an account other than that of the credential stating the principal,
`422 generation-out-of-range` for a generation outside the backend's domain,
`409 snapshot-status-mismatch`, `409 snapshot-capacity-class-mismatch`,
`409 snapshot-account-limits-mismatch`, and
`404 unknown-account` when the snapshot names an account that has not been
created.

When a credential states the principal, the snapshot must name that
credential's account, whether or not it states `key_id`, or it answers
`422 invalid-credential-binding`. A publication that writes then holds the
account's credential policies against its provisioner (#186).

### `DELETE /v1/admin/snapshots/{principal}`

Role `operator`. Withdraw a principal's snapshot, replacing it with a tombstone
at the same generation, which instances observe as `410 revoked-principal`.
`204` with no body. A principal with no live snapshot is left unchanged and
also answers `204`. Withdrawing a snapshot, or a tombstone again, holds the
credential policies of the account whose credential states the principal, if
any, as the credential's route does (#186).

Errors: only the common ones.

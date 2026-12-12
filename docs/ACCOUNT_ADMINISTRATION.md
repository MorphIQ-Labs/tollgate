# Account, budget and credential administration

An application backend provisions and inspects one customer account over HTTP:
its status and capacity class, its periodic allowance, its funding position,
and the credentials it authenticates with. Tollgate owns generic accounts,
credential lifecycle and quota accounting. The application owns customer
login, consent, plan names, prices and billing, and supplies resolved generic
policy values — an allowance in `CostUnits`, a credential limit — rather than
its own vocabulary.

This is the supported alternative to reaching into Tollgate's tables or
re-implementing credential and budget authority in a second service (GL-121).

## Authority and transport

Every route below admits the **operator** role from the
[control-plane security runbook](CONTROL_PLANE_SECURITY.md), and every route
but `deposit` and the [usage and credit routes](USAGE_CREDITS.md) also admits the
**provisioner** role. An instance credential
authenticates the request path and cannot administer accounts: it must not
reach a customer's funding position or credential list. Anonymous callers are
refused. TLS is required outside loopback.

A self-service signup service should hold a **provisioner**, not an operator.
It can run this whole sequence except deposits, and nothing else: it funds an
account at most its ceiling per billing cycle and one calendar allowance per
calendar period, and it cannot credit a charge, suspend or close one, grant a capacity class
its identity does not list (`Assured` by default), set a budget above its
`max_budget_allowance`, publish an `Elastic` snapshot, or touch an account an
operator created, one recorded as another provisioner identity's, or one with no
recorded creator unless the manifest makes it their owner. An operator's suspension holds against it — a customer cannot
undo an abuse suspension by retrying signup. The
[provisioner scope](HTTP_API.md#the-provisioner-scope) lists every limit;
each refusal is `403` and is audited.

Identifiers — `account_id`, `key_id` — are 32 lowercase hexadecimal
characters, as elsewhere in this API.

## The provisioning sequence

Each step is safe to repeat. A caller that loses a response resends the same
request; none of these steps creates a second account, funds a period twice, or
discloses a secret again.

**1. Create the account.** `POST /v1/admin/accounts`

```json
{ "account_id": "…32 hex…", "initial_balance": 0, "status": "Suspended" }
```

`201` on creation, `409 account-exists` if it already exists — which is the
retry answer, not a failure: the account is there and creation is never
destructive. An operator's creation assigns `CapacityClass::Assured`; step 2
changes it if the plan calls for something else. A provisioner must send
exactly this body — zero balance, `Suspended` — and its account is created
`BestEffort`, so step 2 is needed only for a plan with another class.

Create suspended and activate in step 4, so an account cannot lease before its
budget and credentials exist.

**2. Set the capacity class**, if the account does not already have the
plan's class. A provisioner may set any class its identity's
`allowed_capacity_classes` lists, `BestEffort` alone by default (#186), and
gets `403 scope-forbidden` for any other. Once an operator sets an account's
class, a provisioner may only repeat it, and only if its grant lists that
class; an unlisted one is `403 scope-forbidden` first, whatever the account
holds. Any other class is refused with `403 operator-hold`, and the class is
the operator's to manage from then on.
`POST /v1/admin/accounts/{account}/capacity-class` with
`{"capacity_class": "BestEffort"}`. Idempotent; the response reports how many
live snapshots the change republished.

**3. Set the periodic allowance.**
`PUT /v1/admin/accounts/{account}/budget`

```json
{ "budget": { "allowance": 500, "period": "UtcCalendarMonth", "rollover": "None" } }
```

The response reports both states, so a repeat is visibly a no-op:

```json
{ "previous": null, "current": { "allowance": 500, … } }
```

Once an operator sets an account's schedule, a provisioner may only repeat it:
any other schedule, or clearing it, is refused with `403 operator-hold`, and the
schedule is the operator's to manage from then on (#186). Credential policy is
held for the whole account: once an operator publishes or withdraws any of its
credentials' policies, a provisioner can write none of them, a new
credential's included. It can still issue and revoke credentials.

An account's lifetime funding (`deposited + overage_recorded + restored`) is bounded: at
most `u64::MAX`, and on PostgreSQL each of the three counters is also at most
`i64::MAX`. A schedule whose next allowance would pass that bound is accepted
but never funded: every rollover pass leaves that account on last period's
allowance, crosses every other account, and warns with its id. The warning
carries `refused_accounts` (how many it names), `accounts` (their ids, oldest
boundary first, at most one batch of 256) and `more_refused` (`true` when more
accounts are refused than it names; they appear as the named ones are fixed).
It repeats on every pass until you set a smaller allowance on the account or
clear its schedule; the next pass then crosses it, or stops selecting it. Until
then the account keeps spending the balance it holds, and its unspent allowance
does not expire. A direct embedder's `PeriodRoller` warns the same way and holds
`last_successful_cutoff` back.

`"budget": null` clears the schedule. That is **not** the same as an allowance
of zero: `null` means the balance does not expire, zero means the account is
funded nothing each period. The `budget` field must be present:
`{}` is rejected as `422 invalid-json` and preserves the existing schedule.
Concurrent updates report the predecessor captured under the account lock.

**A one-off deposit is not a substitute for an allowance.**
`POST /v1/admin/accounts/{account}/deposit` adds units once; a schedule funds
the account at every period boundary and expires what the previous period did
not spend. Setting a schedule deposits nothing by itself — the first funding
arrives at the next boundary — so an account that must be usable immediately
needs both.

**Paid plans: billing-cycle periods (#186).** A subscription renews on the
customer's own date, not the 1st. Give such an account
`"period": "BillingCycle"` and start each period when your billing system
reports a paid invoice:

```json
POST /v1/admin/accounts/{account}/budget/periods
{ "period_id": "in_1QXa2b", "ends_at": "2027-01-06T00:00:00Z" }
```

The first start of a cycle expires what the previous period left, keeps
top-ups, and deposits the schedule's allowance in its place, never beside it.
**A cycle funds at most its highest allowance:** until its end, every further
start amends it, depositing only an increase in the plan's allowance. Use the
invoice id as `period_id`: a webhook delivered twice, or by two replicas at
once, funds the account once. Set `ends_at` to the end of the paid period, at
most 45 days ahead. Each new cycle must end at least 27 days after the previous
one, so plans are monthly; a first period may be shorter, such as one aligning
a subscription to the 1st, but weekly plans are refused. If no new cycle starts by then, the allowance expires and
nothing replaces it, so a subscription that stops paying stops funding the
account.

- **Renewal:** start the next period once the current one has ended. One that
  arrives earlier answers `409 billing-cycle-open`; retry after the account's
  `billing_period_end`. A renewal that moves to a higher plan should also wait
  for that end. Started early, it is taken as an upgrade that resets the
  billing date: it opens the new cycle at once, so what was left of the old
  one expires early.
- **Upgrade:** set the new schedule, then start the period the upgrade invoice
  pays for, with the `ends_at` the billing system gives it. An upgrade is
  never refused for its timing, and tollgate follows the billing system:
  - **Billing date kept** (`ends_at` equal to the account's
    `billing_period_end`): the billing system charges the prorated
    difference, so the start adds the difference between the plans and the
    renewal date stays (`outcome: "amended"`).
  - **Billing date reset** (`ends_at` later than `billing_period_end`): the
    billing system charges a full new period, so the start opens a new cycle
    now (`outcome: "started"`): what was left of the old allowance expires,
    the full new allowance is deposited, top-ups are kept, and leases from the
    old period lapse. However late in the cycle it comes, it is not refused as
    an early renewal; only an `ends_at` more than 45 days from the upgrade is
    refused. The next renewal must end at least 27 days after the new date.

  A second upgrade in the same period is handled the same way. Repeating a
  reset at a plan no higher than the current one is not an upgrade: it moves
  the end but deposits nothing.
- **Downgrade:** set the smaller schedule. The current cycle keeps what it has,
  and the next renewal deposits the smaller allowance.
- **Cancel immediately:** set a calendar schedule, such as a free plan's
  monthly allowance, or `null`. The paid allowance expires at once and nothing
  is deposited. The rollover funds the calendar schedule at the first month
  boundary after the account's period start (`period_start` on the account
  read): on its next pass if that start lies in an earlier month, and
  otherwise on the 1st. The start is, for example the open cycle's start, a closed cycle's end, or a calendar boundary the rollover crossed after an earlier exit; so a
  cancellation after a cycle ended this month waits for the 1st. Prefer cancelling at the period's
  end: the subscription then simply does not renew.
- **Resubscribe within the cycle:** the cycle's bound survives a cancellation,
  so a new subscription before the old cycle ends at a plan no higher than
  that cycle's deposits nothing, and its end extends the cycle, re-anchoring it
  at the new subscription when that end is more than 45 days from the cycle's
  start. One at a higher plan ending later than the old cycle is an upgrade
  that resets the billing date, and opens a new cycle with its full
  allowance.
  One ending 27 days or more after the old cycle, at a plan no higher than the
  old cycle's, is the next cycle and answers `409 billing-cycle-open` until the
  old one ends. One ending before the old
  cycle does, such as a first period aligned to the 1st, is refused as
  `409 billing-period-superseded`, and its renewal can be refused too while it
  ends less than 27 days after the old cycle. In both cases an operator can
  deposit units for the refunded customer; cancelling at the period's end
  avoids them.
- **Late webhooks:** an `ends_at` before the open cycle's, or no later than an
  ended cycle's, is a late event and answers `409 billing-period-superseded`.
  `GET /v1/admin/accounts/{account}` reports the cycle's `billing_period_end`.

A provisioner may start periods only on its own accounts, and only while the
schedule's allowance is within its `max_budget_allowance`. It may cancel
immediately only from a cycle its own starts funded: while a cycle an
operator's start opened or amended is open, the provisioner's cancellation
answers `403 operator-hold`, because it would expire what the operator funded.

A cycle records at most 64 starts. A billing system sending more, such as a
looping webhook with fresh ids, answers `409 billing-cycle-full` until the
cycle ends; an operator can deposit meanwhile.

**4. Activate.** `POST /v1/admin/accounts/{account}/status` with
`{"status": "Active"}`. Idempotent. `Closed` is terminal: no transition leaves
it, and the request is refused with `409 account-closed`. A provisioner's
activation is refused with `403 operator-hold` when an operator set the
account's current status — typically an abuse suspension — and only an
operator can lift it.

**5. Issue a credential.** See below. Do this last: a credential that exists
before the account is active authenticates into denials.

**6. Bind its policy.** `PUT /v1/admin/accounts/{account}/keys/{key}/snapshot`
publishes the snapshot the credential authorizes against. See
[binding a policy](#binding-a-policy). Until this step the credential
authenticates, but no snapshot authorizes it.

## Account limits

An account owns its weighted rate, its request rate and its concurrency
ceiling: every principal's snapshot carries the same ones, because instances
enforce them through state the principals share. The batch cap and the
per-principal ceiling stay each snapshot's own.

The first snapshot for an account with unset limits initializes them. To
set or change them,
call `POST /v1/admin/accounts/{account}/limits`. An operator can supply any
valid limits. A provisioner can supply the exact account-wide limits from one
of its approved templates for an account it owns. A plan change can then
rebind the keys to the new template.

Changing limits republishes every live snapshot for the account, including
operator-published ones. A publication carrying different account limits is
refused. If any live snapshot cannot carry the new limits, the change is
refused in full and the error names that principal. Publish a compatible
snapshot for that principal or revoke it, then retry.

An explicit operator limits write establishes `limits_held`, even when the
operator repeats the current value. A credential policy an operator published
(`key_policy_held`) holds the limits as well, because they are stamped into
every live snapshot. Against either hold a provisioner may repeat the current
limits if an approved template grants them, and cannot change them.

A provisioner's change restamps only the account-wide limits. Each credential
keeps its own policy until it is rebound, so rebind every credential to the
new plan's template immediately after the change; between the two a snapshot
pairs the new limits with the previous template's other fields. See the
[HTTP reference](HTTP_API.md).

## Issuing a credential

`POST /v1/admin/accounts/{account}/keys`

```json
{ "key_id": "…32 hex, chosen by you…", "max_active_keys": 3,
  "not_after": "2027-01-01T00:00:00Z" }
```

`201` with the secret, **disclosed exactly once**:

```json
{ "key_id": "…", "secret": "…hex…", "not_after": "2027-01-01T00:00:00Z" }
```

**`secret` is the credential exactly as it is presented**: 64 lowercase
hexadecimal characters, which the owner sends verbatim — for example as
`Authorization: Bearer <secret>`. Do not decode it. The stored digest covers
these characters, and a verifier is handed the same bytes.

**The caller chooses `key_id`, and that choice is the retry contract.** Generate
an unguessable one — a v4 UUID — and keep it until the call is acknowledged.
Resending the same request answers `409 credential-exists`, which is true and
discloses nothing: your first call succeeded.

**Nothing can return that secret again.** What Tollgate stores is an HMAC of
it; the secret is not recoverable from anything retained, by anyone, including
an operator with database access. If you lose it, revoke the credential and
issue a new one under a new `key_id`. There is no reissue, and no endpoint that
re-reveals.

Order inside the server is mint, store, return. A crash between minting and
storing loses a secret nobody has ever seen. The reverse would hand out a
credential the server has no record of, which no reconciliation could repair.

`max_active_keys` is your policy, enforced atomically against concurrent
issuers — two requests racing for the last place do not both win.
`409 active-key-limit` means the account already holds that many *live*
credentials; revoked and expired ones do not count, so an account cannot be
stranded behind credentials nobody can authenticate with.

### Listing

`GET /v1/admin/accounts/{account}/keys?after=…&limit=…`

```json
{ "as_of": "…", "keys": [ { "key_id": "…", "not_after": null,
  "revoked_at": null, "live": true } ], "next_after": null }
```

Metadata only. **No secret, no verifier digest, and no principal** — the
principal is the digest's leading 128 bits, so returning it would disclose half
of what the verifier compares against. `key_id` is the non-secret handle, and
the only one you need: it is what revocation names and what an audit shows.

Revoked and expired credentials are listed, and distinguishable: `revoked_at`
says an operator withdrew it, `not_after` says it lapsed on its own. `live` is
derived against `as_of` so you need not re-implement the rule; it reflects the
credential's lifecycle, not the stored identity the
[credential feed](CREDENTIAL_PROJECTION.md#unreadable-credentials) checks. Page
with `next_after`; `null` means this page is the last. Do not infer that from the
number of keys: a damaged row is named in `unreadable` instead of listed, so a
page can be short, or empty, and continue. Revoke it by that id.
`limit` must be between 1 and 4096. Malformed cursors or query values return
`400 invalid-query`; zero or oversized limits return `422 invalid-limit`.
These are client errors and do not trigger a store read or backend diagnostic.

### Revoking

`DELETE /v1/admin/accounts/{account}/keys/{key}` → `{"key_id": "…",
"retired": true}`.

`retired: false` means it was already revoked. That is a success, not an error —
your intent is satisfied — but the distinction is what an audit needs.
Audit resources identify `{account}/keys/{key}`. Confirmed issuance records
`Absent` to `Credential { account_id, key_id, revoked: false }`; first retirement
changes `revoked` to `true`, and repeated retirement records equal states. These
receipts come from the store's mutation lock, not a separate HTTP read. An
unrevoked credential may still be expired. No secret, digest or principal is
included in the audit receipt.

**Revocation is bound to the account in the path.** A `key_id` belonging to
another account answers `404 unknown-credential` and revokes nothing. You
cannot retire another customer's credential by guessing or mistyping an id.

**Revoking a key is two calls.** Revocation retires the credential but leaves
its bound snapshot in place. A new verification fails once an instance's next key
refresh succeeds, but a session that had already verified the credential keeps
being admitted until that proof's deadline (at most `max_age` after the fetch it
came from), because the snapshot is still a positive grant. Follow every
revocation with `DELETE /v1/admin/accounts/{account}/keys/{key}/snapshot`: it
withdraws the grant, so warm sessions are refused at the next snapshot refresh
too.

Revocation is terminal and generation-ordered. It is **not** instant across a
fleet: serving instances hold a projection and converge at their next refresh.
See the [credential projection](CREDENTIAL_PROJECTION.md) runbook for that
window. Treat revocation as "no new sessions promptly", not "every in-flight
request stops now".

### Binding a policy

`PUT /v1/admin/accounts/{account}/keys/{key}/snapshot` with
`{"snapshot": { … }}` → `204`. `DELETE` on the same path withdraws it → `204`.

You name the credential by the handles you already hold. The server resolves
its principal from its own key record, and the principal never appears in a
request, response or audit. The principal routes
(`PUT`/`DELETE /v1/admin/snapshots/{principal}`) remain for embedders that
derive principals themselves.

- **Bound to the key in the path.** Leave the snapshot's `key_id` unset and the
  server fills it in, or state the path's key. A snapshot that names a different
  key, or another account, answers `422 invalid-credential-binding` and
  publishes nothing.
- **Bound to the account in the path.** Another account's `key_id` answers
  `404 unknown-credential`, as revocation does.
- **The ledger owns status, capacity class and account limits.** A snapshot
  must carry the account's current values (`409 snapshot-status-mismatch`,
  `409 snapshot-capacity-class-mismatch`,
  `409 snapshot-account-limits-mismatch`). The first publication can
  initialize unset [account limits](#account-limits). The server stamps the
  budget and the limits revision.
- **Retired credentials are never granted a policy again.** `PUT` on a revoked
  key answers `409 credential-retired`. `DELETE` still works, and is how you
  finish revoking it. An expired but unrevoked key may still be published.
- **Generations only move forward.** A publish at or below the stored generation
  answers `204` and changes nothing: the audit receipt records equal
  `before` and `after`. After a withdrawal, only a strictly higher generation
  republishes. Increase the generation on every policy change.

Audit resources identify `{account}/keys/{key}/snapshot`, with actions
`publish_key_snapshot` and `remove_key_snapshot`. Receipts record the snapshot's
generation and whether it is withdrawn, and never a principal.

## Reading an account

`GET /v1/admin/accounts/{account}`

```json
{ "account_id": "…", "as_of": "…", "status": "Active",
  "capacity_class": "Assured", "origin": "Operator", "status_set_by": "Operator",
  "capacity_class_held": false, "limits_held": false, "budget_held": false, "key_policy_held": false,
  "created_by": null, "budget": { … }, "period_start": "…",
  "balance": 600, "outstanding_lease_grants": 400, "settled_usage": 0,
  "expired_allowance": 0, "settlement_loss": 0,
  "deposited": 1000, "overage_recorded": 0,
  "restored": 0, "overage_forgiven": 0 }
```

`origin` names the authority that created the account and `status_set_by` the
one that set its current status, each `Operator` or `Provisioner`.
`capacity_class_held`, `limits_held`, `budget_held` and `key_policy_held` say whether an
operator has set the class, the account limits, the schedule or any credential
policy, holding it against a provisioner.
`created_by` names the provisioner identity that created it, or is `null`
(#187). They are what a provisioner's scope and an operator hold are decided
from.

Authoritative as of `as_of`, from one consistent backend snapshot, so the
figures agree with each other. It is **not a live feed**: an admission
committed a millisecond later is not in it, and two reads are two instants.
`404 unknown-account` for an account that does not exist — never a zeroed body,
because "does not exist" and "exists with no funding" are different answers.

All counts are `CostUnits`: whole units, never fractional, never a currency.
Converting to money is your job, with your prices.

### Balance is not a bill

A falling `balance` is not spend. It falls for three unrelated reasons, and
only one of them is billable:

| field | meaning | billable |
| --- | --- | --- |
| `outstanding_lease_grants` | capacity out on a lease that has not settled | no |
| `settled_usage` | actually consumed | **yes** |
| `expired_allowance` | taken back when a budget period closed | no |
| `settlement_loss` | granted but unaccounted for at settlement | no |

A dashboard that shows depletion as usage will overstate what a customer owes,
by exactly the capacity they are currently holding. `settled_usage` is the
usage number.

`deposited`, `overage_recorded` and `restored` are the left side of the funding
equation whose right side is `balance + outstanding_lease_grants +
settled_usage + settlement_loss + expired_allowance`. It holds exactly; a caller
may check it.

`restored` is units returned by compensating credits against committed charges,
and `overage_forgiven` is overage such a credit has cancelled, which is not part
of the equation. `settled_usage` and `overage_recorded` stay gross: net of
credits, an account owes for `settled_usage - restored - overage_forgiven`.
Both are written only by a [compensating credit](USAGE_CREDITS.md), which is how
a charge for work the operator failed to deliver is given back. Do not use a
deposit for that: it names no charge, credits twice when retried and gives back
durable units for expiring spend.

**Unobserved activity.** Work admitted against a live lease is inside
`outstanding_lease_grants` until that lease settles — it is neither in
`settled_usage` nor lost. An account with outstanding grants has usage not yet
attributable, and a bill drawn before those leases settle is provisional.

## Errors

Every failure is RFC 7807 with a stable `code`. Retry behaviour by class:

| code | status | meaning | retry |
| --- | --- | --- | --- |
| `invalid-json` | 422 | malformed body or missing required budget field | no — fix the body |
| `invalid-query` | 400 | malformed or unsupported query | no — fix the query |
| `invalid-limit` | 422 | credential page limit outside 1–4096 | no — fix the limit |
| `unknown-account` | 404 | no such account | no — fix the id |
| `account-exists` | 409 | already created | no — you are done |
| `account-closed` | 409 | terminal status | no |
| `credential-exists` | 409 | this `key_id` is recorded | no — your call worked |
| `active-key-limit` | 409 | at the supplied bound | no — revoke first |
| `unknown-credential` | 404 | not this account's credential | no |
| `credential-retired` | 409 | a revoked credential cannot be bound to a policy | no — issue a new one |
| `invalid-credential-binding` | 422 | the snapshot names another key or account | no — fix the body |
| `invalid-snapshot-limits` | 422 | the snapshot's limits cannot be enforced, such as an enabled rate above 1,000,000,000 a second | no — fix the body |
| `snapshot-status-mismatch` | 409 | the snapshot's status disagrees with the ledger | no — use the status route |
| `snapshot-capacity-class-mismatch` | 409 | the snapshot's class disagrees with the ledger | no — use the class route |
| `snapshot-account-limits-mismatch` | 409 | the snapshot's account limits differ from the account's | with the account's limits, or after changing them |
| `issuance-unsupported` | 501 | this deployment does not issue | no — see below |
| `entropy-unavailable` | 503 | no credential entropy | yes, with backoff |
| `issuer-misconfigured` | 500 | an embedder's issuer minted a secret that is not presentable text, or a principal its digest does not name; nothing was stored | no — fix the issuer |
| `storage` | 503 | backend unavailable | yes, with backoff |

State conflicts return 409: those requests are well-formed. Invalid bodies and
limits return 422; malformed queries return 400. Secrets and digest material never appear in an
error body or a log line.

## Deployment

**Issuance requires a configured credential issuer.** The `tollgate-server`
binary issues only when its security manifest names one:
`"issuer": {"secret_file": "issuer.secret"}`. See
[credential issuer](CONTROL_PLANE_SECURITY.md#credential-issuer) for the format,
validation, reload and rotation rules. Without it, issuance answers
`501 issuance-unsupported`. That default is deliberate: an instance that only
verifies should not hold the capability to create credentials. The registry the
server builds for control-plane bearers is never used for issuance, because its
secret is regenerated at every start — the wrong authority and the wrong
lifetime for a credential a customer keeps. Embedders that build their own
server still pass any `CredentialIssuer` through `ServerState::issuer`, for
example an HSM- or KMS-backed one. **Every other route on this page works
without an issuer.**

**Credentials are digested as presented.** Releases before this one disclosed
the secret as hex but digested the 32 bytes it encodes, so a credential they
issued verified only for a caller that hex-decoded the presented value. A
verifier that forwards the presented text, like the reference embedder, refused
every such credential. Credentials issued now verify as presented. Re-issue any
credential minted by an earlier `tollgate-server` and revoke the old one.

**Migration `0034`** adds the operator hold for account limits. Before serving
provisioner limits changes, complete the [limits hold rollout](CONTROL_PLANE_SECURITY.md#rolling-out-the-limits-hold).

**Migration `0025`** adds the account's limits and their revision. When a
server first starts on it, each account with live snapshots takes the limits of
the one at the highest generation, and every other is republished to match. A
warning with `differing` names the principals that disagreed: check those
accounts and set their limits if the wrong one was chosen. An account whose
snapshots cannot all carry those limits is reported as an error and left as it
was until its limits are set or it is republished. Upgrade every server before
changing any account's limits: an earlier one publishes without comparing them,
and its snapshots carry no revision, so upgraded instances order them below any
stamped one. A publisher that changes limits by publishing must call the limits
route instead.

**Migration `0019`** adds `(account_id, key_id)` to the credential table for
the account-scoped listing. Additive and forward-only: no data change, safe to
apply before the code that uses it, and harmless if the deployment is rolled
back.

**`Backend` now requires `KeyDirectory`.** A server administers credentials as
well as projecting them. `HttpStore` implements `KeySource` but not
`KeyDirectory` — correctly, since it is a client of a server rather than the
authority behind one — so it cannot back a server. No in-tree backend is
affected.

**`KeyDirectory` requires `publish_key_snapshot` and `remove_key_snapshot`.**
Key-bound binding must resolve the principal, check retirement and publish in
one indivisible step, so a backend implements it rather than a caller composing
reads. This is breaking for implementations outside this repository;
`MemoryStore` and `PostgresStore` implement both. No migration: the lookup uses
the `(account_id, key_id)` index from `0019`.

## Conformance

A consumer adapter should pin an exact Tollgate release tag and verify, against
that tag, that:

1. repeating each provisioning step changes nothing and reports the repeat;
2. a lost issuance response resent with the same `key_id` answers `409` and
   discloses no secret;
3. a listing contains no `secret`, `digest` or `principal` field;
4. revoking another account's `key_id` answers `404` and leaves it live;
5. `settled_usage` stays zero while a lease is outstanding, and the funding
   equation holds across the grant;
6. a policy binds by `(account_id, key_id)` without the caller handling a
   principal; another account's key answers `404`; a revoked key answers
   `409 credential-retired`, and revoking a key is followed by withdrawing its
   policy.

`crates/tollgate-server/tests/api.rs` exercises 1–6 against the in-process
router, with the issuer built through the same manifest path the binary uses.
It is the executable reference for the expected status codes and bodies.
`crates/tollgate-server/tests/backend_features.rs` runs issuance, verification,
binding and revocation against the stock binary.

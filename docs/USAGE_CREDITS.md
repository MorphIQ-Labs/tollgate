# Crediting a committed charge

A charge commits when execution starts and is never cancelled. When the work then
fails for a reason the operator is responsible for, the operator can **credit**
the charge: a second record that offsets it. The usage event stays as it was.
The contract is [invariant 44](../INVARIANTS.md).

## Issuing a credit

Both routes admit the `operator` role only. A credit is funding, so neither an
application instance nor a provisioner may issue one.

Name the charge by its account and the usage event's request ID, which is the ID
the application passed to `commit`.

```sh
# Read the charge, and its credit if it has one.
curl -H "Authorization: Bearer $OPERATOR_TOKEN" \
  "$CONTROL_PLANE/v1/admin/accounts/$ACCOUNT/usage/$REQUEST_ID"

# Credit it.
curl -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"reason": "worker crashed after commit"}' \
  "$CONTROL_PLANE/v1/admin/accounts/$ACCOUNT/usage/$REQUEST_ID/credit"
```

The request carries a reason and nothing else: 1 to 512 bytes, not blank, with no
control characters. The amount is the event's recorded units; a body naming
`units` is refused. Partial credits do not exist. Do not put credentials or
customer data in the reason: it is stored and returned to every operator who
reads the charge.

A Rust embedder over a store calls `AdminStore::credit_usage` and
`AdminStore::recorded_charge`, supplying the actor's name and its own audit
trail.

## Retrying

A credit is applied **at most once** per event. Repeating the call, with any
reason, answers `200` with `applied: false` and the original record, so a caller
that lost a response repeats it and reads what happened.

| answer | meaning | what to do |
| --- | --- | --- |
| `404 unknown-account` | no such account | fix the ID |
| `409 usage-not-recorded` | no event with this request ID has been ingested | retry later, with backoff |
| `404 unknown-usage` | the event belongs to another account | fix the account or request ID |
| `422 invalid-reason` | the reason is blank, too long or has control characters | fix the reason |
| `422 balance-overflow` | the restored units would not fit the account's funding total (in-memory backend only) | nothing to retry |
| `503 storage` | the backend did not answer; the credit may have committed | repeat the call |

Usage is ingested after the work runs, so a credit requested at once can meet
`usage-not-recorded`. The store cannot tell an event that has not arrived from
one that never will: an event the writer lost, that the backend rejected, or
that was never committed stays unrecorded for ever. Nothing is remembered about
a refused credit. If the retries run out, check the usage writer's `lost` and
`rejected` counters ([metrics](METRICS.md)); a charge that was never billed
needs no credit.

A recorded event stays creditable for as long as the store retains it, which in
this release is for ever.

## What the account gets back

| the charge was funded by | effect |
| --- | --- |
| manual top-up | returns to the top-up balance |
| the current period's allowance | returns to the allowance, and expires with it |
| an allowance of a closed period | restored and expired at once; nothing spendable |
| overage (`Elastic`) | the amount owed is forgiven; nothing spendable |

A lease can draw from both the top-up and the allowance, and usage events do not
say which paid for them. A lease spends its allowance first, so a credit returns
units to the top-up first, but only as far as the lease's recorded usage proves
the top-up was spent; the rest goes back as allowance. Crediting several charges
of one lease never returns more to either bucket than it gave.

A credit does not require an active account or a settled lease. A suspended or
closed account can be credited, as it can be deposited to, and still cannot spend
until it is active.

## Reading the result

- The account read reports `restored` and `overage_forgiven`
  ([reading an account](ACCOUNT_ADMINISTRATION.md#reading-an-account)).
- `settled_usage` and `overage_recorded` stay gross. Net of credits, an account
  owes for `settled_usage - restored - overage_forgiven`.
- Instances learn of restored funding through their ordinary snapshot refresh and
  lease refill. Nothing needs publishing or restarting, and an account refused as
  exhausted is served again once both have run.
- The credit record (amounts by destination, authority, operator name, time and
  reason) is durable, written with the ledger movement, and returned beside the
  charge. The server also writes the
  [administrative audit events](CONTROL_PLANE_SECURITY.md) of every call; those
  carry the account's two counters, not the reason.

There is no operation that reverses a credit, and none that lists credits by time.
To take units back, use the account's status or budget; to report on credits in
bulk, query `tollgate_usage_credits` read-only.

## Rollout

Credits need two releases in order. The first adds the ledger columns and reads
them ([usage accounting](USAGE_ACCOUNTING.md#credit-accounting-schema-0021-0024));
the second adds this operation. Releases from 0.34.0 account for credits.

1. Deploy the release that accounts for credits to **every** server and every
   process that opens the store directly.
2. Only then deploy the release with the credit operation.

A server older than step 1 does not read the restored term: after the first
credit it reports a conservation violation for that account and can fail to grant
it a lease. **Once a credit is recorded, never roll back past the step 1
release.** Rolling back from step 2 to step 1 is safe: step 1 reads credited
ledgers and has no migration to undo.

Application instances are unaffected by either step. The credit routes and the
account fields are additions to the HTTP API.

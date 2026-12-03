# Restoring forfeited lease units

A holder that dies without releasing its lease leaves the lease's unreported
remainder as **settlement loss**: no unit can be proven unspent, and the holder
may have served work the ledger never saw ([lease timing](LEASE_TIMING.md)).
The account is funded less by the lease's size, for a failure of the serving
side. An operator who accepts responsibility can return those units. The
contract is [invariant 49](../INVARIANTS.md); the default is unchanged, and
nothing is restored unless an operator asks.

## What a restore does

It returns the lease's **unaccounted remainder**, the grant less what recorded
usage has used, to the account, by the rule a release applies to unspent units:

| the units were funded by | effect |
| --- | --- |
| manual top-up | return to the top-up balance |
| the current period's allowance | return to the allowance |
| an allowance of a closed period | expire at once; nothing spendable |

Nothing else moves: recorded and billed usage, `restored`, `overage_forgiven` and
every funding term stay as they were, and the account's `settlement_loss` falls
by the units restored. The lease is then fully accounted, so **usage that
reaches it afterwards is refused**, counted in the writer's `rejected`, and never
billed. That is what stops one unit from being both returned and billed. Usage
that arrived before the restore stays billed, and only what it left is restored.

A lease is restored at most once. A repeat reports the original record with
`applied: false`.

Only a lease an expiry reclaim settled can be restored. A released lease's
remainder is what its holder declared spent, and an active lease's holder can
still release it.

## Restoring

Both routes admit the `operator` role only, and the actor is the verified
identity.

```sh
# One lease.
curl -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"reason": "worker host lost in the 14:02 incident"}' \
  "$CONTROL_PLANE/v1/admin/accounts/$ACCOUNT/leases/$LEASE/restore-forfeited"

# Every reclaimed lease of the account that expired before an instant.
curl -X POST -H "Authorization: Bearer $OPERATOR_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"expired_before": "2026-12-01T00:00:00Z", "reason": "incident 4411"}' \
  "$CONTROL_PLANE/v1/admin/accounts/$ACCOUNT/restore-forfeited"
```

Choose `expired_before` so that late usage has had time to arrive: a holder that
outlived an outage can still report after the lease was reclaimed, and that
usage is billed only until the restore. The reclaim sweep logs each settled
lease with `forfeited_units`; the account read shows `settlement_loss`.

A sweep restores at most 100 leases, oldest expiry first, and answers
`"more": true` when it stopped there: repeat it until it does not. It skips
leases already restored or with nothing left.

| answer | meaning | what to do |
| --- | --- | --- |
| `404 unknown-account` | no such account | fix the ID |
| `404 unknown-lease` | no such lease, or another account's | fix the ID |
| `409 lease-not-reclaimed` | the lease is active or was released | nothing to restore |
| `409 nothing-forfeited` | recorded usage already accounts for the whole grant | nothing to restore |
| `422 invalid-reason` | the reason is blank, too long or has control characters | fix the reason |
| `503 storage` | the backend did not answer; the restore may have committed | repeat the call |

A Rust embedder over a store calls `AdminStore::restore_forfeited`.

## What it costs

If the dead holder did serve some of those units, the account can spend them
again. The cost is bounded by the lease sizes you restore, and it is yours: that
is the responsibility an operator accepts. Compare it with
[crediting a charge](USAGE_CREDITS.md), which offsets one recorded event and is
the right tool when the work is known. A lease whose usage a late report is
still delivering is credited event by event; restoring it refuses what remains.

The restoration record (amounts by destination, operator name, time and reason)
is durable, written with the ledger movement, in `tollgate_lease_restorations`.
The server also writes the [administrative audit event](CONTROL_PLANE_SECURITY.md),
which carries the account's settlement loss before and after.

## Rollout

Migration 0028 adds the restoration table and 0029 an index on reclaimed leases.
Both are additive. An earlier binary cannot cold-start against the new schema, and
the earlier servers of a rolling upgrade do not know the operation, so call it
once every server is upgraded. A restored lease still refuses late usage on an
earlier server, because the refusal reads the lease's `credited` counter, which
every release has set.

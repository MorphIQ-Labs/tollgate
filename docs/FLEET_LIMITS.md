# Fleet-scoped limits

An account's request rate, weighted rate and in-flight ceiling are enforced by
each instance with its own local state. By default that state is all there is,
so a deployment of `N` instances serves up to `N` times each limit. Scoping an
account's limits to the fleet makes the deployment serve each limit once.

The contract is [invariant 50](../INVARIANTS.md); the reasoning behind the
design is in the [design record](DESIGN.md#fleet-scoped-limits-208).

## What you get

**The published limit is the least a deployment serves, and what it serves
once it has settled.** Each instance enforces a share of the limit. The shares
are sized to the traffic each instance is taking and sum to the limit, so
traffic pinned to one instance is served the whole limit there, and traffic
spread across instances is served the limit between them.

**How close to the limit.** Each instance reports a little over what it uses,
a sixteenth, so that ordinary variation does not keep moving share. Once shares
have settled under traffic that holds its level:

- Traffic that adds up to fifteen sixteenths of the limit or less is served on
  every instance, however unequally it is spread.
- At the limit, a deployment serves all of it when the traffic is on one
  instance or every instance is at an equal part. When some instances use less
  than an equal part, the margin they hold is unused: the deployment serves
  the limit less at most that margin, and never less than seven eighths of it.

**Bursts.** A share's burst capacity is divided along with its rate, and its
rate follows average use. Traffic on one instance has the account's whole
burst. Instances that are idle most of the time and burst at different moments
each hold part of it.

**A deployment serves more than the limit only while share is moving.** An
instance that holds much less than it needs, because traffic has just reached
it or has grown sharply, serves against the whole published limit until its
share arrives. It does not refuse work the account is entitled to. An instance
that already holds most of what it needs, seven eighths, keeps to its share
while the rest arrives. While it waits, the
deployment can serve up to the limit once for every instance in that state on
top of what the others serve. The states that cause it, and how long each
lasts:

| Situation | The instance serves the published limit for |
|---|---|
| Traffic reaches an instance that had none | one claim, then until the instances that hold the limit have given part of it up: about two claim intervals |
| An instance's traffic grows by more than an eighth past its share while the limit is held elsewhere | the same |
| An instance's traffic grows by less than that | not at all: it keeps to its share and is short by the difference for a claim or two |
| An instance died without shutting down, and its traffic reaches a survivor | from `share_ttl` after the dead instance's last claim until the store's reclaim grace has passed |
| The account's limits were changed | about two claim intervals, on every instance |

An instance that shuts down cleanly returns its share at once.

**What is not divided.** The elastic overage cap is per instance: it is a
cumulative allowance, not a rate, and bringing it under a fleet-wide bound
means funding it from the ledger the way a lease is funded. The execution
capacity reserve is per instance because it describes the instance's own
resources. A principal's own in-flight ceiling is enforced per instance, and
must fit inside the account's published ceiling.

## Turning it on

The scope is part of the account's limits. Set it with the account-limits
call, as an operator or a provisioner whose template states it:

```
POST /v1/admin/accounts/{account}/limits
{
  "rate_units_per_second": 5000,
  "rate_burst_units": 10000,
  "request_rate_per_second": 50,
  "request_burst": 150,
  "max_concurrent_requests": 10,
  "limit_scope": "fleet"
}
```

Leaving `limit_scope` out, or setting it to `instance`, bounds each instance
separately. The change reaches instances as every limits change does, through
their next snapshot refresh.

Every instance must run a runtime that claims shares. One that does not
enforces the published limit on its own, so a deployment with one such
instance serves up to the limit again through it.

## Configuring an instance

`InstanceRuntimeConfig::shares` has three values and no defaults.

| Field | What it decides |
|---|---|
| `claim_interval` | How often the instance reports what it was offered and is told its share. It is how quickly share follows traffic: a move takes about two intervals. One claim is one request to the control plane per instance, whatever the number of accounts. |
| `share_ttl` | How long a share stands if the instance stops claiming. It is how long the rest of the deployment waits before it is told the share of an instance that died is coming. At least twice `claim_interval`; a small multiple is right. |
| `claim_timeout` | How long one claim may take before it counts as failed. |

For a deployment that tolerates a few seconds of transient, a one-second
interval and a ten-second lifetime are reasonable. An instance that serves no
fleet-scoped account makes no claims.

## When the control plane cannot be reached

An instance keeps enforcing the shares it last applied. It does not fall back
to the published limit, which would multiply the limit by the number of
instances for the length of the outage, and it does not stop serving. Traffic
that moves between instances during the outage is served by the share the
receiving instance already had.

This is the case in which a deployment can serve less than the limit for
longer than a moment. If an account's traffic moves during the outage to an
instance that held a small share of it, that instance serves its small share
until the control plane returns. An instance that held no share of the account
serves against the published limit.

If the outage outlasts `share_ttl`, the control plane treats the shares as
lapsed when it returns and divides the limit again from the first claims it
receives; the deployment settles within a few claim intervals.

## What to watch

The runtime report's `shares` section, published by the example under
[`shares`](METRICS.md#shares):

- `consecutive_claim_failures` above zero: the instance's shares are not being
  renewed. Its admission is unchanged; the cause is the control plane or the
  path to it.
- `accounts_pending`: accounts this instance is serving against the published
  limit while share is on its way. It should return to zero within a few
  claim intervals of traffic moving. A value that stays up means another
  instance is not giving share up: look for one that is failing its claims,
  or one that died and has not yet lapsed.
- `accounts_without_share`: accounts this instance is refusing because the
  limit is in use on other instances. Expected for a limit smaller than the
  number of instances taking the account's traffic, such as an in-flight
  ceiling of one.
- `share_changes`: how often an account's share changed on this instance.
  It should stand still under steady traffic and step when traffic moves. A
  count that climbs with every claim means share is moving back and forth.
- `accounts_short_lived`: accounts whose grant the allocator gave a shorter
  lifetime than twice the claim interval. The instance claims sooner to keep
  them; above zero, the configured `shares.claim_interval` is not the one in
  effect.
- `refused_requests`, `refused_units`, `refused_concurrency`: what shares
  refused. These rise whenever an account is at its limit, which is the limit
  working; they are the place to look when a customer reports refusals below
  their published limit.

## Rolling it out

The scope is an added field. An instance from before it ignores the field and
enforces the published limit on its own, so a deployment is bounded by `N`
times the limit, as it was, until every instance has been replaced. Nothing
needs to happen in order: upgrade the control plane and the instances, then
scope accounts to the fleet.

To go back, set the account's `limit_scope` to `instance`. Instances stop
claiming for it at their next refresh.

# Fleet-scoped limits

An account's request rate, weighted rate and in-flight ceiling are enforced by
each instance with its own local state. By default that state is all there is,
so a deployment of `N` instances serves up to `N` times each limit. Scoping an
account's limits to the fleet makes the deployment serve each limit once.

The contract is [invariant 50](../INVARIANTS.md); the reasoning behind the
design is in the [design record](DESIGN.md#fleet-scoped-limits-208).

## What you get

**Steady throughput.** Each instance enforces a share sized to its
traffic. When the fleet settles, the shares sum to the limit. The rate
actually served depends on how traffic is spread and how much margin
each holder needs. A holder receiving all the traffic can use the full
rate.

**How close to the limit.** Request and weighted refill are divided in
ticks of 1/256 unit per second. Each instance adds one tick of margin per
complete sixteen ticks of measured rate. Small declines must persist for
sixteen readings to keep ordinary variation from moving shares. Once shares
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

**When a deployment can exceed the limit.** An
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

**Weighted limits and heavy requests.** A share of a weighted limit is sized
to hold the heaviest request the instance has been presented in the last
sixty-four claim intervals. The first request heavier than that is throttled
once, and the next claim sizes the share to hold it.

**Limits that cannot be divided.** Each active holder needs one slot
for concurrency. A request-rate seat needs one refill tick and one whole
request of burst. A weighted seat needs one tick and enough burst for the
heaviest quote that holder reports. The allocator divides spare burst in
proportion to refill after reserving those minima.

For example, five requests per second with burst ten can seat ten busy
instances at half a request per second each. With twenty busy instances,
ten remain unseated. Each unseated instance serves the published limit
in that dimension and reports `accounts_pending` for as long as it waits.
The seated instances together hold at most one copy of the limit. The
same rule applies independently to a one-slot ceiling. Two busy instances
can each admit one concurrent request indefinitely. Size each dimension
for the number of instances that can receive the account's traffic.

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
| `claim_interval` | How often the instance reports what it was offered and is told its share. It is how quickly share follows traffic: a move takes about two intervals. One round sends one request per batch of up to 1,024 accounts. A failed batch does not stop later batches. |
| `share_ttl` | How long a share stands if the instance stops claiming. It is how long an instance goes on serving a fleet-scoped account when its claims fail, and how long the rest of the deployment waits before it is told the share of an instance that died is coming. At least twice `claim_interval`; a small multiple is right. The control plane grants no more than its grant policy's maximum lifetime: if that is under twice `claim_interval` the instance claims at half the lifetime it was granted, at most sixteen times as often as configured, and reports `accounts_short_lived`. |
| `claim_timeout` | Maximum timeout per batch. A single batch also stops at the earliest live grant or initial deadline. With no live deadline it gets up to one `claim_interval`. Multiple batches each get up to `claim_interval` divided by the batch count, even on early retries. Size the interval to accommodate all batches. Shutdown budgets up to twice `claim_timeout` for a claim in progress and release together, bounded by the runtime deadline, so that a control plane that does not answer cannot use the time lease release has. Shares not returned lapse. |

For a deployment that tolerates a few seconds of transient, a one-second
interval and a ten-second lifetime are reasonable. An instance that serves no
fleet-scoped account makes no claims.

## When the control plane cannot be reached

**For up to `share_ttl`, nothing changes.** An instance keeps enforcing the
shares it last applied. It does not fall back to the published limit, which
would multiply the limit by the number of instances, and it does not stop
serving. Traffic that moves between instances meanwhile is served by the
share the receiving instance already had, so an instance that held a small
share of an account serves that small share.

**Past `share_ttl`, an instance that still cannot claim stops serving its
fleet-scoped accounts.** Its grant has lapsed, and the control plane is free
to give its share to instances that can still claim. If it went on enforcing
that share the deployment would serve the same part of the limit twice, for as
long as the instance was cut off. So it enforces nothing: requests for those
accounts are refused on that instance as rate limited, or concurrency limited,
and it reports `accounts_fenced`. This is what a lease does when it cannot be
renewed.

It applies the same way whether one instance is cut off or all of them are. An
instance that was never answered at all serves against the published limit for
one `share_ttl` and is then fenced too.

Requests already running on the instance when it is fenced are not cut off.
They keep their in-flight slots until they finish, and the control plane,
which cannot see them, gives the whole ceiling to the other instances once
its reclaim grace is over. For that long the deployment can hold the ceiling
and those requests.

The lapse is judged against the time each request arrives, on the instance's
clock, and the grant is stamped by the control plane's. Keep the two within
the reclaim grace of each other, as leases already require.

When its claims are answered again the instance is divided back in within a
few claim intervals.

**Choosing `share_ttl`.** It is how long a control-plane outage can last before
fleet-scoped accounts are refused, and also how long the deployment waits
before it is told the share of a dead instance is coming. Size it for the
outage you want to ride through. The control plane's reclaim grace must be
longer than the clock difference you allow between an instance and the
control plane.

## What to watch

The runtime report's `shares` section, published by the example under
[`shares`](METRICS.md#shares):

- `consecutive_claim_failures` above zero: the instance's shares are not being
  renewed. Its admission is unchanged until its grants lapse; the cause is the
  control plane or the path to it.
- `accounts_fenced` above zero: the instance's grants have lapsed with its
  claims still failing, and it is refusing those accounts. **Alert on this.**
  It clears with the first answered claim.
- `accounts_pending`: accounts this instance is serving against the published
  limit while share is on its way. It should return to zero within a few
  claim intervals of traffic moving. A value that stays up means another
  instance is not giving share up: look for one that is failing its claims,
  or one that died and has not yet lapsed. It also stays up, by design, for
  an account whose limit cannot be divided between the instances busy on it.
- `accounts_without_share`: accounts this instance is refusing because it was
  told to give its share up. Momentary while share moves.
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

**Shutdown.** Renewal continues through the usage drain. With unresolved
requests the instance leaves its shares reserved until expiry. After a
clean drain the instance returns shares alongside lease retirement.

**Readiness.** Expiry has no effect if the account has no fleet rate or
concurrency limit. A lapsed grant or a zero share that blocks admission
makes that account unavailable at the probe timestamp. `Fixed` requires
every eligible account to be funded and available. `All` needs one eligible
account meeting both conditions when accounts are present. Check
`fenced_accounts` on the readiness report. Grants already expired on
arrival count toward both `accounts_short_lived` and failed claim rounds.
Check allocator latency, TTL and clock skew together.

## Rolling it out

Upgrade the control plane first. Migration 0036 adds nullable answer
columns. Old rows stay reserved. A replay without a saved answer returns a
storage error until the holder sends a fresh sequence. Finish upgrading
all allocators before relying on exact replay.

Migration 0037 adds nullable rate columns. Roll out all allocators with
that migration before upgrading clients. During the transition an active
whole-rate client keeps the account on whole-rate division. Fractional
reservations are counted at their ceilings until surrendered. A mixed
fleet can still lose throughput to rounding. The steady fractional
guarantees apply once every active rate holder supports the new format.
Drain fractional clients and confirm release or expiry plus reclaim grace
before rolling back allocators. Keep both migrations installed.

Upgrade every serving instance before enabling fleet scope. Older instances
enforce a full limit each. Fleet rates require lock-free 128-bit atomic
operations on the serving CPU. The runtime filters and retries unsupported
principals separately so others continue refreshing. Direct unsupported installations return
`PublicationError::FleetAtomicsUnavailable`. [HTTP claims](HTTP_API.md) add optional `rates_256` and
`fraction` fields. Rust callers constructing `ShareDemand` literals need
`rates_256: None` for whole-rate behavior or `Some(RateDemand { … })`
for fractional grants. Use `RateShare::ticks()` for sums and enforcement.
`rate()` returns the whole ceiling. All valid limits fit. A synthetic
whole rate above `u64::MAX / 256` saturates at `u64::MAX` ticks. Rust consumers that match publication errors exhaustively must
handle the new variant. The Rust store helper `overtaken` now tests sequence
order and callers retain the last settled answer.

**Rollback.** Use the current control plane to set every fleet account to
`instance` scope. Verify that every serving instance has refreshed the new
policy and reports zero accounts in `shares.accounts`. Older servers cannot
decode stored fleet limits. Dropping the share table while claims continue
causes grants to lapse and accounts to be fenced.

Keep the table and `_sqlx_migrations` history intact. The recovery comment
in 0035 is obsolete. A server missing an applied migration refuses startup.
Use a forward fix or a rollback build with the current migration catalogue
and compatible schema handling.

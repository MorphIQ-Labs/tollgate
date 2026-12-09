/-!
Exact model of the per-account conservation equation and the transitions that
must preserve it. This mirrors `Conservation::holds` in
`crates/tollgate-store/src/traits.rs` and the ledger writes in both backends.

The equation, restated by issue GL-1:

    deposited + overage + restored
      = allowanceBalance + topupBalance + activeGrants + settledUsage + loss + expired

Read it as a funding statement. The left side is everything the account was
ever funded with -- money in, credit extended, and units a compensating credit
returned (#98). The right side is where those units now sit: unspent balance,
capacity out on lease, units consumed, units written off at settlement, and
units a closed budget period took away.

The balance is two buckets, because a periodic allowance expires and a manual
top-up does not (GL-97). A single balance could only expire both or neither: the
whole point of `topupBalance` is that no transition here ever moves it to
`expired`.

Scope. Natural-number units and atomic transitions. The Rust is `u64` with
checked arithmetic in both directions, and an overflow there answers `false`
rather than wrapping, so the exact model and the implementation agree wherever
the implementation does not refuse outright. `boundedWrite` models the one refusal
this file states, the funding writers' bound on the funding total (#110), and
`every_resting_place_fits` why that bound is enough; that the Rust and SQL
apply it is an implementation obligation covered by tests, as is every other
overflow behaviour. Interleaving,
locking, and SQL are likewise out of scope: what is proved here is that the
equation closes under each transition, not that the code performs them
atomically.

One transition is deliberately the identity. Usage on an *active* lease raises
`usage_recorded` and the lease's `used` by the same amount, and `settledUsage`
is derived as their difference, so the view this file models does not move.
That derivation lives outside the model; `ingest_on_an_active_lease_is_inert`
states the consequence, and the two backends' own tests are what check the
derivation.
-/

namespace Tollgate.Conservation

/-- The quantities per-account reconciliation compares. -/
structure Ledger where
  /-- Units paid for. Moves on account creation, deposit, and each period's
  allowance. -/
  deposited : Nat
  /-- Units extended on credit under elastic enforcement (GL-1). The second
  funding term, and the reason the equation still closes when spend outruns
  what was paid for. -/
  overage : Nat
  /-- Units a compensating credit returned for a committed leased charge (#98).
  The third funding term: the charge it offsets stays in `settledUsage`. -/
  restored : Nat
  /-- Unspent units from the current period's allowance. A rollover takes what
  is left of this and nothing else. -/
  allowanceBalance : Nat
  /-- Unspent units from manual deposits. No transition in this file moves it
  to `expired`; that is the whole content of "top-ups persist" (GL-97). -/
  topupBalance : Nat
  activeGrants : Nat
  settledUsage : Nat
  loss : Nat
  /-- Units funded by a period that has closed: neither spendable nor billable,
  and with nowhere else to rest. The sink term GL-97 adds. -/
  expired : Nat
  deriving DecidableEq, Repr

def Ledger.funded (l : Ledger) : Nat := l.deposited + l.overage + l.restored

/-- What every reader outside the rollover path means by "balance". -/
def Ledger.balance (l : Ledger) : Nat := l.allowanceBalance + l.topupBalance

def Ledger.held (l : Ledger) : Nat :=
  l.balance + l.activeGrants + l.settledUsage + l.loss + l.expired

def Ledger.holds (l : Ledger) : Prop := l.funded = l.held

/-- A deposit funds the account and lands in its top-up bucket: it was bought
or granted out of band, and nothing has scheduled it to expire. -/
def deposit (l : Ledger) (units : Nat) : Ledger :=
  { l with deposited := l.deposited + units, topupBalance := l.topupBalance + units }

theorem deposit_preserves_conservation (l : Ledger) (units : Nat) (h : l.holds) :
    (deposit l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, deposit] at *
  omega

/-- Acquiring a lease moves units from the two balance buckets to outstanding
grants. The whole grant is debited at allocation, which is what makes central
allocation bound spend (INVARIANTS.md GL-1).

Spend order is allowance first, but the proof does not need it: the split is a
parameter here, and conservation closes for any split that sums to the grant.
What the order decides is which units survive a boundary, and that is
`settle`'s subject. -/
def acquire (l : Ledger) (fromAllowance fromTopup : Nat) : Ledger :=
  { l with
    allowanceBalance := l.allowanceBalance - fromAllowance,
    topupBalance := l.topupBalance - fromTopup,
    activeGrants := l.activeGrants + (fromAllowance + fromTopup) }

theorem acquire_preserves_conservation
    (l : Ledger) (fromAllowance fromTopup : Nat)
    (allowance_funded : fromAllowance ≤ l.allowanceBalance)
    (topup_funded : fromTopup ≤ l.topupBalance)
    (h : l.holds) :
    (acquire l fromAllowance fromTopup).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, acquire] at *
  omega

/-- Settling a lease -- released by its holder, or reclaimed by the expiry
sweep -- splits its grant four ways: what was billed, what returns to each
balance bucket, and the provisional settlement loss between them.

`samePeriod` is the whole of the "drain then expire" decision (GL-97). An active
lease at a period boundary keeps serving to its own TTL; the boundary is
applied here, when it settles. Only the allowance half is affected: the top-up
half returns to its bucket either way, which is what makes a manual credit
survive a boundary its lease straddled. -/
def settle (l : Ledger) (used toAllowance toTopup lost : Nat) (samePeriod : Bool) : Ledger :=
  { l with
    allowanceBalance := if samePeriod then l.allowanceBalance + toAllowance
                        else l.allowanceBalance,
    topupBalance := l.topupBalance + toTopup,
    activeGrants := l.activeGrants - (used + toAllowance + toTopup + lost),
    settledUsage := l.settledUsage + used,
    loss := l.loss + lost,
    expired := if samePeriod then l.expired else l.expired + toAllowance }

theorem settle_preserves_conservation
    (l : Ledger) (used toAllowance toTopup lost : Nat) (samePeriod : Bool)
    (outstanding : used + toAllowance + toTopup + lost ≤ l.activeGrants)
    (h : l.holds) :
    (settle l used toAllowance toTopup lost samePeriod).holds := by
  cases samePeriod <;>
    · simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, settle,
        Bool.false_eq_true, if_true, if_false] at *
      omega

/-- GL-136: the expiry sweep settles a lease its holder never released. Nothing
is credited, because no unit can be proven unspent: the whole unaccounted
remainder is recorded as provisional loss. Whatever the period, the balance is
untouched, so executed-but-unflushed work can never become spendable again. -/
def forfeit (l : Ledger) (used lost : Nat) (samePeriod : Bool) : Ledger :=
  settle l used 0 0 lost samePeriod

theorem forfeit_credits_nothing (l : Ledger) (used lost : Nat) (samePeriod : Bool) :
    (forfeit l used lost samePeriod).balance = l.balance ∧
      (forfeit l used lost samePeriod).expired = l.expired := by
  cases samePeriod <;> simp [forfeit, settle, Ledger.balance]

theorem forfeit_preserves_conservation (l : Ledger) (used lost : Nat) (samePeriod : Bool)
    (outstanding : used + lost ≤ l.activeGrants) (h : l.holds) :
    (forfeit l used lost samePeriod).holds := by
  unfold forfeit
  exact settle_preserves_conservation l used 0 0 lost samePeriod (by omega) h

/-- Usage for a settled lease that arrives after its settlement, a straggler,
moves units from provisional loss to billed usage. It can never exceed the
loss, which is what makes a forfeited lease billable without over-billing. -/
def straggle (l : Ledger) (units : Nat) : Ledger :=
  { l with loss := l.loss - units, settledUsage := l.settledUsage + units }

theorem straggler_moves_loss_to_usage_conserves (l : Ledger) (units : Nat)
    (fits : units ≤ l.loss) (h : l.holds) :
    (straggle l units).holds ∧ (straggle l units).balance = l.balance := by
  refine ⟨?_, rfl⟩
  unfold Ledger.holds Ledger.funded Ledger.held Ledger.balance at *
  simp only [straggle]
  omega

/-- Consolidation's floor is the spendable credit from settlement. Expired
allowance has no contribution, even when the replacement draws a new period's
allowance. These are natural-number bounds; backend tests cover SQL and u64. -/
def consolidationCredit (toAllowance toTopup : Nat) (samePeriod : Bool) : Nat :=
  toTopup + if samePeriod then toAllowance else 0

theorem settlement_restores_consolidation_credit
    (l : Ledger) (used toAllowance toTopup lost : Nat) (samePeriod : Bool) :
    (settle l used toAllowance toTopup lost samePeriod).balance =
      l.balance + consolidationCredit toAllowance toTopup samePeriod := by
  cases samePeriod <;> simp [settle, Ledger.balance, consolidationCredit] <;> omega

theorem consolidation_grant_respects_restored_balance
    (balance policyGrant toAllowance toTopup : Nat) (samePeriod : Bool)
    (policy_funded : policyGrant ≤ balance + consolidationCredit toAllowance toTopup samePeriod) :
    consolidationCredit toAllowance toTopup samePeriod ≤
        max policyGrant (consolidationCredit toAllowance toTopup samePeriod) ∧
      max policyGrant (consolidationCredit toAllowance toTopup samePeriod) ≤
        balance + consolidationCredit toAllowance toTopup samePeriod := by
  omega

/-- GL-131: the consolidation grant may grow to `needed`, the largest quote the
returned lease refused, only when the restored balance funds it. `available`
is the ledger balance plus the restored credit; `sized` is the ordinary answer,
the policy grant raised to the credit floor. -/
def consolidationGrant (available sized needed : Nat) : Nat :=
  if needed ≤ available then max sized needed else sized

theorem consolidation_growth_is_bounded (available sized floor needed : Nat)
    (sized_funded : sized ≤ available) (floor_kept : floor ≤ sized) :
    floor ≤ consolidationGrant available sized needed ∧
      consolidationGrant available sized needed ≤ available ∧
      (sized < consolidationGrant available sized needed →
        consolidationGrant available sized needed = needed) := by
  unfold consolidationGrant
  split <;> omega

theorem unfundable_demand_changes_nothing (available sized needed : Nat)
    (unfundable : available < needed) :
    consolidationGrant available sized needed = sized := by
  unfold consolidationGrant
  split <;> omega

theorem expired_allowance_cannot_enlarge_consolidation
    (policyGrant toAllowance toTopup : Nat) :
    max policyGrant (consolidationCredit toAllowance toTopup false) =
      max policyGrant toTopup := by
  simp [consolidationCredit]

/-- Releasing a lease inside its own period: the shape the ledger had before
budgets, kept under its own name because INVARIANTS.md GL-4 cites it. -/
def release (l : Ledger) (_granted used unspent lost : Nat) : Ledger :=
  settle l used unspent 0 lost true

theorem release_preserves_conservation
    (l : Ledger) (granted used unspent lost : Nat)
    (outstanding : granted ≤ l.activeGrants)
    (splits : used + unspent + lost = granted)
    (h : l.holds) :
    (release l granted used unspent lost).holds := by
  refine settle_preserves_conservation l used unspent 0 lost true ?_ h
  omega

/-- Reclaiming an expired lease credits the whole remainder back, so nothing is
left in provisional loss for it (INVARIANTS.md GL-9). -/
def reclaim (l : Ledger) (granted used : Nat) : Ledger :=
  settle l used (granted - used) 0 0 true

theorem reclaim_preserves_conservation
    (l : Ledger) (granted used : Nat)
    (spent : used ≤ granted)
    (outstanding : granted ≤ l.activeGrants)
    (h : l.holds) :
    (reclaim l granted used).holds := by
  refine settle_preserves_conservation l used (granted - used) 0 0 true ?_ h
  omega

/-- A lease funded entirely from manual credits, settled after its period
closed. Nothing expires: the units never had an expiry date, and a boundary
they merely happened to straddle must not give them one. -/
theorem a_top_up_funded_lease_expires_nothing
    (l : Ledger) (used toTopup lost : Nat) :
    (settle l used 0 toTopup lost false).expired = l.expired := by
  simp [settle]

/-- Crossing a period boundary: what is left of the allowance is expired, and
the new period's allowance is deposited. One allowance, whatever the boundary
count -- an account nobody rolled for two months is entitled to what its
schedule gives it now, not to a backlog. -/
def rollover (l : Ledger) (allowance : Nat) : Ledger :=
  { l with
    deposited := l.deposited + allowance,
    expired := l.expired + l.allowanceBalance,
    allowanceBalance := allowance }

theorem rollover_preserves_conservation (l : Ledger) (allowance : Nat) (h : l.holds) :
    (rollover l allowance).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, rollover] at *
  omega

/-- The product promise, and the reason the balance is split in two: a rollover
does not touch manual credits, however many boundaries pass. -/
theorem a_rollover_never_touches_a_top_up (l : Ledger) (allowance : Nat) :
    (rollover l allowance).topupBalance = l.topupBalance := rfl

/-- Rolling twice at one boundary is not idempotent in the ledger -- it
deposits twice and expires the fresh allowance. This is why crossing a boundary
is guarded by the stored period rather than by the caller: the store's row lock
is what makes this state unreachable, and nothing in the arithmetic would
notice it. -/
theorem a_second_rollover_at_one_boundary_would_double_the_deposit
    (l : Ledger) (allowance : Nat) :
    (rollover (rollover l allowance) allowance).deposited = l.deposited + allowance + allowance :=
  rfl

/-- Expiring an allowance without recording it. This is the shape the ledger
would have had if `expired` had been left out and the rollover simply reset the
allowance bucket -- the design this term exists to rule out. -/
def rolloverUnrecorded (l : Ledger) (allowance : Nat) : Ledger :=
  { l with deposited := l.deposited + allowance, allowanceBalance := allowance }

/-- The theorem that earns the column. On a ledger that held, an unrecorded
expiry always produces a violation, by exactly the units that expired -- so
reconciliation would report corruption on a correctly working ledger every time
an account's allowance reset with anything left in it. -/
theorem unrecorded_expiry_always_breaks_conservation
    (l : Ledger) (allowance : Nat) (leftover : 0 < l.allowanceBalance) (h : l.holds) :
    ¬ (rolloverUnrecorded l allowance).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, rolloverUnrecorded] at *
  omega

/-- And the equation is over by exactly the units that vanished, not merely
wrong. -/
theorem unrecorded_expiry_is_long_by_exactly_the_expired_units
    (l : Ledger) (allowance : Nat) (h : l.holds) :
    (rolloverUnrecorded l allowance).funded
      = (rolloverUnrecorded l allowance).held + l.allowanceBalance := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, rolloverUnrecorded] at *
  omega

/-- Usage on an active lease. See the note at the top: it raises
`usage_recorded` and the lease's `used` together, and `settledUsage` is their
difference, so the reconciliation view does not move. -/
def ingestOnActiveLease (l : Ledger) (_units : Nat) : Ledger := l

theorem ingest_on_an_active_lease_is_inert (l : Ledger) (units : Nat) (h : l.holds) :
    (ingestOnActiveLease l units).holds := h

/-- A straggler on a settled lease converts provisional loss into billed usage.
It is bounded by the loss its own release recorded, which is why the units
cannot be counted twice. -/
def ingestStraggler (l : Ledger) (units : Nat) : Ledger :=
  { l with settledUsage := l.settledUsage + units, loss := l.loss - units }

theorem straggler_preserves_conservation
    (l : Ledger) (units : Nat) (within_loss : units ≤ l.loss) (h : l.holds) :
    (ingestStraggler l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, ingestStraggler] at *
  omega

/-- An operator returning the units an expiry reclaim forfeited (#141). The
units leave the settlement loss and rest where releasing them would have put
them: the top-up share in its bucket, the allowance share in the allowance while
its period is current and in `expired` once it has closed. No funding term and
no billed usage moves. -/
def restoreForfeited (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool) : Ledger :=
  { l with
    loss := l.loss - (toTopup + toAllowance),
    topupBalance := l.topupBalance + toTopup,
    allowanceBalance := if samePeriod then l.allowanceBalance + toAllowance
                        else l.allowanceBalance,
    expired := if samePeriod then l.expired else l.expired + toAllowance }

theorem restore_forfeited_preserves_conservation
    (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool)
    (within_loss : toTopup + toAllowance ≤ l.loss) (h : l.holds) :
    (restoreForfeited l toTopup toAllowance samePeriod).holds := by
  cases samePeriod <;>
    · simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, restoreForfeited,
        Bool.false_eq_true, if_true, if_false] at *
      omega

theorem restore_forfeited_funds_and_bills_nothing
    (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool) :
    (restoreForfeited l toTopup toAllowance samePeriod).funded = l.funded ∧
      (restoreForfeited l toTopup toAllowance samePeriod).settledUsage = l.settledUsage ∧
      (restoreForfeited l toTopup toAllowance samePeriod).activeGrants = l.activeGrants := by
  simp [Ledger.funded, restoreForfeited]

/-- The top-up share always returns to its bucket and never expires; the
allowance share returns only while its period is current. -/
theorem restore_forfeited_returns_each_share_to_its_bucket
    (l : Ledger) (toTopup toAllowance : Nat) :
    (restoreForfeited l toTopup toAllowance true).topupBalance = l.topupBalance + toTopup ∧
      (restoreForfeited l toTopup toAllowance true).allowanceBalance =
        l.allowanceBalance + toAllowance ∧
      (restoreForfeited l toTopup toAllowance true).expired = l.expired ∧
      (restoreForfeited l toTopup toAllowance false).topupBalance = l.topupBalance + toTopup ∧
      (restoreForfeited l toTopup toAllowance false).allowanceBalance = l.allowanceBalance ∧
      (restoreForfeited l toTopup toAllowance false).expired = l.expired + toAllowance := by
  simp [restoreForfeited]

/-- Restoring nothing changes nothing, which is what a second restore of one
lease does: its remainder is gone. -/
theorem restoring_nothing_is_inert (l : Ledger) (samePeriod : Bool) :
    restoreForfeited l 0 0 samePeriod = l := by
  cases samePeriod <;> simp [restoreForfeited]

/-- Returning forfeited units without taking them from the loss: the equation
is long by exactly those units, so the loss reduction is what keeps the
restoration from creating funds. -/
def restoreForfeitedUnrecorded (l : Ledger) (units : Nat) : Ledger :=
  { l with topupBalance := l.topupBalance + units }

theorem unrecorded_forfeit_restoration_always_breaks_conservation
    (l : Ledger) (units : Nat) (h : l.holds) (positive : 0 < units) :
    ¬ (restoreForfeitedUnrecorded l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance,
    restoreForfeitedUnrecorded] at *
  omega

/-- What a lease can still record: its grant less what usage and restorations
have accounted for. -/
def unaccounted (granted used credited : Nat) : Nat := granted - used - credited

theorem unaccounted_is_what_usage_and_restoration_leave
    (granted used credited : Nat) (fits : used + credited ≤ granted) :
    unaccounted granted used credited + used + credited = granted := by
  unfold unaccounted
  omega

/-- Restoring a lease's remainder accounts for all of it, so usage that arrives
afterwards finds no capacity and is refused rather than billed. -/
theorem a_restored_lease_takes_no_more_usage
    (granted used credited units : Nat) (fits : used + credited ≤ granted) (positive : 0 < units) :
    ¬ units ≤ unaccounted granted used (credited + unaccounted granted used credited) := by
  unfold unaccounted
  omega

/-- Overage: the transition GL-1 adds. It belongs to no lease, so it settles the
moment it is recorded -- and it moves *two* columns, funding on the left and
billing on the right, in one transaction. -/
def ingestOverage (l : Ledger) (units : Nat) : Ledger :=
  { l with overage := l.overage + units, settledUsage := l.settledUsage + units }

theorem overage_preserves_conservation (l : Ledger) (units : Nat) (h : l.holds) :
    (ingestOverage l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, ingestOverage] at *
  omega

/-- Overage recorded as billing alone, without its funding term. This is the
shape the ledger would have had if `overage_recorded` had been left out and
overage usage simply added to `usage_recorded` -- the design this file exists
to rule out. -/
def ingestOverageUnfunded (l : Ledger) (units : Nat) : Ledger :=
  { l with settledUsage := l.settledUsage + units }

/-- The theorem that earns the column. Billing overage without funding it does
not merely risk a violation: on a ledger that held, it *always* produces one,
by exactly the overage. A reconciliation check would then report corruption on
a correctly working ledger, every time an elastic account spent. -/
theorem unfunded_overage_always_breaks_conservation
    (l : Ledger) (units : Nat) (nonzero : 0 < units) (h : l.holds) :
    ¬ (ingestOverageUnfunded l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, ingestOverageUnfunded] at *
  omega

/-- And the equation is off by exactly the overage, not merely off. -/
theorem unfunded_overage_is_short_by_exactly_the_overage
    (l : Ledger) (units : Nat) (h : l.holds) :
    (ingestOverageUnfunded l units).held = (ingestOverageUnfunded l units).funded + units := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, ingestOverageUnfunded] at *
  omega

/-- One instance's overage debit against its cap, mirroring
`AccountOverage::try_debit`: the cap comparison and the claim are one step, and
a total that would exceed the cap claims nothing. -/
def debit (spent cap units : Nat) : Option Nat :=
  if spent + units ≤ cap then some (spent + units) else none

/-- The cap bounds unfunded spend on one instance. Stated over an arbitrary
prior `spent`, so it holds at every step of any sequence of debits rather than
only from zero. -/
theorem an_accepted_debit_stays_within_the_cap
    (spent cap units next : Nat) (accepted : debit spent cap units = some next) :
    next ≤ cap := by
  unfold debit at accepted
  split at accepted
  · rename_i within
    injection accepted with claimed
    omega
  · exact absurd accepted (by simp)

/-- A refused debit claims nothing, so a refusal cannot advance the counter and
a caller cannot be charged for work it was denied (INVARIANTS.md GL-2). -/
theorem a_refused_debit_claims_nothing (spent cap units : Nat) (over : cap < spent + units) :
    debit spent cap units = none := by
  unfold debit
  split
  · omega
  · rfl

/-- The cap is a *per-instance* bound, and this is the shape of what a fleet
gets: `instances` counters, each independently bounded by `cap`, sum to at most
`instances * cap`. Stated because it is the property operators must size
against -- aggregating it would need the synchronous coordination the request
path exists to avoid. -/
theorem fleet_overage_is_bounded_by_instances_times_the_cap :
    ∀ (cap : Nat) (spents : List Nat),
      (∀ s ∈ spents, s ≤ cap) → spents.sum ≤ spents.length * cap := by
  intro cap spents
  induction spents with
  | nil => intro _; simp
  | cons head tail ih =>
      intro bounded
      have head_le : head ≤ cap := bounded head (by simp)
      have tail_le : tail.sum ≤ tail.length * cap :=
        ih (fun s hs => bounded s (by simp [hs]))
      simp only [List.sum_cons, List.length_cons, Nat.add_mul, Nat.one_mul]
      omega

/-- A debit that reaches the cap exactly is accepted, at exactly the new
total. -/
theorem a_debit_up_to_the_cap_is_accepted (spent cap units : Nat) (fits : spent + units ≤ cap) :
    debit spent cap units = some (spent + units) := by
  simp [debit, fits]

/-- A compensating credit of a leased charge, as the ledger sees it (#98). The
credited units are split between the top-up bucket and the allowance; the
allowance share returns to the balance only while the period that funded the
charge is current, and otherwise rests in `expired`, as settlement does. The
charge itself stays in `settledUsage` or in its active lease. Which units a
credit may take, and that it takes them once, are not this file's subject. -/
def restore (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool) : Ledger :=
  { l with
    restored := l.restored + (toTopup + toAllowance),
    topupBalance := l.topupBalance + toTopup,
    allowanceBalance := if samePeriod then l.allowanceBalance + toAllowance
                        else l.allowanceBalance,
    expired := if samePeriod then l.expired else l.expired + toAllowance }

theorem restore_preserves_conservation
    (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool) (h : l.holds) :
    (restore l toTopup toAllowance samePeriod).holds := by
  cases samePeriod <;>
    · simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, restore,
        Bool.false_eq_true, if_true, if_false] at *
      omega

/-- A credit funds exactly the units it returns, and changes neither the money
deposited nor the charges recorded. -/
theorem restore_funds_exactly_what_it_returns
    (l : Ledger) (toTopup toAllowance : Nat) (samePeriod : Bool) :
    (restore l toTopup toAllowance samePeriod).funded = l.funded + (toTopup + toAllowance) ∧
      (restore l toTopup toAllowance samePeriod).deposited = l.deposited ∧
      (restore l toTopup toAllowance samePeriod).settledUsage = l.settledUsage ∧
      (restore l toTopup toAllowance samePeriod).activeGrants = l.activeGrants ∧
      (restore l toTopup toAllowance samePeriod).loss = l.loss := by
  refine ⟨?_, rfl, rfl, rfl, rfl⟩
  simp only [Ledger.funded, restore]
  omega

/-- Where each share goes: the top-up share is spendable whatever the period,
and the allowance share is spendable only in its own. -/
theorem restore_returns_each_share_to_its_bucket
    (l : Ledger) (toTopup toAllowance : Nat) :
    ((restore l toTopup toAllowance true).topupBalance = l.topupBalance + toTopup ∧
      (restore l toTopup toAllowance true).allowanceBalance =
        l.allowanceBalance + toAllowance ∧
      (restore l toTopup toAllowance true).expired = l.expired) ∧
    ((restore l toTopup toAllowance false).topupBalance = l.topupBalance + toTopup ∧
      (restore l toTopup toAllowance false).allowanceBalance = l.allowanceBalance ∧
      (restore l toTopup toAllowance false).expired = l.expired + toAllowance) := by
  simp [restore]

/-- Returning units to a balance without recording them as funding: the design
this term exists to rule out. -/
def restoreUnrecorded (l : Ledger) (units : Nat) : Ledger :=
  { l with topupBalance := l.topupBalance + units }

/-- On a ledger that held, an unrecorded credit always breaks the equation, by
exactly the units returned. -/
theorem unrecorded_restoration_always_breaks_conservation
    (l : Ledger) (units : Nat) (nonzero : 0 < units) (h : l.holds) :
    ¬ (restoreUnrecorded l units).holds ∧
      (restoreUnrecorded l units).held = (restoreUnrecorded l units).funded + units := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, restoreUnrecorded] at *
  omega

/-- A funding writer's guard (#110): the ledger a deposit, a rollover, an
overage ingest or a credit would produce is written only when its funding total
fits the store's unit domain. Bounding each column alone is not this guard:
every term can fit while their sum does not. -/
def boundedWrite (ceiling : Nat) (next : Ledger) : Option Ledger :=
  if next.funded ≤ ceiling then some next else none

theorem an_admitted_write_stays_within_the_ceiling
    (ceiling : Nat) (next written : Ledger) (accepted : boundedWrite ceiling next = some written) :
    written = next ∧ written.funded ≤ ceiling := by
  unfold boundedWrite at accepted
  split at accepted
  · rename_i within
    injection accepted with same
    subst same
    exact ⟨rfl, within⟩
  · exact absurd accepted (by simp)

/-- The ceiling itself is reachable: nothing that fits is refused. -/
theorem a_write_up_to_the_ceiling_is_admitted
    (ceiling : Nat) (next : Ledger) (fits : next.funded ≤ ceiling) :
    boundedWrite ceiling next = some next := by
  simp [boundedWrite, fits]

theorem a_write_past_the_ceiling_is_refused
    (ceiling : Nat) (next : Ledger) (over : ceiling < next.funded) :
    boundedWrite ceiling next = none := by
  unfold boundedWrite
  split
  · omega
  · rfl

/-- Only the funding writers can move the total, so a ledger bounded when they
wrote it stays bounded under every other transition. -/
theorem other_transitions_leave_funding_unchanged
    (l : Ledger) (a b used toAllowance toTopup lost units : Nat) (samePeriod : Bool) :
    (acquire l a b).funded = l.funded ∧
      (settle l used toAllowance toTopup lost samePeriod).funded = l.funded ∧
      (straggle l units).funded = l.funded :=
  ⟨rfl, rfl, rfl⟩

/-- Why bounding the funding total is enough: on a ledger that holds, the
spendable balance, the outstanding grants and the whole consumed total each fit
the same ceiling, so no sum a reader takes over them can overflow. -/
theorem every_resting_place_fits
    (l : Ledger) (ceiling : Nat) (h : l.holds) (bounded : l.funded ≤ ceiling) :
    l.balance + l.activeGrants ≤ ceiling ∧ l.settledUsage + l.loss + l.expired ≤ ceiling := by
  simp only [Ledger.holds, Ledger.held] at h
  omega

/-- PostgreSQL needs no check of the total. Its columns are nonnegative
`BIGINT`s, and recorded usage holds both the overage and every leased unit a
credit can restore, so the three funding terms fit `u64`. -/
theorem bigint_ledger_columns_fit_the_unit_domain
    (deposited overage restored usage : Nat) (d : deposited ≤ 2 ^ 63 - 1)
    (u : usage ≤ 2 ^ 63 - 1) (within : overage + restored ≤ usage) :
    deposited + overage + restored ≤ 2 ^ 64 - 1 := by
  omega

/-- A refused quote the restored balance funds grows the grant to exactly it. -/
theorem a_funded_need_is_granted (available sized needed : Nat)
    (funded : needed ≤ available) (larger : sized ≤ needed) :
    consolidationGrant available sized needed = needed := by
  simp [consolidationGrant, funded]
  omega

/-! Billing-cycle periods (#186). An external billing system starts each
period, identified by its own id and carrying its own end. Starts are grouped
into cycles. While a cycle is open (`now` before its end), a start amends it:
an earlier end is refused, an end at least `least` past the cycle's is the
next cycle arriving early and is refused unless the start raises the
allowance, an end more than `bound` after the cycle began
re-anchors the cycle at `now` and is refused only if it is also more than
`bound` after `now`, and otherwise it deposits only the increase of its
allowance over the cycle's highest and keeps or extends the end. Once the cycle has ended, a start
opens a new one, ending within `bound` of its start and at least `least` after
the previous cycle's end: a `rollover` on the caller's date. A repeated id and an
allowance above the caller's ceiling move nothing. A cycle that ends with no
successor lapses: its allowance expires and nothing is deposited. Instants are
modelled by number. The model departs from `billing::plan_start` in three ways,
each a separate obligation that both backends test: a cycle the rollover has
closed counts as ended whatever the caller's clock (the code also tests the
ledger's period start), a new cycle starts one microsecond after the previous
period's start when the clock is behind (the model starts it at `now`), and the
code distinguishes its refusals (superseded, the next cycle arriving early, a
cycle at its start limit, an end out of range) where the model only refuses,
and does not model the start limit, a refusal that moves nothing. The store's
locks, the order of a rollover page, and leaving a cycle, which deposits
nothing and which a provisioner may not do while an operator's start funds
the cycle, are tested, not modelled. -/
structure Cycle where
  start : Nat
  ends : Nat
  /-- The highest allowance authorized in the cycle. -/
  allowance : Nat
  deriving DecidableEq, Repr

structure BillingAccount where
  ledger : Ledger
  cycle : Option Cycle
  /-- Every accepted start, by id, with its end. -/
  started : List (Nat × Nat)
  /-- Units the current cycle has deposited. -/
  cycleFunded : Nat

/-- Funding added to the current allowance without a boundary: an amendment's
increase. -/
def raiseAllowance (l : Ledger) (units : Nat) : Ledger :=
  { l with deposited := l.deposited + units, allowanceBalance := l.allowanceBalance + units }

theorem raise_allowance_preserves_conservation (l : Ledger) (units : Nat) (h : l.holds) :
    (raiseAllowance l units).holds := by
  simp only [Ledger.holds, Ledger.funded, Ledger.held, Ledger.balance, raiseAllowance] at *
  omega

/-- Open a cycle ending at `ends`, which must be after `now`, within `bound`
of it, and no earlier than `floor`: the previous cycle's end plus `least`, or
zero for a first cycle. -/
def openCycle (a : BillingAccount) (id ends allowance now floor bound : Nat) :
    BillingAccount :=
  if ends ≤ now ∨ now + bound < ends ∨ ends < floor then a
  else { ledger := rollover a.ledger allowance, cycle := some ⟨now, ends, allowance⟩,
         started := (id, ends) :: a.started, cycleFunded := allowance }

/-- The start an amendment ending at `ends` leaves the open cycle `c`: its own,
while `ends` is within `bound` of it, and otherwise `now`, re-anchoring the
cycle as a plan change that resets the billing date does. -/
def anchor (c : Cycle) (ends now bound : Nat) : Nat :=
  if ends ≤ c.start + bound then c.start else now

/-- Amend the open cycle `c`: never moving its end earlier or past `bound`
from its anchor, and as far as the next cycle's earliest end only for an
upgrade, since without an increase such an end is the next cycle arriving
early. -/
def amendCycle (a : BillingAccount) (c : Cycle) (id ends allowance now least bound : Nat) :
    BillingAccount :=
  if ends < c.ends ∨ anchor c ends now bound + bound < ends ∨
      (c.ends + least ≤ ends ∧ allowance ≤ c.allowance) then a
  else { ledger := raiseAllowance a.ledger (allowance - c.allowance),
         cycle := some ⟨anchor c ends now bound, ends, max allowance c.allowance⟩,
         started := (id, ends) :: a.started,
         cycleFunded := a.cycleFunded + (allowance - c.allowance) }

/-- A start while the cycle `c` is open: an upgrade that resets the billing
date, raising the allowance and moving the end later, opens a new cycle at
`now` with the full allowance, as a billing system charges a full new period
(#194); it is not spaced from `c`'s end, since an upgrade is never refused.
Any other start amends `c`. -/
def startInCycle (a : BillingAccount) (c : Cycle) (id ends allowance now least bound : Nat) :
    BillingAccount :=
  if c.allowance < allowance ∧ c.ends < ends then openCycle a id ends allowance now 0 bound
  else amendCycle a c id ends allowance now least bound

def startPeriod (a : BillingAccount) (id ends allowance ceiling now least bound : Nat) :
    BillingAccount :=
  match a.started.lookup id with
  | some _ => a
  | none =>
    if ceiling < allowance then a
    else match a.cycle with
      | some c => if now < c.ends then startInCycle a c id ends allowance now least bound
                  else openCycle a id ends allowance now (c.ends + least) bound
      | none => openCycle a id ends allowance now 0 bound

def lapse (a : BillingAccount) : BillingAccount :=
  { a with ledger := rollover a.ledger 0 }

/-- What the current cycle has funded is exactly its highest allowance. -/
def BillingAccount.fundsItsCycle (a : BillingAccount) : Prop :=
  match a.cycle with
  | some c => a.cycleFunded = c.allowance
  | none => a.cycleFunded = 0

theorem a_billing_start_preserves_conservation (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (h : a.ledger.holds) :
    (startPeriod a id ends allowance ceiling now least bound).ledger.holds := by
  unfold startPeriod
  split
  · exact h
  · split
    · exact h
    · split
      · split
        · unfold startInCycle; split
          · unfold openCycle; split
            · exact h
            · exact rollover_preserves_conservation _ _ h
          · unfold amendCycle; split
            · exact h
            · exact raise_allowance_preserves_conservation _ _ h
        · unfold openCycle; split
          · exact h
          · exact rollover_preserves_conservation _ _ h
      · unfold openCycle; split
        · exact h
        · exact rollover_preserves_conservation _ _ h

/-- **The funding bound.** However many starts a cycle receives, with new ids,
later ends, upgrades or downgrades, what it has deposited equals its highest
authorized allowance. An upgrade that resets the billing date opens a new
cycle, which has funded exactly its own allowance. -/
theorem a_cycle_funds_exactly_its_highest_allowance (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (h : a.fundsItsCycle) :
    (startPeriod a id ends allowance ceiling now least bound).fundsItsCycle := by
  unfold startPeriod
  split
  · exact h
  · split
    · exact h
    · split
      · rename_i c hc
        simp only [BillingAccount.fundsItsCycle, hc] at h
        split
        · unfold startInCycle; split
          · unfold openCycle; split
            · simp [BillingAccount.fundsItsCycle, hc, h]
            · simp [BillingAccount.fundsItsCycle]
          · unfold amendCycle; split
            · simp [BillingAccount.fundsItsCycle, hc, h]
            · simp only [BillingAccount.fundsItsCycle]; omega
        · unfold openCycle; split
          · simp [BillingAccount.fundsItsCycle, hc, h]
          · simp [BillingAccount.fundsItsCycle]
      · unfold openCycle; split
        · exact h
        · simp [BillingAccount.fundsItsCycle]

/-- Under one ceiling, a cycle's allowance, and so what it funds, never
exceeds it. -/
theorem a_cycle_stays_within_the_ceiling (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat)
    (within : ∀ c, a.cycle = some c → c.allowance ≤ ceiling) :
    ∀ c, (startPeriod a id ends allowance ceiling now least bound).cycle = some c →
      c.allowance ≤ ceiling := by
  intro c hc
  unfold startPeriod at hc
  split at hc
  · exact within c hc
  · split at hc
    · exact within c hc
    · rename_i bounded
      split at hc
      · rename_i c' hc'
        split at hc
        · unfold startInCycle at hc; split at hc
          · unfold openCycle at hc; split at hc
            · exact within c hc
            · simp at hc; subst hc; simp; omega
          · unfold amendCycle at hc; split at hc
            · exact within c hc
            · simp at hc; subst hc; have := within c' hc'; simp; omega
        · unfold openCycle at hc; split at hc
          · exact within c hc
          · simp at hc; subst hc; simp; omega
      · unfold openCycle at hc; split at hc
        · exact within c hc
        · simp at hc; subst hc; simp; omega

theorem a_billing_start_never_touches_a_top_up (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) :
    (startPeriod a id ends allowance ceiling now least bound).ledger.topupBalance =
      a.ledger.topupBalance := by
  unfold startPeriod startInCycle amendCycle openCycle
  repeat' split
  all_goals rfl

/-- A retried or reordered delivery of an accepted start moves nothing. -/
theorem a_started_period_never_starts_again (a : BillingAccount)
    (id ends ends' allowance ceiling now least bound : Nat)
    (seen : a.started.lookup id = some ends') :
    startPeriod a id ends allowance ceiling now least bound = a := by
  simp [startPeriod, seen]

/-- A start either moves nothing or records its id. -/
theorem a_billing_start_refuses_or_records (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) :
    startPeriod a id ends allowance ceiling now least bound = a ∨
      (startPeriod a id ends allowance ceiling now least bound).started.lookup id = some ends := by
  unfold startPeriod startInCycle amendCycle openCycle
  repeat' split
  all_goals first | exact Or.inl rfl | exact Or.inr (by simp [List.lookup])

theorem a_repeated_billing_start_is_idempotent (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) :
    startPeriod (startPeriod a id ends allowance ceiling now least bound) id ends allowance ceiling
        now least bound =
      startPeriod a id ends allowance ceiling now least bound := by
  rcases a_billing_start_refuses_or_records a id ends allowance ceiling now least bound with
    unchanged | recorded
  · rw [unchanged, unchanged]
  · exact a_started_period_never_starts_again _ id ends ends allowance ceiling now least bound recorded

/-- A late event for an earlier cycle never replaces the open one. -/
theorem an_earlier_billing_period_never_replaces_a_later_one (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (earlier : ends < c.ends) :
    startPeriod a id ends allowance ceiling now least bound = a := by
  have : ¬ c.ends < ends := by omega
  unfold startPeriod
  split
  · rfl
  · split
    · rfl
    · simp [open_, current, startInCycle, amendCycle, earlier, this]

/-- An open cycle's end only moves later, so a later end never brings the next
full allowance sooner; its start stays, or moves to the start's `now` when the
billing date is reset. -/
theorem an_open_cycle_end_never_moves_earlier (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) :
    ∀ c', (startPeriod a id ends allowance ceiling now least bound).cycle = some c' →
      c.ends ≤ c'.ends ∧ (c'.start = c.start ∨ c'.start = now) := by
  intro c' hc
  unfold startPeriod at hc
  split at hc
  · rw [open_] at hc; simp at hc; subst hc; simp
  · split at hc
    · rw [open_] at hc; simp at hc; subst hc; simp
    · simp only [open_, current, if_true] at hc
      unfold startInCycle at hc
      split at hc
      · rename_i reset
        unfold openCycle at hc
        split at hc
        · rw [open_] at hc; simp at hc; subst hc; simp
        · simp at hc; subst hc; exact ⟨by simp; omega, Or.inr rfl⟩
      · unfold amendCycle at hc
        split at hc
        · rw [open_] at hc; simp at hc; subst hc; simp
        · rename_i keeps
          simp at hc; subst hc; simp only [anchor]
          constructor
          · omega
          · split <;> simp

/-- With no cycle open, a fresh start within the ceiling and the bound opens
one with the full allowance. -/
theorem a_first_billing_period_starts (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (none_open : a.cycle = none)
    (fresh : a.started.lookup id = none) (bounded : allowance ≤ ceiling)
    (after : now < ends) (within : ends ≤ now + bound) :
    (startPeriod a id ends allowance ceiling now least bound).cycle = some ⟨now, ends, allowance⟩ ∧
      (startPeriod a id ends allowance ceiling now least bound).ledger.allowanceBalance = allowance := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ (ends ≤ now ∨ now + bound < ends) := by omega
  simp [startPeriod, openCycle, rollover, *]

/-- In an open cycle, a start that does not reset the billing date with an
upgrade deposits only the increase over the cycle. -/
theorem an_open_cycle_start_adds_only_the_increase (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (fresh : a.started.lookup id = none)
    (bounded : allowance ≤ ceiling) (keeps : c.ends ≤ ends) (within : ends ≤ c.start + bound)
    (before_next : ends < c.ends + least) (no_reset : allowance ≤ c.allowance ∨ ends ≤ c.ends) :
    (startPeriod a id ends allowance ceiling now least bound).ledger.deposited =
      a.ledger.deposited + (allowance - c.allowance) := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ (c.allowance < allowance ∧ c.ends < ends) := by omega
  have anchored : anchor c ends now bound = c.start := by simp [anchor, within]
  have : ¬ (ends < c.ends ∨ c.start + bound < ends ∨
      (c.ends + least ≤ ends ∧ allowance ≤ c.allowance)) := by omega
  simp [startPeriod, startInCycle, amendCycle, raiseAllowance, *]

/-- A billing date reset without an upgrade: an end past the open cycle's
bound but within `bound` of `now`, and short of the next cycle's earliest end,
re-anchors the cycle at `now` and deposits nothing, so it is never refused for
good and never refunds the cycle. -/
theorem a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (fresh : a.started.lookup id = none)
    (bounded : allowance ≤ ceiling) (same : allowance ≤ c.allowance) (keeps : c.ends ≤ ends)
    (past : c.start + bound < ends) (reach : ends ≤ now + bound)
    (before_next : ends < c.ends + least) :
    (startPeriod a id ends allowance ceiling now least bound).cycle =
        some ⟨now, ends, c.allowance⟩ ∧
      (startPeriod a id ends allowance ceiling now least bound).ledger.deposited =
        a.ledger.deposited := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ (c.allowance < allowance ∧ c.ends < ends) := by omega
  have anchored : anchor c ends now bound = now := by
    simp only [anchor]; split <;> omega
  have : ¬ (ends < c.ends ∨ now + bound < ends ∨
      (c.ends + least ≤ ends ∧ allowance ≤ c.allowance)) := by omega
  have : ¬ (ends < c.ends ∨ now + bound < ends ∨ c.ends + least ≤ ends) := by omega
  have highest : max allowance c.allowance = c.allowance := Nat.max_eq_right same
  have nothing : allowance - c.allowance = 0 := by omega
  simp [startPeriod, startInCycle, amendCycle, raiseAllowance, *]

/-- An upgrade that keeps the billing date amends the open cycle: its start
and end stay, and it deposits only the increase. A cycle's own end is within
`bound` of its start, as every start that opens or amends one leaves it. -/
theorem an_upgrade_keeping_the_billing_date_adds_the_increase (a : BillingAccount)
    (id allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (fresh : a.started.lookup id = none)
    (bounded : allowance ≤ ceiling) (upgrade : c.allowance < allowance)
    (within : c.ends ≤ c.start + bound) :
    (startPeriod a id c.ends allowance ceiling now least bound).cycle =
        some ⟨c.start, c.ends, allowance⟩ ∧
      (startPeriod a id c.ends allowance ceiling now least bound).ledger.deposited =
        a.ledger.deposited + (allowance - c.allowance) := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ (c.allowance < allowance ∧ c.ends < c.ends) := by omega
  have anchored : anchor c c.ends now bound = c.start := by simp [anchor, within]
  have : ¬ (c.ends < c.ends ∨ c.start + bound < c.ends ∨
      (c.ends + least ≤ c.ends ∧ allowance ≤ c.allowance)) := by omega
  have : ¬ (c.start + bound < c.ends ∨ c.ends + least ≤ c.ends ∧ allowance ≤ c.allowance) := by
    omega
  have highest : max allowance c.allowance = allowance := Nat.max_eq_left (by omega)
  simp [startPeriod, startInCycle, amendCycle, raiseAllowance, *]

/-- **An upgrade that resets the billing date starts a new cycle** (#194).
While the cycle is open, a fresh start within the ceiling that raises the
allowance and moves the end later opens a new cycle at `now`: the unspent
allowance expires, the full new allowance is deposited, and what the new cycle
has funded is exactly that allowance. Its end need only be within `bound` of
`now`, not spaced from the open cycle's. -/
theorem an_upgrade_resetting_the_billing_date_starts_a_new_cycle (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (fresh : a.started.lookup id = none)
    (bounded : allowance ≤ ceiling) (upgrade : c.allowance < allowance) (later : c.ends < ends)
    (reach : ends ≤ now + bound) :
    (startPeriod a id ends allowance ceiling now least bound).cycle =
        some ⟨now, ends, allowance⟩ ∧
      (startPeriod a id ends allowance ceiling now least bound).ledger.allowanceBalance =
        allowance ∧
      (startPeriod a id ends allowance ceiling now least bound).cycleFunded = allowance := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ (ends ≤ now ∨ now + bound < ends) := by omega
  simp [startPeriod, startInCycle, openCycle, rollover, *]

/-- **An upgrade is never refused while its cycle is open.** A fresh start
within the ceiling that raises the allowance is recorded, whether it keeps the
billing date or resets it to an end within `bound` of `now`, however late in
the cycle and however far past the next cycle's earliest end that end
reaches. -/
theorem an_upgrade_in_an_open_cycle_is_never_refused (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (fresh : a.started.lookup id = none)
    (bounded : allowance ≤ ceiling) (keeps : c.ends ≤ ends) (upgrade : c.allowance < allowance)
    (within : c.ends ≤ c.start + bound) (reach : ends = c.ends ∨ ends ≤ now + bound) :
    (startPeriod a id ends allowance ceiling now least bound).started.lookup id = some ends := by
  have funded : ¬ ceiling < allowance := by omega
  unfold startPeriod
  simp only [fresh, open_, if_neg funded, if_pos current]
  unfold startInCycle
  by_cases reset : c.allowance < allowance ∧ c.ends < ends
  · rw [if_pos reset]
    have opens : ¬ (ends ≤ now ∨ now + bound < ends ∨ ends < 0) := by omega
    unfold openCycle
    rw [if_neg opens]
    simp [List.lookup]
  · rw [if_neg reset]
    have reaches : ¬ anchor c ends now bound + bound < ends := by
      simp only [anchor]; split <;> omega
    have amends : ¬ (ends < c.ends ∨ anchor c ends now bound + bound < ends ∨
        (c.ends + least ≤ ends ∧ allowance ≤ c.allowance)) := by omega
    unfold amendCycle
    rw [if_neg amends]
    simp [List.lookup]

/-- Without an increase, a start ending at least `least` past the open cycle's
end is the next cycle arriving early, and moves nothing until the cycle has
ended. -/
theorem the_next_cycle_arriving_early_is_refused (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (open_ : a.cycle = some c)
    (current : now < c.ends) (early : c.ends + least ≤ ends) (same : allowance ≤ c.allowance) :
    startPeriod a id ends allowance ceiling now least bound = a := by
  have : ¬ c.allowance < allowance := by omega
  unfold startPeriod
  split
  · rfl
  · split
    · rfl
    · simp [open_, current, startInCycle, amendCycle, early, same, this]

/-- Once the cycle has ended, a start opens a new one with the full allowance,
replacing what was left. -/
theorem an_ended_cycle_is_replaced_by_the_next (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (closed : a.cycle = some c)
    (ended : c.ends ≤ now) (fresh : a.started.lookup id = none) (bounded : allowance ≤ ceiling)
    (after : now < ends) (within : ends ≤ now + bound) (spaced : c.ends + least ≤ ends) :
    (startPeriod a id ends allowance ceiling now least bound).ledger.allowanceBalance = allowance ∧
      (startPeriod a id ends allowance ceiling now least bound).cycleFunded = allowance := by
  have : ¬ ceiling < allowance := by omega
  have : ¬ now < c.ends := by omega
  have : ¬ (ends ≤ now ∨ now + bound < ends ∨ ends < c.ends + least) := by omega
  simp [startPeriod, openCycle, rollover, *]

/-- **Funding over time.** A start leaves the current cycle unchanged; or
amends it, adding to what the cycle has funded only the rise in its
allowance, and never reaching the next cycle's earliest end unless it keeps
the cycle's own; or, while the cycle is open, resets it to a later end with a
strictly higher allowance, funding that allowance afresh; or opens a new
cycle ending at least `least` after it, however late the start is made. So
within one renewal interval funding is refreshed only by a strictly rising run
of allowances, which the ceiling bounds, and an amendment, however far it
moves the end, never refills a cycle. -/
theorem cycle_ends_advance_at_least_the_minimum (a : BillingAccount)
    (id ends allowance ceiling now least bound : Nat) (c : Cycle) (current : a.cycle = some c) :
    ∀ c', (startPeriod a id ends allowance ceiling now least bound).cycle = some c' →
      c' = c ∨
        (c.ends ≤ c'.ends ∧ (c'.ends < c.ends + least ∨ c'.ends = c.ends) ∧
          (startPeriod a id ends allowance ceiling now least bound).cycleFunded =
            a.cycleFunded + (c'.allowance - c.allowance)) ∨
        (now < c.ends ∧ c.ends < c'.ends ∧ c.allowance < c'.allowance ∧
          (startPeriod a id ends allowance ceiling now least bound).cycleFunded = c'.allowance) ∨
        c.ends + least ≤ c'.ends := by
  intro c' hc
  unfold startPeriod at hc ⊢
  cases hl : a.started.lookup id with
  | some e => simp only [hl, current] at hc; simp at hc; exact Or.inl hc.symm
  | none =>
    simp only [hl] at hc ⊢
    by_cases hceil : ceiling < allowance
    · rw [if_pos hceil, current] at hc; simp at hc; exact Or.inl hc.symm
    · rw [if_neg hceil] at hc ⊢
      simp only [current] at hc ⊢
      by_cases hnow : now < c.ends
      · rw [if_pos hnow] at hc ⊢
        unfold startInCycle at hc ⊢
        by_cases reset : c.allowance < allowance ∧ c.ends < ends
        · rw [if_pos reset] at hc ⊢
          unfold openCycle at hc ⊢
          by_cases hr : ends ≤ now ∨ now + bound < ends ∨ ends < 0
          · rw [if_pos hr, current] at hc; simp at hc; exact Or.inl hc.symm
          · rw [if_neg hr] at hc ⊢
            simp at hc; subst hc; right; right; left; simp; omega
        · rw [if_neg reset] at hc ⊢
          unfold amendCycle at hc ⊢
          by_cases hr : ends < c.ends ∨ anchor c ends now bound + bound < ends ∨
              (c.ends + least ≤ ends ∧ allowance ≤ c.allowance)
          · rw [if_pos hr, current] at hc; simp at hc; exact Or.inl hc.symm
          · rw [if_neg hr] at hc ⊢
            simp at hc; subst hc; right; left; simp; omega
      · rw [if_neg hnow] at hc
        unfold openCycle at hc; split at hc
        · rw [current] at hc; simp at hc; exact Or.inl hc.symm
        · simp at hc; subst hc; right; right; right; simp; omega

/-- A lapsed subscription keeps no paid units and is funded nothing. -/
theorem a_lapsed_billing_period_expires_and_deposits_nothing (a : BillingAccount)
    (h : a.ledger.holds) :
    (lapse a).ledger.holds ∧ (lapse a).ledger.allowanceBalance = 0 ∧
      (lapse a).ledger.deposited = a.ledger.deposited ∧
      (lapse a).ledger.topupBalance = a.ledger.topupBalance := by
  refine ⟨rollover_preserves_conservation a.ledger 0 h, ?_, ?_, ?_⟩ <;> simp [lapse, rollover]

end Tollgate.Conservation

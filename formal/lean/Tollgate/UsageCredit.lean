import Init.Omega
import Tollgate.Conservation

/-!
The compensating credit (INVARIANTS.md 44). An operator names an account and a
request ID. The store derives the amount from the recorded charge and applies it
at most once; the charge itself never changes.

The model proves the order of the answers, and that every answer but `applied`
changes nothing; that a charge is credited once, a repeat reporting the first
record; that the record accounts for every unit of the charge; that overage is
forgiven and grants nothing; that a leased charge returns the top-up share first
and never returns to either bucket more than recorded usage proves was drawn
from it; that the allowance share of a closed period expires; that no other
account or lease moves; and that the movement it makes on a ledger is
`Conservation.restore`, which preserves the funding equation.

The split needs the units already credited on a lease plus the new charge to fit
within the lease's recorded usage. `an_uncredited_charge_fits` is why they do:
usage is the sum of the accepted charges, and the credited ones are a subset
that excludes the one being credited.

A reported failure (INVARIANTS.md 48) records a charge and credits it in one
transition. The model proves that a request already recorded changes nothing,
that an unmarked charge and one on a forfeited lease are billed without a
credit, that no other request is credited, and that the state a credited report
leaves is the one recording the charge and crediting it afterwards would leave.

Each transition is assumed atomic, which `MemoryStore` gets from one mutex and
`PostgresStore` from one transaction holding the lease and account rows. Units
are natural numbers; finite widths, SQL and the request path are outside the
model, and the mirrored store suites witness the implementation.
-/
namespace Tollgate.UsageCredit

/-- What funded a recorded charge. -/
inductive Source
  | leased (lease : Nat)
  | overage
  deriving DecidableEq, Repr

/-- A recorded usage event, which no transition here changes. -/
structure Charge where
  account : Nat
  units : Nat
  source : Source
  deriving DecidableEq, Repr

/-- A lease's accounting, as far as a credit reads and writes it. -/
structure Lease where
  used : Nat
  fromAllowance : Nat
  restoredTopup : Nat
  restoredAllowance : Nat
  /-- Whether the period that funded the lease is still the account's. -/
  current : Bool
  deriving DecidableEq, Repr

/-- Neither bucket has had more returned to it than recorded usage proves was
drawn from it. A lease spends its allowance first. -/
def Lease.bounded (l : Lease) : Prop :=
  l.restoredTopup ≤ l.used - l.fromAllowance ∧
    l.restoredAllowance ≤ min l.used l.fromAllowance

/-- The part of a credit of `units` that goes to the top-up bucket: as much as
proven top-up spend still allows. -/
def topupShare (l : Lease) (units : Nat) : Nat :=
  min units (l.used - l.fromAllowance - l.restoredTopup)

def creditLease (l : Lease) (units : Nat) : Lease :=
  { l with
    restoredTopup := l.restoredTopup + topupShare l units,
    restoredAllowance := l.restoredAllowance + (units - topupShare l units) }

/-- Usage arriving for a lease, before or after it settles. -/
def ingest (l : Lease) (units : Nat) : Lease := { l with used := l.used + units }

theorem top_up_is_returned_first (l : Lease) (units : Nat) :
    (units ≤ l.used - l.fromAllowance - l.restoredTopup → topupShare l units = units) ∧
      (l.used - l.fromAllowance - l.restoredTopup ≤ units →
        topupShare l units = l.used - l.fromAllowance - l.restoredTopup) := by
  unfold topupShare
  omega

theorem a_lease_credit_accounts_for_every_unit (l : Lease) (units : Nat) :
    (creditLease l units).restoredTopup + (creditLease l units).restoredAllowance =
      l.restoredTopup + l.restoredAllowance + units ∧
    (creditLease l units).restoredTopup = l.restoredTopup + topupShare l units ∧
    (creditLease l units).used = l.used := by
  refine ⟨?_, rfl, rfl⟩
  simp only [creditLease, topupShare]
  omega

theorem the_split_stays_within_proven_spend (l : Lease) (units : Nat) (h : l.bounded)
    (fits : l.restoredTopup + l.restoredAllowance + units ≤ l.used) :
    (creditLease l units).bounded := by
  simp only [Lease.bounded, creditLease, topupShare] at *
  omega

/-- Later usage only widens both bounds. -/
theorem later_usage_keeps_the_split_bounded (l : Lease) (units : Nat) (h : l.bounded) :
    (ingest l units).bounded ∧ (ingest l units).used = l.used + units := by
  obtain ⟨top, allowance⟩ := h
  refine ⟨⟨?_, ?_⟩, rfl⟩ <;> simp only [ingest] <;> omega

def totalUnits : List (Nat × Nat) → Nat
  | [] => 0
  | e :: rest => e.2 + totalUnits rest

def creditedUnits (credited : Nat → Bool) : List (Nat × Nat) → Nat
  | [] => 0
  | e :: rest => (if credited e.1 then e.2 else 0) + creditedUnits credited rest

theorem credited_units_fit (credited : Nat → Bool) (events : List (Nat × Nat)) :
    creditedUnits credited events ≤ totalUnits events := by
  induction events with
  | nil => simp [creditedUnits, totalUnits]
  | cons e rest ih =>
    simp only [creditedUnits, totalUnits]
    split <;> omega

/-- The precondition of the split: a charge not yet credited fits in what the
lease's recorded charges leave beside the credited ones. -/
theorem an_uncredited_charge_fits (credited : Nat → Bool) (events : List (Nat × Nat))
    (e : Nat × Nat) (recorded : e ∈ events) (fresh : credited e.1 = false) :
    creditedUnits credited events + e.2 ≤ totalUnits events := by
  induction events with
  | nil => cases recorded
  | cons head rest ih =>
    simp only [creditedUnits, totalUnits]
    cases recorded with
    | head =>
      have := credited_units_fit credited rest
      simp [fresh]
      omega
    | tail _ later =>
      have := ih later
      split <;> omega

/-- What one credit wrote, by destination. -/
structure Record where
  toTopup : Nat
  toAllowance : Nat
  expired : Nat
  forgiven : Nat
  deriving DecidableEq, Repr

def Record.units (r : Record) : Nat := r.toTopup + r.toAllowance + r.expired + r.forgiven

structure State where
  accounts : Nat → Bool
  events : Nat → Option Charge
  credits : Nat → Option Record
  leases : Nat → Lease
  restored : Nat → Nat
  forgiven : Nat → Nat

inductive Answer
  | unknownAccount
  | notRecorded
  | otherAccount
  | applied (record : Record)
  | repeated (record : Record)
  deriving DecidableEq, Repr

def set {α : Type} (f : Nat → α) (key : Nat) (value : α) : Nat → α :=
  fun other => if other = key then value else f other

/-- The record a first credit of `c` writes. -/
def recordOf (s : State) (c : Charge) : Record :=
  match c.source with
  | .overage => ⟨0, 0, 0, c.units⟩
  | .leased lease =>
    let top := topupShare (s.leases lease) c.units
    if (s.leases lease).current then ⟨top, c.units - top, 0, 0⟩
    else ⟨top, 0, c.units - top, 0⟩

def move (s : State) (id : Nat) (c : Charge) : State :=
  match c.source with
  | .overage =>
    { s with
      credits := set s.credits id (some (recordOf s c)),
      forgiven := set s.forgiven c.account (s.forgiven c.account + c.units) }
  | .leased lease =>
    { s with
      credits := set s.credits id (some (recordOf s c)),
      leases := set s.leases lease (creditLease (s.leases lease) c.units),
      restored := set s.restored c.account (s.restored c.account + c.units) }

def credit (s : State) (account id : Nat) : State × Answer :=
  if s.accounts account then
    match s.events id with
    | none => (s, .notRecorded)
    | some c =>
      if c.account = account then
        match s.credits id with
        | some r => (s, .repeated r)
        | none => (move s id c, .applied (recordOf s c))
      else (s, .otherAccount)
  else (s, .unknownAccount)

theorem an_unknown_account_is_answered_first (s : State) (account id : Nat)
    (unknown : s.accounts account = false) : credit s account id = (s, .unknownAccount) := by
  simp [credit, unknown]

theorem an_unrecorded_event_changes_nothing (s : State) (account id : Nat)
    (known : s.accounts account = true) (missing : s.events id = none) :
    credit s account id = (s, .notRecorded) := by
  simp [credit, known, missing]

theorem another_accounts_event_changes_nothing (s : State) (account id : Nat) (c : Charge)
    (known : s.accounts account = true) (recorded : s.events id = some c)
    (other : c.account ≠ account) : credit s account id = (s, .otherAccount) := by
  simp [credit, known, recorded, other]

theorem a_repeat_reports_the_first_record (s : State) (account id : Nat) (c : Charge) (r : Record)
    (known : s.accounts account = true) (recorded : s.events id = some c)
    (own : c.account = account) (done : s.credits id = some r) :
    credit s account id = (s, .repeated r) := by
  simp [credit, known, recorded, own, done]

theorem a_first_credit_is_applied (s : State) (account id : Nat) (c : Charge)
    (known : s.accounts account = true) (recorded : s.events id = some c)
    (own : c.account = account) (fresh : s.credits id = none) :
    credit s account id = (move s id c, .applied (recordOf s c)) := by
  simp [credit, known, recorded, own, fresh]

/-- A credit changes neither the accounts nor any recorded charge, and it
records exactly the credit it applied. -/
theorem a_move_records_the_credit_and_keeps_the_charges (s : State) (id : Nat) (c : Charge) :
    (move s id c).events = s.events ∧ (move s id c).accounts = s.accounts ∧
      (move s id c).credits id = some (recordOf s c) ∧
      (∀ other, other ≠ id → (move s id c).credits other = s.credits other) := by
  unfold move
  split <;> exact ⟨rfl, rfl, by simp [set], fun other h => by simp [set, h]⟩

/-- At most once: however often it is repeated, the second call leaves the first
call's state and reports its record. -/
theorem a_charge_is_credited_at_most_once (s : State) (account id : Nat) (c : Charge)
    (known : s.accounts account = true) (recorded : s.events id = some c)
    (own : c.account = account) (fresh : s.credits id = none) :
    credit (credit s account id).1 account id =
      ((credit s account id).1, .repeated (recordOf s c)) := by
  rw [a_first_credit_is_applied s account id c known recorded own fresh]
  have kept := a_move_records_the_credit_and_keeps_the_charges s id c
  exact a_repeat_reports_the_first_record _ account id c _
    (by rw [kept.2.1]; exact known) (by rw [kept.1]; exact recorded) own kept.2.2.1

theorem a_record_accounts_for_every_unit (s : State) (c : Charge) :
    (recordOf s c).units = c.units := by
  unfold recordOf Record.units
  split
  · simp
  · rename_i lease _
    have : topupShare (s.leases lease) c.units ≤ c.units := by
      unfold topupShare; omega
    dsimp only
    split <;> simp <;> omega

/-- Overage was never funded by money, so crediting it forgives what is owed and
grants nothing. -/
theorem overage_is_forgiven_and_grants_nothing (s : State) (id : Nat) (c : Charge)
    (overage : c.source = .overage) :
    recordOf s c = ⟨0, 0, 0, c.units⟩ ∧
      (move s id c).restored = s.restored ∧ (move s id c).leases = s.leases ∧
      (move s id c).forgiven c.account = s.forgiven c.account + c.units ∧
      (∀ other, other ≠ c.account → (move s id c).forgiven other = s.forgiven other) := by
  refine ⟨by simp [recordOf, overage], ?_⟩
  unfold move
  rw [overage]
  exact ⟨rfl, rfl, by simp [set], fun other h => by simp [set, h]⟩

/-- A leased charge restores exactly its units to its own account, moves only
its own lease, and forgives nothing. -/
theorem a_leased_credit_restores_its_units (s : State) (id lease : Nat) (c : Charge)
    (leased : c.source = .leased lease) :
    (move s id c).restored c.account = s.restored c.account + c.units ∧
      (∀ other, other ≠ c.account → (move s id c).restored other = s.restored other) ∧
      (move s id c).leases lease = creditLease (s.leases lease) c.units ∧
      (∀ other, other ≠ lease → (move s id c).leases other = s.leases other) ∧
      (move s id c).forgiven = s.forgiven ∧ (recordOf s c).forgiven = 0 := by
  unfold move
  rw [leased]
  refine ⟨by simp [set], fun other h => by simp [set, h], by simp [set],
    fun other h => by simp [set, h], rfl, ?_⟩
  simp only [recordOf, leased]
  split <;> rfl

/-- The top-up share returns whatever the period; the allowance share returns to
a current period and expires from a closed one. -/
theorem the_allowance_share_follows_its_period (s : State) (lease : Nat) (c : Charge)
    (leased : c.source = .leased lease) :
    (recordOf s c).toTopup = topupShare (s.leases lease) c.units ∧
      ((s.leases lease).current = true →
        (recordOf s c).toAllowance = c.units - topupShare (s.leases lease) c.units ∧
          (recordOf s c).expired = 0) ∧
      ((s.leases lease).current = false →
        (recordOf s c).expired = c.units - topupShare (s.leases lease) c.units ∧
          (recordOf s c).toAllowance = 0) := by
  simp only [recordOf, leased]
  cases h : (s.leases lease).current <;> simp

/-- On the ledger, a leased credit is `Conservation.restore` of its record's
shares, so it preserves the funding equation. -/
theorem a_leased_credit_preserves_conservation (s : State) (lease : Nat) (c : Charge)
    (leased : c.source = .leased lease) (l : Conservation.Ledger) (h : l.holds) :
    (Conservation.restore l (recordOf s c).toTopup
        ((recordOf s c).toAllowance + (recordOf s c).expired) (s.leases lease).current).holds ∧
      (Conservation.restore l (recordOf s c).toTopup
        ((recordOf s c).toAllowance + (recordOf s c).expired) (s.leases lease).current).funded =
        l.funded + c.units := by
  refine ⟨Conservation.restore_preserves_conservation _ _ _ _ h, ?_⟩
  rw [(Conservation.restore_funds_exactly_what_it_returns _ _ _ _).1]
  have total := a_record_accounts_for_every_unit s c
  have none := (a_leased_credit_restores_its_units s 0 lease c leased).2.2.2.2.2
  unfold Record.units at total
  omega

/-- A new usage event reaching the ledger: it is kept, and a leased one adds to
its lease's recorded usage. -/
def record (s : State) (id : Nat) (c : Charge) : State :=
  match c.source with
  | .overage => { s with events := set s.events id (some c) }
  | .leased lease =>
    { s with
      events := set s.events id (some c),
      leases := set s.leases lease (ingest (s.leases lease) c.units) }

/-- Whether an expiry reclaim forfeited the lease that funded `c`. -/
def forfeits (forfeited : Nat → Bool) (c : Charge) : Bool :=
  match c.source with
  | .overage => false
  | .leased lease => forfeited lease

inductive Reported
  | duplicate
  | rejected
  | billed
  | declined
  | credited (record : Record)
  deriving DecidableEq, Repr

/-- One event of an ingest, which `failed` marks as a failure its holder
reports. -/
def report (s : State) (forfeited : Nat → Bool) (id : Nat) (c : Charge) (failed : Bool) :
    State × Reported :=
  match s.events id with
  | some _ => (s, .duplicate)
  | none =>
    if s.accounts c.account then
      let kept := record s id c
      if failed then
        if forfeits forfeited c then (kept, .declined)
        else (move kept id c, .credited (recordOf kept c))
      else (kept, .billed)
    else (s, .rejected)

theorem a_recorded_charge_is_kept_and_counted (s : State) (id : Nat) (c : Charge) :
    (record s id c).events id = some c ∧
      (∀ other, other ≠ id → (record s id c).events other = s.events other) ∧
      (record s id c).accounts = s.accounts ∧ (record s id c).credits = s.credits ∧
      (record s id c).restored = s.restored ∧ (record s id c).forgiven = s.forgiven ∧
      (∀ lease, c.source = .leased lease →
        (record s id c).leases lease = ingest (s.leases lease) c.units ∧
          ∀ other, other ≠ lease → (record s id c).leases other = s.leases other) ∧
      (c.source = .overage → (record s id c).leases = s.leases) := by
  unfold record
  cases h : c.source with
  | overage => simp [set]; intro other ne; simp [ne]
  | leased lease =>
    refine ⟨by simp [set], fun other ne => by simp [set, ne], rfl, rfl, rfl, rfl, ?_, ?_⟩
    · intro l same
      cases same
      exact ⟨by simp [set], fun other ne => by simp [set, ne]⟩
    · intro impossible
      cases impossible

theorem only_a_reclaimed_lease_forfeits (forfeited : Nat → Bool) (c : Charge) :
    (c.source = .overage → forfeits forfeited c = false) ∧
      (∀ lease, c.source = .leased lease → forfeits forfeited c = forfeited lease) := by
  constructor
  · intro h
    simp [forfeits, h]
  · intro lease h
    simp [forfeits, h]

/-- The first record of a request stands, whatever a replay declares. -/
theorem a_replayed_report_changes_nothing (s : State) (forfeited : Nat → Bool) (id : Nat)
    (c first : Charge) (failed : Bool) (recorded : s.events id = some first) :
    report s forfeited id c failed = (s, .duplicate) := by
  simp [report, recorded]

theorem a_report_for_an_unknown_account_changes_nothing (s : State) (forfeited : Nat → Bool)
    (id : Nat) (c : Charge) (failed : Bool) (fresh : s.events id = none)
    (unknown : s.accounts c.account = false) :
    report s forfeited id c failed = (s, .rejected) := by
  simp [report, fresh, unknown]

theorem an_unmarked_report_is_billed_without_a_credit (s : State) (forfeited : Nat → Bool)
    (id : Nat) (c : Charge) (fresh : s.events id = none)
    (known : s.accounts c.account = true) :
    report s forfeited id c false = (record s id c, .billed) := by
  simp [report, fresh, known]

theorem a_forfeited_report_is_billed_and_declined (s : State) (forfeited : Nat → Bool)
    (id : Nat) (c : Charge) (fresh : s.events id = none) (known : s.accounts c.account = true)
    (lost : forfeits forfeited c = true) :
    report s forfeited id c true = (record s id c, .declined) := by
  simp [report, fresh, known, lost]

/-- A credited report leaves the state that recording the charge and then
crediting it would, and writes that credit's record. -/
theorem a_credited_report_is_a_record_then_a_credit (s : State) (forfeited : Nat → Bool)
    (id : Nat) (c : Charge) (fresh : s.events id = none) (uncredited : s.credits id = none)
    (known : s.accounts c.account = true) (kept : forfeits forfeited c = false) :
    (report s forfeited id c true).1 = (credit (record s id c) c.account id).1 ∧
      (report s forfeited id c true).2 = .credited (recordOf (record s id c) c) ∧
      (credit (record s id c) c.account id).2 = .applied (recordOf (record s id c) c) := by
  have stored := a_recorded_charge_is_kept_and_counted s id c
  have applied : credit (record s id c) c.account id =
      (move (record s id c) id c, .applied (recordOf (record s id c) c)) :=
    a_first_credit_is_applied _ _ _ c (by rw [stored.2.2.1]; exact known) stored.1 rfl
      (by rw [stored.2.2.2.1]; exact uncredited)
  rw [applied]
  simp [report, fresh, known, kept]

/-- Whatever it answers, a report credits no other request. -/
theorem a_report_credits_only_its_own_charge (s : State) (forfeited : Nat → Bool)
    (id other : Nat) (c : Charge) (failed : Bool) (ne : other ≠ id) :
    (report s forfeited id c failed).1.credits other = s.credits other := by
  have stored := (a_recorded_charge_is_kept_and_counted s id c).2.2.2.1
  unfold report
  split
  · rfl
  · split
    · split
      · split
        · exact congrFun stored other
        · rw [(a_move_records_the_credit_and_keeps_the_charges _ id c).2.2.2 other ne]
          exact congrFun stored other
      · exact congrFun stored other
    · rfl

end Tollgate.UsageCredit

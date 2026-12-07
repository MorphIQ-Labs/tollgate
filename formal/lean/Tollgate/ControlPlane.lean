import Init.Omega

/-!
Control-plane authorization and administrative receipts (GL-98).
Credential authenticity is an input: these proofs do not establish TLS, RSA,
HMAC, clock accuracy, or a Rust refinement. A request reads one immutable
policy generation; ArcSwap publication supplies that implementation boundary.
Concurrent backend tests separately witness the transaction serialization
assumed by the receipt model. Arithmetic here is exact Nat, not SQL BIGINT.
-/
namespace Tollgate.ControlPlane

inductive Role | instance | operator | provisioner
  deriving DecidableEq, Repr

structure Identity where
  name : Nat
  role : Role
  deriving DecidableEq, Repr

def select (bearer certificate : Option Identity) : Option Identity :=
  match bearer, certificate with
  | none, none => none
  | some a, none | none, some a => some a
  | some a, some b => if a = b then some a else none

def allowed (bearer certificate : Option Identity) (required : Role) : Bool :=
  match select bearer certificate with
  | none => false
  | some identity => decide (identity.role = required)

theorem no_evidence_no_authority (required : Role) :
    allowed none none required = false := by rfl

theorem conflicting_identities_have_no_authority
    (a b : Identity) (different : a ≠ b) (required : Role) :
    allowed (some a) (some b) required = false := by
  simp [allowed, select, different]

theorem authorization_requires_matching_role
    (bearer certificate : Option Identity) (required : Role)
    (accepted : allowed bearer certificate required = true) :
    ∃ identity, select bearer certificate = some identity ∧ identity.role = required := by
  cases selected : select bearer certificate with
  | none => simp [allowed, selected] at accepted
  | some identity =>
    exact ⟨identity, rfl, by simpa [allowed, selected] using accepted⟩

theorem an_operator_cannot_fund_an_instance (name : Nat) :
    allowed (some ⟨name, .operator⟩) none .instance = false := by rfl

theorem an_instance_cannot_administer (name : Nat) :
    allowed (some ⟨name, .instance⟩) none .operator = false := by rfl

/-! Each route accepts a fixed role set (#39): the operator-only admin routes accept
`[operator]`, the shared ones `[operator, provisioner]`. A route belongs to
exactly one set, so disjointness is per route rather than per role pair. -/
def admitted (bearer certificate : Option Identity) (roles : List Role) : Bool :=
  match select bearer certificate with
  | none => false
  | some identity => roles.contains identity.role

def operatorOnly : List Role := [.operator]
def sharedAdmin : List Role := [.operator, .provisioner]

theorem no_evidence_is_never_admitted (roles : List Role) :
    admitted none none roles = false := by rfl

theorem admission_requires_a_listed_role
    (bearer certificate : Option Identity) (roles : List Role)
    (accepted : admitted bearer certificate roles = true) :
    ∃ identity, select bearer certificate = some identity ∧ identity.role ∈ roles := by
  cases selected : select bearer certificate with
  | none => simp [admitted, selected] at accepted
  | some identity =>
    exact ⟨identity, rfl, by simpa [admitted, selected] using accepted⟩

theorem a_provisioner_cannot_fund_or_publish_principals (name : Nat) :
    admitted (some ⟨name, .provisioner⟩) none operatorOnly = false := by rfl

/-- A compensating credit is funding (#98), so its routes are operator-only:
whatever evidence is presented, only an operator is admitted. -/
theorem only_an_operator_is_admitted_to_credit
    (bearer certificate : Option Identity)
    (accepted : admitted bearer certificate operatorOnly = true) :
    ∃ identity, select bearer certificate = some identity ∧ identity.role = .operator := by
  obtain ⟨identity, selected, listed⟩ :=
    admission_requires_a_listed_role bearer certificate operatorOnly accepted
  exact ⟨identity, selected, by simpa [operatorOnly] using listed⟩

theorem a_provisioner_reaches_the_shared_routes (name : Nat) :
    admitted (some ⟨name, .provisioner⟩) none sharedAdmin = true := by rfl

theorem an_instance_cannot_provision (name : Nat) :
    admitted (some ⟨name, .instance⟩) none sharedAdmin = false := by rfl

theorem an_operator_reaches_every_admin_route (name : Nat) :
    admitted (some ⟨name, .operator⟩) none operatorOnly = true ∧
    admitted (some ⟨name, .operator⟩) none sharedAdmin = true := ⟨rfl, rfl⟩

/-! Account provenance and the operator hold (#39). `origin` is written once
at creation; `setBy` is rewritten by every status write. Both are read inside
the serialization point of the write that depends on them — the backends'
row lock or mutex, witnessed by the mirrored store tests — which this model
takes as given by treating each transition as atomic. -/
inductive Authority | operator | provisioner
  deriving DecidableEq, Repr

inductive Status | active | suspended | closed
  deriving DecidableEq, Repr

structure Account where
  origin : Authority
  status : Status
  setBy : Authority
  deriving DecidableEq, Repr

inductive Refusal | notProvisioned | closed | operatorHold
  deriving DecidableEq, Repr

/-- The only account a provisioner can create: suspended, and its own. Balance
and capacity class are fixed by the backend and are not modelled here. -/
def createProvisioned : Account := ⟨.provisioner, .suspended, .provisioner⟩

/-- An operator's status write. Closed is terminal; every write, a repeat
included, records the operator as the author. -/
def operatorSetStatus (a : Account) (target : Status) : Except Refusal Account :=
  if a.status = .closed ∧ target ≠ .closed then .error .closed
  else .ok { a with status := target, setBy := .operator }

/-- The provisioner's only status transition. -/
def activate (a : Account) : Except Refusal Account :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if a.status = .closed then .error .closed
  else if a.status = .active then .ok a
  else if a.setBy = .operator then .error .operatorHold
  else .ok { a with status := .active, setBy := .provisioner }

theorem a_provisioned_account_activates :
    activate createProvisioned = .ok ⟨.provisioner, .active, .provisioner⟩ := by rfl

theorem an_operators_account_is_out_of_reach (status : Status) (setBy : Authority) :
    activate ⟨.operator, status, setBy⟩ = .error .notProvisioned := by rfl

theorem activation_leaves_closed_terminal (setBy : Authority) :
    activate ⟨.provisioner, .closed, setBy⟩ = .error .closed := by rfl

theorem repeated_activation_keeps_the_author (setBy : Authority) :
    activate ⟨.provisioner, .active, setBy⟩ = .ok ⟨.provisioner, .active, setBy⟩ := by rfl

theorem an_operator_suspension_refuses_activation :
    activate ⟨.provisioner, .suspended, .operator⟩ = .error .operatorHold := by rfl

theorem an_operator_can_suspend_and_lift (origin : Authority) (setBy : Authority) :
    operatorSetStatus ⟨origin, .active, setBy⟩ .suspended =
      .ok ⟨origin, .suspended, .operator⟩ ∧
    operatorSetStatus ⟨origin, .suspended, setBy⟩ .active =
      .ok ⟨origin, .active, .operator⟩ := ⟨rfl, rfl⟩

theorem operator_closure_is_terminal (origin : Authority) (setBy : Authority) :
    operatorSetStatus ⟨origin, .closed, setBy⟩ .active = .error .closed ∧
    operatorSetStatus ⟨origin, .closed, setBy⟩ .closed =
      .ok ⟨origin, .closed, .operator⟩ := ⟨rfl, rfl⟩

/-- Whatever an account held, once an operator suspends it no provisioner
activation succeeds until an operator writes the status again. -/
theorem an_operator_suspension_holds (a t : Account)
    (suspended : operatorSetStatus a .suspended = .ok t) :
    ∃ r, activate t = .error r := by
  obtain ⟨origin, status, setBy⟩ := a
  cases status <;> cases origin <;>
    simp [operatorSetStatus] at suspended <;> subst suspended <;> exact ⟨_, rfl⟩

/-- A provisioner's activation can only produce an active account, and never
changes who created it. -/
theorem activation_only_activates (a t : Account) (activated : activate a = .ok t) :
    t.status = .active ∧ t.origin = a.origin := by
  obtain ⟨origin, status, setBy⟩ := a
  cases origin <;> cases status <;> cases setBy <;>
    simp [activate] at activated <;> subst activated <;> exact ⟨rfl, rfl⟩

/-! Capacity-class authority (#186). A class an operator sets is held: a
provisioner may repeat it, which changes nothing, but never change it. The
class author is read inside the same serialization point as the write — the
backends' row lock or mutex, witnessed by the mirrored store tests — which this
model takes as given by treating each transition as atomic. Which classes an
identity may ask for is its manifest grant, checked before the store and not
modelled here. -/
inductive CapacityClass | bestEffort | assured
  deriving DecidableEq, Repr

structure Classified where
  origin : Authority
  closed : Bool
  capacityClass : CapacityClass
  setBy : Authority
  deriving DecidableEq, Repr

/-- What a provisioner's creation records: the class its creator set. -/
def createProvisionedClass : Classified := ⟨.provisioner, false, .bestEffort, .provisioner⟩

/-- An operator's class write. Closed is terminal; every write, a repeat
included, records the operator as the author. -/
def operatorSetClass (a : Classified) (target : CapacityClass) : Except Refusal Classified :=
  if a.closed then .error .closed
  else .ok { a with capacityClass := target, setBy := .operator }

/-- A provisioner's class write, for a class its grant lists. -/
def provisionerSetClass (a : Classified) (target : CapacityClass) :
    Except Refusal Classified :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if a.closed then .error .closed
  else if a.capacityClass = target then .ok a
  else if a.setBy = .operator then .error .operatorHold
  else .ok { a with capacityClass := target, setBy := .provisioner }

/-- Whether a write's result leaves `a` as it was: refused, or a no-op. -/
def leavesUnchanged (a : Classified) : Except Refusal Classified → Bool
  | .ok b => b == a
  | .error _ => true

theorem a_provisioner_changes_a_class_it_set :
    provisionerSetClass createProvisionedClass .assured =
      .ok ⟨.provisioner, false, .assured, .provisioner⟩ := by rfl

theorem an_operators_account_class_is_out_of_reach
    (closed : Bool) (c target : CapacityClass) (setBy : Authority) :
    provisionerSetClass ⟨.operator, closed, c, setBy⟩ target = .error .notProvisioned := by
  rfl

theorem a_closed_accounts_class_is_terminal
    (origin : Authority) (c target : CapacityClass) (setBy : Authority) :
    operatorSetClass ⟨origin, true, c, setBy⟩ target = .error .closed ∧
    provisionerSetClass ⟨.provisioner, true, c, setBy⟩ target = .error .closed := ⟨rfl, rfl⟩

theorem an_operator_sets_any_open_class
    (origin : Authority) (c target : CapacityClass) (setBy : Authority) :
    operatorSetClass ⟨origin, false, c, setBy⟩ target = .ok ⟨origin, false, target, .operator⟩ := by
  rfl

theorem repeating_a_class_keeps_its_author (c : CapacityClass) (setBy : Authority) :
    provisionerSetClass ⟨.provisioner, false, c, setBy⟩ c =
      .ok ⟨.provisioner, false, c, setBy⟩ := by
  cases c <;> cases setBy <;> rfl

theorem an_operator_class_refuses_a_change :
    provisionerSetClass ⟨.provisioner, false, .bestEffort, .operator⟩ .assured =
      .error .operatorHold ∧
    provisionerSetClass ⟨.provisioner, false, .assured, .operator⟩ .bestEffort =
      .error .operatorHold := ⟨rfl, rfl⟩

/-- Once an operator sets an account's class, every provisioner write is
refused or changes nothing, whatever it asks for. A refused or unchanged write
leaves the state it found, so no sequence of them moves the class either. -/
theorem an_operator_class_holds (a t : Classified) (c target : CapacityClass)
    (set : operatorSetClass a c = .ok t) :
    leavesUnchanged t (provisionerSetClass t target) = true := by
  obtain ⟨origin, closed, cls, setBy⟩ := a
  cases closed <;> simp [operatorSetClass] at set
  subst set
  cases origin <;> cases c <;> cases target <;> decide

/-! Budget-schedule authority (#186): the class hold's rule on a value with no
closed state, since a closed account's schedule is not refused. A schedule is
modelled as an optional allowance; what matters is equality, not its parts. -/
structure Scheduled where
  origin : Authority
  schedule : Option Nat
  setBy : Authority
  deriving DecidableEq, Repr

/-- An operator's schedule write; every write, a repeat included, records the
operator as the author. -/
def operatorSetSchedule (a : Scheduled) (target : Option Nat) : Scheduled :=
  { a with schedule := target, setBy := .operator }

/-- A provisioner's schedule write, within its ceiling. -/
def provisionerSetSchedule (a : Scheduled) (target : Option Nat) :
    Except Refusal Scheduled :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if a.schedule = target then .ok a
  else if a.setBy = .operator then .error .operatorHold
  else .ok { a with schedule := target, setBy := .provisioner }

theorem a_provisioner_changes_a_schedule_it_set (s target : Option Nat) :
    provisionerSetSchedule ⟨.provisioner, s, .provisioner⟩ target =
      .ok ⟨.provisioner, target, .provisioner⟩ := by
  by_cases same : s = target
  · subst same; simp [provisionerSetSchedule]
  · simp [provisionerSetSchedule, same]

theorem an_operators_account_schedule_is_out_of_reach
    (s target : Option Nat) (setBy : Authority) :
    provisionerSetSchedule ⟨.operator, s, setBy⟩ target = .error .notProvisioned := by
  rfl

theorem repeating_a_schedule_keeps_its_author (s : Option Nat) (setBy : Authority) :
    provisionerSetSchedule ⟨.provisioner, s, setBy⟩ s = .ok ⟨.provisioner, s, setBy⟩ := by
  simp [provisionerSetSchedule]

/-- Once an operator sets an account's schedule, every provisioner write is
refused or changes nothing, clearing it included. -/
theorem an_operator_schedule_holds (a : Scheduled) (s target : Option Nat) :
    provisionerSetSchedule (operatorSetSchedule a s) target =
        .ok (operatorSetSchedule a s) ∨
      ∃ r, provisionerSetSchedule (operatorSetSchedule a s) target = .error r := by
  obtain ⟨origin, schedule, setBy⟩ := a
  by_cases same : s = target
  · subst same; cases origin <;> simp [operatorSetSchedule, provisionerSetSchedule]
  · cases origin <;> simp [operatorSetSchedule, provisionerSetSchedule, same]

/-! Key-policy authority (#186). A credential's snapshot record is absent, live
or withdrawn, carries a generation, and records who wrote it. A provisioner may
not replace or withdraw a live policy an operator published, nor republish one
an operator withdrew; withdrawing a withdrawn policy is a no-op whoever asks.
An operator's publication states its generation and writes, author included,
only above the stored one; a provisioner's is allocated the stored generation
plus one. Store republication of an account's facts restamps a live policy
without writing its author, so it is not a transition here, and generation
exhaustion is the store's refusal, not modelled. -/
inductive Record | absent | live | withdrawn
  deriving DecidableEq, Repr

structure Policy where
  origin : Authority
  record : Record
  publishedBy : Authority
  generation : Nat
  deriving DecidableEq, Repr

/-- An operator's publication at `stated`: a no-op, author included, unless it
is above the stored generation. -/
def operatorPublish (p : Policy) (stated : Nat) : Policy :=
  if p.generation < stated then
    { p with record := .live, publishedBy := .operator, generation := stated }
  else p

/-- An operator's withdrawal: of a live policy, or again of a withdrawn one,
which takes it over. Nothing to withdraw changes nothing. -/
def operatorWithdraw (p : Policy) : Policy :=
  match p.record with
  | .absent => p
  | .live | .withdrawn => { p with record := .withdrawn, publishedBy := .operator }

/-- A provisioner's publication of an approved policy, at an allocated
generation. -/
def provisionerPublish (p : Policy) : Except Refusal Policy :=
  if p.origin ≠ .provisioner then .error .notProvisioned
  else if p.record ≠ .absent ∧ p.publishedBy = .operator then .error .operatorHold
  else .ok { p with record := .live, publishedBy := .provisioner, generation := p.generation + 1 }

/-- A provisioner's withdrawal. -/
def provisionerWithdraw (p : Policy) : Except Refusal Policy :=
  if p.origin ≠ .provisioner then .error .notProvisioned
  else if p.record = .withdrawn then .ok p
  else if p.record = .live ∧ p.publishedBy = .operator then .error .operatorHold
  else if p.record = .absent then .ok p
  else .ok { p with record := .withdrawn, publishedBy := .provisioner }

/-- Whether a write's result leaves `p` as it was: refused, or a no-op. -/
def policyUnchanged (p : Policy) : Except Refusal Policy → Bool
  | .ok q => q == p
  | .error _ => true

theorem a_provisioner_manages_its_own_policy (by_ : Authority) (g : Nat) :
    provisionerPublish ⟨.provisioner, .absent, by_, g⟩ =
      .ok ⟨.provisioner, .live, .provisioner, g + 1⟩ ∧
    provisionerPublish ⟨.provisioner, .live, .provisioner, g⟩ =
      .ok ⟨.provisioner, .live, .provisioner, g + 1⟩ ∧
    provisionerPublish ⟨.provisioner, .withdrawn, .provisioner, g⟩ =
      .ok ⟨.provisioner, .live, .provisioner, g + 1⟩ ∧
    provisionerWithdraw ⟨.provisioner, .live, .provisioner, g⟩ =
      .ok ⟨.provisioner, .withdrawn, .provisioner, g⟩ := by
  cases by_ <;> exact ⟨rfl, rfl, rfl, rfl⟩

theorem an_operators_account_policy_is_out_of_reach
    (record : Record) (by_ : Authority) (g : Nat) :
    provisionerPublish ⟨.operator, record, by_, g⟩ = .error .notProvisioned ∧
    provisionerWithdraw ⟨.operator, record, by_, g⟩ = .error .notProvisioned := ⟨rfl, rfl⟩

theorem withdrawing_nothing_or_again_changes_nothing (by_ : Authority) (g : Nat) :
    provisionerWithdraw ⟨.provisioner, .absent, by_, g⟩ =
      .ok ⟨.provisioner, .absent, by_, g⟩ ∧
    provisionerWithdraw ⟨.provisioner, .withdrawn, by_, g⟩ =
      .ok ⟨.provisioner, .withdrawn, by_, g⟩ := by
  cases by_ <;> exact ⟨rfl, rfl⟩

theorem an_operator_policy_refuses_the_provisioner (g : Nat) :
    provisionerPublish ⟨.provisioner, .live, .operator, g⟩ = .error .operatorHold ∧
    provisionerWithdraw ⟨.provisioner, .live, .operator, g⟩ = .error .operatorHold ∧
    provisionerPublish ⟨.provisioner, .withdrawn, .operator, g⟩ = .error .operatorHold :=
  ⟨rfl, rfl, rfl⟩

/-- An operator publication above the stored generation writes the policy and
its author. -/
theorem an_operator_publication_above_the_stored_generation_writes
    (p : Policy) (stated : Nat) (above : p.generation < stated) :
    operatorPublish p stated =
      { p with record := .live, publishedBy := .operator, generation := stated } := by
  simp [operatorPublish, above]

/-- An operator publication at or below the stored generation records nothing,
its author included, so it is not a hold: re-issuing a policy needs a
generation above the stored one. -/
theorem a_stale_operator_publication_records_nothing
    (p : Policy) (stated : Nat) (stale : stated ≤ p.generation) :
    operatorPublish p stated = p := by
  simp [operatorPublish, Nat.not_lt.mpr stale]

/-- Once an operator publication writes a credential's policy, every
provisioner publication or withdrawal is refused or changes nothing. -/
theorem an_operator_publication_holds (p : Policy) (stated : Nat)
    (above : p.generation < stated) :
    policyUnchanged (operatorPublish p stated) (provisionerPublish (operatorPublish p stated)) =
        true ∧
      policyUnchanged (operatorPublish p stated)
          (provisionerWithdraw (operatorPublish p stated)) = true := by
  rw [an_operator_publication_above_the_stored_generation_writes p stated above]
  obtain ⟨origin, record, by_, g⟩ := p
  cases origin <;> simp [provisionerPublish, provisionerWithdraw, policyUnchanged]

/-- Once an operator withdraws a credential's policy, every provisioner
publication or withdrawal is refused or changes nothing. A withdrawal of a
policy that never existed records nothing, so it is not a hold: an operator who
wants a credential to carry no policy revokes the credential. -/
theorem an_operator_withdrawal_holds (p : Policy) (exists_ : p.record ≠ .absent) :
    policyUnchanged (operatorWithdraw p) (provisionerPublish (operatorWithdraw p)) = true ∧
    policyUnchanged (operatorWithdraw p) (provisionerWithdraw (operatorWithdraw p)) = true := by
  obtain ⟨origin, record, by_, g⟩ := p
  cases record
  · exact absurd rfl exists_
  all_goals cases origin <;> simp [operatorWithdraw, provisionerPublish, provisionerWithdraw,
    policyUnchanged]

theorem withdrawing_nothing_records_nothing (origin by_ : Authority) (g : Nat) :
    operatorWithdraw ⟨origin, .absent, by_, g⟩ = ⟨origin, .absent, by_, g⟩ := by
  rfl

/-! Per-identity ownership (#187). A provisioned account records the identity
that created it, written once like `origin`; one created before the record
existed has none. Identities are modelled by number. `ownsUnattributed` is the
manifest's grant, which it gives to at most one identity. -/
structure Ownership where
  origin : Authority
  createdBy : Option Nat
  deriving DecidableEq, Repr

/-- Whether provisioner identity `caller` may administer the account. -/
def reaches (caller : Nat) (ownsUnattributed : Bool) (o : Ownership) : Bool :=
  match o.origin, o.createdBy with
  | .operator, _ => false
  | .provisioner, some creator => creator == caller
  | .provisioner, none => ownsUnattributed

/-- What a provisioner's creation records. -/
def createdByIdentity (caller : Nat) : Ownership := ⟨.provisioner, some caller⟩

theorem a_provisioner_reaches_what_it_created (caller : Nat) (owns : Bool) :
    reaches caller owns (createdByIdentity caller) = true := by
  simp [reaches, createdByIdentity]

theorem another_provisioners_account_is_out_of_reach (caller creator : Nat) (owns : Bool)
    (distinct : creator ≠ caller) :
    reaches caller owns (createdByIdentity creator) = false := by
  simp [reaches, createdByIdentity, distinct]

theorem an_operators_account_is_out_of_every_provisioners_reach
    (caller : Nat) (owns : Bool) (createdBy : Option Nat) :
    reaches caller owns ⟨.operator, createdBy⟩ = false := by
  rfl

theorem an_unattributed_account_needs_the_manifest_grant (caller : Nat) :
    reaches caller false ⟨.provisioner, none⟩ = false := by
  rfl

theorem the_manifests_owner_reaches_unattributed_accounts (caller : Nat) :
    reaches caller true ⟨.provisioner, none⟩ = true := by
  rfl

/-- With at most one owner of unattributed accounts, no account is reachable by
two distinct provisioner identities. -/
theorem no_account_has_two_provisioner_owners (a b : Nat) (ownsA ownsB : Bool)
    (o : Ownership) (distinct : a ≠ b) (oneOwner : ¬ (ownsA = true ∧ ownsB = true))
    (reachedByA : reaches a ownsA o = true) : reaches b ownsB o = false := by
  obtain ⟨origin, createdBy⟩ := o
  cases origin <;> cases createdBy <;> simp [reaches] at reachedByA ⊢
  · cases ownsB
    · rfl
    · exact absurd ⟨reachedByA, rfl⟩ oneOwner
  · subst reachedByA; exact distinct

structure Funding where
  topup : Nat
  deposited : Nat
  deriving DecidableEq, Repr

structure Receipt where
  before : Funding
  after : Funding
  deriving DecidableEq, Repr

def deposit (before : Funding) (units : Nat) : Receipt :=
  ⟨before, ⟨before.topup + units, before.deposited + units⟩⟩

theorem receipt_records_the_predecessor (before : Funding) (units : Nat) :
    (deposit before units).before = before := by rfl

theorem receipt_records_exact_funding (before : Funding) (units : Nat) :
    (deposit before units).after.topup = before.topup + units ∧
    (deposit before units).after.deposited = before.deposited + units := by
  exact ⟨rfl, rfl⟩

theorem serialized_receipts_join (before : Funding) (a b : Nat) :
    (deposit (deposit before a).after b).before = (deposit before a).after := by rfl

theorem deposits_conserve_the_funding_difference
    (before : Funding) (units : Nat) (bounded : before.topup ≤ before.deposited) :
    (deposit before units).after.deposited - (deposit before units).after.topup =
      before.deposited - before.topup := by
  simp only [deposit]
  omega

/-! Replacements model the complete budget schedule as a value. Serialization
is a precondition: PostgreSQL row locks and the memory mutex are witnessed
separately by the concurrent backend tests. -/
structure ReplacementReceipt (α : Type) where
  before : α
  after : α

def replaceValue {α : Type} (before after : α) : ReplacementReceipt α :=
  ⟨before, after⟩

theorem replacement_records_predecessor {α : Type} (before after : α) :
    (replaceValue before after).before = before := by rfl

theorem serialized_replacements_join {α : Type} (before a b : α) :
    (replaceValue (replaceValue before a).after b).before =
      (replaceValue before a).after := by rfl

theorem repeated_replacement_is_a_noop {α : Type} (value : α) :
    (replaceValue value value).before = (replaceValue value value).after := by rfl

structure CredentialState where
  account : Nat
  key : Nat
  revoked : Bool
  deriving DecidableEq, Repr

def retire (before : CredentialState) : ReplacementReceipt CredentialState :=
  replaceValue before { before with revoked := true }

theorem retirement_preserves_identity (before : CredentialState) :
    (retire before).after.account = before.account ∧
    (retire before).after.key = before.key := by exact ⟨rfl, rfl⟩

theorem retirement_records_predecessor (before : CredentialState) :
    (retire before).before = before := by rfl

theorem repeated_retirement_is_a_noop (before : CredentialState) :
    (retire (retire before).after).before = (retire (retire before).after).after := by rfl

theorem retirement_is_terminal (before : CredentialState) :
    (retire (retire before).after).after.revoked = true := by rfl

/-! Store-owned snapshot generations. The predecessor is the locked live or
revoked watermark, or zero for first publication; limit is u64::MAX in memory
and i64::MAX in PostgreSQL. No caller generation enters this transition.
Atomicity and agreement between the SQL column, push and receipt are backend
assumptions, witnessed separately by the mirrored integration tests. -/
def nextGeneration (previous limit : Nat) : Option Nat :=
  if previous < limit then some (previous + 1) else none

theorem allocated_generation_advances_exactly_once (previous limit next : Nat)
    (accepted : nextGeneration previous limit = some next) :
    next = previous + 1 ∧ previous < next ∧ next ≤ limit := by
  unfold nextGeneration at accepted
  split at accepted
  · simp only [Option.some.injEq] at accepted
    omega
  · cases accepted

theorem exhausted_generation_refuses (previous limit : Nat) (full : limit ≤ previous) :
    nextGeneration previous limit = none := by
  simp [nextGeneration, Nat.not_lt.mpr full]

theorem first_allocated_generation_is_one (limit : Nat) (positive : 0 < limit) :
    nextGeneration 0 limit = some 1 := by
  simp [nextGeneration, positive]

/-! Operator-approved provisioner policy (GH-43). Each field stands for its
complete typed Rust value, not a digest. Exact comparison and manifest parsing
are implementation assumptions; HTTP tests witness their field coverage and
pre-store refusal. One request uses one immutable authorization generation. -/
structure SnapshotPolicy where
  pricing : Nat
  limits : Nat
  permissions : Nat
  revision : Nat
  deriving DecidableEq, Repr

def approvePolicy (templates : List SnapshotPolicy) (candidate : SnapshotPolicy)
    (strict : Bool) : Option SnapshotPolicy :=
  if strict = true ∧ candidate ∈ templates then some candidate else none

theorem approved_policy_is_one_whole_template
    (templates : List SnapshotPolicy) (candidate published : SnapshotPolicy) (strict : Bool)
    (accepted : approvePolicy templates candidate strict = some published) :
    candidate = published ∧ strict = true ∧ candidate ∈ templates := by
  unfold approvePolicy at accepted
  split at accepted
  next h => exact ⟨Option.some.inj accepted, h.1, h.2⟩
  next h => cases accepted

theorem an_approved_strict_policy_can_publish
    (templates : List SnapshotPolicy) (candidate : SnapshotPolicy)
    (approved : candidate ∈ templates) :
    approvePolicy templates candidate true = some candidate := by
  simp [approvePolicy, approved]

theorem an_empty_template_set_grants_nothing (candidate : SnapshotPolicy) (strict : Bool) :
    approvePolicy [] candidate strict = none := by
  simp [approvePolicy]

theorem templates_never_authorize_elastic (templates : List SnapshotPolicy) (candidate : SnapshotPolicy) :
    approvePolicy templates candidate false = none := by
  simp [approvePolicy]

theorem removing_approval_refuses_future_publication
    (templates : List SnapshotPolicy) (candidate : SnapshotPolicy) (strict : Bool)
    (unapproved : candidate ∉ templates) :
    approvePolicy templates candidate strict = none := by
  simp [approvePolicy, unapproved]

end Tollgate.ControlPlane

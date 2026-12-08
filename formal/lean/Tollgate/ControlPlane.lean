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

/-! Operator holds on an account value (#186): its capacity class and its
budget schedule, one model for both. The value carries a flag that every
operator write of it sets and nothing clears. A provisioner may repeat a held
value, which changes nothing, but not change it. A closed account refuses a
class change; a schedule has no closed state, which is `closed = false`. Each
transition is atomic, as the backends' row lock or mutex makes it, witnessed by
the mirrored store tests. -/
structure Held (α : Type) where
  origin : Authority
  closed : Bool
  value : α
  held : Bool
  deriving DecidableEq, Repr

/-- An operator's write of the value, a repeat included. -/
def operatorSet {α : Type} (a : Held α) (target : α) : Except Refusal (Held α) :=
  if a.closed then .error .closed
  else .ok { a with value := target, held := true }

/-- A provisioner's write of the value, one its grant allows. -/
def provisionerSet {α : Type} [DecidableEq α] (a : Held α) (target : α) :
    Except Refusal (Held α) :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if a.closed then .error .closed
  else if a.value = target then .ok a
  else if a.held then .error .operatorHold
  else .ok { a with value := target }

theorem a_provisioner_changes_an_unheld_value {α : Type} [DecidableEq α] (v t : α)
    (differs : v ≠ t) :
    provisionerSet ⟨.provisioner, false, v, false⟩ t = .ok ⟨.provisioner, false, t, false⟩ := by
  simp [provisionerSet, differs]

theorem an_operators_account_value_is_out_of_reach {α : Type} [DecidableEq α]
    (closed : Bool) (v t : α) (held : Bool) :
    provisionerSet ⟨.operator, closed, v, held⟩ t = .error .notProvisioned := by
  simp [provisionerSet]

theorem a_closed_accounts_value_is_terminal {α : Type} [DecidableEq α]
    (origin : Authority) (v t : α) (held : Bool) :
    operatorSet ⟨origin, true, v, held⟩ t = .error .closed ∧
    provisionerSet ⟨.provisioner, true, v, held⟩ t = .error .closed := by
  simp [operatorSet, provisionerSet]

theorem an_operator_write_sets_and_holds {α : Type} (origin : Authority) (v t : α)
    (held : Bool) :
    operatorSet ⟨origin, false, v, held⟩ t = .ok ⟨origin, false, t, true⟩ := by
  simp [operatorSet]

theorem repeating_a_value_changes_nothing {α : Type} [DecidableEq α] (v : α) (held : Bool) :
    provisionerSet ⟨.provisioner, false, v, held⟩ v = .ok ⟨.provisioner, false, v, held⟩ := by
  simp [provisionerSet]

theorem a_held_value_refuses_a_change {α : Type} [DecidableEq α] (v t : α)
    (differs : v ≠ t) :
    provisionerSet ⟨.provisioner, false, v, true⟩ t = .error .operatorHold := by
  simp [provisionerSet, differs]

/-- Once an operator writes an account's class or schedule, every provisioner
write of it is refused or changes nothing. A refused or unchanged write leaves
the state it found, so no sequence of them moves the value either. -/
theorem an_operator_value_holds {α : Type} [DecidableEq α] (a t : Held α) (v target : α)
    (set : operatorSet a v = .ok t) :
    provisionerSet t target = .ok t ∨ ∃ r, provisionerSet t target = .error r := by
  obtain ⟨origin, closed, value, held⟩ := a
  cases closed <;> simp [operatorSet] at set
  subst set
  by_cases same : v = target
  · subst same; cases origin <;> simp [provisionerSet]
  · cases origin <;> simp [provisionerSet, same]

/-! Key-policy authority (#186). The hold is the account's, not one
credential's: a flag every operator write of any of the account's credential
policies sets and nothing clears, so revoking a held credential and issuing
another does not escape it. A credential's policy is absent, live or
withdrawn, at a generation. An operator's publication states its generation
and writes, holding the account, only above the stored one; its withdrawal of
a policy that exists, again included, holds the account, and one of a policy
that never existed records nothing. A provisioner's publication is allocated
the stored generation plus one. The account is the credential's, which is what
a provisioner's write is checked against, whatever account a principal-route
policy names. Issuance and revocation are never held; issuing a credential
whose policy already exists holds the account, since only an operator writes a
policy before its credential. Revocation is not a transition here; nor is
store republication of the account's facts, which writes no flag, or
generation exhaustion, the store's refusal. -/
inductive Record | absent | live | withdrawn
  deriving DecidableEq, Repr

structure Credential where
  record : Record
  generation : Nat
  deriving DecidableEq, Repr

structure PolicyAccount where
  origin : Authority
  held : Bool
  deriving DecidableEq, Repr

/-- An operator's publication at `stated` for one credential. -/
def operatorPublish (a : PolicyAccount) (c : Credential) (stated : Nat) :
    PolicyAccount × Credential :=
  if c.generation < stated then ({ a with held := true }, ⟨.live, stated⟩) else (a, c)

/-- An operator's withdrawal of one credential's policy. -/
def operatorWithdraw (a : PolicyAccount) (c : Credential) : PolicyAccount × Credential :=
  match c.record with
  | .absent => (a, c)
  | .live | .withdrawn => ({ a with held := true }, { c with record := .withdrawn })

/-- Issuing the credential of a principal whose policy is `c`. -/
def issue (a : PolicyAccount) (c : Credential) : PolicyAccount :=
  match c.record with
  | .absent => a
  | .live | .withdrawn => { a with held := true }

/-- A provisioner's publication of an approved policy for one credential. -/
def provisionerPublish (a : PolicyAccount) (c : Credential) : Except Refusal Credential :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if a.held then .error .operatorHold
  else .ok ⟨.live, c.generation + 1⟩

/-- A provisioner's withdrawal of one credential's policy. -/
def provisionerWithdraw (a : PolicyAccount) (c : Credential) : Except Refusal Credential :=
  if a.origin ≠ .provisioner then .error .notProvisioned
  else if c.record = .live ∧ a.held then .error .operatorHold
  else if c.record = .live then .ok { c with record := .withdrawn }
  else .ok c

theorem a_provisioner_manages_an_unheld_accounts_policies (c : Credential) (g : Nat) :
    provisionerPublish ⟨.provisioner, false⟩ c = .ok ⟨.live, c.generation + 1⟩ ∧
    provisionerWithdraw ⟨.provisioner, false⟩ ⟨.live, g⟩ = .ok ⟨.withdrawn, g⟩ := by
  simp [provisionerPublish, provisionerWithdraw]

theorem an_operators_account_policy_is_out_of_reach (held : Bool) (c : Credential) :
    provisionerPublish ⟨.operator, held⟩ c = .error .notProvisioned ∧
    provisionerWithdraw ⟨.operator, held⟩ c = .error .notProvisioned := by
  simp [provisionerPublish, provisionerWithdraw]

theorem withdrawing_nothing_or_again_changes_nothing (held : Bool) (g : Nat) :
    provisionerWithdraw ⟨.provisioner, held⟩ ⟨.absent, g⟩ = .ok ⟨.absent, g⟩ ∧
    provisionerWithdraw ⟨.provisioner, held⟩ ⟨.withdrawn, g⟩ = .ok ⟨.withdrawn, g⟩ := by
  simp [provisionerWithdraw]

theorem an_operator_publication_above_the_stored_generation_writes
    (a : PolicyAccount) (c : Credential) (stated : Nat) (above : c.generation < stated) :
    operatorPublish a c stated = ({ a with held := true }, ⟨.live, stated⟩) := by
  simp [operatorPublish, above]

/-- An operator publication at or below the stored generation records
nothing, the hold included: re-issuing a policy needs a generation above it. -/
theorem a_stale_operator_publication_records_nothing
    (a : PolicyAccount) (c : Credential) (stated : Nat) (stale : stated ≤ c.generation) :
    operatorPublish a c stated = (a, c) := by
  simp [operatorPublish, Nat.not_lt.mpr stale]

theorem withdrawing_nothing_records_nothing (a : PolicyAccount) (g : Nat) :
    operatorWithdraw a ⟨.absent, g⟩ = (a, ⟨.absent, g⟩) := by
  rfl

/-- A held account refuses every provisioner publication, on any credential,
one issued after the hold included, and every withdrawal of a live policy;
withdrawing anything else is a no-op. -/
theorem a_held_account_holds_every_credential (origin : Authority) (c : Credential) :
    (∃ r, provisionerPublish ⟨origin, true⟩ c = .error r) ∧
    (provisionerWithdraw ⟨origin, true⟩ c = .ok c ∨
      ∃ r, provisionerWithdraw ⟨origin, true⟩ c = .error r) := by
  obtain ⟨record, g⟩ := c
  cases origin <;> cases record <;> simp [provisionerPublish, provisionerWithdraw]

/-- Every operator write of a credential policy that writes leaves the account
held, so `a_held_account_holds_every_credential` applies to all its
credentials from then on. -/
theorem an_operator_policy_write_holds_the_account (a : PolicyAccount) (c : Credential)
    (stated : Nat) (above : c.generation < stated) (exists_ : c.record ≠ .absent) :
    (operatorPublish a c stated).1.held = true ∧ (operatorWithdraw a c).1.held = true := by
  obtain ⟨record, g⟩ := c
  cases record
  · exact absurd rfl exists_
  all_goals simp [operatorPublish, operatorWithdraw, above]

/-- Issuing a credential for a principal with no policy records nothing; one
for a principal whose policy an operator wrote first holds the account, so
`a_held_account_holds_every_credential` covers that policy too. -/
theorem issuing_onto_an_operators_policy_holds (a : PolicyAccount) (c : Credential) :
    (c.record = .absent → issue a c = a) ∧ (c.record ≠ .absent → (issue a c).held = true) := by
  obtain ⟨record, g⟩ := c
  cases record <;> simp [issue]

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

import Init.Omega

/-!
Exact natural-number model of how one limit of a fleet-scoped account is
divided between the instances serving it (INVARIANTS.md 49).

One claim changes one holder's record, so a step is modelled from the
claimant's side: `reserved` is what the allocator holds for it, `enforcing` is
what it attests it still enforces, `others` is the sum reserved for every other
live holder, and `target` is the claimant's fair part of `limit`. `settle` is
the transition; it is the scalar core of `tollgate_store::settle_claim`, which
applies it to the in-flight ceiling directly and to each rate bucket through
the bucket's rate.

The model proves that reservations never sum past the limit, that a holder is
never told to enforce more than is reserved for it, that share leaves a holder
only by its own attestation, that a grant takes everything free before it
reports anything pending, and that a pending answer is exactly a grant short of
the claimant's part. It follows that what the holders enforce never sums past
the limit while each enforces what it was last answered.

What it leaves out: how the fair parts are computed (their sum and their floor
are Rust properties), the coupling of a bucket's capacity to its rate, grant
lifetimes and the reclaim grace, and the holder's local enforcement. A holder
answered `pending`, or never answered, deliberately enforces the published
limit rather than its share; that excess is the stated bound of invariant 49
and is outside this model, which describes the allocator's books.
-/

namespace Tollgate.LimitShares

/-- What a claimant still holds once its attestation is read: never more than
was reserved, never more than it says it enforces. -/
def attested (reserved enforcing : Nat) : Nat :=
  min reserved enforcing

structure Answer where
  /-- Reserved for the claimant after the claim. -/
  granted : Nat
  /-- What the claimant may enforce from now on. -/
  share : Nat
  /-- More is coming once another holder gives its share up. -/
  pending : Bool
  deriving DecidableEq

/-- Settle one claim on one limit. -/
def settle (limit others reserved enforcing target : Nat) : Answer :=
  if attested reserved enforcing < target then
    { granted := attested reserved enforcing
        + min (target - attested reserved enforcing)
              (limit - (attested reserved enforcing + others))
      share := attested reserved enforcing
        + min (target - attested reserved enforcing)
              (limit - (attested reserved enforcing + others))
      pending := decide (attested reserved enforcing
        + min (target - attested reserved enforcing)
              (limit - (attested reserved enforcing + others)) < target) }
  else
    { granted := attested reserved enforcing
      share := target
      pending := false }

theorem attested_le_reserved (reserved enforcing : Nat) :
    attested reserved enforcing ≤ reserved := by
  unfold attested; simp only [Nat.min_def]; split <;> omega

theorem attested_le_enforcing (reserved enforcing : Nat) :
    attested reserved enforcing ≤ enforcing := by
  unfold attested; simp only [Nat.min_def]; split <;> omega

/-- An attestation frees nothing the holder did not give up. -/
theorem attested_keeps_what_is_enforced (reserved enforcing : Nat)
    (still : reserved ≤ enforcing) : attested reserved enforcing = reserved := by
  unfold attested; simp only [Nat.min_def]; split <;> omega

/-- An attestation of less frees exactly the difference. -/
theorem attested_frees_what_is_given_up (reserved enforcing : Nat)
    (less : enforcing < reserved) : attested reserved enforcing = enforcing := by
  unfold attested; simp only [Nat.min_def]; split <;> omega

/-- Reservations never sum past the limit. -/
theorem reservations_stay_within_the_limit
    (limit others reserved enforcing target : Nat)
    (bounded : reserved + others ≤ limit) :
    (settle limit others reserved enforcing target).granted + others ≤ limit := by
  have h := attested_le_reserved reserved enforcing
  unfold settle; split
  · simp only [Nat.min_def]; split <;> omega
  · simp only; omega

/-- A holder is never told to enforce more than is reserved for it. -/
theorem share_is_within_the_reservation
    (limit others reserved enforcing target : Nat) :
    (settle limit others reserved enforcing target).share
      ≤ (settle limit others reserved enforcing target).granted := by
  unfold settle; split
  · simp only; omega
  · simp only; omega

/-- A claim never takes from the claimant what it still enforces: share leaves
a holder only by its own attestation. -/
theorem nothing_is_taken_without_attestation
    (limit others reserved enforcing target : Nat)
    (still : reserved ≤ enforcing) :
    reserved ≤ (settle limit others reserved enforcing target).granted := by
  have h := attested_keeps_what_is_enforced reserved enforcing still
  unfold settle; split
  · simp only; omega
  · simp only; omega

/-- Told to shrink, the holder keeps its reservation and is answered its part;
nothing is pending. -/
theorem a_shrink_is_told_before_it_is_taken
    (limit others reserved target : Nat) (smaller : target ≤ reserved) :
    settle limit others reserved reserved target
      = { granted := reserved, share := target, pending := false } := by
  have h := attested_keeps_what_is_enforced reserved reserved (Nat.le_refl _)
  unfold settle; rw [h]; split
  · omega
  · rfl

/-- Once the holder attests the smaller share, exactly that is reserved. -/
theorem an_attested_shrink_frees_the_difference
    (limit others reserved target : Nat) (smaller : target < reserved) :
    (settle limit others reserved target target).granted = target := by
  have h := attested_frees_what_is_given_up reserved target smaller
  unfold settle; rw [h]; split
  · omega
  · rfl

/-- A grant takes everything free before it stops short: it reaches the
claimant's part, or nothing is left. -/
theorem a_grant_takes_what_is_free
    (limit others reserved enforcing target : Nat)
    (bounded : reserved + others ≤ limit)
    (wants : attested reserved enforcing < target) :
    (settle limit others reserved enforcing target).granted = target
      ∨ (settle limit others reserved enforcing target).granted + others = limit := by
  have h := attested_le_reserved reserved enforcing
  unfold settle; rw [if_pos wants]
  simp only [Nat.min_def]; split <;> omega

/-- Pending is exactly a grant short of the claimant's part. -/
theorem pending_is_exactly_a_short_grant
    (limit others reserved enforcing target : Nat) :
    (settle limit others reserved enforcing target).pending = true
      ↔ (settle limit others reserved enforcing target).granted < target := by
  unfold settle; split
  · simp only [decide_eq_true_eq]
  · simp only; constructor
    · intro h; cases h
    · intro h; omega

/-- A pending answer means the limit is fully reserved: what is missing is
held by someone else, not withheld. -/
theorem pending_means_nothing_is_free
    (limit others reserved enforcing target : Nat)
    (bounded : reserved + others ≤ limit)
    (pending : (settle limit others reserved enforcing target).pending = true) :
    (settle limit others reserved enforcing target).granted + others = limit := by
  have short := (pending_is_exactly_a_short_grant limit others reserved enforcing target).mp pending
  have att := attested_le_reserved reserved enforcing
  by_cases wants : attested reserved enforcing < target
  · cases a_grant_takes_what_is_free limit others reserved enforcing target bounded wants with
    | inl reached => omega
    | inr full => exact full
  · unfold settle at short; rw [if_neg wants] at short; simp only at short; omega

/-- Growing, the claimant is told to enforce exactly what is reserved. -/
theorem a_grown_share_is_the_reservation
    (limit others reserved enforcing target : Nat)
    (wants : attested reserved enforcing < target) :
    (settle limit others reserved enforcing target).share
      = (settle limit others reserved enforcing target).granted := by
  unfold settle; rw [if_pos wants]

/-- A lone holder is granted the whole limit at once. -/
theorem a_lone_holder_is_granted_the_limit (limit reserved enforcing : Nat)
    (bounded : reserved ≤ limit) :
    (settle limit 0 reserved enforcing limit).share = limit
      ∧ (settle limit 0 reserved enforcing limit).pending = false := by
  have att := attested_le_reserved reserved enforcing
  by_cases wants : attested reserved enforcing < limit
  · have same := a_grown_share_is_the_reservation limit 0 reserved enforcing limit wants
    have full : (settle limit 0 reserved enforcing limit).granted = limit := by
      cases a_grant_takes_what_is_free limit 0 reserved enforcing limit (by omega) wants with
      | inl reached => exact reached
      | inr all => omega
    refine ⟨by omega, ?_⟩
    cases held : (settle limit 0 reserved enforcing limit).pending with
    | false => rfl
    | true =>
      have short :=
        (pending_is_exactly_a_short_grant limit 0 reserved enforcing limit).mp held
      omega
  · unfold settle; rw [if_neg wants]; exact ⟨rfl, rfl⟩

/-- While every holder enforces what it was last answered, what the fleet
enforces never sums past the limit. -/
theorem enforcement_stays_within_the_limit
    (limit others othersEnforced reserved enforcing target : Nat)
    (bounded : reserved + others ≤ limit)
    (othersHonest : othersEnforced ≤ others) :
    (settle limit others reserved enforcing target).share + othersEnforced ≤ limit := by
  have within := share_is_within_the_reservation limit others reserved enforcing target
  have sum := reservations_stay_within_the_limit limit others reserved enforcing target bounded
  omega

/-- A holder that expires or releases only loosens the bound for the rest. -/
theorem an_expiry_keeps_the_bound
    (limit others remaining granted : Nat)
    (bounded : granted + others ≤ limit) (fewer : remaining ≤ others) :
    granted + remaining ≤ limit := by
  omega

end Tollgate.LimitShares

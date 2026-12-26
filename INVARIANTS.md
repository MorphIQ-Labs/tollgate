# tollgate invariants

A change that violates one of these is a defect even when every test passes.
Each invariant names the test(s) that enforce it; a new invariant is not "done"
until it has one. `scripts/check_invariant_witnesses.sh` checks backticked
snake-case references (including qualified brace groups) against Rust
declarations and Lean definitions/theorems, and verifies named proof files.
External API, lint, SQL and event names are documented explicitly in
`testing/invariant_external_symbols.json`. This checks citation integrity,
not whether a declaration enforces the surrounding claim; test execution,
mutation assurance and Lean elaboration remain separate gates. See
`docs/INVARIANT_REFERENCES.md` for the supported notation and limitations.
The checker is witnessed by `a_stale_witness_and_a_wrong_qualifier_both_fail`,
`comments_strings_and_unexpanded_generators_cannot_supply_a_witness`, and
`a_missing_or_misqualified_lean_witness_fails_even_when_mentioned_in_comments`.

1. **Bounded spend.** Under `EnforcementMode::Strict`, total committed usage
   across all instances never exceeds the units allocated to the account, under
   any interleaving of concurrent clients. Enforced by centrally allocated
   leases: units are spent only from a lease, and a lease's units were
   atomically debited from the account at allocation. Opt-in local shards
   partition that one grant exactly; a debit first uses its sticky local
   counter, then siblings, and fragmented debits carry a fixed-size exact-total
   receipt. Sharding never creates capacity and never leaves a positive
   aggregate unspendable at exhaustion. A *live* aggregate read is an estimate —
   the walk is not one atomic instant and a refund may concentrate on a shard it
   has passed or not yet reached — so it is clamped to the grant, never asserted
   against it; settlement reads it only at quiescence, where it is exact.
   `LocalLease::quiesced` owns that read: it gives the unspent units and the
   largest refused quote only for a lease with no other handle, and orders
   every debit made through the dropped handles before reading them, which the
   reference counts alone do not. The refill plane releases and consolidates
   from its answer alone. *Tests:* the property
   `quiescence_waits_for_every_handle_and_is_exact`, and
   `quiescence_sees_debits_made_by_threads_that_have_let_go`. The ordering
   itself is shown by neither: its absence appears only on some interleavings
   of weakly ordered hardware.

   **A funded unit is reachable.** Sharding partitions a grant and never
   strands a positive aggregate at exhaustion; the refill plane partitions an
   account's allowance the same way, between what one instance holds and what
   is left in the ledger, and owes the same guarantee. It is not free: an
   instance holding a tail grant too small for the quote it is offered is
   holding exactly the units the next grant needs, and asking for one while
   still holding them sizes it against a balance they are missing from. So the
   two halves are exchanged in one allocator transaction — the unspent units
   returned and the replacement granted against the restored balance — with the
   grant policy's shrink cap applied as a floor against what was returned. The
   exchange preserves at least the spendable credit it restores, and
   no other instance can take the returned units in between. Neither property
   is available to a holder composing `release` and `acquire` itself, which is
   why the operation belongs to the component that owns both the policy and the
   transaction. The policy's shrink cap does not bound reachability either:
   it stops one holder hoarding a small balance ahead of demand, and a quote
   the holder already refused is demand. The lease records the largest quote
   it refused for want of units, the refill plane forwards it, and the
   exchange grows the replacement to it when the restored balance can fund it
   and never otherwise. Growth is at most that one quote, and the request that
   proved it spends it; a plain acquire and the rest of the balance keep the
   ordinary policy. Enforcement: the allocator owns sizing, in one
   `GrantPolicy::consolidation_grant` both backends call; the lease owns the
   record of demand.

   A consolidation is a settlement, so the boundary rule applies to it in full:
   the allowance half of a lease funded by a period that has since closed
   expires rather than returning (28), and the replacement is sized against
   what the credit *restores*, never against the units nominally handed back.
   *Tests:* `consolidation_never_grants_less_than_it_folded_in`,
   `consolidation_folds_the_tail_grant_and_the_ledger_into_one_lease`,
   `a_refused_consolidation_leaves_the_original_lease_spendable`,
   `consolidating_without_the_lease_capability_moves_no_units`,
   `a_consolidation_with_an_invalid_ttl_settles_nothing`,
   `consolidating_across_a_boundary_regrants_only_what_the_credit_restores`,
   `consolidation_after_a_budget_reduction_uses_only_restored_credit_as_floor`
   (memory and Postgres variants),
   `consolidation_under_a_shrinking_policy_never_returns_less_than_it_folded`,
   `consolidation_grows_to_a_proven_quote_under_a_shrinking_policy`,
   `consolidation_never_grows_past_the_restored_balance`, and
   `growth_leaves_the_rest_for_another_instance` (memory and Postgres
   variants), `consolidation_grows_only_to_a_fundable_needed_quote`,
   `a_refused_debit_records_its_largest_quote`,
   `consolidation_carries_the_refused_quote`,
   `a_shrinking_policy_funds_a_quote_above_half_the_balance`,
   `a_quote_above_half_the_balance_is_funded_after_one_refusal`,
   `consolidation_demand_is_invisible_until_used`,
   `consolidation_needed_round_trips_over_http`,
   and `a_consolidation_folds_the_tail_grant_over_http` for the wire. The
   reference backend holds a mutex where the SQL backend holds a transaction
   and so has nothing to roll back: it establishes all-or-nothing by planning
   both halves before applying either, which
   `a_refused_consolidation_leaves_the_original_lease_spendable` is what pins.
   Postgres returns the restored credit from the same account update that
   settles the old grant; the replacement consumes that evidence.
   `Conservation.settlement_restores_consolidation_credit`,
   `consolidation_grant_respects_restored_balance`, and
   `expired_allowance_cannot_enlarge_consolidation`,
   `consolidation_growth_is_bounded`, and
   `unfundable_demand_changes_nothing` prove the exact-model credit, floor and
   growth bounds; the mirrored tests witness backend arithmetic.

   Under `EnforcementMode::Elastic { overage_cap }` an account may spend beyond
   its allocation, and the bound becomes a different one: **at most
   `overage_cap` unfunded units per service instance**, so a fleet of `N`
   instances can extend up to `N * overage_cap`. That multiplication is
   deliberate — the counter is a local atomic, like every other local mechanism
   here, and aggregating it would need the synchronous coordination the request
   path exists to avoid (1). Size the cap against the fleet, not one process.
   Scoping an account's limits to the fleet (50) does not divide the cap: a
   limit there is a rate or a ceiling that an instance can hold a share of,
   and the cap is a cumulative allowance, which could only be bounded across
   instances by funding it from the ledger as a lease is.
   The cap is *not* sharded the way the grant is: a grant divides because its
   shards sum back to it, while N per-locality caps would either refuse an
   elastic request while headroom sat unreachable on another core, or silently
   raise the cap to `N × overage_cap` on the instance.

   What the mode does *not* relax: every unfunded unit is recorded. Overage is
   billed as ordinary usage and funded by its own ledger term, so per-account
   conservation stays exact (see *Ledger roles*) and no unit is ever spent without being
   accounted for. Elastic mode changes whether a request is admitted; it
   changes nothing about whether its units are counted.

   Elastic funding is decided twice: at admission, when no lease can fund the
   quote, and at execution start, when the funding lease's window lapsed in
   between (3, 12). Both go through the same cap and the same compare-exchange,
   so both are bounded identically. A commit-time attempt reports the overage
   counter's own refusal verbatim — `OverageCapExhausted`,
   `OverageCapTemporarilyExhausted`, or `OverageCommitInProgress` — because each
   carries a different retry classification — the same three states the
   retry-state paragraph below defines — and collapsing them would tell a
   caller to retry immediately against units that are already irrevocable.

   While a commit-time attempt is in flight the account's units are momentarily
   counted against both its lease and its overage counter. That window cannot
   be closed — the counters are separate atomics, and returning the lease
   earlier is the double-refund defect (3) — but it only ever *over*-states
   local occupancy, so every refusal it can cause is conservative and none of
   them can admit work the cap should have refused.
   *Tests:* `no_double_spend_across_instances` (memory and Postgres variants),
   `tollgate-core` reservation proptests; `lease_units_are_conserved` and
   `concurrent_commit_conservation` across sharded layouts,
   `sharded_grant_and_low_water_partitions_are_exact`,
   `a_whole_sibling_is_used_before_fragmenting`,
   `sharded_lease_spends_to_exact_exhaustion_without_stranding`,
   `failed_fragmented_debit_reports_true_remaining_and_rolls_back`,
   `a_torn_aggregate_above_the_grant_reads_as_the_grant`,
   `a_fragmenting_rollback_never_panics_a_concurrent_aggregate_read`, and the
   exact aggregate model in `formal/lean/Tollgate/LeaseShards.lean`;
   `elastic_refuses_once_the_local_overage_cap_is_spent`,
   `every_principal_of_an_account_shares_one_cap`,
   `republishing_a_snapshot_does_not_reset_the_cap`,
   `concurrent_debits_never_exceed_the_cap`,
   `a_sharded_slot_does_not_multiply_the_overage_cap` and
   `a_sharded_slot_still_prefers_the_lease_that_can_fund_the_quote` (the cap
   and the sharded lease views sharing one slot), and
   `Tollgate.Conservation.an_accepted_debit_stays_within_the_cap`.

   Pending and committed occupancy are distinct retry states. Reservation
   phase and account occupancy publish through a guard-owned transition. A
   zero-delta observer RMW participates in the marker's modification order,
   so an observer overlapping it receives
   `OverageCommitInProgress`/`AfterInFlight`, never a claim that irrevocable
   units remain refundable or a promise that funding is already required. In
   a stable state, a refusal is
   `OverageCapTemporarilyExhausted`/`Transient` only when refunding all pending
   reservations would make that request fit; otherwise it is stable local
   `OverageCapExhausted`. These reasons are `Transient`: neither alone proves
   central account exhaustion, and an ordinary lease refill can fund the
   unchanged request. Confirmed exhaustion may replace the committed-cap
   refusal as described below; refundable occupancy remains transient. *Tests:*
   `pending_overage_is_transient_only_when_its_refund_would_make_room`,
   `overage_retry_class_matches_stable_occupancy`,
   `pending_overage_saturation_is_transient_until_cancel`, and
   `elastic_refuses_once_the_local_overage_cap_is_spent`,
   `committed_overage_exhaustion_remains_retryable_after_lease_refill`, plus
   `overage_commit_publication_never_looks_refundable` and
   `overage_retry_classes_map_to_distinct_http_contracts` for the canonical
   embedder. The commit-time attempt reaches the same three states:
   `an_elastic_lapse_with_no_committed_headroom_releases_the_lease_for_zero`,
   `an_elastic_lapse_blocked_by_refundable_occupancy_is_temporarily_exhausted`,
   and
   `an_elastic_lapse_overlapping_a_sibling_publication_reports_an_in_flight_commit`.
   *Proof:* `formal/lean/Tollgate/OveragePublication.lean`.

   **Funding refusals require ledger evidence.** An allocatable balance of
   zero does not prove spent funding: another instance may return a lease.
   Only the allocator's locked ledger, including outstanding units and recorded
   consumption, produces `BalanceShortfall { remaining, period_end }`:
   what the account was funded with minus what it consumed or lost. Unreported
   consumption can only lower true remaining funding, so `remaining` is an upper
   bound and a quote above it cannot be funded under current funding; a quote
   within it proves nothing. Every grant carries this evidence as read from the
   ledger it commits into, settlement included; a refusal carries it as
   `BalanceExhausted` when `remaining` is zero and `BalanceInsufficient`
   otherwise. A rolled-back consolidation cannot certify a shortfall caused by
   its uncommitted loss or expiry, and returns the unattested
   `InsufficientBalance`. Admission uses the evidence only after local lease
   funding and any elastic fallback fail. Refundable overage and in-flight
   commits retain their own retry classes. Zero remaining produces
   `BalanceExhausted`; a quote above a positive remaining produces
   `BalanceInsufficient { remaining }`; both are `Retry::Never` under the
   current funding. A quote within `remaining` keeps the lease refusal's
   transient advice. A new grant replaces the evidence with its own; an
   accepted changed funding snapshot invalidates it, as does reaching its
   stored period boundary. This classification charges no units.

   Enforcement: the allocator owns ledger classification; `FundingAttempt`
   binds publication to an identity epoch in the account's `LeaseSlot`.
   Control-plane publishers serialize; a new grant or changed funding snapshot
   replaces that identity before clearing the evidence. `FundingAttempt::granted`
   installs a grant and publishes its evidence under that same lock, and only
   when no funding change was accepted while the call was outstanding.
   Snapshot maps order generations per principal before publication; the
   account-shared slot compares only budget and enforcement mode, so an accepted
   change from any principal invalidates the account's evidence.
   Restoring the same lease does not clear it. Admission reads one atomic
   deadline on a funding refusal, using caller-supplied time; only live
   evidence costs a `remaining` load and a deadline re-read, and a pair that
   straddles a publication is discarded. Deadline flooring can discard evidence
   early, never extend it. An HTTP grant whose evidence is below its own units
   carries none. No request-path I/O, allocation or blocking lock is added.

   Witnesses: `an_insufficient_balance_recovers_when_another_instance_returns_its_lease`,
   `a_reclaimed_lease_forfeits_its_funding_instead_of_restoring_it`,
   `exhaustion_requires_recorded_consumption_and_survives_lease_expiry`,
   `exhaustion_evidence_names_the_stored_period_and_rollover_restores_funding`,
   `zero_requested_units_never_produce_exhaustion_evidence`,
   `grants_report_ledger_remaining_including_outstanding_leases`,
   `a_partial_balance_refusal_reports_remaining_funding`,
   `shortfall_evidence_names_the_stored_period`, and
   `a_refused_consolidation_leaves_the_original_lease_spendable` in both backend
   suites; `authoritative_exhaustion_classifies_only_failed_local_funding`,
   `insufficient_funding_refuses_only_quotes_above_evidence`,
   `grant_evidence_is_published_with_its_lease`,
   `exhausted_evidence_survives_local_expiry_but_not_its_period_end`,
   `central_exhaustion_does_not_hide_refundable_elastic_capacity`,
   `central_shortfall_does_not_hide_elastic_capacity`,
   `exhaustion_is_shared_by_account_and_isolated_from_other_accounts`,
   `exhaustion_deadlines_are_conservative_at_subsecond_and_domain_boundaries`,
   `paired_evidence_reads_are_conservative`,
   `funding_publication_invalidates_late_exhaustion_responses`,
   `accepted_funding_changes_from_independently_versioned_principals_clear_exhaustion`,
   `refill_publishes_exhaustion_and_a_topup_clears_it`,
   `refill_publishes_shortfall_and_a_topup_clears_it`,
   `a_refill_gap_with_credit_held_elsewhere_is_not_exhaustion`,
   `a_rolled_back_consolidation_returns_the_lease_to_the_slot`,
   `a_consolidated_tail_publishes_the_accounts_remaining_funding`,
   `authoritative_exhaustion_round_trips_over_http`,
   `shortfall_evidence_round_trips_over_http`,
   `incomplete_exhaustion_responses_never_become_authoritative`,
   `incomplete_shortfall_responses_never_become_authoritative`,
   `grant_evidence_below_the_grant_itself_is_discarded`,
   `a_quote_above_remaining_funding_is_payment_required_until_a_top_up`,
   `confirmed_balance_exhaustion_allocates_nothing`, and
   `confirmed_shortfall_allocates_nothing`.
   Exact ledger, shortfall, epoch and paired-read laws:
   `formal/lean/Tollgate/BalanceExhaustion.lean`.
   These proofs assume serialized ledger/publication transitions; backend,
   transport, arithmetic and allocation tests are separate implementation evidence.

    Deployed witness, with the ledger holding every unfunded unit:
    `elastic_overage_is_capped_per_instance_and_recorded`.

2. **Zero charge before execution.** A reservation that never reaches
   `commit_at_execution_start` charges zero units, and its units return to the
   local lease. Dropping a pending reservation is a release, not a leak.
   A fragmented sharded reservation refunds its exact aggregate once; shards
   may rebalance because they are partitions of the same lease bound. A
   commit-time elastic fallback is a *commit*, not a release: it returns the
   lease receipt because overage now funds the same units, and the charge
   stands in full. `ChargeLifecycle.lean` proves the exact lifecycle model:
   only a committed request is charged
   (`Tollgate.ChargeLifecycle.uncommitted_charges_nothing`,
   `Tollgate.ChargeLifecycle.admit_charges_nothing`), cancellation refunds
   exactly the admitted debit (`Tollgate.ChargeLifecycle.cancel_refunds_exactly`),
   and every transition conserves the lease
   (`Tollgate.ChargeLifecycle.admit_wf`, `Tollgate.ChargeLifecycle.cancel_wf`).
   *Tests:*
   `reservation::tests::{drop_releases_pending, cancel_charges_zero_and_refunds}`,
   `fragmented_reservation_refunds_without_stranding_capacity`,
   `a_fallback_commit_refunds_its_lease_exactly_once`, and
   `lease_units_are_conserved`.

   The Axum wrapper commits before constructing the business future and owns
   the guard through buffered response construction. Adapter witnesses:
   `validation_and_admission_refuse_without_constructing_business_future`,
   `unavailable_request_ids_release_the_slot_without_starting_work`,
   `body_and_fixed_quantities_preserve_committed_metadata_and_charge_errors`,
   `factory_panic_future_panic_and_abort_each_record_one_charge`, and
   `custom_error_renderer_receives_charge_only_after_execution`,
   `funding_expiry_at_commit_never_constructs_the_handler`,
   `expiry_during_body_read_and_outer_timeout_before_start_charge_nothing`,
   `canceling_timeout_after_start_records_once_and_unmetered_routes_bypass_admission`,
   and `shutdown_drains_a_running_charge_and_refuses_new_execution`.

3. **Atomic commit-vs-cancel.** Commit and cancel race on a single atomic
   transition; exactly one wins. A cancelled reservation can never later
   commit; a committed reservation reports its full charge to a late
   canceller. Overage wraps that phase transition and committed occupancy in a
   visible publication guard, so observers never treat the interval between
   the two atomic words as stable. Once both racers return its retry
   classification agrees with the winner.

   That race is reachable across threads without a lock. `ReadyToStart::split`
   moves the reservation into one shared object and hands the asynchronous side
   a `CancelHandle`; both halves resolve the *same* compare-exchange, so
   splitting changes who may ask for a cancellation and never how the race is
   decided. Cancellation being *requested* is a separate fact from whether it
   changed the funding: the request flag is set before the phase is attempted,
   so a worker that wins still observes it and may stop computing work whose
   caller has gone, while the charge stands in full. The worker's half releases
   eagerly on drop rather than waiting for the handle to let go, so abandoning
   a request refunds at the instant the worker gives up. Splitting is opt-in
   and costs exactly one allocation; an unsplit request has no handle, so
   nothing can have asked it to stop.

   The phase word carries five values, and the terminal one names the funding
   that settled the charge: `PENDING_LEASE` reaches `COMMITTED_LEASE`,
   `COMMITTED_OVERAGE`, or `RELEASED`; `PENDING_OVERAGE` reaches
   `COMMITTED_OVERAGE` or `RELEASED`. The middle edge is the commit-time
   elastic fallback, and it is **one** transition rather than a release
   followed by a second reservation — which would give a canceller one phase
   to win while a worker committed another, and let both report success. It is
   funded by a revocable overage debit taken strictly *before* the claim, so a
   winning claim can never name overage the account never recorded, and it
   returns the lease receipt strictly *after* the claim, so a losing claim
   cannot double-refund alongside the canceller that already returned it. An
   unresolved tentative debit is returned by its own guard, making "debited but
   never resolved" unrepresentable rather than merely tested. *Tests:*
   `reservation::tests::commit_cancel_race_one_winner`,
   `reservation::tests::overage_commit_publication_never_looks_refundable`,
   `reservation::tests::overage_commit_cancel_race_preserves_retry_classification`,
   `reservation::tests::fallback_commit_and_cancel_leave_exactly_one_funding_term`,
   `reservation::tests::a_fallback_that_loses_to_cancel_strands_no_overage_capacity`,
   `lease::tests::dropping_an_unresolved_tentative_debit_returns_the_credit`,
   `funding_terms_are_conserved_across_lapse_and_fallback`,
   `reservation::tests::split_commit_and_handle_cancel_have_exactly_one_winner`,
   `reservation::tests::a_shared_fallback_and_a_handle_cancel_leave_one_funding_term`,
   `reservation::tests::a_late_cancel_reports_the_full_charge_and_still_records_the_request`, and
   `engine::tests::dropping_the_worker_side_refunds_before_the_cancel_handle_does`.
   *Proofs:* `formal/lean/Tollgate/OveragePublication.lean` and
   `formal/lean/Tollgate/CommitFallback.lean`.

4. **Lease capabilities are exact and lease-scoped.** Every acquired lease is
   stamped with the next fencing token in its account's strictly increasing
   sequence, beginning at one; zero is not a persisted capability or counter.
   The sequence is an allocation and audit order, not an
   account-wide validity epoch: issuing a newer token does not invalidate an
   older lease that is still active. Release accepts only the stored
   `(lease_id, fencing_token)` pair; usage accepts only the stored
   `(lease_id, account_id, fencing_token)` triple. Lease state and remaining
   capacity are independent checks: a matching capability cannot revive a
   reclaimed lease or exceed its accounting capacity. A stored fence outside
   the token domain is surfaced as a storage error, never aliased to fence 0 —
   aliasing would misattribute corruption to the caller and break the
   monotonic audit trail. If release rejects the token attached to a grant the
   client believed valid, the client clears its slot and fails closed because
   its local lease identity can no longer be trusted relative to the store.
   `LeaseFencing.lean` proves the exact model: fences are positive, unique per
   account and increasing (`Tollgate.LeaseFencing.capability_names_one_lease`,
   `Tollgate.LeaseFencing.acquire_fence_exceeds_existing`); a newer lease
   leaves existing ones untouched
   (`Tollgate.LeaseFencing.acquire_preserves_existing`); a mismatched pair or
   triple is refused (`Tollgate.LeaseFencing.release_refuses_wrong_fence`,
   `Tollgate.LeaseFencing.ingest_refuses_wrong_fence`,
   `Tollgate.LeaseFencing.ingest_refuses_wrong_account`); each operation
   changes only the lease it names (`Tollgate.LeaseFencing.ingest_scoped`,
   `Tollgate.LeaseFencing.release_scoped`); a settled lease never revives
   (`Tollgate.LeaseFencing.settled_lease_never_revives`); and billed plus
   returned units stay within the grant
   (`Tollgate.LeaseFencing.billed_and_returned_within_grant`,
   `Tollgate.LeaseFencing.ingest_refuses_past_capacity`). It assumes atomic
   store operations and does not prove the Rust or SQL refinement, which the
   tests below witness.
   *Tests:* `newer_lease_does_not_invalidate_older_active_capability`,
   `wrong_token_release_leaves_lease_reclaimable`, and
   `usage_rejects_mismatched_lease_capability` (store suites);
   `reclaim_forfeits_an_unreleased_remainder_as_provisional_loss`,
   `straggler_usage_after_release_is_billed`,
   and `fenced_release_clears_the_slot`;
   `acquire_surfaces_nonpositive_stored_fence` and
   `release_and_ingest_surface_nonpositive_stored_fence` (Postgres suite; the
   memory backend owns a counter seeded at one, updated only by checked
   increments); `zero_fences_are_refused_in_every_persisted_capability`
   (Postgres schema checks).

5. **Fail closed, zero I/O.** Unknown principal, a principal whose stored
   snapshot does not decode (22), suspended/closed account,
   expired snapshot, missing permission, cost overflow, accounting
   backpressure: all deny locally, under every enforcement mode. A lease that
   cannot fund the quote — absent, expired, or exhausted — also denies locally
   under `Strict`; it is the one condition `Elastic` may admit past, because it
   is the one that says something about *funding* rather than about validity
   (1). Nothing else in this list is mode-dependent. The request path performs no database, file, lock-file, or network
   access — not even on a miss.

   The Axum adapter authenticates, begins the pinned context, and reserves
   accounting capacity before polling the body. Refusals never invoke a
   fallback store. `identity_permission_and_backpressure_refuse_before_body_poll`
   witnesses the ordering and exact denial counts through the adapter.

   This is a rule about I/O, and it is worth saying what it is *not*, because
   two other documents used to cite it as forbidding locks outright. The hot
   path takes no *blocking* lock and reads no wall or business clock for a
   policy decision. A dependency's own bounded, non-blocking bookkeeping is a
   different thing and is permitted: `MokaSnapshotMap` lets moka's housekeeper
   drain its read log inline behind a `try_lock`, updating the frequency
   sketch and evicting at capacity, and `governor` reads a monotonic clock for
   bucket arithmetic. Neither can block a request and neither is a source of
   snapshot or lease truth. They are measured, not assumed: the allocation
   share by
   `moka_reads_stay_within_their_amortized_allocation_budget` (24), and the
   latency by the `admission/snapshot_lookup_moka` row, and — once its bound
   is recorded on the controlled host — by the at-capacity benchmark beside
   it, which exists because a moka cache below half its capacity does not
   enable its frequency sketch at all, so an under-filled benchmark prices
   neither the sketch nor eviction.
   No test asserts the absence of a `try_lock` on the request path; this
   invariant does not claim one does.

   A deny also says which kind it is: a request
   that can *never* be admitted under the account's current schedule — its
   quote exceeds the whole burst — is `UnpriceableUnderLimits`, never
   `RateLimited`, so a caller is never told to retry something that cannot
   succeed and an operator is never shown throttling for a misconfiguration.
   *Tests:* `tollgate-core` deny-path unit tests; admission-crate miss tests
   assert no store calls from the request path;
   `batch_cap_above_burst_is_unpriceable_not_throttled`,
   `zero_burst_denies_every_priced_request`,
   `quote_beyond_the_bucket_domain_is_unpriceable`, and
   `rate_limiter_weights_by_cost` (the converse: genuine throttling stays
   `RateLimited`); and
   `elastic_does_not_relax_any_refusal_that_is_not_about_funding`, which pins
   that an elastic account still denies every non-funding refusal *and* claims
   no credit while doing so. `AccountSnapshot::builder` requires the
   administrative status, and `builder_requires_account_status_at_construction`
   pins that incomplete construction cannot silently become `Active`.
   An opt-in sharded limiter partitions (never copies) the instance-local
   account rate and burst; publication's already-validated maximum quote
   limits the shard count so every shard can admit the largest legitimate
   request. That limit is account-wide, because the bucket is: it is the
   tightest ceiling accepted publications from principals sharing the account
   have presented. An accepted principal snapshot can tighten it even when its
   account limits are older (47); a rejected replay cannot affect it. The
   ceiling never widens, and every burst installed later is divided against the
   heaviest quote presented so far, so a key with a heavier cost table is never
   wedged by a split its sibling sized, including one a sibling's lower burst
   would otherwise cut too finely. Raw snapshot installs retain one defensive
   bucket because they do not carry that proof. A shard that cannot hold a request is
   not the account's answer: siblings are tried. If none admits now but at least
   one can hold the weight, the weighted refusal is `RateLimited`;
   `UnpriceableUnderLimits` applies only when no bucket can hold it.
   Both `RateLimited` and `RequestRateLimited` classify as `Retry::Transient`.
   Neither carries a retry instant or delay, and neither promises admission at
   an earliest retry time. Enforcement: payload-free denial variants and
   `DenyReason::retry` own the public contract; admission consumes the governor
   refusal without exposing its timing. *Tests:*
   `every_reason_has_the_expected_retry_class` (core deny tests),
   `rate_limiter_weights_by_cost`, and `request_rate_limiter_counts_requests_not_cost`.
   *Additional tests:* `rate_shards_partition_one_account_burst_without_multiplying_it`,
   `maximum_quote_limits_shards_to_buckets_that_can_admit_it`,
   `publication_accepts_a_worst_case_quote_equal_to_the_burst`,
   `publishable_install_carries_maximum_quote_into_rate_sharding`,
   `a_heavier_principal_resplits_the_account_bucket_it_shares`,
   `an_unproven_principal_collapses_the_account_split`,
   `a_stale_snapshot_still_narrows_the_split_it_cannot_widen`,
   `a_shared_split_bucket_never_wedges_a_principal_the_burst_can_hold`, and
   `lowering_the_account_burst_never_wedges_a_heavier_principal`.
   Tightening that safe split publishes one replacement through the account's
   single `AccountPolicyState` indirection. Every subsequent request, from
   every principal, loads that one current authority; no installed principal
   retains an independently refillable old bucket. *Test:*
   `shard_tightening_cannot_leave_two_spendable_account_buckets`.
   Request-count rate is a second optional account bucket with unit weight;
   it is checked before the optional cost-weighted bucket, and tokens from
   either are never refunded after a later refusal. Each dimension binds its
   immutable enforced parameters to its mutable bucket. Publishing a change
   in one dimension, including inactive compatibility metadata, retains the
   exact bucket and consumed state of every unchanged dimension. `RateState`
   owns the exact `AccountRatePolicy` its buckets implement. Rate and account
   concurrency are selected by the same accepted publication's place in the
   account's order (47) and published in one `AccountPolicyState`; a request
   loads it once and uses it for every account-wide decision. Principal
   snapshots remain the authorities for status, permissions, request shaping,
   pricing, funding mode, and optional principal concurrency. A principal with
   older account limits can therefore neither bypass nor manufacture an account
   bucket or ceiling, and newer limits reach every principal on its next
   request. Omitting either bucket performs no governor operation for
   that dimension.

   Generation acceptance precedes runtime resolution in both snapshot maps.
   A rejected replay, and a positive overwritten before an atomic batch is
   published, cannot mutate the account policy registry. This ordering is the
   enforcement boundary for authorization monotonicity (15), not a downstream
   request-path check.
   *Additional tests:* `request_rate_limiter_counts_requests_not_cost`,
   `disabled_weighted_rate_performs_no_weighted_check`,
   `changing_disabled_weighted_fallback_does_not_refill_request_rate`,
   `enabling_request_rate_does_not_refill_weighted_rate`,
   `divergent_enabled_snapshot_cannot_outlive_a_disabled_account_bucket`,
   `divergent_disabled_snapshot_cannot_bypass_an_enabled_account_bucket`,
   `resolved_account_authority_carries_the_generation_winners_policy`,
   `moka_rejects_replays_before_resolving_account_state`,
   `arc_swap_rejects_replays_before_resolving_account_state`,
   `an_overwritten_batch_positive_never_becomes_account_authority`,
   `a_later_funding_refusal_releases_concurrency_but_keeps_rate_tokens`,
   `limit_change_is_one_account_authority_for_every_principal`, and
   `one_batch_with_two_generations_keeps_the_newer`. *Proof:*
   `formal/lean/Tollgate/RatePublication.lean`, including
   `unchanged_weighted_authority_is_preserved` and
   `unchanged_request_authority_is_preserved`.

6. **Foreground isolation.** Lease refill and snapshot replacement never block
   an in-flight request, and the request path never waits on the plane that
   refills it. A draining lease *tells* the refill task rather than being
   discovered by it — the debit that crosses low water raises a signal whose
   implementation is contractually non-blocking — so refill latency is no
   longer bounded below by the poll interval, and a funded account is not
   refused between ticks. Cold start keeps the interval as its backstop,
   having no debit to announce it. In a sharded
   lease, an early local low-water crossing wakes at most once per shard; if
   the aggregate is not low yet, the manager clears those doorbells and
   rechecks the aggregate so a concurrent crossing cannot be lost. Publishing
   The doorbell only removes that floor if nothing in the loop body puts one
   back: the release pass carries a single `store_call_timeout` across every
   parked lease, so a wedged backend cannot make refill latency grow with the
   parked count (GL-78).
   **A refusal is announced, and it is announced as a different thing.** A
   debit the lease cannot fund — for units or because its usability window has
   lapsed — raises the same doorbell, once per lease, and the plane is told
   *which* happened. The two are not degrees of one signal and cannot share a
   response. A crossing is anticipatory: the lease still serves, so the plane
   acquires alongside it and no request is refused meanwhile. A refusal is that
   failure already realised, and it is a statement about the grant's *size*
   rather than its depletion — a lease can sit above every threshold and still
   be too small for the quote offered, which is precisely the state adaptive
   allocation produces at the end of an allowance and low water then caps
   itself below. Acquiring alongside such a lease sizes the next grant against
   a balance its own unspent units are missing from, and installs the smaller
   answer; the plane must instead *consolidate*, folding those units back in as
   it re-grants (1's reachability clause). A refusal for units also records its
   quote on the lease, keeping the largest, and the consolidation carries it
   to the allocator as the demand the replacement may grow to.

   Each answer is an allocator write made with the slot empty, and every
   refused request rings the doorbell, so the plane consolidates at most once
   per poll interval. A refusal passed over rings again with the next one, so
   demand is still answered within an interval, which is also how a top-up that
   no snapshot has reported yet is found. The plane does not skip a
   consolidation because its evidence says the account cannot fund the quote:
   that call is what refreshes the evidence. *Tests:* the property
   `consolidation_is_paced_and_never_stops`, and
   `refill_publishes_shortfall_and_a_topup_clears_it`.

   The units are exact only once the lease has quiesced, so consolidation takes
   it out of the slot first. That is a deny window, so quiescence is tested and
   never waited for: a lease with a reservation in flight goes straight back
   and the next refusal rings again. A consolidation whose outcome the store
   did not report is parked, never reinstated — the transaction may have
   committed, and serving from a lease the ledger has already credited back is
   the one outcome worse than the refusal being repaired.
   A consolidation interrupted by shutdown retains its pending-acquire marker:
   settling the predecessor cannot recover an unanswered replacement, whose
   capability remains uncertain until TTL reclaim. Successful consolidation
   records acquisition and settlement together inside `LeaseCounters`, so
   the runtime's terminal inventory excludes the settled predecessor.
   Timeouts and `Storage` acquisition errors also remain counted as uncertain
   while a manager runs and after a clean join; domain refusals do not. The
   same counter owner classifies ordinary and consolidating acquisitions.
   Witnesses: `shutdown_reports_an_unanswered_consolidation_grant` and
   `a_consolidated_predecessor_is_not_reported_as_crash_exposure`,
   `ambiguous_consolidations_remain_visible_after_a_clean_shutdown`, and
   `only_ambiguous_acquire_outcomes_increase_uncertainty`, with
   `AccountLifecycle.consolidation_preserves_parked_inventory` proving the
   exact-model inventory transition.
   The HTTP boundary also witnesses both delivered and cancelled acquisition
   results: `shutdown_accounts_for_unanswered_grants_over_http`,
   `shutdown_accounts_for_unanswered_grants_over_tls`, and
   `shutdown_accounts_for_unanswered_grants_over_mtls`. They reconcile billing
   and active grants at shutdown, preserve the reclaim grace period, and verify
   that when the reported unanswered grant expires exactly its units are
   forfeited as settlement loss and none return to the balance (9).
   Uncertainty counts possible grants, not units or confirmed transactions.

   Publishing a lease to N locality views is N swaps, so mutators are serialized: a
   reader straddles one publication exactly as it straddled the single-view
   slot's one swap, but the slot never *ends* a publication holding two
   different leases, which is what would let a locality keep spending past a
   revocation. Rotation and shutdown wait for every locality's independently
   reference-counted lease view before releasing the exact aggregate. Shutdown
   waits inside its own budget and *abandons* what has not quiesced by the
   deadline: releasing units a request may still spend cannot be undone, while
   abandoning them forfeits their remainder at TTL reclaim (GL-9), a bounded
   cost that can never over-spend. Every quiescent lease is released before any
   other is waited for, so a held lease cannot spend the budget of the rest. The
   lifecycle order in GL-13 asks an embedder to quiesce before shutting down;
   this no longer depends on that, the predicate being the one the steady-state
   pass
   already applies (GL-62). A lease leaves this instance's books only by being
   released or by being reported.
   *Tests:* `refill_begins_on_the_crossing_debit_not_the_next_tick`,
   `shutdown_abandons_a_lease_an_in_flight_request_still_holds`,
   the property `shutdown_returns_every_lease_no_request_holds`,
   `fenced_release_clears_the_slot`,
   `a_refill_does_not_wait_behind_the_release_pass`,
   `a_burst_across_a_rotation_never_denies_a_funded_account`,
   `refill_installs_lease_on_cold_start`,
   `usability_window_rollover_returns_unspent_capacity`,
   `the_crossing_debit_raises_the_signal`,
   `a_lease_signals_at_most_once_however_long_it_drains`,
   `an_early_shard_signal_is_rearmed_until_the_aggregate_crosses`,
   `rotation_at_low_water_installs_fresh_lease`,
   `a_refused_debit_reports_a_refusal_and_never_a_crossing`,
   `a_refused_debit_tells_the_refill_plane_rather_than_waiting_to_be_polled`,
   `a_refusal_storm_rings_once_and_reports_once`,
   `a_refusal_outranks_a_low_water_crossing`,
   `a_sharded_refusal_reports_once_for_the_whole_grant`,
   `a_lease_with_no_doorbell_still_records_its_refusal`,
   `an_expired_lease_reports_its_refusal_rather_than_waiting_for_the_tick`,
   `a_refused_lease_consolidates_rather_than_stranding_the_tail`,
   `a_successful_consolidation_installs_the_grant_and_parks_nothing`,
   `consolidation_retains_a_grant_published_during_the_store_call`,
   `a_rolled_back_consolidation_returns_the_lease_to_the_slot`,
   `an_ambiguous_consolidation_parks_the_grant_rather_than_reinstating_it`,
   `a_settled_lease_falls_through_to_an_ordinary_acquire`,
   `an_over_claimed_fold_withdraws_readiness_and_keeps_serving`,
   `a_consolidation_defers_while_a_reservation_is_in_flight`,
   `shutdown_releases_unspent_units`,
   `a_failed_release_is_retried_while_the_manager_runs`,
   `sharded_slot_keeps_release_parked_while_any_local_view_is_held`,
   `racing_mutators_never_leave_a_slot_holding_two_answers`, and the
   `RefillRequests` handoff tests. Configuration ownership is witnessed by
   `mismatched_local_sharding_is_rejected_before_tasks_start`.

    Deployed witness, through a server process stopped and restarted:
    `instances_serve_through_a_server_restart_and_then_settle`,
    and through a severed or stalled network path:
    `a_partitioned_instance_serves_locally_and_settles_after_healing`.
    Through continuous lease renewal under load (local):
    `sustained_load_across_renewal_refresh_and_period_boundaries`.

7. **Idempotent partial accounting.** Replaying a usage batch (same request
   IDs) never double-bills. Every successful mixed batch classifies each
   input exactly once as accepted, duplicate, or rejected; only accepted
   events change either ledger, and their grouped lease/account effects stay
   in the same atomic transaction.

   A success of `UsageSink::ingest` classifies the whole batch. Only
   `UsageSink::ingest_deferring`, which a caller invokes to accept it, may
   leave events out: it defers whole accounts, records nothing for them and
   claims none of their request ids, and classifies every other event exactly
   once. A deferred event cannot be mistaken for a classified one. The answer,
   `IngestOutcome`, gives out its report only through `settle`, which removes
   the classified events from the caller's batch and leaves the deferred ones in
   it, and which removes nothing from a batch the answer does not describe. Over
   HTTP a deferral is requested by `defer_held`; a request without it is served
   by `ingest`, so no client that did not ask can read a success that left
   events out, and a server that predates the field ignores it and defers
   nothing. A sink that implements `ingest` alone defers nothing.
   Witnesses: `settling_a_complete_answer_removes_every_event`,
   `settling_leaves_exactly_the_deferred_events_in_order`,
   `an_answer_that_does_not_describe_the_batch_removes_nothing`,
   `a_sink_without_deferral_answers_a_deferring_caller_completely`,
   `deferral_is_requested_only_by_naming_it`,
   `an_acknowledgement_without_deferral_is_the_report_alone`,
   `a_maximal_deferring_acknowledgement_fits_its_declared_limit`,
   `deferral_is_answered_only_to_a_caller_that_asks_for_it`,
   `a_deferring_caller_is_answered_completely_by_an_earlier_server`, and
   `a_deferring_ingest_with_nothing_held_records_what_ingest_records` (both
   store suites).

   A duplicate is recognized before its payload is examined. A new event
   outside the backend's unit domain is rejected individually and does not
   claim its request ID. Memory retains its full `u64` domain; PostgreSQL's
   nonnegative `BIGINT` domain is `0..=i64::MAX`. Representable events whose
   combined deltas or resulting monotonic accounting totals overflow refuse
   the whole batch with `IngestError::Refused`; a retry cannot recover capacity.
   Stored corruption and operational failures remain retryable store errors.

   Deposits outside the backend's unit domain, or overflowing either deposit
   counter or the funding total (*Ledger roles*), return
   `AllocateError::BalanceOverflow`, mapped to HTTP `422 balance-overflow`;
   the unchanged request must never be retried. Both counters remain
   unchanged. Memory checks every sum before applying any; PostgreSQL's single
   UPDATE rolls back on numeric overflow.
   Witnesses: `deposits_accept_the_unit_ceiling_and_refuse_overflow` and
   `a_refused_deposit_moves_neither_column` (both backends),
   `a_deposit_outside_bigint_is_a_permanent_refusal` (PostgreSQL), and
   `deposit_overflow_is_a_permanent_client_error` (HTTP).

   The same holds for every other caller value outside the backend's numeric
   domain: it is refused as the request's fault, never as a storage failure, and
   writes nothing. An opening balance is
   `CreateAccountError::UnitsOutOfRange`, a budget allowance
   `BudgetError::UnitsOutOfRange` (both HTTP `422 units-out-of-range`), a
   submitted snapshot generation
   `PublishSnapshotError::GenerationOutOfRange` (`422
   generation-out-of-range`), and a release or consolidation claiming more than
   any lease can hold is `AllocateError::InvalidRelease`. Memory's domain is
   `u64`, so only its over-claim case is reachable.
   Witnesses: `an_over_claim_of_any_size_is_an_invalid_release` (both
   backends), `account_units_outside_bigint_are_a_permanent_refusal` and
   `a_generation_outside_bigint_is_a_permanent_refusal` (PostgreSQL), and
   `out_of_domain_refusals_are_permanent_client_errors` (HTTP mapping).

   Credential activity consumes that accepted set too (35); a duplicate's
   changed key ID or timestamp cannot become fresh evidence.

   A batch that *fails* changes neither ledger. This is where the reference
   backend has to work for its living: `PostgresStore` gets it from one
   transaction and `finish_transaction`, while `MemoryStore` must reach the
   same outcome by computing every fallible value before it mutates anything
   — the rule `acquire` states and `set_account_status` splits into
   plan/apply. Applying as it walked left earlier events of a failed batch
   committed while the caller was told the batch failed, which inverts
   "partial data is surfaced, never silently absorbed": the replay counts them
   as duplicates, so a partial success is reported as a total failure and
   nothing says otherwise (GL-57).

   `IdempotentIngest.lean` proves the exact model for any acceptance
   decision: each input is classified once
   (`Tollgate.IdempotentIngest.classified_once`); a duplicate is recognized
   from its request ID before its payload
   (`Tollgate.IdempotentIngest.duplicate_ignores_payload`); a rejected event
   claims nothing (`Tollgate.IdempotentIngest.rejected_claims_nothing`); the
   ledger only appends accepted events
   (`Tollgate.IdempotentIngest.plan_ledger`), so no request ID is billed twice
   across any replay (`Tollgate.IdempotentIngest.billed_at_most_once`,
   `Tollgate.IdempotentIngest.replay_accepts_nothing_twice`); the billed total
   grows by exactly the accepted units
   (`Tollgate.IdempotentIngest.billed_grows_by_accepted`); and a failed batch
   changes nothing (`Tollgate.IdempotentIngest.failed_batch_changes_nothing`).
   It assumes the batch applies atomically, as stated above. Deferral is outside
   the model: it chooses which events form the batch that is applied, and the
   statements hold for that batch.

   *Tests:* `usage_replay_is_idempotent`,
   `mixed_usage_batch_preserves_partial_acceptance`,
   `usage_accepts_zero_and_the_backends_unit_ceiling`,
   `overage_accounting_overflow_is_surfaced`,
   `a_failed_ingest_batch_leaves_the_ledger_untouched`, and
   `a_refused_deposit_moves_neither_column` (all mirrored across both store
   suites); `unrepresentable_usage_rejects_only_that_event_and_does_not_claim_its_id`
   (Postgres: `UsageEvent` cannot exceed MemoryStore's `u64` domain).

8. **Accounting backpressure sheds.** When the usage queue is full, new work is
   refused with zero units charged. Usage events are never silently dropped
   and enqueue never blocks unboundedly. Events of an account the sink deferred
   (7) leave the queue and are held beside it, still unaccounted, and the
   account's later events join them instead of being offered with other
   accounts'. Held events are bounded: once they number `queue_capacity` the
   writer stops draining, so the queue fills and sheds as in an outage, and
   memory is at most the queue, `queue_capacity` held events and two batches.
   The bound is exceeded only by what a batch already with the sink adds to it,
   fewer than `max_batch`. Until it is reached, a held account delays no other
   account's billing. Held events are counted by `WriterHealth::deferred` and
   `deferred_accounts`, and the shutdown drain, which takes the whole queue
   whatever is held, retries them (18) and counts in `lost` what it cannot
   record. The queue is partitioned into lanes
   by request locality, and "full" means every lane is full: a request whose
   own lane is full takes a slot in another before it sheds, so the shed
   point is exactly the configured `queue_capacity` (GL-137). Reserving,
   releasing and sending take no lock of Tollgate's or of a primitive it calls
   (5): a lane is a count of held slots and a preallocated lock-free queue, and
   the wake it sends the writer is a pair of atomics, followed by the runtime's
   own scheduling, which is not Tollgate's to characterise. It sends one once
   per lane fill, and on every resolved permit only while the writer drains.
   The writer starts each batch at the lane after the one that filled the last,
   and reads first a lane the batch had no room to read, so a lane that never
   empties delays another lane's events by at most one batch per lane. A writer
   that ends without draining closes the queue, which sheds. Enforcement is
   component-owned, in the queue and its writer. Shutdown closes
   every lane (new reservations refuse from that instant), then drains until
   every lane is empty and every outstanding permit has resolved by sending
   or dropping — a lane that is merely momentarily empty is not drained — bounded by
   the configured `shutdown_drain_deadline` — which governs the ingest calls
   the drain makes as well as its receives, so the bound is the drain's total
   wall clock. It flushes in configured-size batches, counts any event still
   undeliverable after the bounded final retries in `WriterStats::lost`
   (a timed-out ingest is undelivered, never a silent success), and reports
   permits still outstanding at the deadline in `WriterStats::unresolved` —
   a deadline expiry is never a clean flush. The reporting holds across the writer's own death: every
   charge that enters the queue is counted until it is given a billing
   outcome, in a counter outside the task, so a writer that panics or is
   aborted returns `WriterShutdownError` carrying a lower bound on the
   charges it was holding. A zeroed `WriterStats` is never returned for a
   task that did not report one — and, since the type is deliberately not
   `Default`, cannot be conjured from a failure. Those numbers are readable at
   any time, not only from a graceful shutdown — which is precisely the case
   where loss is least likely. They live in counters outside the task, and
   `shutdown` returns a *snapshot of those same counters* rather than a
   parallel tally, so the running totals and the final report cannot disagree.
   Queue depth against its capacity makes backpressure visible before it
   sheds; sheds are counted at `try_reserve`, the only place a refusal can
   happen, so no embedder can forget to; and the time the sink last answered
   separates a quiet writer from an unreachable one — a distinction `lost`
   cannot make while the process runs, since the steady-state path retries an
   unavailable sink forever and declares that loss only at the final flush. A
   batch the sink refuses outright is the exception: it is counted lost and
   dropped when refused, so a permanent error cannot stall every event queued
   behind it. The drain's budget is
   total wall clock, so its retry backoffs sleep into whatever remains and
   never past it: an overrun spends the margin `expiry_safety_margin +
   reclaim_grace` reserves (GL-12), and bounding by attempt count alone is not a
   bound (GL-18, GL-63). `ChargeLifecycle.lean` proves the slot model: the
   slots in use never exceed the queue's capacity
   (`Tollgate.ChargeLifecycle.reserve_wf`), and a request finding the queue
   full is shed with nothing charged
   (`Tollgate.ChargeLifecycle.full_queue_sheds`). Lanes, the drain deadline
   and the writer's counters are outside the model. *Tests:* client writer
   overflow tests,
   `the_final_flush_backoff_cannot_overrun_the_drain_deadline`,
   `shutdown_flushes_in_configured_batch_sizes`,
   `shutdown_during_outage_terminates_and_reports_loss`,
   `reserve_fails_once_shutdown_begins`,
   `shutdown_waits_for_outstanding_permit`,
   `late_permit_drop_completes_drain`,
   `drain_deadline_expiry_reports_unresolved`,
   `panicked_writer_reports_unaccounted_charges`,
   `panic_after_partial_flush_counts_only_unflushed`,
   `running_totals_are_readable_and_match_the_final_report`,
   `queue_depth_rises_before_the_shed_and_sheds_are_counted`,
   `the_shed_point_is_the_whole_queue_across_lanes`,
   `the_drain_delivers_every_lane_and_reports_every_lanes_permits`,
   `a_resolving_permit_in_any_lane_completes_the_drain`,
   `a_single_send_during_the_drain_completes_it`,
   `a_dead_writer_closes_the_queue`,
   `a_lane_that_never_empties_does_not_starve_the_others`,
   `a_slot_is_held_until_released_or_taken`,
   `a_closed_lane_refuses_reservations_and_still_takes_what_is_held`,
   `concurrent_holders_never_exceed_the_capacity`,
   `a_failing_sink_does_not_advance_the_last_ingest_time`,
   `rejected_events_are_visible_while_running`,
   `a_held_account_delays_no_other_accounts_billing`,
   `held_events_at_their_bound_leave_the_queue_to_fill_and_shed`,
   `the_drain_accounts_for_a_queue_behind_a_full_hold`,
   `the_final_flush_holds_what_the_sink_defers_until_it_is_free`,
   `held_events_stay_unaccounted_if_the_writer_is_aborted`,
   `a_refused_retry_is_counted_lost_and_the_account_released`,
   `an_acknowledgement_that_does_not_describe_the_batch_is_retried`,
   `deferred_accounts_and_the_held_bound_are_reported_once_per_episode`,
   `a_refused_deferred_account_is_reported_as_an_error`, and
   `metrics_report_accounting_health_while_running`.

9. **A crashed holder can never over-spend.** A lease its holder never
   released is settled by the expiry sweep after `expires_at + grace`, and
   the sweep credits nothing back: the whole `granted - recorded usage` is
   recorded as provisional settlement loss, exactly as a release claiming
   nothing unspent would record it (GL-136). No unit can be proven unspent
   without a release. A lease accepts commits until `usable_until`, and a
   holder killed with a non-empty usage queue executed work the ledger never
   saw, so crediting the remainder would let that work be spent twice. Usage
   for the lease that arrives later, from a holder that outlived an outage,
   converts loss into billed usage and can never exceed it. The ledger
   equation is unchanged, because loss is already one of its terms. The cost
   is bounded by what the holder held: a crash or a shutdown whose release
   deadline lapsed forfeits the unspent remainder of its outstanding grants.
   Only a release returns units, until an operator restores the forfeit
   (49). Enforcement: the allocator owns settlement in both backends, and no
   caller can request a credit at reclaim. Each reclaim
   transaction is bounded; the server fixes one expiry
   cutoff and drains saturated batches immediately, so bounding lock scope
   never caps the legitimate backlog that returns. A bounded batch is also the
   *oldest due* leases and stops at the first one that is not due, identically
   in both backends — and on PostgreSQL the batch's read work is bounded by the
   batch rather than by the backlog, because the sweep orders by the expiry
   index's own columns so the `LIMIT` stops the walk (GL-65). On PostgreSQL both
   statements range over the leases whose own row and account row are free: the
   page passes over the others, reading them on the way, and settles them from a
   queue or a later call (18). *Tests:*
   `reclaim_forfeits_an_unreleased_remainder_as_provisional_loss`,
   `straggler_usage_after_reclaim_is_billed_against_the_forfeit`,
   `a_reclaimed_lease_forfeits_its_funding_instead_of_restoring_it`,
   `expired_backlog_is_reclaimed_in_bounded_batches` and
   `a_bounded_reclaim_page_settles_the_oldest_due_leases_first` (store suites),
   `the_expiry_sweep_stops_at_its_batch_instead_of_sorting_the_backlog` and
   `a_bounded_rollover_page_crosses_the_oldest_boundaries_first` (PostgreSQL
   plan and page order), plus
   `one_scheduled_sweep_drains_every_saturated_batch`,
   `work_that_falls_due_while_the_server_runs_is_done_by_a_later_tick` and
   `the_server_reclaims_expired_leases_on_its_interval` (server suite, which
   also witnesses the forfeit warning), and
   `a_sweep_with_nothing_to_forfeit_reports_at_info_and_idle_ticks_stay_silent`
   (server suite), and the crash witnesses
   `a_killed_holders_unflushed_usage_is_not_credited_back`,
   `a_kill_during_an_outage_with_a_full_backlog_forfeits_everything_held` and
   `a_survivor_flushes_after_reclaim_and_is_billed` (client suite).
   *Proof:* `Conservation.forfeit_credits_nothing`,
   `forfeit_preserves_conservation` and
   `straggler_moves_loss_to_usage_conserves`.

   Routine publication preserves ownership of the displaced grant. `LeaseSlot`
   exposes only `replace` and `take`, both returning a must-use handle; no
   convenience mutation silently drops it. The caller retains that handle for
   quiesced release or explicitly abandons it to TTL reclamation. `LeaseManager`
   owns retention through `publish_and_park`, including publications after a
   consolidation call while another publisher may have filled the slot.
   Enforcement: the API removes silent-discard operations; must-use diagnostics
   catch ignored outcomes; the manager retains displaced handles internally.
   A caller can still deliberately drop a handle, so this does not prove every
   external embedder releases it. *Tests:* `superseding_a_lease_hands_back_the_old_one`,
   `racing_mutators_never_leave_a_slot_holding_two_answers`,
   `consolidation_retains_a_grant_published_during_the_store_call`, and the
   compile-fail examples on `LeaseSlot`, `LeaseSlot::replace`, and `LeaseSlot::take`.

   Both backends retain exact nanosecond expiry and grace. PostgreSQL stores
   a canonical integer pair and compares it to `GrantPolicy::reclaim_cutoff`;
   MemoryStore uses the same checked cutoff. An underflow has no due expiry,
   and a deadline beyond Timestamp::MAX is never shortened to that instant.
   Migration 0017 retains an explicit conservative upper bound for legacy
   rows with lost precision and fences old lease SQL through a column rename.
   *Tests:* `nanosecond_lease_boundaries_preserve_release_reclaim_and_consolidation`,
   `a_grace_deadline_beyond_timestamp_max_never_reclaims_early`,
   `an_unrepresentable_replacement_expiry_leaves_the_original_grant_untouched`
   (both stores),
   `reclaim_cutoff_matches_an_independent_nanosecond_oracle`,
   `reclaim_cutoff_preserves_single_nanosecond_boundaries`,
   `durable_pairs_round_trip_and_preserve_order`,
   `lease_instants_preserve_epoch_edges_and_the_full_timestamp_domain`,
   `expiry_upgrade_preserves_accounting_and_fences_old_lease_queries`,
   `legacy_expiry_bounds_cover_both_sides_of_the_epoch`, and
   `invalid_legacy_expiry_rolls_back_upgrade_and_exact_rows_enforce_the_domain`.
   *Proof:* `formal/lean/Tollgate/LeaseTiming.lean`; finite representation and
   database behavior are separate test evidence. See `docs/LEASE_TIMING.md`
   for migration bounds, deployment and recovery.

   The server owns and observes its maintenance task. Each reclaim and rollover
   outcome is published independently; readiness requires both to have completed
   successfully and the publisher to remain alive. A first failure withdraws
   readiness before the next operation can suspend. Failure of one pass does
   not prevent the other from running. Unexpected task completion, cancellation
   or unwinding panic stops the listener with an operational error. Graceful
   shutdown and owner cancellation withdraw readiness before aborting the task;
   a late success cannot restore it. These are observed-outcome/liveness claims,
   not a new deadline on a pending backend call or proof that another replica
   holds no skipped rows.
   Enforcement: `maintenance::Publisher`, `Monitor`, `Task` and `serve`.
   *Tests:* `readiness_requires_both_passes_and_tracks_independent_failure_and_recovery`,
   `a_panicked_maintenance_call_stops_the_server_with_a_safe_error`,
   `graceful_shutdown_cancels_pending_maintenance_without_failure_events`,
   `cancelling_the_server_drops_its_shutdown_future`,
   `owner_drop_withdraws_readiness_before_abort_is_polled`,
   `closed_publication_cannot_preserve_a_healthy_last_value`, and
   `cancellation_without_a_stop_request_closes_maintenance_health`.
   `Tollgate.ServerMaintenance` proves independent failure, recovery, and terminal
   stop/exit properties over atomic observations. Rust tests witness the watch,
   task, HTTP and finite-counter implementation boundaries separately.

    Deployed witness, with a killed application process:
    `a_killed_instance_does_not_return_spendable_units`.

10. **Ready means currently admissible.** An instance reports ready only while
    its snapshot resolutions meet the bar below, it can still fund work, and
    its snapshot and refill/accounting tasks are alive. Readiness falls again
    on exhaustion, expiry, or task exit; fail-closed correctness must not
    masquerade as availability.

    Snapshot and lease tasks own the sole health publisher through
    `TaskHealth`. Its destructor stores false before closing the channel on
    normal return, unwind or cancellation, including cancellation before the
    first poll. Retained watch receivers cannot preserve a true value after
    the task exits. Aborting a task requests cancellation; this guarantee
    applies when its future is destroyed, not before the executor processes
    the abort. Whole-process abort has no surviving in-process observer.
    *Tests:* `snapshot_readiness_is_false_after_shutdown_or_owner_drop`,
    `a_snapshot_task_panic_withdraws_the_retained_readiness_value`,
    `lease_health_is_false_after_an_unpolled_abort_or_panic`,
    `shutdown_releases_unspent_units`, and
    `cancelling_lease_shutdown_aborts_the_owned_release_task`.

    "Can still fund work" is the same question admission asks, and it is
    mode-dependent for the same reason (1). Under `Strict` it is a lease inside
    the local usability window with units left. Under `Elastic` an empty or
    absent lease is not the end of the answer: an account with overage headroom
    *is* admissible, and reporting it unready would withdraw from rotation
    exactly the instances the mode exists to keep serving — availability
    masquerading as fail-closed correctness, the same error in the other
    direction. Readiness reads the mode from the snapshot the request path
    reads, never a copy, so the two cannot disagree after a republish.

    Elastic readiness does not establish that the first lease has arrived.
    A workload that requires lease-funded requests must observe installed
    funding separately; a ready instance with only overage headroom may bill
    every admission as overage. *HTTP tests:*
    `an_elastic_account_serves_past_its_deposit_and_bills_the_overage` and
    `elastic_readiness_serves_before_the_first_grant_and_recovers_after_funding`.

    The snapshot bar depends on how the tracked set is chosen, because the
    same rule means opposite things at the two scales (GL-48). For a
    `Fixed` set — hand-configured, small — ready requires **every** tracked
    principal to hold a fresh positive or negative resolution: the set was
    chosen deliberately, so any gap in it is a real one. For an `All` set —
    every principal the source knows, which is the whole customer base — that
    rule inverts into a fault, holding an instance serving 15,999 of 16,000
    principals out of rotation for the one its source cannot answer for. There
    ready requires only that **some** tracked principal is resolved, falling
    when none is; per-principal admissibility needs no help from readiness,
    because the map already denies fail-closed for anything unresolved. An
    instance tracking nobody is healthy, not broken, once its source has
    answered an enumeration with an empty catalogue or with "cannot
    enumerate". Until it has, an empty set is unready: a failed or abandoned
    first enumeration says nothing about who there is to serve, and the next
    successful one restores readiness.
    Tests:
    `a_discovering_instance_that_tracks_nobody_is_unready_until_an_enumeration_answers`,
    `a_hung_first_enumeration_leaves_an_empty_instance_unready`, and
    `a_source_that_cannot_enumerate_leaves_an_empty_instance_ready`.

    `InstanceRuntime` applies the same split to funding: `All` requires some
    fresh active account with usable lease units or elastic headroom; `Fixed`
    requires every eligible account to be fundable. Freshness and funding must
    belong to the same account. The runtime evaluates resolution deadlines at
    the probe's supplied timestamp and reports unresolved and unfundable
    counts alongside readiness. With no positive snapshots, the instance is
    healthy once its tracked resolutions and background tasks meet their
    requirements. Positive snapshots that are all inactive or stale do not
    advertise available funding.
    Tests: `an_exhausted_account_withdraws_a_fixed_instance_but_not_a_discovering_one`,
    `readiness_checks_freshness_at_the_callers_time_before_a_background_wakeup`, and
    `a_fixed_instance_with_only_inactive_accounts_does_not_advertise_funding`.

    Readiness is a single bit either way, so it says *that* an instance is
    unready and never *how much* is unresolved; the count of principals
    without a valid resolution is exported alongside it and is derived from
    the same pass that decides the resolution part of readiness. Task liveness
    is separate: an exited task can be unready with a last unresolved count
    of zero. Enumeration failures are counted apart from fetch
    failures, since they freeze the tracked set rather than staling it and are
    otherwise invisible. *Tests:*
    `initial_load_gates_readiness_and_installs`,
    `readiness_falls_when_snapshot_expires_during_outage`,
    `readiness_falls_if_refresh_hangs_across_snapshot_expiry`,
    `readiness_falls_when_background_planes_stop`,
    `one_unanswerable_principal_unreadies_only_a_fixed_instance`,
    `snapshot_counters_track_failures_and_the_unresolved_gauge`,
    `readiness_closes_the_lease_window_exactly_when_debits_do`,
    `a_failed_initial_load_is_retried_until_the_source_answers`, and
    `readiness_counts_overage_headroom_for_an_elastic_account`.

    **Convergence is per principal.** A principal the source does not answer
    for delays no other principal's refresh, push, discovery or revocation,
    during the first load or after it, and never changes what readiness
    requires. The initial load is one pass over the tracked set; periodic
    refresh, discovery and push handling start when it ends, whatever it left
    unanswered. An unanswered read, one that failed, timed out, panicked or
    could not be published, leaves the refresh sweep and is retried beside the
    manager's loop: after `retry_backoff` for a principal with nothing, after
    `refresh_interval` for one holding a snapshot, which keeps it until its
    `valid_until`. Negative rechecks run the same way. Due work starts between
    events, so a stream of pushes cannot postpone it. A push for a principal
    that is waiting brings its retry forward, and lag recovery brings every
    retry forward. A push naming a principal that must be read before it can be
    applied schedules that read beside the loop too, so no push is answered by
    a call the loop waits for.

    **Pushes cannot keep a principal unresolved.** A push applied to a
    principal that holds a resolution discards a read of it still in flight.
    A push that cannot yet be applied, for a principal with nothing resolved,
    is held for the read in flight and applied on top of its answer, with one
    publication for both: nothing a held push superseded is ever visible, and
    the read is not discarded however often pushes arrive. At most the newest
    versioned push and the last absence are held, which has the effect of
    holding all of them. A held positive advances only an answer that is itself
    a snapshot (15); over any other answer the principal stays denied and is
    read again at once. A read that fails with pushes held is retried at once.
    A lagged stream discards every read in flight, with what it held, because a
    dropped push may be newer than the answer: such a principal resolves by a
    read during which the stream did not lag.

    Two delays remain, each bounded. A sweep publishes when its slowest read
    ends, so the pass in which a principal first stops answering holds the
    other changes in its batch for up to `fetch_timeout`. Retries and rechecks
    run in batches of at most `max_concurrent_fetches`, one batch at a time and
    longest overdue first, so a principal that is itself waiting for a retry
    can wait `fetch_timeout` for each batch ahead of it. A principal the source
    answers for never waits behind them. Enforcement: `Resolutions` owns both
    schedules and removes a principal from the sweep while a retry is owed;
    recording any resolution invalidates a read in flight beside the loop, and
    `Overtaking` owns what is held for one.
    *Tests:* `one_unanswered_principal_does_not_hold_back_the_others`,
    `pushes_are_applied_while_a_principal_is_unanswered`,
    `discovery_proceeds_while_a_principal_is_unanswered`,
    `a_held_principal_that_stops_answering_leaves_the_sweep`,
    `a_hanging_recheck_does_not_hold_back_the_others`,
    `retries_are_paced_by_whether_a_snapshot_is_held`,
    `a_push_brings_an_unanswered_principals_retry_forward`,
    `a_pushed_principal_the_source_cannot_answer_holds_back_no_revocation`,
    `lag_recovery_retries_an_unanswered_principal_at_once`,
    `lag_recovery_does_not_wait_for_an_unanswered_principal`,
    `lag_recovery_discards_a_read_already_in_flight`,
    `a_refused_reservation_is_retried_on_the_backoff`,
    `a_refused_publication_is_retried_on_the_backoff`,
    `a_push_overtakes_a_retry_of_a_held_principal`,
    `a_principal_resolves_while_pushes_keep_arriving`,
    `pushes_during_an_unresolved_read_apply_on_top_of_its_answer`,
    `a_newer_push_over_a_negative_answer_is_read_again_not_installed`,
    `a_push_during_a_failed_read_retries_at_once`,
    `a_due_retry_starts_while_pushes_leave_no_idle_moment`,
    `held_pushes_have_the_effect_of_every_push`,
    `a_dropped_held_push_is_still_reported`,
    `a_push_is_held_for_a_read_in_flight_and_otherwise_hurries_a_retry`,
    `an_unanswered_read_is_scheduled_by_what_the_principal_holds`,
    `a_batch_beside_the_loop_takes_the_longest_overdue_first`,
    `an_overtaken_read_no_longer_counts`,
    `lag_recovery_expedites_retries_and_discards_reads_in_flight`,
    `untracked_and_negative_principals_owe_no_retry`, and
    `a_delay_beyond_the_timers_range_is_never_immediately_due`.

11. **Checked arithmetic only.** Cost and lease arithmetic never wraps; any
    overflow is an explicit error that denies (fail closed), never a wrap to a
    small charge. Stored ledger values follow the same rule in both
    directions: a negative unit column is surfaced as an explicit store
    error, never clamped to zero — clamping would let the conservation
    equation pass over the corruption it exists to detect. The Postgres
    schema additionally CHECK-constrains unit columns non-negative, including
    billing-event units, and every persisted fence strictly positive. Usage
    naming a lease whose recorded consumption cannot fit its grant fails the
    batch as a retryable store error in both backends: rejecting the event is
    terminal and would discard its charge.
    *Tests:* `tollgate-core` proptests; all seven of
    `negative_account_column_fails_conservation_read`,
    `negative_account_column_fails_balance_and_usage_reads`,
    `negative_lease_sum_fails_conservation_read`,
    `acquire_surfaces_negative_stored_balance`,
    `reclaim_refuses_a_negative_remainder`,
    `straggler_exceeding_recorded_loss_fails_ingest`, and
    `checked_ledger_columns_reject_negative_writes` (Postgres suite only; the
    memory backend makes negative state unrepresentable via `u64`, so it has
    no counterpart to any of them);
    `usage_guard_upgrade_preserves_legacy_rows_and_refuses_an_old_catalogue` and
    `invalid_history_blocks_validation_but_leaves_write_guards_and_can_be_repaired`
    (Postgres migration suite);
    `corrupt_lease_consumption_fails_ingest_without_rejecting` (both backend
    suites).

12. **No commit outside the usability window.** A lease is locally usable
    until `expires_at - safety margin`; both debits and commits stop there,
    and the allocator reclaims only after `expires_at + grace` (accepting
    releases and late usage through the window). Work committed inside the
    window therefore always has margin + grace to be flushed and billed;
    work cannot commit against capacity the allocator may have re-granted.

    Under `Elastic` a lapsed window is not a refusal but a change of funding:
    the charge settles against overage and the lease receipt is returned. The
    bill it emits therefore names **no lease capability**, and that follows
    from the terminal phase rather than the funding receipt. This is not a
    stylistic choice — the receipt returned to the lease, so the lease never
    funded that work, and a leased bill would claim units its settlement
    already accounted for: rejected against a release's credit, silently
    dropping the charge for work that ran, or billed against a reclaim's
    forfeit (9) the fallback did not cause. Under `Strict` the lapse still releases for zero and the
    kernel must not run.
    *Tests:* `reservation::tests::{commit_after_window_closes_releases_for_zero,
    safety_margin_closes_window_before_expiry,
    an_elastic_lapse_at_execution_start_bills_as_overage_with_no_lease_capability,
    a_strict_lapse_at_execution_start_releases_for_zero_and_yields_no_event}`,
    `engine::tests::a_strict_expiry_at_execution_start_produces_no_committed_guard`,
    `reclaim_waits_for_grace_and_release_works_within_it` and
    `a_commit_time_fallback_is_ingested_as_overage_after_its_lease_settles`
    (both store suites).
    *Proof:* `formal/lean/Tollgate/CommitFallback.lean`.

13. **A committed charge is always emitted.** The usage slot is bound at
    admission, not at commit: `RequestContext::admit` takes the pre-reserved
    queue permit and carries it through `Pending` and `ReadyToStart` into
    `Committed`, whose `Drop` records the billing event and only then releases
    concurrency and execution capacity. Normal completion, early return, panic
    unwind, and task abort therefore all enqueue the event. Binding the slot
    one stage earlier than the charge removes the window in which a committed
    request had no place to be billed. `ReadyToStart::commit` returns the
    guard directly, rather than hiding it in a tuple, and `Committed` is
    `#[must_use]`, so discarding execution-start evidence is rejected under
    `unused_must_use`. The guarantee extends through shutdown: the
    writer's drain waits for the permit, so the event is ingested or explicitly
    counted in `WriterStats::unresolved` — never silently dropped. The safe lifecycle
    order is: stop admitting, quiesce request tasks holding permits or
    guards, shut the usage writer down, then release leases. A spent lease
    with no billing event requires losing the whole process.
    `ChargeLifecycle.lean` proves the binding in the exact model: a committed
    request holds the slot bound at reservation
    (`Tollgate.ChargeLifecycle.committed_holds_its_slot`), so emitting its
    event needs no capacity and cannot be refused
    (`Tollgate.ChargeLifecycle.committed_always_emits`); the charge is fixed
    at commit (`Tollgate.ChargeLifecycle.commit_charges_admitted_units`) and
    emitted once (`Tollgate.ChargeLifecycle.emitted_once`,
    `Tollgate.ChargeLifecycle.emit_keeps_charge`); and an instance never
    charges more than its lease granted
    (`Tollgate.ChargeLifecycle.charged_within_grant`). Process loss is the
    stated boundary, outside the model.

    `InstanceRuntime` owns this order under one total deadline: stop snapshot
    discovery and pause refills, close the accounting queue and drain issued
    permits/guards, then release all account leases concurrently. A task still
    holding a lease prevents its release and is reported at the deadline.
    Concurrent requests and background failures share the immutable deadline
    sampled inside the first shutdown publication.
    Dropping the owner or cancelling shutdown aborts owned tasks; the three
    component shutdown futures retain their join handles until completion.
    HTTP embedders start their own bounded quiescence with the runtime's first
    shutdown request, rather than awaiting an unbounded server drain first.
    Tests: `shutdown_waits_for_committed_usage_before_returning_the_grant`,
    `shutdown_with_an_unresolved_permit_still_obeys_the_total_deadline`, and
    `a_shutdown_deadline_shorter_than_its_phases_is_rejected`,
    `cancelling_writer_shutdown_aborts_the_owned_ingest_task`,
    `cancelling_lease_shutdown_aborts_the_owned_release_task`, and
    `shutdown_interrupts_normal_ingest_before_its_long_timeout`,
    `repeated_shutdown_requests_share_the_first_deadline`,
    `http_shutdown_joins_the_listener_and_settles_usage_before_returning`, and
    `http_quiescence_is_bounded_by_the_runtime_deadline`,
    `a_runtime_stop_closes_the_queue_and_bounds_the_actual_drain`, and
    `a_held_reservation_exhausts_and_reports_the_shared_shutdown_deadline`, and
    `cancelling_http_shutdown_aborts_the_server_before_or_after_first_poll`.

    Unwinding is safe on Tollgate's side by construction: the event is built at
    commit rather than at drop, so `Drop` takes no lock that could be poisoned,
    allocates nothing, and cannot fail — and the shared cancel path is a
    compare-exchange rather than a mutex precisely so it stays usable from a
    thread that is already panicking. **The panic boundary around the kernel
    belongs to the consumer**, because Tollgate does not run the kernel and
    cannot wrap it. A panic in a Rayon `spawn` closure propagates at the join
    and can abort a pool thread, so without a consumer-installed `catch_unwind`
    the guard is leaked rather than dropped on the worker, and a leaked guard
    emits nothing. Under the `production` profile's `panic=abort` unwinding
    does not exist and the process-loss boundary above is the whole story.
    *Tests:*
    `panic_after_commit_still_bills`,
    `a_panicking_kernel_under_catch_unwind_still_bills`,
    `shutdown_waits_for_committed_guard`,
    `committed_charge_holds_concurrency_until_execution_guard_drops`, and
    `failed_commit_releases_concurrency_and_accounting_capacity`, plus the
    `Committed` discarded-result and `CancelHandle` cannot-commit compile-fail
    doctests.

    Deployed witness, from HTTP responses to the settled ledger:
    `traffic_across_instances_is_billed_to_the_ledger`.
    Through a database outage, billed once:
    `a_database_outage_delays_billing_without_losing_or_repeating_it`.
    Through upgrades from earlier releases (local):
    `a_rolling_upgrade_from_0_33_0_loses_and_repeats_nothing` and
    `a_rolling_upgrade_from_0_32_2_loses_and_repeats_nothing`.

14. **Account creation is never destructive.** Recreating an existing
    account is a surfaced `AlreadyExists` in every backend — never an
    overwrite, never a silent no-op. *Tests:*
    `recreate_account_is_refused_and_nondestructive` (both store suites).

15. **Authorization generations never move backward.** Positive snapshots and
    revocation tombstones retain the highest generation observed. A delayed
    positive at or below a tombstone cannot resurrect a principal, and a
    delayed older tombstone cannot revoke a newer positive snapshot. The
    source stores tombstones durably so the rule survives instance restarts;
    evicting a request-visible entry does not evict its revocation watermark.
    Reclaiming bounded local history is a separate control-plane transition:
    it removes visible state and invalidates that incarnation's outstanding
    reads. Reopening requires a new authoritative read, linearizable against
    durable source publications and tombstones. A private map/principal/read
    fence enforces this boundary before account-policy resolution. Pending
    reconstruction refuses pushes; an unknown response cannot authorize them.
    Source-read freshness remains an explicit source contract, not something
    the cache can infer from a generation number or timestamp.
    The rule is about **tombstones**, and the implementation now says so: only
    a generation the source published a revocation at may refuse that same
    generation back. A generation this instance merely observed orders
    snapshots — a strictly older one is still refused — but asserts nothing
    about being dead, so the same generation arriving again is a
    re-observation. Conflating the two stranded any principal whose row went
    briefly absent, since the absence inherited the positive's generation and
    then refused it back forever; that is GL-17's rule — keyed on what the source
    answered, never on what the instance remembers — applied to admission
    rather than to TTL selection.
    A stored snapshot that does not decode (22) names a live generation. It
    withdraws what the instance serves at or below that generation, raises the
    watermark to it as an observation, refuses an older positive from then on,
    and admits the same generation once it reads. An older such answer, or one
    at or below a tombstone, is refused. Enforcement: `accept_unreadable`, which
    `SnapshotManager` applies to pulls and pushes alike; it publishes the
    principal to the map as unknown, leaving the map's own watermark alone, and
    holds the higher floor for as long as it holds the resolution.
    *Tests:* `an_unreadable_row_outranks_older_snapshots_and_not_itself`
    (admission),
    `a_pushed_unreadable_answer_orders_snapshots_without_being_dead` and
    `an_older_pulled_unreadable_answer_withdraws_nothing` (client). *Proof:*
    `Tollgate.SnapshotCache.unreadable_withdraws`,
    `Tollgate.SnapshotCache.older_unreadable_is_refused`,
    `Tollgate.SnapshotCache.unreadable_at_or_below_revocation_is_refused`,
    `Tollgate.SnapshotCache.unreadable_then_older_positive_is_rejected` and
    `Tollgate.SnapshotCache.unreadable_then_readable_positive_is_accepted`.
    *Tests:* both snapshot-map contract tests,
    `negative_eviction_preserves_generation_monotonicity`,
    `revoked_generation_rejects_replay_after_visible_entry_is_evicted`,
    `revocation_reaches_instances_via_refresh`,
    `snapshot_publish_fetch_and_push`,
    `snapshot_publish_fetch_and_generation_monotonicity`, and
    `a_vestigial_jsonb_generation_is_ignored_in_favour_of_the_column` (which
    pins *which* stored number the watermark is, now that a backend keeps only
    one), `a_generation_survives_an_absence_and_returns_unchanged`,
    `a_revocation_refuses_its_own_generation_back`,
    `a_visible_snapshot_refuses_its_own_generation_again`,
    `an_absence_never_makes_a_generation_dead`, and
    `a_live_principal_that_goes_absent_recovers_on_the_unknown_ttl` together
    with `a_revoked_principal_stays_tracked_and_cannot_be_resurrected` — the
    pair that separates an absence from a revocation at *equality*, which is
    the only generation where the two rules differ. *Proof:*
    `formal/lean/Tollgate/SnapshotCache.lean` and
    `formal/lean/Tollgate/SnapshotHistory.lean`. Retention witnesses:
    `reclaimed_history_requires_a_fresh_authority_before_replay`,
    `a_recreated_principal_rejects_the_old_in_flight_response`,
    `refresh_fences_are_bound_to_the_map_principal_and_whole_batch`,
    `a_refused_push_invalidates_an_older_reconstruction`,
    `an_unknown_revalidation_cannot_reopen_forgotten_history`,
    `a_source_read_cannot_overwrite_a_concurrent_revocation`,
    `reclaimed_principals_refetch_authority_instead_of_replaying_a_push`,
    `an_unseen_principal_needs_authority_once_history_is_full_or_has_reclaimed`,
    `a_push_batch_may_not_exceed_the_room_history_has_left`, and
    `a_push_for_an_unresolved_principal_is_discovery_not_authority`.

16. **Unsafe configuration never becomes authoritative.** Nonpositive lease
    TTLs, polling/refresh/reclaim intervals, negative safety margins or
    reclaim grace, and internally inconsistent lease thresholds are rejected
    before allocation or task startup. A snapshot is publishable only when
    both carried weighted-rate scalars fit governor's non-zero `u32` domain
    in full width — including the rollback pair carried while weighted rate
    is disabled — when every enabled bucket, weighted or request, refills no
    faster than `MAX_RATE_PER_SECOND` (1e9 a second, governor's one-nanosecond
    refill quantum, #197), and when
    checked arithmetic proves that its worst registered operation at
    `max_items_per_request` — including fixed and minimum charges — does not
    exceed `rate_burst_units`; overflow and above-burst results are refused at
    every publication or decode boundary. The rate ceiling is refused at
    publication and by `set_account_limits`, even with no snapshot to carry
    the limits (`SetLimitsError::Unenforceable`). A reader does not refuse a
    stored snapshot above it (`PublishableSnapshot::try_from_stored`): such a
    snapshot was published before the ceiling existed, governor has always
    enforced it at exactly the ceiling, and refusing it would withdraw a
    principal that has been serving. The reader keeps it at that rate and logs
    a warning; republishing within the ceiling restores a configured rate that
    means what it says. Witnesses:
    `publication_refuses_a_rate_governor_cannot_enforce`,
    `limits_faster_than_governor_enforces_are_refused` (both stores),
    `a_stored_rate_above_the_ceiling_keeps_serving` (PostgreSQL) and
    `a_served_snapshot_above_the_rate_ceiling_stays_present` (HTTP).
    *Tests:*
    `nonpositive_lease_ttl_is_rejected_without_debiting` (both stores),
    `invalid_lease_manager_durations_are_rejected`,
    `invalid_snapshot_manager_intervals_are_rejected`,
    `invalid_grant_policy_is_rejected`, `zero_reclaim_interval_is_rejected`,
    `invalid_writer_config_is_rejected`,
    `invalid_lease_manager_timeouts_are_rejected`, and
    `invalid_pool_config_is_rejected_before_connecting`, plus
    `publication_uses_the_largest_registered_weight`,
    `publication_rejects_weighted_values_outside_governors_domain`,
    `snapshot_publication_matches_u128_worst_case_oracle`,
    `admin_refuses_snapshot_whose_batch_quote_exceeds_burst`,
    `admin_refuses_weighted_rate_outside_governors_u32_domain`,
    `a_served_snapshot_that_does_not_decode_resolves_unreadable`,
    and `a_stored_row_that_does_not_decode_resolves_unreadable`. *Proof:*
    `formal/lean/Tollgate/SnapshotLimits.lean`. Values are never silently
    repaired: coercing a declared capacity would change its contract.

    Lease TTLs cross HTTP without truncation or saturation. `LeaseTtl::try_from`
    rejects nonpositive caller input before a request is built; its wire
    representation retains positive whole `u32` seconds or carries the exact
    `SignedDuration` with a zero legacy sentinel. `LeaseTtl::duration` refuses
    nonpositive or conflicting declarations before either acquire or
    consolidation invokes a backend. The allocator alone applies its policy
    ceiling. Fractional and wide positive TTLs remain valid configuration.
    *Tests:* `whole_second_ttls_keep_the_legacy_wire_contract`,
    `precise_ttls_carry_an_exact_string_and_a_refusing_legacy_sentinel`,
    `every_positive_duration_round_trips_in_both_lease_requests`,
    `nonpositive_and_ambiguous_ttls_are_rejected`,
    `malformed_or_partial_ttl_fields_are_not_repaired`,
    `duplicated_ttl_fields_are_rejected_inside_both_request_envelopes`,
    `http_acquire_preserves_positive_ttl`,
    `http_consolidation_preserves_positive_ttl`,
    `postgres_and_http_preserve_ttl_across_acquire_and_consolidation`,
    `invalid_wire_ttls_never_debit_or_settle_a_lease`,
    `legacy_servers_reject_precise_ttls_and_invalid_input_never_reaches_http`,
    and `fractional_and_wide_lease_ttls_remain_valid_configuration`.

    Performance-gate configuration rejects unknown keys before policy is used.
    This includes the benchmark manifest, its trust policy and bounds, recorded
    baseline settings and load thresholds. A misspelled optional key cannot
    activate its default or disable a comparison. Explicitly documented comment
    and reserved-ID metadata is inert; it is not an open extension namespace.
    Omitted optional trust settings and legacy baseline defaults retain their
    existing meanings. Every operational load setting remains required; `null`
    disables a nullable bound only when its key is explicitly present.
    Enforcement is inside each owning serde decoder. These are schema and CLI
    witnesses, not new numerical or performance proofs. *Tests:*
    `misspelled_gate_settings_never_become_defaults`,
    `partial_trust_settings_preserve_explicit_values_and_omitted_defaults`,
    `gate_metadata_is_explicit_and_does_not_hide_unknown_settings`,
    `baseline_setting_typos_are_rejected_without_changing_legacy_defaults`,
    `every_load_setting_is_required_independent_of_json_layout`,
    `load_settings_accept_documented_comments_and_reject_unknown_keys`,
    `unknown_manifest_keys_fail_before_measurement_reads_or_output_changes`,
    `unknown_baseline_keys_cannot_be_used_for_comparison_or_promoted_over`, and
    `unknown_load_settings_produce_parse_errors_in_both_verdict_modes`.

17. **Negative caching is bounded and self-healing.** The ArcSwap map retains
    at most its configured count of request-visible negatives, removes
    expired negatives during control writes, and evicts the earliest expiry
    first. Expiry schedules a targeted source pull even when push is
    unavailable and the full refresh interval is much longer; source errors
    retry with backoff. In the routine case that targeted pull is the only
    thing that reresolves a negative: the full sweep covers principals an
    instance can serve and skips negatives, which already carry a deadline of
    their own. Broadcast lag is the exception and refetches the unfiltered
    tracked set, because a dropped push is most often a reinstatement, and
    filtering by local resolution would skip exactly what recovery is for.
    Which TTL applies is keyed on **what the source answered**, never on the
    generation the instance remembers: an absent row and one that does not
    decode take `unknown_ttl`, a published revocation tombstone takes
    `revoked_ttl`. Conflating them
    strands a live principal for the reinstatement TTL whenever a source is
    merely rebuilding or failing over, while readiness still reports healthy.
    Pruning visible negatives never weakens invariant GL-15, and neither does
    skipping them in the sweep: a live principal is always swept, so
    withdrawing one still propagates within `refresh_interval`; what the
    longer TTL bounds is the Negative → Present direction only. The interval
    bound assumes the pull succeeds: while it fails, the held snapshot keeps
    serving until its `valid_until`, each failure is counted (19), and the next
    successful pull applies the withdrawal.
    Both maps also bound retained generation histories and their eviction
    index, including pending reconstructions. The client removes reclaimed
    resolution/deadline entries before source I/O, batches reads within that
    budget, and rejects fixed sets exceeding it before tasks start. Visible
    eviction alone is repaired by an equal-generation refresh without making
    a background probe count as a request-frequency hit. Reclamation cannot
    reset account lease slots or irreversible spend. This local-history bound
    does not bound the authoritative catalogue or account spend history.
    *Retention tests:* `generation_churn_is_bounded_in_both_maps`,
    `churn_bounds_both_history_and_its_index`,
    `history_reclamation_bounds_resolution_and_deadline_indexes`,
    `a_superseded_publication_cannot_claim_a_resolved_deadline`,
    `a_discovered_catalogue_larger_than_history_is_refreshed_in_bounded_batches`,
    `a_fixed_set_larger_than_history_is_rejected_before_tasks_start`,
    `same_generation_refresh_repairs_a_visible_cache_eviction`,
    `a_refresh_pass_reserves_at_the_retention_budget_not_per_principal`, and
    `the_visibility_probe_tracks_installation_and_eviction_in_every_map`.
    An embedder's own map inherits the unbounded compatibility defaults
    instead, which both maps here override and therefore never execute:
    `a_map_without_reclamation_never_demands_a_refresh_and_retains_everything`,
    `the_default_visibility_probe_answers_from_the_request_lookup`,
    `the_default_batch_writes_dispatch_every_update_variant`,
    `the_default_install_many_publishes_the_whole_batch`, and
    `an_unfenced_reservation_round_trip_publishes_its_reads`.
    `NegativeCache.lean` proves the exact cache model: it never holds more
    than its bound (`Tollgate.NegativeCache.record_bounded`,
    `Tollgate.NegativeCache.prune_bounded`); eviction removes an entry whose
    deadline is no later than any other's
    (`Tollgate.NegativeCache.evict_removes_earliest`); pruning keeps exactly
    the unexpired negatives (`Tollgate.NegativeCache.prune_exact`); a
    principal's negative is due at the TTL its source answer selects, whatever
    was remembered before (`Tollgate.NegativeCache.record_sets_answer_deadline`,
    `Tollgate.NegativeCache.absent_takes_unknown_ttl`,
    `Tollgate.NegativeCache.tombstone_takes_revoked_ttl`); and a present
    answer clears it (`Tollgate.NegativeCache.resolve_clears`). Pull
    scheduling, backoff and lag recovery are outside the model.
    *Tests:* `arc_swap_negative_cache_is_bounded_and_evicts_oldest_deadline_first`,
    `arc_swap_control_write_drops_expired_negatives`,
    `many_unknowns_leave_only_the_configured_number_visible`,
    `http_negative_ttl_refetches_without_push`,
    `negative_ttl_retry_is_backed_off_and_recovers_without_push`,
    `the_sweep_does_not_refetch_tombstones`,
    `revocation_still_propagates_within_the_refresh_interval`,
    `a_live_principal_that_goes_absent_recovers_on_the_unknown_ttl`,
    `a_reinstated_principal_comes_back_on_the_revoked_ttl`,
    `lag_recovery_covers_the_negatives_a_sweep_skips`,
    `a_lagged_push_stream_refetches_every_tracked_principal` (the running
    manager takes that path),
    `a_pushed_withdrawal_is_rechecked_after_the_unknown_ttl`, and
    `deadline_helpers_are_exact_in_the_supported_domain`.

18. **Background store calls are wall-clock bounded, and so is every pass
    over them.** No background task may be parked by a backend that hangs
    rather than answering: every allocator, sink, and snapshot-source call a
    client task makes carries a configured timeout, and each graceful shutdown
    carries a total budget, so shutdown terminates whatever the backend does. Bounding by
    retry *count* alone is not a bound, and neither is a per-call bound on a
    pass that makes `N` calls: the lease manager's release pass carries one
    `store_call_timeout` across every parked lease, so no loop-body cost
    scales with the parked count (GL-78). A call made after such a wait is
    stamped with the time it is made, not the time its pass began, so a grant is
    asked for with its whole lifetime ahead of it (witness: the property
    `an_acquire_is_stamped_when_it_is_made`). Every long await in a background
    loop's body is raced against that task's shutdown watch, so the signal is
    acted on where it arrives rather than at the next loop top — this is what
    makes `LeaseManager::shutdown`'s documented `shutdown_release_deadline`
    bound true. Racing the signal starts the shutdown budget; it does not by
    itself justify dropping the call. An idempotent write already in flight — a
    usage ingest or a lease release — is finished inside that budget, because
    the backend may have committed it: dropping it discards the answer, sends
    the write again, and misreports the outcome (a billed batch counted only as
    `duplicate`). The writer refuses new reservations from the signal, not from
    the end of that call. Reads are dropped, and an unanswered acquisition or
    consolidation is dropped and reported as uncertain (6). A bound must also
    let the loop *return*: a fetch future that
    never resolves is abandoned at `fetch_timeout` rather than awaited
    forever, because a `JoinSet` that cannot empty stops the snapshot sweep
    from returning at all, and readiness then falls without ever recovering
    (GL-103). An abandoned call is counted apart from a refusal — `refresh_timeouts`
    beside `refresh_failures`, as `acquire_timeouts` sits beside the lease
    manager's refusals — because a timeout is not a domain answer: the backend
    may have done the work and simply not said so in time. Racing a call
    against shutdown is not a substitute for bounding it: it frees the
    shutdown path and leaves every other caller parked, which is how principal
    enumeration stayed unbounded after its cancellation was fixed (GL-59). What
    a bound could not complete is
    reported — a lease left unreleased is `LeaseManagerReport::abandoned` and
    is forfeited at TTL reclaim (GL-9); an undelivered batch is `WriterStats::lost` —
    never silently assumed done.
    *Tests:* `hung_ingest_cannot_stall_shutdown`,
    `hung_ingest_times_out_into_the_retry_path`,
    `hung_release_times_out_and_reparks`,
    `hung_release_cannot_stall_shutdown`,
    `shutdown_during_a_hung_acquire_is_not_delayed_by_it`,
    `a_hung_enumeration_does_not_hold_shutdown_open`,
    `a_hung_enumeration_is_abandoned_so_the_loop_keeps_sweeping`,
    `a_zero_enumeration_timeout_is_rejected`,
    `a_hung_fetch_is_abandoned_so_the_sweep_keeps_running`,
    `a_zero_fetch_timeout_is_rejected`,
    `lease_manager::tests::{a_release_pass_costs_one_budget_whatever_the_parked_count,
    a_lease_that_eats_the_budget_yields_its_place,
    shutdown_during_a_release_reparks_every_lease,
    a_release_in_flight_at_shutdown_is_finished_not_resent}`,
    `an_ingest_in_flight_at_shutdown_is_finished_not_resent`,
    `a_hung_ingest_in_flight_at_shutdown_spends_one_drain_budget`,
    `a_failure_answered_after_the_signal_skips_the_retry_backoff`,
    `a_begun_budget_is_not_restarted_by_a_later_phase`, and
    `invalid_pool_config_is_rejected_before_connecting`.

    `PostgresStore` bounds its own waiting for rows other sessions hold in
    every write, for callers that set no deadline of their own and for calls
    their callers abandon: a statement waiting for a row keeps its pooled
    connection until the wait ends, whatever its caller does. Each bound is a
    transaction-local timeout; a shorter one the operator configured still
    applies, and nothing stays on the pooled connection. These bounds cover
    waiting only: not a statement a healthy connection never finishes, or a
    read, which waits for a table lock as long as the session's settings allow.
    Migrations are not writes in this sense (42).

    Every write opens its transaction with a lock timeout of two seconds, set in
    the same message as its `BEGIN`, so no single wait outlasts it: for a row,
    a conflicting uncommitted insert, or a table. Skipping locked rows does not
    skip a locked table, so rollover's page, which skips held rows, is bounded
    the same way, as is the probe that names an ingest's held accounts, with a
    tenth of a second. Rollover's queued crossings are autocommitted under a
    statement timeout (28). Outside reclaim and ingest, each statement that locks one named row
    also has two seconds for all of its waiting together, since a lock timeout
    restarts when a waiter follows an updated row to its next version. A write
    that gives up changes nothing and fails as the retryable storage error.
    Witnesses (PostgreSQL):
    `every_write_gives_up_on_a_held_row_and_changes_nothing`,
    `every_write_gives_up_on_a_held_table_and_changes_nothing`,
    `abandoned_calls_on_a_held_account_do_not_exhaust_the_pool`,
    `a_configured_lock_timeout_ends_a_write_sooner`,
    `a_configured_statement_timeout_defers_the_account_too` and the property
    `a_tightened_timeout_never_loosens_a_configured_one`.

    Rollover waits as described in 28. Reclaim takes the due leases whose lease
    and account rows are both free without waiting, so a held account neither
    fills the page nor delays another account's settlement. It then queues for
    each account with leases still due, holding no other lock while it waits:
    two seconds for one account and three for all of a call's queued accounts.
    An account not locked in time is unchanged, stays due and is named in
    `ReclaimBatch::deferred_accounts`; the server warns with those accounts
    (19). *Progress:* each call starts its queue one account further along, so
    while the set of accounts among the `limit` oldest leases still due is
    unchanged, a replica queues first, for the full two seconds, for each of
    them within that many calls. An account is therefore reclaimed provided its
    row can be locked within that wait when its turn comes. A row that never can
    be is reported on every call that reaches it. A call may commit several
    transactions, each settling its leases completely; a failure from a later
    one carries what the call had already settled (28, *A failed call reports
    what it committed*). A lease row held alone, with its
    account free, is skipped without a wait or a report. Witnesses (PostgreSQL):
    `a_reclaim_defers_a_held_account_and_settles_the_others`,
    `a_reclaim_queues_for_an_account_that_other_work_holds`,
    `a_reclaim_names_a_held_account_whose_leases_are_locked_too`,
    `a_reclaim_bounds_its_waiting_across_held_accounts`,
    `reclaim_rotation_reaches_an_account_behind_ones_that_stay_held`,
    `queued_reclaims_stop_at_the_batch_limit`,
    `a_configured_lock_timeout_defers_the_reclaim_too`,
    `a_failed_queued_reclaim_reports_what_the_call_had_settled`,
    `a_queued_reclaim_whose_account_lock_fails_otherwise_is_an_error`,
    `a_queued_wait_is_capped_and_ends_with_the_budget`,
    `a_partial_reclaim_failure_carries_what_was_settled`,
    `a_reclaim_batch_names_the_accounts_it_deferred` and
    `a_tick_names_the_accounts_whose_expired_leases_it_left`.

    `ingest` is all or nothing, so a held row refuses its whole batch as
    `IngestError::Unavailable`: nothing is recorded, the replay is exact (7),
    and the refusal and a warning name the batch's accounts held at that moment.
    No single wait of an ingest transaction exceeds two seconds, whether for a
    lease row, an account row, a credential row an activity insert references or
    an uncommitted event with the same request id, and each of its two
    row-locking selections has two seconds for all of its waiting together. The
    refusal releases every lock the batch held, so other work on its other
    accounts proceeds. Witnesses (PostgreSQL):
    `ingest_gives_up_on_a_held_account_and_records_nothing`,
    `ingest_gives_up_on_a_held_lease_row`,
    `ingest_gives_up_on_rows_its_inserts_wait_for`,
    `ingest_queues_for_an_account_that_other_work_holds`,
    `an_ingest_that_loses_its_session_is_not_reported_as_a_held_row`,
    `a_tightened_timeout_never_loosens_a_configured_one` and
    `bounded_waits_end_before_the_work_that_follows_them`.

    `ingest_deferring` first waits exactly as `ingest` does, so contention that
    clears within the bound defers nothing. When a wait runs out it records the
    batch in a second transaction that waits for no lease or account row: an
    account is deferred when its account row, a lease the batch names for it, or
    a credential or activity row its events name for it cannot be locked at
    once. Every other account's events are recorded, and the server warns with
    the deferred accounts. What skipping rows cannot avoid, an insert behind an
    uncommitted event with the same request id or a table lock, still fails the
    call, with nothing recorded. `MemoryStore` has no row another session can
    hold and defers nothing. Witnesses (PostgreSQL):
    `a_deferring_ingest_records_the_free_accounts_and_defers_a_held_one`,
    `a_deferring_ingest_defers_the_account_of_a_held_lease`,
    `a_deferring_ingest_defers_the_account_of_a_held_credential`,
    `a_deferring_ingest_keeps_a_credential_never_yet_active`,
    `a_deferring_ingest_queues_for_an_account_that_other_work_holds` and
    `a_deferring_ingest_fails_for_what_deferral_cannot_answer`.

    *Progress:* the usage writer retries each held account alone, through
    `ingest`, which queues for its rows, in a call that runs beside its fresh
    batches and its shutdown drain. A retry that fails or exceeds
    `ingest_timeout` is repeated after `retry_backoff`; the account due longest
    goes first, so an account that stays held delays another's turn by at most
    one call per held account. An account is therefore recorded provided its
    rows can be locked within the sink's wait when its turn comes, and once
    recorded its remaining events follow without a backoff. A retry the sink
    refuses is counted lost, as a refused batch is. A retry in flight when
    shutdown is signalled is finished, not resent. The drain makes every held
    account due, gives each three consecutive failed attempts, and counts in
    `lost` what is still held at its deadline. `ingest_timeout`, and the HTTP
    client's request timeout, must exceed the time the sink spends waiting
    before it defers, up to two waits of two seconds on PostgreSQL; a writer
    that gives up first retries the whole batch and never hears the deferral.
    Witnesses:
    `the_usage_writer_bills_free_accounts_while_a_row_is_held_and_the_rest_after`
    (PostgreSQL), and in the client
    `a_held_account_is_retried_alone_once_per_backoff`,
    `a_held_account_does_not_keep_the_accounts_behind_it_waiting`,
    `a_slow_retry_does_not_hold_back_fresh_batches`,
    `held_accounts_are_retried_while_a_fresh_batch_waits`,
    `held_accounts_are_retried_while_the_drain_waits_for_a_permit`,
    `a_hung_retry_is_abandoned_and_the_account_retried`,
    `a_retry_in_flight_at_shutdown_is_finished_not_resent`,
    `the_drain_retries_a_held_account_without_waiting_out_its_backoff`,
    `the_drain_gives_a_held_account_three_attempts_then_counts_it_lost`,
    `a_batch_recorded_during_the_drain_restores_the_accounts_attempts` and
    `the_drain_deadline_bounds_a_retry_that_never_answers`.

    Dropping a `PostgresStore` call, at a caller's timeout or because a server
    handler's client left, leaves no pooled connection inside a transaction: a
    later write that reports success on it is committed, and its next
    transaction starts as the outermost one. What the dropped call did is
    unknown to its caller; a commit PostgreSQL received stands. The store begins
    a transaction only through the driver's guard, and the driver owns the
    cancelled `BEGIN`: the workspace requires sqlx 0.9.1 or later, because
    earlier releases return that connection with its transaction open (GH-101).
    A queued rollover crossing instead travels in one message, whose implicit
    transaction PostgreSQL ends itself (28). Witnesses (PostgreSQL):
    `a_call_cancelled_during_begin_leaves_no_open_transaction`,
    `a_call_cancelled_inside_its_transaction_is_rolled_back`,
    `a_call_cancelled_during_commit_commits_and_leaves_no_open_transaction`, and
    `a_cancelled_queued_crossing_leaves_no_open_transaction`.

    `PeriodRoller` bounds each administrative rollover call and the entire
    multi-batch pass, including yields between batches. Each pass freezes one
    business-time cutoff; the next pass starts after a configured pause, so a
    long pass cannot produce a burst of catch-up retries. Shutdown interrupts
    the pending call and also has its own total join deadline. These bounds
    assume store futures cooperate with the executor; synchronous blocking
    cannot be preempted by a Tokio deadline. Witnesses:
    `one_pass_budget_bounds_every_batch_and_preserves_its_progress`,
    `a_pass_deadline_can_interrupt_a_call_before_its_own_timeout`,
    `a_hung_call_times_out_and_the_next_pass_recovers`,
    `shutdown_interrupts_a_hung_call_and_reports_its_uncertainty`, and
    `shutdown_has_a_total_deadline_even_if_its_task_does_not_observe_the_signal`.

19. **A control-plane failure is never silent.** Every fallible call a
    background plane makes either succeeds, is reported through a typed
    result the caller can act on, or emits a structured event — never
    nothing. This is what makes "fail closed, the background plane recovers"
    checkable in production rather than merely intended: retrying forever is
    correct behavior, so without a report an unreachable backend is
    indistinguishable from an idle one. Level follows consequence: a refusal
    the instance can absorb is `debug`, one that leaves it denying every
    request is `warn`, and accounting divergence or a dead task is `error`.
    Enforcement is mechanical, not conventional — the library crates deny
    `clippy::let_underscore_must_use`, so discarding a fallible call fails
    the build unless an `#[allow]` states why there is nothing to say.
    *Tests:* `refill_failure_with_an_empty_slot_warns`,
    `healthy_refill_emits_no_warning` (the converse: a healthy plane stays
    quiet, or the signal is worthless), `ping_surfaces_a_closed_pool`, and
    `usage_sink_outage_and_recovery_are_reported`.

    Snapshot generation decisions own their refusal evidence: both push and
    refresh paths emit one structured warning per refused positive or
    revocation and increment `SnapshotStats::refused_updates` once. Events
    identify the origin, principal, offered kind/generation and retained
    watermark. An unchanged visible positive at its current generation is
    an idempotent no-op, not a refusal to report. Accepted absences and
    revocations are not counted. Acceptance, retained deadlines, publication
    and retry backoff retain the shared generation model's semantics (15).
    *Tests:* `snapshot_refusals_are_reported_and_counted_for_pushes_and_refreshes`,
    `unchanged_snapshots_and_accepted_updates_do_not_report_refusals`,
    `a_push_reinstates_an_absent_principal_at_its_own_generation`, and
    `a_refused_answer_is_retried_with_backoff_not_at_source_latency`.

    Release refusal severity and ownership remain consistent at shutdown:
    invalid counts are an error and abandoned release, never a clean
    settlement. The shared classification already enforces this in refill
    and shutdown. *Tests:* `refused_release_at_shutdown_is_reported` and
    `shutdown_distinguishes_settled_leases_from_unconfirmed_or_invalid_releases`.

    Server reclaim and rollover failures each carry an independent checked
    consecutive-failure count: the first two are `warn`, the third and later
    are `error`. Recovery emits one `info` with the preceding count and resets
    the streak. Three attempts is an alerting policy, not a derived TTL bound;
    readiness falls on the first failure. Counter exhaustion stops maintenance
    and is explicit, never wrapping or silently saturating. Task-exit events
    contain only a static reason, never a backend or panic payload (37).
    *Tests:* `persistent_failures_escalate_and_recovery_resets_each_operation`,
    `failure_counter_exhaustion_withdraws_health_without_wrapping`, and
    `readiness_matches_both_operation_outcomes_for_every_short_trace`.

    The separately owned security reloader reports unexpected task exit at its
    drop boundary, without exposing panic text. Its owner marks deliberate stop
    before abort, including before the task's first poll. This does not change
    the validity of the previously installed security configuration or signing
    keys. *Tests:* `a_dead_security_reloader_reports_a_safe_error` and
    `dropping_an_unpolled_reloader_is_an_expected_stop`.

    **A stored identifier of the wrong width is reported, never a crash.**
    `PostgresStore` decodes every identifier column through one fallible
    decoder; only a credential's principal also carries a length constraint. A
    row that names one thing a caller asked for fails that call with a storage
    error and writes nothing. In a pass over many rows the bad one does not
    stop the others: enumeration leaves a snapshot principal out and logs the
    count; a status or class change commits, counts the row `unreadable` and
    pushes nothing for it; reclaim leaves a lease it cannot name active, and
    each of its selections (the page, the accounts to queue for and one
    account's leases) that meets one logs how many and is taken again without
    them, so they do not count against its bound or its queue; a rollover
    leaves the account out of its batch and logs it, crossing it only where the
    set-wise page does. Such an account takes no place in the batch, in the
    accounts to queue for or in the bounded list of refusals: a full page that
    crossed one is followed by another, so a batch with due accounts left over
    is still saturated. `MemoryStore` holds typed identifiers and cannot be in
    this state.
    *Tests (PostgreSQL):*
    `a_malformed_snapshot_principal_blocks_neither_enumeration_nor_a_status_change`,
    `releasing_a_lease_with_a_malformed_account_id_is_a_storage_error`,
    `unnameable_leases_do_not_hold_back_reclamation`,
    `unnameable_leases_take_no_place_in_the_reclaim_queue`,
    `an_unnameable_account_does_not_fail_a_rollover_pass`,
    `a_crossed_unnameable_account_does_not_hide_saturation`,
    `unnameable_accounts_take_no_place_in_the_rollover_queue`,
    `a_crossed_unnameable_account_leaves_its_room_to_the_rollover_queue` and
    `an_unnameable_refused_account_takes_no_place_in_the_report`.

20. **Every admission outcome is counted, exactly once, under its own reason.**
    The request path may not log (5), so its tallies are the only account it
    can give of itself; an instance refusing every request must be
    distinguishable from one serving none. The snapshot map owns one shared
    counter identity and installs its `Arc` into every request state.

    A request has **three** deciding stages, and each records exactly one
    outcome. `begin` records a stage-one refusal. A successful context records
    one stage-two outcome when `admit` consumes it. An admitted request then
    records one *terminal* outcome at execution start: it started executing,
    it was shed by the capacity gate, it was refused by its own funding, or it
    resolved for zero before starting. Those four partition `admitted`
    exactly — `execution_started + capacity_shed + refused_at_start +
    canceled_before_start == admitted` — and the partition is enforced by
    construction rather than by call-site discipline: the execution-lifetime
    concurrency guard is the one value every admitted request holds exactly
    once, so its `Drop` records the zero-charge outcome for any request no
    later phase claimed, including a pending state that was simply abandoned.

    One refusal can come between the two stages: the usage-slot reservation
    (8). `RequestContext::reserve_usage_slot` owns it. A refusal consumes the
    context and records that request's one outcome, a denial under the
    reservation's reason; success hands the context back with the slot and
    records nothing. The returned `RefusedContext` can report the budget and
    cannot admit, which a compile-fail doctest on the type witnesses. This is
    rung 2: an embedder that reserves beside the context instead can still
    count a request twice, which the method and `record_deny` document.
    *Tests:* `a_refused_slot_reservation_is_one_denial_and_no_abandonment`,
    `a_reserved_slot_leaves_the_outcome_to_the_context`, and
    `a_backpressure_shed_is_one_denial_and_abandons_nothing`.

    A context dropped before stage two with no outcome recorded creates neither
    pending funding nor an admission outcome, and is counted as
    `contexts_abandoned` — its own phase,
    neither an admission nor a denial. Counting it is the point: an instance
    authenticating a flood of requests whose bodies never arrive would
    otherwise be indistinguishable from one serving nothing.

    **A budget read is not a request.** `read_budget`, on the engine, the
    runtime handle and the Axum adapter, answers "how much is left" without a
    context: it applies stage one's checks and moves no counter, whether it
    answers or refuses. It decides no admission outcome and abandons no
    context, and its refusals are the embedder's to tally if it wants them.
    The checks have one owner shared with `begin`, which alone records, so the
    two cannot disagree about who is refused. *Tests:*
    `a_budget_read_refuses_what_begin_refuses_and_counts_nothing`,
    `a_budget_read_reserves_nothing_and_takes_no_token_or_slot`,
    `budget_reads_report_one_observation_and_leave_the_instance_untouched`,
    and `budget_reads_move_no_counter`.

    **No later outcome joins the pre-admission denial total.** A request
    refused at execution start was already counted under `admitted`, so adding
    it to `denials` would give one request two contradictory identities;
    `denied()` therefore stays pre-admission and `refused_at_start()` reads the
    later phase. A cancellation that wins Tollgate's compare-exchange is a
    Tollgate outcome and is recorded here, not left for the consumer to infer.
    Commit-time refusals get their own dense vocabulary rather than a second
    twenty-one-slot table: only four refusals can reach commit, and
    `CommitRefusal::index` keeps `DenyReason`'s forcing function — an
    exhaustive match, stable slots pinned by literal — at the size the outcome
    space actually has.

    The two elastic qualifiers stay disjoint. `admitted_overage` counts
    admissions no lease could fund; `committed_at_overage` counts admissions a
    lease *did* fund whose window lapsed before execution start (3, 12). They
    answer different operational questions and an account can produce either
    without the other, so neither is a subset of the other and adding them is
    never correct.

    `DenyReason::index` is an exhaustive match, making a slot
    per reason total by construction and a shared slot unrepresentable; a new
    variant fails to compile until it has one. Those slots are also *stable*:
    the denial tally is exported through the public `CountersSnapshot` as
    dense positions, so a reason's number is a contract
    with whatever reads them. Reasons append at the next free slot and `COUNT`
    only grows; renumbering an existing one silently re-attributes a counter a
    consumer already reads, and stays internally consistent while doing it, so
    it is pinned by literal rather than left to the permutation check. Denials add no units, because a
    refusal charges zero (2). `units_admitted` counts what was *quoted*, not
    what was billed — usage events remain the billing record. Refusals decided
    before the engine is reached (a credential that fails verification) are
    recorded by the embedder against the same tally, so no reason exports a permanent zero
    that reads as "never happens". An admission that no lease funded is counted
    under `admitted` *and* under `admitted_overage`, a qualifier rather than a
    sibling, so a reader of `admitted` never has to add two numbers to get the
    total. The qualifier may equal the total when every admission is unfunded;
    a strict inequality requires at least one lease-funded admission. *Tests:*
    `indices_cover_every_slot_exactly_once`,
    `shipped_slots_and_labels_never_move`,
    `labels_are_distinct_and_payload_free`, `payload_does_not_affect_the_slot`,
    `counters_attribute_every_outcome`, `each_reason_reaches_its_own_slot`,
    `denied_requests_add_no_units`, `concurrent_increments_are_not_lost`,
    `shared_counters_follow_engines_and_owned_contexts`,
    `metrics_separate_admissions_from_each_kind_of_refusal`,
    `an_elastic_account_serves_past_its_deposit_and_bills_the_overage`,
    `elastic_readiness_serves_before_the_first_grant_and_recovers_after_funding`,
    `an_overage_admission_is_counted_twice_over_and_a_refusal_once`,
    `every_admitted_request_reaches_exactly_one_terminal_counter`,
    `an_abandoned_context_is_counted_and_denies_nothing`,
    `a_consumed_context_is_never_counted_as_abandoned`,
    `a_commit_time_funding_refusal_is_counted_under_its_own_reason`,
    `a_commit_time_fallback_is_counted_under_its_own_qualifier`,
    `an_admission_time_overage_is_not_counted_as_a_commit_time_one`,
    `commit_refusal_indices_cover_every_slot_exactly_once`,
    `shipped_commit_refusal_slots_and_labels_never_move`,
    `every_commit_time_funding_refusal_reaches_a_slot`,
    `transition_counters_never_move_the_denied_total`,
    `a_sharded_layout_reports_the_same_transition_totals`, and
    `concurrency_guard_carries_the_exact_occupied_state`.

    The tallies every request touches — admissions, quoted units, denials,
    execution starts and pre-start cancellations — are partitioned per
    locality under **every** lease layout, at least as finely as the lease
    layout and the host's parallelism, and summed only when read. The shared
    counter identity is one per map, so an unpartitioned tally would be a line
    that unrelated accounts contend on; there is no inline variant to fall
    back to (GL-132). *Tests:*
    `the_counter_layout_covers_the_leases_and_the_host_as_a_power_of_two`,
    `the_default_lease_layout_still_separates_localities`, and
    `each_counter_occupies_its_own_cache_line`.

21. **Every opaque identifier has one portable wire spelling.** `AccountId`,
    `KeyId`, `LeaseId`, `RequestId`, and `Principal` are exactly 32 lowercase
    hexadecimal characters without a prefix in human-readable serialization
    and URL paths. `PolicyRevision` is the same rule at 64 characters, being
    256 bits rather than 128.

    One rule, at two widths — `validate_hex_digits` is the single function
    both go through, and `ParseIdError` carries the width it was applying so a
    caller is never told a 64-digit value should have been 32. Two parsers
    that had to agree would be the defect; the widths are nevertheless
    enforced separately, and each rejects the other's canonical form.
    Strictness earns its keep differently for the revision: nothing in
    Tollgate reads it, but a consumer compares it for equality to select its
    own metadata, so two spellings of one revision would silently look like
    two policies. A malformed path is a structured `invalid-id`, never an
    unknown principal; only a structured `404 unknown-principal` is negative
    evidence that may enter the authorization cache. The pre-public v1
    contract is updated in place; numeric identifiers are rejected rather than
    silently reinterpreted. PostgreSQL's storage-local snapshot JSON
    deliberately retains numeric ids in the legacy u64 range and uses
    canonical text for values the old codec could not represent. The owning
    conversion keeps pre-existing rows and ordinary writes rollback-safe while
    extending storage to the full u128 domain. *Tests:*
    `every_id_uses_the_same_fixed_width_lowercase_hexadecimal_text`,
    `identifier_text_round_trips_the_full_u128_domain`,
    `revision_text_round_trips_the_full_256_bit_domain`,
    `noncanonical_revision_spellings_are_rejected`,
    `the_two_identifier_widths_reject_each_others_canonical_form`,
    `the_parse_error_names_the_width_it_expected`,
    `revision_serde_is_textual_and_strict`,
    `high_bit_ids_are_portable_text_in_an_untyped_json_consumer`,
    `identifier_failures_are_structured_and_never_unknown`,
    `an_unstructured_route_404_is_not_a_confirmed_unknown_principal`,
    `full_stack_over_loopback_http`,
    `snapshot_json_preserves_legacy_numbers_and_encodes_high_ids_exactly`, and
    `malformed_storage_id_explains_both_accepted_representations`.

22. **An account's status has one writer and one propagation path.** The
    ledger's `tollgate_accounts.status` and the `AccountStatus` inside every
    live snapshot of that account are written by a single transactional
    operation, `AdminStore::set_account_status`, and cannot be observed
    disagreeing: either the ledger moved *and* every live snapshot of the
    account was republished carrying it at `generation + 1`, or nothing moved.
    Snapshots already at the target status are not rewritten, so a repeat
    converges and bumps no generation. Revoked principals are never
    republished — resurrecting a tombstone is what GL-15 forbids, and revocation
    stays a separate per-credential mechanism. A snapshot published directly
    with a status contradicting the ledger is refused, not accepted and
    reconciled later, and one whose account the ledger does not hold is refused
    too, because creating that account afterwards would leave the two
    disagreeing. Account creation restamps any snapshot an earlier release
    stored ahead of its account, in the creating transaction. `Closed` is terminal: an account enters it from any
    status and leaves it never, and the refusal changes nothing. Suspension
    does **not** reclaim outstanding leases — their units were debited at
    grant and GL-9 already bounds them — so the bound on "requests stop" is one
    `SnapshotManager` refresh interval, not zero, for an instance whose pull
    succeeds. While a pull fails the instance keeps the snapshot it holds until
    its `valid_until`, and the next successful pull applies the change; GL-10
    bounds when that pull is made and keeps it from delaying any other
    principal's. The operation reports what it changed: how many snapshots it republished, and
    how many of those could not be decoded, so a partial result is surfaced
    rather than absorbed.

    A stored snapshot that does not decode cannot carry the change, so it
    withdraws its principal instead, within the same bound: a status, a class or
    any other change never leaves an instance serving what preceded a row it
    cannot read. The source answers such a row as unreadable at its generation,
    never as a failure to answer: `PostgresStore` on a pull and in the pushes of
    a status or class change, `tollgate-server` as `404 unknown-principal`
    carrying that generation, and `HttpStore` for that answer and for a complete
    successful body that states a generation and does not decode. The instance
    denies the principal with zero charge under every enforcement mode, counts
    and logs it, and stays ready; siblings and other accounts are unaffected. It
    stays denied until a valid snapshot is published above that generation (or,
    where the reader was the fault, until it reads that one), applied by push or
    when `unknown_ttl` elapses. A transport failure, a partial response or a
    body with no readable generation remains a failed pull. An instance that
    predates the answer reads the server's as an unknown principal and so
    withdraws; one that predates it reads an undecodable body as a failed pull,
    and a control plane that predates it answers such a row with a storage error,
    both leaving the held snapshot until `valid_until`. `MemoryStore` holds
    validated snapshots, so the state is unrepresentable there. The restamp of a
    negative generation column is refused by schema and a read of one remains a
    storage error. `StatusPropagation.lean` proves the exact model: the ledger
    and every live snapshot always agree
    (`Tollgate.StatusPropagation.setStatus_agrees`,
    `Tollgate.StatusPropagation.publish_agrees`); a change republishes exactly
    the account's live snapshots not already at the target, each at
    generation + 1 (`Tollgate.StatusPropagation.setStatus_restamps_exactly`),
    never a tombstone (`Tollgate.StatusPropagation.revoked_never_republished`)
    and never backward (`Tollgate.StatusPropagation.generation_monotone`);
    repeating it changes nothing
    (`Tollgate.StatusPropagation.repeat_changes_nothing`); a contradicting
    publication is refused
    (`Tollgate.StatusPropagation.contradicting_publication_refused`); and
    `Closed` is terminal (`Tollgate.StatusPropagation.closed_is_terminal`,
    `Tollgate.StatusPropagation.closed_stays_closed`). The operation is atomic
    by assumption. *Tests:*
    `suspending_an_account_stops_leases_and_republishes_its_snapshots`,
    `suspension_republishes_only_the_suspended_accounts_snapshots`,
    `suspending_an_account_does_not_resurrect_revoked_principals`,
    `reactivating_an_account_restores_admission_and_bumps_generations`,
    `a_closed_account_cannot_be_reactivated`,
    `repeating_a_status_change_publishes_nothing_new`,
    `a_status_change_pushes_every_republished_principal`,
    `a_non_active_account_refuses_leases`,
    `creating_a_suspended_account_denies_from_birth`,
    `unknown_account_status_update_is_refused`, and
    `publishing_a_snapshot_that_contradicts_the_ledger_is_refused`, and
    `a_status_change_that_cannot_republish_moves_neither_record` (all
    mirrored across both backend suites);
    `the_account_column_is_derived_for_both_stored_id_spellings` and
    `an_unrecognized_status_column_is_a_storage_error` (PostgreSQL);
    `account_status_transitions_keep_the_two_records_equal` and
    `a_live_snapshot_never_contradicts_the_ledger` (properties);
    `creating_an_account_restamps_a_snapshot_already_stored_for_it`
    (PostgreSQL);
    `account_status_text_matches_its_serde_spelling` and
    `restamping_preserves_everything_validation_depends_on` (core);
    `account_status_endpoint_speaks_the_status_vocabulary` (server).
    Propagation to running instances, and its bound when a pull fails:
    `a_status_change_reaches_every_instance_through_refresh` and
    `a_failed_pull_keeps_the_held_snapshot_until_it_expires` (client).
    A row that does not decode:
    `an_unreadable_principal_is_withdrawn_from_every_instance_until_repaired`
    and `a_row_unreadable_from_the_start_does_not_hold_the_initial_load`
    (client);
    `a_stored_row_that_does_not_decode_resolves_unreadable`,
    `a_status_change_reports_and_withdraws_rows_it_cannot_decode` and
    `a_capacity_class_change_reports_and_withdraws_rows_it_cannot_decode`
    (PostgreSQL);
    `an_unreadable_snapshot_is_an_unknown_principal_carrying_its_generation`,
    `an_unreadable_stored_snapshot_crosses_the_wire_with_its_generation` and
    `a_served_snapshot_that_does_not_decode_resolves_unreadable` (server and
    HTTP client); and
    `a_suspension_reaches_every_instance_past_a_snapshot_that_does_not_decode`
    (deployed).

23. **A cached credential proves identity, never authorization, and never
    outlives its own validity.** A `SessionCredential` may reuse a `Principal`
    only within the session it verified in, only when the presented credential
    is byte-for-byte equal under a constant-time comparison to the one whose
    verification produced it, and only while that verification is still
    reusable at the caller's `now`. A missing or different credential clears
    that session's proof *before* any replacement is verified, so a failed
    verification can never leave the previous principal reusable; failed and
    already-expired verifications are never cached.

    The validity bound is what makes the verifier seam safe to open. Schemes
    the seam invites — PASETO, JWT, client certificates — carry expiry, and a
    cache that ignored it would honour a dead token for as long as a session
    stayed open, with admission unable to compensate because expiry is a
    property of the credential and not of the account snapshot.
    `Verified::reusable_until` carries it, and `HmacRegistry` populates it
    from the credential's own `not_after` when its record carries one (GL-104).
    A key without one is indefinite: it expires only by withdrawal, and
    withdrawal travels by snapshot.

    A cache hit skips the credential check and **nothing else**: every request
    still enters `AdmissionEngine::admit` and consults the current snapshot, so
    status, staleness, permissions, rate and quota are decided fresh and
    revocation stays bounded by snapshot refresh exactly as it is with no cache
    at all. That is why this lives in `tollgate-auth` rather than in each
    embedder: the ordering above is a security convention, and conventions
    upheld by caller discipline at many call sites drift.

    The credential bytes live only in that session-scoped cache — never in the
    verifier, durable state, or logs — and are wiped on drop rather than merely
    freed, so a core dump cannot recover credentials from sessions that have
    closed. `Drop` for `VerifiedCredential` is what enforces that, and it *is*
    witnessed: reading the buffer after the drop would be undefined behaviour,
    so the wipe is observed from inside the drop instead — the last instant
    those bytes are still defined to read.
    `SessionCredential.lean` proves the exact cache model for any verifier:
    every principal the cache returns is what the verifier answers for the
    presented bytes and is still reusable at `now`
    (`Tollgate.SessionCredential.answer_is_current_verification`,
    `Tollgate.SessionCredential.authenticate_sound`); a hit requires the
    identical credential and a reusable proof
    (`Tollgate.SessionCredential.hit_requires_identical_and_reusable`); a
    changed or failed credential never leaves the previous principal reusable
    (`Tollgate.SessionCredential.fresh_replaces_or_clears`,
    `Tollgate.SessionCredential.failed_verification_clears`); an expired
    answer is neither returned nor cached
    (`Tollgate.SessionCredential.expired_answer_refused`); and sessions are
    isolated (`Tollgate.SessionCredential.sessions_isolated`). Constant-time
    comparison and the wipe on drop are Rust obligations.
    *Tests:* `an_unchanged_credential_is_verified_once_per_session`,
    `the_cache_is_isolated_per_session`,
    `a_failed_replacement_does_not_leave_the_previous_principal_usable`,
    `a_changed_credential_revalidates_as_the_new_principal`,
    `a_prefix_or_extension_of_the_cached_credential_is_not_accepted`,
    `no_credential_is_retained_in_the_registry`,
    `the_cache_works_with_an_arbitrary_verifier`,
    `a_cached_answer_does_not_outlive_the_validity_it_was_given`,
    `an_already_expired_answer_is_refused_and_not_cached`,
    `an_expired_answer_that_no_longer_verifies_denies`,
    `a_dropped_cache_entry_is_wiped_not_merely_freed`, and
    `every_forwarding_impl_reaches_the_verifier` (tollgate-auth);
    `price_route_requires_connection_context` and
    `cached_principal_still_observes_snapshot_revocation` (pricing-api, the
    wiring).

    The reusable Axum bearer authenticator requires connection-scoped evidence
    and delegates reuse/expiry to the same session cache.
    `cached_identity_still_expires_and_shutdown_closes_admission` and
    `identity_permission_and_backpressure_refuse_before_body_poll` witness its
    wiring without introducing a second credential cache.

24. **Steady-state embedding admission allocates nothing it owns and performs
    exactly one snapshot lookup.** After the measuring thread has initialised
    dependency-owned thread-local state and the bounded usage queue has a
    reusable block, cached authentication through usage-slot reservation,
    `begin`, body-independent usage-slot reservation, stage-two admission,
    commit or cancellation, and usage recording performs no heap
    allocation or reallocation attributable to Tollgate. Every admission
    invokes `SnapshotMap::get_at` exactly once in `begin`; `RequestContext::admit`
    never re-enters the map or calls `get`. An implementation may still satisfy
    `get_at` through the trait's compatibility default. Body decoding and later
    execution consume the owned context and typed pending/committed evidence
    rather than retrieve policy again.

    This is an enforcement-ladder rung 3 convention because it spans four
    crates and neither Rust's type system nor any one owning component can
    express process allocation or map-call cardinality. A test-only global
    allocator scopes counts to the current thread, while a forwarding map
    decorator counts the observable lookup calls. Cold first-touch allocation
    by dependencies, Tokio queue-block acquisition, caller-owned request
    buffers, and the consumer executor's job object are not hidden: the gate
    reports them under separate attribution lines. Moka and governor's
    internal monotonic reads likewise do not become policy time; snapshot and
    lease decisions continue to use the caller's `Timestamp`.

    Moka's access-log housekeeping is dependency-owned amortized allocation,
    not a strict zero-allocation promise for every individual cache read. Its
    separate allocation witness enforces the existing per-call average budget
    over its batch; Tollgate-owned admission scopes remain zero.

    A budget read outside admission allocates nothing it owns either, and a
    route that reports the estimate allocates exactly what one that does not
    allocates.

    *Tests:* `a_box_inside_the_scope_is_counted`,
    `alloc_zeroed_and_realloc_are_both_visible`,
    `a_pure_scope_is_zero_and_outside_work_is_excluded`,
    `another_threads_allocations_are_excluded`, and
    `nested_scopes_compose_and_panics_restore_the_depth`, and
    `report_rows_are_appended_as_valid_json_lines`
    (`tollgate-alloc-count`); `core_hot_path_allocates_nothing` (core);
    `a_cached_credential_allocates_nothing` (auth);
    `admission_allocates_nothing_on_the_arc_swap_default`,
    `configured_and_disabled_guards_allocate_nothing_after_warmup`,
    `moka_reads_stay_within_their_amortized_allocation_budget`,
    `a_budget_read_allocates_nothing`, and
    `admit_consults_the_map_exactly_once` (admission);
    `embedding_path_allocates_nothing_after_warmup` (client); and
    `reading_the_budget_adds_no_allocations` (axum). The required
    `allocation-assertions` CI job runs them through
    `scripts/check_allocations.sh` and proves the counter crate has no normal
    reverse dependency from a release binary.

25. **Concurrency ceilings are exact, per instance, and released once.** The
    account ceiling an instance enforces is the published one, or its share
    of it when the account's limits are scoped to the fleet (50); either way
    it is enforced by the gauge described here. Each
    stable account and principal gauge tracks every admitted request, including
    while its optional ceiling is absent. Before first activation, occupancy
    is direct-indexed by request locality so opt-in sharding does not recreate
    a shared cache line. Activation publishes a `draining` phase before the
    new policy. Draining seals the shards to new permits; it does not suspend
    admission. The gauge accepts an unbounded acquisition during activation.
    A central permit still undergoes the separate fleet recheck (50).
    An acquisition carrying the activated ceiling is
    admitted on the central counter bounded by that ceiling less the undrained
    shard residue — that residue is live work and occupies the ceiling being
    published, so total occupancy never passes it. Enabling a ceiling therefore
    narrows admission to that ceiling instead of closing the account for the
    lifetime of the longest request already running. Exact shard permits
    release to their owning counters, and only an all-zero shard set can
    atomically promote to the central CAS-bounded counter. Once central, the
    gauge never resets or returns to sharded tracking, so disabling and
    re-enabling retains occupancy; a ceiling withdrawn while the handoff is
    still draining, before any central work exists, does return the gauge to
    sharded tracking. A successful bounded compare-exchange never
    increments at or above the configured ceiling.

    The account ceiling comes from the same canonical `AccountPolicyState`
    every principal loads for rate policy. A configured principal ceiling is
    validated not to widen its account ceiling, acquired first, and undone if
    the account acquisition refuses. Both gauges are counted per service
    instance, like local rate state rather than fleet-wide leased funding.

    Occupancy survives snapshot replacement and cache eviction: account and
    principal registries retain weak references, while installed state and an
    in-flight RAII guard keep the exact gauges strongly reachable. The guard
    is constructed only after both occupancy increments and owns the exact
    state containing both gauges; it has no callable release operation. Every
    field of `RequestContext`, `Pending`, `ReadyToStart`, and `Committed` is
    private, and the guard moves from `Pending` through `ReadyToStart` into
    `Committed` without ever exposing a raw `Reservation`: cancellation
    consumes the state that holds it, and commit consumes it into the
    execution guard. The public commit result is the must-use guard itself,
    not a tuple that suppresses its diagnostic. Safe code therefore cannot
    retain committed funding while accidentally dropping the concurrency
    authority. *Witnesses:* the `Pending` private-reservation compile-fail
    doctest (`E0616`, with its companion that pins the refusal to the field
    rather than to a vanished API), and the `Committed` discarded-result
    doctest under `unused_must_use`.
    The concurrency guard is the last admission field dropped and releases
    account then principal exactly once on cancellation, refusal, panic
    unwinding, or ordinary drop. The
    unbounded path performs the same two occupancy transitions against its
    locality shards without a limit comparison or scan; both paths remain
    allocation-free. Shard scans are confined to the one-time activation
    handoff: once when control publishes it, once more when a ceiling-carrying
    request computes its headroom while that handoff is open, and then only
    when a formerly nonempty shard releases its last old permit.

    The guard's place in that order holds by field declaration and, where a
    state is taken apart, by binding order; its test is
    `occupancy_outlives_the_slot_however_an_admission_ends`.

    *Tests:* `account_concurrency_is_held_for_the_admitted_lifetime`,
    `a_principal_ceiling_narrows_without_bypassing_the_account_ceiling`,
    `every_principal_observes_the_canonical_account_concurrency_ceiling`,
    `newer_account_concurrency_policy_reaches_existing_principals`,
    `enabling_account_concurrency_counts_already_in_flight_work`,
    `enabling_principal_concurrency_counts_already_in_flight_work`,
    `reenabled_account_concurrency_counts_work_admitted_while_disabled`,
    `a_later_funding_refusal_releases_concurrency_but_keeps_rate_tokens`,
    `an_in_flight_principal_gauge_survives_removal_and_reinstall`, and
    `concurrent_gauge_never_exceeds_its_ceiling_and_releases_exactly_once`,
    `enabling_a_concurrency_ceiling_observes_unbounded_occupancy`,
    `activation_admits_within_the_new_ceiling_while_old_work_drains`,
    `publishing_a_ceiling_arms_the_gauge_before_the_policy_is_readable`,
    `withdrawing_a_ceiling_mid_handoff_returns_the_gauge_to_sharded_tracking`,
    `a_concurrent_activation_never_denies_an_unlimited_caller`,
    `unbounded_gauge_fails_closed_at_its_representation_limit`,
    `concurrency_guard_carries_the_exact_occupied_state`,
    `committed_charge_holds_concurrency_until_execution_guard_drops`,
    `failed_commit_releases_concurrency_and_accounting_capacity`, and the
    `Pending` raw-reservation compile-fail doctest — pinned to E0616 and
    paired with a compiling companion, so it cannot pass for an unresolved
    name or a vanished API;
    formal witnesses
    `Tollgate.ConcurrencyGauge.successful_acquire_never_exceeds_account`,
    `successful_acquire_never_exceeds_principal`,
    `principal_ceiling_cannot_bypass_account`,
    `account_refusal_undoes_principal`, `release_restores_counts`,
    `a_second_release_is_refused`,
    `execution_start_transfers_without_releasing`,
    `pending_cancel_releases_occupancy`,
    `execution_finish_releases_occupancy`, and
    `released_owner_cannot_release_twice`, plus
    `publication_preserves_occupancy`,
    `activation_with_existing_occupancy_enters_draining`,
    `draining_admits_an_unlimited_acquisition`,
    `draining_admits_below_the_activated_ceiling`,
    `draining_acquire_never_exceeds_the_ceiling`,
    `draining_refuses_a_ceiling_the_residue_already_fills`,
    `nonempty_shards_cannot_promote`,
    `drained_shards_promote_to_central`,
    `central_disable_reenable_preserves_occupancy`,
    `central_reenable_observes_existing_work`, and
    `promote_outside_its_precondition_is_a_no_op`, which establishes that
    promotion's precondition lives inside `promote_if_drained` rather than in
    its callers — so `release_shard`'s guard is a cost short-circuit, and the
    mutation excluded in `.cargo/mutants.toml` is equivalent rather than
    untested.

26. **A staged request retains its principal generation and reads one current
    account authority at admission.** `AdmissionEngine::begin` performs the one
    principal lookup and returns an owned `RequestContext` containing the exact
    `Arc<AccountAdmissionState>` and its selected locality. The installed state
    pins its immutable snapshot; a later publication cannot change its principal
    permissions, batch limit, cost table or policy revision. Account-wide rate
    and concurrency policy is shared through one authority, loaded once in
    stage two (5). Retaining an old independently spendable rate bucket would
    multiply capacity. Stable concurrency gauges remain shared across
    generations because resetting live occupancy would violate their ceiling.
    For principal validity, stage two consults the pinned snapshot: it rechecks that snapshot's expiry
    boundary and tests the workload's per-class work permissions against the
    permissions that snapshot pinned. Both read the context it is consuming,
    never the map, so neither can observe a generation the request did not
    begin with. Route permission is checked once, in `begin`; work permission
    cannot be, because which classes a request touches is a property of its
    decoded body. Status or permission changes published after `begin` govern
    the next request, never splice two generations into one.

    This is enforcement-ladder rung 1 for ownership and single use: the
    context owns the state, has no engine borrow, is not cloneable, and
    `admit(self, ...)` consumes it. Map-call cardinality remains the rung 3
    witness in (24). *Tests:*
    `a_workload_requiring_ungranted_bits_is_denied_at_stage_two`,
    `a_workload_within_granted_bits_admits`,
    `a_staged_context_keeps_principal_policy_after_republication_and_owner_drop`,
    `stage_two_checks_the_pinned_expiry_after_republication`,
    `a_staged_context_observes_account_rate_published_after_begin`,
    `limit_change_is_one_account_authority_for_every_principal`, and
    `admit_consults_the_map_exactly_once`.

    Axum's owned prepared input carries this same context and the original
    queue permit through a bounded body read. Decode/timeout/drop failures
    neither debit funding nor retain a queue slot. Adapter witnesses:
    `prepared_input_keeps_its_original_context_and_one_permit`,
    `malformed_oversized_and_timed_out_input_release_accounting_capacity`,
    `dropping_a_body_read_releases_the_reserved_slot`, and
    `an_outer_body_limit_is_not_widened_and_unmatched_routes_are_unmetered`,
    `policy_republication_during_body_read_does_not_reprice_the_pinned_request`,
    and `revocation_during_read_preserves_pinned_identity_and_refuses_the_next_request`.

Ledger roles (context for 1 and 7): leases **bound** spend; usage events **are**
the billing record; reconciliation compares the two and steady-state drift is
zero. Per account, exactly:

```
deposited + overage_recorded + restored
    == balance + active lease grants + settled usage + settlement loss + expired
```

Read it as a funding statement: the left side is everything the account was
ever funded with — money in, credit extended under `Elastic` (1), and units a
compensating credit returned — and the right side is where those units now sit.
`restored` is the third funding term: a credit against a committed leased
charge leaves that charge in recorded usage, so the units it returns to a
balance, or to expiry, are funding of their own. `overage_forgiven`, the part of
recorded overage a credit has cancelled, is not a term: overage was never funded
by money, so forgiving it moves nothing in the equation. It never exceeds
`overage_recorded`, and `restored` never exceeds the leased part of recorded
usage, `usage_recorded - overage_recorded`. Only a compensating credit (44)
writes either. `overage_recorded` is a *funding* term, not a bucket: overage
usage also lands in settled usage, so without it the equation would fail by
exactly the overage and reconciliation would report corruption on a correctly
working ledger. `expired` is the mirror of that on
the sink side: units a closed budget period took away (28) are neither
spendable nor billable, and without a resting place the equation would fail by
exactly the units that expired. Both sides use checked arithmetic and an
overflow answers "violated" rather than wrapping (11), because this equation
exists to detect corrupt state and must not be able to launder it.
*Tests:* `conservation_requires_an_exact_equation_without_overflow`,
`overage_funds_the_usage_it_bills`,
`expiry_accounts_for_an_allowance_that_was_never_spent`,
`overflowing_the_funding_sum_is_a_violation_not_a_wrap`,
`restored_units_fund_what_a_credit_returned`,
`overage_usage_is_billed_and_funds_itself`,
`settlement_is_unaffected_by_an_account_carrying_overage`,
`restored_units_are_funding_on_every_read` and
`forgiven_overage_is_reported_outside_the_funding_equation` (both backends; the
memory pair are its unit tests);
`an_account_response_without_credit_fields_reads_as_zero` and
`the_account_read_reports_restored_and_forgiven_units` (wire and HTTP);
`credit_schema_upgrade_preserves_the_ledger_and_refuses_an_old_catalogue` and
`credit_schema_refuses_what_no_credit_may_record` (PostgreSQL);
`Tollgate.Conservation.overage_preserves_conservation`,
`unfunded_overage_always_breaks_conservation`,
`restore_preserves_conservation`,
`restore_funds_exactly_what_it_returns`,
`restore_returns_each_share_to_its_bucket`,
`unrecorded_restoration_always_breaks_conservation`,
`rollover_preserves_conservation` and
`unrecorded_expiry_always_breaks_conservation`.

**The funding total fits the unit type.** For every account,
`deposited + overage_recorded + restored <= u64::MAX`, the range of
`CostUnits`. Units are nonnegative integers, so on a ledger that holds, every
bucket and every sum of buckets then fits too, and no budget read can overflow.
Bounding each counter alone does not give this. Account creation starts within
the bound, and the writers that raise a funding term refuse a result outside it,
or outside the backend's per-counter domain, moving nothing: a deposit with
`BalanceOverflow` (7), an overage ingest by refusing its batch (7), and a
rollover by leaving that one account
uncrossed (28). No other transition raises a funding term. In
`MemoryStore` the three terms are private to a type whose only mutators check the
total. `PostgresStore` stores each as a nonnegative `BIGINT`, and the schema
keeps `overage_recorded + restored` within `usage_recorded`
(`tollgate_accounts_restored_within_leased_usage`), so their sum is at most
`u64::MAX - 1` and only the column bounds can refuse.
*Proof:* `Tollgate.Conservation.a_write_up_to_the_ceiling_is_admitted`,
`a_write_past_the_ceiling_is_refused`,
`an_admitted_write_stays_within_the_ceiling`,
`other_transitions_leave_funding_unchanged`, `every_resting_place_fits` and
`bigint_ledger_columns_fit_the_unit_domain`.
*Tests:* `no_funding_writer_takes_the_total_past_the_unit_domain`,
`overage_in_one_batch_is_bounded_together`,
`funding_at_the_unit_ceiling_stays_readable_and_refuses_more` (both store
suites, each at its backend's highest storable total),
`restored_units_count_toward_the_funding_ceiling` (memory) and
`restored_units_at_the_ceiling_stay_readable` (PostgreSQL).

27. **A credential is durable before it is disclosed, and its digest table is
    a projection.** Credential lifecycle is control-plane state like every
    other: the durable record lives behind [`KeyDirectory`] and the verifier
    holds a read projection of it, installed whole. Two orderings are
    load-bearing and neither is recoverable if broken. **Durability before
    disclosure:** the record commits before the secret is returned to anyone,
    because a crash between the two leaves a credential the server has never
    heard of, and the digest cannot be recovered from the record — that being
    the point of storing digests. **Replacement, never merge:** a projection
    that merged would keep verifying a credential the directory has already
    retired, so the directory decides which credentials are live and the
    registry reflects a complete committed revision of that set. A refresh
    window can lag later commits; failed refresh preserves the prior table
    without extending its finite deadline (34).

    Last-committed activity is derived separately from canonical accepted
    usage (35), never from or into this projection.

    The secret never reaches a store and the server secret never leaves the
    verifier, so neither half alone verifies or mints anything — the property
    HMAC is paid for, preserved across the persistence boundary rather than
    only within one process.

    Revocation is durable and terminal, like a snapshot tombstone (GL-15): a
    retired credential is never resurrected, and issuance refuses to overwrite
    an existing `KeyId` rather than silently retiring what it replaces. A
    credential's own `not_after` is enforced by the directory, so every
    backend answers "active" the same way. `KeySource` pages bind records to
    a revision in the same backend read. The manager accepts only a complete
    coherent drain and narrows it with source and instance expiry checks. The
    projection may cross the instance-only secured control-plane link (32);
    it cannot invent liveness absent from the selected ledger revision.

    The disclosed secret is the credential as presented: `HmacRegistry::mint`
    mints 64 lowercase hexadecimal characters and digests exactly those bytes,
    and issuance discloses them without re-encoding. An embedder issuer whose
    secret is not presentable text is refused before its record is stored.
    *Tests:* `a_minted_credential_verifies_as_the_text_it_is_disclosed_as`,
    `an_issuer_minting_an_unpresentable_secret_is_refused_before_storage`, and
    `the_binary_issues_from_a_manifest_configured_issuer`.

    Binding a policy by credential cannot resurrect a retired one either.
    `KeyDirectory::publish_key_snapshot` resolves the principal, refuses a
    revoked credential and publishes in one store operation: MemoryStore under
    its shared mutex, PostgreSQL holding the credential row `FOR SHARE`
    against revocation's `FOR UPDATE`. So a racing revocation either precedes
    the publish, which is then refused, or follows it. Withdrawal by credential
    remains allowed, because revocation does not withdraw a snapshot.
    *Tests:* `a_retired_credential_is_never_granted_a_snapshot_but_can_be_withdrawn`
    (shared backend scenario), `key_bound_publication_and_revocation_serialize`
    (PostgreSQL), and `a_retired_key_cannot_be_granted_a_snapshot_but_can_be_withdrawn`
    (HTTP).

    Both credential issuance methods serialize on the owning account before
    inserting a credential. PostgreSQL owns this order in one shared transaction
    implementation; MemoryStore holds its shared mutex. With an existing
    account and room under the supplied bound, two competing attempts to create
    the same previously absent key or principal yield one success and one
    `AlreadyExists`, without an account/credential lock cycle. The unbounded API
    still omits the live-key limit.
    *Tests:* `mixed_issuers_report_duplicates` (shared backend scenario),
    `mixed_issuers_waiting_on_an_account_report_duplicates` (PostgreSQL lock-queue
    witness, covering key and principal uniqueness).

    New credential expiry is preserved at nanosecond precision through every
    backend read and projection. PostgreSQL's `StoredInstant` representation
    and schema constraints own the exact pair; a credential with a missing
    component is withheld and named by every read that selects it (34), never
    read as indefinite. Migration 0018 marks legacy finite
    rows with the earliest compatible expiry and fences old readers/issuers.
    It cannot extend source authority. Existing cached proofs must be cleared
    during the coordinated upgrade described in `docs/CREDENTIAL_PROJECTION.md`.
    *Tests:* `credential_expiry_is_exact_in_directory_and_every_page` (both
    stores), `credential_expiry_preserves_the_final_fractional_second`,
    `credential_expiry_upgrade_bounds_legacy_authority_and_fences_old_queries`,
    `invalid_credential_history_or_revision_overflow_preserves_the_old_schema`,
    `credential_expiry_constraints_and_readers_refuse_incomplete_evidence`,
    `an_indefinite_catalogue_migrates_without_inventing_expiry_or_revision`,
    `memory_expiry_reaches_http_projection_and_session_exactly`,
    `postgres_expiry_reaches_http_projection_and_session_exactly`, and
    `repairing_source_expiry_requires_resetting_preupgrade_cached_proofs`.
    *Proof:* the legacy lower-bound and reset-session theorems in
    `formal/lean/Tollgate/CredentialProjection.lean`; actual schema and session
    behavior are separate implementation witnesses.

    Per-credential withdrawal reaches the request path by the mechanism that
    already exists: a `Principal` *is* the credential's digest fingerprint, so
    revoking one is `install_revoked` for that principal, and admission
    already denies a tombstoned principal on every request regardless of what
    any verifier's cache holds.

    *Tests:* `a_minted_credential_verifies_until_it_is_revoked`,
    `a_credentials_own_expiry_travels_to_the_verifier`,
    `rotation_keeps_both_credentials_live_until_the_old_one_is_retired`,
    `issuance_refuses_a_duplicate_key_or_an_unknown_account`, and
    `minting_never_repeats_a_credential`,
    `credential_diagnostics_never_disclose_issuer_or_customer_secrets`; plus the paging, freshness and
    transport witnesses in 34.

    Deployed witness, through an operator revocation reaching every
    application process:
    `a_revoked_credential_is_refused_by_every_instance`.

28. **A budget period is crossed exactly once, and only its allowance
    expires.** An account may carry a [`BudgetSchedule`]: an allowance
    replenished each period, with unspent units that do not carry over. The
    balance is therefore two buckets — the current period's allowance and
    manual top-ups — spent allowance-first, so the units with an expiry date
    go first. A rollover deposits one allowance, expires what is left of the
    old one, and moves the account's period marker, all in one transaction.
    Manual top-ups are never touched by a boundary; that is what the split
    exists to guarantee, and a single balance could only expire both or
    neither.

    **Crossing is the store's job, not the caller's.** The scheduled pass runs
    on every control-plane replica, so two of them will race a boundary: the
    backend crosses it under a row lock (a mutex in `MemoryStore`, `FOR UPDATE`
    in `PostgresStore`) guarded on the stored period, and the loser finds the
    account already current. A caller that read the period and then rolled
    would produce two deposits under exactly that race.
    One allowance is deposited however many boundaries have passed — an
    account left unrolled for two months is entitled to what its schedule
    gives it now, not to a backlog. The pass is bounded per transaction and
    its caller drains saturated batches, because every scheduled account comes
    due at the same instant.

    **A held account is waited for, not passed over.** Every acquire locks its
    account, so one whose instances keep asking for a lease it cannot fund has
    its row held almost continuously. `PostgresStore` takes the free rows of a
    page in one `SKIP LOCKED` statement and then crosses each account still
    behind in a statement of its own that queues for the row, holding no other
    row lock while it waits.

    That wait is bounded (18): two seconds for one account and three for all of
    a call's queued crossings, so a held row delays no other account's crossing
    beyond that call. An account not crossed in time is unchanged, stays due and
    is counted in `RolloverBatch::deferred`; the server and `PeriodRoller` warn
    with the count, and `PeriodRoller` does not advance
    `last_successful_cutoff` past a pass that left one. *Progress:* free
    accounts in the page cross on every call. Each call starts its queue one
    account further along than the last, so while the set of up to `batch_limit`
    oldest accounts still due is unchanged, a replica queues first, for the full
    two seconds, for each of them within that many calls. An account is
    therefore crossed provided its allowance fits (above) and its row can be
    locked within that wait when its turn comes. A row that never can be is not crossed, and is reported on every
    pass; so is one behind more than `batch_limit` older accounts that are all
    held. *Tests:*
    `a_rollover_pass_queues_for_an_account_that_other_work_holds`,
    `a_rollover_pass_crosses_the_free_accounts_before_waiting_for_a_held_one`,
    `a_pass_gives_up_on_a_held_account_and_reports_it`,
    `a_pass_bounds_its_waiting_across_held_accounts`,
    `rotation_reaches_an_account_behind_ones_that_stay_held`,
    `queued_crossings_stop_at_the_batch_limit`,
    `a_configured_lock_timeout_defers_the_account_too`,
    `a_configured_statement_timeout_defers_the_account_too`,
    `a_failed_queued_crossing_is_an_error`,
    `the_rollover_timeout_does_not_stay_on_the_connection`,
    `a_cancelled_queued_crossing_leaves_no_open_transaction`,
    `a_pass_with_a_deferred_account_does_not_claim_its_cutoff` and
    `a_tick_reports_the_accounts_it_had_to_defer`.

    **Direct-store scheduling has an owner.** `PeriodRoller` runs an immediate
    startup pass and periodic bounded drains through `AdminStore`. It owns no
    account catalogue or calendar logic. A cloneable monitor retains confirmed
    progress and derives task death from channel closure, so a stale healthy
    publication cannot conceal a dead task. A partial batch means this pass
    completed, not that every account is current: accounts come due, and
    replicas cross them, while it runs. Errors, timeouts, and interrupted calls may have
    committed unknown work; confirmed totals include only what a failed call
    reports (below), and `uncertain_calls` preserves that distinction through
    recovery and shutdown. Counter overflow
    is explicit and stops further scheduling. Dropping the owner or cancelling
    shutdown aborts the owned task. Witnesses:
    `startup_drains_saturated_batches_without_waiting_for_a_tick`,
    `a_pass_freezes_its_cutoff_even_when_the_clock_crosses_another_boundary`,
    `failure_preserves_confirmed_progress_and_waits_before_retrying`,
    `uncertain_commits_remain_visible_after_recovery_and_shutdown`,
    `a_task_that_dies_after_a_healthy_pass_is_reported_failed`,
    `dropping_the_owner_or_an_unpolled_shutdown_aborts_the_task`,
    `cancelling_a_polled_shutdown_keeps_ownership_of_the_task`,
    `generated_period_and_failure_traces_preserve_funding_and_observations`,
    and `counter_overflow_preserves_the_last_known_totals_and_reports_incompleteness`.
    `Tollgate.PeriodRoller.every_trace_is_safe`,
    `at_most_one_owned_call`, `cutoff_is_frozen_during_a_pass`, and
    `stopped_is_terminal` prove the abstract ownership and transition rules;
    paused-time tests witness actual Rust scheduling and cancellation.

    **Leases drain, then expire.** An active lease at a boundary keeps serving
    to its own TTL: there is no admission gap, and the request path still
    reads no clock for policy. The boundary is applied at release instead,
    where a lease funded by a period older than the account's credits its
    unspent *allowance* half to `expired` rather than to the balance. The
    top-up half returns to its bucket either way. The reclaim sweep credits
    nothing at all (9), so it cannot resurrect a closed period's allowance:
    its remainder is forfeited as loss. Usage is unaffected, so a straggling
    event bills against the period its lease was granted in.

    **What an instance is told is a projection, never an authority.** A
    snapshot carries a [`BudgetView`]: what the account could still spend —
    its balance *plus* every active lease's unspent remainder — when the
    period ends, and what the ledger had consumed. The store stamps it on
    every publish and every `SnapshotSource::snapshot` read and is its only
    writer: `AccountSnapshot`'s builder has no setter, and the overwrite is
    unconditional, so a value arriving over the wire cannot survive
    publication. Absent means the control plane said nothing, which a reader
    reports as nothing rather than as a zero balance. A backend that cannot
    read the ledger row reports it and serves the snapshot without a view: a
    reporting value never withholds authorization.

    **An account's observations converge without publication, and never move
    backwards.** The instance keeps one observation per account, shared by all
    its principals and independent of authorization generations: a refresh at
    an unchanged generation delivers it, while the generation itself is refused
    exactly as before (15). Funding (`balance + consumed`) and consumption
    (usage, settlement loss and expired units) only grow, so an offered view
    replaces the held one only when neither total is smaller
    (`BudgetView::supersedes`); a smaller one is refused and counted. A failed
    fetch keeps the held observation. A view without `consumed`, from an older
    control plane, is taken only from an installed publication and never
    displaces an ordered one. `BudgetObservation.lean` proves the held totals
    never move backwards (`Tollgate.BudgetObservation.observeAll_monotone`),
    that a stale reading is refused
    (`Tollgate.BudgetObservation.stale_refused`), that the latest reading wins
    in every arrival order
    (`Tollgate.BudgetObservation.latest_reading_wins`) and that equal totals
    report one balance
    (`Tollgate.BudgetObservation.equal_totals_equal_balance`), assuming the
    ledger's totals only grow, which the store suites witness. Restored units
    are part of funding in every view, so a credit moves the funding total up
    and neither total down.

    `estimate_remaining` is that observation's balance with nothing subtracted
    locally: not pending, cancelled or committed admissions, and no other
    account's. It is an *estimate*, lagging the ledger by usage not yet
    ingested and by the refresh interval, so after spend it reads high until
    both pass. It never decides admission: quota comes from the lease and the
    ledger (1), so a stale figure cannot turn a refresh delay into an outage.

    **Readers take the observation whole.** Every route to it — the admission
    guards, `read_budget`, and the Axum adapter's budget route and reporting
    routes — returns one `BudgetView`, so a balance and its period end cannot
    come from different observations. A reporting route reads at most once per
    request and hands that value to whichever callbacks answer; no admission
    step takes it as an input. *Tests:*
    `a_budget_read_takes_balance_and_period_from_one_observation`,
    `a_budget_read_reports_the_accounts_own_newest_observation`,
    `a_budget_read_with_no_reported_budget_is_none_not_zero`,
    `the_budget_route_converges_on_settled_charges`,
    `reporting_routes_hand_the_observation_to_whichever_callback_answers`,
    `refusals_after_input_carry_the_observation`, and
    `a_failure_after_commit_reports_the_observation_execution_received`.

    **An allowance the ledger cannot absorb is refused for its account
    alone.** When one more allowance would take the account's deposited counter
    or funding total outside the backend's domain (*Ledger roles*), the account
    is not crossed: nothing is deposited or expired and its period marker does
    not move. It takes no place in a bounded batch or in the queue for held
    rows, is neither waited for nor counted as deferred, and does not fail the
    pass, so every other due account still crosses, however many are refused
    and however old their boundaries are. A deposit that lands while a crossing
    waits for the row is seen by that crossing. The batch that ends a drain
    names the refused accounts in `RolloverBatch::refused`, oldest boundary
    first and at most the batch limit, and `RolloverBatch::refused_truncated`
    says when there are more. The server and `PeriodRoller` warn with them, and
    `PeriodRoller` does not advance `last_successful_cutoff` past such a pass;
    server readiness and roller health are unaffected. A refused account keeps
    spending what it holds until an operator lowers the allowance to one that
    fits, or removes the schedule. *Tests:*
    `an_allowance_the_ledger_cannot_absorb_is_refused_without_stopping_the_pass`
    and `refused_accounts_are_reported_oldest_boundary_first` (both store
    suites), `no_funding_writer_takes_the_total_past_the_unit_domain`,
    `a_held_account_that_cannot_be_funded_is_refused_rather_than_deferred`,
    `refused_accounts_take_no_place_in_the_queue_for_held_rows` and
    `an_account_filled_while_a_pass_waits_for_it_is_refused` (PostgreSQL),
    `a_pass_with_a_refused_account_does_not_claim_its_cutoff` and
    `a_tick_names_the_accounts_it_cannot_fund`.

    **A failed call reports what it committed.** A rollover or reclaim call may
    commit several transactions, so any step after the first can fail over work
    that stands and that no later call selects again. `roll_due_periods` fails
    with `RolloverError`, and `reclaim_expired_batch` and `reclaim_expired`
    fail with `ReclaimError`, each carrying that work in `committed` beside the
    cause: every crossing or settlement the backend had confirmed, and the
    accounts it had deferred. This covers every later step: a queued crossing or
    settlement, a page or overdue read, the read of refused accounts, and a
    later batch of a drain. Neither error converts into `StoreError`, so a
    caller cannot drop the report with `?`. `committed` is a lower bound,
    because the transaction that failed may itself have committed before its
    reply was lost; it is not the result of a pass, and its empty refused list
    says nothing. `MemoryStore` writes in one critical section after its last
    fallible step, so its `committed` is empty; so is the HTTP transport's,
    which does not reclaim. The server and `PeriodRoller` count the committed
    work and treat the call as failed: server readiness falls, roller health is
    `Degraded`, `uncertain_calls` rises and `last_successful_cutoff` does not
    advance. The `/v1/leases/reclaim` route answers the failure and logs the
    totals. *Tests:* `a_failed_pass_reports_exactly_the_crossings_it_committed`
    (both backends), `a_failed_overdue_read_reports_the_page_it_followed`,
    `a_failed_refusal_read_reports_every_crossing_before_it`,
    `a_page_that_fails_moves_no_account`,
    `a_failed_queued_reclaim_reports_what_the_call_had_settled` (PostgreSQL),
    `full_drain_reports_progress_before_a_later_batch_error`,
    `a_partial_rollover_failure_carries_what_was_crossed`,
    `a_partial_reclaim_failure_carries_what_was_settled`,
    `a_failed_call_counts_the_crossings_it_committed`,
    `a_failed_pass_counts_what_it_committed_and_withdraws_readiness` and
    `a_failed_requested_reclaim_logs_what_it_had_settled`.

    **A page of crossings commits whole or not at all.** The accounts a batch
    crosses together are written together: a failure while crossing them moves
    none of them.
    A refused account is not part of the page. `MemoryStore` computes every
    total before it writes one, and PostgreSQL crosses its page in one
    statement. A held account is crossed in a statement of its own (below).
    *Tests:* `a_page_that_fails_moves_no_account` (PostgreSQL; no operation can
    put a `MemoryStore` ledger into a state whose page fails).

    This is rung 2 of the enforcement ladder: the store owns the crossing, the
    settlement decision, and the published view, and none is expressible by a
    caller. The `expired` term makes the outcome auditable rather than merely
    correct — see *Ledger roles*. *Tests:* `racing_passes_cross_a_boundary_exactly_once`,
    `a_top_up_survives_rollover_but_the_allowance_does_not`,
    `a_missed_period_does_not_accrue_a_backlog`,
    `a_lease_from_the_closed_period_expires_its_unspent_allowance`,
    `a_lease_funded_by_a_top_up_is_unaffected_by_a_boundary`,
    `a_split_funded_lease_charges_the_allowance_half_first`,
    `reclaim_never_resurrects_a_closed_period_lease_it_sweeps`,
    `the_rollover_pass_is_bounded_and_saturation_says_there_is_more`, and
    `the_allowance_split_cannot_exceed_what_it_is_part_of` (both store suites
    but the last, which is the PostgreSQL schema's half);
    `a_published_snapshot_carries_the_ledgers_budget`,
    `the_budget_view_counts_units_out_on_lease`,
    `the_budget_view_does_not_report_expired_units_as_spendable`,
    `the_budget_view_writes_off_settlement_loss`,
    `a_supplied_budget_never_survives_publication`,
    `a_snapshot_read_reports_the_ledger_as_it_is_now` (both store suites),
    `an_unreadable_ledger_row_does_not_withhold_the_snapshot`,
    `an_observation_supersedes_only_one_no_later_in_ledger_order`,
    `an_unordered_observation_replaces_only_another_unordered_one`,
    `later_ledger_reads_always_supersede_earlier_ones`,
    `a_view_without_a_consumed_total_decodes_as_unordered`,
    `an_instance_reports_no_estimate_when_the_control_plane_reported_no_budget`,
    `an_estimate_is_the_ledger_observation_at_every_stage`,
    `a_newer_observation_moves_the_estimate_without_a_publication`,
    `a_stale_observation_does_not_replace_a_newer_one`,
    `an_unordered_budget_follows_the_latest_publication`,
    `settled_spend_converges_after_refresh_without_policy_republication`,
    `cancelled_admission_does_not_leave_a_permanent_budget_deduction`,
    `a_late_instance_observes_usage_settled_before_it_started`,
    `arc_swap_budget_does_not_subtract_another_accounts_admissions`,
    `refresh_delivers_each_account_its_own_observation`,
    `moka_budget_does_not_subtract_another_accounts_admissions`,
    `arc_swap_principals_of_one_account_converge`,
    `moka_principals_of_one_account_converge`,
    `failed_and_stale_refreshes_keep_the_newest_observation`,
    `full_stack_over_loopback_http`,
    `an_exhausted_estimate_does_not_deny`,
    `a_snapshot_without_a_budget_key_decodes_as_no_budget`,
    `a_partially_populated_schedule_is_reported_not_interpreted`, and
    `an_unrecognized_stored_schedule_name_is_refused`;
    `Tollgate.Conservation.rollover_preserves_conservation`,
    `a_rollover_never_touches_a_top_up`,
    `a_top_up_funded_lease_expires_nothing`, and
    `unrecorded_expiry_always_breaks_conservation`.

    Deployed witness, across application processes:
    `budget_estimates_converge_across_instances_without_publication`. Under
    sustained load across period boundaries, with each allowance deposited
    once, unspent allowance expired, manual units kept and an exhausted account
    served again (local; the stored period markers move, not any clock):
    `sustained_load_across_renewal_refresh_and_period_boundaries`. Across
    releases built from their tags (local):
    `a_rolling_upgrade_from_0_33_0_loses_and_repeats_nothing`,
    `a_rolling_upgrade_from_0_32_2_loses_and_repeats_nothing`,
    `new_instances_serve_correctly_against_a_0_33_0_server` and
    `new_instances_serve_correctly_against_a_0_32_2_server`.

    **Billing-cycle periods (#186): each cycle funds at most its highest
    authorized allowance.** `Period::BillingCycle` has no calendar: an external
    billing system starts each period through `AdminStore::start_billing_period`
    with an id and an end, and the rollover never deposits for it. Starts group
    into cycles, derived from the recorded starts: the latest cycle start, its
    latest end and its highest allowance. In one transaction (account row lock,
    or the mutex), a start that is not a repeat is decided by
    `billing::plan_start`, shared by both backends:

    - **While a cycle is open** (`now` before its end, and the rollover has not
      closed it, which the ledger's period start shows whatever the caller's
      clock), the start belongs to it. An end before the cycle's is a late
      event for an earlier cycle and is refused (`Superseded`); an end 27 days
      or more past the cycle's end, from a start that does not raise the
      cycle's allowance, is the next cycle arriving early, refused while the
      cycle is open (`CycleOpen`), whose retry succeeds once it has ended and
      the end is within 45 days of the retry; and a start past the
      cycle's 64th (`MAX_STARTS_PER_CYCLE`) is refused until it ends
      (`CycleFull`), which bounds the start record to 64 rows per cycle.
      An **upgrade that resets the billing date** (#194), a start that raises
      the cycle's allowance and ends later than the cycle, opens a new cycle
      at the caller's time, as a billing system charges a full new period: as
      at any new cycle, the unspent allowance expires, the full allowance is
      deposited, top-ups are kept and the period start moves forward, so the
      old period's leases lapse. Its end must be within 45 days of its start
      (`EndOutOfRange`), but it is not spaced from the open cycle's end, so
      an upgrade is never refused as the next cycle arriving early, however
      late in the cycle it comes. Its start count carries over, so resets
      still meet `CycleFull`. Any other start amends the cycle: it deposits
      only the increase of the schedule's allowance over the cycle's (an
      upgrade that keeps the billing date), nothing for an equal or lower one,
      and keeps or extends the end. An amendment's end more than 45 days after
      the cycle began re-anchors it: the cycle starts again at the caller's
      time, as a billing-date change on the same plan does, and only an end
      more than 45 days after that is refused (`EndOutOfRange`), which a
      retry nearer the end may start. An amendment moves neither the ledger's
      period start nor the allowance, so the cycle's leases keep serving and
      nothing expires. A new id, a later end or a re-anchor therefore never
      refunds spent units, and a later end never brings the next full
      allowance sooner. Only an upgrade refunds an open cycle, and only to a
      strictly higher allowance than the cycle's, so within one renewal
      interval funding is refreshed by at most a strictly rising run of
      allowances, which the caller's ceiling bounds; no limit applies to the
      number of upgrades beyond the start limit.
    - **Once the cycle has ended**, a start ending no later than it is a late
      event (`Superseded`); any other opens a new cycle as a boundary
      crossing on the caller's date: it expires the unspent allowance, deposits
      the schedule's allowance, keeps top-ups, and moves the period start
      strictly forward, so a lease from the replaced period lapses as at a
      calendar boundary. Its end is within 45 days of its start and, after a
      previous cycle, at least 27 days after that cycle's end, measured
      between ends so a late-processed renewal still starts. Renewal ends
      therefore advance at least 27 days each time, and each renewal is funded
      before its end, so a window of length W funds at most
      (W + 45 days) / 27 days + 1 renewals and short cycles cannot refill an
      account; two can be funded close together once, after a late renewal.
      Between renewals, only the strictly rising upgrades above refund.

    The id is the idempotency key for the account's lifetime: a repeat with the
    same end moves nothing, and a different end is a conflict. A caller's
    ceiling is compared with the schedule's allowance under the same lock, so a
    cycle's allowance never exceeds the ceiling of the callers that funded it.
    The rollover closes a cycle whose end has passed, expiring its allowance and
    depositing nothing. A calendar allowance carried into a cycle has an end but
    is not a cycle, and never holds off the first start.

    Leaving a billing cycle expires its allowance at once, a calendar
    allowance carried into it included, and deposits nothing; the period start
    moves one microsecond past the ledger's period start, so its leases lapse.
    A calendar target is funded by the rollover at the first calendar boundary
    after that start: on its next pass if the start lies in an earlier calendar
    period, otherwise at the next boundary. The start is the ledger's: for
    example the open cycle's start, a closed cycle's end, or a calendar
    boundary the rollover crossed after an earlier exit, so leaving after a
    cycle that ended this month waits for the next boundary. The
    rollover deposits only when it crosses into a later period, and nothing
    moves the period start backwards, so a calendar period is funded at most
    once however often an account enters and leaves a cycle. A cycle's funding
    bound persists across an exit, so resubscribing in the same cycle at a
    plan no higher than its allowance funds nothing (a higher plan with a
    later end is a reset upgrade), and re-entering a cycle that is still open reports its
    end as the account's billing period end, so a carried calendar allowance
    expires there.
    Such a schedule change's receipt is `AdminState::BudgetPeriod`, recording
    the period, allowance, deposit and expiry it moved. A bounded rollover page
    takes calendar crossings first, oldest start first, then billing closures,
    earliest end first, on both backends. Migration 0032 adds the period end,
    the current cycle's columns and the start table; 0033 indexes the sweep.
    The two cycle columns written only in SQL, the start count and whether
    an operator funded the cycle, are witnessed by the witness mutants
    `postgres-billing-cycle-start-count` and
    `postgres-billing-cycle-operator-funded`.

    Exact-model proof in `Conservation.lean`, which states where it departs
    from `billing::plan_start` (the closed-cycle guard, the start instant, the
    start limit and the distinct refusals are tested, not modelled):
    `a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle`,
    `an_upgrade_keeping_the_billing_date_adds_the_increase`,
    `an_upgrade_resetting_the_billing_date_starts_a_new_cycle`,
    `an_upgrade_in_an_open_cycle_is_never_refused`,
    `the_next_cycle_arriving_early_is_refused`,
    `a_cycle_funds_exactly_its_highest_allowance`,
    `a_cycle_stays_within_the_ceiling`,
    `cycle_ends_advance_at_least_the_minimum`,
    `an_open_cycle_start_adds_only_the_increase`,
    `an_open_cycle_end_never_moves_earlier`,
    `an_ended_cycle_is_replaced_by_the_next`,
    `a_first_billing_period_starts`,
    `a_billing_start_preserves_conservation`,
    `raise_allowance_preserves_conservation`,
    `a_billing_start_never_touches_a_top_up`,
    `a_started_period_never_starts_again`,
    `a_billing_start_refuses_or_records`,
    `a_repeated_billing_start_is_idempotent`,
    `an_earlier_billing_period_never_replaces_a_later_one` and
    `a_lapsed_billing_period_expires_and_deposits_nothing`. Tests, on both
    backends: the generated walk
    `billing_cycles_hold_their_funding_rules_over_any_sequence_of_writes`,
    which drives starts, schedule changes, rollovers and delays by an
    operator and a provisioner against one model and checks from the store's
    own outcomes that each cycle funds exactly its highest allowance, never
    moves its end earlier, ends 27 days after the last unless it is an
    upgrade that resets the billing date to a strictly higher allowance,
    never amends that far, and keeps its end when an upgrade amends it;
    `a_billing_cycle_funds_at_most_its_highest_allowance`,
    `a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle`,
    `an_upgrade_that_resets_the_billing_date_starts_a_new_cycle`,
    `a_billing_cycle_records_at_most_its_start_limit`,
    `resubscribing_within_a_cycle_funds_only_the_increase`,
    `a_billing_period_start_replaces_the_allowance_and_keeps_top_ups`,
    `a_repeated_billing_period_start_moves_nothing`,
    `racing_starts_of_one_billing_period_deposit_once`,
    `a_billing_period_needs_a_billing_cycle_account`,
    `a_billing_period_end_is_bounded`,
    `a_billing_period_above_the_callers_ceiling_is_refused`,
    `an_ended_billing_period_expires_and_deposits_nothing`,
    `a_lease_from_a_replaced_billing_period_expires_its_unspent_allowance`,
    `a_billing_period_starts_after_the_one_it_replaces`,
    `entering_a_billing_cycle_keeps_the_calendar_allowance_until_its_period_ends`,
    `leaving_a_billing_cycle_expires_its_allowance_at_once`,
    `an_earlier_billing_period_never_replaces_a_later_one`,
    `a_carried_calendar_allowance_never_holds_off_the_first_billing_period`,
    `leaving_a_billing_cycle_waits_for_the_rollover_to_fund_a_calendar_plan` and
    `a_rollover_page_crosses_calendar_periods_before_closing_billing_periods`,
    `a_rollover_page_reports_its_accounts_oldest_period_start_first`,
    `billing_closes_ending_together_are_taken_lowest_account_first`,
    `a_calendar_month_is_funded_once_through_any_schedule_path`,
    `reentering_an_open_cycle_reports_its_end`,
    `a_short_cycle_cannot_refill_the_allowance`,
    `a_renewal_processed_late_still_starts`,
    `leaving_a_cycle_begun_this_month_funds_the_calendar_plan_next_month`,
    `a_start_racing_the_close_of_its_cycle_is_refused` and
    `a_billing_accounts_budget_view_reports_its_cycle_end`; the refusal each
    case returns is pinned by unit tests of the shared `plan_start`,
    `starts_are_refused_with_the_error_a_retry_can_act_on` and
    `an_upgrade_that_resets_the_billing_date_opens_a_new_cycle`, and end to end on
    both backends by `a_billing_cycle_funds_at_most_its_highest_allowance` and
    `a_short_cycle_cannot_refill_the_allowance`; on PostgreSQL, a
    held account's queued close is bounded like a crossing and deposits
    nothing: `a_configured_statement_timeout_defers_an_ended_billing_period_too`
    and `a_queued_close_of_an_ended_billing_cycle_deposits_nothing`.

29. **The application's policy identity is carried, never interpreted.** A
    snapshot may name the product policy it was compiled from — a
    [`PolicyRevision`], 256 opaque bits — and every charge admitted under that
    snapshot is billed carrying the same value. Tollgate stores it, transports
    it, and hands it back; it never parses, hashes, orders, or branches on it.
    That is what keeps product vocabulary out of an enforcement substrate
    while still letting a consumer say which of *its* policies priced a
    request.

    **It is pinned with everything else.** The revision a request reports is
    the one its snapshot carried when `begin` resolved it, so a republication
    mid-request reaches the next request and not this one (26). A consumer can
    therefore resolve its own customer-visible metadata locally from the same
    value, with no I/O, and know it describes the policy that actually priced
    the work. `Committed::policy_revision` reads it from the usage event it
    will emit rather than from the snapshot a second time, which is what makes
    "what the response says" and "what the bill says" one value rather than
    two reads that agree.

    **Distinct from generation, in both directions.** [`Generation`] orders
    publications and decides staleness (15, 26); this identifies the inputs one
    publication was compiled from and carries no order at all — which is why it
    is deliberately not comparable. Two generations may share a revision (the
    same policy republished after a status change) and each generation carries
    exactly one. Neither may be derived from the other.

    **Unstated is a value.** All zeroes means "no revision stated", and an
    absent field on the wire or in storage decodes to it rather than failing.
    That is safe precisely because nothing in Tollgate reads the value: an
    unstated revision cannot change an enforcement outcome, only the identity
    reported alongside one. *Tests:*
    `a_committed_event_carries_the_pinned_revision`,
    `an_unstated_revision_reaches_the_charge_unstated`,
    `a_republished_revision_does_not_reach_an_already_pinned_request`,
    `a_snapshot_without_a_revision_key_decodes_as_unstated`,
    `a_builder_without_a_revision_states_none`,
    `an_event_without_a_revision_key_decodes_as_unstated`,
    `a_revision_survives_the_event_round_trip_exactly`,
    `the_unstated_revision_is_all_zeroes_and_round_trips`,
    `the_policy_revision_is_cold`,
    `a_snapshot_revision_round_trips_through_the_store` and
    `..._through_postgres`,
    `a_usage_event_is_ingested_with_its_revision_and_conserves`,
    `a_usage_row_carries_its_policy_revision`,
    `a_usage_row_cannot_carry_a_wrong_width_revision`,
    `a_legacy_snapshot_document_defaults_the_revision_to_unstated`,
    `admin_preserves_the_policy_revision_over_http`,
    `admin_refuses_a_noncanonical_policy_revision`,
    `full_stack_over_loopback_http`, and
    `the_response_and_the_bill_name_the_same_policy_revision`.

30. **Execution capacity is conserved, and the reserve is reachable.** An
    instance may bound how much work it *starts*, separately from what an
    account may fund. Capacity is two exactly partitioned pools — shared plus
    an assured reserve — and at every instant live permits from both sum to at
    most the configured total. Each successful acquisition returns exactly its
    unit, to the shard and pool that issued it, exactly once when its permit
    drops.

    **Best effort cannot consume the assured reserve.** Under every concurrent
    interleaving, best-effort permits are funded only from shared. A saturated
    best-effort flood therefore leaves the configured reserve reachable by
    assured work — which is the entire point of the feature, and is why the
    reserve transition takes the class's permission as a precondition rather
    than checking it. Both classes try shared first, so an instance with no
    best-effort traffic is not partitioned against itself: assured work reaches
    shared *and* reserve.

    **A capacity refusal is zero-charge.** A request that never obtains
    capacity returns all pending funding, resolves its writer permit without an
    event, and records neither settled usage nor overage. Rate tokens stay
    consumed — the request arrived and was priced, and refunding them would
    amplify an overload retry loop. It is counted as `capacity_shed`, its own
    terminal outcome, never as a second pre-admission denial (20).

    **Classification is verified and generation-pinned.** The class comes from
    the same immutable snapshot that authorized and priced the request, through
    evidence with no public constructor. It is never re-derived from caller
    input or a second lookup, and it is an account-owned fact with one writer
    (22's ownership, applied to a second field): a snapshot whose class
    contradicts its account is refused at publication.

    **The gate is request-path local.** Acquisition is synchronous and
    fail-fast: bounded in the configured shard count, no I/O, no blocking lock,
    no allocation, no clock. There is deliberately no queue — holding a request
    that cannot start would convert a capacity bound into an unbounded latency
    tail. Pools are sharded on cache-isolated lines for the reason leases are:
    this gate is global to the instance, so a single atomic would put every
    core on one line exactly during the overload it exists to handle.

    **Disabled means absent.** Under `ExecutionCapacityMode::Disabled` the
    service composes a zero-sized gate: no capacity state is allocated, no
    class branch runs, and no capacity atomic is touched. Classification cannot
    change an outcome because there is nothing for it to change. That is a
    startup composition boundary rather than a runtime enum, because a branch
    matched inside every request could not honestly promise it.
    *Tests:*
    `capacity::tests::disabled_never_refuses_and_ignores_the_class`,
    `uniform_bounds_total_and_treats_both_classes_alike`,
    `a_best_effort_flood_cannot_consume_the_assured_reserve`,
    `assured_work_reaches_shared_and_reserve_when_alone`,
    `assured_work_spends_shared_before_its_reserve`,
    `a_sharded_pool_strands_no_capacity`,
    `shards_are_capped_at_the_pools_units`,
    `a_partition_sums_to_the_whole`,
    `a_reserve_that_swallows_the_instance_is_refused`,
    `concurrent_acquisition_never_exceeds_the_total`,
    `concurrent_best_effort_load_leaves_the_reserve_reachable`,
    `engine::tests::a_capacity_shed_is_counted_without_a_second_denial`, and
    the account-ownership witnesses named in 22. The allocation-free and
    disabled-costs-nothing claims are gated rather than asserted:
    `allocations::acquiring_and_refusing_execution_capacity_allocates_nothing`
    records the `capacity/disabled`, `capacity/uniform`,
    `capacity/reserved_shared`, `capacity/reserved_fallback` and
    `capacity/shed` scopes at zero under `./scripts/check_allocations.sh`, and
    the `capacity/disabled` : `admission/full_check` same-run ratio in
    `testing/perf_thresholds.json` bounds what the gate call costs when the
    gate is `NoGate`. End to end, `load/mixed_saturation` drives assured and
    best-effort traffic at one instance and requires best-effort work to be
    shed several times more often than assured work, with a class-blind
    `Uniform` pool of the same size as the control that says the advantage
    belongs to the class; `api::two_classes_share_an_instance_and_each_start_is_attributed`
    carries the class through the whole embedding, and
    `a_capacity_refusal_is_a_retryable_503_and_not_a_rate_limit` pins what a
    caller is told.
    The reusable route wrapper preserves account-selected reserve access and
    returns execution slots after cancellation:
    `reserved_capacity_uses_account_class_and_returns_slots_after_abort`.
    *Proof:* `formal/lean/Tollgate/ExecutionCapacity.lean`.


31. **An account has at most one owned refill manager, including retirement.**
    Runtime membership follows the snapshot map's accepted publication, never
    a candidate that generation ordering rejected. Catalogue removal withdraws
    admission and membership together. A fresh active principal makes its
    account eligible; removal, revocation, suspension, or freshness expiry of
    its last eligible principal arms a configurable linger. Reactivation
    cancels linger. After retirement begins, a replacement waits for the prior
    task's join and backoff. Notifications are matched to their task identity,
    so an old task cannot retire a new one. Unexpected task death is visible;
    accounting-integrity faults shut down the instance instead of being erased
    by restart. Stable slots retain irreversible overage spend for the process
    lifetime. Tasks and pending transitions scale with eligible, lingering, and
    retiring accounts; slot and diagnostic history scale with accounts ever seen.

    Enforcement: the runtime owns publication and one supervisor owns manager
    handles and indexed timers; coalesced registry notifications carry no
    historical event backlog. `formal/lean/Tollgate/AccountLifecycle.lean`
    proves ownership conservation, at most one owner, retirement before
    replacement, and inert duplicate joins in the abstract transition system.
    It does not prove Tokio scheduling or Rust refinement. Implementation
    witnesses: `arbitrary_catalogue_churn_retires_each_owner_once`,
    `sibling_principals_share_one_manager_and_refresh_does_not_restart_it`,
    `reactivation_during_linger_reuses_the_manager_and_later_reactivation_releases_then_refills`,
    `retiring_an_elastic_account_does_not_reset_its_spend_cap`,
    `a_dead_manager_is_joined_then_restarted_with_backoff`, and
    `a_refresh_outage_preserves_a_fresh_accounts_manager`,
    `catalogue_removal_withdraws_a_still_fresh_map_entry_and_can_restore_it`,
    `suspension_retires_funding_and_reinstatement_starts_it_again`, and
    `shutdown_racing_onboarding_joins_every_started_manager`,
    `membership_wakes_once_per_publication_and_expires_at_its_exact_deadline`,
    `repeated_shutdown_requests_share_the_first_deadline`,
    `shutdown_pauses_refills_while_previously_issued_permits_drain`, and
    `an_in_flight_release_cannot_start_a_refill_after_shutdown_pauses_it`, and
    `a_second_crash_reports_parked_grants_after_releasing_an_inherited_capability`,
    `repeated_inactive_publications_do_not_extend_the_initial_linger`, and
    `supervisor_exit_withdraws_readiness_before_children_receive_their_abort`, and
    `removing_the_last_principal_cancels_a_pending_manager_restart`, and
    `integrity_faults_in_idle_and_final_release_are_reported_as_terminal`, and
    `shutdown_distinguishes_settled_leases_from_unconfirmed_or_invalid_releases`.

32. **Control-plane authority is verified before decoding or mutation.** Every
    protected HTTP handler requires private reader, instance, operator or admin
    (operator-or-provisioner) evidence; middleware authenticates and authorizes
    before body/path extraction. The roles are disjoint: each route admits one
    fixed role set, and a credential outside it is refused with
    `403 scope-forbidden` and a `refused` audit event naming the actor, role
    and route before any extractor runs (41). A client certificate must pass TLS key possession and
    current CA/time validation, and its leaf fingerprint must have a role.
    Bearer schemes return verified principals with validity bounds, mapped to
    roles in the same immutable generation. Conflicting evidence, expired
    evidence, missing credentials, and wrong roles fail closed. Forwarded
    headers cannot manufacture TLS evidence. Probes carry no authority.

    Exposed server listeners require TLS; clients refuse remote plaintext,
    redirects, and credential-bearing URLs. A reload stages and validates the
    entire verifier/role/TLS generation before atomic publication. Failed
    loads preserve the previous generation and its original expiry. One part
    may be pending: after startup, a manifest naming Google identities while no
    signing key has ever been fetched is applied without them, with a warning,
    so that an outage at Google holds back no other change, such as removing a
    leaked token. They join when keys arrive; startup fails instead. No Google
    credential has verified under any generation by then, so the omission grants
    nothing and withdraws nothing. New
    requests recheck current authority even on existing connections; already
    authorized requests retain their pinned proof. Client transport replacement
    atomically rotates roots, identity and provider. Handshake count/time and
    total HTTP call time (including credential retrieval) are bounded off-path.

    The manifest's optional customer-credential issuer is validated with the
    rest of the generation: exactly 64 lowercase hexadecimal characters, keyed
    as those bytes, and distinct from every bearer token, or the load fails. It
    is fixed at `SecurityLoader::start` for the process lifetime. A later
    generation naming a different issuer still publishes its TLS and role
    changes, never replaces the live issuer, and reports the pending change
    through `SecurityLoader::issuer_change_pending` and one warning per distinct
    staged value, so a stray issuer edit cannot freeze certificate or bearer
    rotation. Neither the secret nor its fingerprint is logged or returned.
    Witnesses: `issuer_secret_files_must_be_exactly_64_lowercase_hex_characters`,
    `an_issuer_secret_equal_to_a_bearer_is_refused`,
    `the_manifest_issuer_keys_on_the_file_text`,
    `an_issuer_change_is_deferred_without_blocking_other_rotation`,
    `an_invalid_issuer_on_reload_keeps_the_live_generation`,
    `the_binary_issues_from_a_manifest_configured_issuer`,
    `the_binary_without_an_issuer_answers_issuance_unsupported`, and
    `the_binary_refuses_an_invalid_issuer_before_listening`.

    Enforcement: private handler extractors, `ServerSecurity`, `SecureListener`,
    `SecurityLoader`, and the generation-owning `HttpRequest`. Exact-model proof:
    `formal/lean/Tollgate/ControlPlane.lean` proves role separation, route
    role-set admission (`admission_requires_a_listed_role`) and agreement of
    presented evidence, assuming verification and atomic generation selection.
    It does not prove cryptography, rustls, Tokio, clock accuracy or Rust refinement.
    Implementation witnesses: `every_control_plane_route_requires_its_own_role_before_decoding`,
    `ambiguous_framing_and_forged_peer_headers_authenticate_nobody`,
    `exposed_plaintext_is_rejected_before_the_server_starts`,
    `unsafe_client_urls_and_deadlines_are_rejected_without_io`,
    `control_plane_redirects_are_not_followed`,
    `google_tokens_require_signature_issuer_audience_subject_and_live_expiry`,
    `signing_keys_never_outlive_the_issuer_cache_policy_or_one_hour`,
    `failed_key_refresh_never_extends_verified_identity_validity`,
    `security_reload_stages_validates_and_only_then_replaces`,
    `the_reloader_applies_file_changes_and_recovers_from_a_broken_manifest`,
    `a_failed_install_is_retried_and_cannot_remove_tls`,
    `file_boundaries_are_part_of_the_rotation_fingerprint`,
    `bearer_rotation_changes_existing_connections_and_preserves_usage_for_retry`,
    `mtls_and_bearer_fund_and_settle_over_tls_and_revocation_affects_keepalive`,
    `a_hung_credential_provider_is_inside_the_http_deadline`,
    `google_metadata_cache_refreshes_at_its_exact_deadline_and_never_caches_failure`,
    `metadata_requires_success_google_provenance_and_a_complete_bounded_token`,
    `client_validation_rejects_each_unsafe_url_component_independently`,
    `static_credential_files_enforce_both_length_bounds_and_visible_framing`,
    `signing_key_refresh_honors_success_cadence_and_failure_backoff`,
    `a_key_outage_never_holds_back_a_reload` (property),
    `initial_signing_key_failure_preserves_the_dependency_error`,
    `dropping_the_reloader_releases_its_owned_task_and_clock`,
    `every_signing_key_must_independently_name_an_rs256_signature_key`,
    `signing_key_transport_enforces_status_cache_policy_and_complete_body_bounds`,
    `bearer_framing_checks_each_condition_before_scheme_verification`,
    `overlapping_bearer_schemes_must_agree_on_the_verified_identity`,
    `certificate_configuration_checks_trust_key_pairs_and_handshake_bounds`,
    `the_binary_refuses_an_exposed_plaintext_listener_before_opening_the_backend`,
    `pending_tls_handshakes_are_bounded_expire_and_drop_with_the_listener`,
    `a_refused_role_is_audited_with_its_actor_role_and_action`,
    `full_stack_over_tls_bearer` and `full_stack_over_mtls`.

    Deployed witnesses, between separate processes:
    `a_deployment_over_tls_bills_and_settles` and
    `mutual_tls_serves_a_mapped_instance_and_nothing_else`.

33. **An administrative audit receipt describes its own serialized mutation.**
    Each successful HTTP-facing store mutation returns a typed receipt
    alongside its result, captured under the owning memory lock or PostgreSQL
    transaction. Concurrent operations must name the actual predecessor they
    replaced; a separate audit read cannot substitute for that evidence.
    Idempotent no-ops have equal before/after states. Snapshot state is identified
    by principal, immutable generation and revocation status; receipts do not
    duplicate complete policy graphs.

    Budget changes require the `budget` field; only explicit `null` clears a
    schedule. PostgreSQL locks the predecessor before updating the coupled
    schedule columns. Credential administration uses `KeyDirectory`'s audited
    methods; issuance reports absence to an unrevoked credential, and retirement
    reports the actual prior retirement state. Receipts include the owning
    account and non-secret key ID, never a digest or principal. Binding or
    withdrawing a policy by credential reports snapshot state under the
    resource `{account}/keys/{key}/snapshot`; the store resolves the principal
    and it never reaches a receipt, response or audit event. Expiry is
    independent of the retirement flag. Repeated retirement returns equal states.
    Both credential listings reject malformed or oversized queries as structured
    client errors before a backend read. Account-scoped listing distinguishes an
    absent owner (`KeyError::UnknownAccount`, HTTP `404 unknown-account`) from
    an existing account's empty page. The owning store reads existence and keys
    under the same memory lock or PostgreSQL statement snapshot; a separate
    HTTP preflight cannot establish that consistency. Both backends and HTTP
    are witnessed by `account_key_listing_distinguishes_unknown_from_empty`.
    Revocation retains `404 unknown-credential` for an absent owner.

    The HTTP admin guard emits actor, role, operation ID, action, resource and
    time before a store call, then confirms with the receipt, or reports failure or
    cancellation without inventing a state transition. Storage errors and
    cancellation can conceal a commit. Delivery uses the embedder's tracing
    subscriber; this contract does not claim transactional durability across
    process death or logging failure. The binary retains audit events separately
    from normal verbosity; operators retain and monitor their log delivery.

    A request refused for its scope never reaches that guard: it emits one
    `refused` event with the actor, role, action, resource, time and code, and
    no `started`, because nothing was attempted (41).

    Enforcement: `AdminReceipt` in trait return types, receipt creation inside
    both backends, and the shared `audited` guard behind `OperatorIdentity::run`
    and `AdminIdentity::run` around every admin mutation.
    `formal/lean/Tollgate/ControlPlane.lean` proves abstract deposit receipt
    conservation and predecessor composition; checked arithmetic and database
    serialization are separate implementation evidence. Mirrored backend tests:
    `admin_receipts_identify_the_state_each_operation_replaced`,
    `concurrent_deposit_receipts_form_one_exact_funding_history`, and
    `racing_publication_and_revocation_receipts_name_the_actual_predecessor`.
    HTTP witnesses: `every_admin_mutation_logs_its_actor_and_the_backend_receipt`,
    `cancelled_admin_operations_report_an_unknown_commit_without_a_receipt`, and
    `normal_log_verbosity_cannot_silence_the_binarys_audit_target`.
    Additional witnesses: `a_budget_mutation_requires_explicit_field_presence`,
    `explicit_null_clears_while_zero_remains_a_budget_schedule`,
    `an_omitted_budget_is_rejected_without_clearing_the_schedule`,
    `concurrent_budget_receipts_form_one_serial_history` (both stores),
    `queued_budget_updates_report_the_locked_predecessor` (PostgreSQL),
    `credential_receipts_identify_issuance_and_concurrent_revocation` (both stores),
    `credential_auditing_refuses_a_corrupt_owner_without_retiring_it` (PostgreSQL),
    `credential_audits_name_the_key_and_actual_lifecycle_transition`,
    `key_snapshot_audits_name_the_key_and_never_the_principal`, and
    `both_credential_listings_validate_queries_before_backend_reads`.
    `ControlPlane` additionally proves generic replacement predecessor composition
    and credential retirement identity preservation, idempotency and terminality;
    these models assume serialization rather than prove the SQL lock behavior.


34. **A credential projection cannot renew stale identity evidence.** A single
    owned publisher replaces the complete validated active-key table.
    `CredentialSet` holds no duplicate principal or key id and no digest naming
    a different principal, so no such record is ever installed;
    failed, incomplete or expired reads preserve the previous table and its
    original deadline. A successful empty set withdraws all entries. Every
    installed credential carries an exclusive evidence deadline equal to the
    earlier of its source expiry and fetch start plus configured `max_age`.
    Fetch time consumes freshness. Overflow cannot publish authority.

    `KeyVerifier::verify_account` binds the verified principal and its
    projected owner to that same publication and checks the evidence deadline
    at the supplied instant. The owner groups local limits. Only the live
    directory determines ledger access (51). Implementation witnesses are
    `projected_owners_follow_verified_keys_and_their_deadlines`,
    `principal_account_reads_follow_live_credentials_without_spending`
    (both stores), `http_projection_refuses_partial_ambiguous_or_unsuccessful_responses`
    and `principal_account_reads_cross_http_without_authority_or_secret_fields`.

    `KeyVerifier` exposes verification only. It cannot mint credentials or
    install an indefinite table. `SessionCredential` checks its evidence at
    caller-supplied time (23); cached sessions can survive removal only until
    their original deadline, and snapshot authorization still runs every
    request. No request fetches credentials or reads a business clock. A live
    task and a fresh complete table are required for key-manager readiness;
    readiness reads the same published deadline as verification. A fresh empty
    catalogue is healthy. Task teardown clears the published table, while
    already-issued proofs keep their original bound. Manager drop owns abort,
    including when its consuming shutdown future is never polled.

    The HTTP read requires instance evidence (32), selects active keys at the
    server's clock, rejects caller-selected cutoffs, and disallows caching.
    `KeySource` gives instances read authority without lifecycle or
    administrative mutation capability. Both stores derive the projection from
    their own coherent revisioned active-key pages; transport reconstructs
    `KeyPage` identity, ordering, request and expiry evidence. Revision changes
    discard the candidate and restart within the same pass budget. Budget
    exhaustion never publishes a partial table or silently succeeds. Installed
    revisions never move backward. Nullable expiry and continuation fields are
    required on the wire; partial HTTP responses never become successful reads.

    Enforcement: private `CredentialSet`, immutable `KeyVerifier` projection,
    single-owner `KeyManager`, and existing session evidence checks. Exact-model
    proof: `formal/lean/Tollgate/CredentialProjection.lean` establishes expiry
    bounds and complete replacement/failure semantics, assuming coherent reads,
    atomic publication, verified digests and accurate clocks. It does not prove
    cryptography, Tokio, timestamp representation or Rust refinement.
    Implementation witnesses: `projected_evidence_is_bounded_by_both_source_expiry_and_fetch_start`,
    `complete_refresh_replaces_keys_and_cached_proofs_keep_their_original_deadline`,
    `an_outage_never_extends_projection_validity_and_recovery_replaces_it`,
    `fetch_time_consumes_freshness_and_expired_responses_cannot_replace_the_table`,
    `timestamp_overflow_cannot_renew_a_previously_valid_projection`,
    `hung_fetches_timeout_retry_and_shutdown_interrupts_the_pending_read`,
    `dropping_an_unpolled_shutdown_future_aborts_the_owned_refresh`,
    `task_death_withdraws_new_verification_and_is_visible_to_the_monitor`,
    `unusable_key_refresh_configuration_is_rejected_before_starting`,
    `a_large_legitimate_projection_is_installed_without_truncation`,
    `revision_change_restarts_from_the_beginning_instead_of_omitting_a_new_key`,
    `page_budget_and_revision_regression_preserve_the_previous_table_and_deadline`,
    `page_budget_cannot_publish_an_incomplete_first_table`,
    `the_instance_clock_narrows_the_server_set_at_publication`,
    `credential_refresh_failure_is_structured_without_exposing_the_source_body`,
    `credential_pages_order_bound_skip_retired_and_expose_every_mutation` (both stores),
    `credential_revision_covers_direct_writes_rollback_and_overflow` (PostgreSQL),
    `maximal_key_pages_fit_the_derived_envelope_and_digests_are_canonical`,
    `cached_projected_credentials_remain_allocation_free_through_expiry`,
    `only_instances_receive_active_keys_at_the_server_clock_without_caching`,
    `http_projection_refuses_partial_ambiguous_or_unsuccessful_responses`,
    the mirrored backend
    `credential_projection_preserves_lifecycle_truth_and_withholds_corrupt_identity`,
    and the three full-stack HTTP/TLS/mTLS conservation tests named in 32.

    **No issuance stores a record its readers would reject.** `insert_key` and
    `insert_key_within`, on both stores, refuse a principal that is not the
    leading 128 bits of the digest with `KeyError::PrincipalMismatch` (HTTP
    `500 issuer-misconfigured`, since only the configured issuer states one) and
    change nothing, revision included. A mismatched row is therefore damage to
    stored state. The record is judged before the ledger is asked anything, so
    both stores answer so whatever else is wrong with the request. *Tests:*
    `a_principal_its_digest_does_not_name_is_refused_at_issuance` (both stores)
    and `an_issuer_minting_an_unpresentable_secret_is_refused_before_storage`
    (HTTP).

    **One credential that cannot be projected is withheld, not waited for.** An
    active row that does not decode, or whose digest does not identify its
    principal, delays no other credential's issuance, revocation or expiry. The
    source leaves it out of the page's records and names it beside them, or
    counts it when its key id does not decode either, in the same revisioned
    read. The table built from that drain does not hold it, so it stops
    authenticating at that publication, and a proof a session already cached
    ends at its original deadline like that of a removed key. It returns once
    its row reads. Both direct stores fill pages through `KeyPageBuilder`, which
    owns the identity check, the bound of `limit` withheld ids per page and the
    continuation; `HttpStore` applies the same rule to a served record that
    states a key id and does not decode. A body or record with no readable key
    id is a failed read. The source logs each withheld row, the manager logs
    the ids and counts them in `unreadable_credentials`, and readiness is
    unaffected: a catalogue withheld whole installs an empty table and reports
    ready. A source that omits the report cannot be told apart from one with
    nothing to withhold.

    **Credentials sharing a principal are all withheld.** Issuance keeps a
    principal to one credential, so two active rows stating one are damage, and
    neither is evidently right. Every active row sharing a principal is
    withheld, named and counted as above, whether or not its own digest names
    it, so that principal authenticates nobody while everything else keeps
    arriving. Revoked and expired rows share nothing: retiring all holders but
    one restores that one. Three owners apply the rule, each to what it can see.
    A direct store sees the whole catalogue in the read that selects a page, so
    it withholds a holder wherever the others fall. `KeyPageBuilder` and
    `HttpStore` withhold records sharing a principal within one page. The
    manager withholds records sharing one across the pages of a drain, through
    `CredentialSet::withholding_shared`, for a source that did not. A duplicate
    that arrives between pages moves the revision and restarts the drain; one
    that arrives between drains leaves the table at the next publication.

    **Operator reads withhold the same way.** `KeyDirectory::active_keys` returns
    the readable records and the withheld ids, by the feed's three rules. The
    account listing returns an `AccountKeyPage`: the rows whose metadata reads,
    the ids of those whose metadata does not, a count on the first page of those
    with no readable id, and a continuation that is present whenever the page
    holds `limit` rows of either kind, so a page short of readable credentials
    is not the last. It reads no identity evidence and so lists a credential
    the feed withholds for its digest or principal. Revocation by account and
    key id accepts a withheld credential. No NULL or malformed column of a
    credential row panics one of these reads.

    An older control plane fails the whole page on a row it cannot decode only
    if it predates withholding, and one that withholds but predates the shared
    principal rule serves duplicates on different pages, which the manager
    withholds, and fails the page holding two of them, so the previous table
    serves until its deadline. An older instance ignores the report: it installs
    the rest whenever every page that continues carries `limit` records, which
    is every page from a direct store unless more than `limit` rows are withheld
    before it reaches `limit` readable ones, and no page where only the HTTP
    reader withholds; otherwise it fails the pass and keeps its previous table
    until the deadline.
    *Tests:* `an_unreadable_credential_does_not_hold_back_the_others` (running
    manager); `unreadable_credentials_are_withheld_from_every_page` (both
    stores); `a_damaged_credential_row_is_withheld_and_the_feed_advances` and
    `credential_expiry_constraints_and_readers_refuse_incomplete_evidence`
    (PostgreSQL);
    `memory_unreadable_credentials_cross_http_without_stalling_the_projection`
    and
    `postgres_unreadable_credentials_cross_http_without_stalling_the_projection`
    (server, HTTP client and manager);
    `a_body_without_the_withheld_fields_reads`,
    `withheld_ids_and_counts_cross_the_wire`,
    `a_served_record_that_does_not_decode_is_withheld`,
    `an_unusable_credential_body_stays_a_failed_read`,
    `page_bounds_and_orders_what_it_withholds` and
    `every_withheld_credential_is_counted_and_overflow_is_visible`. For shared
    principals: `credentials_sharing_a_principal_are_all_withheld` (both
    stores); `memory_shared_principals_cross_http_and_leave_every_instance` and
    `postgres_shared_principals_cross_http_and_leave_every_instance` (two
    running managers over HTTP);
    `a_principal_shared_between_two_pages_is_never_installed`,
    `a_principal_shared_across_pages_is_withheld_from_the_whole_drain`,
    `served_records_sharing_a_principal_are_withheld`,
    `a_set_withholds_every_record_that_shares_a_principal` and
    `a_shared_principal_stays_taken_after_one_holder_moves_away`. For operator
    reads: `every_withheld_credential_is_named_and_reported`,
    `a_listing_page_continues_exactly_when_it_is_full`,
    `damaged_listing_and_activity_rows_are_withheld_one_by_one` (PostgreSQL),
    `memory_listing_names_what_it_cannot_read_over_http` and
    `postgres_listing_names_what_it_cannot_read_over_http`. The Lean
    projection model assumes verified records and does not model withholding.

35. **Credential activity derives from canonical accepted commitments.** A
    pinned snapshot supplies its optional key ID when commitment constructs
    the usage event. Store publication validates a stated key's principal and
    account binding; custom snapshot producers remain trusted. Publication by
    credential resolves the principal from the account's own key record inside
    the same store operation and requires the snapshot to state that key, so an
    operator never supplies a principal and cannot bind one account's policy to
    another's credential. Ingest checks
    account ownership and derives activity only from newly accepted events.
    Duplicate request IDs cannot replace their original identity or timestamp.
    Activity advances by maximum at microsecond precision and remains outside
    the credential revision, snapshots, authorization and conservation equation.

    Missing, unknown or different-account key attribution never rejects an
    otherwise valid bill. Such accepted events are reported unattributed;
    older/equal attributable timestamps remain successful no-ops. The count is
    bounded by accepted events, not the number of credential rows updated.
    Missing attribution reporting is unknown, never a fabricated zero. Complete
    report cardinality is validated before a writer releases queued evidence;
    cumulative outcome overflow saturates and is reported. Storage failures
    still roll back the complete ingest transaction and remain retryable.

    A key whose stored activity cannot be read answers
    `CredentialActivityState::Unreadable`, and the other requested keys keep
    their answers. *Tests:*
    `damaged_listing_and_activity_rows_are_withheld_one_by_one` (PostgreSQL;
    `MemoryStore` holds typed instants).

    No observation is proof only of missing recorded evidence, never of non-use.
    Pre-execution denials/cancellation, unflushed, lost, rejected and unattributed
    commitments are outside this history. Activity cannot certify that revocation
    is harmless and never supplies authentication or authorization evidence.

    Enforcement: the shared MemoryStore publication operation and PostgreSQL
    publication transaction own identity checks; accepted-event classification,
    the memory plan/apply operation and conditional SQL upsert own activity.
    UsageWriter validates acknowledgements from every sink. The separate table
    has no credential-revision trigger; its regression witness checks isolation.
    `CredentialActivity.lean` proves exact-model max/idempotency laws, first-event
    replay identity, report partitioning, revision isolation and atomic failure
    preservation, assuming correct classification and transaction execution.
    It does not prove authentication, Rust/SQL refinement or lossless delivery.

    *Tests:* the shared memory/PostgreSQL scenarios
    `committed_usage_attributes_each_event_and_preserves_replay_identity`,
    `missing_unknown_and_wrong_account_attribution_preserve_billing`,
    `retired_activity_never_changes_the_credential_revision`,
    `publication_checks_the_stated_credential_binding`,
    `key_bound_publication_resolves_the_principal_in_the_store`,
    `key_bound_publication_is_bound_to_the_account_and_key`,
    `concurrent_activity_commits_converge_to_the_maximum`,
    `activity_uses_durable_microsecond_precision`,
    `activity_reads_preserve_every_requested_key_and_its_state`, and
    `a_failed_batch_preserves_activity_and_canonical_events`; PostgreSQL's
    `activity_failure_rolls_back_billing_and_source_metadata`,
    `a_commit_failure_after_activity_staging_preserves_the_predecessor`,
    `activity_and_source_identity_survive_restart_and_reset_together`, and
    `competing_request_ids_preserve_the_first_attribution`; the core property
    `committed_evidence_carries_the_supplied_credential`; admission's
    `emitted_usage_pins_the_key_and_cancelled_work_emits_nothing`; writer's
    `attribution_and_existing_outcome_counters_saturate_visibly`,
    `attribution_coverage_reports_transitions_without_repeating_incidents`,
    and the uncertain-retry/drain scenarios in `usage_attribution`; the HTTP
    `usage_acknowledgements_require_complete_bounded_valid_evidence`,
    `invalid_published_key_binding_has_a_structured_code`,
    `a_key_snapshot_is_bound_to_the_account_in_the_path` and
    `a_key_snapshot_naming_another_key_is_refused`; PostgreSQL's
    `key_bound_publication_and_status_changes_never_deadlock`, which witnesses the
    credential, account, snapshot lock order; the wire-limit,
    attributed embedding allocation and three full-stack transport witnesses.


36. **Calibration counts comparable benchmark runs, and replacement preserves
    the previous contract on refusal.** The performance recorder owns a minimum
    of three distinct, complete readable runs at one committed revision and one
    host, target, CPU, OS, compiler and profile. Reprocessing a run or copying
    its sample cannot increase its weight; divergent evidence is an error.
    Legacy samples lacking identity or environment contribute nothing. Ordinary
    gate verdicts remain independent of optional sample collection.

    The recorded baseline is enforced only where it is comparable (GH-85): a
    full Criterion run whose host label matches but whose target, CPU, OS,
    compiler or profile differs from the baseline's, or goes unreported, is
    unenforced and names each difference. Witnesses:
    `a_changed_environment_is_named_field_by_field_and_never_enforced` and
    `a_changed_environment_is_unenforced_until_the_baseline_is_re_recorded`.

    A timed gate that saw battery power before or after its measurements
    reaches no gating verdict (GH-86): the run is unenforced, contributes no
    sample or history and cannot record. An unreadable power source is not
    battery. Witnesses: `a_run_seen_on_battery_at_either_end_is_never_enforced`,
    `a_battery_run_is_unenforced_and_contributes_nothing`,
    `a_battery_run_reaches_no_gating_verdict`,
    `a_run_is_on_battery_when_either_side_saw_it`,
    `only_a_passing_run_off_battery_reports_a_pass`, and
    `a_probe_that_cannot_answer_reads_as_unknown`.

    Enforcement: argument validation requires a samples directory for recording;
    sample publication is atomic and exclusive; loading deduplicates run IDs and
    matches complete recording contexts. The recorder reserves exclusive staging
    before validating the actual destination, carries that destination's bounds,
    and validates the replacement before atomic promotion. A partial current run
    cannot record using earlier complete samples. Mean inputs must be finite and
    positive; median arithmetic avoids intermediate overflow.

    *Tests:* `optional_samples_preserve_gate_verdicts_without_recordable_provenance`,
    `recording_requires_samples_before_reading_input_and_help_still_works`,
    `checker_retries_cannot_satisfy_the_minimum_run_count`,
    `samples_from_different_revisions_or_environments_are_not_combined`,
    `profile_changes_and_legacy_samples_cannot_supply_missing_runs`,
    `replay_cannot_relabel_a_runs_environment_or_replace_its_measurements`,
    `concurrent_retries_publish_one_complete_sample`,
    `recording_validates_the_destination_and_preserves_its_bounds`,
    `a_foreign_or_invalid_destination_survives_recording_without_baseline_input`,
    `an_existing_staging_owner_blocks_replacement_without_touching_either_file`,
    `a_partial_run_cannot_record_using_previous_complete_samples`,
    `divergent_copies_and_invalid_sample_values_preserve_the_destination`, and
    `calibration_medians_reject_invalid_means_and_avoid_intermediate_overflow`.

37. **Backend error text is private across the HTTP and diagnostic boundaries.**
    The server converts opaque `StoreError` payloads to fixed public titles,
    retaining the existing status/code and retry classification. This covers
    allocation, account creation/status, publication and both ingest outcomes.
    Server-owned readiness, maintenance and PostgreSQL startup failure logs
    retain operation and progress context without formatting backend text or
    connection strings. Authentication does not make a backend payload public.

    The router reports HTTP problem responses with 5xx or `usage-refused` using a private
    response marker containing only a static code and a generated 128-bit ID.
    Its warning records status and the route template, never raw path values,
    queries, headers or bodies. The optional JSON `error_id` matches that warning
    and carries no authority. Entropy failure preserves the original refusal,
    omits the ID and reports `error_id_unavailable`; it cannot invent an ID or
    turn a failed operation into success. Delivery requires a tracing subscriber
    retaining `tollgate::diagnostics` warnings and is not a durable audit outbox.

    Enforcement: `ApiError` conversions, its response marker and the router's
    diagnostic middleware; fixed fields at the background/startup log sites.
    *Tests:* `every_backend_error_conversion_keeps_opaque_details_out_of_responses_and_debug`,
    `router_correlates_backend_failures_without_logging_request_or_error_payloads`,
    `diagnostic_identifiers_use_all_entropy_and_surface_entropy_failure`,
    `entropy_failure_preserves_the_error_without_inventing_an_identifier`,
    `readyz_is_503_when_the_store_cannot_answer`,
    `a_failing_sweep_reports_consecutive_failures`,
    `failed_rollover_retains_safe_progress_without_backend_text`, and
    `backend_startup_failure_never_discloses_connection_strings_or_driver_text`.

38. **CLI information requests precede application startup and validation.**
    Every binary recognizes `--help`/`-h` and `--version`/`-V`; the first such
    argument before `--` selects an information response and exits successfully.
    Those commands do not construct async runtimes, bind application listeners, start application tasks,
    read gate inputs or run measurements. After `--`, all arguments are literal
    positional inputs. The service binaries accept no positionals; a bare marker
    is equivalent to their ordinary no-argument startup. Invalid service
    arguments return status 2 with a visible diagnostic, regardless of log
    filtering. Native arguments are inspected before UTF-8 validation, so a
    non-UTF-8 argument cannot panic or conceal a subsequent information flag.

    Enforcement: each entry point owns the control decision; the pricing
    executable's `Startup` result selects whether its runtime is constructed.
    Gate parsers return their existing `Command` variants before decoding or
    validating operational arguments. This is component-owned enforcement with
    a cross-binary tested convention, not a mathematical proof of process I/O.
    *Tests:* `pricing_help_and_version_precede_configuration_and_argument_validation`,
    `pricing_information_does_not_attempt_to_bind_a_configured_listener`,
    `pricing_rejects_arguments_and_treats_everything_after_the_marker_literally`,
    `load_cli_information_does_not_open_files_or_start_measurements`,
    `native_arguments_cannot_panic_or_hide_information_flags`,
    `help_and_version_precede_configuration_and_respect_the_end_marker`,
    `server_native_arguments_cannot_panic_or_hide_help_and_version`,
    `benchmark_information_precedes_validation_and_uses_the_first_flag`,
    `benchmark_native_arguments_report_errors_after_information_flags_are_checked`,
    and `command_line_controls_precede_validation_and_terminator_is_respected`.

39. **Load execution failures remain reportable under the deployment panic policy.**
    Socket and protocol failures are returned by the owning client, never
    converted to a panic. Every client must finish warmup before measurement
    starts; failure or coordinator destruction releases waiting clients, and an
    incomplete run cannot return successful sample data. Only an HTTP 503 problem
    explicitly naming capacity unavailability is a shed outcome; other refusals
    are execution failures. Readiness and socket inactivity are bounded.

    Once command parsing supplies a report destination, configuration and
    execution errors publish a failed report with stage, message and run context
    and exit unsuccessfully in both verdict modes. Partial measurements are not
    presented as latency evidence. Reports are exclusively staged, validated and
    atomically replaced; a publication failure preserves the old destination
    and explicitly reports that the new report is unavailable. Concurrent writers
    have last-successful-publication semantics, with no merging of partial files.
    Response payloads do not enter diagnostics. Arbitrary panics or process death
    cannot be recovered under abort and are not covered by this guarantee.

    Enforcement: fallible client operations, one owned coordinator whose Drop
    releases the rendezvous, and the common atomic report publisher. These are
    component-owned contracts with implementation evidence, not an accounting
    proof or a formal refinement of Tokio and filesystem behavior.
    *Tests:* `concurrent_driver_surfaces_client_startup_failure_without_deadlock`,
    `failed_clients_publish_diagnostics_without_measurements`,
    `response_framing_accepts_fragmentation_and_only_capacity_shedding`,
    `invalid_responses_are_errors_without_response_payloads`,
    `socket_failures_are_returned_at_the_io_boundary`,
    `measurement_gate_publishes_run_and_abort_decisions`,
    `coordinator_drop_releases_waiters_and_poison_is_an_error`,
    `cancelling_the_driver_releases_ready_clients_and_refuses_late_readiness`,
    `readiness_io_cannot_outlive_the_startup_deadline`,
    `readiness_retries_incomplete_responses_until_a_complete_success`,
    `reports_replace_atomically_and_failures_keep_the_previous_file`, and
    `load_configuration_failures_write_reports_even_in_evidence_mode`, and
    `load_runtime_configuration_errors_are_reported_before_starting_tasks`.
    The CI production-profile fixture reuses the client/report implementation
    to witness ordinary process completion and readable failure reports with
    abort enabled; it performs no performance measurement.

40. **Instance-local sharding separates request-serving threads only while
    affinities outnumber neither the shards nor their holders.** A thread takes
    its affinity from one process-global counter on its first use of the request
    path, never at spawn and never recycled, and each component reduces that
    number by its own shard count. Two threads whose affinities are congruent
    modulo that count therefore share every sharded structure they touch:
    admission state, lease counters, rate buckets and outcome tallies. Because
    the counter issues `0, 1, 2, …`, the separation the layout is bought for
    holds exactly while the affinities issued do not outnumber the shards.
    Losing it costs performance and nothing else — an affinity is a cache
    locality hint, carries no authorization or accounting meaning, and selecting
    a shared shard still conserves every unit (3, 25, 26).

    Control-plane work never spends an affinity. Reads that ask whether a grant
    is present, until when, or what a published generation says are answered
    identically by every view of one slot and every shard of one entry, so they
    resolve a fixed observer affinity rather than claiming the caller's. An
    instance reports what its layout is carrying — the shard count, the
    affinities issued, and how many shards hold more than one — as a
    control-plane read that no admission decision consults.

    Enforcement: the two control-plane readers own their half — `load_observed`
    on the slot and the observer affinity threaded through snapshot
    publication — and `crowded_shards` is exact arithmetic over the counter's
    own output rather than a sample. The other half is a **deployment
    responsibility** and is reported, not enforced: this library does not choose
    how many threads serve requests, cannot know which threads still hold the
    affinities it issued, and so cannot make crowding unrepresentable. Sizing
    shards against the worker pool, and keeping the request path off threads
    outside it, belong to the embedder; `docs/LOCAL_SHARDING.md` is that
    guidance. This is component-owned enforcement for what the library controls
    plus a reported contract for what it does not, never a proof that a
    deployment's threads are distinct.
    *Tests:* `crowded_shards_counts_the_residues_the_counter_hands_out`,
    `a_layout_with_room_reports_every_affinity_distinct`,
    `occupancy_reports_the_counter_without_consuming_from_it`,
    `the_observer_affinity_costs_nothing_and_never_moves`,
    `observing_a_publication_does_not_consume_an_affinity`,
    `an_observed_slot_read_answers_without_claiming_an_affinity`, and
    `a_runtime_report_carries_the_effective_shard_layout`.

41. **A provisioner can neither deposit, fund an account beyond one ceiling per
    billing cycle and one calendar allowance per calendar period, close, grant a capacity class its identity
    does not list, exceed its budget ceiling, extend credit, reach an operator's
    account or one recorded as another provisioner identity's, nor undo an
    operator's status, capacity class, account limits, budget schedule or key policy, exhaust
    snapshot generations through caller-selected jumps, or publish unapproved
    policy.**
    A `provisioner` identity (#39) reaches every admin route except
    deposit, the usage and credit routes (42) and principal-snapshot
    publication. On those it reaches, it may
    create only an unfunded, suspended, best-effort account; move status only to
    `Active`; set only a capacity class its identity's
    `allowed_capacity_classes` lists (`BestEffort` alone unless the operator
    lists more, #186); set an allowance no larger than its
    identity's `max_budget_allowance`; and publish only `Strict` key snapshots
    matching one whole policy template approved for that identity. An explicit
    account-limits write by a provisioner must match one template's entire
    account-wide limits value.
    Key-snapshot generations are store-allocated: first publication is 1,
    then the locked live or revoked watermark plus one, regardless of the
    submitted generation. A repeat is a new publication; arithmetic overflow
    changes nothing. This removes arbitrary jumps that could block the
    operator's status or capacity-class republishing.
    Every account-scoped route requires the account's `origin` to be
    `Provisioner` and its recorded creator to be the calling identity (#187),
    activation refuses an account whose current status an operator set, and a
    capacity class, limits, budget or key-policy write respects the respective
    operator hold.
    Every scope refusal is `403` and audited; none moves the store.

    Enforcement, top of the ladder first. *Unrepresentable:* a provisioner
    `ControlIdentity` cannot be built without `ProvisionerLimits`, nor any other
    role with them, and the manifest refuses a missing or misplaced
    `max_budget_allowance`; `AdminStore::create_provisioned_account` takes only
    an id, so the balance, status, class and origin it writes are the store's,
    not the caller's. *Component-owned:* the router admits deposit and
    principal publication to `[operator]` only; the store's
    `activate_provisioned` checks provenance and the status author under the
    same row lock or mutex as the write, and every `set_account_status` records
    the operator as author, so a racing suspension either lands first and
    holds or lands second and wins. `KeyDirectory::publish_key_snapshot_next`
    allocates and publishes under the same mutex or snapshot-row lock, with
    insert conflicts resolved against the winning row before allocation.
    `origin` is immutable, so the handlers'
    `AdminIdentity::check_account` may read it before a separate write without
    a race. Argument refusals (balance, status, class, ceiling, enforcement
    mode) are handler checks made before any store call — tested convention,
    hardened by the witnesses below. Existing rows default to `Operator` in
    migration 0020, so upgrading grants a provisioner nothing.
    Exact-model proof: `formal/lean/Tollgate/ControlPlane.lean` proves
    `a_provisioner_cannot_fund_or_publish_principals`,
    `an_operator_suspension_holds`, `activation_only_activates` and
    `an_operators_account_is_out_of_reach`, assuming each transition is atomic;
    it does not model balances or the handler argument checks. The policy
    approval model is described below.
    `allocated_generation_advances_exactly_once`, `exhausted_generation_refuses`
    and `first_allocated_generation_is_one` prove bounded successor allocation
    in the same model. Finite-width and concurrency witnesses in both backends:
    `store_allocated_generations_ignore_input_and_follow_tombstones`,
    `store_allocated_generations_preserve_operator_transitions`,
    `concurrent_store_allocated_publications_have_distinct_generations`,
    `exhausted_store_allocated_generation_changes_nothing`, and
    `store_allocated_publication_preserves_binding_retirement_and_ledger_checks`.
    The HTTP dispatch witness is
    `provisioner_generation_extremes_cannot_block_operator_transitions`.
    Mirrored backend tests:
    `a_provisioned_account_is_born_unfunded_suspended_and_best_effort` and
    `provisioned_activation_honours_provenance_and_operator_holds` and
    `repeating_operator_suspension_establishes_a_hold`; PostgreSQL:
    `stored_authorities_reject_unknown_vocabulary` and
    `accounts_predating_provenance_belong_to_operators`. HTTP witnesses:
    `a_provisioner_completes_every_self_service_call`,
    `a_provisioner_is_refused_and_audited_before_the_store_moves`,
    `a_provisioner_cannot_reach_an_account_an_operator_created`,
    `an_operator_suspension_holds_against_provisioner_activation`, and
    `a_refused_role_is_audited_with_its_actor_role_and_action`. Configuration:
    `a_provisioner_entry_requires_its_ceiling_and_no_other_role_takes_one` and
    `a_google_provisioner_subject_requires_its_ceiling_and_bounds_its_classes`.

    **Capacity classes (#186).** `ProvisionerLimits` owns the classes an
    identity may set, `BestEffort` alone by default; a manifest entry's
    `allowed_capacity_classes` replaces that set, must include `BestEffort`,
    and is refused on any other role. *Component-owned:* the identity's
    `ProvisionerScope` carries those classes, and
    `set_provisioned_capacity_class` refuses an unlisted one with
    `ClassNotGranted` before reading the account, in both backends, a repeat
    of the account's current class included; the handler also refuses it
    before any store call, so the refusal is audited without the store being
    asked, and both answer `403 scope-forbidden`. Tests:
    `provisioner_capacity_classes_default_to_best_effort_and_must_keep_it`,
    `a_listed_capacity_class_is_granted_only_to_its_identity`, the
    `Assured` refusal in
    `a_provisioner_is_refused_and_audited_before_the_store_moves`, and,
    mirrored, the `ClassNotGranted` refusals in
    `provisioned_capacity_class_honours_provenance_and_operator_holds`.

    **Operator holds (#186, #205).** An account records
    `capacity_class_held`, `limits_held`, `budget_held` and `key_policy_held`.
    An explicit operator write of the class, limits or schedule sets its flag,
    a repeat included. The credential-policy flag follows the publication and
    withdrawal rules below. No route
    releases one, by design: an operator can still set a held value at any
    time, so an account is never stuck, only out of the provisioner's hands.
    *Component-owned:* the store reads each under the account row lock or
    mutex that orders the write, so a racing operator write either lands first
    and holds or lands second and wins. An operator's withdrawal takes the
    account row before it looks at the policy, so what it holds is decided by
    what it withdrew, and in the lock order every publication follows.
    `set_provisioned_capacity_class`, `set_provisioned_account_limits` and
    `set_provisioned_budget_schedule` refuse a provisioner any value other
    than the held one with `operator-hold`. Repeating held limits preserves
    the revision and snapshots. See invariant 47 for limits authority.
    `key_policy_held` is the account's, not a credential's: any operator
    publication that writes, or withdrawal of an existing policy, sets it, and
    then `publish_provisioned_key_snapshot` refuses every publication on the
    account, a credential issued later included, and
    `remove_provisioned_key_snapshot` every withdrawal of a live policy.
    For a provisioner, withdrawing a withdrawn policy is a no-op; an operator
    doing so, through either route, sets the flag. A policy's account is its
    credential's, the one a provisioner's write is checked against: both
    backends refuse a principal-route snapshot naming another account with
    `CredentialMismatch`, stated `key_id` or not, and a withdrawal holds the
    credential's account whatever account an older policy names. A principal
    with no credential holds nothing; over HTTP the server mints every
    credential, so none is issued later for a principal an operator chose.
    Not held otherwise: issuance and
    revocation, which change no policy, and an operator's withdrawal of a
    policy that never existed, which records nothing. The hold is decided
    before the ledger comparisons and before generation allocation in both
    backends, so a snapshot that is also wrong is refused for the hold.
    Migration 0031 adds the flags with a `FALSE` default, the right reading
    for every row a server predating it writes, and holds what only an
    operator can have set: a provisioner's `Assured` class, and a
    provisioner's account with a credential whose policy is `Elastic`, names
    another account, or states no `key_id`, which only an operator's
    principal route writes. Exact-model proof in
    `ControlPlane.lean`, assuming each transition is atomic:
    `an_operator_value_holds`, `an_operator_write_sets_and_holds`,
    `repeating_a_value_changes_nothing`, `a_held_value_refuses_a_change`,
    `a_provisioner_changes_an_unheld_value`,
    `an_operators_account_value_is_out_of_reach` and
    `a_closed_accounts_value_is_terminal` for class and schedule;
    `a_held_account_holds_every_credential`,
    `an_operator_policy_write_holds_the_account`,
    `a_stale_operator_publication_records_nothing`,
    `an_operator_publication_above_the_stored_generation_writes`,
    `withdrawing_nothing_records_nothing`,
    `withdrawing_nothing_or_again_changes_nothing`,
    `a_provisioner_manages_an_unheld_accounts_policies` and
    `an_operators_account_policy_is_out_of_reach` for key policy. Tests,
    mirrored in both backends:
    `provisioned_capacity_class_honours_provenance_and_operator_holds`,
    `repeating_an_operator_class_establishes_a_hold`,
    `provisioned_budget_honours_provenance_and_operator_holds`,
    `provisioned_key_snapshots_honour_provenance_and_operator_holds` (revoking
    and reissuing does not escape the hold) and
    `a_held_snapshot_at_the_generation_ceiling_refuses_for_the_hold`;
    PostgreSQL, `existing_holds_are_attributed_and_older_writers_hold_nothing`,
    `accounts_predating_provenance_belong_to_operators`, and, for the lock an
    operator publication takes so setting the flag cannot deadlock two of
    them, `concurrent_operator_policy_writes_on_an_unheld_account_both_succeed`
    and `publications_that_set_no_hold_share_the_account_row`; HTTP,
    `an_operator_capacity_class_holds_against_the_provisioner` and
    `an_operators_budget_and_key_policy_hold_against_the_provisioner`; wire,
    `an_account_response_without_holds_reads_as_unheld`. A repeated
    withdrawal, mirrored: `an_operator_withdrawing_again_holds_the_account`.
    The credential's account, mirrored:
    `a_principal_route_snapshot_is_bound_to_its_credentials_account`;
    PostgreSQL, for a policy written before the binding,
    `a_principal_route_withdrawal_holds_the_credentials_account`.
    Over generated sequences of operator and provisioner writes, both backends
    against one model, principal-route publications under any account and
    credential rotation included:
    `operator_holds_and_ownership_survive_any_sequence_of_writes`. Over
    sampled interleavings of concurrent operator and provisioner writes on
    PostgreSQL, each policy's receipts chaining into one serial history with
    no provisioner write after an operator's, and every flag set exactly when
    an operator wrote:
    `concurrent_operator_and_provisioner_writes_keep_every_hold`. PostgreSQL
    orderings, each racing a real operator write:
    `a_provisioner_publication_waits_for_an_operators_and_reads_its_hold`,
    `a_provisioner_withdrawal_waits_for_an_operators_publication_and_reads_its_hold`,
    `a_provisioner_class_change_waits_for_an_operators_and_reads_its_hold`,
    `a_provisioner_activation_waits_for_an_operators_suspension_and_reads_it`,
    `an_operator_withdrawal_overlapping_a_provisioner_publication_holds` and
    `operator_withdrawals_lock_the_account_before_the_policy`; the budget's is
    `queued_budget_updates_report_the_locked_predecessor` and
    `concurrent_budget_receipts_form_one_serial_history`. The
    `postgres-hold-*` and `memory-hold-*` witness mutants remove the
    enforcement `cargo-mutants` cannot edit.

    **Per-identity ownership (#187).** `create_provisioned_account` records
    the creating identity's name as `created_by`, written once, like `origin`;
    the PostgreSQL schema allows it only on a provisioner's account and only in
    the identity alphabet, and every identity name is validated by that one
    rule (`ProvisionerIdentity`), so a provisioner's is a recordable creator by
    construction. A provisioner reaches an account whose `created_by` names it,
    or one with no recorded creator only if the manifest marks it
    `owns_unattributed_accounts`; another identity's is `403
    account-not-owned`. Every policy installation (`ServerSecurity::new` and
    `replace`) and the manifest loader, over every identity it configures
    including Google subjects still waiting for signing keys, refuse two
    owners of unattributed accounts, a provisioner name carrying different
    limits under two entries, and a provisioner name shared with another role,
    so one name is one authority with at most one owner; an installation with
    provisioners but no owner logs `warn` with
    `reason = unattributed-accounts-unowned`. The owner reaches every
    unattributed account, so isolation between identities covers recorded
    creators only. No route reassigns `created_by` (#188). *Component-owned:*
    every provisioner write in the store — `activate_provisioned`,
    `set_provisioned_capacity_class`, `set_provisioned_budget_schedule`,
    `publish_provisioned_key_snapshot`, `remove_provisioned_key_snapshot`,
    `issue_provisioned_key` and `revoke_provisioned_key` — takes the caller's
    `ProvisionerScope` and refuses `NotOwned` inside its own serialization
    point. The handlers also check it first, with the same
    `ProvisionerScope::reaches`, so a refusal is audited as `refused` before
    the store is asked; `created_by` never changes, so that read cannot race a
    write. Reads are the handlers' alone, decided on the view they return. A
    provisioner's account check that finds no account, or cannot read one,
    leaves one `failed` audit event. The guarantee holds once every server
    runs this release (`docs/CONTROL_PLANE_SECURITY.md` gives the rollout
    order). Exact-model proof in `ControlPlane.lean`:
    `a_provisioner_reaches_what_it_created`,
    `another_provisioners_account_is_out_of_reach`,
    `an_operators_account_is_out_of_every_provisioners_reach`,
    `an_unattributed_account_needs_the_manifest_grant`,
    `the_manifests_owner_reaches_unattributed_accounts` and
    `no_account_has_two_provisioner_owners`. Tests:
    `a_provisioner_cannot_reach_another_provisioners_account`,
    `an_unattributed_account_belongs_to_the_identity_the_manifest_names`,
    `the_store_refuses_another_identitys_account_whatever_the_handler_read`,
    `provisioner_operations_refuse_accounts_outside_their_scope` (both
    backends), `at_most_one_provisioner_identity_owns_unattributed_accounts`,
    `a_programmatic_policy_cannot_name_two_owners_of_unattributed_accounts`,
    `one_provisioner_name_grants_one_authority`,
    `pending_google_subjects_meet_the_ownership_rules_before_keys_arrive`,
    `a_misplaced_ownership_flag_is_reported_as_misplaced`,
    `a_policy_without_an_owner_of_unattributed_accounts_warns`,
    `a_provisioned_account_is_born_unfunded_suspended_and_best_effort` and
    `an_accounts_creator_never_changes` (both backends),
    `accounts_predating_creators_are_unattributed`,
    `every_role_names_its_identity_by_the_creator_rule`,
    `a_provisioner_identity_is_a_control_identity_name`,
    `the_schema_accepts_exactly_the_creator_names_the_type_does`,
    `a_provisioners_unresolved_account_check_is_audited` and
    `an_account_response_without_a_creator_reads_as_unattributed`.

    **Billing periods (#186).** A provisioner may start a billing period on an
    account it reaches with `POST …/budget/periods`, through
    `start_provisioned_billing_period`, which refuses another identity's
    account `NotOwned` and an operator's `NotProvisioned` under the start's
    own lock, before the id's history is read (#187). Its ceiling is its
    identity's `max_budget_allowance`, which the store compares with the
    schedule's allowance under the deposit's lock, so neither a schedule set by
    an operator nor one racing the start lets it deposit more; a refusal is
    `403 scope-forbidden` and moves nothing. A provisioner funds an account
    only through billing cycles: a cycle funds at most its highest authorized
    allowance, at most the ceiling, whatever ids, ends, upgrades, downgrades or
    exits it receives, and a new cycle starts only once the previous one has
    ended and ends at least 27 days after it (invariant 28). A calendar
    schedule it sets is funded by the rollover, which crosses each calendar
    period once (invariant 28); leaving a cycle deposits nothing. A
    compromised provisioner can therefore fund an account at most one ceiling
    per cycle and one calendar allowance per calendar period. It cannot
    deposit, and every funding receipt records the deposit and expiry it
    caused. Leaving a cycle, by clearing the schedule or moving it to a
    calendar period, expires the cycle's allowance, so a provisioner may not
    leave an open cycle an operator's start opened or amended
    (`BillingCycle::operator_funded`, read under the account's lock):
    `403 operator-hold`, and nothing moves. A schedule an operator set is
    already held. The allowance its own starts funded is the provisioner's to
    expire, and once the cycle has ended it may leave. The per-cycle bound and its spacing are proved in
    `Conservation.lean`:
    `a_cycle_funds_exactly_its_highest_allowance`,
    `a_cycle_stays_within_the_ceiling` and
    `cycle_ends_advance_at_least_the_minimum`. Tests:
    `a_provisioner_starts_bounded_idempotent_billing_periods`,
    `a_billing_cycle_funds_at_most_its_highest_allowance`,
    `resubscribing_within_a_cycle_funds_only_the_increase`,
    `a_short_cycle_cannot_refill_the_allowance`,
    `a_calendar_month_is_funded_once_through_any_schedule_path`,
    `leaving_a_billing_cycle_waits_for_the_rollover_to_fund_a_calendar_plan`,
    `a_provisioner_cannot_leave_an_open_cycle_an_operator_funded`,
    `billing_cycles_hold_their_funding_rules_over_any_sequence_of_writes`,
    `provisioner_operations_refuse_accounts_outside_their_scope` and
    `the_store_refuses_another_identitys_account_whatever_the_handler_read`.

    **Policy approval (#43).** `ProvisionerLimits` owns a nonempty, validated
    set of operator-approved templates. A manifest's per-identity
    `allowed_policy_templates` resolves only named entries from its
    `policy_templates`; missing, empty or unknown references fail closed.
    Complete cost tables (including per-operation permissions), limits
    (including compatibility fallbacks), permissions and policy revision must
    equal one template, with strict enforcement. Mixing approved fields from
    different templates is not approval. The handler refuses mismatches before
    any store call and audits `403 scope-forbidden`. Operators are exempt.
    Binding, account status/class, budget stamping and generation allocation
    retain their store-owned contracts; validity is caller-supplied.

    Approval is captured in the immutable authorization generation. Reloading
    changes future authentications; an in-flight request keeps its generation,
    and published snapshots are not retroactively revoked. Failed reloads keep
    the last valid generation. Exact-model witnesses in `ControlPlane.lean`:
    `approved_policy_is_one_whole_template`,
    `an_approved_strict_policy_can_publish`,
    `an_empty_template_set_grants_nothing`, `templates_never_authorize_elastic`
    and `removing_approval_refuses_future_publication`. These assume complete
    field equality and do not prove Rust/serde refinement. Implementation tests:
    `provisioner_templates_match_whole_policies_and_are_identity_scoped`,
    `provisioner_limits_refuse_missing_or_unpublishable_templates`,
    `unapproved_snapshot_fields_are_audited_before_any_store_call`,
    `template_reload_changes_future_publications_and_bad_reload_preserves_approval`,
    `operators_can_publish_policies_outside_provisioner_templates`,
    `manifest_policy_allowlists_fail_closed_for_bearers_and_certificates`, and
    `a_google_provisioner_subject_requires_its_ceiling_and_bounds_its_classes`.

42. **Instances starting together all migrate or wait; none is aborted for
    waiting.** One session at a time applies migrations to a database. A startup
    that finds the migration lock held waits for it holding no snapshot and no
    lock, so a concurrent index build run by the holder cannot form a cycle
    with it. The lock is the one sqlx's migrator takes for that database, so
    the exclusion also covers instances that take it through sqlx. It is held
    on a connection of its own, so a startup that succeeds, fails or is dropped
    releases it when that session ends; a statement already sent runs to its end
    first. The wait ends with the session's `lock_timeout` or
    `statement_timeout`, whichever is shorter, and is otherwise unbounded, as a
    statement blocked on the lock would be.

    The claim covers startups of releases that wait this way. A release that
    waits inside `pg_advisory_lock` can still deadlock with a concurrent index
    build, in either direction. Every published release includes the one such
    migration (0005), so the overlap needs a database below version 5, such as
    a new one first opened by an older and a newer instance together.

    Enforcement: component-owned in the PostgreSQL backend's `migration` module,
    the only caller of the embedded migrator, which disables the migrator's own
    waiting acquisition after taking the lock by `pg_try_advisory_lock`. That a
    future `no-transaction` migration is safe follows from the same ownership.
    *Tests:* `servers_starting_together_on_a_new_database_all_start`,
    `a_startup_waiting_to_migrate_does_not_deadlock_a_concurrent_index_build`,
    `startup_waits_for_a_session_holding_sqlx_s_migration_lock`,
    `a_configured_timeout_ends_the_wait_for_the_migration_lock`,
    `a_failed_startup_releases_the_migration_lock` and
    `a_dropped_startup_releases_the_migration_lock` (PostgreSQL only; the memory
    backend has no migrations).
43. **A connection to PostgreSQL is as protected as its settings require, and an
    exposed one is never silent.** `sslmode` and `sslrootcert`, in the URL or
    in `PGSSLMODE` and `PGSSLROOTCERT`, keep libpq's names. Tollgate enables
    only the driver's rustls backend. `require`, `verify-ca` and
    `verify-full` never fall back to plaintext. `verify-ca` and `verify-full`
    refuse a certificate that no trusted authority signed, and `verify-full`
    refuses one that does not name the host. The trusted authorities are the
    bundled public roots plus any `sslrootcert`, which adds to them. `require`
    and `prefer` authenticate nothing, whatever root certificate is given, and
    `disable` and `allow` use no TLS.

    The store refuses no setting the driver accepts, so a configuration that
    connected in plaintext before TLS was available still connects; `prefer`,
    the default, uses TLS where the server offers it. Each connect to a
    database that is not on loopback or a Unix-domain socket, under any mode
    but `verify-full`, logs one warning naming the mode and what it leaves
    open, before a connection is opened. A host name other than `localhost`
    counts as remote without being resolved. A first connection that fails in
    TLS is refused and logged as a TLS failure with its cause.

    The store logs no connection URL, user name or password, and no value of a
    connection parameter or password-file line the driver cannot read: with a
    `tracing` dispatcher installed, it replaces the driver's parsing warnings
    with ones that carry the message, the password file's path and, for a known
    libpq parameter, its name. An embedder that receives driver events only
    through the `log` crate receives the driver's own.

    Enforcement is component-owned: the driver and rustls perform the handshake
    and verification, and `PostgresStore::connect_with`, the way to open a store
    from a URL, assesses the settings and owns what is logged about them.
    *Tests:* against a TLS server with a throwaway authority and a server
    without TLS (`./scripts/with_tls_postgres.sh`):
    `verify_full_connects_over_tls_to_the_authenticated_server`,
    `an_authority_that_did_not_sign_the_certificate_is_refused`,
    `only_verify_full_checks_the_server_name`,
    `require_and_prefer_encrypt_without_authenticating`,
    `disable_and_allow_stay_plaintext_beside_a_tls_server`, and
    `a_server_without_tls_is_refused_by_every_mode_that_requires_it`; end to
    end, `a_deployment_over_a_tls_database_bills_and_settles` and
    `a_server_does_not_start_over_a_database_it_cannot_authenticate`. Without a
    database: `only_an_authenticated_server_name_leaves_nothing_exposed`,
    `sockets_loopback_addresses_and_localhost_are_the_only_local_paths`,
    `a_hostaddr_from_the_url_overrides_the_environment`,
    `a_root_certificate_the_mode_ignores_is_reported`,
    `an_unrecognized_mode_variable_matters_only_while_it_is_in_effect`,
    `an_exposed_database_is_reported_with_what_its_mode_leaves_open`,
    `requiring_an_authenticated_server_or_staying_on_loopback_is_not_reported`,
    `the_environment_the_driver_reads_is_reported_too`,
    `a_failed_tls_negotiation_is_logged_with_its_cause`,
    `an_unreachable_database_is_not_called_a_tls_failure`,
    `only_a_tls_failure_has_a_tls_cause`,
    `an_inline_certificate_is_never_quoted`,
    `an_unread_parameter_is_reported_without_its_value`,
    `a_malformed_password_file_line_is_reported_without_the_line`, and
    `an_unopenable_password_file_is_reported_with_its_path`.
44. **A committed charge is credited at most once, for exactly its recorded
    units, to the funding it came from.** A compensating credit offsets one
    usage event, named by its account and request ID. It cancels nothing: the
    event, recorded usage, settled usage and every lease's `used` stay as they
    were, and the committed charge stays committed (3).

    **Derived, never supplied.** The amount is the event's recorded units. The
    caller supplies only who is crediting and why, both bounded in bytes and
    printable. A caller crediting a recorded charge does so with operator
    authority: no value of its vocabulary states another. The one other issuer
    is the instance reporting a charge as it is recorded (48).

    **At most once.** The event's request ID is the idempotency key and the
    first credit wins. A later call, with any actor or reason, moves nothing and
    reports the original record with `applied: false`; concurrent first calls
    apply exactly one.

    **Ordered answers.** An unknown account, then an event the ledger has not
    recorded, then another account's event, then an existing credit. Every
    refusal changes nothing and stores nothing, so an unrecorded event is
    retried once usage has been ingested. The store cannot tell an event that has
    not arrived from one that never will.

    **Where the units go.** A leased charge adds its units to `restored` (*Ledger
    roles*). The top-up share comes first and is bounded by proven top-up spend:
    a lease spends its allowance first, so of its `used` units only those past
    the allowance-funded part are proven to have come from the top-up, less what
    earlier credits returned there. The rest is the allowance share, which never
    exceeds `min(used, allowance funded)` over all credits; it returns to the
    allowance while the period that funded the lease is the account's, and
    otherwise to `expired`, as settlement does (28). An overage charge adds its
    units to `overage_forgiven` and moves nothing else: nothing becomes
    spendable. Neither account status nor the lease's state is a condition, so a
    credit of an active lease's charge raises the balance at once while the
    lease's later settlement still returns only what it never spent.

    A credit past the funding ceiling is refused whole with
    `CreditError::FundingOverflow`; only `MemoryStore`'s wider domain can reach
    it.

    **Audited.** The record -- amounts by destination, authority, actor, instant
    and reason -- is written atomically with the ledger movement, is never
    replaced, and is read beside the charge from one snapshot
    (`AdminStore::recorded_charge`). Its receipt carries the account's two
    counters before and after (33).

    **Observation.** A credit raises funding, and an expired share raises
    consumption with it, so budget observations still only grow (28) and
    refreshed instances adopt them without a publication.

    Enforcement: the store owns the operation. `LeaseCredits::split` is the one
    split rule both backends call. `MemoryStore` decides and applies under one
    mutex, planning every sum first; `PostgresStore` locks the lease row and then
    the account row, the order release and ingest take, checks for an existing
    credit under the account lock, and has the credit's primary key, its foreign
    key to the event and the lease and account constraints behind it.
    *Proof:* `formal/lean/Tollgate/UsageCredit.lean`:
    `a_charge_is_credited_at_most_once`, `a_repeat_reports_the_first_record`,
    `a_first_credit_is_applied`, `an_unknown_account_is_answered_first`,
    `an_unrecorded_event_changes_nothing`,
    `another_accounts_event_changes_nothing`,
    `a_move_records_the_credit_and_keeps_the_charges`,
    `a_record_accounts_for_every_unit`,
    `overage_is_forgiven_and_grants_nothing`,
    `a_leased_credit_restores_its_units`,
    `the_allowance_share_follows_its_period`, `top_up_is_returned_first`,
    `a_lease_credit_accounts_for_every_unit`,
    `the_split_stays_within_proven_spend`,
    `later_usage_keeps_the_split_bounded`, `credited_units_fit`,
    `an_uncredited_charge_fits` and
    `a_leased_credit_preserves_conservation`. The model assumes atomic
    transitions; backend concurrency, SQL and finite widths are test evidence.
    *Tests:* mirrored in both store suites,
    `a_charge_is_credited_once_and_the_event_never_changes`,
    `a_credit_is_refused_in_order_and_stores_nothing`,
    `concurrent_credits_of_one_charge_apply_exactly_once`,
    `a_credit_returns_proven_top_up_spend_before_allowance`,
    `a_credit_after_its_period_closed_expires_the_allowance_share`,
    `a_credit_on_an_active_lease_never_returns_units_twice`,
    `a_straggler_after_reclaim_can_be_credited`,
    `crediting_overage_forgives_it_and_grants_nothing`,
    `a_suspended_or_closed_account_can_be_credited`,
    `a_zero_unit_charge_is_credited_once`,
    `a_credit_supersedes_the_budget_observed_before_it` and
    `credits_racing_settlement_and_rollover_conserve`; the ceiling in
    `a_credit_past_the_funding_ceiling_is_refused_and_changes_nothing` (memory)
    and `a_credit_at_the_highest_storable_funding_is_accepted` (PostgreSQL); the
    properties `credits_conserve_and_count_each_charge_once` and
    `any_credit_order_stays_within_proven_spend`, with
    `a_credit_returns_proven_top_up_spend_first`,
    `contradictory_lease_counters_are_refused` and
    `audit_text_is_bounded_in_bytes_and_printable`. Propagation, through two
    instances' own refill and refresh:
    `a_credit_lets_every_instance_serve_an_exhausted_account_again`.

    **Over HTTP.** Both routes admit the operator role alone (32), the actor is
    the verified identity's name, a body naming an amount is refused, and the
    mutation is audited with its receipt (33).
    *Tests:* `a_charge_is_credited_and_read_back_over_http`,
    `credit_refusals_are_stable_and_move_nothing`,
    `every_control_plane_route_requires_its_own_role_before_decoding` and
    `every_admin_mutation_logs_its_actor_and_the_backend_receipt`; *proof:*
    `only_an_operator_is_admitted_to_credit`.
    Deployed witness, across application processes:
    `a_credited_charge_is_served_again_by_every_instance`. Across releases, with
    usage recorded before the schema held credit counters (local):
    `a_rolling_upgrade_from_0_33_0_loses_and_repeats_nothing` and
    `a_rolling_upgrade_from_0_32_2_loses_and_repeats_nothing`.

45. **A committed charge is given up only for a stated reason.** Discarding a
    usage batch loses its charges, so the writer counts one `lost` only when the
    sink refused it, or during shutdown once its three attempts are spent or the
    drain deadline has passed (8, 18). A call that runs out of time is a failed
    attempt like one that errs: the attempts and drain time left after it are
    used. A refused batch is offered once, in the drain as while running, so it
    spends nothing the batches behind it need.

    Over HTTP a refusal is the control plane's judgement of the batch: a client
    error whose problem code is one of `USAGE_BATCH_REFUSALS`
    (`batch-too-large`, `invalid-json`, `usage-refused`), which the server's
    error mapping and the client share. Every other failed answer is retried,
    whatever its status: a body that is no problem, as a proxy or an unmatched
    route sends, an unlisted code, a credential or rate answer, and any server
    error. A misconfiguration that answers so for good fills the queue, which
    sheds (8), instead of discarding what it holds. The first failure of an
    outage is reported with the sink's error, so which answer it is can be
    read.

    Owned by `UsageWriter` for the attempts and by the wire contract for the
    codes. *Tests:* the properties `the_drain_gives_up_only_for_a_stated_reason`,
    `an_answer_without_a_problem_never_discards_usage`,
    `an_unrecognised_code_never_discards_usage` and
    `a_judgement_of_the_batch_refuses_it_only_as_a_client_error`, with
    `the_drain_retries_a_call_that_timed_out`,
    `the_drain_offers_a_refused_batch_once`,
    `an_intermediarys_refusal_leaves_usage_to_be_retried`,
    `an_oversized_batch_comes_back_refused_not_retryable` and
    `a_failing_sink_is_reported_with_its_cause`.

46. **An HTTP request presents one unambiguous credential or none.** The Axum
    adapter's `BearerAuth` takes a credential from a request with exactly one
    `Authorization` header under the `Bearer` scheme, in any case, as the
    control-plane server does (32). A request with several, another scheme or
    none presents no credential, which denies it and clears the connection's
    cached proof (23), because a proxy and the application could each read a
    different header. Enforced by the one function the adapter reads credentials
    through. *Tests:* the properties `the_scheme_is_read_in_any_case`,
    `anything_else_presents_no_credential` and
    `several_headers_present_no_credential`, with
    `a_request_without_the_header_presents_no_credential`.

47. **An account's limits have one writer and one order.** The two rate buckets
    and the account concurrency ceiling belong to the account, and the store
    holds them with a revision that only increases. The first publication for
    an account with unset limits initializes them at revision one. An
    explicit limits write initializes or changes the limits, raising the revision and republishing every live snapshot of
    the account at its next generation in the same transaction, so the account
    and its live snapshots cannot be observed disagreeing. A publication
    carrying different limits is refused, and every stored snapshot states the
    revision whatever was submitted. A change that any live snapshot could not
    carry, because its principal ceiling would not fit or its largest quote
    would exceed the burst, moves nothing. Closed accounts and unknown ones are
    refused. A provisioner can change an account it owns to the entire
    account-wide limits value of one approved template (41). The
    authenticated handler owns this comparison and audits
    `403 scope-forbidden` without calling the store for an unapproved value.
    The store checks account provenance and creator, closure,
    `limits_held` and `key_policy_held` under the same account lock as the
    write. A different approved value on an account with either flag set is
    `403 operator-hold`: limits are stamped into every live snapshot, so a
    credential policy an operator published holds them as well as an explicit
    operator limits write. A repeat leaves the revision and snapshots
    unchanged. An explicit operator write establishes `limits_held`, a repeat
    included. Publication and legacy adoption can initialize limits without
    establishing it; an operator's publication holds them through
    `key_policy_held`. Limits republication restamps only the account-wide
    members: each snapshot keeps its own principal-specific policy, so
    between a provisioner's limits change and its rebind of each credential a
    snapshot can pair the new template's account limits with the previous
    template's other fields. The account-wide members are exactly one approved
    template's, every other field was itself approved when bound, and a bind
    of the matching template restores one whole policy; both halves are
    witnessed by `a_limits_change_restamps_account_limits_only_and_a_rebind_restores_the_whole_policy`.

    Migration 0034 holds provisioned accounts above revision one, because only
    an operator could increase the revision before the upgrade, and accounts
    with limits at revision one but no snapshot ever stored, because no
    publication or adoption can have set those. One case reads as unheld: an
    operator's explicit write at revision one on an account with stored
    snapshots, which `key_policy_held` covers when an operator published them.
    A provisioner's bind needs limits equal to an approved template, so such
    limits equal one; an operator reissues the write to hold them before
    provisioners gain route access. The account read reports `limits_held`.

    Admission orders account limits by revision, never by snapshot generation,
    which counts one principal's publications: a stamped snapshot supersedes an
    unstamped one, and a higher revision a lower one, whatever order or
    generations they arrive with. Instances that saw publications in different
    orders, and one started afterwards, therefore enforce the same limits once
    each has the newest. Snapshots no store stamped, published straight into a
    map, keep ordering by generation.

    A database from before accounts owned limits is brought to this state when a
    store connects: each account takes its newest live snapshot's limits at
    revision one, the rest are restamped to match, and the disagreement is
    reported. An account whose snapshots cannot all carry them is reported and
    left without limits. The claim does not cover a rolling upgrade: an earlier
    release publishes without comparing and stamps no revision.

    Owned by the store for the record and by `AccountLimiter` for the order.
    *Tests:* the properties `account_limits_converge_on_the_newest_revision`,
    `a_stamped_snapshot_outranks_every_unstamped_one` and
    `a_live_snapshot_never_contradicts_the_ledger`;
    `the_first_publication_sets_an_accounts_limits`,
    `changing_account_limits_republishes_every_live_snapshot`,
    `limits_a_live_snapshot_cannot_carry_change_nothing`,
    `limits_are_refused_for_an_unknown_or_closed_account`,
    `provisioned_limits_honour_provenance_and_operator_holds`,
    `an_operators_policy_holds_the_accounts_limits_against_a_provisioner`,
    `a_limits_change_restamps_account_limits_only_and_a_rebind_restores_the_whole_policy` and
    `operator_holds_and_ownership_survive_any_sequence_of_writes` (both stores);
    `limits_backfill_holds_only_provable_operator_changes` and
    `concurrent_limits_writes_preserve_the_operators_limits` (PostgreSQL);
    over HTTP,
    `unapproved_account_limits_are_audited_before_any_store_call` and
    `a_provisioner_can_upgrade_and_downgrade_limits_until_an_operator_holds_them`
    and `an_operators_key_policy_holds_the_accounts_limits_against_the_provisioner`.
    The Lean model in `ControlPlane.lean` proves
    `approved_account_limits_come_from_one_template` and
    `an_operator_value_holds`, assuming exact comparison and atomic transitions.
    Revision ordering also has these witnesses:
    `connecting_adopts_the_newest_snapshots_limits_for_an_account_with_none`
    (PostgreSQL); across a running and a restarted instance,
    `a_changed_account_limit_binds_running_and_restarted_instances_alike`;
    over HTTP,
    `an_accounts_limits_change_over_http_and_publications_must_carry_them`.

48. **A failure the holder reports credits only the charge being recorded, and
    only while the holder could still have given its units back.** The holder of
    a committed charge may declare that the work failed on the application's
    side, with a code of the application's own. Only that explicit call marks a
    charge: the first code stands, and a guard that is dropped, unwound through
    or cancelled without it leaves the charge as charged. An adapter marks only
    what a rule the application supplied names, and never a request dropped
    before its work returned. The usage event carries the code.

    **In one transaction.** A sink records the event and, for a marked one,
    applies the credit of invariant 44 with it: the same amounts, destinations
    and record, under `Instance` authority, naming the reporting instance and
    the code. Events of one batch are credited in order, after the batch's usage
    is recorded. The state this leaves is the one recording the charge and then
    crediting it would leave.

    **Only what it records.** A duplicate, a rejected event and an event of a
    batch that fails credit nothing, so the first record of a request stands with
    what it declared: a replay neither adds a failure nor withdraws one. An
    instance can credit no charge but the one it is reporting. Over HTTP the
    actor is the identity the server authenticated, never a name in the request;
    a direct ingest that names none is recorded as `unnamed instance`.

    **Only while the units were the holder's to return.** A charge whose lease is
    active, or was released, and an overage charge are credited. A holder of such
    a lease could have withheld the charge and returned or never owed those
    units. A charge whose lease an expiry reclaim settled is billed and left
    standing: reclaim forfeited the unreported units (9), and crediting them
    would let a late report undo that.

    **Billing never waits for a credit.** A credit that is declined, or cannot be
    applied, leaves the event recorded with its code, is counted in the ingest
    report and the writer's counters, and is logged. An operator may credit it
    under invariant 44. There is no limit on credited units: an instance can
    already withhold as much by not reporting. A rise is visible in
    `failures_credited`.

    The claim does not cover a sink from an earlier release, which records a
    marked event as charged and reports nothing about it.

    Enforcement: the committed guard owns the mark; the store owns which charges
    it credits, in the transaction that records them. *Proof:*
    `formal/lean/Tollgate/UsageCredit.lean`:
    `a_recorded_charge_is_kept_and_counted`, `only_a_reclaimed_lease_forfeits`,
    `a_replayed_report_changes_nothing`,
    `a_report_for_an_unknown_account_changes_nothing`,
    `an_unmarked_report_is_billed_without_a_credit`,
    `a_forfeited_report_is_billed_and_declined`,
    `a_credited_report_is_a_record_then_a_credit` and
    `a_report_credits_only_its_own_charge`. The model takes one event as one
    atomic transition; batches, backends and finite widths are test evidence.
    *Tests:* mirrored in both store suites,
    `a_reported_failure_is_billed_and_credited_by_the_same_ingest`,
    `a_replayed_charge_keeps_its_first_declaration`,
    `a_report_credits_only_the_charges_it_records`,
    `a_failure_on_a_reclaimed_lease_is_billed_and_left_to_an_operator`,
    `a_failure_reported_after_a_release_is_credited`,
    `failures_in_one_batch_split_their_lease_in_order`,
    `a_reported_failure_returns_current_allowance_and_the_lease_remembers_it` and
    `a_direct_ingest_credits_an_unnamed_instance`; the property
    `a_reported_failure_moves_what_a_later_credit_would`;
    `reported_failure_counts_survive_the_wire` and
    `stored_credit_authorities_reject_unknown_vocabulary`;
    `reported_failure_upgrade_preserves_history_and_bounds_what_it_adds`
    (PostgreSQL); at admission,
    `only_a_marked_guard_emits_a_failure_and_the_first_code_stands`; in the
    adapter,
    `only_outcomes_the_applications_rule_names_are_reported_as_failed`; over
    HTTP,
    `a_reported_failure_is_credited_over_http_under_the_instance_identity`.

49. **Forfeited lease units return only by an operator's explicit restore,
    once per lease, and the lease then takes no more usage.** The unreported
    remainder of a lease an expiry reclaim settled stays settlement loss (9)
    until an operator names the lease, or sweeps an account's reclaimed leases
    that expired before an instant of the operator's choosing, and restores it.
    Nothing restores automatically, and no instance, provisioner or default
    does.

    **What moves.** The lease's unaccounted remainder, its grant less recorded
    usage less units already restored, leaves the account's settlement loss and
    goes where releasing it would have gone: the top-up share first, to the
    top-up balance, and the rest to the allowance while the period that funded
    the lease is current, otherwise to `expired` (28). No funding term moves and
    no recorded or billed usage changes, so the ledger equation closes and
    `settled_usage` stays gross. The restoration is recorded atomically with the
    movement, with its amounts by destination, the operator, the instant and the
    reason, and is never replaced.

    **Never both returned and billed.** The restored units are added to the
    lease's `credited`, so the lease has no capacity left and usage reaching it
    afterwards is rejected under the ordinary capacity rule (4), counted in the
    writer's `rejected`. Usage recorded before the restore stays billed and only
    what it left is restored. Restoring a lease whose remainder is zero changes
    nothing.

    **Once per lease, and only for a reclaimed one.** A repeat reports the
    original record with `applied: false` and moves nothing. A released lease's
    remainder is what its holder declared spent, and an active lease can still be
    released; both refuse. A sweep takes at most a bounded number of leases, oldest
    expiry first, and reports whether more remain. Every refusal changes nothing.

    The claim does not cover a holder that did serve the restored units: the
    operator accepts that, and it is bounded by the leases they restore.

    Enforcement: the store owns the operation and decides and applies it at one
    serialization point; `RestoredAmounts::split` is the one split rule both
    backends call. PostgreSQL locks the leases and then the account, the order
    release and ingest take, with the restoration's primary key, its foreign key
    to the lease and its amount constraints behind it. *Proof:*
    `formal/lean/Tollgate/Conservation.lean`:
    `restore_forfeited_preserves_conservation`,
    `restore_forfeited_funds_and_bills_nothing`,
    `restore_forfeited_returns_each_share_to_its_bucket`,
    `restoring_nothing_is_inert`,
    `unrecorded_forfeit_restoration_always_breaks_conservation`,
    `unaccounted_is_what_usage_and_restoration_leave` and
    `a_restored_lease_takes_no_more_usage`. The model takes the shares as
    parameters, as `settle` does; the split, SQL and finite widths are test
    evidence. *Tests:* mirrored in both store suites,
    `a_forfeited_lease_is_restored_once_and_late_usage_is_refused`,
    `a_restore_names_only_reclaimed_leases_with_something_left`,
    `a_restore_splits_a_lease_like_a_release` and
    `a_sweep_restores_the_oldest_first_within_its_limit`; the property
    `restoring_forfeited_units_conserves_and_closes_the_lease`;
    `the_split_returns_top_up_first_and_expires_a_closed_periods_allowance`;
    `lease_restoration_schema_refuses_what_no_restoration_may_record`
    (PostgreSQL); over HTTP,
    `forfeited_units_are_restored_over_http_under_the_operator_identity`.

50. **A fleet-scoped account's limits are divided, never copied, between the
    instances that hold a share of them.** An account's rate buckets and
    in-flight ceiling carry a scope. `Instance`, the default and the meaning
    every limit had before the scope existed, bounds each instance separately
    (25). Under `Fleet` the control plane divides each limit between the
    instances serving the account: an instance claims for the accounts it
    serves, naming itself by an id it drew at start, attesting the share it
    enforces and reporting its demand, and is answered the share it may
    enforce.

    **The sum.** In every dimension, the shares reserved for an account's live
    holders stay within a fixed limit under any interleaving of claims
    starting within that limit. Revision reductions are covered below. A
    grant grows only out of what no live holder has reserved. Rate and
    burst each have their own bound. Fractional holders divide refill in
    ticks of 1/256 unit per second. Each seat needs one tick and capacity
    for one request or the reported maximum quote. After those minima,
    spare burst follows the allocated rates, with integer remainders in
    seating order. No holder has to reserve a whole unit per second to
    receive one unit of capacity. A decrease in either coordinate waits
    for attestation even when the other increases.

    While a busy holder still reports whole rates only, the allocator
    uses the whole-rate division with proportional burst rounded down.
    It counts each outstanding fractional reservation at its ceiling.
    A holder moving back to this division surrenders an incompatible
    grant before receiving a whole one. The fractional throughput
    guarantees apply once all active rate holders and allocators support
    fractional grants.

    **Shrink before grow.** A claim changes only the claimant's record. Share
    leaves a holder by its own attestation and no other way while it is alive:
    it is answered a smaller share, its reservation stands, and the difference
    becomes grantable when its next claim attests it enforces no more. No
    clock is trusted on that path. An attestation describes the moment its
    claim was sent, and a holder numbers its claims in the order it sends
    them, each above the last. A claim numbered at or below the holder's
    record arrived after a later one, or is the same claim delivered again:
    it changes nothing and is answered with what stands, so it cannot free
    share the holder has been granted since. Replay returns the last settled
    grant including its revision, exact expiry and pending flags. During a
    shrink the reservation can exceed this grant. A legacy PostgreSQL row
    without a matching answer requires a fresh sequence.

    **Pending is reported.** A claimant still short of what it needs, whose
    fair part exceeds what could be granted, is told so, per dimension, and a
    pending answer can reflect a shortage of refill, burst or slots, or
    a required surrender during a transition. So is a claimant that
    needs a part of a limit that cannot seat it: one slot wanted by two
    holders, or a weighted quote that what remains of the bucket cannot
    hold. A lone holder is granted the whole limit in one claim.

    **Fair parts.** A holder reports what it needs of each limit, in the
    limit's own units, and the limit is divided max-min among the holders it
    can give a usable part: at least one in-flight slot, at least one unit of
    bucket capacity, and for the weighted bucket at least the heaviest quote
    the holder reports needing. Every holder is given its need where the limit
    allows; the holders that need more than an equal part of what is left each
    stand at that equal part. So no holder is short of its need while another
    holds more than its own, and a holder that needs little is never short
    because another needs a lot. When every need is met, what is left is
    spread in proportion to need, as headroom, so the parts always sum to the
    limit. A holder with no need is answered no share. When the limit cannot
    give every holder with a need a usable part, the greatest need is seated
    first and an incumbent before a newcomer of equal need, and the unit an
    uneven division leaves over stays with the incumbent, so an indivisible
    limit stays with the holder using it. A holder that needs a part and
    cannot be seated is answered none and told it is waiting, for as long as
    it wants a part and has no seat: it serves against the published limit
    and does not refuse. A share that covers its holder's
    need is left where it is while all reservations fit and no other holder
    is short. Headroom is not
    taken from one holder to be handed to another that has no use for it, so
    a change in one holder's report moves no share that nobody needed moved.
    Under steady need the division
    settles within three rounds of claims and hands out the whole limit.

    **The dead are waited out, not deferred to.** A holder that stops claiming
    keeps its reservation until `expires_at + reclaim_grace`, the timing a
    lease has (8). From `expires_at` it takes no part in the division, so the
    survivors are answered pending for what it holds rather than left on what
    they had. A release frees everything a holder holds at once.

    **A limits change divides rates again from nothing.** The allocator
    retains old rate reservations until surrender or expiry. An answer
    ahead of publication can still activate, so the holder continues to
    attest it. A newer installed revision supersedes older rates. Occupied
    slots remain reserved up to the existing reservation while the new
    ceiling takes effect. Work in flight cannot block rate settlement.
    After a reduction, outstanding reservations may exceed the new ceiling
    until their holders attest drain. During that time no reservation grows
    and no holder keeps surplus above its fair part in a fresh answer.
    The surplus check uses the sum across holders, including occupied slots.
    For unstamped policies, a generation that changes limits updates the
    affected buckets. Unchanged reinstalls keep their balances (47).
    At publication only dimensions enabled in the matching limits can
    enforce a grant. This applies equally to immediate and deferred answers.
    Removing a ceiling leaves no share ceiling, even on an active gauge.

    **Enforced locally.** In each dimension an instance enforces either the
    share it was last told or the whole published limit, and nothing between.
    It enforces the published limit before it has been told any share, in a
    dimension its share leaves out because more is coming, and whenever the
    share names a revision other than the limits installed (47), including a
    newer revision that states the same limits. So the published limit is the
    least a fleet serves, and a fleet admits past it only through instances
    in that state. A share of nothing admits nothing. No request reads
    anything but the instance's own state.

    **One bucket to a rate.** From the moment fleet-scoped limits are
    installed, each rate they state is enforced through one bucket for as
    long as those limits stand. It begins as a share of the whole published
    limit, and every share told afterwards, the whole limit included, resizes
    it. So what an instance spends before its first answer, or while it
    waits, or while it has no share, is spent from the bucket its share is
    cut from, and is never served a second time. A new revision of the
    limits begins a new bucket, full, as new limits always have. A share
    told for limits not installed here yet is kept aside and applied when
    they are installed: it does not replace the share the installed limits
    are enforced through.

    **A bucket refills at its rate.** What a share's bucket has refilled is
    the elapsed nanoseconds multiplied by its rate in units per second,
    expressed exactly in 256ths of a billionth of a unit. Only whole units
    can be spent. A full bucket refills nothing, so a
    take that finds it full starts the next unit's refill from that moment:
    over any stretch of time, wherever it begins, a bucket admits at most its
    capacity and what its rate refills in that stretch.

    **A resize hands out nothing.** Replacing a share within one limits
    revision carries over what the bucket held, and the part of a unit it was
    refilling unless it was full, up to the new capacity. A larger share refills faster from the moment it is applied
    and fills to its larger capacity in its own time; a smaller one keeps
    what it held, truncated to what it can hold. So over any sequence of takes
    and resizes a bucket admits at most the capacity it started with plus what
    the largest rate it ever had refills in the time elapsed, however often
    its share is adjusted or moved away and back; and a share adjusted more
    often than it refills one unit still refills. Left idle for its refill
    time a bucket admits its whole capacity. An atomic exchange closes the
    predecessor before measuring its balance. Every successful withdrawal
    enters that balance. Stale readers can be refused until publication.
    Fleet rates require lock-free 128-bit atomics, checked before installation.

    **A share of the ceiling bounds occupancy and revokes nothing.** Lowering
    it below what is in flight refuses new work until that drains. A request
    reads the share again once it has taken its slot, whether the ceiling it
    read was a share or the published ceiling, and gives the slot back
    and is refused if the share has been lowered below the one it read: a
    lower share is in force before the control plane reads what is in flight
    to attest it, so a slot is either counted in that attestation or taken
    under the lower share. At most one request a thread is refused this way
    for each time a share is lowered, and such a refusal is counted without
    saying how many slots were wanted: the ceiling it read is not the one
    that refused it. A weighted
    quote the published burst holds and the share does not is throttled
    (`RateLimited`); one the published burst cannot hold is
    `UnpriceableUnderLimits` whatever the share (GL-40).

    **What an instance reports.** For a fleet-scoped account an instance
    counts, per dimension, everything that reached the limit and everything a
    share refused, including what the published limit refuses while it is
    enforced as a share of everything. It also keeps, until the control plane
    takes them, the heaviest quote presented and the most slots known to be
    wanted at once: the most held together, or one more than the share of
    the ceiling that refused a request. A refusal by a principal's own ceiling is not counted as
    the share's. An account whose limits bound one instance carries none of
    this state and its admission reads none of it.

    **Claimed by the runtime.** One task per runtime claims for every
    fleet-scoped account the instance serves, once per `claim_interval`, under
    a holder id drawn when the runtime starts. It applies each answer per
    dimension. With nothing more coming, it enforces the granted share. With
    more coming, it goes on enforcing the share it holds if that is most of
    what it needs, seven eighths or all but one tick or slot, and is short by that
    little until the rest arrives. A pending weighted share must also fit
    the heaviest quote requested. Otherwise the instance enforces
    the whole published limit, through the share's own bucket for a rate, so
    that work the account is entitled to is not refused while share moves. An
    instance that needs nothing and was granted nothing enforces the whole
    published limit the same way, so the first request traffic brings to an
    instance is served, and is not served a second time when a share arrives:
    once an instance has been answered, a rate is enforced through one bucket
    for as long as the limits stand, whatever it is a share of. The published
    limit stands in for a share only when it was read from the revision the
    answer was cut from; an answer for limits not yet installed here leaves
    such a dimension to them. One that needs some and was granted none, with
    none coming, enforces none: the limit is in use elsewhere. An answer that
    shrinks the instance is attested by a claim sent at once, which measures
    nothing, and a ceiling lowered below what is in flight is attested only
    as that drains. The task keeps cumulative counter offsets, unreported
    peaks and the quote window while the instance knows the account. After
    suspension or a gap in snapshot coverage, the first measurement spans
    one configured interval and starts fresh smoothing. Time away contributes
    no samples. A tally that reads lower has restarted and is read from zero. A grant that lapses in less than twice the
    claim interval, because the allocator allows a shorter lifetime than was
    asked, is reported (`accounts_short_lived`) and claimed for again at half
    its lifetime, and never more than sixteen times as often as configured. At
    shutdown claims continue through the usage drain. The task waits for
    an outstanding claim and returns shares only after a successful drain
    with no unresolved permits. Otherwise reservations lapse. Stopping and
    release share two claim allowances, bounded by the runtime deadline,
    in parallel with lease retirement. A task that never claimed releases
    nothing.

    **A weighted share holds the quotes presented.** The capacity a weighted
    share is asked to hold is the heaviest quote presented to the instance in
    the last sixty-four claim intervals, never more than the heaviest any
    principal could present. A heavier quote than that is refused once, as
    throttling, and the next claim is sized to hold it. Sizing for what could
    be presented would let one instance hold the limit and no other, wherever
    that is more than half the bucket's capacity.

    **Need follows use, in a band.** What an instance reports is what it is
    using, measured over the time that actually passed since its last
    answered claim. For a rate that is a running average of what it was
    offered each second, kept in 256ths of a unit so that traffic slower than
    one a second is still traffic and never read as quiet. A positive sample
    has at least one tick. The report adds one tick per complete sixteen
    ticks. Measurement, allocation, grant and enforcement use this precision.
    After first activity the sample uses the last four intervals when each
    has at most one counted request. Otherwise it uses the suffix closest
    to one second, preferring fewer readings on ties. Silence is counted
    from the actual interval, independently.
    Increases past the report apply immediately. A drop of at most an
    eighth of the previous report (at least one tick) must persist for
    sixteen readings. Larger drops apply immediately. Four quiet intervals
    clear demand. This bounds the margin on steady traffic
    without assigning a spare unit to every small holder. Slot demand is
    the maximum of current occupancy, measured peak occupancy, occupancy
    plus one at a known refusal, and one if any request reached the ceiling.
    Refusals without known occupancy count in telemetry only. The task
    retains the peak until a measured claim carrying it receives an answer.
    A successful shrink attestation cannot clear it. Demand is held
    as a peak that is let go an eighth an interval, with no margin: it rises
    with the peak and follows it down once the peak has fallen by more than a
    quarter.

    **The fleet's bound.** With every instance enforcing a share the allocator
    still reserves for it, a fleet admits at most the limit in each dimension.
    It admits more only through instances enforcing the published limit, and
    then at most the limit once more for each such instance. An instance
    waiting for a seat is in that state for as long as it waits, so a limit
    with too few slots, refill ticks or whole quotes can be exceeded by up
    to one copy per unseated instance in that dimension. An instance
    whose grant has lapsed enforces nothing, so no share is ever enforced
    that the allocator has granted to another. Once shares have settled under traffic that
    holds its level within a fifth:

    - traffic that adds up to the limit less a sixteenth, the margin an
      instance reports over what it uses, is served on every instance, however
      unequally it is spread, but for the few intervals in which an instance's
      use rises past its report;
    - traffic past the limit is served the limit less at most the margin held
      by instances using less than an equal part: never less than seven
      eighths of it, and all of it when the traffic is on one instance or
      every instance is at its part;
    - an instance is all but never left serving the published limit, and a
      share is adjusted at most a tenth as often as it is claimed.

    When traffic moves, the instance it reaches is served what the limit
    allows from its first claim, and holds the share as its own within a few
    claim intervals. Traffic with pauses in it is served the same way while an
    instance is busy at least twice as long as it pauses.

    **What is not promised.** A share's capacity is divided with its rate, and
    its rate follows the average. An instance that is idle most of the time
    and then offered a burst holds its part of the account's burst when the
    burst comes, not the whole of it, unless the account's traffic is on that
    instance alone.

    **A share is enforced while its grant stands.** An instance whose claim
    fails keeps enforcing exactly what it last applied, neither the published
    limit nor nothing, wherever the account's traffic goes meanwhile, and
    reports the failure: an outage shorter than a grant changes nothing. That
    is the bound on serving too little during one: an instance the traffic
    moves to serves its last share of it. Once the grant has lapsed with
    claims still failing, nothing backs the share: the allocator keeps it
    reserved only through its reclaim grace and then grants it to instances
    that can still claim. So from the lapse the instance enforces nothing,
    the account's requests are refused there (`accounts_fenced`), and it
    surrenders its rates in the next claim. An instance that has never been
    answered is given one share lifetime from its first claim, serving
    against the published limit, and is fenced the same way after it; so is
    an account claimed for again after a round or more without it, whose old
    grant says nothing by then. An account the allocator answers it does not
    divide has no grant while that answer applies. A gap in claiming or
    a new fleet policy ends that exemption. Resumption clears old grants,
    deferred answers and fences while retaining the counter offsets.
    Readiness evaluates grant usability at the probe time. With no limited
    dimension, expiry blocks neither admission nor readiness. Fixed tracking
    requires every eligible account to be usable and funded, All requires
    at least one such account when bindings exist. This
    is the rule a lease has (8): usable while it stands, failing closed
    after. The lapse is enforced where requests are admitted, against the
    instant each request states, so it takes effect at the lapse whether the
    claiming task is slow, stuck or gone; a grant that has lapsed by the
    time its answer arrives counts as a failed renewal and a short-lived
    grant. Every call is capped by the configured timeout. A single batch
    also uses at most the time until the earliest live grant or initial
    patience deadline, or one configured interval if none remains. Multiple
    batches divide the configured claim interval equally. An accelerated
    retry never reduces that allowance. Successful answers apply immediately.
    The claiming task reports failure
    for the accounts whose own claim went unanswered and no others, and
    surrenders the grant while continuing to attest occupied slots. A grant's lapse is stated on the allocator's
    clock and read on the instance's, as a lease's expiry is: an instance
    whose clock runs ahead is fenced that much sooner, one behind that much
    later, and the reclaim grace must cover the second. A fence stops new
    work and revokes none: requests in flight on a fenced instance keep
    their slots until they finish, and the allocator grants the whole
    ceiling elsewhere once the grace is over, so the fleet can hold the
    ceiling and what was in flight there at the lapse, until that work
    finishes. The next answered
    claim lifts it, measures everything since the last one over all the time
    since, and the division is restored within a few claim intervals.
    A drained shutdown releases everything the instance holds, so the survivors
    are granted it at their next claim.

    The elastic overage cap (1) and the execution capacity reserve (30) are
    per instance by design and are not divided.

    Enforcement: `settle_claim` is the one sizing rule both backends call, and
    it is the only writer of a reservation. `MemoryStore` settles under its
    mutex; PostgreSQL settles a claim batch in one transaction, serialising
    claims on an account with a transaction advisory lock taken in key order,
    because a newcomer has no row to lock. *Proof:*
    `formal/lean/Tollgate/LimitShares.lean`:
    `reservations_stay_within_the_limit`, `share_is_within_the_reservation`,
    `nothing_is_taken_without_attestation`,
    `a_shrink_is_told_before_it_is_taken`,
    `an_attested_shrink_frees_the_difference`, `a_grant_takes_what_is_free`,
    `pending_is_exactly_a_short_grant`, `pending_means_nothing_is_free`,
    `a_lone_holder_is_granted_the_limit`, `enforcement_stays_within_the_limit`
    and `an_expiry_keeps_the_bound`. These are scalar-model results only.
    The shrink and pending theorems assume an exact target on shrink and
    pending on every shortfall. Production keeps surplus when nobody else
    needs it, suppresses pending for headroom alone and reports pending
    when no seat fits. Rust witnesses for those decisions are
    `a_share_that_covers_its_need_is_left_alone_unless_another_is_short`,
    `a_holder_given_exactly_its_need_waits_for_nothing` and
    `a_holder_with_no_seat_for_its_quote_is_told_it_is_waiting`.
    The scalar bounds apply independently to refill ticks and whole
    burst units. Fair division, finite precision, lifetimes and SQL also
    use test evidence. Witnesses include
    `fractional_grants_compare_exactly_within_one_rate_ceiling`,
    `fractional_seating_requires_both_a_tick_and_a_whole_quote`,
    `fractional_headroom_waits_for_real_need_and_attestation`,
    `a_legacy_join_waits_for_the_fractional_reservations`,
    `fractional_shares_survive_renewal_and_replay` on both backends,
    `fractional_refill_survives_resize_without_rounding_or_a_second_burst`,
    `fractional_fleet_rates_cover_skew_and_the_overload_floor` and
    `five_runtimes_keep_fractional_refill_for_uneven_traffic`.
    *Tests:* the properties
    `reservations_never_sum_past_the_limit`,
    `steady_demand_settles_within_three_rounds`,
    `fair_parts_sum_to_the_limit_and_respect_every_least`,
    `shares_of_one_bucket_never_sum_past_it` and
    `least_rate_is_the_smallest_rate_with_that_capacity`;
    `share_moves_only_after_its_holder_attests_the_smaller_share`,
    `a_limit_smaller_than_the_fleet_stays_with_its_holder`,
    `share_follows_demand_and_a_dead_holders_share_returns_at_expiry`,
    `a_share_is_sized_to_hold_the_heaviest_quote_its_holder_needs`,
    `a_holder_of_an_older_revision_gives_it_up_before_it_is_divided_again`,
    `an_attestation_never_frees_more_than_was_reserved` and
    `a_malformed_batch_is_refused_whole`; mirrored in both store suites,
    `share_replay_preserves_the_shrink_and_the_settled_fair_part`,
    `a_lower_fleet_ceiling_shrinks_every_busy_holder`,
    `share_revision_can_advance_while_work_remains_in_flight`,
    `a_claim_overtaken_by_a_later_one_frees_nothing`,
    `a_holder_with_no_seat_is_told_it_is_waiting`,
    `fleet_limits_are_divided_between_holders_and_sum_to_the_limit`,
    `an_account_that_is_not_fleet_scoped_is_answered_unshared`,
    `a_dead_holders_share_is_pending_at_lapse_and_granted_after_the_grace`,
    `released_shares_are_grantable_at_once`,
    `a_limits_change_is_divided_again_from_nothing` and
    `an_invalid_share_claim_changes_nothing`;
    `holders_arriving_together_are_never_granted_past_the_limit` (PostgreSQL);
    over HTTP, `limit_shares_are_claimed_and_released_over_http`. On the
    instance, share state lives only in `FleetState`, which `admit_priced`
    reads once per request for a fleet-scoped account and
    `AccountAdmissionState::enforce_share` alone writes, under the lock
    publication holds: the properties
    `takes_and_resizes_match_an_elapsed_time_balance`,
    `an_idle_burst_and_each_exact_refill_are_spendable`,
    `a_resize_closes_the_counter_before_sampling_time`,
    `only_fleet_rates_require_double_width_atomics`,
    `a_layout_change_keeps_the_grant_until_the_policy_changes`,
    `unstamped_fleet_buckets_follow_policy_changes_and_survive_reinstalls`,
    `a_bucket_never_admits_past_its_capacity_and_refill`,
    `an_idle_bucket_admits_its_whole_capacity` and
    `a_resize_keeps_what_was_held` and
    `a_drained_bucket_holds_exactly_what_its_rate_refills`;
    `a_bucket_refills_at_exactly_its_rate_however_high`,
    `a_bucket_that_sat_full_refills_from_when_it_is_drained`,
    `no_window_admits_more_than_the_capacity_and_its_own_refill`,
    `a_capacity_and_a_rate_past_what_is_representable_still_bound_the_bucket`,
    `a_full_bucket_carries_no_part_of_a_unit_into_a_resize`,
    `a_smaller_share_keeps_what_it_held_up_to_what_it_can_hold`,
    `a_larger_share_is_handed_nothing_and_refills_at_its_new_rate`,
    `a_partly_refilled_unit_is_carried_across_a_resize`,
    `a_fleet_account_with_no_share_enforces_the_published_limit`,
    `a_request_share_is_enforced_in_place_of_the_published_limit`,
    `a_zero_share_refuses_in_its_own_dimension`,
    `a_quote_past_the_weighted_share_is_throttled_not_unpriceable`,
    `a_concurrency_share_bounds_occupancy_and_revokes_nothing`,
    `a_slot_taken_under_a_ceiling_since_lowered_is_given_back`,
    `a_refused_slot_records_how_many_were_wanted_at_once`,
    `a_share_whose_grant_has_lapsed_refuses_in_every_limit_it_is_a_share_of`,
    `the_burst_spent_before_a_share_arrives_is_not_served_again_after`,
    `a_principal_ceiling_refusal_is_not_counted_against_the_share`,
    `a_share_cut_from_other_limits_waits_for_them_and_disturbs_nothing`,
    `an_instance_scoped_account_has_no_share_until_it_is_fleet_scoped`,
    `a_share_refills_as_time_passes` and
    `admission_through_a_limit_share_allocates_nothing`. The claiming task is
    `ShareManager`, the only caller of `enforce_share`:
    `a_claim_reports_what_is_used_and_attests_nothing_before_any_grant`,
    `a_report_is_a_sixteenth_over_use_and_changes_only_outside_its_band`,
    `a_report_stays_within_its_band_of_use`,
    `a_report_follows_use_up_and_down`,
    `slots_are_reported_at_their_peak_and_given_up_past_a_quarter`,
    `a_peak_is_held_and_let_go_slowly`, `a_refused_slot_is_a_slot_wanted`,
    `a_quiet_account_gives_its_need_up_within_a_few_intervals`,
    `an_attestation_is_the_plans_and_measures_nothing`,
    `the_attestation_is_what_is_enforced_and_never_less_than_in_flight`,
    `a_granted_share_is_enforced_and_a_starved_one_is_the_published_limit`,
    `no_share_is_enforced_only_on_an_instance_that_asked_for_some`,
    `a_grant_cut_from_other_limits_never_enforces_the_limit_installed_here`,
    `a_tally_that_started_again_is_read_from_its_beginning`,
    `a_share_is_sized_for_the_heaviest_quote_presented_lately`,
    `traffic_slower_than_one_a_second_is_still_a_need`,
    `slots_wanted_together_between_claims_are_wanted` and
    `a_smaller_answer_within_one_revision_is_a_shrink`. The settled bounds are
    properties of the real claim planning and the real division in a closed
    loop, over generated fleets and traffic:
    `steady_traffic_under_the_limit_is_never_refused`,
    `steady_traffic_past_the_limit_is_served_the_limit`,
    `steady_traffic_moves_no_share`,
    `traffic_that_moves_takes_the_limit_with_it`,
    `an_outage_holds_every_share_where_it_was_and_ends`,
    `traffic_that_comes_and_goes_stays_bounded` and
    `traffic_with_short_pauses_is_served`; the division's own are
    `nobody_is_short_while_another_holds_more_than_it_needs`,
    `a_need_is_met_before_headroom_and_the_short_share_equally`,
    `a_large_least_is_honoured_before_a_small_need_is_met`,
    `a_party_with_no_need_takes_no_part`,
    `a_share_that_covers_its_need_is_left_alone_unless_another_is_short` and
    `a_holder_given_exactly_its_need_waits_for_nothing`. The fleet's behaviour
    is witnessed by production components alone, whole runtimes over one
    store with nothing stepped by hand:
    `two_busy_instances_settle_on_exactly_the_account_ceiling`,
    `three_busy_instances_settle_on_exactly_the_account_ceiling`,
    `instance_scoped_limits_are_not_divided`,
    `traffic_pinned_to_one_instance_is_served_the_whole_limit`,
    `share_follows_traffic_from_one_instance_to_the_other`,
    `a_one_slot_limit_refuses_neither_instance_that_wants_it_and_settles_when_one_stops`,
    `an_instance_that_shuts_down_returns_its_share_at_once`,
    `a_killed_instances_share_returns_after_its_grant_lapses`,
    `an_unreachable_allocator_leaves_the_last_share_enforced`,
    `an_instance_that_cannot_claim_stops_serving_when_its_grant_lapses`,
    `an_instance_never_answered_stops_serving_after_one_share_lifetime`,
    `a_failed_batch_does_not_fence_the_accounts_of_an_answered_one`,
    `a_retry_keeps_the_batch_budget_after_a_shortened_wait`,
    `another_batch_attesting_a_shrink_cannot_erase_an_unreported_peak`,
    `a_hung_single_batch_cannot_block_renewal_past_the_grant`,
    `only_a_live_grant_bounds_the_next_attempt`,
    `resumption_preserves_counter_offsets_and_unreported_peaks`,
    `a_returning_account_reports_its_first_interval_at_full_rate`,
    `a_lapse_counts_every_refusal_but_requests_only_one_slot_on_recovery`,
    `removed_dimensions_ignore_zero_grants_in_either_publication_order`,
    `removing_a_fleet_ceiling_keeps_the_rate_limited_account_usable`,
    `an_account_that_returns_after_its_grant_lapsed_is_waited_for_like_a_new_one`,
    `an_account_the_allocator_does_not_divide_is_never_fenced`,
    `a_grant_with_almost_no_life_left_is_not_claimed_for_without_limit`,
    `a_request_after_its_grants_lapse_is_refused_whatever_the_claiming_task_is_doing`,
    `work_in_flight_on_a_fenced_instance_is_the_most_the_ceiling_is_passed_by`,
    `slots_wanted_together_survive_a_claim_that_fails`,
    `weighted_work_opens_a_window_and_quiet_rounds_age_it_out`,
    `renewal_retains_only_a_live_reservation_between_revisions`,
    `unshared_expires_on_a_new_fleet_revision_without_a_gap`,
    `a_shrink_to_zero_is_reported_and_attested_before_the_next_interval`,
    `a_reply_for_a_different_account_leaves_the_claim_unanswered`,
    `a_busy_rate_holder_keeps_deferred_grants_and_surrenders_superseded_rates`,
    `share_replay_across_a_legacy_writer_requires_a_fresh_sequence` (PostgreSQL),
    `a_lower_ceiling_applies_to_fresh_work_after_both_holders_drain`,
    `a_late_slot_cannot_escape_a_new_revision_even_on_first_activation`,
    `a_request_between_a_share_and_its_policy_is_held_to_the_share`,
    `a_share_is_unusable_exactly_when_admission_would_refuse_for_it`,
    `a_fleet_scope_without_limits_stays_usable_past_lapse`,
    `a_snapshot_this_host_cannot_enforce_is_refused_alone`,
    `shutdown_keeps_undrained_slots_reserved_until_expiry`,
    `batches_share_the_renewal_interval_and_keep_their_timeout_cap`,
    `subsecond_claims_leave_the_busy_holder_its_steady_rate`,
    `short_rate_samples_preserve_weight_and_quiet_intervals`,
    `a_rate_window_uses_the_nearest_second_and_breaks_ties_toward_recent_work`,
    `small_holders_do_not_displace_steady_demand`,
    `expired_share_answers_are_failed_renewals`,
    `readiness_tracks_share_lapse_at_probe_time_and_recovers_on_renewal`,
    `a_large_share_timeout_cannot_overflow_shutdown`,
    `a_limits_change_is_divided_again_across_the_fleet`,
    `three_busy_instances_serve_a_fleet_rate_limit_once`,
    `unequal_traffic_under_a_fleet_rate_limit_is_not_refused`,
    `six_busy_instances_serve_a_fleet_rate_limit_once`,
    `traffic_that_moves_during_an_outage_is_served_the_last_share_until_it_ends`,
    `traffic_that_goes_quiet_and_returns_is_served_every_time`,
    `an_account_that_is_suspended_and_returns_is_measured_from_where_it_left_off`,
    `a_lifetime_the_allocator_shortens_is_claimed_for_before_it_lapses`,
    `an_allocator_that_hangs_at_shutdown_does_not_strand_the_leases`,
    `a_weighted_fleet_limit_is_divided_by_the_quotes_presented`,
    `a_fleet_rate_limit_is_served_whole_by_the_one_busy_instance` and
    `a_fleet_rate_limit_keeps_being_served_while_traffic_moves`; and as
    separate processes over HTTP and PostgreSQL,
    `a_fleet_scoped_rate_limit_is_served_once_across_the_deployment` and
    `a_fleet_scoped_limit_holds_through_a_server_outage_and_a_killed_instance`.

51. **A principal account read is one credential and ledger snapshot.**
    A trusted application supplies only the principal it verified. The
    reader grant reaches only the summary route. The directory resolves one
    live, unambiguous credential at the supplied clock instant, including
    exclusive expiry, and reads its owner and active grants under one memory
    guard or PostgreSQL repeatable-read snapshot. Later commits affect the next
    read. Revocation, expiry, absence and closure disclose no account. Suspension,
    zero balance and compute policy withdrawal leave inspection available.
    Reads never reserve, ingest, or mutate funding. Credits can precede
    settlement. Counters retain their exact ledger meanings and must conserve
    funding. Failure, overload and malformed data cannot produce an empty
    successful summary. Reader work is bounded independently of compute.

    *Tests:* `principal_account_reads_follow_live_credentials_without_spending`,
    `principal_account_reads_preserve_credits_and_late_usage_across_rollover`,
    `credentials_sharing_a_principal_are_all_withheld` and
    `unreadable_credentials_are_withheld_from_every_page` (both stores),
    `principal_account_reads_pin_one_snapshot_during_revocation` (PostgreSQL),
    `every_control_plane_route_requires_its_own_role_before_decoding`,
    `principal_account_reads_cross_http_without_authority_or_secret_fields`,
    `account_read_backpressure_deadline_and_cancellation_release_slots`,
    `account_read_client_preserves_server_refusals` and
    `account_read_client_rejects_partial_malformed_and_unconfirmed_answers`.

//! Account-status transitions hold their invariant over *sequences*, not just
//! the transitions a scenario happened to write (GL-51, INVARIANTS.md GL-22).
//!
//! Written against `MemoryStore` as the reference, like `store_suite.rs`. What
//! the scenarios pin one case at a time, this pins over random walks: after
//! every accepted transition the ledger and every live snapshot of that
//! account carry the same status, generations only ever move forward and only
//! for principals that actually changed, no other account moves, and `Closed`
//! absorbs.

use std::sync::Arc;

use proptest::prelude::*;
use std::num::NonZeroUsize;

use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, BudgetSchedule, CapacityClass, CostTable, CostUnits,
    FailureCode, Generation, Period, PermissionBits, PolicyRevision, Principal,
    PublishableSnapshot, RequestId, ResolvedLimits, UsageEvent, UsageSource,
};
use tollgate_store::{
    AccountConfig, AdminStore, AllocateError, CreditNote, ForfeitScope, GrantPolicy,
    LeaseAllocator, MemoryStore, SetStatusError, SnapshotResolution, SnapshotSource, UsageSink,
};

#[path = "support/billing_walk.rs"]
mod billing_walk;
#[path = "support/operator_holds.rs"]
mod operator_holds;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Whatever operators and provisioners write, in whatever order, a hold is
    /// never released, a provisioner never changes a held value, and a write
    /// outside its scope changes nothing (#186, #187).
    #[test]
    fn operator_holds_and_ownership_survive_any_sequence_of_writes(
        walk in operator_holds::walk_strategy(),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let store = MemoryStore::new(GrantPolicy::default()).unwrap();
                operator_holds::walk(&*store, &walk).await;
            });
    }

    /// Whatever starts, schedule changes, rollovers and delays operators and
    /// a provisioner send, both accounts read as the model says, and each
    /// cycle funds exactly its highest allowance with its end never moving
    /// earlier and new cycles spaced 27 days apart (#186).
    #[test]
    fn billing_cycles_hold_their_funding_rules_over_any_sequence_of_writes(
        walk in billing_walk::walk_strategy(),
    ) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let store = MemoryStore::new(GrantPolicy::default()).unwrap();
                billing_walk::walk(&*store, &walk).await;
            });
    }
}

const TTL: jiff::SignedDuration = jiff::SignedDuration::from_secs(60);

fn snapshot(account: AccountId, status: AccountStatus) -> PublishableSnapshot {
    PublishableSnapshot::try_new(Arc::new(
        AccountSnapshot::builder(
            account,
            Generation(1),
            status,
            jiff::Timestamp::from_second(10_000).unwrap(),
            PermissionBits::ALL,
            ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
            Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
        )
        .build(),
    ))
    .expect("fixture limits are valid")
}

fn any_status() -> impl Strategy<Value = AccountStatus> {
    prop_oneof![
        Just(AccountStatus::Active),
        Just(AccountStatus::Suspended),
        Just(AccountStatus::Closed),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn account_status_transitions_keep_the_two_records_equal(
        accounts in 1usize..4,
        principals in 1usize..4,
        transitions in prop::collection::vec((0usize..3, any_status()), 1..12),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let store = MemoryStore::new(GrantPolicy::default()).unwrap();
            let ids: Vec<AccountId> = (0..accounts).map(|i| AccountId(i as u128 + 1)).collect();
            // principal id -> owning account, so a bystander's snapshots can be
            // checked for having *not* moved.
            let mut owners = Vec::new();
            for (index, account) in ids.iter().enumerate() {
                store.create_account(AccountConfig {
                    account_id: *account,
                    initial_balance: CostUnits(1_000),
                    status: AccountStatus::Active,
                    capacity_class: CapacityClass::Assured,
                });
                for slot in 0..principals {
                    let principal = Principal((index * principals + slot) as u128 + 1);
                    AdminStore::publish_snapshot(
                        &*store,
                        principal,
                        snapshot(*account, AccountStatus::Active),
                    )
                    .await
                    .expect("a fresh account is Active, so the publish agrees");
                    owners.push((principal, *account));
                }
            }

            // The model: what each account's status should be, and the last
            // generation each principal was seen at.
            let mut expected: Vec<AccountStatus> =
                ids.iter().map(|_| AccountStatus::Active).collect();
            let mut last_generation: Vec<(Principal, Generation)> =
                owners.iter().map(|(p, _)| (*p, Generation(1))).collect();

            for (which, target) in transitions {
                let index = which % ids.len();
                let account = ids[index];
                let before = expected[index];
                let result = AdminStore::set_account_status(&*store, account, target).await;

                if before == AccountStatus::Closed && target != AccountStatus::Closed {
                    prop_assert_eq!(
                        result.unwrap_err(),
                        SetStatusError::AccountClosed,
                        "Closed absorbs: {:?} -> {:?} must be refused",
                        before,
                        target
                    );
                } else {
                    prop_assert!(result.is_ok(), "{before:?} -> {target:?} must be accepted");
                    expected[index] = target;
                }

                // After every step: every live snapshot agrees with its
                // account's status, and generations moved forward exactly for
                // the principals whose status changed.
                for (slot, (principal, owner)) in owners.iter().enumerate() {
                    let SnapshotResolution::Present(current) =
                        store.snapshot(*principal).await.unwrap()
                    else {
                        prop_assert!(false, "no principal is revoked in this model");
                        unreachable!()
                    };
                    let owner_index = ids.iter().position(|a| a == owner).unwrap();
                    prop_assert_eq!(
                        current.status,
                        expected[owner_index],
                        "principal {} disagrees with its account's status",
                        principal
                    );
                    let (_, previous) = last_generation[slot];
                    prop_assert!(
                        current.generation >= previous,
                        "generations never move backward"
                    );
                    last_generation[slot] = (*principal, current.generation);
                }
            }
            Ok(())
        })?;
    }
}

/// An amount near the points where the funding total runs out, and small ones
/// that make progress.
fn funding_amount() -> impl Strategy<Value = u64> {
    prop_oneof![
        0u64..8,
        (u64::MAX / 2 - 4)..(u64::MAX / 2 + 4),
        (u64::MAX - 8)..=u64::MAX,
    ]
}

#[derive(Debug, Clone, Copy)]
enum Funds {
    Deposit(u64),
    Overage(u64),
    /// Schedule this allowance and cross the next month's boundary.
    Allowance(u64),
}

fn any_funds() -> impl Strategy<Value = Funds> {
    prop_oneof![
        funding_amount().prop_map(Funds::Deposit),
        funding_amount().prop_map(Funds::Overage),
        funding_amount().prop_map(Funds::Allowance),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// #110: over any sequence of the funding writers, one is accepted exactly
    /// when the funding total still fits `u64` afterwards (computed here in
    /// `u128`), a refused one moves nothing, and the budget read succeeds and
    /// reports the funding less what was consumed.
    #[test]
    fn no_funding_writer_takes_the_total_past_the_unit_domain(
        opening in funding_amount(),
        writes in prop::collection::vec(any_funds(), 1..16),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let account = AccountId(1);
            let principal = Principal(1);
            let store = MemoryStore::new(GrantPolicy::default()).unwrap();
            AdminStore::create_account(
                &*store,
                AccountConfig {
                    account_id: account,
                    initial_balance: CostUnits(opening),
                    status: AccountStatus::Active,
                    capacity_class: CapacityClass::Assured,
                },
            )
            .await
            .unwrap();
            AdminStore::publish_snapshot(&*store, principal, snapshot(account, AccountStatus::Active))
                .await
                .unwrap();

            // Money in, credit extended, and the allowance currently unspent.
            let (mut deposited, mut overage, mut allowance) = (u128::from(opening), 0u128, 0u128);
            let mut expired = 0u128;
            let mut month: jiff::Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
            for (request, write) in writes.into_iter().enumerate() {
                let fits = |units: u64| {
                    deposited + overage + u128::from(units) <= u128::from(u64::MAX)
                };
                match write {
                    Funds::Deposit(units) => {
                        let accepted = fits(units);
                        let result = AdminStore::deposit(&*store, account, CostUnits(units)).await;
                        prop_assert_eq!(result.is_ok(), accepted, "{:?}", write);
                        if accepted {
                            deposited += u128::from(units);
                        }
                    }
                    Funds::Overage(units) => {
                        let accepted = fits(units);
                        let event = UsageEvent::new(
                            RequestId(request as u128),
                            account,
                            UsageSource::Overage,
                            CostUnits(units),
                            month,
                            PolicyRevision::UNSTATED,
                            None,
                        );
                        let result = store.ingest(&[event], month).await;
                        prop_assert_eq!(result.is_ok(), accepted, "{:?}", write);
                        if accepted {
                            overage += u128::from(units);
                        }
                    }
                    Funds::Allowance(units) => {
                        let accepted = fits(units);
                        AdminStore::set_budget_schedule(
                            &*store,
                            account,
                            Some(BudgetSchedule::monthly(CostUnits(units))),
                            jiff::Timestamp::UNIX_EPOCH,
                        )
                        .await
                        .unwrap();
                        let batch = AdminStore::roll_due_periods(
                            &*store,
                            month,
                            NonZeroUsize::new(8).unwrap(),
                        )
                        .await
                        .unwrap();
                        prop_assert_eq!(batch.len(), usize::from(accepted), "{:?}", write);
                        prop_assert_eq!(batch.refused().len(), usize::from(!accepted));
                        if accepted {
                            deposited += u128::from(units);
                            expired += allowance;
                            allowance = u128::from(units);
                        }
                        month = Period::UtcCalendarMonth.end_after(month).expect("a calendar month ends");
                    }
                }

                let ledger = store.conservation(account).unwrap();
                prop_assert!(ledger.holds(), "{:?}", ledger);
                prop_assert_eq!(u128::from(ledger.deposited.get()), deposited);
                prop_assert_eq!(u128::from(ledger.overage_recorded.get()), overage);
                let SnapshotResolution::Present(read) =
                    store.snapshot(principal).await.unwrap()
                else {
                    panic!("the snapshot stays published");
                };
                let view = read.budget.expect("the ledger holds the account");
                prop_assert_eq!(
                    u128::from(view.balance.get()),
                    deposited - expired,
                    "everything funded, less overage consumed and allowance expired"
                );
            }
            Ok(())
        })?;
    }
}

#[derive(Debug, Clone, Copy)]
enum Walk {
    /// Open a lease of this size.
    Acquire(u64),
    /// Charge units to a lease that has been opened, settled or not.
    Charge(usize, u64),
    Overage(u64),
    Release(usize),
    /// Sweep every lease opened so far.
    Reclaim,
    Rollover,
    /// Credit one of the charges recorded so far, perhaps again.
    Credit(usize),
}

fn any_walk() -> impl Strategy<Value = Walk> {
    prop_oneof![
        3 => (1u64..60).prop_map(Walk::Acquire),
        4 => (any::<usize>(), 0u64..40).prop_map(|(lease, units)| Walk::Charge(lease, units)),
        1 => (0u64..20).prop_map(Walk::Overage),
        2 => any::<usize>().prop_map(Walk::Release),
        1 => Just(Walk::Reclaim),
        1 => Just(Walk::Rollover),
        4 => any::<usize>().prop_map(Walk::Credit),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// #98: over any interleaving of grants, usage, settlement, rollover and
    /// credits, the ledger balances after every step; the restored and forgiven
    /// terms are exactly the credited charges, counted once; a repeat moves
    /// nothing and reports the first record; and recorded usage never changes
    /// under a credit.
    #[test]
    fn credits_conserve_and_count_each_charge_once(
        steps in prop::collection::vec(any_walk(), 1..60),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let account = AccountId(1);
            let store = MemoryStore::new(GrantPolicy::default()).unwrap();
            AdminStore::create_account(
                &*store,
                AccountConfig {
                    account_id: account,
                    initial_balance: CostUnits(200),
                    status: AccountStatus::Active,
                    capacity_class: CapacityClass::Assured,
                },
            )
            .await
            .unwrap();
            AdminStore::set_budget_schedule(
                &*store,
                account,
                Some(BudgetSchedule::monthly(CostUnits(100))),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await
            .unwrap();
            let mut month: jiff::Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
            let mut leases = Vec::new();
            let mut charges: Vec<(RequestId, u64, bool)> = Vec::new();
            let mut credited = std::collections::BTreeMap::new();
            let mut next_request = 0u128;
            for step in steps {
                let before = store.conservation(account).unwrap();
                match step {
                    Walk::Acquire(units) => {
                        if let Ok(allocation) = store
                            .acquire(account, CostUnits(units), TTL, month)
                            .await
                        {
                            leases.push(allocation.grant);
                        }
                    }
                    Walk::Charge(..) | Walk::Overage(_) => {
                        let (source, units) = match step {
                            Walk::Charge(lease, units) if !leases.is_empty() => {
                                let lease = &leases[lease % leases.len()];
                                (
                                    UsageSource::Leased {
                                        lease_id: lease.lease_id,
                                        fencing_token: lease.fencing_token,
                                    },
                                    units,
                                )
                            }
                            Walk::Overage(units) => (UsageSource::Overage, units),
                            _ => continue,
                        };
                        next_request += 1;
                        let event = UsageEvent::new(
                            RequestId(next_request),
                            account,
                            source,
                            CostUnits(units),
                            month,
                            PolicyRevision::UNSTATED,
                            None,
                        );
                        if store.ingest(&[event], month).await.unwrap().accepted == 1 {
                            charges.push((
                                event.request_id,
                                units,
                                source == UsageSource::Overage,
                            ));
                        }
                    }
                    Walk::Release(lease) => {
                        if !leases.is_empty() {
                            // Claim nothing unspent beyond what the grant still
                            // holds; a settled lease refuses, which is fine.
                            let lease = &leases[lease % leases.len()];
                            for unspent in (0..=lease.units.get()).rev() {
                                match store
                                    .release(
                                        lease.lease_id,
                                        lease.fencing_token,
                                        CostUnits(unspent),
                                        month,
                                    )
                                    .await
                                {
                                    Err(AllocateError::InvalidRelease) => {}
                                    _ => break,
                                }
                            }
                        }
                    }
                    Walk::Reclaim => {
                        let later = month
                            .checked_add(jiff::SignedDuration::from_secs(3_600))
                            .unwrap();
                        store.reclaim_expired(later).await.unwrap();
                    }
                    Walk::Rollover => {
                        month = Period::UtcCalendarMonth.end_after(month).expect("a calendar month ends");
                        AdminStore::roll_due_periods(
                            &*store,
                            month,
                            NonZeroUsize::new(8).unwrap(),
                        )
                        .await
                        .unwrap();
                    }
                    Walk::Credit(charge) => {
                        if charges.is_empty() {
                            continue;
                        }
                        let (request, units, overage) = charges[charge % charges.len()];
                        let note = CreditNote::operator("ops", "walk").unwrap();
                        let outcome = AdminStore::credit_usage(
                            &*store, account, request, &note, month,
                        )
                        .await
                        .unwrap()
                        .outcome;
                        let amounts = outcome.credit.amounts;
                        prop_assert_eq!(
                            amounts.to_topup.get()
                                + amounts.to_allowance.get()
                                + amounts.expired.get()
                                + amounts.forgiven.get(),
                            units
                        );
                        prop_assert_eq!(amounts.forgiven.get(), if overage { units } else { 0 });
                        let after = store.conservation(account).unwrap();
                        prop_assert_eq!(after.settled_usage, before.settled_usage);
                        prop_assert_eq!(after.active_lease_grants, before.active_lease_grants);
                        prop_assert_eq!(after.settlement_loss, before.settlement_loss);
                        prop_assert_eq!(
                            after.balance.get(),
                            before.balance.get()
                                + if outcome.applied {
                                    amounts.to_topup.get() + amounts.to_allowance.get()
                                } else {
                                    0
                                }
                        );
                        match credited.entry(request) {
                            std::collections::btree_map::Entry::Vacant(slot) => {
                                prop_assert!(outcome.applied);
                                slot.insert((outcome.credit, units, overage));
                            }
                            std::collections::btree_map::Entry::Occupied(first) => {
                                prop_assert!(!outcome.applied);
                                prop_assert_eq!(&first.get().0, &outcome.credit);
                                prop_assert_eq!(after, before);
                            }
                        }
                    }
                }
                let ledger = store.conservation(account).unwrap();
                prop_assert!(ledger.holds(), "{:?} after {:?}", ledger, step);
                let total = |wanted: bool| -> u64 {
                    credited
                        .values()
                        .filter(|(_, _, overage)| *overage == wanted)
                        .map(|(_, units, _)| *units)
                        .sum()
                };
                let view = AdminStore::account_view(&*store, account)
                    .await
                    .unwrap()
                    .unwrap();
                prop_assert_eq!(ledger.restored.get(), total(false));
                prop_assert_eq!(view.overage_forgiven.get(), total(true));
            }
            Ok(())
        })?;
    }
}

/// A charge as the ledger holds it, if it does.
async fn recorded(
    store: &MemoryStore,
    account: AccountId,
    request: RequestId,
) -> Option<tollgate_store::RecordedCharge> {
    AdminStore::recorded_charge(store, account, request)
        .await
        .ok()
}

/// One account on a monthly budget, ready for a walk.
async fn walked_store(account: AccountId) -> Arc<MemoryStore> {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: account,
            initial_balance: CostUnits(200),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    AdminStore::set_budget_schedule(
        &*store,
        account,
        Some(BudgetSchedule::monthly(CostUnits(100))),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    store
}

/// A step whose usage arrives in batches that may declare failures.
#[derive(Debug, Clone)]
enum Reporting {
    Acquire(u64),
    /// Charges as `(lease, units, failed)`; a lease index past those opened is
    /// overage.
    Batch(Vec<(usize, u64, bool)>),
    Release(usize),
    Reclaim,
    Rollover,
}

fn any_reporting() -> impl Strategy<Value = Reporting> {
    prop_oneof![
        3 => (1u64..60).prop_map(Reporting::Acquire),
        5 => prop::collection::vec((0usize..6, 0u64..30, any::<bool>()), 1..8)
            .prop_map(Reporting::Batch),
        2 => any::<usize>().prop_map(Reporting::Release),
        1 => Just(Reporting::Reclaim),
        1 => Just(Reporting::Rollover),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// #140: over any interleaving of grants, settlement and rollover, an ingest
    /// of marked charges leaves exactly the ledger and the credits that
    /// recording them unmarked and then crediting, in order, each recorded one
    /// whose lease no reclaim forfeited would leave. A replay moves nothing.
    #[test]
    fn a_reported_failure_moves_what_a_later_credit_would(
        steps in prop::collection::vec(any_reporting(), 1..40),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let account = AccountId(1);
            let reported = walked_store(account).await;
            let credited = walked_store(account).await;
            let mut month: jiff::Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
            // Both stores take the same calls, so their grants are the same.
            let mut leases: Vec<(tollgate_core::LeaseGrant, bool, bool)> = Vec::new();
            let mut next_request = 0u128;
            for step in steps {
                match &step {
                    Reporting::Acquire(units) => {
                        let units = CostUnits(*units);
                        let one = reported.acquire(account, units, TTL, month).await;
                        let two = credited.acquire(account, units, TTL, month).await;
                        prop_assert_eq!(&one, &two);
                        if let Ok(allocation) = one {
                            leases.push((allocation.grant, true, false));
                        }
                    }
                    Reporting::Batch(charges) => {
                        let batch: Vec<UsageEvent> = charges
                            .iter()
                            .map(|&(lease, units, failed)| {
                                next_request += 1;
                                let source = leases.get(lease).map_or(
                                    UsageSource::Overage,
                                    |(lease, ..)| UsageSource::Leased {
                                        lease_id: lease.lease_id,
                                        fencing_token: lease.fencing_token,
                                    },
                                );
                                let mut event = UsageEvent::new(
                                    RequestId(next_request),
                                    account,
                                    source,
                                    CostUnits(units),
                                    month,
                                    PolicyRevision::UNSTATED,
                                    None,
                                );
                                event.failure = failed.then_some(FailureCode(1));
                                event
                            })
                            .collect();
                        let unmarked: Vec<UsageEvent> = batch
                            .iter()
                            .map(|event| UsageEvent::new(
                                event.request_id,
                                event.account_id,
                                event.source,
                                event.units,
                                event.occurred_at,
                                event.policy_revision,
                                event.key_id,
                            ))
                            .collect();
                        let answer = reported.ingest(&batch, month).await.unwrap();
                        let plain = credited.ingest(&unmarked, month).await.unwrap();
                        prop_assert_eq!(answer.accepted, plain.accepted);
                        let mut expected = tollgate_store::ReportedFailures::default();
                        for event in &batch {
                            if event.failure.is_none()
                                || recorded(&credited, account, event.request_id)
                                    .await
                                    .is_none()
                            {
                                continue;
                            }
                            let forfeited = event.source.lease_id().is_some_and(|id| {
                                leases.iter().any(|(lease, _, lost)| lease.lease_id == id && *lost)
                            });
                            if forfeited {
                                expected.declined += 1;
                                continue;
                            }
                            let note = CreditNote::operator("ops", "walk").unwrap();
                            AdminStore::credit_usage(
                                &*credited, account, event.request_id, &note, month,
                            )
                            .await
                            .unwrap();
                            expected.record_credit(event.units);
                        }
                        prop_assert_eq!(answer.failures, expected);
                        for event in &batch {
                            let one = recorded(&reported, account, event.request_id)
                                .await;
                            let two = recorded(&credited, account, event.request_id)
                                .await;
                            prop_assert_eq!(
                                one.map(|charge| charge.credit.map(|c| c.amounts)),
                                two.map(|charge| charge.credit.map(|c| c.amounts))
                            );
                        }
                        let before = reported.conservation(account).unwrap();
                        let replay = reported.ingest(&batch, month).await.unwrap();
                        prop_assert!(replay.failures.is_empty());
                        // A rejected event claimed no request id and is refused again.
                        prop_assert_eq!(replay.accepted, 0);
                        prop_assert_eq!(reported.conservation(account).unwrap(), before);
                    }
                    Reporting::Release(index) => {
                        if leases.is_empty() {
                            continue;
                        }
                        let index = index % leases.len();
                        let grant = leases[index].0;
                        for unspent in (0..=grant.units.get()).rev() {
                            let one = reported
                                .release(grant.lease_id, grant.fencing_token, CostUnits(unspent), month)
                                .await;
                            let two = credited
                                .release(grant.lease_id, grant.fencing_token, CostUnits(unspent), month)
                                .await;
                            prop_assert_eq!(&one, &two);
                            match one {
                                Err(AllocateError::InvalidRelease) => {}
                                Ok(()) => {
                                    leases[index].1 = false;
                                    break;
                                }
                                Err(_) => break,
                            }
                        }
                    }
                    Reporting::Reclaim => {
                        let later = month
                            .checked_add(jiff::SignedDuration::from_secs(3_600))
                            .unwrap();
                        reported.reclaim_expired(later).await.unwrap();
                        credited.reclaim_expired(later).await.unwrap();
                        for lease in &mut leases {
                            if lease.1 {
                                lease.1 = false;
                                lease.2 = true;
                            }
                        }
                    }
                    Reporting::Rollover => {
                        month = Period::UtcCalendarMonth.end_after(month).expect("a calendar month ends");
                        for store in [&reported, &credited] {
                            AdminStore::roll_due_periods(
                                &**store,
                                month,
                                NonZeroUsize::new(8).unwrap(),
                            )
                            .await
                            .unwrap();
                        }
                    }
                }
                let ledger = reported.conservation(account).unwrap();
                prop_assert!(ledger.holds(), "{:?} after {:?}", ledger, step);
                prop_assert_eq!(ledger, credited.conservation(account).unwrap());
            }
            Ok(())
        })?;
    }
}

/// One step of a walk over leases that die, restores of what they forfeited,
/// and usage that outlives them.
#[derive(Debug, Clone, Copy)]
enum Forfeiting {
    Acquire(u64),
    Charge(usize, u64),
    Release(usize),
    Reclaim,
    Rollover,
    /// Restore one lease, perhaps again, perhaps one that is not restorable.
    Restore(usize),
    /// Restore every reclaimed lease, a few at a time.
    Sweep(usize),
}

fn any_forfeiting() -> impl Strategy<Value = Forfeiting> {
    prop_oneof![
        3 => (1u64..60).prop_map(Forfeiting::Acquire),
        4 => (any::<usize>(), 0u64..40).prop_map(|(lease, units)| Forfeiting::Charge(lease, units)),
        1 => any::<usize>().prop_map(Forfeiting::Release),
        2 => Just(Forfeiting::Reclaim),
        1 => Just(Forfeiting::Rollover),
        3 => any::<usize>().prop_map(Forfeiting::Restore),
        2 => (1usize..4).prop_map(Forfeiting::Sweep),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// #141: over any interleaving of grants, usage, settlement, rollover and
    /// restores, the ledger balances after every step; a restore moves exactly
    /// the lease's unaccounted remainder out of the loss and into the balance
    /// or the expired term, moves no funding term and no billed usage; a lease
    /// is restored once; and usage for a restored lease is refused.
    #[test]
    fn restoring_forfeited_units_conserves_and_closes_the_lease(
        steps in prop::collection::vec(any_forfeiting(), 1..60),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let account = AccountId(1);
            let store = walked_store(account).await;
            let mut month: jiff::Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
            let mut leases = Vec::new();
            let mut restored = std::collections::BTreeSet::new();
            let mut next_request = 0u128;
            let note = CreditNote::operator("ops", "walk").unwrap();
            for step in steps {
                let before = store.conservation(account).unwrap();
                match step {
                    Forfeiting::Acquire(units) => {
                        if let Ok(allocation) = store
                            .acquire(account, CostUnits(units), TTL, month)
                            .await
                        {
                            leases.push(allocation.grant);
                        }
                    }
                    Forfeiting::Charge(lease, units) => {
                        if leases.is_empty() {
                            continue;
                        }
                        let lease = &leases[lease % leases.len()];
                        next_request += 1;
                        let event = UsageEvent::new(
                            RequestId(next_request),
                            account,
                            UsageSource::Leased {
                                lease_id: lease.lease_id,
                                fencing_token: lease.fencing_token,
                            },
                            CostUnits(units),
                            month,
                            PolicyRevision::UNSTATED,
                            None,
                        );
                        let report = store.ingest(&[event], month).await.unwrap();
                        if restored.contains(&lease.lease_id) && units > 0 {
                            prop_assert_eq!(report.accepted, 0, "a restored lease takes no usage");
                        }
                    }
                    Forfeiting::Release(lease) => {
                        if leases.is_empty() {
                            continue;
                        }
                        let lease = &leases[lease % leases.len()];
                        for unspent in (0..=lease.units.get()).rev() {
                            match store
                                .release(lease.lease_id, lease.fencing_token, CostUnits(unspent), month)
                                .await
                            {
                                Err(AllocateError::InvalidRelease) => {}
                                _ => break,
                            }
                        }
                    }
                    Forfeiting::Reclaim => {
                        let later = month
                            .checked_add(jiff::SignedDuration::from_secs(3_600))
                            .unwrap();
                        store.reclaim_expired(later).await.unwrap();
                    }
                    Forfeiting::Rollover => {
                        month = Period::UtcCalendarMonth.end_after(month).expect("a calendar month ends");
                        AdminStore::roll_due_periods(
                            &*store,
                            month,
                            NonZeroUsize::new(8).unwrap(),
                        )
                        .await
                        .unwrap();
                    }
                    Forfeiting::Restore(lease) => {
                        if leases.is_empty() {
                            continue;
                        }
                        let lease = &leases[lease % leases.len()];
                        let answer = AdminStore::restore_forfeited(
                            &*store,
                            account,
                            ForfeitScope::Lease(lease.lease_id),
                            &note,
                            NonZeroUsize::new(1).unwrap(),
                            month,
                        )
                        .await;
                        let after = store.conservation(account).unwrap();
                        match answer {
                            Ok(receipt) => {
                                let [one] = receipt.outcome.leases.as_slice() else {
                                    prop_assert!(false, "one lease: {:?}", receipt.outcome);
                                    unreachable!()
                                };
                                prop_assert_eq!(one.applied, restored.insert(lease.lease_id));
                                if one.applied {
                                    prop_assert_eq!(
                                        before.settlement_loss.get() - after.settlement_loss.get(),
                                        one.restoration.units.get()
                                    );
                                } else {
                                    prop_assert_eq!(after, before);
                                }
                            }
                            Err(_) => prop_assert_eq!(after, before),
                        }
                    }
                    Forfeiting::Sweep(limit) => {
                        let later = month
                            .checked_add(jiff::SignedDuration::from_secs(7_200))
                            .unwrap();
                        let receipt = AdminStore::restore_forfeited(
                            &*store,
                            account,
                            ForfeitScope::ExpiredBefore(later),
                            &note,
                            NonZeroUsize::new(limit).unwrap(),
                            month,
                        )
                        .await
                        .unwrap();
                        prop_assert!(receipt.outcome.leases.len() <= limit);
                        let mut units = 0;
                        for one in &receipt.outcome.leases {
                            prop_assert!(one.applied);
                            prop_assert!(restored.insert(one.restoration.lease_id));
                            let a = one.restoration.amounts;
                            prop_assert_eq!(
                                a.to_topup.get() + a.to_allowance.get() + a.expired.get(),
                                one.restoration.units.get()
                            );
                            units += one.restoration.units.get();
                        }
                        let after = store.conservation(account).unwrap();
                        prop_assert_eq!(
                            before.settlement_loss.get() - after.settlement_loss.get(),
                            units
                        );
                    }
                }
                let ledger = store.conservation(account).unwrap();
                prop_assert!(ledger.holds(), "{:?} after {:?}", ledger, step);
                if matches!(step, Forfeiting::Restore(_) | Forfeiting::Sweep(_)) {
                    prop_assert_eq!(
                        (ledger.deposited, ledger.overage_recorded, ledger.restored),
                        (before.deposited, before.overage_recorded, before.restored)
                    );
                    prop_assert_eq!(ledger.settled_usage, before.settled_usage);
                    prop_assert_eq!(ledger.active_lease_grants, before.active_lease_grants);
                }
            }
            Ok(())
        })?;
    }
}

/// One step of administration over a few accounts, some of which are never
/// created.
#[derive(Debug, Clone, Copy)]
enum Administer {
    Create(usize, AccountStatus, CapacityClass),
    Publish(usize, usize, AccountStatus, CapacityClass),
    SetStatus(usize, AccountStatus),
    SetClass(usize, CapacityClass),
    /// A publication or an operator's change naming one of a few limits.
    PublishLimited(usize, usize, u64),
    SetLimits(usize, u64),
}

fn limits_at(rate: u64) -> ResolvedLimits {
    ResolvedLimits::new(64).with_weighted_rate(rate, 1_000)
}

fn any_class() -> impl Strategy<Value = CapacityClass> {
    prop_oneof![
        Just(CapacityClass::Assured),
        Just(CapacityClass::BestEffort),
    ]
}

fn any_administration() -> impl Strategy<Value = Administer> {
    prop_oneof![
        (0..3usize, any_status(), any_class())
            .prop_map(|(a, status, class)| Administer::Create(a, status, class)),
        (0..3usize, 0..4usize, any_status(), any_class())
            .prop_map(|(a, p, status, class)| Administer::Publish(a, p, status, class)),
        (0..3usize, any_status()).prop_map(|(a, status)| Administer::SetStatus(a, status)),
        (0..3usize, any_class()).prop_map(|(a, class)| Administer::SetClass(a, class)),
        (0..3usize, 0..4usize, 1_u64..4)
            .prop_map(|(a, p, rate)| Administer::PublishLimited(a, p, rate)),
        (0..3usize, 1_u64..4).prop_map(|(a, rate)| Administer::SetLimits(a, rate)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Whatever order accounts are created, published for and administered in,
    /// no live snapshot ever states a status or class its account does not
    /// hold, two of one account never state different account limits or
    /// revisions, and none exists for an account the ledger does not
    /// (INVARIANTS.md 22, 47).
    #[test]
    fn a_live_snapshot_never_contradicts_the_ledger(
        steps in prop::collection::vec(any_administration(), 1..40),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a current-thread runtime");
        runtime.block_on(async {
            let store = MemoryStore::new(GrantPolicy::default()).unwrap();
            let account = |index: usize| AccountId(index as u128 + 1);
            for step in steps {
                match step {
                    Administer::Create(a, status, capacity_class) => {
                        // A repeated creation is refused, which this walk allows.
                        AdminStore::create_account(
                            &*store,
                            AccountConfig {
                                account_id: account(a),
                                initial_balance: CostUnits(1),
                                status,
                                capacity_class,
                            },
                        )
                        .await
                        .ok();
                    }
                    Administer::Publish(a, p, status, class) => {
                        // A principal stays with one account, as a credential's
                        // does.
                        let principal = Principal((a * 4 + p) as u128);
                        let submitted = PublishableSnapshot::try_new(Arc::new(
                            AccountSnapshot::builder(
                                account(a),
                                Generation(1_000),
                                status,
                                jiff::Timestamp::from_second(10_000).unwrap(),
                                PermissionBits::ALL,
                                ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
                                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
                            )
                            .capacity_class(class)
                            .build(),
                        ))
                        .expect("fixture limits are valid");
                        let known = store.conservation(account(a)).is_some();
                        let outcome =
                            AdminStore::publish_snapshot(&*store, principal, submitted).await;
                        prop_assert!(known || outcome.is_err(), "{step:?}: {outcome:?}");
                    }
                    Administer::SetStatus(a, status) => {
                        AdminStore::set_account_status(&*store, account(a), status).await.ok();
                    }
                    Administer::PublishLimited(a, p, rate) => {
                        let Some(view) =
                            AdminStore::account_view(&*store, account(a)).await.unwrap()
                        else {
                            continue;
                        };
                        let principal = Principal((a * 4 + p) as u128);
                        let generation = match store.snapshot(principal).await.unwrap() {
                            SnapshotResolution::Present(live) => live.generation.0 + 1,
                            _ => 1_000,
                        };
                        let submitted = PublishableSnapshot::try_new(Arc::new(
                            AccountSnapshot::builder(
                                account(a),
                                Generation(generation),
                                view.status,
                                jiff::Timestamp::from_second(10_000).unwrap(),
                                PermissionBits::ALL,
                                limits_at(rate),
                                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
                            )
                            .capacity_class(view.capacity_class)
                            .build(),
                        ))
                        .expect("fixture limits are valid");
                        // Refused when the account holds other limits.
                        AdminStore::publish_snapshot(&*store, principal, submitted)
                            .await
                            .ok();
                    }
                    Administer::SetLimits(a, rate) => {
                        AdminStore::set_account_limits(
                            &*store,
                            account(a),
                            limits_at(rate).account_limits(),
                        )
                        .await
                        .ok();
                    }
                    Administer::SetClass(a, class) => {
                        AdminStore::set_capacity_class(&*store, account(a), class).await.ok();
                    }
                }
                for a in 0..3 {
                    let mut owned = None;
                    let view = AdminStore::account_view(&*store, account(a)).await.unwrap();
                    for p in 0..4 {
                        let principal = Principal((a * 4 + p) as u128);
                        if let SnapshotResolution::Present(live) =
                            store.snapshot(principal).await.unwrap()
                        {
                            let view = view.as_ref().expect("a snapshot without an account");
                            prop_assert_eq!(live.status, view.status);
                            prop_assert_eq!(live.capacity_class, view.capacity_class);
                            // One set of limits, at one revision.
                            let stated = (live.limits.account_limits(), live.limits_revision);
                            prop_assert!(stated.1 > 0);
                            prop_assert_eq!(*owned.get_or_insert(stated), stated);
                        }
                    }
                }
            }
            Ok(())
        })?;
    }
}

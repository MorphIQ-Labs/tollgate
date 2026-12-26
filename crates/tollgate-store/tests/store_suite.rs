//! The backend correctness suite (INVARIANTS.md GL-1, GL-4, GL-7, GL-9).
//!
//! Written against [`MemoryStore`] as the reference; the Postgres backend
//! must pass the same scenarios (its test file mirrors these by name).

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};

use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, BudgetSchedule, BudgetView, CapacityClass,
    CostTable, CostUnits, FailureCode, FencingToken, Generation, HolderId, KeyId, LeaseId,
    LimitScope, LimitShare, PermissionBits, PolicyRevision, Principal, PublishableSnapshot,
    RateShare, RequestId, ResolvedLimits, UsageEvent, UsageSource,
};
use tollgate_store::{
    AccountConfig, AdminAuthority, AdminReceipt, AdminState, AdminStore, AllocateError,
    BillingPeriod, BillingPeriodError, BillingPeriodId, BillingPeriodOutcome, BillingPeriodStart,
    BudgetError, Conservation, CreateAccountError, CreditAmounts, CreditAuthority, CreditError,
    CreditNote, CreditOutcome, ForfeitScope, GrantPolicy, IngestReport, KeyDirectory, KeyError,
    KeyRecord, LeaseAllocator, MAX_BILLING_PERIOD, MemoryStore, PublishSnapshotError, ReclaimBatch,
    ReclaimedLease, RecordedCharge, ReportedFailures, Reporter, RestoreError, RestoreOutcome,
    RestoredAmounts, Revocation, RolledAccount, SetLimitsError, SetStatusError, ShareAllocator,
    ShareAnswer, ShareClaim, ShareDemand, ShareError, ShareGrant, ShareOutcome, SnapshotResolution,
    SnapshotSource, UsageSink,
};

fn t(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

const TTL: SignedDuration = SignedDuration::from_secs(60);
const ACCOUNT: AccountId = AccountId(1);

fn publishable(snapshot: Arc<AccountSnapshot>) -> PublishableSnapshot {
    PublishableSnapshot::try_new(snapshot).expect("test snapshot limits are valid")
}

/// Full-request grants (no adaptive shrink) for scenarios that need exact
/// lease sizes.
fn full_grant_policy() -> GrantPolicy {
    GrantPolicy {
        shrink_divisor: 1,
        min_grant: CostUnits(1),
        max_ttl: SignedDuration::from_secs(300),
        reclaim_grace: SignedDuration::ZERO,
    }
}

#[test]
fn invalid_grant_policy_is_rejected() {
    let policy = GrantPolicy {
        reclaim_grace: SignedDuration::from_secs(-1),
        ..GrantPolicy::default()
    };
    assert!(MemoryStore::new(policy).is_err());

    let policy = GrantPolicy {
        max_ttl: SignedDuration::ZERO,
        ..GrantPolicy::default()
    };
    assert!(MemoryStore::new(policy).is_err());

    // A divisor or floor of zero has no grant to compute, so neither a store
    // nor a policy check accepts it.
    let invalid = GrantPolicy {
        shrink_divisor: 0,
        ..GrantPolicy::default()
    };
    let floorless = GrantPolicy {
        min_grant: CostUnits::ZERO,
        ..GrantPolicy::default()
    };
    for (policy, rule) in [
        (invalid, "shrink_divisor must be positive"),
        (floorless, "min_grant must be positive"),
    ] {
        assert_eq!(policy.validate().unwrap_err().0, rule);
        assert!(MemoryStore::new(policy).is_err());
    }
    assert_eq!(invalid.grant(CostUnits(10), CostUnits(100)), None);
    assert_eq!(
        GrantPolicy::default().grant(CostUnits::ZERO, CostUnits(100)),
        None
    );
}

async fn store_with_balance(policy: GrantPolicy, balance: u64) -> Arc<MemoryStore> {
    let store = MemoryStore::new(policy).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(balance),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    store
}

#[tokio::test]
async fn nonpositive_lease_ttl_is_rejected_without_debiting() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(10), SignedDuration::ZERO, t(0))
            .await
            .unwrap_err(),
        AllocateError::InvalidTtl
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));

    assert!(
        store
            .acquire(ACCOUNT, CostUnits(10), TTL, Timestamp::MAX)
            .await
            .is_err()
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
}

fn usage(lease: &tollgate_core::LeaseGrant, request: u128, units: u64, at: i64) -> UsageEvent {
    UsageEvent::new(
        RequestId(request),
        lease.account_id,
        UsageSource::Leased {
            lease_id: lease.lease_id,
            fencing_token: lease.fencing_token,
        },
        CostUnits(units),
        t(at),
        PolicyRevision::UNSTATED,
        None,
    )
}

/// A charge with no lease behind it, as elastic admission produces.
fn overage_usage(account: AccountId, request: u128, units: u64, at: i64) -> UsageEvent {
    UsageEvent::new(
        RequestId(request),
        account,
        UsageSource::Overage,
        CostUnits(units),
        t(at),
        PolicyRevision::UNSTATED,
        None,
    )
}

fn assert_conserved(store: &MemoryStore) {
    let conservation = store.conservation(ACCOUNT).unwrap();
    assert!(
        conservation.holds(),
        "conservation violated: {conservation:?}"
    );
}

#[tokio::test]
async fn adaptive_grant_shrinks_near_exhaustion() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;

    // Deep balance: capped at balance/2.
    let grant = store
        .acquire(ACCOUNT, CostUnits(600), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(grant.units, CostUnits(500));
    // Next holder is capped at the shrunken balance's half again.
    let grant = store
        .acquire(ACCOUNT, CostUnits(600), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(grant.units, CostUnits(250));
    // The tail is still grantable down to the last unit (min_grant floor).
    let mut drained = 0u64;
    loop {
        match store.acquire(ACCOUNT, CostUnits(600), TTL, t(0)).await {
            Ok(g) => drained += g.grant.units.get(),
            // Everything is out on lease: the ledger attests all of it.
            Err(AllocateError::BalanceInsufficient(evidence)) => {
                assert_eq!(evidence.remaining, CostUnits(1_000));
                break;
            }
            Err(other) => panic!("unexpected: {other}"),
        }
    }
    assert_eq!(drained, 250);
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    assert_conserved(&store);
}

/// INVARIANTS.md GL-1 at the allocator level: a concurrent acquire storm can
/// never hand out more units than the account holds — grants sum to exactly
/// the deposited balance once drained.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_double_spend_across_instances() {
    let store = store_with_balance(GrantPolicy::default(), 100_000).await;
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let store = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            let mut granted = 0u64;
            loop {
                match store.acquire(ACCOUNT, CostUnits(1_000), TTL, t(0)).await {
                    Ok(g) => granted += g.grant.units.get(),
                    Err(AllocateError::BalanceInsufficient(evidence)) => {
                        assert_eq!(evidence.remaining, CostUnits(100_000));
                        return granted;
                    }
                    Err(other) => panic!("unexpected: {other}"),
                }
            }
        }));
    }
    let mut total = 0u64;
    for task in tasks {
        total += task.await.unwrap();
    }
    assert_eq!(total, 100_000);
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    assert_conserved(&store);
}

/// INVARIANTS.md GL-4: allocation order is not an account-wide validity epoch.
/// Both simultaneously active leases retain their own capabilities.
#[tokio::test]
async fn newer_lease_does_not_invalidate_older_active_capability() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let older = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let newer = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert!(newer.fencing_token > older.fencing_token);

    let report = store
        .ingest(&[usage(&older, 1, 50, 1)], t(1))
        .await
        .unwrap();
    assert_eq!((report.accepted, report.rejected), (1, 0));
    store
        .release(older.lease_id, older.fencing_token, CostUnits(350), t(2))
        .await
        .unwrap();

    let report = store
        .ingest(&[usage(&newer, 2, 25, 2)], t(2))
        .await
        .unwrap();
    assert_eq!((report.accepted, report.rejected), (1, 0));
    store
        .release(newer.lease_id, newer.fencing_token, CostUnits(375), t(3))
        .await
        .unwrap();

    assert_eq!(store.balance(ACCOUNT), CostUnits(925));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(75));
    assert_conserved(&store);
}

/// A wrong token refuses release without changing the lease. The immediate
/// sweep also witnesses that a failed store operation has completed before it
/// returns; the PostgreSQL mirror protects the awaited-rollback regression.
#[tokio::test]
async fn wrong_token_release_leaves_lease_reclaimable() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;

    assert_eq!(
        store
            .release(lease.lease_id, FencingToken(999), CostUnits(400), t(1))
            .await
            .unwrap_err(),
        AllocateError::Fenced
    );

    let reclaimed = store.reclaim_expired(t(61)).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].lease_id, lease.lease_id);
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);
    assert_conserved(&store);
}

/// Usage identifies a lease with the full `(lease, account, token)`
/// capability. Token and account mismatches are distinct rejection witnesses.
#[tokio::test]
async fn usage_rejects_mismatched_lease_capability() {
    const OTHER: AccountId = AccountId(2);
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: OTHER,
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;

    let mut wrong_token = usage(&lease, 1, 10, 1);
    wrong_token.source = UsageSource::Leased {
        lease_id: lease.lease_id,
        fencing_token: FencingToken(lease.fencing_token.0.checked_add(1).unwrap()),
    };
    let report = store.ingest(&[wrong_token], t(1)).await.unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 0, 1)
    );

    let mut wrong_account = usage(&lease, 2, 10, 1);
    wrong_account.account_id = OTHER;
    let report = store.ingest(&[wrong_account], t(1)).await.unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 0, 1)
    );

    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);
    assert_eq!(store.usage_recorded(OTHER), CostUnits::ZERO);
    assert_conserved(&store);
    assert!(store.conservation(OTHER).unwrap().holds());
}

/// INVARIANTS.md GL-9 (GL-136): a holder that never released cannot prove any
/// unit unspent, so its lease's remainder is forfeited at TTL as provisional
/// settlement loss. Nothing returns to the balance: executed-but-unflushed
/// work cannot become spendable again.
#[tokio::test]
async fn reclaim_forfeits_an_unreleased_remainder_as_provisional_loss() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));

    // 120 units of usage arrive before the crash.
    let report = store
        .ingest(&[usage(&lease, 1, 70, 10), usage(&lease, 2, 50, 20)], t(20))
        .await
        .unwrap();
    assert_eq!(report.accepted, 2);

    // Not yet expired: sweep is a no-op.
    assert!(store.reclaim_expired(t(59)).await.unwrap().is_empty());

    // TTL lapses: the 380 the holder never accounted for are forfeited.
    let reclaimed = store.reclaim_expired(t(60)).await.unwrap();
    assert_eq!(reclaimed[0].forfeited, CostUnits(380));
    assert_eq!(store.balance(ACCOUNT), CostUnits(500), "nothing returns");
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(120));
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().settlement_loss,
        CostUnits(380)
    );
    assert_conserved(&store);
}

/// GL-136: usage the holder committed but had not flushed at the sweep, from a
/// holder that outlived an outage, fits in the forfeit and is billed. It can
/// never exceed what was forfeited.
#[tokio::test]
async fn straggler_usage_after_reclaim_is_billed_against_the_forfeit() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 120, 10)], t(10))
        .await
        .unwrap();
    store.reclaim_expired(t(60)).await.unwrap();

    let report = store
        .ingest(&[usage(&lease, 2, 300, 50)], t(61))
        .await
        .unwrap();
    assert_eq!(report.accepted, 1, "billed, not dropped");
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(420));
    let over = store
        .ingest(&[usage(&lease, 3, 81, 55)], t(62))
        .await
        .unwrap();
    assert_eq!(over.rejected, 1, "80 forfeited units remain, not 81");
    let exact = store
        .ingest(&[usage(&lease, 4, 80, 55)], t(62))
        .await
        .unwrap();
    assert_eq!(exact.accepted, 1);
    let c = store.conservation(ACCOUNT).unwrap();
    assert_eq!(c.settlement_loss, CostUnits::ZERO);
    assert_eq!(c.settled_usage, CostUnits(500));
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    assert_conserved(&store);
}

/// INVARIANTS.md GL-9: an outage-sized backlog is split into bounded atomic
/// settlements without capping how many leases eventually settle.
#[tokio::test]
async fn expired_backlog_is_reclaimed_in_bounded_batches() {
    const OTHER: AccountId = AccountId(2);
    let store = store_with_balance(full_grant_policy(), 200).await;
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: OTHER,
            initial_balance: CostUnits(400),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let leases = [
        store
            .acquire(ACCOUNT, CostUnits(200), TTL, t(0))
            .await
            .unwrap()
            .grant,
        store
            .acquire(OTHER, CostUnits(200), TTL, t(0))
            .await
            .unwrap()
            .grant,
        store
            .acquire(OTHER, CostUnits(200), TTL, t(0))
            .await
            .unwrap()
            .grant,
    ];
    store
        .ingest(
            &[usage(&leases[0], 10, 25, 10), usage(&leases[2], 11, 50, 10)],
            t(10),
        )
        .await
        .unwrap();

    let limit = NonZeroUsize::new(2).unwrap();
    let first = store.reclaim_expired_batch(t(60), limit).await.unwrap();
    assert_eq!(first.len(), 2);
    assert!(first.is_saturated());

    let second = store.reclaim_expired_batch(t(60), limit).await.unwrap();
    assert_eq!(second.len(), 1);
    assert!(!second.is_saturated());

    let mut expected_ids: Vec<_> = leases.iter().map(|lease| lease.lease_id).collect();
    expected_ids.sort_by_key(|lease_id| lease_id.0);
    let mut reclaimed_ids: Vec<_> = first
        .reclaimed()
        .iter()
        .chain(second.reclaimed())
        .map(|lease| lease.lease_id)
        .collect();
    reclaimed_ids.sort_by_key(|lease_id| lease_id.0);
    assert_eq!(reclaimed_ids, expected_ids);
    // Every remainder is forfeited, none credited (GL-136).
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    assert_eq!(store.balance(OTHER), CostUnits::ZERO);
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(25));
    assert_eq!(store.usage_recorded(OTHER), CostUnits(50));
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().settlement_loss,
        CostUnits(175)
    );
    assert_eq!(
        store.conservation(OTHER).unwrap().settlement_loss,
        CostUnits(350)
    );
    assert_conserved(&store);
    let other_conservation = store.conservation(OTHER).unwrap();
    assert!(
        other_conservation.holds(),
        "conservation violated: {other_conservation:?}"
    );
}

/// INVARIANTS.md GL-9: a bounded batch settles the *oldest due* leases, and
/// stops at the first one that is not due.
///
/// `expired_backlog_is_reclaimed_in_bounded_batches` can see neither property:
/// its three leases are all due, all share one expiry, and their ids are
/// sorted before comparing. Here every lease has a distinct expiry, one is not
/// yet due, and the owning account ids run *opposite* to expiry order — so a
/// backend paging by account rather than by expiry returns a different page
/// and fails, instead of silently settling different leases from the reference
/// backend (GL-65).
#[tokio::test]
async fn a_bounded_reclaim_page_settles_the_oldest_due_leases_first() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    for id in 2..=4u128 {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits(100),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }

    // Account 4 expires first, account 1 last and not yet due at the cutoff.
    let mut leases = Vec::new();
    for (id, acquired_at) in [(4u128, 0i64), (3, 10), (2, 20), (1, 600)] {
        leases.push(
            store
                .acquire(AccountId(id), CostUnits(100), TTL, t(acquired_at))
                .await
                .unwrap()
                .grant,
        );
    }

    let limit = NonZeroUsize::new(2).unwrap();
    let first = store.reclaim_expired_batch(t(100), limit).await.unwrap();
    assert!(
        first.is_saturated(),
        "the page is full, so ordering decides it"
    );
    assert_eq!(
        first
            .reclaimed()
            .iter()
            .map(|lease| lease.account_id.0)
            .collect::<Vec<_>>(),
        vec![4, 3],
        "the two oldest expiries settle first; account order would give [2, 3]"
    );

    let second = store.reclaim_expired_batch(t(100), limit).await.unwrap();
    assert!(
        !second.is_saturated(),
        "the due prefix ends at the third lease"
    );
    assert_eq!(
        second
            .reclaimed()
            .iter()
            .map(|lease| lease.lease_id)
            .collect::<Vec<_>>(),
        vec![leases[2].lease_id],
        "the walk stops at the lease that is not yet due"
    );

    // The survivor stays unsettled until its own expiry passes.
    assert_eq!(store.balance(AccountId(1)), CostUnits::ZERO);
    assert_eq!(
        store.conservation(AccountId(1)).unwrap().settlement_loss,
        CostUnits::ZERO
    );
    let last = store.reclaim_expired_batch(t(700), limit).await.unwrap();
    assert_eq!(
        last.reclaimed()
            .iter()
            .map(|lease| lease.lease_id)
            .collect::<Vec<_>>(),
        vec![leases[3].lease_id]
    );
    assert_eq!(store.balance(AccountId(1)), CostUnits::ZERO);
    assert_eq!(
        store.conservation(AccountId(1)).unwrap().settlement_loss,
        CostUnits(100)
    );
    assert_conserved(&store);
}

#[test]
fn reclaim_batch_rejects_backend_results_over_the_limit() {
    let reclaimed = (0..3)
        .map(|id| ReclaimedLease {
            lease_id: tollgate_core::LeaseId(id),
            account_id: ACCOUNT,
            forfeited: CostUnits(1),
        })
        .collect();
    assert!(ReclaimBatch::try_new(reclaimed, NonZeroUsize::new(2).unwrap()).is_err());
}

/// INVARIANTS.md GL-7: replaying a batch never double-bills.
#[tokio::test]
async fn usage_replay_is_idempotent() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let batch = [usage(&lease, 1, 70, 10), usage(&lease, 2, 50, 10)];

    let first = store.ingest(&batch, t(10)).await.unwrap();
    assert_eq!((first.accepted, first.duplicate), (2, 0));
    let replay = store.ingest(&batch, t(11)).await.unwrap();
    assert_eq!((replay.accepted, replay.duplicate), (0, 2));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(120));

    // A duplicate *within* one batch is also caught, once.
    let with_dup = [usage(&lease, 3, 10, 12), usage(&lease, 3, 10, 12)];
    let report = store.ingest(&with_dup, t(12)).await.unwrap();
    assert_eq!((report.accepted, report.duplicate), (1, 1));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(130));
    assert_conserved(&store);
}

/// INVARIANTS.md GL-7: a successful mixed batch classifies every event once
/// while applying only accepted deltas across active and settled leases.
#[tokio::test]
async fn mixed_usage_batch_preserves_partial_acceptance() {
    const OTHER: AccountId = AccountId(2);
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: OTHER,
            initial_balance: CostUnits(400),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();

    let active = store
        .acquire(ACCOUNT, CostUnits(300), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let settled = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let other = store
        .acquire(OTHER, CostUnits(300), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .release(
            settled.lease_id,
            settled.fencing_token,
            CostUnits(170),
            t(5),
        )
        .await
        .unwrap();

    let prior = usage(&active, 1, 10, 2);
    assert_eq!(store.ingest(&[prior], t(2)).await.unwrap().accepted, 1);
    let mut replay_with_unrepresentable_units = prior;
    replay_with_unrepresentable_units.units = CostUnits(u64::MAX);
    let repeated = usage(&other, 4, 40, 6);
    let mut wrong_fence = usage(&other, 6, 10, 6);
    wrong_fence.source = UsageSource::Leased {
        lease_id: other.lease_id,
        fencing_token: FencingToken(other.fencing_token.0.checked_add(1).unwrap()),
    };
    let mut unknown_lease = usage(&other, 7, 10, 6);
    unknown_lease.source = UsageSource::Leased {
        lease_id: LeaseId(u128::MAX),
        fencing_token: other.fencing_token,
    };
    let batch = [
        usage(&active, 2, 20, 6),
        usage(&active, 10, i64::MAX as u64 + 1, 6),
        usage(&active, 11, u64::MAX, 6),
        replay_with_unrepresentable_units,
        wrong_fence,
        unknown_lease,
        usage(&settled, 3, 30, 4),
        repeated,
        repeated,
        usage(&active, 5, 15, 6),
        // Two overage events in the same batch as every other class, because
        // INVARIANTS.md GL-7 is about a *mixed* batch classifying each input
        // exactly once: one on a real account, one naming an account the
        // ledger has never heard of.
        overage_usage(ACCOUNT, 8, 25, 6),
        overage_usage(AccountId(u128::MAX), 9, 25, 6),
    ];

    let report = store.ingest(&batch, t(6)).await.unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (5, 2, 5)
    );
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(100));
    assert_eq!(store.usage_recorded(OTHER), CostUnits(40));
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().settlement_loss,
        CostUnits::ZERO
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().overage_recorded,
        CostUnits(25),
        "the overage event funds the units it billed"
    );
    assert_conserved(&store);
    let other_conservation = store.conservation(OTHER).unwrap();
    assert!(
        other_conservation.holds(),
        "conservation violated: {other_conservation:?}"
    );
}

#[tokio::test]
async fn graceful_release_returns_unspent() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 100, 5)], t(5))
        .await
        .unwrap();

    // Claiming more unspent than granted-minus-used is a surfaced bug.
    assert_eq!(
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(450), t(10))
            .await
            .unwrap_err(),
        AllocateError::InvalidRelease
    );

    // Honest release: flush happened, unspent = granted - used.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(400), t(10))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(900));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(100));
    assert_conserved(&store);

    // Double release is refused.
    assert_eq!(
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(0), t(11))
            .await
            .unwrap_err(),
        AllocateError::LeaseNotActive
    );
}

/// GL-109: consolidation is `release` then `acquire` in one transaction, and
/// the whole reason it is not those two calls is that the exchange must never
/// hand back less than it took. Under the default `shrink_divisor` of 2 the
/// separated form does exactly that: 29 unspent returned into a balance of 29
/// re-grants 29, and with a smaller balance it would re-grant less than was
/// returned. The floor is applied to the policy's answer, never to the
/// balance test.
#[tokio::test]
async fn consolidation_never_grants_less_than_it_folded_in() {
    let store = store_with_balance(GrantPolicy::default(), 58).await;
    let first = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(first.units, CostUnits(29), "the policy shrinks by half");
    assert_eq!(store.balance(ACCOUNT), CostUnits(29));

    let folded = store
        .consolidate(
            first.lease_id,
            first.fencing_token,
            first.units,
            CostUnits(100),
            CostUnits::ZERO,
            TTL,
            t(1),
        )
        .await
        .unwrap()
        .grant;
    assert!(
        folded.units >= first.units,
        "{} folded in, {} granted",
        first.units.get(),
        folded.units.get()
    );
    assert_ne!(folded.lease_id, first.lease_id, "a new lease, not a resize");
    assert!(folded.fencing_token > first.fencing_token);
    assert_conserved(&store);

    // The old capability is spent: the same transaction settled it, so a
    // holder cannot spend both halves of the exchange.
    assert_eq!(
        store
            .release(first.lease_id, first.fencing_token, CostUnits(0), t(2))
            .await
            .unwrap_err(),
        AllocateError::LeaseNotActive
    );
}

/// The case the issue reports, at the store. An instance holding a tail grant
/// that cannot fund the next quote ends up with one lease sized to everything
/// the account can still fund, rather than two fragments neither of which can.
#[tokio::test]
async fn consolidation_folds_the_tail_grant_and_the_ledger_into_one_lease() {
    let store = store_with_balance(full_grant_policy(), 58).await;
    // The stranded state exactly: 49 held by this instance, 9 left in the
    // ledger, and a 51-unit quote that neither can fund alone.
    let tail = store
        .acquire(ACCOUNT, CostUnits(49), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(tail.units, CostUnits(49));
    assert_eq!(store.balance(ACCOUNT), CostUnits(9));

    let folded = store
        .consolidate(
            tail.lease_id,
            tail.fencing_token,
            tail.units,
            CostUnits(100),
            CostUnits::ZERO,
            TTL,
            t(1),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        folded.units,
        CostUnits(58),
        "49 held plus 9 in the ledger, in one lease that can fund 51"
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    assert_conserved(&store);
}

/// GL-131: under the default divisor of 2, 30 held and 30 in the ledger
/// re-granted as 30 however often a 51-unit quote was refused. A refused
/// quote the restored balance can fund is demand, and the exchange grows to it.
#[tokio::test]
async fn consolidation_grows_to_a_proven_quote_under_a_shrinking_policy() {
    let store = store_with_balance(GrantPolicy::default(), 60).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(held.units, CostUnits(30));
    let same = store
        .consolidate(
            held.lease_id,
            held.fencing_token,
            held.units,
            CostUnits(1_000),
            CostUnits::ZERO,
            TTL,
            t(1),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        same.units,
        CostUnits(30),
        "without demand, the GL-109 floor"
    );
    let grown = store
        .consolidate(
            same.lease_id,
            same.fencing_token,
            same.units,
            CostUnits(1_000),
            CostUnits(51),
            TTL,
            t(2),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(grown.units, CostUnits(51));
    assert_eq!(store.balance(ACCOUNT), CostUnits(9));
    assert_conserved(&store);
}

/// Demand the restored balance cannot fund grows nothing: no grant would
/// serve it, and taking everything would park the balance behind a holder
/// that still refuses.
#[tokio::test]
async fn consolidation_never_grows_past_the_restored_balance() {
    let store = store_with_balance(GrantPolicy::default(), 60).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let kept = store
        .consolidate(
            held.lease_id,
            held.fencing_token,
            held.units,
            CostUnits(1_000),
            CostUnits(61),
            TTL,
            t(1),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(kept.units, CostUnits(30));
    assert_eq!(store.balance(ACCOUNT), CostUnits(30));
    assert_conserved(&store);
}

/// Growth takes one proven quote, not the balance: another instance still
/// acquires from what is left, under the ordinary shrinking policy.
#[tokio::test]
async fn growth_leaves_the_rest_for_another_instance() {
    let store = store_with_balance(GrantPolicy::default(), 100).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(held.units, CostUnits(50));
    let grown = store
        .consolidate(
            held.lease_id,
            held.fencing_token,
            held.units,
            CostUnits(1_000),
            CostUnits(70),
            TTL,
            t(1),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(grown.units, CostUnits(70));
    let other = store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(1))
        .await
        .unwrap()
        .grant;
    assert_eq!(other.units, CostUnits(15), "30 left, halved by the policy");
    assert_conserved(&store);
}

/// Failure is all-or-nothing, and which way it fails decides whether the
/// holder may keep serving. A refusal from inside the transaction rolls back,
/// so the lease is still active and still the caller's — the client relies on
/// exactly this to put it back in the slot.
#[tokio::test]
async fn a_refused_consolidation_leaves_the_original_lease_spendable() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);

    // Nothing held and nothing in the ledger: there is no grant to make.
    // The refused settlement would have recorded all 100 units as loss, so
    // the rolled-back exchange attests nothing about remaining funding.
    assert_eq!(
        store
            .consolidate(
                lease.lease_id,
                lease.fencing_token,
                CostUnits::ZERO,
                CostUnits(100),
                CostUnits::ZERO,
                TTL,
                t(1)
            )
            .await
            .unwrap_err(),
        AllocateError::InsufficientBalance
    );
    // Rolled back: the lease is untouched, and a later honest release still
    // returns its units.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(100), t(2))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
    assert_conserved(&store);
}

/// A stale or unknown capability consolidates nothing, exactly as it releases
/// nothing (INVARIANTS.md GL-4). The account's balance must not move on the
/// strength of a token the ledger does not recognise.
#[tokio::test]
async fn consolidating_without_the_lease_capability_moves_no_units() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let before = store.balance(ACCOUNT);

    assert_eq!(
        store
            .consolidate(
                lease.lease_id,
                FencingToken(lease.fencing_token.0 + 7),
                CostUnits(400),
                CostUnits(400),
                CostUnits::ZERO,
                TTL,
                t(1)
            )
            .await
            .unwrap_err(),
        AllocateError::Fenced
    );
    assert_eq!(
        store
            .consolidate(
                LeaseId(9_999),
                lease.fencing_token,
                CostUnits(400),
                CostUnits(400),
                CostUnits::ZERO,
                TTL,
                t(1)
            )
            .await
            .unwrap_err(),
        AllocateError::UnknownLease
    );
    // An over-claim is a client accounting bug on the release half, and it
    // must refuse before the acquire half draws anything.
    assert_eq!(
        store
            .consolidate(
                lease.lease_id,
                lease.fencing_token,
                CostUnits(401),
                CostUnits(400),
                CostUnits::ZERO,
                TTL,
                t(1)
            )
            .await
            .unwrap_err(),
        AllocateError::InvalidRelease
    );
    assert_eq!(store.balance(ACCOUNT), before, "no half committed alone");
    assert_conserved(&store);
}

/// An invalid TTL is rejected before the ledger moves at all, which is what
/// stops a consolidation from settling a lease it then cannot replace.
#[tokio::test]
async fn a_consolidation_with_an_invalid_ttl_settles_nothing() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(
        store
            .consolidate(
                lease.lease_id,
                lease.fencing_token,
                CostUnits(400),
                CostUnits(400),
                CostUnits::ZERO,
                SignedDuration::ZERO,
                t(1)
            )
            .await
            .unwrap_err(),
        AllocateError::InvalidTtl
    );
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(400), t(2))
        .await
        .expect("the lease was never settled");
    assert_conserved(&store);
}

/// Review finding GL-1, store half: reclaim waits out the grace window past
/// expiry, so work committed inside the holder's usability window (which
/// ends *before* expiry) has margin + grace to be flushed and billed; a
/// graceful release arriving during the grace window is honored, not
/// refused.
#[tokio::test]
async fn reclaim_waits_for_grace_and_release_works_within_it() {
    let store = store_with_balance(
        GrantPolicy {
            shrink_divisor: 1,
            min_grant: CostUnits(1),
            max_ttl: SignedDuration::from_secs(300),
            reclaim_grace: SignedDuration::from_secs(30),
        },
        1_000,
    )
    .await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant; // expires t(60), reclaimable from t(90)

    // Inside the grace window: no reclaim yet, and late-arriving usage for
    // work committed before expiry still bills.
    assert!(store.reclaim_expired(t(60)).await.unwrap().is_empty());
    assert!(store.reclaim_expired(t(89)).await.unwrap().is_empty());
    let report = store
        .ingest(&[usage(&lease, 1, 120, 59)], t(65))
        .await
        .unwrap();
    assert_eq!(report.accepted, 1);

    // A slow graceful shutdown can still release within grace.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(380), t(70))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(880));
    assert_conserved(&store);

    // A second lease left to lapse settles only once grace runs out.
    let lease2 = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(70))
        .await
        .unwrap()
        .grant; // expires t(130)
    assert!(store.reclaim_expired(t(159)).await.unwrap().is_empty());
    let reclaimed = store.reclaim_expired(t(160)).await.unwrap();
    assert_eq!(reclaimed[0].lease_id, lease2.lease_id);
    assert_eq!(reclaimed[0].forfeited, CostUnits(400));
    assert_conserved(&store);
}

/// Usage committed before a release but flushed after it converts the
/// release's provisional settlement loss into billed usage — the ordering
/// tolerance the client's quiescence-gated release relies on.
#[tokio::test]
async fn straggler_usage_after_release_is_billed() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;

    // The holder spent 30 units locally but only flushed after releasing
    // unspent = 470 (remaining on its counter). Provisional loss: 30.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(470), t(10))
        .await
        .unwrap();
    let c = store.conservation(ACCOUNT).unwrap();
    assert_eq!(c.settlement_loss, CostUnits(30));

    let report = store
        .ingest(&[usage(&lease, 1, 30, 5)], t(11))
        .await
        .unwrap();
    assert_eq!(report.accepted, 1);
    let c = store.conservation(ACCOUNT).unwrap();
    assert_eq!(c.settlement_loss, CostUnits::ZERO);
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(30));
    assert!(c.holds());

    // But usage beyond the provisional gap still cannot fit — conservation
    // wins over a claim that would double-count.
    let report = store
        .ingest(&[usage(&lease, 2, 1, 12)], t(12))
        .await
        .unwrap();
    assert_eq!(report.rejected, 1);
}

/// Review finding GL-7: recreating an account is refused and touches nothing —
/// balance, ledger totals, and the fencing sequence survive intact.
#[tokio::test]
async fn recreate_account_is_refused_and_nondestructive() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;

    assert_eq!(
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: ACCOUNT,
                initial_balance: CostUnits(5),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap_err(),
        CreateAccountError::AlreadyExists
    );

    assert_eq!(store.balance(ACCOUNT), CostUnits(600));
    let replacement = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(1))
        .await
        .unwrap()
        .grant;
    assert!(
        replacement.fencing_token > lease.fencing_token,
        "fencing sequence must survive a refused recreate"
    );
    assert_conserved(&store);
}

#[tokio::test]
async fn a_non_active_account_refuses_leases() {
    // Both non-Active statuses refuse, under one deny reason: no client acts
    // on the distinction (GL-51).
    for status in [AccountStatus::Suspended, AccountStatus::Closed] {
        let store = store_with_balance(GrantPolicy::default(), 1_000).await;
        // Through `AdminStore`, matching the PostgreSQL mirror. The two had
        // drifted: this side called the inherent method, so the trait
        // implementation could be replaced by `Ok(())` — suspending an account
        // and still serving it — with the whole suite green (GL-43).
        AdminStore::set_account_status(&*store, ACCOUNT, status)
            .await
            .unwrap();
        assert_eq!(
            store
                .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
                .await
                .unwrap_err(),
            AllocateError::AccountInactive,
            "{status:?} must refuse leases"
        );
    }
}

#[tokio::test]
async fn unknown_account_status_update_is_refused() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let unknown = AccountId(999);

    for status in [
        AccountStatus::Active,
        AccountStatus::Suspended,
        AccountStatus::Closed,
    ] {
        assert_eq!(
            AdminStore::set_account_status(&*store, unknown, status)
                .await
                .unwrap_err(),
            SetStatusError::UnknownAccount,
            "an unknown account cannot be set to {status:?}"
        );
    }

    store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .expect("refusing the unknown account leaves existing accounts active");
}

#[tokio::test]
async fn creating_a_suspended_account_denies_from_birth() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Suspended,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .expect("creation succeeds");

    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
            .await
            .unwrap_err(),
        AllocateError::AccountInactive,
        "a suspended account refuses from creation, not only after a transition"
    );
}

/// GL-48's enumeration seam, and the detail the whole removal-vs-revocation
/// distinction rests on: a revoked principal stays in the catalogue. Its
/// tombstone *is* the record of the revocation, so an instance must keep
/// tracking it — dropping it would make it indistinguishable from a principal
/// that never existed, which is the resurrection INVARIANTS.md GL-15 forbids.
#[tokio::test]
async fn enumerating_principals_includes_revoked_ones() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    assert_eq!(
        store.principals().await.unwrap(),
        Some(Vec::new()),
        "an empty catalogue is Some(empty), never None"
    );

    let snapshot = || {
        publishable(Arc::new(
            AccountSnapshot::builder(
                ACCOUNT,
                Generation(1),
                AccountStatus::Active,
                t(10_000),
                PermissionBits::ALL,
                ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
            )
            .build(),
        ))
    };
    let live = Principal(1);
    let revoked = Principal(2);
    AdminStore::publish_snapshot(&*store, live, snapshot())
        .await
        .expect("snapshot fixture matches its account and credential");
    AdminStore::publish_snapshot(&*store, revoked, snapshot())
        .await
        .expect("snapshot fixture matches its account and credential");
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    let mut listed = store.principals().await.unwrap().expect("enumerable");
    listed.sort_by_key(|principal| principal.0);
    assert_eq!(listed, vec![live, revoked]);
}

/// `max_ttl` is the allocator's hard cap on how long any one lease may hold
/// units, which is what bounds the time a crashed holder can strand them
/// (INVARIANTS.md GL-9). Nothing asserted the clamp: a request for an hour
/// against a five-minute policy could have been honoured in full.
#[tokio::test]
async fn a_ttl_beyond_the_policy_maximum_is_clamped() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(
            ACCOUNT,
            CostUnits(100),
            SignedDuration::from_secs(3_600),
            t(0),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        lease.expires_at,
        t(300),
        "the policy caps the lease at max_ttl, not at what the caller asked for"
    );

    // At or under the cap the caller's own TTL stands.
    let exact = store
        .acquire(
            ACCOUNT,
            CostUnits(100),
            SignedDuration::from_secs(300),
            t(0),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(exact.expires_at, t(300));
    let shorter = store
        .acquire(ACCOUNT, CostUnits(100), SignedDuration::from_secs(30), t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(shorter.expires_at, t(30));
}

/// Funding an account is the only way quota enters the system, and neither
/// suite exercised it: `deposit` could return `Ok(())` without moving a single
/// unit and nothing failed (GL-43). A silently ignored top-up means an account
/// that was paid for keeps being denied.
#[tokio::test]
async fn depositing_funds_the_account_and_the_ledger_agrees() {
    // Full grants, so the acquire below reflects the deposited balance
    // rather than the default policy's halving.
    let store = store_with_balance(full_grant_policy(), 100).await;
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));

    AdminStore::deposit(&*store, ACCOUNT, CostUnits(400))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));

    // Deposits move `deposited` too, or the conservation equation would read
    // the top-up as units appearing from nowhere.
    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(conservation.deposited, CostUnits(500));
    assert!(conservation.holds(), "conservation: {conservation:?}");

    // And the new balance is spendable, which is the point of depositing.
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(lease.units, CostUnits(500));
    assert_conserved(&store);

    assert_eq!(
        AdminStore::deposit(&*store, AccountId(999), CostUnits(1))
            .await
            .unwrap_err(),
        AllocateError::UnknownAccount,
        "an unknown account is refused, not silently created"
    );
}

#[tokio::test]
async fn snapshot_publish_fetch_and_push() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(42);
    let snapshot = Arc::new(
        AccountSnapshot::builder(
            ACCOUNT,
            Generation(3),
            AccountStatus::Active,
            t(10_000),
            PermissionBits::ALL,
            ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
            Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
        )
        .build(),
    );

    let mut updates = store.subscribe();
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Unknown
    ));
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::clone(&snapshot)))
        .await
        .expect("snapshot fixture matches its account and credential");

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    assert_eq!(fetched.generation, Generation(3));
    // A push is sent before the call that caused it returns, so a missing one
    // fails here rather than waiting for it.
    let pushed = updates.try_recv().expect("a publication is pushed");
    assert_eq!(pushed.principal, principal);
    let SnapshotResolution::Present(pushed) = pushed.resolution else {
        panic!("publish push must be present");
    };
    assert_eq!(pushed.generation, Generation(3));

    // Generation monotonicity (backend parity with Postgres — review
    // finding GL-5): a replayed older publish neither replaces the row nor
    // pushes an update.
    let mut older = (*snapshot).clone();
    older.generation = Generation(2);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(older)))
        .await
        .expect("snapshot fixture matches its account and credential");
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("newest snapshot must remain present");
    };
    assert_eq!(fetched.generation, Generation(3));
    assert!(
        updates.try_recv().is_err(),
        "a discarded rollback must not be pushed"
    );

    // Revocation retains generation 3 as a tombstone. A delayed generation-2
    // publication cannot recreate the principal; generation 4 can.
    AdminStore::remove_snapshot(&*store, principal)
        .await
        .unwrap();
    let removed = updates.try_recv().expect("a removal is pushed");
    assert!(matches!(
        removed.resolution,
        SnapshotResolution::Revoked {
            generation: Generation(3)
        }
    ));
    let mut replayed = (*snapshot).clone();
    replayed.generation = Generation(2);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(replayed)))
        .await
        .expect("snapshot fixture matches its account and credential");
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Revoked {
            generation: Generation(3)
        }
    ));
    assert!(updates.try_recv().is_err());

    let mut newer = (*snapshot).clone();
    newer.generation = Generation(4);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(newer)))
        .await
        .expect("snapshot fixture matches its account and credential");
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("newer snapshot must supersede revocation");
    };
    assert_eq!(fetched.generation, Generation(4));
}

#[tokio::test]
async fn staged_limits_round_trip_through_the_memory_store() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(43);
    let limits = ResolvedLimits::new(64)
        .with_weighted_rate_compatibility_fallback(1_000, 2_000)
        .with_request_rate(NonZeroU32::new(10).unwrap(), NonZeroU32::new(20).unwrap())
        .with_concurrency(
            NonZeroU32::new(4).unwrap(),
            Some(NonZeroU32::new(2).unwrap()),
        )
        .unwrap();
    let snapshot = AccountSnapshot::builder(
        ACCOUNT,
        Generation(1),
        AccountStatus::Active,
        t(10_000),
        PermissionBits::ALL,
        limits,
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .build();
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(snapshot)))
        .await
        .expect("snapshot fixture matches its account and credential");

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    assert_eq!(fetched.limits, limits);
}

#[test]
#[cfg(feature = "wire")]
fn legacy_limit_wire_defaults_new_dimensions_without_changing_weighted_rate() {
    let limits: ResolvedLimits = serde_json::from_value(serde_json::json!({
        "max_items_per_request": 64,
        "rate_units_per_second": 1_000,
        "rate_burst_units": 2_000
    }))
    .unwrap();
    assert!(limits.weighted_rate().is_some());
    assert_eq!(limits.request_rate(), None);
    assert_eq!(limits.max_concurrent_requests(), None);
    assert_eq!(limits.principal_max_concurrent_requests(), None);
}

// ---- unified account suspension (GL-51) -------------------------------------
//
// The reference implementation of INVARIANTS.md GL-22. Every scenario drives
// `AdminStore` rather than an inherent helper: this pair of suites has already
// caught one divergence where the memory trait body could have been `Ok(())`
// with everything green (GL-43), and a status change that quietly did nothing is
// exactly the failure being fixed.

/// A snapshot for `account`, so a test can give one account several
/// principals and a second account one of its own.
fn account_snapshot(account: AccountId, generation: u64, status: AccountStatus) -> AccountSnapshot {
    AccountSnapshot::builder(
        account,
        Generation(generation),
        status,
        t(10_000),
        PermissionBits::ALL,
        ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .build()
}

async fn status_of(store: &MemoryStore, principal: Principal) -> (AccountStatus, Generation) {
    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("principal {principal} must be present");
    };
    (snapshot.status, snapshot.generation)
}

/// **The one that matters.** One operator action moves both records: the
/// ledger stops granting leases *and* every live snapshot of the account
/// carries the new status, at a higher generation.
///
/// Before GL-51 the first happened and the second did not, so an operator who
/// deactivated an account watched it keep serving.
#[tokio::test]
async fn suspending_an_account_stops_leases_and_republishes_its_snapshots() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let first = Principal(10);
    let second = Principal(11);
    for principal in [first, second] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }

    let change = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        (change.outcome.republished, change.outcome.unreadable),
        (2, 0),
        "the reported blast radius is both live principals"
    );

    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
            .await
            .unwrap_err(),
        AllocateError::AccountInactive,
        "the ledger half"
    );
    for principal in [first, second] {
        assert_eq!(
            status_of(&store, principal).await,
            (AccountStatus::Suspended, Generation(4)),
            "the snapshot half, for {principal}"
        );
    }
}

/// The account predicate earns its place: a status change is scoped to one
/// account and must not touch a bystander's snapshots or bump their
/// generations.
#[tokio::test]
async fn suspension_republishes_only_the_suspended_accounts_snapshots() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let other_account = AccountId(2);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: other_account,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let mine = Principal(10);
    let theirs = Principal(20);
    AdminStore::publish_snapshot(
        &*store,
        mine,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    AdminStore::publish_snapshot(
        &*store,
        theirs,
        publishable(Arc::new(account_snapshot(
            other_account,
            7,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();

    assert_eq!(
        status_of(&store, mine).await,
        (AccountStatus::Suspended, Generation(4))
    );
    assert_eq!(
        status_of(&store, theirs).await,
        (AccountStatus::Active, Generation(7)),
        "another account's snapshot is untouched, generation included"
    );
    store
        .acquire(other_account, CostUnits(100), TTL, t(0))
        .await
        .expect("and it can still lease");
}

/// Revocation stays a separate mechanism. Republishing a tombstone would
/// resurrect a revoked credential, which INVARIANTS.md GL-15 forbids, so a
/// status change must leave it revoked *at its original generation* — a bump
/// would shadow a later legitimate republish.
#[tokio::test]
async fn suspending_an_account_does_not_resurrect_revoked_principals() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let live = Principal(10);
    let revoked = Principal(11);
    for principal in [live, revoked] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();

    assert_eq!(
        status_of(&store, live).await,
        (AccountStatus::Suspended, Generation(4))
    );
    assert!(
        matches!(
            store.snapshot(revoked).await.unwrap(),
            SnapshotResolution::Revoked {
                generation: Generation(3)
            }
        ),
        "a tombstone stays revoked, at its own generation"
    );
}

/// The return path, and the reason the transition is not one-way for
/// `Suspended`: reactivation restores admission and bumps again.
#[tokio::test]
async fn reactivating_an_account_restores_admission_and_bumps_generations() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();

    assert_eq!(
        status_of(&store, principal).await,
        (AccountStatus::Active, Generation(5)),
        "each transition is its own generation; they never move backward"
    );
    store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .expect("reactivation restores leasing");
}

/// `Closed` is terminal, and the refusal changes *nothing* — not the ledger,
/// not one snapshot, not one generation. A refusal that half-applied would be
/// the divergence this whole mechanism exists to abolish.
#[tokio::test]
async fn a_closed_account_cannot_be_reactivated() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Closed)
        .await
        .unwrap();
    let after_close = status_of(&store, principal).await;

    for status in [AccountStatus::Active, AccountStatus::Suspended] {
        assert_eq!(
            AdminStore::set_account_status(&*store, ACCOUNT, status)
                .await
                .unwrap_err(),
            SetStatusError::AccountClosed,
            "a closed account cannot become {status:?}"
        );
        assert_eq!(
            status_of(&store, principal).await,
            after_close,
            "and the refusal moved nothing"
        );
        assert_eq!(
            store
                .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
                .await
                .unwrap_err(),
            AllocateError::AccountInactive,
            "including the ledger"
        );
    }

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Closed)
        .await
        .expect("Closed -> Closed is a no-op, not a refusal");
}

/// Convergent, not merely idempotent: a repeat rewrites nothing, so it bumps
/// no generation and emits no push. Generation churn on every retry would
/// invalidate every instance's cache for no change.
/// The class is one fact with one writer, and the operator action moves both
/// records (GL-99). Exactly the ownership `set_account_status` established: a
/// control plane publishing it per credential would leave some of an account's
/// principals assured and some best-effort, with a request's treatment
/// depending on which credential it arrived with.
#[tokio::test]
async fn a_capacity_class_change_republishes_every_live_snapshot() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let first = Principal(10);
    let second = Principal(11);
    for principal in [first, second] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }

    let change = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(
        (change.outcome.republished, change.outcome.unreadable),
        (2, 0)
    );

    for principal in [first, second] {
        let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
            panic!("the snapshot must be present");
        };
        assert_eq!(snapshot.capacity_class, CapacityClass::BestEffort);
        assert_eq!(snapshot.generation, Generation(4));
        assert_eq!(
            snapshot.status,
            AccountStatus::Active,
            "a class change must not touch the other account-owned fact"
        );
    }
}

/// A repeat converges: nothing is rewritten and no generation moves, so an
/// operator retrying a class change does not invalidate every instance's
/// pinned snapshot for nothing.
#[tokio::test]
async fn repeating_a_capacity_class_change_publishes_nothing_new() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();

    let change = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(
        (change.outcome.republished, change.outcome.unreadable),
        (0, 0)
    );

    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert_eq!(
        snapshot.generation,
        Generation(4),
        "the repeat bumped nothing"
    );
}

/// Reclassifying must not resurrect a tombstone (INVARIANTS.md GL-15) — the same
/// rule a status change follows, and the reason `plan_republish` skips revoked
/// records rather than filtering by account alone.
#[tokio::test]
async fn a_capacity_class_change_does_not_resurrect_revoked_principals() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let live = Principal(10);
    let revoked = Principal(11);
    for principal in [live, revoked] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    let change = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(
        change.outcome.republished, 1,
        "only the live principal moved"
    );
    assert!(matches!(
        store.snapshot(revoked).await.unwrap(),
        SnapshotResolution::Revoked { .. }
    ));
}

/// One writer for one fact: a publish may *carry* the account's class but may
/// not change it. Without this guard a control plane could reintroduce, one
/// principal at a time, exactly the divergence the account-wide mutation
/// exists to abolish.
#[tokio::test]
async fn a_publish_contradicting_the_ledger_class_is_refused() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);

    let mut snapshot = account_snapshot(ACCOUNT, 3, AccountStatus::Active);
    snapshot.capacity_class = CapacityClass::BestEffort;
    let error = AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(snapshot)))
        .await
        .expect_err("a publish may not change the account's class");
    assert!(matches!(
        error,
        PublishSnapshotError::CapacityClassMismatch {
            ledger: CapacityClass::Assured,
            submitted: CapacityClass::BestEffort,
        }
    ));

    // Carrying the current class is fine.
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .expect("a publish carrying the ledger's class is accepted");
}

/// The other half of one-writer-for-one-fact: once the ledger *has* been
/// reclassified, a publish carrying the new class is accepted and one carrying
/// the old one is refused.
///
/// The refusal test above only ever reads an `Assured` ledger, so a backend
/// that recognized `Assured` and nothing else would satisfy it. That is not a
/// hypothetical shape: PostgreSQL reads the class back from a stored string,
/// and mutation testing showed its `BestEffort` arm could be deleted with
/// every class test still green.
#[tokio::test]
async fn a_publish_matching_a_reclassified_ledger_is_accepted() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();

    let mut matching = account_snapshot(ACCOUNT, 3, AccountStatus::Active);
    matching.capacity_class = CapacityClass::BestEffort;
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(matching)))
        .await
        .expect("a publish carrying the ledger's current class is accepted");

    // And the default is now the contradiction, in the direction the first
    // test cannot reach.
    let error = AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            4,
            AccountStatus::Active,
        ))),
    )
    .await
    .expect_err("`Assured` now contradicts the ledger");
    assert!(matches!(
        error,
        PublishSnapshotError::CapacityClassMismatch {
            ledger: CapacityClass::BestEffort,
            submitted: CapacityClass::Assured,
        }
    ));
}

/// An account is *born* with its class, not merely reclassified into one.
///
/// `AccountConfig` carries the field, and nothing else read it back: every
/// existing scenario creates an `Assured` account, so a `create_account` that
/// ignored the config and stored the default would satisfy the entire suite.
/// This is the class sibling of `creating_a_suspended_account_denies_from_birth`.
#[tokio::test]
async fn an_account_can_be_born_best_effort() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let born = AccountId(77);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: born,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::BestEffort,
        },
    )
    .await
    .unwrap();

    let mut snapshot = account_snapshot(born, 3, AccountStatus::Active);
    snapshot.capacity_class = CapacityClass::BestEffort;
    AdminStore::publish_snapshot(&*store, Principal(20), publishable(Arc::new(snapshot)))
        .await
        .expect("the account was created best-effort, so a matching publish is accepted");

    let error = AdminStore::publish_snapshot(
        &*store,
        Principal(21),
        publishable(Arc::new(account_snapshot(born, 3, AccountStatus::Active))),
    )
    .await
    .expect_err("`Assured` contradicts the class the account was born with");
    assert!(matches!(
        error,
        PublishSnapshotError::CapacityClassMismatch {
            ledger: CapacityClass::BestEffort,
            submitted: CapacityClass::Assured,
        }
    ));
}

/// The class sibling of `a_status_change_that_cannot_republish_moves_neither_record`.
///
/// The two transitions share one republish routine, so the *plan-before-apply*
/// rule is proved once for both; what this adds is that the class change's own
/// ledger write is inside that atomicity rather than beside it. Writing the
/// column and then republishing would leave a best-effort account with assured
/// snapshots behind an overflow — the divergence INVARIANTS.md GL-22 forbids,
/// reached from inside the mechanism that exists to prevent it.
#[tokio::test]
async fn a_capacity_class_change_that_cannot_republish_moves_neither_record() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            u64::MAX,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    let error = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap_err();
    assert!(
        matches!(error, SetStatusError::Storage(_)),
        "an unrepublishable snapshot surfaces, rather than being skipped: {error:?}"
    );

    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must still be present");
    };
    assert_eq!(
        (snapshot.capacity_class, snapshot.generation),
        (CapacityClass::Assured, Generation(u64::MAX)),
        "the snapshot half did not move"
    );

    // And neither did the ledger: a publish carrying `Assured` is still the
    // one that matches.
    AdminStore::publish_snapshot(
        &*store,
        Principal(11),
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .expect("the ledger half did not move either");
}

/// An unknown account is a refusal, never a silent no-op, and a closed account
/// is terminal — the same two conditions `set_account_status` enforces, which
/// is why they share `SetStatusError`.
#[tokio::test]
async fn reclassifying_an_unknown_or_closed_account_is_refused() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    assert!(matches!(
        AdminStore::set_capacity_class(&*store, AccountId(u128::MAX), CapacityClass::BestEffort)
            .await,
        Err(SetStatusError::UnknownAccount)
    ));

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Closed)
        .await
        .unwrap();
    assert!(matches!(
        AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort).await,
        Err(SetStatusError::AccountClosed)
    ));
}

#[tokio::test]
async fn repeating_a_status_change_publishes_nothing_new() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();

    let mut updates = store.subscribe();
    let change = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        change.outcome.republished, 0,
        "a repeat reports zero, which is how an operator sees it changed nothing"
    );

    assert_eq!(
        status_of(&store, principal).await,
        (AccountStatus::Suspended, Generation(4)),
        "already at the target status, so not rewritten"
    );
    assert!(
        updates.try_recv().is_err(),
        "and nothing was pushed for a change that did not happen"
    );
}

/// Every republished principal is pushed, so an in-process instance learns in
/// milliseconds rather than at the refresh interval.
#[tokio::test]
async fn a_status_change_pushes_every_republished_principal() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let first = Principal(10);
    let second = Principal(11);
    let revoked = Principal(12);
    for principal in [first, second, revoked] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    let mut updates = store.subscribe();
    let change = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        change.outcome.republished, 2,
        "the tombstone is not republished, so it is not counted either"
    );

    let mut pushed = Vec::new();
    while let Ok(push) = updates.try_recv() {
        let SnapshotResolution::Present(snapshot) = push.resolution else {
            panic!("a status change republishes; it never revokes");
        };
        assert_eq!(snapshot.status, AccountStatus::Suspended);
        pushed.push(push.principal);
    }
    assert_eq!(
        pushed,
        vec![first, second],
        "one push per live principal, ordered, and none for the tombstone"
    );
}

/// A class change pushes as a status change does, so an in-process instance
/// applies the new class without waiting for its refresh (INVARIANTS.md GL-22).
#[tokio::test]
async fn a_capacity_class_change_pushes_every_republished_principal() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let first = Principal(10);
    let second = Principal(11);
    let revoked = Principal(12);
    for principal in [first, second, revoked] {
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap();
    }
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    let mut updates = store.subscribe();
    let change = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(change.outcome.republished, 2);

    let mut pushed = Vec::new();
    while let Ok(push) = updates.try_recv() {
        let SnapshotResolution::Present(snapshot) = push.resolution else {
            panic!("a class change republishes; it never revokes");
        };
        assert_eq!(snapshot.capacity_class, CapacityClass::BestEffort);
        pushed.push(push.principal);
    }
    assert_eq!(
        pushed,
        vec![first, second],
        "one push per live principal, ordered, and none for the tombstone"
    );
}

/// The door the unification would otherwise leave open: publishing a snapshot
/// whose status contradicts the ledger would recreate the two-record
/// disagreement one principal at a time.
#[tokio::test]
async fn publishing_a_snapshot_that_contradicts_the_ledger_is_refused() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();

    assert_eq!(
        AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                3,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap_err(),
        PublishSnapshotError::StatusMismatch {
            ledger: AccountStatus::Suspended,
            submitted: AccountStatus::Active,
        },
    );
    assert!(
        matches!(
            store.snapshot(principal).await.unwrap(),
            SnapshotResolution::Unknown
        ),
        "and the refusal wrote nothing"
    );

    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Suspended,
        ))),
    )
    .await
    .expect("a publish carrying the ledger's status is fine");

    // An account the ledger does not hold has no status for a snapshot to
    // agree with, so nothing is published for it.
    assert_eq!(
        AdminStore::publish_snapshot(
            &*store,
            Principal(99),
            publishable(Arc::new(account_snapshot(
                AccountId(4_242),
                1,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap_err(),
        PublishSnapshotError::UnknownAccount {
            account_id: AccountId(4_242)
        },
    );
    assert!(matches!(
        store.snapshot(Principal(99)).await.unwrap(),
        SnapshotResolution::Unknown
    ));
}

/// A refusal moves *nothing*, including when it comes from the snapshot half.
///
/// A snapshot already at `Generation(u64::MAX)` cannot be republished, and the
/// tempting shape — write the ledger, then loop the snapshots — would leave the
/// account suspended with `Active` snapshots behind that overflow. That is the
/// divergence INVARIANTS.md GL-22 forbids, reachable from inside the mechanism
/// meant to prevent it, so the transition plans every write before applying
/// any.
#[tokio::test]
async fn a_status_change_that_cannot_republish_moves_neither_record() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let principal = Principal(10);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            u64::MAX,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    let error = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap_err();
    assert!(
        matches!(error, SetStatusError::Storage(_)),
        "an unrepublishable snapshot surfaces, rather than being skipped: {error:?}"
    );

    assert_eq!(
        status_of(&store, principal).await,
        (AccountStatus::Active, Generation(u64::MAX)),
        "the snapshot half did not move"
    );
    store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .expect("and neither did the ledger half");
}

/// Overage bills and funds in the same transaction. Without the funding half
/// the equation would fail by exactly the overage, so the negative control is
/// the point of the test rather than decoration.
#[tokio::test]
async fn overage_usage_is_billed_and_funds_itself() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let before = store.conservation(ACCOUNT).unwrap();
    assert_eq!(before.overage_recorded, CostUnits::ZERO);

    let report = store
        .ingest(&[overage_usage(ACCOUNT, 1, 40, 1)], t(1))
        .await
        .unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (1, 0, 0)
    );

    let after = store.conservation(ACCOUNT).unwrap();
    assert_eq!(after.overage_recorded, CostUnits(40));
    assert_eq!(after.settled_usage, CostUnits(40));
    assert_eq!(after.deposited, before.deposited, "no deposit was made");
    assert_eq!(after.balance, before.balance, "and no balance was spent");
    assert!(after.holds(), "conservation violated: {after:?}");
    assert!(
        !Conservation {
            overage_recorded: CostUnits::ZERO,
            ..after
        }
        .holds(),
        "the funding term must be what closes the equation"
    );
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(40));
}

/// The one thing an overage event is checked against. It has no capability to
/// verify and no lease capacity to fit inside, so an account that does not
/// exist is the only way it can be wrong.
#[tokio::test]
async fn overage_usage_for_an_unknown_account_is_rejected() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let report = store
        .ingest(&[overage_usage(AccountId(u128::MAX), 1, 40, 1)], t(1))
        .await
        .unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 0, 1)
    );
    assert_conserved(&store);
}

/// `request_id` is the only idempotency axis and is independent of how the
/// units were funded, which is what lets INVARIANTS.md GL-7 survive the leaseless
/// event unchanged.
#[tokio::test]
async fn an_overage_replay_is_idempotent() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let event = overage_usage(ACCOUNT, 1, 40, 1);
    assert_eq!(store.ingest(&[event], t(1)).await.unwrap().accepted, 1);
    let report = store.ingest(&[event, event], t(2)).await.unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 2, 0)
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().overage_recorded,
        CostUnits(40),
        "a replay bills once, so it funds once"
    );
    assert_conserved(&store);
}

/// INVARIANTS.md GL-11 for the funding term: a total that cannot be represented
/// is surfaced, never wrapped and never quietly dropped. Both columns move
/// together or neither does, so an overflow in either is the same refusal.
///
/// Mirrored by `overage_accounting_overflow_is_surfaced` in the Postgres
/// suite, which reaches the same verdict through its own arithmetic.
#[tokio::test]
async fn overage_accounting_overflow_is_surfaced() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    // Fill the funding total to the top of its domain, which an accepted event
    // is allowed to do.
    assert_eq!(
        store
            .ingest(&[overage_usage(ACCOUNT, 1, u64::MAX - 1_000, 1)], t(1))
            .await
            .unwrap()
            .accepted,
        1
    );
    let before = store.conservation(ACCOUNT).unwrap();
    assert_eq!(before.overage_recorded, CostUnits(u64::MAX - 1_000));

    let error = store
        .ingest(&[overage_usage(ACCOUNT, 2, 1, 2)], t(2))
        .await
        .expect_err("a total that cannot be represented must be surfaced");
    assert!(
        error.to_string().contains("overage accounting overflow"),
        "unexpected error: {error}"
    );

    assert!(
        !error.is_retryable(),
        "a monotonic overflow cannot recover on retry"
    );

    let after = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        (after.overage_recorded, after.settled_usage),
        (before.overage_recorded, before.settled_usage),
        "a refused event moves neither column"
    );
}

/// The commit-time elastic fallback's billing, seen from the sink — and the
/// reason [`Reservation::usage_event`] reads the terminal phase rather than
/// the funding receipt.
///
/// A fallback happens *because* the lease's usability window lapsed, and the
/// receipt it held returns to the lease: the lease never funded that work. So
/// the bill names no lease capability. A leased-sourced bill for the same work
/// would claim lease units the settlement already accounted for: credited by
/// a release, where it is rejected and the charge is lost, or forfeited at
/// reclaim (GL-136), where it would bill the work against loss it did not cause.
/// The overage-sourced bill is accepted and funds itself either way.
#[tokio::test]
async fn a_commit_time_fallback_is_ingested_as_overage_after_its_lease_settles() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let released = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    // A live holder returns the whole grant, the fallback's receipt included.
    store
        .release(
            released.lease_id,
            released.fencing_token,
            released.units,
            t(59),
        )
        .await
        .unwrap();

    // The counterfactual first, so the accepted case below is a *reason*
    // rather than a coincidence: billing this charge against its receipt
    // loses it outright.
    let receipt_sourced = store
        .ingest(&[usage(&released, 1, 30, 61)], t(61))
        .await
        .unwrap();
    assert_eq!(
        (receipt_sourced.accepted, receipt_sourced.rejected),
        (0, 1),
        "a leased event naming a fully credited lease has nowhere to fit"
    );
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);

    // What the fallback actually emits: no lease capability, so nothing to
    // straggle against, and the two ledger columns move together. The same
    // holds after a reclaim.
    let swept = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(61))
        .await
        .unwrap()
        .grant;
    store.reclaim_expired(t(121)).await.unwrap();
    for (request, at) in [(2, 61), (3, 122)] {
        let phase_sourced = store
            .ingest(&[overage_usage(ACCOUNT, request, 30, at)], t(at))
            .await
            .unwrap();
        assert_eq!((phase_sourced.accepted, phase_sourced.rejected), (1, 0));
    }

    let after = store.conservation(ACCOUNT).unwrap();
    assert_eq!(after.settled_usage, CostUnits(60), "the work is billed");
    assert_eq!(after.overage_recorded, CostUnits(60), "and it is funded");
    assert_eq!(
        after.settlement_loss, swept.units,
        "the swept lease's forfeit is untouched by the fallback's bill"
    );
    assert!(after.holds(), "conservation violated: {after:?}");
    assert_conserved(&store);
}

/// The regression this whole leaseless design exists to prevent. Attributing
/// overage to a real lease would drive `used` past `granted`, and settlement
/// would then compute a negative credit — a panic here and a permanently
/// failing sweep in Postgres. Release and reclaim must stay ordinary on an
/// account that has spent overage.
#[tokio::test]
async fn settlement_is_unaffected_by_an_account_carrying_overage() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let released = store
        .acquire(ACCOUNT, CostUnits(300), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let expired = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(0))
        .await
        .unwrap()
        .grant;

    assert_eq!(
        store
            .ingest(
                &[
                    overage_usage(ACCOUNT, 1, 90, 1),
                    usage(&released, 2, 100, 1),
                ],
                t(1)
            )
            .await
            .unwrap()
            .accepted,
        2
    );

    // A graceful release still returns exactly the unspent units.
    store
        .release(
            released.lease_id,
            released.fencing_token,
            CostUnits(200),
            t(2),
        )
        .await
        .unwrap();

    // And reclaim still credits `granted - used` for the expired one.
    let reclaimed = store
        .reclaim_expired(
            expired
                .expires_at
                .checked_add(SignedDuration::from_secs(3_600))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reclaimed.len(), 1);

    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(conservation.overage_recorded, CostUnits(90));
    assert!(
        conservation.holds(),
        "conservation violated: {conservation:?}"
    );
}

// ---------------------------------------------------------------------------
// Credential lifecycle (GL-104). Mirrored scenario for scenario in the Postgres
// suite: a backend that holds credentials must agree with this one about what
// "active" means, or two instances projecting from different backends would
// verify different credential sets.
// ---------------------------------------------------------------------------

fn key(id: u128, principal: u128, digest_byte: u8, not_after: Option<Timestamp>) -> KeyRecord {
    KeyRecord {
        key_id: KeyId(id),
        account_id: ACCOUNT,
        principal: Principal(principal),
        digest: digest_naming(principal, digest_byte),
        not_after,
    }
}

/// A digest whose leading 128 bits are `principal`, as issuance requires.
fn digest_naming(principal: u128, digest_byte: u8) -> [u8; 32] {
    let mut digest = [digest_byte; 32];
    digest[..16].copy_from_slice(&principal.to_be_bytes());
    digest
}

#[tokio::test]
async fn a_recorded_credential_is_active_until_it_is_revoked() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store.insert_key(key(1, 11, 0xa1, None)).await.unwrap();

    let active = store.active_keys(t(0)).await.unwrap().keys;
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].key_id, KeyId(1));
    assert_eq!(active[0].principal, Principal(11));
    assert_eq!(active[0].digest, digest_naming(11, 0xa1));

    assert_eq!(
        store.revoke_key(KeyId(1), t(10)).await,
        Ok(Revocation::Retired)
    );
    assert!(
        store.active_keys(t(11)).await.unwrap().keys.is_empty(),
        "a retired credential is never active again"
    );
}

#[tokio::test]
async fn revoking_reports_whether_anything_was_retired() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store.insert_key(key(1, 11, 0xa1, None)).await.unwrap();

    assert_eq!(
        store.revoke_key(KeyId(1), t(10)).await,
        Ok(Revocation::Retired)
    );
    assert_eq!(
        store.revoke_key(KeyId(1), t(20)).await,
        Ok(Revocation::AlreadyRetired),
        "the second call changed nothing and says so"
    );
    assert_eq!(
        store.revoke_key(KeyId(404), t(20)).await,
        Err(KeyError::UnknownKey),
        "revoking a key that never existed is a mistake, not a no-op"
    );
}

#[tokio::test]
async fn a_credential_expires_out_of_the_active_set_without_being_revoked() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .insert_key(key(1, 11, 0xa1, Some(t(100))))
        .await
        .unwrap();

    assert_eq!(store.active_keys(t(99)).await.unwrap().keys.len(), 1);
    assert!(
        store.active_keys(t(100)).await.unwrap().keys.is_empty(),
        "expiry is exclusive, and needs no operator action"
    );
    assert_eq!(
        store.revoke_key(KeyId(1), t(200)).await,
        Ok(Revocation::Retired),
        "an expired credential is still revocable: expiry and retirement are different facts"
    );
}

#[tokio::test]
async fn issuance_is_never_destructive() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store.insert_key(key(1, 11, 0xa1, None)).await.unwrap();

    assert_eq!(
        store.insert_key(key(1, 22, 0xb2, None)).await,
        Err(KeyError::AlreadyExists),
        "an overwrite would retire a live credential whose digest cannot be recovered"
    );
    let active = store.active_keys(t(0)).await.unwrap().keys;
    assert_eq!(active.len(), 1);
    assert_eq!(
        active[0].digest,
        digest_naming(11, 0xa1),
        "the refused insert changed nothing"
    );
}

#[tokio::test]
async fn a_credential_cannot_belong_to_an_account_that_does_not_exist() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let orphan = KeyRecord {
        account_id: AccountId(404),
        ..key(1, 11, 0xa1, None)
    };
    assert_eq!(
        store.insert_key(orphan).await,
        Err(KeyError::UnknownAccount),
        "a credential nothing can authenticate as is refused at issuance, not at every admission"
    );
    assert!(store.active_keys(t(0)).await.unwrap().keys.is_empty());
}

#[tokio::test]
async fn the_active_set_is_ordered_so_two_instances_project_alike() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    for id in [3u128, 1, 2] {
        store
            .insert_key(key(id, 100 + id, id as u8, None))
            .await
            .unwrap();
    }
    let ids: Vec<_> = store
        .active_keys(t(0))
        .await
        .unwrap()
        .keys
        .into_iter()
        .map(|record| record.key_id)
        .collect();
    assert_eq!(ids, [KeyId(1), KeyId(2), KeyId(3)]);
}

/// Two credentials cannot share a principal: that value is the identity
/// admission decides with, so a collision would let one account's revocation
/// withdraw another's credential.
#[tokio::test]
async fn two_credentials_cannot_share_a_principal() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store.insert_key(key(1, 11, 0xa1, None)).await.unwrap();
    assert_eq!(
        store.insert_key(key(2, 11, 0xb2, None)).await,
        Err(KeyError::AlreadyExists)
    );
    assert_eq!(store.active_keys(t(0)).await.unwrap().keys.len(), 1);
}

// ---------------------------------------------------------------------------
// Failed operations move nothing (GL-57). `MemoryStore` is the executable
// reference for `PostgresStore`'s transactions, so an operation that returns
// `Err` must leave the ledger exactly as it found it. The Postgres suite
// mirrors these by name; the magnitudes differ because the backends' ceilings
// do — `CostUnits` is `u64` here and `BIGINT` there.
// ---------------------------------------------------------------------------

/// A deposit that cannot be represented moves neither column.
///
/// Conservation keeps `balance <= deposited`, so `deposited` reaches the
/// ceiling first: crediting `balance` before knowing `deposited` could move
/// left the ledger permanently short by the deposit, while the operator was
/// told it failed.
#[tokio::test]
async fn a_refused_deposit_moves_neither_column() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(u64::MAX),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    // Spend some balance so `balance < deposited`, which is the ordering that
    // makes `deposited` overflow while `balance` still has room.
    store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).unwrap();
    assert!(before.holds(), "fixture must start conserved: {before:?}");

    let refused = AdminStore::deposit(&*store, ACCOUNT, CostUnits(500)).await;
    assert_eq!(refused.unwrap_err(), AllocateError::BalanceOverflow);

    let after = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        after.balance, before.balance,
        "a refused deposit credited balance anyway"
    );
    assert_eq!(after.deposited, before.deposited);
    assert!(
        after.holds(),
        "the ledger no longer conserves after a refused deposit: {after:?}"
    );
}

/// A batch that fails part-way applies none of it.
///
/// The overage branch can fail the whole batch, and returning from the middle
/// of an applying loop committed every earlier event while telling the caller
/// the batch failed. The replay below is the sharp end: an event the caller
/// was told did not land must not come back as a duplicate.
#[tokio::test]
async fn a_failed_ingest_batch_leaves_the_ledger_untouched() {
    for overage_first in [false, true] {
        let store = store_with_balance(full_grant_policy(), 10_000).await;
        let lease = store
            .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
            .await
            .unwrap()
            .grant;
        let before = store.conservation(ACCOUNT).unwrap();

        let mut events = [
            usage(&lease, 1, 100, 0),
            overage_usage(ACCOUNT, 2, u64::MAX, 0),
        ];
        if overage_first {
            events.reverse();
        }
        let failed = store.ingest(&events, t(1)).await;
        assert!(
            matches!(failed, Err(tollgate_store::IngestError::Refused(_))),
            "the accounting total cannot be represented: {failed:?}"
        );

        assert_eq!(
            store.usage_recorded(ACCOUNT),
            CostUnits::ZERO,
            "the first event of a failed batch was applied anyway"
        );
        let after = store.conservation(ACCOUNT).unwrap();
        assert_eq!(after.settled_usage, before.settled_usage);
        assert!(
            after.holds(),
            "conservation after a failed batch: {after:?}"
        );

        // The decisive one: the caller was told the batch failed, so a replay must
        // accept the event rather than report it as already recorded.
        let replay = store
            .ingest(&[usage(&lease, 1, 100, 0)], t(2))
            .await
            .unwrap();
        assert_eq!(
            (replay.accepted, replay.duplicate),
            (1, 0),
            "an event from a failed batch was left indexed, so the replay saw a duplicate"
        );
    }
}

/// Issue GL-58: a publish and a status transition racing each other must not
/// leave the two records disagreeing.
///
/// The check and the write were two lock acquisitions, so a suspension could
/// run to completion between them: it restamped every snapshot *then* live,
/// set the ledger, and reported success — and the publish then inserted a
/// principal `plan_republish` had never seen, because it did not exist yet.
/// The ledger said suspended, that principal's snapshot said active, and it
/// kept being admitted until someone repeated the transition. `PostgresStore`
/// holds `FOR SHARE` on the account row across the same pair, so it never had
/// the window.
///
/// Both orderings are legitimate outcomes — the publish may land before the
/// suspension or be refused by it. What is never legitimate is the two records
/// ending up different, which is what this asserts, whichever won.
///
/// **What this does and does not catch.** Measured against the original: two
/// bare acquisitions with no await between them passes this test, because the
/// window is a few instructions wide and only OS preemption can land inside
/// it. What it does catch, at round 0 and reliably, is the same split with any
/// scheduling point between the halves — a `.await` added later for a metric,
/// a push, a lookup — which is the realistic way this defect comes back. The
/// structural guarantee is the fix itself: `publish_locked` takes
/// `&mut Inner`, so it cannot acquire a lock and must be called by a caller
/// already holding one.
///
/// Rounds are therefore few and fixed: they exercise both orderings, not a
/// probability. Catching bare preemption would need a hook in production code
/// to stop between the halves, which costs more than this defect's remaining
/// risk justifies.
///
/// It also closes a coverage gap: memory's `AdminStore::publish_snapshot` had
/// almost none, because the existing snapshot tests drive the inherent helper
/// instead of the trait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_racing_a_suspension_never_leaves_the_records_disagreeing() {
    const ROUNDS: u128 = 32;
    for round in 0..ROUNDS {
        let store = store_with_balance(GrantPolicy::default(), 1_000).await;
        let principal = Principal(round + 100);

        let publisher = tokio::spawn({
            let store = Arc::clone(&store);
            async move {
                // Either outcome is legitimate — the publish may land before
                // the suspension or be refused by it — but no third one is.
                match AdminStore::publish_snapshot(
                    &*store,
                    principal,
                    publishable(Arc::new(account_snapshot(
                        ACCOUNT,
                        9,
                        AccountStatus::Active,
                    ))),
                )
                .await
                {
                    Ok(_) | Err(PublishSnapshotError::StatusMismatch { .. }) => {}
                    Err(other) => panic!("unexpected publish failure: {other}"),
                }
            }
        });
        let suspender = tokio::spawn({
            let store = Arc::clone(&store);
            async move {
                AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
                    .await
                    .expect("an active account suspends");
            }
        });
        publisher.await.unwrap();
        suspender.await.unwrap();

        // Read the ledger through the refusal the trait already reports: a
        // mismatch names the status the ledger holds.
        let ledger = match AdminStore::publish_snapshot(
            &*store,
            Principal(round + 100_000),
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                1,
                AccountStatus::Active,
            ))),
        )
        .await
        {
            Ok(_) => AccountStatus::Active,
            Err(PublishSnapshotError::StatusMismatch { ledger, .. }) => ledger,
            Err(other) => panic!("the probe publish must not fail for storage: {other}"),
        };

        if let SnapshotResolution::Present(live) = store.snapshot(principal).await.unwrap() {
            assert_eq!(
                live.status, ledger,
                "round {round}: the ledger and principal {principal}'s live snapshot disagree, \
                 so that principal keeps being admitted against a suspended account"
            );
        }
    }
}

// --- Periodic budgets (GL-97) -------------------------------------------------
//
// Boundaries are named for the months they start, because that is what the
// scenarios are about. Real dates rather than epoch arithmetic: a fresh
// account's `period_start` is the epoch, so the first pass after a schedule is
// set has a boundary to cross — which is exactly the state a real account is
// in, and would be silently skipped by a suite that rolled between epoch
// months.

/// 2026-01-01T00:00:00Z.
const JAN: i64 = 1_767_225_600;
/// 2026-02-01T00:00:00Z.
const FEB: i64 = 1_769_904_000;
/// 2026-03-01T00:00:00Z.
const MAR: i64 = 1_772_323_200;

fn monthly(allowance: u64) -> BudgetSchedule {
    BudgetSchedule::monthly(CostUnits(allowance))
}

/// Roll every due account, and report what the pass did to `ACCOUNT` — `None`
/// when it was not due, which is what a pass before a boundary, an account
/// with no schedule, and a boundary someone else already crossed all look
/// like from the outside.
async fn roll(store: &MemoryStore, now: i64) -> Option<RolledAccount> {
    let batch = store
        .roll_due_periods(t(now), NonZeroUsize::new(64).unwrap())
        .await
        .expect("the rollover pass succeeds");
    batch
        .rolled()
        .iter()
        .find(|rolled| rolled.account_id == ACCOUNT)
        .copied()
}

/// Setting a schedule must not fund the account. Were it a deposit, an
/// operator correcting a mistyped allowance would fund the account twice, and
/// there would be no way to describe next month's budget without paying it
/// today.
#[tokio::test]
async fn setting_a_schedule_deposits_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();

    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
    assert_conserved(&store);
}

/// A mistyped account id must not be a silent no-op: the operator has to learn
/// it now rather than at a boundary that never funds anything.
#[tokio::test]
async fn setting_a_schedule_on_an_unknown_account_is_refused() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    assert_eq!(
        store
            .set_budget_schedule(
                AccountId(999),
                Some(monthly(500)),
                jiff::Timestamp::UNIX_EPOCH
            )
            .await,
        Err(BudgetError::UnknownAccount)
    );
}

/// The rollover pass runs on every control-plane replica, so two of them will
/// race a boundary. Exactly one deposit and one expiry may result, and the
/// loser must be able to tell that it lost from what it is returned.
#[tokio::test]
async fn racing_passes_cross_a_boundary_exactly_once() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();

    let first = roll(&store, FEB).await;
    let second = roll(&store, FEB).await;

    assert_eq!(
        first,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(500),
            expired: CostUnits::ZERO,
        })
    );
    assert_eq!(
        second, None,
        "the second pass finds the account already in the current period"
    );
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(500),
        "the second pass must not deposit a second allowance"
    );
    assert_conserved(&store);
}

/// A pass before the boundary is a no-op, so the caller is free to run it at
/// any cadence without checking the calendar itself.
#[tokio::test]
async fn a_pass_inside_the_current_period_changes_nothing() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, FEB).await;

    assert_eq!(roll(&store, FEB + 10 * 86_400).await, None);
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
}

/// An unscheduled account is reported as such rather than counted among the
/// no-ops: a pass that finds *every* account unscheduled means schedules are
/// not being set, and `AlreadyCurrent` could not say so.
#[tokio::test]
async fn an_account_without_a_schedule_is_untouched() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    assert_eq!(roll(&store, FEB).await, None);
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
    assert_conserved(&store);
}

/// The product promise, and the reason the balance is split in two: the
/// allowance resets, manual credits do not.
#[tokio::test]
async fn a_top_up_survives_rollover_but_the_allowance_does_not() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(70))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(570));

    let rolled = roll(&store, FEB).await;

    assert_eq!(
        rolled,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(500),
            expired: CostUnits(500),
        }),
        "the whole unspent allowance expires; the top-up is not touched"
    );
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(570),
        "one fresh allowance plus the surviving top-up"
    );
    assert_conserved(&store);
}

/// An account nobody rolled for two months is entitled to what its schedule
/// gives it now, not to a backlog. Paying one allowance per missed boundary
/// would turn an operational outage into a billing event.
#[tokio::test]
async fn a_missed_period_does_not_accrue_a_backlog() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    // Two boundaries have passed (February and March).
    let rolled = roll(&store, MAR + 86_400).await;

    assert_eq!(
        rolled,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(500),
            expired: CostUnits(500),
        })
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    assert_conserved(&store);
}

/// Drain then expire: a lease granted before the boundary keeps serving to its
/// own TTL, and its unspent allowance is expired when it finally settles
/// rather than returned to a balance the schedule says should be fresh.
#[tokio::test]
async fn a_lease_from_the_closed_period_expires_its_unspent_allowance() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(FEB - 30))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;

    // Still serving: the lease outlives its period by its own TTL, which is
    // what removes the admission gap a boundary would otherwise open.
    store
        .ingest(&[usage(&lease, 1, 50, FEB + 5)], t(FEB + 5))
        .await
        .unwrap();
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(150),
            t(FEB + 10),
        )
        .await
        .unwrap();

    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(500),
        "the released units belonged to the closed period; only the new allowance remains"
    );
    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        conservation.expired,
        CostUnits(450),
        "300 unspent at the boundary plus the lease's 150"
    );
    assert_eq!(
        conservation.settled_usage,
        CostUnits(50),
        "the straggler bills against the period the lease was granted in"
    );
    assert!(conservation.holds(), "{conservation:?}");
}

/// The same lease, funded by a top-up instead. Nothing about the boundary may
/// touch it: an unrolled account's leases predate every period, so expiring on
/// the timestamp alone would consume credits that never had an expiry date.
#[tokio::test]
async fn a_lease_funded_by_a_top_up_is_unaffected_by_a_boundary() {
    let store = store_with_balance(full_grant_policy(), 300).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();

    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(FEB - 30))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(200),
            t(FEB + 10),
        )
        .await
        .unwrap();

    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(800),
        "the 300 top-up is intact and the new allowance sits beside it"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().expired,
        CostUnits::ZERO
    );
    assert_conserved(&store);
}

/// A lease straddling the boundary that drew from both buckets. The allowance
/// half is charged first, so the top-up half is what survives — crediting the
/// allowance half back instead would close the equation just as well while
/// moving durable credits into the bucket that expires next month.
#[tokio::test]
async fn a_split_funded_lease_charges_the_allowance_half_first() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(60)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    // 160 available: 60 allowance, 100 top-up. The grant takes all of it.
    let lease = store
        .acquire(ACCOUNT, CostUnits(160), TTL, t(FEB - 30))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;
    store
        .ingest(&[usage(&lease, 1, 10, FEB + 1)], t(FEB + 1))
        .await
        .unwrap();
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(150),
            t(FEB + 2),
        )
        .await
        .unwrap();

    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        conservation.expired,
        CostUnits(50),
        "the 10 units spent came out of the 60-unit allowance half, leaving 50 to expire"
    );
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(160),
        "the whole top-up survives, beside the new allowance"
    );
    assert!(conservation.holds(), "{conservation:?}");
}

/// Reclaim is the other settlement path: a lease nobody released must not
/// resurrect its period's allowance through the sweep. It credits nothing at
/// all (GL-136), so its remainder is forfeited as loss rather than expired, and
/// only the new period's allowance is spendable.
#[tokio::test]
async fn reclaim_never_resurrects_a_closed_period_lease_it_sweeps() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(FEB - 30))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;

    let batch = store
        .reclaim_expired_batch(t(FEB + 3_600), NonZeroUsize::new(8).unwrap())
        .await
        .unwrap();

    assert_eq!(batch.len(), 1);
    assert_eq!(batch.reclaimed()[0].lease_id, lease.lease_id);
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(500),
        "only the new period's allowance is spendable"
    );
    let c = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        c.expired,
        CostUnits(300),
        "the rollover expired what it held"
    );
    assert_eq!(
        c.settlement_loss,
        CostUnits(200),
        "the sweep forfeited the rest"
    );
    assert_conserved(&store);
}

/// Removing a schedule is not a way to claw units back, and it must stop the
/// expiry it started: the allowance simply becomes an ordinary balance.
#[tokio::test]
async fn clearing_a_schedule_leaves_the_balance_alone() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    store
        .set_budget_schedule(ACCOUNT, None, jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();

    assert_eq!(roll(&store, FEB).await, None);
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    assert_conserved(&store);
}

/// Every scheduled account comes due at the same instant — that is what a
/// calendar boundary is — so the pass is bounded and its caller drains it.
/// Which accounts a bounded pass rolls is decided, not left to the map (GL-100).
///
/// The reference backend used to iterate `accounts` and break at the limit, so
/// with more accounts due than one batch takes, two runs over identical state
/// rolled different accounts — `HashMap` order comes from a per-process seed.
/// `PostgresStore` has always answered `ORDER BY period_start_us LIMIT $3`, so
/// the backend the other one mirrors was the unpredictable one.
///
/// Every due account still rolls, because the caller drains saturated batches;
/// what this pins is that the *selection* is a function of the stored state.
/// Equal period starts tie-break on the account id, which is stricter than
/// PostgreSQL's arbitrary order among equals — being stricter is safe, and
/// being unpredictable is the thing worth forbidding.
#[tokio::test]
async fn a_bounded_rollover_pass_takes_the_oldest_periods_not_an_arbitrary_set() {
    let first_batch = || async {
        let store = MemoryStore::new(full_grant_policy()).unwrap();
        for id in 1..=5u128 {
            store.create_account(AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            });
            store
                .set_budget_schedule(
                    AccountId(id),
                    Some(monthly(100)),
                    jiff::Timestamp::UNIX_EPOCH,
                )
                .await
                .unwrap();
        }
        let batch = store
            .roll_due_periods(t(FEB), NonZeroUsize::new(2).unwrap())
            .await
            .unwrap();
        batch
            .rolled()
            .iter()
            .map(|rolled| rolled.account_id)
            .collect::<Vec<_>>()
    };

    assert_eq!(
        first_batch().await,
        vec![AccountId(1), AccountId(2)],
        "the two oldest-and-lowest due accounts, in order"
    );
    // A fresh store built the same way must choose the same two. Under hash
    // order this held only by luck, and a differently seeded process broke it.
    assert_eq!(
        first_batch().await,
        first_batch().await,
        "the selection is a function of the stored state, not of the run"
    );
}

/// A batch that quietly rolled everything would make the first pass after
/// midnight on the 1st as large as the account table.
#[tokio::test]
async fn the_rollover_pass_is_bounded_and_saturation_says_there_is_more() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    for id in 1..=5u128 {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
        store
            .set_budget_schedule(
                AccountId(id),
                Some(monthly(100)),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await
            .unwrap();
    }
    let limit = NonZeroUsize::new(2).unwrap();

    let mut seen = Vec::new();
    let mut batches = 0;
    loop {
        let batch = store.roll_due_periods(t(FEB), limit).await.unwrap();
        batches += 1;
        assert!(batch.len() <= limit.get(), "the backend honoured the limit");
        seen.extend(batch.rolled().iter().map(|rolled| rolled.account_id));
        if !batch.is_saturated() {
            break;
        }
        assert!(batches < 10, "the drain must terminate");
    }

    assert_eq!(seen.len(), 5, "every due account is rolled exactly once");
    seen.sort_unstable_by_key(|account| account.0);
    seen.dedup();
    assert_eq!(seen.len(), 5, "no account is rolled twice across batches");
    assert_eq!(
        batches, 3,
        "two saturated batches of two, then the partial one that ends the drain"
    );
}

/// An allowance the ledger cannot absorb is refused for its account alone. The
/// refused accounts have the oldest boundaries and outnumber a batch, and still
/// take no place in one: every other account crosses, at this boundary and the
/// next. The batch that ends a drain names them, and an account crosses once its
/// schedule fits.
#[tokio::test]
async fn an_allowance_the_ledger_cannot_absorb_is_refused_without_stopping_the_pass() {
    let ceiling = u64::MAX;
    let store = store_with_balance(full_grant_policy(), ceiling - 100).await;
    let refused = [AccountId(1), AccountId(2), AccountId(3)];
    let healthy = [AccountId(4), AccountId(5), AccountId(6)];
    for account in refused.into_iter().chain(healthy).skip(1) {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: account,
                initial_balance: if refused.contains(&account) {
                    CostUnits(ceiling - 100)
                } else {
                    CostUnits::ZERO
                },
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    for account in refused.into_iter().chain(healthy) {
        AdminStore::set_budget_schedule(
            &*store,
            account,
            Some(monthly(500)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    }
    let mut untouched = Vec::new();
    for account in refused {
        untouched.push(store.conservation(account).unwrap());
    }
    let limit = NonZeroUsize::new(2).unwrap();

    for boundary in [t(JAN + 1), t(FEB)] {
        let mut crossed = Vec::new();
        let mut batches = 0;
        let last = loop {
            let batch = AdminStore::roll_due_periods(&*store, boundary, limit)
                .await
                .unwrap();
            batches += 1;
            assert!(batches <= 2, "the drain must terminate");
            assert_eq!(batch.deferred(), 0);
            crossed.extend(batch.rolled().iter().map(|rolled| rolled.account_id));
            if !batch.is_saturated() {
                break batch;
            }
            assert!(batch.refused().is_empty(), "the drain's last batch reports");
            assert!(!batch.refused_truncated());
        };
        assert_eq!(crossed, healthy);
        // Bounded by the batch limit, oldest boundary first, and says so.
        assert_eq!(last.refused(), &refused[..2]);
        assert!(last.refused_truncated());
        for (account, before) in refused.into_iter().zip(&untouched) {
            assert_eq!(&store.conservation(account).unwrap(), before);
        }
    }

    let wide = NonZeroUsize::new(64).unwrap();
    let report = AdminStore::roll_due_periods(&*store, t(FEB), wide)
        .await
        .unwrap();
    assert!(report.rolled().is_empty());
    assert_eq!(report.refused(), &refused);
    assert!(!report.refused_truncated());

    // An allowance that exactly fits is the operator's way out, and so is no
    // schedule at all.
    AdminStore::set_budget_schedule(
        &*store,
        AccountId(1),
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    AdminStore::set_budget_schedule(&*store, AccountId(2), None, jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let repaired = AdminStore::roll_due_periods(&*store, t(FEB), wide)
        .await
        .unwrap();
    assert_eq!(
        repaired.rolled(),
        [RolledAccount {
            account_id: AccountId(1),
            deposited: CostUnits(100),
            expired: CostUnits::ZERO,
        }]
    );
    assert_eq!(repaired.refused(), &[AccountId(3)]);
    assert_conserved(&store);
}

/// A call that selects accounts from two boundaries reports its refused oldest
/// boundary first, whatever the account ids.
#[tokio::test]
async fn refused_accounts_are_reported_oldest_boundary_first() {
    let ceiling = u64::MAX;
    let store = store_with_balance(full_grant_policy(), ceiling - 100).await;
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: AccountId(2),
            initial_balance: CostUnits(ceiling - 100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    // Account 2 crosses January while its allowance fits, so its boundary is
    // later than that of account 1, which never crossed.
    AdminStore::set_budget_schedule(
        &*store,
        AccountId(2),
        Some(monthly(1)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    let january = AdminStore::roll_due_periods(&*store, t(JAN + 1), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();
    assert_eq!(january.len(), 1);
    for account in [AccountId(1), AccountId(2)] {
        AdminStore::set_budget_schedule(
            &*store,
            account,
            Some(monthly(500)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    }
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: AccountId(3),
            initial_balance: CostUnits(ceiling - 100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    AdminStore::set_budget_schedule(
        &*store,
        AccountId(3),
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();

    let batch = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();
    assert!(batch.rolled().is_empty());
    assert_eq!(batch.refused(), &[AccountId(1), AccountId(3), AccountId(2)]);
}

/// An unscheduled account is never selected, however many scheduled ones sit
/// around it — the pass must not spend its bounded batch on rows it cannot
/// roll, or a large unscheduled population would starve the ones that are due.
#[tokio::test]
async fn an_unscheduled_account_is_never_selected() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    for id in 1..=3u128 {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits(10),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    store
        .set_budget_schedule(
            AccountId(2),
            Some(monthly(100)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();

    let batch = store
        .roll_due_periods(t(FEB), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();

    assert_eq!(batch.len(), 1);
    assert_eq!(batch.rolled()[0].account_id, AccountId(2));
    assert_eq!(store.balance(AccountId(1)), CostUnits(10));
    assert_eq!(store.balance(AccountId(3)), CostUnits(10));
}

/// Spend order, which only a *partial* grant can witness: a lease that takes
/// the whole balance draws the same split either way. The expiring units are
/// spent first, so what an account holds after a boundary is the credits it
/// bought — reversing the order would silently expire those and keep the
/// allowance that was about to reset.
#[tokio::test]
async fn a_grant_spends_the_expiring_allowance_before_a_top_up() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(60)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    // 160 available: 60 allowance, 100 top-up. This takes less than either.
    let lease = store
        .acquire(ACCOUNT, CostUnits(40), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 40, JAN + 3)], t(JAN + 3))
        .await
        .unwrap();
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits::ZERO,
            t(JAN + 4),
        )
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(120),
        "60 - 40 allowance, plus the untouched top-up"
    );

    let rolled = roll(&store, FEB).await;

    assert_eq!(
        rolled.map(|rolled| rolled.expired),
        Some(CostUnits(20)),
        "the 40 spent came out of the allowance, so only 20 of it was left to expire"
    );
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(160),
        "the whole 100 top-up survives beside the new allowance"
    );
    assert_conserved(&store);
}

/// The boundary comparison is strict, and this is the case that says so: a
/// lease granted *inside* the account's current period returns its units to
/// the balance. A rule that expired same-period leases would consume an
/// account's fresh allowance every time a request cancelled.
#[tokio::test]
async fn a_lease_released_inside_its_own_period_expires_nothing() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(200),
            t(JAN + 3),
        )
        .await
        .unwrap();

    assert_eq!(
        store.conservation(ACCOUNT).unwrap().expired,
        CostUnits::ZERO
    );
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(500),
        "the allowance is whole again"
    );
    assert_conserved(&store);
}

/// The mutation gate's finding, and the common case: a consolidation *inside*
/// a lease's own period expires nothing, so the whole allowance half funds the
/// replacement. Only the cross-boundary case was witnessed, which left the
/// boundary comparison free to move — a `<=` there would have quietly expired
/// the allowance of every consolidation, which is every one GL-109 performs.
#[tokio::test]
async fn consolidating_inside_a_lease_own_period_expires_nothing() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;

    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    assert_eq!(lease.units, CostUnits(200), "drawn from the allowance");

    let folded = store
        .consolidate(
            lease.lease_id,
            lease.fencing_token,
            lease.units,
            CostUnits(500),
            CostUnits::ZERO,
            TTL,
            t(JAN + 3),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        folded.units,
        CostUnits(500),
        "the returned allowance is spendable again inside its own period"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().expired,
        CostUnits::ZERO,
        "nothing lapsed"
    );
    assert_conserved(&store);
}

/// A consolidation is a settlement, so it obeys the boundary rule the same way
/// a release does (GL-97): the allowance half of a lease funded by a period that
/// has since closed expires instead of returning. The replacement grant is
/// therefore sized against what the credit *restores*, never against the
/// unspent units nominally handed back — assuming the latter would let a
/// consolidation re-lease an allowance the account no longer has.
#[tokio::test]
async fn consolidating_across_a_boundary_regrants_only_what_the_credit_restores() {
    // A lease long enough to straddle the boundary is the whole scenario:
    // an active lease keeps serving to its own TTL across a rollover (GL-97).
    const LONG: SignedDuration = SignedDuration::from_secs(60 * 24 * 3_600);
    let store = store_with_balance(
        GrantPolicy {
            max_ttl: LONG,
            ..full_grant_policy()
        },
        0,
    )
    .await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    // Half allowance, half a top-up that never expires.
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(100))
        .await
        .unwrap();

    let january = store
        .acquire(ACCOUNT, CostUnits(600), LONG, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    assert_eq!(
        january.units,
        CostUnits(600),
        "500 allowance plus 100 top-up"
    );

    roll(&store, FEB + 1).await;
    let february = store
        .consolidate(
            january.lease_id,
            january.fencing_token,
            CostUnits(600),
            CostUnits(1_000),
            CostUnits::ZERO,
            LONG,
            t(FEB + 2),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        february.units,
        CostUnits(600),
        "January's expired allowance half is gone, but February's fresh 500 \
         and the surviving 100 top-up fund the replacement"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().expired,
        CostUnits(500),
        "and the lapsed allowance is written off, not re-leased"
    );
    assert_conserved(&store);
}

/// A budget reduction makes the old allowance larger than the new policy's
/// grant. Expired units cannot supply a floor against that smaller balance.
#[tokio::test]
async fn consolidation_after_a_budget_reduction_uses_only_restored_credit_as_floor() {
    const LONG: SignedDuration = SignedDuration::from_secs(60 * 24 * 3_600);
    let policy = GrantPolicy {
        shrink_divisor: 2,
        max_ttl: LONG,
        ..full_grant_policy()
    };
    let store = store_with_balance(policy, 0).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    let old = store
        .acquire(ACCOUNT, CostUnits(500), LONG, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    assert_eq!(old.units, CostUnits(250));
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, FEB + 1).await;
    let fresh = store
        .consolidate(
            old.lease_id,
            old.fencing_token,
            old.units,
            CostUnits(1_000),
            CostUnits::ZERO,
            LONG,
            t(FEB + 2),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(
        fresh.units,
        CostUnits(50),
        "expired allowance cannot increase the policy floor"
    );
    assert_conserved(&store);
}

/// The same strictness on the sweep's side of the settlement path: a lease
/// that expired by its own TTL, inside the account's current period, expires
/// nothing. Its remainder is forfeited as provisional loss (GL-136), never
/// booked as the period's expiry.
#[tokio::test]
async fn a_lease_reclaimed_inside_its_own_period_expires_nothing() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(JAN + 2))
        .await
        .unwrap();

    let batch = store
        .reclaim_expired_batch(t(JAN + 3_600), NonZeroUsize::new(8).unwrap())
        .await
        .unwrap();

    assert_eq!(batch.len(), 1);
    let c = store.conservation(ACCOUNT).unwrap();
    assert_eq!(c.expired, CostUnits::ZERO);
    assert_eq!(c.settlement_loss, CostUnits(200));
    assert_eq!(store.balance(ACCOUNT), CostUnits(300));
    assert_conserved(&store);
}

/// The policy revision survives publication and refetch unchanged (GL-94).
///
/// The memory backend stores the typed value, so this ought to be free — which
/// is exactly why it is asserted. "Free" is an assumption about a code path,
/// and the PostgreSQL mirror of this test covers a path where it is not free
/// at all.
#[tokio::test]
async fn a_snapshot_revision_round_trips_through_the_store() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let principal = Principal(0x94);
    let revision = PolicyRevision([0x7e; 32]);

    let submitted = AccountSnapshot::builder(
        ACCOUNT,
        Generation(1),
        AccountStatus::Active,
        t(10_000),
        PermissionBits::ALL,
        ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .policy_revision(revision)
    .build();
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(submitted)))
        .await
        .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert_eq!(fetched.policy_revision, revision);
}

/// A publisher that states no revision publishes the unstated one, and it
/// comes back as such — not as an error, and not as a value the store made up.
#[tokio::test]
async fn a_snapshot_without_a_revision_publishes_as_unstated() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let principal = Principal(0x95);

    let submitted = account_snapshot(ACCOUNT, 1, AccountStatus::Active);
    assert_eq!(submitted.policy_revision, PolicyRevision::UNSTATED);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(submitted)))
        .await
        .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert!(fetched.policy_revision.is_unstated());
}

/// A charge carries its revision into the sink, and ingesting it moves the
/// ledger exactly as it did before — the revision funds nothing, so no
/// conservation term may notice it.
#[tokio::test]
async fn a_usage_event_is_ingested_with_its_revision_and_conserves() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let revision = PolicyRevision([0x31; 32]);

    let event = UsageEvent::new(
        RequestId(1),
        lease.account_id,
        UsageSource::Leased {
            lease_id: lease.lease_id,
            fencing_token: lease.fencing_token,
        },
        CostUnits(40),
        t(1),
        revision,
        None,
    );
    let report = store.ingest(&[event], t(1)).await.unwrap();
    assert_eq!((report.accepted, report.rejected), (1, 0));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(40));
    assert_eq!(
        store
            .settled_event(RequestId(1))
            .expect("the charge settled")
            .policy_revision,
        revision,
        "the settled record names the policy that priced it"
    );
    assert_conserved(&store);

    // Replaying the same request is still one charge: the revision rides
    // along, it does not become a second idempotency axis.
    let replay = store.ingest(&[event], t(2)).await.unwrap();
    assert_eq!((replay.accepted, replay.duplicate), (0, 1));
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(40));
    assert_conserved(&store);
}

/// The store stamps the budget view, and a publisher cannot: a snapshot is
/// built without one and comes back carrying the ledger's numbers.
#[tokio::test]
async fn a_published_snapshot_carries_the_ledgers_budget() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    let principal = Principal(0x51);

    let submitted = account_snapshot(ACCOUNT, 1, AccountStatus::Active);
    assert_eq!(
        submitted.budget, None,
        "a builder cannot describe a balance; only the store can"
    );
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(submitted)))
        .await
        .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    let budget = fetched.budget.expect("the store stamps a budget view");
    assert_eq!(budget.balance, CostUnits(500));
    assert_eq!(
        budget.period_end,
        Some(t(FEB)),
        "the current period ends at the next boundary"
    );
}

/// Spend publishes nothing, so a read has to report the ledger as it is now,
/// under the unchanged authorization generation (GL-77).
#[tokio::test]
async fn a_snapshot_read_reports_the_ledger_as_it_is_now() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let principal = Principal(0x5A);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    let read = async || {
        let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
            panic!("the snapshot must be present");
        };
        assert_eq!(fetched.generation, Generation(1), "nothing was republished");
        fetched.budget.expect("the store stamps a budget view")
    };
    let published = read().await;
    assert_eq!(
        (published.balance, published.consumed),
        (CostUnits(1_000), Some(CostUnits::ZERO))
    );

    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 150, 1)], t(1))
        .await
        .unwrap();
    let spent = read().await;
    assert_eq!(
        (spent.balance, spent.consumed),
        (CostUnits(850), Some(CostUnits(150)))
    );
    assert!(spent.supersedes(published) && !published.supersedes(spent));

    // Written off at release, then reclassified as usage when the event
    // arrives late: the totals the ordering rests on never move backwards.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(200), t(2))
        .await
        .unwrap();
    let released = read().await;
    assert_eq!(
        (released.balance, released.consumed),
        (CostUnits(800), Some(CostUnits(200)))
    );
    let late = store
        .ingest(&[usage(&lease, 2, 30, 2)], t(3))
        .await
        .unwrap();
    assert_eq!(late.accepted, 1);
    assert_eq!(read().await, released);

    AdminStore::deposit(&*store, ACCOUNT, CostUnits(500))
        .await
        .unwrap();
    let funded = read().await;
    assert_eq!(
        (funded.balance, funded.consumed),
        (CostUnits(1_300), Some(CostUnits(200)))
    );
    assert!(funded.supersedes(released) && !released.supersedes(funded));
    assert_conserved(&store);
}

/// Units out on lease are still the account's. A view that reported only the
/// balance would tell a customer their quota had halved the moment an instance
/// took a lease, and would then *rise* again when that lease settled.
#[tokio::test]
async fn the_budget_view_counts_units_out_on_lease() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let principal = Principal(0x52);
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 150, 1)], t(1))
        .await
        .unwrap();

    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert_eq!(
        fetched.budget.unwrap().balance,
        CostUnits(850),
        "600 in the balance plus the lease's unspent 250; only the 150 spent is gone"
    );
    assert_eq!(
        fetched.budget.unwrap().period_end,
        None,
        "an account with no schedule has no period that ends"
    );
}

/// A snapshot crosses a wire before it reaches a store, and nothing on that
/// wire stops a publisher writing a balance into the JSON. The store
/// overwrites the field on every publish — including to `None` for an account
/// it does not hold — so a supplied value can never survive.
#[tokio::test]
async fn a_supplied_budget_never_survives_publication() {
    let store = store_with_balance(full_grant_policy(), 700).await;
    let fabricated = BudgetView {
        balance: CostUnits(999_999),
        period_end: Some(t(MAR)),
        consumed: None,
    };

    let known = publishable(Arc::new(account_snapshot(
        ACCOUNT,
        1,
        AccountStatus::Active,
    )))
    .with_budget(Some(fabricated));
    AdminStore::publish_snapshot(&*store, Principal(0x53), known)
        .await
        .unwrap();
    let SnapshotResolution::Present(fetched) = store.snapshot(Principal(0x53)).await.unwrap()
    else {
        panic!("the snapshot must be present");
    };
    assert_eq!(
        fetched.budget.unwrap().balance,
        CostUnits(700),
        "the ledger's number, not the publisher's"
    );

    let stranger = AccountId(0xdead);
    let unknown = publishable(Arc::new(account_snapshot(
        stranger,
        1,
        AccountStatus::Active,
    )))
    .with_budget(Some(fabricated));
    assert_eq!(
        AdminStore::publish_snapshot(&*store, Principal(0x54), unknown)
            .await
            .unwrap_err(),
        PublishSnapshotError::UnknownAccount {
            account_id: stranger
        },
    );
}

/// Expired units are gone, and the published view has to say so. Counting
/// them as still spendable would report last month's unspent allowance as
/// this month's quota — the one number the whole feature exists to get right.
#[tokio::test]
async fn the_budget_view_does_not_report_expired_units_as_spendable() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    let principal = Principal(0x55);

    // Nothing spent, so the whole 500 expires at the boundary.
    roll(&store, FEB).await;
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert_eq!(
        fetched.budget.unwrap().balance,
        CostUnits(600),
        "the new allowance plus the surviving top-up, and not a unit of the expired 500"
    );
    assert_eq!(fetched.budget.unwrap().period_end, Some(t(MAR)));
}

/// Settlement loss is spend too: units a lease was granted, that no usage
/// event ever claimed, and that were not credited back. They are gone, and a
/// view that ignored them would keep reporting quota the account can never
/// spend again.
#[tokio::test]
async fn the_budget_view_writes_off_settlement_loss() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let principal = Principal(0x56);
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 150, 1)], t(1))
        .await
        .unwrap();
    // 400 granted, 150 billed, 200 returned: 50 is written off.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(200), t(2))
        .await
        .unwrap();

    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    assert_eq!(
        fetched.budget.unwrap().balance,
        CostUnits(800),
        "1000 funded, less the 150 billed and the 50 written off"
    );
    assert_conserved(&store);
}

#[tokio::test]
async fn admin_receipts_identify_the_state_each_operation_replaced() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    use tollgate_store::AdminState;
    let created = AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: AccountId(2),
            initial_balance: CostUnits(10),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    assert_eq!(created.before, AdminState::Absent);
    assert_eq!(
        created.after,
        AdminState::AccountCreated {
            initial_balance: CostUnits(10),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
            origin: AdminAuthority::Operator,
        }
    );
    let deposit = AdminStore::deposit(&*store, ACCOUNT, CostUnits(25))
        .await
        .unwrap();
    assert_eq!(
        deposit.before,
        AdminState::Funding {
            topup: CostUnits(100),
            deposited: CostUnits(100)
        }
    );
    assert_eq!(
        deposit.after,
        AdminState::Funding {
            topup: CostUnits(125),
            deposited: CostUnits(125)
        }
    );
    let status = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        status.before,
        AdminState::Status {
            status: AccountStatus::Active,
            set_by: AdminAuthority::Operator,
        }
    );
    assert_eq!(
        status.after,
        AdminState::Status {
            status: AccountStatus::Suspended,
            set_by: AdminAuthority::Operator,
        }
    );
    let repeated = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(repeated.before, repeated.after);
    let class = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(
        class.before,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::Assured,
            held: false,
        },
        "creation is not an operator class write"
    );
    assert_eq!(
        class.after,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::BestEffort,
            held: true,
        }
    );
    let unknown = AdminStore::remove_snapshot(&*store, Principal(99))
        .await
        .unwrap();
    assert_eq!(unknown.before, AdminState::Absent);
    assert_eq!(unknown.after, AdminState::Absent);
}

#[tokio::test]
async fn concurrent_deposit_receipts_form_one_exact_funding_history() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    use tollgate_store::AdminState;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let store = Arc::clone(&store);
        tasks.spawn(async move {
            AdminStore::deposit(&*store, ACCOUNT, CostUnits(7))
                .await
                .unwrap()
        });
    }
    let mut receipts = Vec::new();
    while let Some(receipt) = tasks.join_next().await {
        receipts.push(receipt.unwrap());
    }
    receipts.sort_by_key(|receipt| match receipt.before {
        AdminState::Funding { deposited, .. } => deposited.get(),
        _ => panic!("wrong receipt state"),
    });
    for (index, receipt) in receipts.iter().enumerate() {
        let before = 100 + index as u64 * 7;
        assert_eq!(
            receipt.before,
            AdminState::Funding {
                topup: CostUnits(before),
                deposited: CostUnits(before)
            }
        );
        assert_eq!(
            receipt.after,
            AdminState::Funding {
                topup: CostUnits(before + 7),
                deposited: CostUnits(before + 7)
            }
        );
    }
}

#[tokio::test]
async fn racing_publication_and_revocation_receipts_name_the_actual_predecessor() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    use tollgate_store::AdminState;
    let mut tasks = tokio::task::JoinSet::new();
    for generation in 1..=24 {
        let publisher = Arc::clone(&store);
        tasks.spawn(async move {
            let snapshot = publishable(Arc::new(
                AccountSnapshot::builder(
                    ACCOUNT,
                    Generation(generation),
                    AccountStatus::Active,
                    t(1000),
                    PermissionBits(0),
                    ResolvedLimits::new(1),
                    Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
                )
                .build(),
            ));
            AdminStore::publish_snapshot(&*publisher, Principal(99), snapshot)
                .await
                .unwrap()
        });
        if generation % 3 == 0 {
            let store = Arc::clone(&store);
            tasks.spawn(async move {
                AdminStore::remove_snapshot(&*store, Principal(99))
                    .await
                    .unwrap()
            });
        }
    }
    let mut changed = Vec::new();
    while let Some(receipt) = tasks.join_next().await {
        let receipt = receipt.unwrap();
        if receipt.before != receipt.after {
            changed.push(receipt);
        }
    }
    changed.sort_by_key(|receipt| match receipt.after {
        AdminState::Snapshot {
            generation,
            revoked,
        } => (generation.0, revoked),
        _ => panic!("wrong publication receipt"),
    });
    let mut previous = AdminState::Absent;
    for receipt in changed {
        assert_eq!(
            receipt.before, previous,
            "receipts must describe one serialized history"
        );
        previous = receipt.after;
    }
    let final_state = match SnapshotSource::snapshot(&*store, Principal(99))
        .await
        .unwrap()
    {
        SnapshotResolution::Present(snapshot) => AdminState::Snapshot {
            generation: snapshot.generation,
            revoked: false,
        },
        SnapshotResolution::Revoked { generation } => AdminState::Snapshot {
            generation,
            revoked: true,
        },
        SnapshotResolution::Unknown => AdminState::Absent,
        SnapshotResolution::Unreadable { .. } => panic!("a row the store wrote must read"),
    };
    assert_eq!(previous, final_state);
}

#[tokio::test]
async fn credential_projection_preserves_lifecycle_truth_and_withholds_corrupt_identity() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    use tollgate_store::KeySource;
    for (id, expiry) in [(1u128, None), (2, Some(t(100))), (3, None)] {
        let mut digest = [0u8; 32];
        digest[..16].copy_from_slice(&id.to_be_bytes());
        store
            .insert_key(KeyRecord {
                key_id: KeyId(id),
                account_id: ACCOUNT,
                principal: Principal(id),
                digest,
                not_after: expiry,
            })
            .await
            .unwrap();
    }
    store.revoke_key(KeyId(3), t(99)).await.unwrap();
    let before = store
        .active_keys_page(t(99), None, tollgate_store::DEFAULT_KEY_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(before.records().len(), 2);
    assert_eq!(before.records()[0].principal, Principal(1));
    assert_eq!(before.records()[1].not_after, Some(t(100)));
    let at_expiry = store
        .active_keys_page(t(100), None, tollgate_store::DEFAULT_KEY_PAGE_LIMIT)
        .await
        .unwrap();
    assert_eq!(at_expiry.records(), &before.records()[..1]);
    store.revoke_key(KeyId(1), t(100)).await.unwrap();
    assert!(
        store
            .active_keys_page(t(100), None, tollgate_store::DEFAULT_KEY_PAGE_LIMIT)
            .await
            .unwrap()
            .records()
            .is_empty()
    );
    // Corrupt identity evidence is withheld and named, and never verifies.
    store.insert_key(key(4, 4, 0, None)).await.unwrap();
    store.damage_credential_principal(KeyId(4), Principal(5));
    let withheld = store
        .active_keys_page(t(100), None, tollgate_store::DEFAULT_KEY_PAGE_LIMIT)
        .await
        .unwrap();
    assert!(withheld.records().is_empty());
    assert_eq!(withheld.unreadable().key_ids, vec![KeyId(4)]);
}

#[tokio::test]
async fn credential_pages_order_bound_skip_retired_and_expose_every_mutation() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    use tollgate_store::KeySource;
    let limit = NonZeroUsize::new(2).unwrap();
    let initial = store.active_keys_page(t(100), None, limit).await.unwrap();
    let record = |id: u128, expiry| {
        let mut digest = [0; 32];
        digest[..16].copy_from_slice(&id.to_be_bytes());
        KeyRecord {
            key_id: KeyId(id),
            account_id: ACCOUNT,
            principal: Principal(id),
            digest,
            not_after: expiry,
        }
    };
    for (id, expiry) in [
        (8, None),
        (0, None),
        (3, Some(t(100))),
        (4, None),
        (2, None),
        (6, None),
    ] {
        store.insert_key(record(id, expiry)).await.unwrap();
    }
    store.revoke_key(KeyId(4), t(99)).await.unwrap();
    let first = store.active_keys_page(t(100), None, limit).await.unwrap();
    assert!(first.revision() > initial.revision());
    assert_eq!(first.as_of(), t(100));
    assert_eq!(
        first.records().iter().map(|k| k.key_id).collect::<Vec<_>>(),
        vec![KeyId(0), KeyId(2)]
    );
    assert_eq!(first.next_after(), Some(KeyId(2)));
    let last = store
        .active_keys_page(t(100), first.next_after(), limit)
        .await
        .unwrap();
    assert_eq!(last.revision(), first.revision());
    assert_eq!(
        last.records().iter().map(|k| k.key_id).collect::<Vec<_>>(),
        vec![KeyId(6), KeyId(8)]
    );
    assert_eq!(
        last.next_after(),
        None,
        "lookahead makes an exactly full final page terminal"
    );
    let empty = store
        .active_keys_page(t(100), Some(KeyId(8)), limit)
        .await
        .unwrap();
    assert!(empty.records().is_empty());
    assert_eq!(empty.next_after(), None);
    assert_eq!(empty.revision(), first.revision());
    let skipped = store
        .active_keys_page(t(100), Some(KeyId(3)), limit)
        .await
        .unwrap();
    assert_eq!(skipped.records(), last.records());
    store.revoke_key(KeyId(0), t(101)).await.unwrap();
    store.insert_key(record(1, None)).await.unwrap(); // behind an earlier cursor
    let changed = store.active_keys_page(t(101), None, limit).await.unwrap();
    assert!(changed.revision() > first.revision());
    assert_eq!(
        changed
            .records()
            .iter()
            .map(|k| k.key_id)
            .collect::<Vec<_>>(),
        vec![KeyId(1), KeyId(2)]
    );
    let mut duplicate = record(0, None);
    duplicate.key_id = KeyId(99);
    assert!(
        matches!(
            store.insert_key(duplicate).await,
            Err(KeyError::AlreadyExists)
        ),
        "retirement must not free the principal uniqueness index"
    );
    assert!(
        store
            .active_keys_page(
                t(100),
                None,
                NonZeroUsize::new(tollgate_store::MAX_KEY_PAGE_LIMIT + 1).unwrap()
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn usage_accepts_zero_and_the_backends_unit_ceiling() {
    for leased in [false, true] {
        let ceiling = u64::MAX;
        let store = store_with_balance(full_grant_policy(), if leased { ceiling } else { 0 }).await;
        let lease = if leased {
            Some(
                store
                    .acquire(ACCOUNT, CostUnits(ceiling), TTL, t(0))
                    .await
                    .unwrap()
                    .grant,
            )
        } else {
            None
        };
        let event = |id, units| {
            if let Some(lease) = &lease {
                usage(lease, id, units, 0)
            } else {
                overage_usage(ACCOUNT, id, units, 0)
            }
        };
        let batch = [
            event(1, 0),
            event(2, ceiling),
            event(2, u64::MAX),
            event(3, 0),
        ];
        let report = UsageSink::ingest(&*store, &batch, t(1)).await.unwrap();
        report.validate(batch.len()).unwrap();
        assert_eq!(
            (report.accepted, report.duplicate, report.rejected),
            (3, 1, 0)
        );
        assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(ceiling));
        assert_conserved(&store);
    }
}
#[tokio::test]
async fn nanosecond_lease_boundaries_preserve_release_reclaim_and_consolidation() {
    let ns = SignedDuration::from_nanos;
    for (now, ttl, grace, max_ttl) in [
        (t(100), ns(1), SignedDuration::from_secs(30), TTL),
        (t(100) + ns(1), ns(999), ns(1), TTL),
        (t(-100) - ns(2), ns(1), ns(1), TTL),
        (t(0) - ns(2), ns(1), ns(0), TTL),
        (t(0), ns(2_001), ns(999), ns(1_001)),
        (Timestamp::MIN, ns(1), ns(1), TTL),
        (Timestamp::MAX - ns(1), ns(1), ns(0), TTL),
        (Timestamp::MAX - ns(1_001), ns(1), ns(999), TTL),
    ] {
        let policy = GrantPolicy {
            max_ttl,
            reclaim_grace: grace,
            ..full_grant_policy()
        };
        let store = store_with_balance(policy, 100).await;
        let lease = store
            .acquire(ACCOUNT, CostUnits(10), ttl, now)
            .await
            .unwrap()
            .grant;
        let expiry = now.checked_add(ttl.min(max_ttl)).unwrap();
        assert_eq!(lease.expires_at, expiry);
        let lease = store
            .consolidate(
                lease.lease_id,
                lease.fencing_token,
                CostUnits(10),
                CostUnits(10),
                CostUnits::ZERO,
                ttl,
                now,
            )
            .await
            .unwrap()
            .grant;
        assert_eq!(lease.expires_at, expiry);
        let released = store
            .acquire(ACCOUNT, CostUnits(10), ttl, now)
            .await
            .unwrap()
            .grant;
        let deadline = expiry.checked_add(grace).unwrap();
        let before = deadline - ns(1);
        assert!(
            store.reclaim_expired(before).await.unwrap().is_empty(),
            "early reclaim: {now}, {ttl}, {grace}"
        );
        store
            .release(
                released.lease_id,
                released.fencing_token,
                CostUnits(10),
                before,
            )
            .await
            .expect("release remains valid until the exact deadline");
        let c = store.conservation(ACCOUNT).unwrap();
        assert!(c.holds());
        assert_eq!(c.balance, CostUnits(90));
        assert_eq!(c.active_lease_grants, CostUnits(10));
        assert_eq!(
            store
                .release(lease.lease_id, lease.fencing_token, CostUnits(10), deadline)
                .await
                .unwrap_err(),
            AllocateError::LeaseNotActive
        );
        let reclaimed = store.reclaim_expired(deadline).await.unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert_eq!(reclaimed[0].lease_id, lease.lease_id);
        assert_eq!(reclaimed[0].forfeited, CostUnits(10));
        assert!(store.reclaim_expired(deadline).await.unwrap().is_empty());
        let c = store.conservation(ACCOUNT).unwrap();
        assert!(c.holds());
        // The unreleased lease is forfeited at the exact deadline (GL-136).
        assert_eq!(c.balance, CostUnits(90));
        assert_eq!(c.active_lease_grants, CostUnits::ZERO);
        assert_eq!(c.settlement_loss, CostUnits(10));
    }
}

#[tokio::test]
async fn a_grace_deadline_beyond_timestamp_max_never_reclaims_early() {
    for grace in [SignedDuration::from_nanos(2), SignedDuration::MAX] {
        let policy = GrantPolicy {
            reclaim_grace: grace,
            ..full_grant_policy()
        };
        let store = store_with_balance(policy, 100).await;
        let now = Timestamp::MAX - SignedDuration::from_nanos(2);
        let lease = store
            .acquire(ACCOUNT, CostUnits(10), SignedDuration::from_nanos(1), now)
            .await
            .unwrap()
            .grant;
        assert!(
            store
                .reclaim_expired(Timestamp::MIN)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .reclaim_expired(Timestamp::MAX)
                .await
                .unwrap()
                .is_empty()
        );
        store
            .release(
                lease.lease_id,
                lease.fencing_token,
                CostUnits(10),
                Timestamp::MAX,
            )
            .await
            .expect("a deadline beyond the timestamp domain has not elapsed");
        let c = store.conservation(ACCOUNT).unwrap();
        assert!(c.holds());
        assert_eq!(c.balance, CostUnits(100));
        assert_eq!(c.active_lease_grants, CostUnits::ZERO);
    }
}
#[tokio::test]
async fn an_unrepresentable_replacement_expiry_leaves_the_original_grant_untouched() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap()
        .grant;
    for ttl in [SignedDuration::from_nanos(1), SignedDuration::MAX] {
        assert!(matches!(
            store
                .acquire(ACCOUNT, CostUnits(10), ttl, Timestamp::MAX)
                .await,
            Err(AllocateError::Storage(_))
        ));
        assert!(matches!(
            store
                .consolidate(
                    lease.lease_id,
                    lease.fencing_token,
                    CostUnits(10),
                    CostUnits(10),
                    CostUnits::ZERO,
                    ttl,
                    Timestamp::MAX
                )
                .await,
            Err(AllocateError::Storage(_))
        ));
        let c = store.conservation(ACCOUNT).unwrap();
        assert!(c.holds());
        assert_eq!(c.balance, CostUnits(90));
        assert_eq!(c.active_lease_grants, CostUnits(10));
    }
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(10), t(1))
        .await
        .unwrap();
    let c = store.conservation(ACCOUNT).unwrap();
    assert!(c.holds());
    assert_eq!(c.balance, CostUnits(100));
    assert_eq!(c.active_lease_grants, CostUnits::ZERO);
}
#[path = "support/credential_expiry.rs"]
mod credential_expiry;

#[path = "support/credential_unreadable.rs"]
mod credential_unreadable;

#[tokio::test]
async fn unreadable_credentials_are_withheld_from_every_page() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    credential_unreadable::unreadable_credentials_are_withheld(
        &*store,
        &*store,
        ACCOUNT,
        t(100),
        async |key, principal| store.damage_credential_principal(key, principal),
    )
    .await;
}

#[tokio::test]
async fn credentials_sharing_a_principal_are_all_withheld() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    credential_unreadable::shared_principals_are_withheld(
        &*store,
        &*store,
        ACCOUNT,
        t(100),
        async |key, from| store.copy_credential_identity(key, from),
        async |key, principal| store.damage_credential_principal(key, principal),
    )
    .await;
}

/// A principal two records state stays taken while either of them holds it.
#[tokio::test]
async fn a_shared_principal_stays_taken_after_one_holder_moves_away() {
    use tollgate_store::{KeyDirectory, KeyError, KeyRecord};
    let store = store_with_balance(full_grant_policy(), 100).await;
    let record = |id: u128, principal: u128| {
        let mut digest = [0x07; 32];
        digest[..16].copy_from_slice(&principal.to_be_bytes());
        KeyRecord {
            key_id: KeyId(id),
            account_id: ACCOUNT,
            principal: Principal(principal),
            digest,
            not_after: None,
        }
    };
    store.insert_key(record(1, 1)).await.unwrap();
    store.insert_key(record(2, 2)).await.unwrap();
    store.copy_credential_identity(KeyId(2), KeyId(1));
    store.damage_credential_principal(KeyId(2), Principal(9));
    for taken in [1, 9] {
        assert_eq!(
            store.insert_key(record(3, taken)).await.unwrap_err(),
            KeyError::AlreadyExists
        );
    }
    store.insert_key(record(3, 2)).await.unwrap();
}

/// Readers pick damage up by revision, so the hook that plants it publishes one.
#[tokio::test]
async fn planted_credential_damage_is_a_new_revision() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let digest = [0x07; 32];
    let principal = Principal(u128::from_be_bytes([0x07; 16]));
    tollgate_store::KeyDirectory::insert_key(
        &*store,
        tollgate_store::KeyRecord {
            key_id: tollgate_core::KeyId(1),
            account_id: ACCOUNT,
            principal,
            digest,
            not_after: None,
        },
    )
    .await
    .unwrap();
    let revision = async || {
        tollgate_store::KeySource::active_keys_page(&*store, t(100), None, NonZeroUsize::MIN)
            .await
            .unwrap()
            .revision()
    };
    let before = revision().await;

    store.damage_credential_principal(tollgate_core::KeyId(1), Principal(1));

    assert!(revision().await > before);
}

#[tokio::test]
async fn credential_expiry_is_exact_in_directory_and_every_page() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    credential_expiry::exact_expiry(&*store, ACCOUNT).await;
}

#[path = "support/account_keys.rs"]
mod account_keys;

#[tokio::test]
async fn principal_account_reads_follow_live_credentials_without_spending() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    account_keys::principal_reads(&*store).await;
}

#[tokio::test]
async fn account_summary_checks_credential_status_billing_edges_and_credit_evidence() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let record = key(1, 9, 7, None);
    let principal = record.principal;
    store.insert_key(record).await.unwrap();
    let mut summary = store
        .account_for_principal(principal, t(1))
        .await
        .unwrap()
        .unwrap();
    summary.status = AccountStatus::Closed;
    assert!(summary.validate().is_err());
    summary.status = AccountStatus::Active;

    // A manual balance cannot explain a billing-cycle end. An actual cycle
    // must have positive duration, including at the start boundary.
    summary.period_start = t(0);
    summary.billing_period_end = Some(t(1));
    assert!(summary.validate().is_err());
    summary.schedule = Some(tollgate_core::BudgetSchedule {
        period: tollgate_core::Period::BillingCycle,
        ..tollgate_core::BudgetSchedule::monthly(CostUnits(100))
    });
    summary.validate().unwrap();
    summary.billing_period_end = Some(t(0));
    assert!(summary.validate().is_err());
    summary.billing_period_end = None;
    summary.validate().unwrap();

    // The equation balances, but there was no leased usage to credit.
    summary.conservation.restored = CostUnits(1);
    summary.conservation.balance = CostUnits(101);
    assert!(summary.conservation.holds());
    assert!(summary.validate().is_err());
}

#[tokio::test]
async fn principal_account_reads_preserve_credits_and_late_usage_across_rollover() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let record = key(1, 9, 7, None);
    let principal = record.principal;
    store.insert_key(record).await.unwrap();
    let read = async |now| {
        let view = AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap();
        let summary = store
            .account_for_principal(principal, now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.conservation, view.conservation);
        assert_eq!(summary.overage_forgiven, view.overage_forgiven);
        assert_eq!(summary.schedule, view.schedule);
        assert_eq!(summary.period_start, view.period_start);
        summary
    };
    let grant = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(
            &[usage(&grant, 1, 40, 1), overage_usage(ACCOUNT, 2, 7, 1)],
            t(1),
        )
        .await
        .unwrap();
    for id in [1, 2] {
        assert!(credit(&store, id, 2).await.applied);
    }
    let active = read(t(3)).await;
    assert_eq!(active.conservation.restored, CostUnits(40));
    assert_eq!(active.overage_forgiven, CostUnits(7));
    assert_eq!(active.conservation.settled_usage, CostUnits(7));
    store.reclaim_expired(t(120)).await.unwrap();
    assert_eq!(
        read(t(120)).await.conservation.settlement_loss,
        CostUnits(60)
    );
    store
        .ingest(&[usage(&grant, 3, 10, 4)], t(121))
        .await
        .unwrap();
    let late = read(t(121)).await;
    assert_eq!(late.conservation.settlement_loss, CostUnits(50));
    assert_eq!(late.conservation.settled_usage, CostUnits(57));
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(tollgate_core::BudgetSchedule::monthly(CostUnits(200))),
        t(122),
    )
    .await
    .unwrap();
    let february = t(31 * 86_400);
    AdminStore::roll_due_periods(&*store, february, std::num::NonZeroUsize::new(1).unwrap())
        .await
        .unwrap();
    let rolled = read(february).await;
    assert_eq!(rolled.period_start, february);
    assert_eq!(
        rolled.conservation.settled_usage,
        late.conservation.settled_usage
    );
}

#[tokio::test]
async fn account_key_listing_is_scoped_ordered_and_paged() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::listing_is_scoped_ordered_and_paged(&*store).await;
}

#[tokio::test]
async fn account_key_listing_separates_expiry_from_revocation() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::listing_separates_expiry_from_revocation(&*store).await;
}

#[tokio::test]
async fn the_active_key_bound_counts_only_live_credentials() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::the_active_bound_counts_only_live_credentials(&*store).await;
}

#[tokio::test]
async fn the_active_key_bound_is_per_account_and_preserves_issuance_rules() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::the_bound_is_per_account_and_preserves_issuance_rules(&*store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_issuers_cannot_exceed_the_active_key_bound() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::concurrent_issuers_cannot_exceed_the_bound(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_issuers_report_duplicates() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::mixed_issuers_report_duplicates(store).await;
}

#[path = "support/account_view.rs"]
mod account_view;

#[tokio::test]
async fn an_unknown_account_view_is_absent_not_empty() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_view::an_unknown_account_is_absent_not_empty(&*store).await;
}

#[tokio::test]
async fn the_account_view_reports_what_was_administered() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_view::the_view_reports_what_was_administered(&*store).await;
}

#[tokio::test]
async fn funding_out_on_lease_is_not_reported_as_usage() {
    let store = MemoryStore::new(full_grant_policy()).unwrap();
    account_view::funding_out_on_lease_is_not_reported_as_usage(&*store).await;
}

#[tokio::test]
async fn setting_a_budget_schedule_reports_what_it_replaced() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_view::setting_a_schedule_reports_what_it_replaced(&*store).await;
}

#[path = "support/billing_cycles.rs"]
mod billing_cycles;

#[tokio::test]
async fn a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    billing_cycles::a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle(&*store).await;
}

#[tokio::test]
async fn an_upgrade_that_resets_the_billing_date_starts_a_new_cycle() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    billing_cycles::an_upgrade_that_resets_the_billing_date_starts_a_new_cycle(&*store).await;
}

#[tokio::test]
async fn a_billing_cycle_records_at_most_its_start_limit() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    billing_cycles::a_billing_cycle_records_at_most_its_start_limit(&*store).await;
}

#[tokio::test]
async fn a_provisioner_cannot_leave_an_open_cycle_an_operator_funded() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    billing_cycles::a_provisioner_cannot_leave_an_open_cycle_an_operator_funded(&*store).await;
}

#[path = "support/admin_receipts.rs"]
mod admin_receipts;

#[tokio::test]
async fn concurrent_budget_receipts_form_one_serial_history() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    admin_receipts::budget_receipts_form_a_serial_history(store).await;
}

#[tokio::test]
async fn credential_receipts_identify_issuance_and_concurrent_revocation() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    admin_receipts::credential_receipts_capture_lifecycle(store).await;
}

/// The refusal an account with all `remaining` units out on other leases
/// receives: the ledger attests how much funding those leases still hold.
fn held_elsewhere(remaining: u64) -> AllocateError {
    AllocateError::BalanceInsufficient(tollgate_core::BalanceShortfall {
        remaining: CostUnits(remaining),
        period_end: None,
    })
}

/// Every grant carries the committed ledger's remaining funding, counting the
/// new lease itself and every other lease still out.
#[tokio::test]
async fn grants_report_ledger_remaining_including_outstanding_leases() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let first = store
        .acquire(ACCOUNT, CostUnits(40), TTL, t(0))
        .await
        .unwrap();
    assert_eq!(
        first.funding,
        Some(tollgate_core::BalanceShortfall {
            remaining: CostUnits(100),
            period_end: None,
        })
    );
    store
        .ingest(&[usage(&first.grant, 1, 30, 0)], t(0))
        .await
        .unwrap();
    let second = store
        .acquire(ACCOUNT, CostUnits(60), TTL, t(1))
        .await
        .unwrap();
    assert_eq!(second.grant.units, CostUnits(60));
    assert_eq!(
        second.funding.map(|funding| funding.remaining),
        Some(CostUnits(70)),
        "recorded usage is consumed; both leases' units are still the account's"
    );
    assert_conserved(&store);
}

/// GL-130: one unit left and a quote of 252. The consolidation floor re-grants
/// the tail, so only the grant's evidence can say the quote is unfundable;
/// another instance's acquire is refused with the same attested remainder.
#[tokio::test]
async fn a_partial_balance_refusal_reports_remaining_funding() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store.ingest(&[usage(&held, 1, 99, 0)], t(0)).await.unwrap();
    let tail = store
        .consolidate(
            held.lease_id,
            held.fencing_token,
            CostUnits(1),
            CostUnits(252),
            CostUnits::ZERO,
            TTL,
            t(1),
        )
        .await
        .unwrap();
    assert_eq!(tail.grant.units, CostUnits(1));
    assert_eq!(
        tail.funding.map(|funding| funding.remaining),
        Some(CostUnits(1))
    );
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(252), TTL, t(2))
            .await
            .unwrap_err(),
        held_elsewhere(1)
    );
    assert_conserved(&store);
}

/// Scheduled funding bounds evidence by the stored period, on grants and on
/// refusals alike.
#[tokio::test]
async fn shortfall_evidence_names_the_stored_period() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, FEB).await.unwrap();
    let evidence = tollgate_core::BalanceShortfall {
        remaining: CostUnits(100),
        period_end: Some(t(MAR)),
    };
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(FEB))
        .await
        .unwrap();
    assert_eq!(held.funding, Some(evidence));
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(FEB + 1))
            .await
            .unwrap_err(),
        AllocateError::BalanceInsufficient(evidence)
    );
    assert_conserved(&store);
}

/// An empty allocatable balance is not evidence that the account spent its
/// funding: another instance may hold it, and settlement can restore it.
#[tokio::test]
async fn an_insufficient_balance_recovers_when_another_instance_returns_its_lease() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(held.units, CostUnits(100));
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(1))
            .await
            .unwrap_err(),
        held_elsewhere(100),
    );
    store
        .release(held.lease_id, held.fencing_token, held.units, t(2))
        .await
        .unwrap();
    let recovered = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(3))
        .await
        .unwrap()
        .grant;
    assert_eq!(recovered.units, held.units);
    assert_conserved(&store);
}

/// Only a release restores another instance's units. A lease its holder
/// never released is forfeited at reclaim (GL-136): the funding it held is gone,
/// and the ledger now attests exhaustion rather than a lease gap (GL-130).
#[tokio::test]
async fn a_reclaimed_lease_forfeits_its_funding_instead_of_restoring_it() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(1))
            .await
            .unwrap_err(),
        held_elsewhere(100),
    );
    let reclaimed = store
        .reclaim_expired_batch(t(61), NonZeroUsize::new(1).unwrap())
        .await
        .unwrap();
    assert_eq!(reclaimed.reclaimed().len(), 1);
    assert_eq!(reclaimed.reclaimed()[0].forfeited, held.units);
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(62))
            .await
            .unwrap_err(),
        AllocateError::BalanceExhausted(tollgate_core::BalanceExhaustion { period_end: None })
    );
    assert_conserved(&store);
}

/// Until usage arrives, the allocator must treat a lease as potentially
/// refundable. Afterwards the same empty balance can carry exact evidence.
#[tokio::test]
async fn exhaustion_requires_recorded_consumption_and_survives_lease_expiry() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(1))
            .await
            .unwrap_err(),
        held_elsewhere(100)
    );
    store
        .ingest(&[usage(&held, 1, 100, 1)], t(1))
        .await
        .unwrap();
    let exhausted =
        AllocateError::BalanceExhausted(tollgate_core::BalanceExhaustion { period_end: None });
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(2))
            .await
            .unwrap_err(),
        exhausted
    );
    assert_eq!(
        store
            .consolidate(
                held.lease_id,
                held.fencing_token,
                CostUnits::ZERO,
                CostUnits(1),
                CostUnits::ZERO,
                TTL,
                t(2)
            )
            .await
            .unwrap_err(),
        exhausted
    );
    store
        .reclaim_expired_batch(t(61), NonZeroUsize::new(1).unwrap())
        .await
        .unwrap();
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(62))
            .await
            .unwrap_err(),
        exhausted
    );
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(10))
        .await
        .unwrap();
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(10), TTL, t(63))
            .await
            .unwrap()
            .grant
            .units,
        CostUnits(10)
    );
    assert_conserved(&store);
}

#[tokio::test]
async fn zero_requested_units_never_produce_exhaustion_evidence() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits::ZERO, TTL, t(0))
            .await
            .unwrap_err(),
        AllocateError::InsufficientBalance
    );
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(0))
            .await
            .unwrap_err(),
        AllocateError::BalanceExhausted(tollgate_core::BalanceExhaustion { period_end: None })
    );
    assert_conserved(&store);
}

#[tokio::test]
async fn exhaustion_evidence_names_the_stored_period_and_rollover_restores_funding() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, FEB).await.unwrap();
    let held = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(FEB))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&held, 1, 100, FEB)], t(FEB))
        .await
        .unwrap();
    let exhausted = AllocateError::BalanceExhausted(tollgate_core::BalanceExhaustion {
        period_end: Some(t(MAR)),
    });
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(FEB + 1))
            .await
            .unwrap_err(),
        exhausted
    );
    // Caller time alone does not advance the ledger. A late response must
    // still carry the old boundary, which admission will regard as expired.
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(MAR))
            .await
            .unwrap_err(),
        exhausted
    );
    roll(&store, MAR).await.unwrap();
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(MAR))
            .await
            .unwrap()
            .grant
            .units,
        CostUnits(100)
    );
    assert_conserved(&store);
}

/// A provisioner's account shape is fixed by the store, not the caller (#39).
#[tokio::test]
async fn a_provisioned_account_is_born_unfunded_suspended_and_best_effort() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let provisioned = AccountId(39);
    let receipt = AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    assert_eq!(receipt.before, AdminState::Absent);
    assert_eq!(
        receipt.after,
        AdminState::AccountCreated {
            initial_balance: CostUnits::ZERO,
            status: AccountStatus::Suspended,
            capacity_class: CapacityClass::BestEffort,
            origin: AdminAuthority::Provisioner,
        }
    );
    let view = AdminStore::account_view(&*store, provisioned)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.status, AccountStatus::Suspended);
    assert_eq!(view.capacity_class, CapacityClass::BestEffort);
    assert_eq!(view.origin, AdminAuthority::Provisioner);
    assert_eq!(
        view.created_by,
        Some(signup()),
        "the creator is recorded (#187)"
    );
    assert_eq!(view.status_set_by, AdminAuthority::Provisioner);
    assert!(
        !view.capacity_class_held,
        "its creator set its class (#186)"
    );
    assert!(
        !view.budget_held,
        "its creator set its (absent) schedule (#186)"
    );
    assert_eq!(view.conservation.deposited, CostUnits::ZERO);
    assert_eq!(view.conservation.balance, CostUnits::ZERO);
    assert_eq!(
        AdminStore::create_provisioned_account(&*store, provisioned, signup())
            .await
            .unwrap_err(),
        CreateAccountError::AlreadyExists
    );
    assert_eq!(
        AdminStore::create_provisioned_account(&*store, ACCOUNT, signup())
            .await
            .unwrap_err(),
        CreateAccountError::AlreadyExists,
        "an operator's account is never re-created as a provisioner's"
    );
    let operator = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operator.origin, AdminAuthority::Operator);
    assert_eq!(
        operator.created_by, None,
        "an operator's account has no creator identity"
    );
    assert_eq!(operator.status_set_by, AdminAuthority::Operator);
    assert!(!operator.capacity_class_held);
}

/// Activation for a provisioner reads provenance and the status author in the
/// same serialization point as the write (#39).
#[tokio::test]
async fn provisioned_activation_honours_provenance_and_operator_holds() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    assert_eq!(
        AdminStore::activate_provisioned(&*store, AccountId(999), &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::UnknownAccount
    );
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        AdminStore::activate_provisioned(&*store, ACCOUNT, &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::NotProvisioned,
        "an operator's account is out of a provisioner's reach"
    );
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .status,
        AccountStatus::Suspended
    );

    let provisioned = AccountId(39);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    let activated = AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
        .await
        .unwrap();
    assert_eq!(
        activated.before,
        AdminState::Status {
            status: AccountStatus::Suspended,
            set_by: AdminAuthority::Provisioner,
        }
    );
    assert_eq!(
        activated.after,
        AdminState::Status {
            status: AccountStatus::Active,
            set_by: AdminAuthority::Provisioner,
        }
    );
    let repeated = AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
        .await
        .unwrap();
    assert_eq!(repeated.before, repeated.after);

    // An operator's suspension holds.
    let suspended = AdminStore::set_account_status(&*store, provisioned, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        suspended.after,
        AdminState::Status {
            status: AccountStatus::Suspended,
            set_by: AdminAuthority::Operator,
        }
    );
    assert_eq!(
        AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::OperatorHold
    );
    let held = AdminStore::account_view(&*store, provisioned)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held.status, AccountStatus::Suspended);
    assert_eq!(held.status_set_by, AdminAuthority::Operator);

    // Only an operator lifts it, and a provisioner's later repeat keeps the
    // operator as the author.
    AdminStore::set_account_status(&*store, provisioned, AccountStatus::Active)
        .await
        .unwrap();
    let noop = AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
        .await
        .unwrap();
    assert_eq!(noop.before, noop.after);
    assert_eq!(
        noop.after,
        AdminState::Status {
            status: AccountStatus::Active,
            set_by: AdminAuthority::Operator,
        }
    );

    // Closed is terminal whoever asks.
    AdminStore::set_account_status(&*store, provisioned, AccountStatus::Closed)
        .await
        .unwrap();
    assert_eq!(
        AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::AccountClosed
    );
}

/// A provisioner's class change reads provenance and the class author in the
/// same serialization point as the write (#186): once an operator sets a
/// provisioned account's class, no provisioner changes it.
#[tokio::test]
async fn provisioned_capacity_class_honours_provenance_and_operator_holds() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            AccountId(999),
            CapacityClass::Assured,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        SetStatusError::UnknownAccount
    );
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            ACCOUNT,
            CapacityClass::BestEffort,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        SetStatusError::NotProvisioned,
        "an operator's account is out of a provisioner's reach"
    );

    let provisioned = AccountId(186);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    // A class the identity is not granted is refused before the account is
    // read, a repeat of its current class included (#186).
    for (class, granted) in [
        (CapacityClass::Assured, CapacityClass::BestEffort),
        (CapacityClass::BestEffort, CapacityClass::Assured),
    ] {
        assert_eq!(
            AdminStore::set_provisioned_capacity_class(
                &*store,
                provisioned,
                class,
                &tollgate_store::ProvisionerScope::new(signup(), false)
                    .granting_capacity_classes([granted]),
            )
            .await
            .unwrap_err(),
            SetStatusError::ClassNotGranted,
            "{class:?}"
        );
    }
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            AccountId(999),
            CapacityClass::Assured,
            &tollgate_store::ProvisionerScope::new(signup(), false),
        )
        .await
        .unwrap_err(),
        SetStatusError::ClassNotGranted,
        "the grant is decided before the account is looked up"
    );
    let promoted = AdminStore::set_provisioned_capacity_class(
        &*store,
        provisioned,
        CapacityClass::Assured,
        &signup_scope(),
    )
    .await
    .unwrap();
    assert_eq!(
        promoted.before,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::BestEffort,
            held: false,
        }
    );
    assert_eq!(
        promoted.after,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::Assured,
            held: false,
        }
    );
    let repeated = AdminStore::set_provisioned_capacity_class(
        &*store,
        provisioned,
        CapacityClass::Assured,
        &signup_scope(),
    )
    .await
    .unwrap();
    assert_eq!(repeated.before, repeated.after);

    // An operator's class holds, in both directions.
    for (operator, provisioner) in [
        (CapacityClass::BestEffort, CapacityClass::Assured),
        (CapacityClass::Assured, CapacityClass::BestEffort),
    ] {
        let set = AdminStore::set_capacity_class(&*store, provisioned, operator)
            .await
            .unwrap();
        assert_eq!(
            set.after,
            AdminState::CapacityClass {
                capacity_class: operator,
                held: true,
            }
        );
        assert_eq!(
            AdminStore::set_provisioned_capacity_class(
                &*store,
                provisioned,
                provisioner,
                &signup_scope()
            )
            .await
            .unwrap_err(),
            SetStatusError::OperatorHold,
            "{operator:?} holds against {provisioner:?}"
        );
        let held = AdminStore::account_view(&*store, provisioned)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(held.capacity_class, operator);
        assert!(held.capacity_class_held);
        // A provisioner repeating the operator's class succeeds and changes
        // nothing, not even the author: a plan sync is not refused for
        // agreeing.
        let agreed = AdminStore::set_provisioned_capacity_class(
            &*store,
            provisioned,
            operator,
            &signup_scope(),
        )
        .await
        .unwrap();
        assert_eq!(agreed.before, agreed.after);
        assert_eq!(
            agreed.after,
            AdminState::CapacityClass {
                capacity_class: operator,
                held: true,
            }
        );
    }

    // Closed is terminal whoever asks.
    AdminStore::set_account_status(&*store, provisioned, AccountStatus::Closed)
        .await
        .unwrap();
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            provisioned,
            CapacityClass::Assured,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        SetStatusError::AccountClosed
    );
}

/// A provisioner's budget write reads provenance and the schedule's author in
/// the same serialization point as the write (#186): once an operator sets a
/// provisioned account's schedule, no provisioner changes or clears it.
#[tokio::test]
async fn provisioned_budget_honours_provenance_and_operator_holds() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    assert_eq!(
        AdminStore::set_provisioned_budget_schedule(
            &*store,
            AccountId(999),
            Some(monthly(5)),
            jiff::Timestamp::UNIX_EPOCH,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        BudgetError::UnknownAccount
    );
    assert_eq!(
        AdminStore::set_provisioned_budget_schedule(
            &*store,
            ACCOUNT,
            Some(monthly(5)),
            jiff::Timestamp::UNIX_EPOCH,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        BudgetError::NotProvisioned,
        "an operator's account is out of a provisioner's reach"
    );

    let provisioned = AccountId(1861);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    let set = AdminStore::set_provisioned_budget_schedule(
        &*store,
        provisioned,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
        &signup_scope(),
    )
    .await
    .unwrap();
    assert_eq!(
        set.before,
        AdminState::Budget {
            schedule: None,
            held: false,
        }
    );
    assert_eq!(
        set.after,
        AdminState::Budget {
            schedule: Some(monthly(500)),
            held: false,
        }
    );

    // An operator's schedule holds against a change and against clearing it,
    // and a provisioner repeating it succeeds and changes nothing.
    AdminStore::set_budget_schedule(
        &*store,
        provisioned,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    for refused in [Some(monthly(500)), None] {
        assert_eq!(
            AdminStore::set_provisioned_budget_schedule(
                &*store,
                provisioned,
                refused,
                jiff::Timestamp::UNIX_EPOCH,
                &signup_scope()
            )
            .await
            .unwrap_err(),
            BudgetError::OperatorHold,
            "{refused:?}"
        );
    }
    let agreed = AdminStore::set_provisioned_budget_schedule(
        &*store,
        provisioned,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
        &signup_scope(),
    )
    .await
    .unwrap();
    assert_eq!(agreed.before, agreed.after);
    assert_eq!(
        agreed.after,
        AdminState::Budget {
            schedule: Some(monthly(100)),
            held: true,
        }
    );
    let view = AdminStore::account_view(&*store, provisioned)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.schedule, Some(monthly(100)));
    assert!(view.budget_held);

    // An operator confirming a provisioner's schedule takes it over too.
    let confirmed = AccountId(1862);
    AdminStore::create_provisioned_account(&*store, confirmed, signup())
        .await
        .unwrap();
    AdminStore::set_provisioned_budget_schedule(
        &*store,
        confirmed,
        Some(monthly(300)),
        jiff::Timestamp::UNIX_EPOCH,
        &signup_scope(),
    )
    .await
    .unwrap();
    let receipt = AdminStore::set_budget_schedule(
        &*store,
        confirmed,
        Some(monthly(300)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert_eq!(
        receipt.after,
        AdminState::Budget {
            schedule: Some(monthly(300)),
            held: true,
        }
    );
    assert_eq!(
        AdminStore::set_provisioned_budget_schedule(
            &*store,
            confirmed,
            None,
            jiff::Timestamp::UNIX_EPOCH,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        BudgetError::OperatorHold
    );
}

/// An operator repeating the class an account already holds takes authorship
/// of it (#186): confirming a class is setting it, so it holds as firmly as a
/// change would.
#[tokio::test]
async fn repeating_an_operator_class_establishes_a_hold() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let provisioned = AccountId(1860);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    let receipt = AdminStore::set_capacity_class(&*store, provisioned, CapacityClass::BestEffort)
        .await
        .unwrap();
    assert_eq!(
        receipt.before,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::BestEffort,
            held: false,
        }
    );
    assert_eq!(
        receipt.after,
        AdminState::CapacityClass {
            capacity_class: CapacityClass::BestEffort,
            held: true,
        }
    );
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            provisioned,
            CapacityClass::Assured,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        SetStatusError::OperatorHold
    );
    let view = AdminStore::account_view(&*store, provisioned)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.capacity_class, CapacityClass::BestEffort);
    assert!(view.capacity_class_held);
}

#[tokio::test]
async fn account_key_listing_distinguishes_unknown_from_empty() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    account_keys::listing_distinguishes_unknown_from_empty(&*store).await;
}

#[tokio::test]
async fn deposits_accept_the_unit_ceiling_and_refuse_overflow() {
    let ceiling = u64::MAX;
    let store = store_with_balance(full_grant_policy(), ceiling - 1).await;
    // Exact fit is valid; one more unit must fail without changing any ledger term.
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(1))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).unwrap();
    assert_eq!(before.balance, CostUnits(ceiling));
    assert_eq!(before.deposited, CostUnits(ceiling));
    assert!(before.holds());
    for units in [1, u64::MAX] {
        for _ in 0..2 {
            assert_eq!(
                AdminStore::deposit(&*store, ACCOUNT, CostUnits(units))
                    .await
                    .unwrap_err(),
                AllocateError::BalanceOverflow,
            );
            assert_eq!(store.conservation(ACCOUNT).unwrap(), before);
        }
    }
    assert_eq!(
        AdminStore::deposit(&*store, AccountId(999), CostUnits(1))
            .await
            .unwrap_err(),
        AllocateError::UnknownAccount,
    );
}

#[tokio::test]
async fn repeating_operator_suspension_establishes_a_hold() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let provisioned = AccountId(390);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    // The status is already Suspended. The operator must still take authorship,
    // or a provisioner could lift this explicit hold by activating the account.
    let receipt = AdminStore::set_account_status(&*store, provisioned, AccountStatus::Suspended)
        .await
        .unwrap();
    assert_eq!(
        receipt.before,
        AdminState::Status {
            status: AccountStatus::Suspended,
            set_by: AdminAuthority::Provisioner,
        }
    );
    assert_eq!(
        receipt.after,
        AdminState::Status {
            status: AccountStatus::Suspended,
            set_by: AdminAuthority::Operator,
        }
    );
    assert_eq!(
        AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::OperatorHold
    );
    let view = AdminStore::account_view(&*store, provisioned)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.status, AccountStatus::Suspended);
    assert_eq!(view.status_set_by, AdminAuthority::Operator);
}

/// A principal of `ACCOUNT` whose snapshot reads carry the ledger's budget.
async fn publish_budget_reader(store: &MemoryStore) -> Principal {
    let principal = Principal(0x110);
    AdminStore::publish_snapshot(
        store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    principal
}

async fn read_budget(store: &MemoryStore, principal: Principal) -> BudgetView {
    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    snapshot.budget.expect("the ledger holds the account")
}

/// #110: each funding counter had room of its own, so deposits, allowances and
/// overage could together take the funding total past `u64`, and the next
/// budget read panicked. Every writer reaches the exact ceiling and none
/// passes it.
///
/// Mirrored by name in the Postgres suite, whose columns cannot reach this
/// total.
#[tokio::test]
async fn funding_at_the_unit_ceiling_stays_readable_and_refuses_more() {
    let store = store_with_balance(full_grant_policy(), u64::MAX - 100).await;
    let principal = publish_budget_reader(&store).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(40)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert!(roll(&store, JAN + 1).await.is_some());
    store
        .ingest(&[overage_usage(ACCOUNT, 1, 50, 1)], t(JAN + 2))
        .await
        .unwrap();
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(10))
        .await
        .unwrap();

    let full = store.conservation(ACCOUNT).unwrap();
    assert_eq!(full.deposited, CostUnits(u64::MAX - 50));
    assert_eq!(full.overage_recorded, CostUnits(50));
    assert!(full.holds(), "{full:?}");

    // One more unit from each writer. Both counters still have room, so only
    // the total refuses.
    assert_eq!(
        AdminStore::deposit(&*store, ACCOUNT, CostUnits(1))
            .await
            .unwrap_err(),
        AllocateError::BalanceOverflow
    );
    let refused = store
        .ingest(&[overage_usage(ACCOUNT, 2, 1, 2)], t(JAN + 3))
        .await;
    assert!(
        matches!(refused, Err(tollgate_store::IngestError::Refused(_))),
        "{refused:?}"
    );
    let pass = store
        .roll_due_periods(t(FEB), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();
    assert!(pass.rolled().is_empty());
    assert_eq!(pass.refused(), &[ACCOUNT]);
    assert_eq!(store.conservation(ACCOUNT).unwrap(), full);

    let view = read_budget(&store, principal).await;
    assert_eq!(view.balance, CostUnits(u64::MAX - 50));
    assert_eq!(view.consumed, Some(CostUnits(50)));
    // The reads taken inside a publication and a grant derive the same view.
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            2,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(JAN + 4))
        .await
        .unwrap();
}

/// One batch's overage events share the funding total: the second sees the
/// first, and the refusal leaves neither applied.
#[tokio::test]
async fn overage_in_one_batch_is_bounded_together() {
    let store = store_with_balance(full_grant_policy(), u64::MAX - 10).await;
    let before = store.conservation(ACCOUNT).unwrap();
    let refused = store
        .ingest(
            &[
                overage_usage(ACCOUNT, 1, 6, 1),
                overage_usage(ACCOUNT, 2, 5, 1),
            ],
            t(1),
        )
        .await;
    assert!(
        matches!(refused, Err(tollgate_store::IngestError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(store.conservation(ACCOUNT).unwrap(), before);

    let exact = store
        .ingest(
            &[
                overage_usage(ACCOUNT, 1, 6, 1),
                overage_usage(ACCOUNT, 2, 4, 1),
            ],
            t(1),
        )
        .await
        .unwrap();
    assert_eq!(exact.accepted, 2);
    assert!(store.conservation(ACCOUNT).unwrap().holds());
}

/// A claim no lease could hold is the same over-claim at any size, never a
/// backend failure to retry (INVARIANTS.md 7).
#[tokio::test]
async fn an_over_claim_of_any_size_is_an_invalid_release() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    for unspent in [501, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
        assert_eq!(
            store
                .release(
                    lease.lease_id,
                    lease.fencing_token,
                    CostUnits(unspent),
                    t(1)
                )
                .await
                .unwrap_err(),
            AllocateError::InvalidRelease,
        );
        assert_eq!(
            store
                .consolidate(
                    lease.lease_id,
                    lease.fencing_token,
                    CostUnits(unspent),
                    CostUnits(100),
                    CostUnits::ZERO,
                    TTL,
                    t(1),
                )
                .await
                .unwrap_err(),
            AllocateError::InvalidRelease,
        );
    }
    // Nothing settled: the lease still releases its whole grant.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(500), t(2))
        .await
        .unwrap();
}

/// A record whose principal is not its digest's could never verify. Both
/// issuance routes refuse it and leave nothing behind (INVARIANTS.md 34).
#[tokio::test]
async fn a_principal_its_digest_does_not_name_is_refused_at_issuance() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let mut digest = [0x34; 32];
    digest[..16].copy_from_slice(&120_u128.to_be_bytes());
    let record = |account_id| KeyRecord {
        key_id: KeyId(120),
        account_id,
        principal: Principal(121),
        digest,
        not_after: None,
    };
    let limit = NonZeroUsize::new(4).unwrap();
    let before = tollgate_store::KeySource::active_keys_page(&*store, t(0), None, limit)
        .await
        .unwrap();
    // The record is judged first, whether or not the ledger holds its account.
    for account in [ACCOUNT, AccountId(999)] {
        assert_eq!(
            store.insert_key(record(account)).await.unwrap_err(),
            KeyError::PrincipalMismatch,
            "{account}"
        );
        assert_eq!(
            store
                .insert_key_within(record(account), limit, t(0))
                .await
                .unwrap_err(),
            KeyError::PrincipalMismatch,
            "{account}"
        );
    }
    assert!(
        store
            .account_keys(ACCOUNT, None, limit)
            .await
            .unwrap()
            .keys
            .is_empty()
    );
    let after = tollgate_store::KeySource::active_keys_page(&*store, t(0), None, limit)
        .await
        .unwrap();
    assert_eq!(after, before, "no record and no revision change");
    store
        .insert_key(KeyRecord {
            principal: Principal(120),
            ..record(ACCOUNT)
        })
        .await
        .unwrap();
}

/// Deferral is an answer only a held row can cause: with none held, the
/// deferring call records exactly what `ingest` records, and refuses a batch it
/// would refuse, whole.
#[tokio::test]
async fn a_deferring_ingest_with_nothing_held_records_what_ingest_records() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let overflowing = [
        usage(&lease, 1, 10, 0),
        overage_usage(ACCOUNT, 2, i64::MAX as u64, 0),
        overage_usage(ACCOUNT, 3, i64::MAX as u64, 0),
    ];
    let refused = UsageSink::ingest_deferring(&*store, &overflowing, t(1)).await;
    assert!(
        matches!(refused, Err(tollgate_store::IngestError::Refused(_))),
        "{refused:?}"
    );

    let batch = [
        usage(&lease, 1, 10, 0),
        overage_usage(ACCOUNT, 2, 5, 0),
        usage(&lease, 1, 10, 0),
        overage_usage(AccountId(u128::MAX), 3, 1, 0),
    ];
    let outcome = UsageSink::ingest_deferring(&*store, &batch, t(1))
        .await
        .unwrap();
    assert_eq!(
        outcome,
        tollgate_store::IngestOutcome::complete(tollgate_store::IngestReport {
            accepted: 2,
            duplicate: 1,
            rejected: 1,
            unattributed: Some(2),
            failures: Default::default(),
        })
    );
    let replay = UsageSink::ingest(&*store, &batch[..2], t(2)).await.unwrap();
    assert_eq!(replay.duplicate, 2);
    assert_conserved(&store);
}

// ---------------------------------------------------------------------------
// Compensating credits (#98, INVARIANTS.md 44). Mirrored by name.
// ---------------------------------------------------------------------------

fn note(actor: &str, reason: &str) -> CreditNote {
    CreditNote::operator(actor, reason).unwrap()
}

async fn credit(store: &MemoryStore, request: u128, at: i64) -> CreditOutcome {
    AdminStore::credit_usage(
        store,
        ACCOUNT,
        RequestId(request),
        &note("ops", "failed after commit"),
        t(at),
    )
    .await
    .expect("the charge is recorded")
    .outcome
}

fn amounts(topup: u64, allowance: u64, expired: u64, forgiven: u64) -> CreditAmounts {
    CreditAmounts {
        to_topup: CostUnits(topup),
        to_allowance: CostUnits(allowance),
        expired: CostUnits(expired),
        forgiven: CostUnits(forgiven),
    }
}

/// The account's ledger, asserted to balance.
async fn credited_ledger(store: &MemoryStore) -> Conservation {
    let ledger = AdminStore::account_view(store, ACCOUNT)
        .await
        .unwrap()
        .unwrap()
        .conservation;
    assert!(ledger.holds(), "{ledger:?}");
    ledger
}

/// One settled lease of `units`, wholly spent by request `request`.
async fn spend(store: &MemoryStore, request: u128, units: u64, at: i64) {
    let lease = store
        .acquire(ACCOUNT, CostUnits(units), TTL, t(at))
        .await
        .unwrap()
        .grant;
    assert_eq!(lease.units, CostUnits(units));
    store
        .ingest(&[usage(&lease, request, units, at)], t(at))
        .await
        .unwrap();
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits::ZERO, t(at))
        .await
        .unwrap();
}

/// The whole contract on its plainest charge: the amount comes from the event,
/// the event stays, the units are spendable again, and a repeat — whatever it
/// says about itself — reports the first credit and moves nothing.
#[tokio::test]
async fn a_charge_is_credited_once_and_the_event_never_changes() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    spend(&store, 1, 100, 1).await;
    assert!(matches!(
        store.acquire(ACCOUNT, CostUnits(1), TTL, t(2)).await,
        Err(AllocateError::BalanceExhausted(_))
    ));
    let unrecorded = AdminStore::recorded_charge(&*store, ACCOUNT, RequestId(1))
        .await
        .unwrap();
    assert_eq!(unrecorded.units, CostUnits(100));
    assert_eq!(unrecorded.credit, None);
    let before = credited_ledger(&store).await;

    let receipt = AdminStore::credit_usage(
        &*store,
        ACCOUNT,
        RequestId(1),
        &note("alice", "worker crashed"),
        t(3),
    )
    .await
    .unwrap();
    let first = receipt.outcome.clone();
    assert!(first.applied);
    assert_eq!(first.credit.request_id, RequestId(1));
    assert_eq!(first.credit.account_id, ACCOUNT);
    assert_eq!(first.credit.units, CostUnits(100));
    assert_eq!(first.credit.amounts, amounts(100, 0, 0, 0));
    assert_eq!(first.credit.authority, CreditAuthority::Operator);
    assert_eq!(first.credit.actor, "alice");
    assert_eq!(first.credit.reason, "worker crashed");
    assert_eq!(first.credit.credited_at, t(3));
    let credits = |restored| AdminState::Credits {
        restored: CostUnits(restored),
        overage_forgiven: CostUnits::ZERO,
    };
    assert_eq!((receipt.before, receipt.after), (credits(0), credits(100)));

    let after = credited_ledger(&store).await;
    assert_eq!(
        after,
        Conservation {
            restored: CostUnits(100),
            balance: CostUnits(100),
            ..before
        }
    );

    let repeat =
        AdminStore::credit_usage(&*store, ACCOUNT, RequestId(1), &note("bob", "again"), t(9))
            .await
            .unwrap();
    assert!(!repeat.outcome.applied);
    assert_eq!(repeat.outcome.credit, first.credit);
    assert_eq!((repeat.before, repeat.after), (credits(100), credits(100)));
    assert_eq!(credited_ledger(&store).await, after);

    let read = AdminStore::recorded_charge(&*store, ACCOUNT, RequestId(1))
        .await
        .unwrap();
    assert_eq!(
        read,
        RecordedCharge {
            credit: Some(first.credit),
            ..unrecorded
        }
    );

    // The restored units are spendable.
    spend(&store, 2, 100, 10).await;
    credited_ledger(&store).await;
}

/// Unknown account, then unrecorded event, then another account's event: each
/// refused in that order, storing nothing, so the same call succeeds once the
/// event has been ingested.
#[tokio::test]
async fn a_credit_is_refused_in_order_and_stores_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    const OTHER: AccountId = AccountId(2);
    const NOBODY: AccountId = AccountId(3);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: OTHER,
            initial_balance: CostUnits(50),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let lease = store
        .acquire(ACCOUNT, CostUnits(40), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let refused = async |account, request: u128| {
        let credit = AdminStore::credit_usage(
            &*store,
            account,
            RequestId(request),
            &note("ops", "r"),
            t(1),
        )
        .await
        .map(|receipt| receipt.outcome)
        .unwrap_err();
        let read = AdminStore::recorded_charge(&*store, account, RequestId(request))
            .await
            .unwrap_err();
        assert_eq!(credit, read);
        credit
    };
    let before = credited_ledger(&store).await;
    assert_eq!(refused(NOBODY, 1).await, CreditError::UnknownAccount);
    assert_eq!(refused(ACCOUNT, 1).await, CreditError::NotRecorded);
    assert_eq!(refused(OTHER, 1).await, CreditError::NotRecorded);
    assert_eq!(credited_ledger(&store).await, before);

    // A rejected event is not recorded either.
    let mut oversized = usage(&lease, 1, 41, 1);
    assert_eq!(store.ingest(&[oversized], t(1)).await.unwrap().rejected, 1);
    assert_eq!(refused(ACCOUNT, 1).await, CreditError::NotRecorded);

    oversized.units = CostUnits(40);
    assert_eq!(store.ingest(&[oversized], t(2)).await.unwrap().accepted, 1);
    assert_eq!(refused(NOBODY, 1).await, CreditError::UnknownAccount);
    assert_eq!(refused(OTHER, 1).await, CreditError::OtherAccount);
    assert!(credit(&store, 1, 3).await.applied);
    // A credited event is still another account's to nobody else.
    assert_eq!(refused(OTHER, 1).await, CreditError::OtherAccount);
}

/// Concurrent first calls apply exactly one credit, and every caller is told
/// the same record.
#[tokio::test]
async fn concurrent_credits_of_one_charge_apply_exactly_once() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    spend(&store, 1, 100, 1).await;
    let calls: Vec<_> = (0..8_i64)
        .map(|caller| {
            let store = Arc::clone(&store);
            tokio::spawn(async move { credit(&store, 1, 10 + caller).await })
        })
        .collect();
    let mut outcomes = Vec::new();
    for call in calls {
        outcomes.push(call.await.unwrap());
    }
    assert_eq!(outcomes.iter().filter(|o| o.applied).count(), 1);
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.credit == outcomes[0].credit)
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(100));
    assert_eq!(ledger.balance, CostUnits(100));
}

/// A lease that drew from both buckets: each credit returns the top-up share
/// first, bounded by the top-up spend its usage proves, and the allowance share
/// goes back to the current allowance. A later boundary shows which is which.
#[tokio::test]
async fn a_credit_returns_proven_top_up_spend_before_allowance() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    // 160 available: 60 allowance, 100 top-up, all in one lease.
    let lease = store
        .acquire(ACCOUNT, CostUnits(160), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    store
        .ingest(
            &[usage(&lease, 1, 90, JAN + 3), usage(&lease, 2, 20, JAN + 3)],
            t(JAN + 3),
        )
        .await
        .unwrap();
    // 110 used, 60 of it allowance, so 50 are proven top-up spend.
    assert_eq!(
        credit(&store, 1, JAN + 4).await.credit.amounts,
        amounts(50, 40, 0, 0)
    );
    assert_eq!(
        credit(&store, 2, JAN + 5).await.credit.amounts,
        amounts(0, 20, 0, 0)
    );
    // Later usage proves more top-up spend, and a later credit may use it.
    store
        .ingest(&[usage(&lease, 3, 30, JAN + 6)], t(JAN + 6))
        .await
        .unwrap();
    assert_eq!(
        credit(&store, 3, JAN + 7).await.credit.amounts,
        amounts(30, 0, 0, 0)
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(140));
    assert_eq!(ledger.balance, CostUnits(140));
    assert_eq!(ledger.active_lease_grants, CostUnits(160));

    // The boundary expires exactly the 60 returned to the allowance.
    let rolled = roll(&store, FEB).await.expect("the account is due");
    assert_eq!(rolled.expired, CostUnits(60));
    credited_ledger(&store).await;
}

/// An allowance share whose funding period has closed is restored as funding and
/// expired at once, as settlement would; the top-up share is spendable.
#[tokio::test]
async fn a_credit_after_its_period_closed_expires_the_allowance_share() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    spend(&store, 1, 160, JAN + 2).await;
    roll(&store, FEB).await;
    let before = credited_ledger(&store).await;
    assert_eq!(before.balance, CostUnits(60), "February's allowance");

    assert_eq!(
        credit(&store, 1, FEB + 1).await.credit.amounts,
        amounts(100, 0, 60, 0)
    );
    let after = credited_ledger(&store).await;
    assert_eq!(
        after,
        Conservation {
            restored: CostUnits(160),
            balance: CostUnits(160),
            expired: CostUnits(60),
            ..before
        }
    );
    // The restored top-up outlives the next boundary; February's allowance,
    // untouched by the credit, expires alone.
    assert_eq!(roll(&store, MAR).await.expect("due").expired, CostUnits(60));
    assert_eq!(credited_ledger(&store).await.balance, CostUnits(160));
}

/// A credit while the lease is still active returns units to the account at
/// once, and the later release still returns only what the lease never spent.
#[tokio::test]
async fn a_credit_on_an_active_lease_never_returns_units_twice() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 40, 1)], t(1))
        .await
        .unwrap();
    assert!(credit(&store, 1, 2).await.applied);
    let active = credited_ledger(&store).await;
    assert_eq!(active.balance, CostUnits(40));
    assert_eq!(active.active_lease_grants, CostUnits(100));
    // The credited units are still the lease's recorded usage.
    assert_eq!(
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(61), t(3))
            .await,
        Err(AllocateError::InvalidRelease)
    );
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(60), t(3))
        .await
        .unwrap();
    let settled = credited_ledger(&store).await;
    assert_eq!(settled.balance, CostUnits(100));
    assert_eq!(settled.settled_usage, CostUnits(40));
    assert_eq!(settled.restored, CostUnits(40));
}

/// A reclaimed lease's forfeit stays lost; a straggler billed against it can be
/// credited like any other charge.
#[tokio::test]
async fn a_straggler_after_reclaim_can_be_credited() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.reclaim_expired(t(120)).await.unwrap().len(), 1);
    store
        .ingest(&[usage(&lease, 1, 30, 1)], t(121))
        .await
        .unwrap();
    assert!(credit(&store, 1, 122).await.applied);
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.settlement_loss, CostUnits(70));
    assert_eq!(ledger.settled_usage, CostUnits(30));
    assert_eq!(ledger.balance, CostUnits(30));
}

/// Overage was never funded, so a credit forgives it: nothing becomes
/// spendable and no term of the equation moves.
#[tokio::test]
async fn crediting_overage_forgives_it_and_grants_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    store
        .ingest(
            &[
                overage_usage(ACCOUNT, 1, 40, 1),
                overage_usage(ACCOUNT, 2, 7, 1),
            ],
            t(1),
        )
        .await
        .unwrap();
    let before = credited_ledger(&store).await;
    let receipt = AdminStore::credit_usage(&*store, ACCOUNT, RequestId(1), &note("ops", "r"), t(2))
        .await
        .unwrap();
    assert_eq!(receipt.outcome.credit.amounts, amounts(0, 0, 0, 40));
    assert_eq!(
        receipt.after,
        AdminState::Credits {
            restored: CostUnits::ZERO,
            overage_forgiven: CostUnits(40),
        }
    );
    assert!(!credit(&store, 1, 3).await.applied);
    assert_eq!(credited_ledger(&store).await, before);
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.overage_forgiven, CostUnits(40));
    assert_eq!(
        AdminStore::recorded_charge(&*store, ACCOUNT, RequestId(1))
            .await
            .unwrap()
            .lease_id,
        None
    );
    assert!(credit(&store, 2, 4).await.applied);
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .overage_forgiven,
        CostUnits(47)
    );
}

/// A credit is funding, and like a deposit it does not ask the account's
/// status; the account stays as it was and can spend nothing until it is
/// active.
#[tokio::test]
async fn a_suspended_or_closed_account_can_be_credited() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    spend(&store, 1, 60, 1).await;
    spend(&store, 2, 40, 1).await;
    for (request, status) in [(1, AccountStatus::Suspended), (2, AccountStatus::Closed)] {
        AdminStore::set_account_status(&*store, ACCOUNT, status)
            .await
            .unwrap();
        assert!(credit(&store, request, 2).await.applied);
        assert_eq!(
            store.acquire(ACCOUNT, CostUnits(1), TTL, t(3)).await,
            Err(AllocateError::AccountInactive)
        );
    }
    assert_eq!(credited_ledger(&store).await.balance, CostUnits(100));
}

/// A charge of zero units is a charge: it is credited once and moves nothing.
#[tokio::test]
async fn a_zero_unit_charge_is_credited_once() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store.ingest(&[usage(&lease, 1, 0, 1)], t(1)).await.unwrap();
    let before = credited_ledger(&store).await;
    assert!(credit(&store, 1, 2).await.applied);
    assert!(!credit(&store, 1, 3).await.applied);
    assert_eq!(credited_ledger(&store).await, before);
}

/// What an instance is told moves forward on a credit, including one that makes
/// nothing spendable, so it replaces the observation held before.
#[tokio::test]
async fn a_credit_supersedes_the_budget_observed_before_it() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let principal = publish_budget_reader(&store).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    spend(&store, 1, 40, JAN + 2).await;
    roll(&store, FEB).await;
    let before = read_budget(&store, principal).await;
    // Entirely a closed period's allowance: expired at once.
    assert_eq!(
        credit(&store, 1, FEB + 1).await.credit.amounts,
        amounts(0, 0, 40, 0)
    );
    let after = read_budget(&store, principal).await;
    assert_eq!(after.balance, before.balance);
    assert!(after.supersedes(before), "{before:?} then {after:?}");
    assert!(!before.supersedes(after), "{before:?} then {after:?}");
}

/// Credits against release, reclaim, rollover, consolidation and ingest on the
/// same account, at once: the ledger balances at the end, each charge is
/// credited exactly once, and every unit of every charge is accounted for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credits_racing_settlement_and_rollover_conserve() {
    let store = store_with_balance(full_grant_policy(), 1_000).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(300)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    let mut leases = Vec::new();
    for round in 0..6_u128 {
        let lease = store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(JAN + 2))
            .await
            .unwrap()
            .grant;
        store
            .ingest(&[usage(&lease, round * 10, 30, JAN + 3)], t(JAN + 3))
            .await
            .unwrap();
        leases.push(lease);
    }
    let mut work = tokio::task::JoinSet::new();
    for (round, lease) in leases.into_iter().enumerate() {
        let round = round as u128;
        for _ in 0..2 {
            let store = Arc::clone(&store);
            work.spawn(async move {
                credit(&store, round * 10, FEB + 1).await;
            });
        }
        let store = Arc::clone(&store);
        work.spawn(async move {
            // Even rounds settle; odd ones are left for the sweep, and one of
            // each takes more usage first.
            store
                .ingest(&[usage(&lease, round * 10 + 1, 20, FEB)], t(JAN + 4))
                .await
                .unwrap();
            credit(&store, round * 10 + 1, FEB + 2).await;
            match round % 3 {
                0 => store
                    .release(
                        lease.lease_id,
                        lease.fencing_token,
                        CostUnits(50),
                        t(JAN + 5),
                    )
                    .await
                    .or_else(settled_first)
                    .unwrap(),
                1 => {
                    let exchanged = store
                        .consolidate(
                            lease.lease_id,
                            lease.fencing_token,
                            CostUnits(50),
                            CostUnits(40),
                            CostUnits::ZERO,
                            TTL,
                            t(JAN + 5),
                        )
                        .await;
                    if let Err(error) = exchanged {
                        settled_first(error).unwrap();
                    }
                }
                _ => {}
            }
        });
    }
    let sweeper = Arc::clone(&store);
    work.spawn(async move {
        roll(&sweeper, FEB).await;
        sweeper.reclaim_expired(t(JAN + 200)).await.unwrap();
    });
    while let Some(done) = work.join_next().await {
        done.unwrap();
        credited_ledger(&store).await;
    }
    let ledger = credited_ledger(&store).await;
    // Twelve charges: six of 30 and six of 20, each credited once.
    assert_eq!(ledger.restored, CostUnits(300));
}

/// A release that lost its lease to the expiry sweep is not a failure of the
/// race above.
fn settled_first(error: AllocateError) -> Result<(), AllocateError> {
    match error {
        AllocateError::LeaseNotActive => Ok(()),
        other => Err(other),
    }
}

/// `MemoryStore` stores the whole unit domain, so restored units can meet the
/// funding ceiling: the credit is refused, nothing moves, and the charge stays
/// uncredited.
#[tokio::test]
async fn a_credit_past_the_funding_ceiling_is_refused_and_changes_nothing() {
    let store = store_with_balance(full_grant_policy(), u64::MAX - 5).await;
    spend(&store, 1, 10, 1).await;
    spend(&store, 2, 5, 1).await;
    let before = credited_ledger(&store).await;
    let refused =
        AdminStore::credit_usage(&*store, ACCOUNT, RequestId(1), &note("ops", "r"), t(2)).await;
    assert_eq!(refused.unwrap_err(), CreditError::FundingOverflow);
    assert_eq!(credited_ledger(&store).await, before);
    assert_eq!(
        AdminStore::recorded_charge(&*store, ACCOUNT, RequestId(1))
            .await
            .unwrap()
            .credit,
        None
    );
    // The charge that fits is credited, to the last unit.
    assert!(credit(&store, 2, 3).await.applied);
    assert_eq!(credited_ledger(&store).await.restored, CostUnits(5));
}

/// Account limits with `rate` units a second and `ceiling` requests in flight.
fn owned_limits(rate: u64, ceiling: u32) -> ResolvedLimits {
    ResolvedLimits::new(64)
        .with_weighted_rate(rate, 10_000)
        .with_concurrency(std::num::NonZeroU32::new(ceiling).unwrap(), None)
        .unwrap()
}

fn limited(generation: u64, limits: ResolvedLimits) -> PublishableSnapshot {
    let mut snapshot = account_snapshot(ACCOUNT, generation, AccountStatus::Active);
    snapshot.limits = limits;
    publishable(Arc::new(snapshot))
}

/// The limits, revision and generation the source answers for `principal`.
async fn stated(store: &impl SnapshotSource, principal: u128) -> (ResolvedLimits, u32, u64) {
    let SnapshotResolution::Present(live) = store.snapshot(Principal(principal)).await.unwrap()
    else {
        panic!("principal {principal} has a live snapshot");
    };
    (live.limits, live.limits_revision, live.generation.0)
}

/// The first publication for an account sets its limits. A later one may carry
/// them but not change them, however far its own generation has run
/// (INVARIANTS.md 47).
#[tokio::test]
async fn the_first_publication_sets_an_accounts_limits() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let first = owned_limits(10, 4);
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, first))
        .await
        .unwrap();
    assert_eq!(stated(&*store, 1).await, (first, 1, 1));

    // The principal's own batch cap and ceiling are its own.
    let own = ResolvedLimits::new(8)
        .with_weighted_rate(10, 10_000)
        .with_concurrency(
            std::num::NonZeroU32::new(4).unwrap(),
            std::num::NonZeroU32::new(2),
        )
        .unwrap();
    AdminStore::publish_snapshot(&*store, Principal(2), limited(1, own))
        .await
        .unwrap();
    assert_eq!(stated(&*store, 2).await, (own, 1, 1));

    let other = owned_limits(20, 4);
    assert_eq!(
        AdminStore::publish_snapshot(&*store, Principal(3), limited(900, other))
            .await
            .unwrap_err(),
        PublishSnapshotError::AccountLimitsMismatch {
            ledger: first.account_limits(),
            submitted: other.account_limits(),
        },
    );
    assert!(matches!(
        store.snapshot(Principal(3)).await.unwrap(),
        SnapshotResolution::Unknown
    ));
}

/// A change of limits reaches every live snapshot of the account in one step,
/// at the next revision and each principal's next generation. A tombstone stays
/// one, and repeating the change moves nothing (INVARIANTS.md 47).
#[tokio::test]
async fn changing_account_limits_republishes_every_live_snapshot() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let first = owned_limits(10, 4);
    for (principal, generation) in [(1, 1), (2, 7), (3, 40)] {
        AdminStore::publish_snapshot(&*store, Principal(principal), limited(generation, first))
            .await
            .unwrap();
    }
    AdminStore::remove_snapshot(&*store, Principal(3))
        .await
        .unwrap();
    let mut pushes = store.subscribe();

    let second = owned_limits(20, 2);
    let receipt = AdminStore::set_account_limits(&*store, ACCOUNT, second.account_limits())
        .await
        .unwrap();

    assert_eq!(receipt.outcome.republished, 2);
    assert_eq!(
        (receipt.before, receipt.after),
        (
            AdminState::AccountLimits {
                limits: Some(first.account_limits()),
                revision: 1,
                held: false,
            },
            AdminState::AccountLimits {
                limits: Some(second.account_limits()),
                revision: 2,
                held: true,
            },
        )
    );
    assert_eq!(stated(&*store, 1).await, (second, 2, 2));
    assert_eq!(stated(&*store, 2).await, (second, 2, 8));
    assert!(matches!(
        store.snapshot(Principal(3)).await.unwrap(),
        SnapshotResolution::Revoked { .. }
    ));
    for principal in [1, 2] {
        let push = pushes.try_recv().unwrap();
        assert_eq!(push.principal, Principal(principal));
        let SnapshotResolution::Present(pushed) = push.resolution else {
            panic!("a restamp pushes a snapshot");
        };
        assert_eq!((pushed.limits, pushed.limits_revision), (second, 2));
    }
    assert!(pushes.try_recv().is_err());

    let repeat = AdminStore::set_account_limits(&*store, ACCOUNT, second.account_limits())
        .await
        .unwrap();
    assert_eq!(repeat.outcome.republished, 0);
    assert_eq!(repeat.before, repeat.after);
    assert_eq!(stated(&*store, 2).await, (second, 2, 8));
    // The old limits are now the ones refused, and a publication carrying the
    // new ones takes the account's revision.
    assert!(matches!(
        AdminStore::publish_snapshot(&*store, Principal(1), limited(50, first)).await,
        Err(PublishSnapshotError::AccountLimitsMismatch { .. })
    ));
    AdminStore::publish_snapshot(&*store, Principal(1), limited(50, second))
        .await
        .unwrap();
    assert_eq!(stated(&*store, 1).await, (second, 2, 50));
}

#[tokio::test]
async fn provisioned_limits_honour_provenance_and_operator_holds() {
    let store = store_with_balance(full_grant_policy(), 100).await;

    let account = AccountId(205);
    let scope = signup_scope();
    let first = owned_limits(10, 4);
    let second = owned_limits(20, 4).account_limits();
    let refused = owned_limits(10, 2).account_limits();
    assert_eq!(
        AdminStore::set_provisioned_account_limits(&*store, account, second, &scope)
            .await
            .unwrap_err(),
        SetLimitsError::UnknownAccount
    );
    assert_eq!(
        AdminStore::set_provisioned_account_limits(&*store, ACCOUNT, second, &scope)
            .await
            .unwrap_err(),
        SetLimitsError::NotProvisioned
    );
    AdminStore::create_provisioned_account(&*store, account, signup())
        .await
        .unwrap();
    AdminStore::activate_provisioned(&*store, account, &scope)
        .await
        .unwrap();
    let other = tollgate_store::ProvisionerScope::new(
        tollgate_store::ProvisionerIdentity::new("other").unwrap(),
        false,
    );
    assert_eq!(
        AdminStore::set_provisioned_account_limits(&*store, account, second, &other)
            .await
            .unwrap_err(),
        SetLimitsError::NotOwned
    );

    let narrow = first
        .with_concurrency(
            std::num::NonZeroU32::new(4).unwrap(),
            std::num::NonZeroU32::new(3),
        )
        .unwrap();
    for (principal, limits) in [(1, first), (2, narrow)] {
        let mut snapshot = account_snapshot(account, 1, AccountStatus::Active);
        snapshot.capacity_class = CapacityClass::BestEffort;
        snapshot.limits = limits;
        AdminStore::publish_snapshot(
            &*store,
            Principal(principal),
            publishable(Arc::new(snapshot)),
        )
        .await
        .unwrap();
    }
    let error = AdminStore::set_provisioned_account_limits(&*store, account, refused, &scope)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SetLimitsError::Unpublishable {
            principal: Principal(2),
            ..
        }
    ));
    assert_eq!(stated(&*store, 1).await, (first, 1, 1));
    assert_eq!(stated(&*store, 2).await, (narrow, 1, 1));

    let changed = AdminStore::set_provisioned_account_limits(&*store, account, second, &scope)
        .await
        .unwrap();
    let unheld = AdminState::AccountLimits {
        limits: Some(second),
        revision: 2,
        held: false,
    };
    assert_eq!(changed.outcome.republished, 2);
    assert_eq!(changed.after, unheld);

    let held = AdminState::AccountLimits {
        limits: Some(second),
        revision: 2,
        held: true,
    };
    let operator = AdminStore::set_account_limits(&*store, account, second)
        .await
        .unwrap();
    assert_eq!(operator.outcome.republished, 0);
    assert_eq!((operator.before, operator.after), (unheld, held));
    assert_eq!(stated(&*store, 1).await, (owned_limits(20, 4), 2, 2));
    assert!(
        AdminStore::account_view(&*store, account)
            .await
            .unwrap()
            .unwrap()
            .limits_held
    );

    assert_eq!(
        AdminStore::set_provisioned_account_limits(
            &*store,
            account,
            first.account_limits(),
            &scope
        )
        .await
        .unwrap_err(),
        SetLimitsError::OperatorHold
    );
    let repeat = AdminStore::set_provisioned_account_limits(&*store, account, second, &scope)
        .await
        .unwrap();
    assert_eq!(repeat.outcome.republished, 0);
    assert_eq!((repeat.before, repeat.after), (held, held));

    AdminStore::set_account_status(&*store, account, AccountStatus::Closed)
        .await
        .unwrap();
    assert_eq!(
        AdminStore::set_provisioned_account_limits(&*store, account, second, &scope)
            .await
            .unwrap_err(),
        SetLimitsError::AccountClosed
    );
}

fn digest_for(principal: u128, fill: u8) -> [u8; 32] {
    let mut digest = [fill; 32];
    digest[..16].copy_from_slice(&principal.to_be_bytes());
    digest
}

/// The account-wide limits are stamped into every live snapshot, so an
/// operator's credential policy holds them against a provisioner as well (#205,
/// INVARIANTS.md 41). A repeat of the stamped limits changes nothing and is
/// allowed.
#[tokio::test]
async fn an_operators_policy_holds_the_accounts_limits_against_a_provisioner() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let account = AccountId(206);
    let scope = signup_scope();
    AdminStore::create_provisioned_account(&*store, account, signup())
        .await
        .unwrap();
    AdminStore::activate_provisioned(&*store, account, &scope)
        .await
        .unwrap();
    let key = KeyId(2060);
    KeyDirectory::insert_key(
        &*store,
        KeyRecord {
            key_id: key,
            account_id: account,
            principal: Principal(2060),
            digest: digest_for(2060, 0x5a),
            not_after: None,
        },
    )
    .await
    .unwrap();
    let first = owned_limits(10, 4);
    let second = owned_limits(20, 4);
    let mut snapshot = account_snapshot(account, 1, AccountStatus::Active);
    snapshot.capacity_class = CapacityClass::BestEffort;
    snapshot.limits = first;
    snapshot.key_id = Some(key);
    store
        .publish_key_snapshot_next(account, key, publishable(Arc::new(snapshot)))
        .await
        .unwrap();
    let view = AdminStore::account_view(&*store, account)
        .await
        .unwrap()
        .unwrap();
    assert!(view.key_policy_held && !view.limits_held);

    assert_eq!(
        AdminStore::set_provisioned_account_limits(
            &*store,
            account,
            second.account_limits(),
            &scope
        )
        .await
        .unwrap_err(),
        SetLimitsError::OperatorHold
    );
    assert_eq!(stated(&*store, 2060).await, (first, 1, 1));
    let repeat = AdminStore::set_provisioned_account_limits(
        &*store,
        account,
        first.account_limits(),
        &scope,
    )
    .await
    .unwrap();
    assert_eq!(repeat.outcome.republished, 0);
    assert_eq!(repeat.before, repeat.after);
    // The operator can always move the limits, and that holds them too.
    AdminStore::set_account_limits(&*store, account, second.account_limits())
        .await
        .unwrap();
    assert_eq!(stated(&*store, 2060).await, (second, 2, 2));
}

/// A limits change restamps the account-wide limits into the live snapshots
/// and leaves each one's other policy as it was, which no single template
/// defines until the credential is rebound. Both halves are bounded: the
/// restamped limits are exactly the requested ones, and a bind of the matching
/// template restores one whole policy (#205, INVARIANTS.md 41).
#[tokio::test]
async fn a_limits_change_restamps_account_limits_only_and_a_rebind_restores_the_whole_policy() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let account = AccountId(207);
    let scope = signup_scope();
    AdminStore::create_provisioned_account(&*store, account, signup())
        .await
        .unwrap();
    AdminStore::activate_provisioned(&*store, account, &scope)
        .await
        .unwrap();
    let key = KeyId(2070);
    KeyDirectory::insert_key(
        &*store,
        KeyRecord {
            key_id: key,
            account_id: account,
            principal: Principal(2070),
            digest: digest_for(2070, 0x5b),
            not_after: None,
        },
    )
    .await
    .unwrap();
    let small = owned_limits(10, 4);
    let large = ResolvedLimits::new(500)
        .with_weighted_rate(20, 10_000)
        .with_concurrency(std::num::NonZeroU32::new(4).unwrap(), None)
        .unwrap();
    let bind = |limits: ResolvedLimits| {
        let mut snapshot = account_snapshot(account, 0, AccountStatus::Active);
        snapshot.capacity_class = CapacityClass::BestEffort;
        snapshot.limits = limits;
        snapshot.key_id = Some(key);
        publishable(Arc::new(snapshot))
    };
    store
        .publish_provisioned_key_snapshot(account, key, bind(small), &scope)
        .await
        .unwrap();
    AdminStore::set_provisioned_account_limits(&*store, account, large.account_limits(), &scope)
        .await
        .unwrap();
    let (mixed, revision, _) = stated(&*store, 2070).await;
    assert_eq!(mixed.account_limits(), large.account_limits());
    assert_eq!(mixed.max_items_per_request(), small.max_items_per_request());
    assert_eq!(revision, 2);

    store
        .publish_provisioned_key_snapshot(account, key, bind(large), &scope)
        .await
        .unwrap();
    assert_eq!(stated(&*store, 2070).await.0, large);
}

/// If one live snapshot cannot carry the new limits, none moves and neither
/// does the account (INVARIANTS.md 47).
#[tokio::test]
async fn limits_a_live_snapshot_cannot_carry_change_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let first = owned_limits(10, 4);
    let narrow = ResolvedLimits::new(8)
        .with_weighted_rate(10, 10_000)
        .with_concurrency(
            std::num::NonZeroU32::new(4).unwrap(),
            std::num::NonZeroU32::new(3),
        )
        .unwrap();
    for (principal, limits) in [(1, first), (2, narrow)] {
        AdminStore::publish_snapshot(&*store, Principal(principal), limited(1, limits))
            .await
            .unwrap();
    }

    // Principal 2 holds a ceiling of three, which an account ceiling of two
    // cannot contain.
    let refused =
        AdminStore::set_account_limits(&*store, ACCOUNT, owned_limits(10, 2).account_limits())
            .await
            .unwrap_err();
    assert!(
        matches!(
            refused,
            SetLimitsError::Unpublishable {
                principal: Principal(2),
                ..
            }
        ),
        "{refused:?}"
    );

    assert_eq!(stated(&*store, 1).await, (first, 1, 1));
    assert_eq!(stated(&*store, 2).await, (narrow, 1, 1));
    AdminStore::publish_snapshot(&*store, Principal(1), limited(2, first))
        .await
        .expect("the account still holds the first limits");
}

/// Limits belong to an account that exists and is not closed.
#[tokio::test]
async fn limits_are_refused_for_an_unknown_or_closed_account() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let limits = owned_limits(10, 4).account_limits();
    assert_eq!(
        AdminStore::set_account_limits(&*store, AccountId(999), limits)
            .await
            .unwrap_err(),
        SetLimitsError::UnknownAccount
    );
    // Set before any publication, they bind the first one.
    AdminStore::set_account_limits(&*store, ACCOUNT, limits)
        .await
        .unwrap();
    assert!(matches!(
        AdminStore::publish_snapshot(&*store, Principal(1), limited(1, owned_limits(11, 4))).await,
        Err(PublishSnapshotError::AccountLimitsMismatch { .. })
    ));
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Closed)
        .await
        .unwrap();
    assert_eq!(
        AdminStore::set_account_limits(&*store, ACCOUNT, limits)
            .await
            .unwrap_err(),
        SetLimitsError::AccountClosed
    );
}

/// An enabled rate bucket refilling faster than governor can enforce is
/// refused when the limits are set, even with no snapshot to carry them, and
/// the ceiling itself is accepted (#197).
#[tokio::test]
async fn limits_faster_than_governor_enforces_are_refused() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let burst = u64::from(u32::MAX);
    let faster = ResolvedLimits::new(64)
        .with_weighted_rate(tollgate_core::MAX_RATE_PER_SECOND + 1, burst)
        .account_limits();
    assert_eq!(
        AdminStore::set_account_limits(&*store, ACCOUNT, faster)
            .await
            .unwrap_err(),
        SetLimitsError::Unenforceable(
            tollgate_core::SnapshotValidationError::WeightedRateOutsideGovernorDomain {
                units_per_second: tollgate_core::MAX_RATE_PER_SECOND + 1,
                burst_units: burst,
            }
        )
    );
    let requests = std::num::NonZeroU32::new(1_000_000_001).unwrap();
    let burst_requests = std::num::NonZeroU32::new(10).unwrap();
    let faster_requests = ResolvedLimits::new(64)
        .with_request_rate(requests, burst_requests)
        .account_limits();
    assert_eq!(
        AdminStore::set_account_limits(&*store, ACCOUNT, faster_requests)
            .await
            .unwrap_err(),
        SetLimitsError::Unenforceable(
            tollgate_core::SnapshotValidationError::RequestRateOutsideGovernorDomain {
                requests_per_second: requests,
                burst_requests,
            }
        )
    );
    let ceiling = ResolvedLimits::new(64)
        .with_weighted_rate(tollgate_core::MAX_RATE_PER_SECOND, burst)
        .account_limits();
    AdminStore::set_account_limits(&*store, ACCOUNT, ceiling)
        .await
        .expect("the ceiling itself is enforceable");
}

// ---------------------------------------------------------------------------
// Reported failures (#140, INVARIANTS.md 48). Mirrored by name.
// ---------------------------------------------------------------------------

fn failed(mut event: UsageEvent, code: u16) -> UsageEvent {
    event.failure = Some(FailureCode(code));
    event
}

async fn report(store: &MemoryStore, events: &[UsageEvent], at: i64) -> IngestReport {
    let reporter = Reporter::new("worker-7").unwrap();
    let outcome = UsageSink::ingest_from(store, &reporter, events, false, t(at))
        .await
        .expect("the batch is recorded");
    let mut batch = events.to_vec();
    outcome.settle(&mut batch).expect("nothing is deferred")
}

async fn charge(store: &MemoryStore, request: u128) -> RecordedCharge {
    AdminStore::recorded_charge(store, ACCOUNT, RequestId(request))
        .await
        .expect("the charge is recorded")
}

fn tally(credited: u64, credited_units: u64, declined: u64) -> ReportedFailures {
    ReportedFailures {
        credited,
        credited_units,
        declined,
    }
}

/// The charge is billed as reported and credited by the same ingest, on the
/// reporting instance's authority; an unmarked neighbour stands.
#[tokio::test]
async fn a_reported_failure_is_billed_and_credited_by_the_same_ingest() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let answer = report(
        &store,
        &[
            failed(usage(&lease, 1, 30, 1), 7),
            usage(&lease, 2, 20, 1),
            failed(overage_usage(ACCOUNT, 3, 5, 1), 8),
        ],
        2,
    )
    .await;
    assert_eq!(answer.accepted, 3);
    assert_eq!(answer.failures, tally(2, 35, 0));

    let marked = charge(&store, 1).await;
    assert_eq!(marked.units, CostUnits(30));
    assert_eq!(marked.failure, Some(FailureCode(7)));
    let credit = marked.credit.expect("credited as it was recorded");
    assert_eq!(credit.amounts, amounts(30, 0, 0, 0));
    assert_eq!(credit.authority, CreditAuthority::Instance);
    assert_eq!(credit.actor, "worker-7");
    assert_eq!(credit.reason, "reported failure code 7");
    assert_eq!(credit.credited_at, t(2));
    let unmarked = charge(&store, 2).await;
    assert_eq!((unmarked.failure, unmarked.credit), (None, None));
    assert_eq!(
        charge(&store, 3).await.credit.expect("forgiven").amounts,
        amounts(0, 0, 0, 5)
    );

    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(30));
    assert_eq!(ledger.balance, CostUnits(30));
    // The lease still returns only what it never spent.
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(50), t(3))
        .await
        .unwrap();
    let settled = credited_ledger(&store).await;
    assert_eq!(settled.balance, CostUnits(80));
    assert_eq!(settled.settled_usage, CostUnits(55), "usage stays gross");
    // An operator finds the charge already credited.
    assert!(!credit_again(&store, 1).await);
}

async fn credit_again(store: &MemoryStore, request: u128) -> bool {
    credit(store, request, 10).await.applied
}

/// The first record of a request stands, with what it declared: a replay can
/// neither add a failure nor withdraw one, within a batch or across batches.
#[tokio::test]
async fn a_replayed_charge_keeps_its_first_declaration() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let plain = usage(&lease, 1, 10, 1);
    let marked = usage(&lease, 2, 20, 1);
    let first = report(
        &store,
        &[plain, failed(marked, 1), failed(plain, 2), marked],
        2,
    )
    .await;
    assert_eq!((first.accepted, first.duplicate), (2, 2));
    assert_eq!(first.failures, tally(1, 20, 0));
    let before = credited_ledger(&store).await;

    let replay = report(&store, &[failed(plain, 3), failed(marked, 4), marked], 3).await;
    assert_eq!((replay.accepted, replay.duplicate), (0, 3));
    assert_eq!(replay.failures, tally(0, 0, 0));
    assert_eq!(credited_ledger(&store).await, before);
    let plain = charge(&store, 1).await;
    assert_eq!((plain.failure, plain.credit), (None, None));
    let marked = charge(&store, 2).await;
    assert_eq!(marked.failure, Some(FailureCode(1)));
    assert_eq!(marked.credit.unwrap().reason, "reported failure code 1");
}

/// A failure credits nothing the same ingest does not record: not a refused
/// event, and not a charge that was recorded without one.
#[tokio::test]
async fn a_report_credits_only_the_charges_it_records() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(50), TTL, t(0))
        .await
        .unwrap()
        .grant;
    report(&store, &[usage(&lease, 1, 10, 1)], 1).await;
    let before = credited_ledger(&store).await;
    let mut wrong_token = usage(&lease, 2, 10, 2);
    wrong_token.source = UsageSource::Leased {
        lease_id: lease.lease_id,
        fencing_token: FencingToken(lease.fencing_token.0 + 1),
    };
    let answer = report(
        &store,
        &[
            failed(usage(&lease, 1, 10, 1), 1),
            failed(wrong_token, 1),
            failed(usage(&lease, 3, 41, 2), 1),
            failed(overage_usage(AccountId(u128::MAX), 4, 5, 2), 1),
        ],
        2,
    )
    .await;
    assert_eq!((answer.duplicate, answer.rejected), (1, 3));
    assert_eq!(answer.failures, tally(0, 0, 0));
    assert_eq!(credited_ledger(&store).await, before);
    assert_eq!(charge(&store, 1).await.credit, None);
}

/// An expiry reclaim forfeited what the holder had not reported. A failure
/// reported afterwards is billed and recorded, returns nothing, and is still an
/// operator's to credit.
#[tokio::test]
async fn a_failure_on_a_reclaimed_lease_is_billed_and_left_to_an_operator() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.reclaim_expired(t(120)).await.unwrap().len(), 1);
    let answer = report(&store, &[failed(usage(&lease, 1, 30, 1), 9)], 121).await;
    assert_eq!(answer.accepted, 1);
    assert_eq!(answer.failures, tally(0, 0, 1));
    let recorded = charge(&store, 1).await;
    assert_eq!(
        (recorded.failure, recorded.credit),
        (Some(FailureCode(9)), None)
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.balance, CostUnits::ZERO);
    assert_eq!(ledger.settlement_loss, CostUnits(70));
    assert!(credit(&store, 1, 122).await.applied);
    assert_eq!(credited_ledger(&store).await.balance, CostUnits(30));
}

/// A release leaves usage still in flight to be recorded later. Its holder could
/// have returned those units, so a failure reported then is credited.
#[tokio::test]
async fn a_failure_reported_after_a_release_is_credited() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(60), t(1))
        .await
        .unwrap();
    let answer = report(&store, &[failed(usage(&lease, 1, 40, 1), 1)], 2).await;
    assert_eq!(answer.failures, tally(1, 40, 0));
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.balance, CostUnits(100));
    assert_eq!(ledger.settlement_loss, CostUnits::ZERO);
}

/// Several failures of one lease in one batch split it exactly as credits made
/// one at a time would: proven top-up spend first, and allowance of a closed
/// period expired.
#[tokio::test]
async fn failures_in_one_batch_split_their_lease_in_order() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(160), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;
    let answer = report(
        &store,
        &[
            failed(usage(&lease, 1, 70, JAN + 3), 1),
            usage(&lease, 2, 20, JAN + 3),
            failed(usage(&lease, 3, 50, JAN + 3), 1),
            failed(usage(&lease, 4, 20, JAN + 3), 1),
        ],
        FEB + 1,
    )
    .await;
    assert_eq!(answer.failures, tally(3, 140, 0));
    // All 160 units were spent, 100 of them proven to be top-up.
    assert_eq!(
        charge(&store, 1).await.credit.unwrap().amounts,
        amounts(70, 0, 0, 0)
    );
    assert_eq!(
        charge(&store, 3).await.credit.unwrap().amounts,
        amounts(30, 0, 20, 0)
    );
    assert_eq!(
        charge(&store, 4).await.credit.unwrap().amounts,
        amounts(0, 0, 20, 0)
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(140));
}

/// A direct ingest names no instance, and says so in the record.
#[tokio::test]
async fn a_direct_ingest_credits_an_unnamed_instance() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let event = failed(overage_usage(ACCOUNT, 1, 5, 1), 0);
    let answer = UsageSink::ingest(&*store, &[event], t(1)).await.unwrap();
    assert_eq!(answer.failures, tally(1, 5, 0));
    assert_eq!(
        charge(&store, 1).await.credit.unwrap().actor,
        "unnamed instance"
    );
    let deferring = failed(overage_usage(ACCOUNT, 2, 5, 1), 0);
    UsageSink::ingest_deferring(&*store, &[deferring], t(1))
        .await
        .unwrap()
        .settle(&mut vec![deferring])
        .unwrap();
    assert!(charge(&store, 2).await.credit.is_some());
}

/// A reported failure returns the current period's allowance to the allowance,
/// and what it took from each bucket stays on the lease: a later report, and a
/// later operator credit, split only what remains.
#[tokio::test]
async fn a_reported_failure_returns_current_allowance_and_the_lease_remembers_it() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(160), TTL, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    // 140 used, so 80 are proven to be top-up.
    report(
        &store,
        &[
            failed(usage(&lease, 1, 100, JAN + 3), 1),
            usage(&lease, 2, 40, JAN + 3),
        ],
        JAN + 4,
    )
    .await;
    assert_eq!(
        charge(&store, 1).await.credit.unwrap().amounts,
        amounts(80, 20, 0, 0)
    );
    report(&store, &[failed(usage(&lease, 3, 10, JAN + 5), 1)], JAN + 5).await;
    assert_eq!(
        charge(&store, 3).await.credit.unwrap().amounts,
        amounts(10, 0, 0, 0)
    );
    // Every proven top-up unit has been returned.
    assert_eq!(
        credit(&store, 2, JAN + 6).await.credit.amounts,
        amounts(0, 40, 0, 0)
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(150));
}

// ---------------------------------------------------------------------------
// Restoring forfeited lease units (#141, INVARIANTS.md 49). Mirrored by name.
// ---------------------------------------------------------------------------

fn restore_limit(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

async fn restore_lease(
    store: &MemoryStore,
    lease: LeaseId,
    at: i64,
) -> Result<AdminReceipt<RestoreOutcome>, RestoreError> {
    AdminStore::restore_forfeited(
        store,
        ACCOUNT,
        ForfeitScope::Lease(lease),
        &note("ops", "the holder died"),
        restore_limit(10),
        t(at),
    )
    .await
}

async fn restore_expired_before(
    store: &MemoryStore,
    cutoff: i64,
    limit: usize,
    at: i64,
) -> AdminReceipt<RestoreOutcome> {
    AdminStore::restore_forfeited(
        store,
        ACCOUNT,
        ForfeitScope::ExpiredBefore(t(cutoff)),
        &note("ops", "the holder died"),
        restore_limit(limit),
        t(at),
    )
    .await
    .expect("the sweep is accepted")
}

fn forfeited_loss(units: u64) -> AdminState {
    AdminState::Forfeit {
        settlement_loss: CostUnits(units),
    }
}

fn restored_amounts(topup: u64, allowance: u64, expired: u64) -> RestoredAmounts {
    RestoredAmounts {
        to_topup: CostUnits(topup),
        to_allowance: CostUnits(allowance),
        expired: CostUnits(expired),
    }
}

/// The units a dead holder never reported come back once, from the loss, and
/// the lease has no capacity left: usage that arrives afterwards is refused,
/// never billed, so no unit is both returned and billed.
#[tokio::test]
async fn a_forfeited_lease_is_restored_once_and_late_usage_is_refused() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 30, 1)], t(1))
        .await
        .unwrap();
    assert_eq!(store.reclaim_expired(t(400)).await.unwrap().len(), 1);
    // Usage that outlived the holder's outage is billed against the forfeit.
    store
        .ingest(&[usage(&lease, 2, 20, 2)], t(401))
        .await
        .unwrap();
    let before = credited_ledger(&store).await;
    assert_eq!(
        (before.settlement_loss, before.balance),
        (CostUnits(50), CostUnits::ZERO)
    );

    let receipt = restore_lease(&store, lease.lease_id, 402).await.unwrap();
    assert_eq!(
        (receipt.before, receipt.after),
        (forfeited_loss(50), forfeited_loss(0))
    );
    let [restored] = receipt.outcome.leases.as_slice() else {
        panic!("one lease: {:?}", receipt.outcome);
    };
    assert!(restored.applied && !receipt.outcome.more);
    assert_eq!(restored.restoration.lease_id, lease.lease_id);
    assert_eq!(restored.restoration.account_id, ACCOUNT);
    assert_eq!(restored.restoration.units, CostUnits(50));
    assert_eq!(restored.restoration.amounts, restored_amounts(50, 0, 0));
    assert_eq!(restored.restoration.actor, "ops");
    assert_eq!(restored.restoration.reason, "the holder died");
    assert_eq!(restored.restoration.restored_at, t(402));
    let after = credited_ledger(&store).await;
    assert_eq!(
        after,
        Conservation {
            settlement_loss: CostUnits::ZERO,
            balance: CostUnits(50),
            ..before
        }
    );
    assert_eq!(after.settled_usage, CostUnits(50), "usage stays billed");

    // Late usage finds no capacity.
    let late = store
        .ingest(&[usage(&lease, 3, 1, 3)], t(403))
        .await
        .unwrap();
    assert_eq!((late.accepted, late.rejected), (0, 1));
    assert_eq!(credited_ledger(&store).await, after);

    // A repeat reports the original and moves nothing.
    let again = AdminStore::restore_forfeited(
        &*store,
        ACCOUNT,
        ForfeitScope::Lease(lease.lease_id),
        &note("someone", "again"),
        restore_limit(10),
        t(500),
    )
    .await
    .unwrap();
    assert_eq!(
        (again.before, again.after),
        (forfeited_loss(0), forfeited_loss(0))
    );
    let [repeat] = again.outcome.leases.as_slice() else {
        panic!("one lease");
    };
    assert!(!repeat.applied);
    assert_eq!(repeat.restoration, restored.restoration);
    assert_eq!(credited_ledger(&store).await, after);
    // The restored units are spendable.
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(50), TTL, t(501))
            .await
            .unwrap()
            .grant
            .units,
        CostUnits(50)
    );
}

/// Only a lease an expiry reclaim settled, with something left, is restorable.
#[tokio::test]
async fn a_restore_names_only_reclaimed_leases_with_something_left() {
    let store = store_with_balance(full_grant_policy(), 400).await;
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: AccountId(2),
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    let active = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let released = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .release(
            released.lease_id,
            released.fencing_token,
            CostUnits(10),
            t(1),
        )
        .await
        .unwrap();
    let spent = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&spent, 1, 100, 1)], t(1))
        .await
        .unwrap();
    let other = store
        .acquire(AccountId(2), CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let ledger = credited_ledger(&store).await;

    let unknown_account = AdminStore::restore_forfeited(
        &*store,
        AccountId(99),
        ForfeitScope::Lease(active.lease_id),
        &note("ops", "r"),
        restore_limit(1),
        t(2),
    )
    .await;
    assert_eq!(unknown_account.unwrap_err(), RestoreError::UnknownAccount);
    assert_eq!(
        restore_lease(&store, LeaseId(u128::MAX), 2)
            .await
            .unwrap_err(),
        RestoreError::UnknownLease
    );
    assert_eq!(
        restore_lease(&store, other.lease_id, 2).await.unwrap_err(),
        RestoreError::OtherAccount
    );
    for lease in [&active, &released] {
        assert_eq!(
            restore_lease(&store, lease.lease_id, 2).await.unwrap_err(),
            RestoreError::NotReclaimed
        );
    }
    store.reclaim_expired(t(400)).await.unwrap();
    // The released lease's remainder is what its holder declared spent.
    assert_eq!(
        restore_lease(&store, released.lease_id, 401)
            .await
            .unwrap_err(),
        RestoreError::NotReclaimed
    );
    assert_eq!(
        restore_lease(&store, spent.lease_id, 401)
            .await
            .unwrap_err(),
        RestoreError::NothingForfeited
    );
    let after = credited_ledger(&store).await;
    // Reclaim forfeited the active lease's 100 and nothing of the spent one.
    assert_eq!(
        after.settlement_loss,
        CostUnits(ledger.settlement_loss.0 + 100)
    );
    assert_eq!(after.balance, ledger.balance);
}

/// The split is the one a release applies: top-up first, the allowance
/// returning while its period is current and expiring once it has closed.
#[tokio::test]
async fn a_restore_splits_a_lease_like_a_release() {
    for closed in [false, true] {
        let store = store_with_balance(full_grant_policy(), 100).await;
        AdminStore::set_budget_schedule(
            &*store,
            ACCOUNT,
            Some(monthly(60)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
        roll(&store, JAN + 1).await;
        let lease = store
            .acquire(ACCOUNT, CostUnits(160), TTL, t(JAN + 2))
            .await
            .unwrap()
            .grant;
        store
            .ingest(&[usage(&lease, 1, 30, JAN + 3)], t(JAN + 3))
            .await
            .unwrap();
        store.reclaim_expired(t(JAN + 500)).await.unwrap();
        if closed {
            roll(&store, FEB).await;
        }
        let before = credited_ledger(&store).await;
        let receipt = restore_lease(&store, lease.lease_id, JAN + 600)
            .await
            .unwrap();
        let [restored] = receipt.outcome.leases.as_slice() else {
            panic!("one lease");
        };
        // 130 are forfeited: 100 of top-up and 30 of allowance.
        let expected = if closed {
            restored_amounts(100, 0, 30)
        } else {
            restored_amounts(100, 30, 0)
        };
        assert_eq!(restored.restoration.amounts, expected, "closed: {closed}");
        let after = credited_ledger(&store).await;
        assert_eq!(after.settlement_loss, CostUnits::ZERO);
        assert_eq!(
            after.expired,
            CostUnits(before.expired.0 + expected.expired.0)
        );
        assert_eq!(
            after.balance,
            CostUnits(before.balance.0 + expected.to_topup.0 + expected.to_allowance.0)
        );
        assert_eq!(
            (after.deposited, after.overage_recorded, after.restored),
            (before.deposited, before.overage_recorded, before.restored),
            "no funding term moves"
        );
    }
}

/// A sweep takes the account's reclaimed leases that expired before its cutoff,
/// oldest first and within its limit, and skips what was restored.
#[tokio::test]
async fn a_sweep_restores_the_oldest_first_within_its_limit() {
    let store = store_with_balance(full_grant_policy(), 400).await;
    let mut leases = Vec::new();
    for (at, ttl) in [(0, 30), (0, 10), (0, 20), (0, 250), (0, 5)] {
        leases.push(
            store
                .acquire(
                    ACCOUNT,
                    CostUnits(50),
                    SignedDuration::from_secs(ttl),
                    t(at),
                )
                .await
                .unwrap()
                .grant,
        );
    }
    // The last lease's usage accounts for its whole grant, and it expires first.
    store
        .ingest(&[usage(&leases[4], 1, 50, 1)], t(1))
        .await
        .unwrap();
    store.reclaim_expired(t(1_000)).await.unwrap();

    // Three expired before 100; the limit takes the two oldest.
    let first = restore_expired_before(&store, 100, 2, 1_001).await;
    let ids: Vec<LeaseId> = first
        .outcome
        .leases
        .iter()
        .map(|lease| lease.restoration.lease_id)
        .collect();
    assert_eq!(ids, [leases[1].lease_id, leases[2].lease_id]);
    assert!(first.outcome.more);
    assert_eq!(
        (first.before, first.after),
        (forfeited_loss(200), forfeited_loss(100))
    );

    let second = restore_expired_before(&store, 100, 1, 1_002).await;
    let ids: Vec<LeaseId> = second
        .outcome
        .leases
        .iter()
        .map(|lease| lease.restoration.lease_id)
        .collect();
    assert_eq!(ids, [leases[0].lease_id]);
    assert!(!second.outcome.more);

    // Nothing left before the cutoff; the later lease is untouched.
    let third = restore_expired_before(&store, 250, 2, 1_003).await;
    assert!(third.outcome.leases.is_empty() && !third.outcome.more);
    assert_eq!(
        (third.before, third.after),
        (forfeited_loss(50), forfeited_loss(50))
    );
    let ledger = credited_ledger(&store).await;
    assert_eq!(
        (ledger.settlement_loss, ledger.balance),
        (CostUnits(50), CostUnits(300))
    );
    let rest = restore_expired_before(&store, 10_000, 5, 1_004).await;
    assert_eq!(rest.outcome.leases.len(), 1);
    assert_eq!(
        credited_ledger(&store).await.settlement_loss,
        CostUnits::ZERO
    );
}

/// The creator is written once and never changed (#187), which is what lets the
/// server check it with a read separate from the write it guards. Every write
/// to the account row leaves it as created.
#[tokio::test]
async fn an_accounts_creator_never_changes() {
    let store = store_with_balance(GrantPolicy::default(), 1_000).await;
    let provisioned = AccountId(187);
    AdminStore::create_provisioned_account(&*store, provisioned, signup())
        .await
        .unwrap();
    let creator = |view: Option<tollgate_store::AccountView>| view.unwrap().created_by;
    let read = || AdminStore::account_view(&*store, provisioned);
    assert_eq!(creator(read().await.unwrap()), Some(signup()));
    AdminStore::activate_provisioned(&*store, provisioned, &signup_scope())
        .await
        .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "activation");
    AdminStore::set_capacity_class(&*store, provisioned, CapacityClass::Assured)
        .await
        .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "class");
    AdminStore::set_budget_schedule(
        &*store,
        provisioned,
        Some(BudgetSchedule::monthly(CostUnits(5))),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "budget");
    AdminStore::deposit(&*store, provisioned, CostUnits(7))
        .await
        .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "deposit");
    AdminStore::roll_due_periods(&*store, t(1_800_000_000), NonZeroUsize::new(8).unwrap())
        .await
        .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "rollover");
    AdminStore::set_account_status(&*store, provisioned, AccountStatus::Closed)
        .await
        .unwrap();
    assert_eq!(creator(read().await.unwrap()), Some(signup()), "closure");
    assert_eq!(
        creator(AdminStore::account_view(&*store, ACCOUNT).await.unwrap()),
        None,
        "an operator's account never gains one"
    );
}

/// The provisioner identity the provenance scenarios create accounts as (#187).
fn signup() -> tollgate_store::ProvisionerIdentity {
    tollgate_store::ProvisionerIdentity::new("signup-service").unwrap()
}

// ---------------------------------------------------------------------------
// Billing-cycle periods (#186). `postgres_suite` mirrors each by name.
// ---------------------------------------------------------------------------

const DAY: i64 = 86_400;

fn billing(allowance: u64) -> BudgetSchedule {
    BudgetSchedule {
        allowance: CostUnits(allowance),
        period: tollgate_core::Period::BillingCycle,
        rollover: tollgate_core::Rollover::None,
    }
}

fn period_start(id: &str, ends_at: i64) -> BillingPeriodStart {
    BillingPeriodStart {
        period_id: BillingPeriodId::new(id).unwrap(),
        ends_at: t(ends_at),
        allowance_ceiling: None,
    }
}

async fn start_period(
    store: &MemoryStore,
    id: &str,
    now: i64,
    ends_at: i64,
) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
    store
        .start_billing_period(ACCOUNT, period_start(id, ends_at), t(now))
        .await
}

fn amended(receipt: &AdminReceipt<BillingPeriodOutcome>) -> (BillingPeriod, CostUnits) {
    match &receipt.outcome {
        BillingPeriodOutcome::Amended { period, deposited } => (period.clone(), *deposited),
        other => panic!("expected an amendment of the open cycle, got {other:?}"),
    }
}

fn started(receipt: &AdminReceipt<BillingPeriodOutcome>) -> (BillingPeriod, CostUnits) {
    match &receipt.outcome {
        BillingPeriodOutcome::Started { period, expired } => (period.clone(), *expired),
        other => panic!("expected a new period, got {other:?}"),
    }
}

/// A start is a boundary crossing on the caller's date: the unspent allowance
/// expires, a top-up survives, and the schedule's allowance is deposited in its
/// place, never beside it.
#[tokio::test]
async fn a_billing_period_start_replaces_the_allowance_and_keeps_top_ups() {
    let store = store_with_balance(full_grant_policy(), 70).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(70),
        "a schedule deposits nothing"
    );

    let first = start_period(&store, "in_1", JAN + 5 * DAY, FEB + 5 * DAY)
        .await
        .unwrap();
    let (period, expired) = started(&first);
    assert_eq!(period.started_at, t(JAN + 5 * DAY));
    assert_eq!(period.ends_at, t(FEB + 5 * DAY));
    assert_eq!(period.allowance, CostUnits(500));
    assert_eq!(expired, CostUnits::ZERO);
    assert_eq!(store.balance(ACCOUNT), CostUnits(570));
    assert_eq!(
        first.after,
        AdminState::Period {
            period_start: t(JAN + 5 * DAY),
            period_end: Some(t(FEB + 5 * DAY)),
            allowance: CostUnits(500),
            deposited: CostUnits(570),
            expired: CostUnits::ZERO,
        }
    );

    // The renewal, once the first cycle has ended.
    let second = start_period(&store, "in_2", FEB + 5 * DAY, MAR + 5 * DAY)
        .await
        .unwrap();
    assert_eq!(
        started(&second).1,
        CostUnits(500),
        "the unspent allowance expires"
    );
    assert_eq!(second.before, first.after, "receipts chain");
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(570),
        "replaced, not added"
    );
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.period_start, t(FEB + 5 * DAY));
    assert_eq!(view.billing_period_end, Some(t(MAR + 5 * DAY)));
    assert_conserved(&store);
}

/// The id is the idempotency key for the account's lifetime: a retried or
/// reordered event never funds the account twice, and the same id cannot be
/// reused for a different period.
#[tokio::test]
async fn a_repeated_billing_period_start_moves_nothing() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let first = start_period(&store, "in_1", JAN, FEB).await.unwrap();
    let (period, _) = started(&first);

    let repeat = start_period(&store, "in_1", JAN + DAY, FEB).await.unwrap();
    assert_eq!(
        repeat.outcome,
        BillingPeriodOutcome::AlreadyStarted {
            period: period.clone()
        }
    );
    assert_eq!(repeat.before, repeat.after, "a repeat is a no-op");
    assert_eq!(repeat.after, first.after);

    assert_eq!(
        start_period(&store, "in_1", JAN + DAY, FEB + DAY).await,
        Err(BillingPeriodError::Conflict {
            existing: period.clone()
        })
    );

    let extended = start_period(&store, "in_2", JAN + 2 * DAY, FEB + 2 * DAY)
        .await
        .unwrap();
    assert_eq!(
        amended(&extended).1,
        CostUnits::ZERO,
        "a start in the open cycle at its allowance only moves its end"
    );
    let stale = start_period(&store, "in_1", JAN + 3 * DAY, FEB)
        .await
        .unwrap();
    assert_eq!(
        stale.outcome,
        BillingPeriodOutcome::AlreadyStarted { period },
        "a superseded period is remembered, not restarted"
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        conservation.deposited,
        CostUnits(500),
        "one cycle funds its allowance once"
    );
    assert_conserved(&store);
}

/// Two replicas delivering the same event at once deposit once.
#[tokio::test]
async fn racing_starts_of_one_billing_period_deposit_once() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        start_period(&store, "in_1", JAN, FEB),
        start_period(&store, "in_1", JAN, FEB)
    );
    let outcomes = [a.unwrap().outcome, b.unwrap().outcome];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, BillingPeriodOutcome::Started { .. }))
            .count(),
        1,
        "{outcomes:?}"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(500)
    );
    assert_conserved(&store);
}

/// Only a billing-cycle account has caller-started periods. Refusals move
/// nothing.
#[tokio::test]
async fn a_billing_period_needs_a_billing_cycle_account() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    assert_eq!(
        store
            .start_billing_period(AccountId(999), period_start("in_1", FEB), t(JAN))
            .await,
        Err(BillingPeriodError::UnknownAccount)
    );
    assert_eq!(
        start_period(&store, "in_1", JAN, FEB).await,
        Err(BillingPeriodError::NotBillingCycle),
        "no schedule"
    );
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert_eq!(
        start_period(&store, "in_1", JAN, FEB).await,
        Err(BillingPeriodError::NotBillingCycle),
        "a calendar schedule"
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert!(
        start_period(&store, "in_1", JAN, FEB).await.is_ok(),
        "a refused id is not remembered"
    );
    assert_conserved(&store);
}

/// A period ends after it starts and within the bound, so a subscription that
/// stops renewing stops funding the account within weeks.
#[tokio::test]
async fn a_billing_period_end_is_bounded() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let bound = MAX_BILLING_PERIOD.as_secs();
    for ends_at in [JAN, JAN - 1, JAN + bound + 1] {
        assert_eq!(
            start_period(&store, "in_1", JAN, ends_at).await,
            Err(BillingPeriodError::EndOutOfRange { started_at: t(JAN) }),
            "{ends_at}"
        );
    }
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    assert!(start_period(&store, "in_1", JAN, JAN + bound).await.is_ok());
    assert_conserved(&store);
}

/// The ceiling is compared with the schedule's allowance under the deposit's
/// own lock.
#[tokio::test]
async fn a_billing_period_above_the_callers_ceiling_is_refused() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let mut capped = period_start("in_1", FEB);
    capped.allowance_ceiling = Some(CostUnits(499));
    assert_eq!(
        store
            .start_billing_period(ACCOUNT, capped.clone(), t(JAN))
            .await,
        Err(BillingPeriodError::AboveCeiling {
            allowance: CostUnits(500),
            ceiling: CostUnits(499),
        })
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits::ZERO);
    capped.allowance_ceiling = Some(CostUnits(500));
    assert!(
        store
            .start_billing_period(ACCOUNT, capped, t(JAN))
            .await
            .is_ok()
    );
    assert_conserved(&store);
}

/// A period that ends with no successor expires its allowance and deposits
/// nothing: a lapsed subscription cannot keep paid units.
#[tokio::test]
async fn an_ended_billing_period_expires_and_deposits_nothing() {
    let store = store_with_balance(full_grant_policy(), 70).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    start_period(&store, "in_1", JAN + 5 * DAY, FEB + 5 * DAY)
        .await
        .unwrap();

    assert_eq!(roll(&store, FEB + 5 * DAY - 1).await, None, "not yet due");
    assert_eq!(
        roll(&store, FEB + 5 * DAY).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits::ZERO,
            expired: CostUnits(500),
        })
    );
    assert_eq!(
        roll(&store, MAR).await,
        None,
        "a closed period is not due again"
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(70), "the top-up survives");
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.period_start, t(FEB + 5 * DAY), "closed at its own end");
    assert_eq!(view.billing_period_end, None);

    start_period(&store, "in_2", MAR, MAR + 30 * DAY)
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(570),
        "a renewal funds it again"
    );
    assert_conserved(&store);
}

/// Drain then expire, as at a calendar boundary: a lease taken in the replaced
/// period keeps serving, and its unspent allowance expires when it settles.
#[tokio::test]
async fn a_lease_from_a_replaced_billing_period_expires_its_unspent_allowance() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    start_period(&store, "in_1", JAN, JAN + 28 * DAY)
        .await
        .unwrap();
    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(JAN + 28 * DAY - 30))
        .await
        .unwrap()
        .grant;
    start_period(&store, "in_2", JAN + 28 * DAY, FEB + 28 * DAY)
        .await
        .unwrap();
    store
        .ingest(
            &[usage(&lease, 1, 50, JAN + 28 * DAY + 5)],
            t(JAN + 28 * DAY + 5),
        )
        .await
        .unwrap();
    store
        .release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(150),
            t(JAN + 28 * DAY + 10),
        )
        .await
        .unwrap();

    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    let conservation = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        conservation.expired,
        CostUnits(450),
        "300 unspent at the start plus the lease's 150"
    );
    assert!(conservation.holds(), "{conservation:?}");
}

/// A period starts strictly after the one it replaces even when the caller's
/// clock is behind the ledger, so a lease from the old period always lapses.
#[tokio::test]
async fn a_billing_period_starts_after_the_one_it_replaces() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    start_period(&store, "in_1", JAN + DAY, FEB).await.unwrap();
    // The rollover closes the ended cycle at its end, which becomes the
    // ledger's period start; a renewal at that same instant still starts after
    // it.
    roll(&store, FEB).await;
    let behind = start_period(&store, "in_2", FEB, MAR + DAY).await.unwrap();
    assert_eq!(
        started(&behind).0.started_at,
        t(FEB).checked_add(SignedDuration::from_micros(1)).unwrap()
    );
    assert_conserved(&store);
}

/// Into a billing cycle: the calendar allowance stays until its month ends,
/// unless a billing period starts first.
#[tokio::test]
async fn entering_a_billing_cycle_keeps_the_calendar_allowance_until_its_period_ends() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(monthly(100)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    roll(&store, JAN + 1).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT), CostUnits(100), "nothing moves");
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.billing_period_end, Some(t(FEB)));
    assert_eq!(
        roll(&store, FEB).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits::ZERO,
            expired: CostUnits(100),
        })
    );
    assert_conserved(&store);
}

/// Leaving a billing cycle expires its allowance at once and deposits nothing;
/// a calendar schedule is funded by the rollover, once, at its next crossing.
#[tokio::test]
async fn leaving_a_billing_cycle_expires_its_allowance_at_once() {
    let store = store_with_balance(full_grant_policy(), 70).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN + 5 * DAY, FEB + 5 * DAY)
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(JAN + 6 * DAY))
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(70),
        "only the top-up remains"
    );
    assert_eq!(store.conservation(ACCOUNT).unwrap().expired, CostUnits(500));
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.billing_period_end, None);
    assert!(
        view.period_start > t(JAN + 5 * DAY),
        "a lease of the paid period lapses"
    );
    assert_eq!(
        roll(&store, JAN + 6 * DAY).await,
        None,
        "January is not crossed again"
    );
    assert_eq!(
        roll(&store, FEB).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(100),
            expired: CostUnits::ZERO,
        })
    );
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(FEB + DAY))
        .await
        .unwrap();
    start_period(&store, "in_2", FEB + 5 * DAY, MAR + 5 * DAY)
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, None, t(FEB + 6 * DAY))
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits(70),
        "only the top-up remains"
    );
    assert_conserved(&store);
}

/// Periods are ordered by their end: a late event for an earlier cycle is
/// refused and moves nothing, while a mid-cycle change that keeps the end (an
/// upgrade on the same renewal date) or extends it starts.
#[tokio::test]
async fn an_earlier_billing_period_never_replaces_a_later_one() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    store
        .set_budget_schedule(ACCOUNT, Some(billing(500)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    start_period(&store, "in_dec", JAN, FEB).await.unwrap();
    let before = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        start_period(&store, "in_nov", JAN + DAY, FEB - DAY).await,
        Err(BillingPeriodError::Superseded { open_until: t(FEB) })
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap(),
        before,
        "nothing moved"
    );
    assert_eq!(
        store
            .account_view(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .billing_period_end,
        Some(t(FEB))
    );

    store
        .set_budget_schedule(ACCOUNT, Some(billing(900)), jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let upgrade = start_period(&store, "in_upgrade", JAN + 2 * DAY, FEB)
        .await
        .unwrap();
    assert_eq!(
        amended(&upgrade),
        (
            BillingPeriod {
                period_id: BillingPeriodId::new("in_upgrade").unwrap(),
                started_at: t(JAN),
                ends_at: t(FEB),
                allowance: CostUnits(900),
            },
            CostUnits(400)
        ),
        "an upgrade adds the increase and keeps the cycle"
    );
    let extended = start_period(&store, "in_jan", JAN + 3 * DAY, FEB + DAY)
        .await
        .unwrap();
    assert_eq!(amended(&extended).1, CostUnits::ZERO);
    assert_eq!(store.balance(ACCOUNT), CostUnits(900));
    assert_conserved(&store);
}

/// A calendar allowance carried into a billing cycle has an end but is not a
/// billing period, so it never holds off the first one, whatever its end
/// (#186).
#[tokio::test]
async fn a_carried_calendar_allowance_never_holds_off_the_first_billing_period() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(300)), t(JAN))
        .await
        .unwrap();
    assert!(
        roll(&store, JAN).await.is_some(),
        "the calendar month is funded"
    );
    let enter = AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN + DAY))
        .await
        .unwrap();
    assert!(
        matches!(enter.after, AdminState::BudgetPeriod { period_end: Some(end), .. } if end == t(FEB)),
        "entering records the carried allowance's end: {:?}",
        enter.after
    );
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .billing_period_end,
        Some(t(FEB)),
        "the carried allowance expires with its month"
    );
    let first = start_period(&store, "in_month", JAN + DAY, JAN + 29 * DAY)
        .await
        .expect("a period ending before the carried month's end still starts");
    assert_eq!(
        started(&first).1,
        CostUnits(300),
        "the carried allowance expires"
    );
    assert_eq!(store.balance(ACCOUNT), CostUnits(500));
    assert_eq!(
        start_period(&store, "in_stale", JAN + 2 * DAY, JAN + 28 * DAY).await,
        Err(BillingPeriodError::Superseded {
            open_until: t(JAN + 29 * DAY)
        }),
        "a started period does order the next"
    );
    assert_conserved(&store);
}

/// Leaving a cycle that began in an earlier month: the rollover funds the
/// calendar plan on its next pass, and only once that month, however the
/// account enters and leaves again; the receipt records the expiry (#186).
#[tokio::test]
async fn leaving_a_billing_cycle_waits_for_the_rollover_to_fund_a_calendar_plan() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN + 20 * DAY, FEB + 20 * DAY)
        .await
        .unwrap();
    let leave =
        AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(FEB + 5 * DAY))
            .await
            .unwrap();
    let ledger = |state: &AdminState| match state {
        AdminState::BudgetPeriod {
            period_start,
            period_end,
            allowance,
            deposited,
            expired,
            ..
        } => (*period_start, *period_end, *allowance, *deposited, *expired),
        other => panic!("expected the period in the receipt, got {other:?}"),
    };
    let (start, end, _, deposited, expired) = ledger(&leave.before);
    assert_eq!(start, t(JAN + 20 * DAY));
    assert_eq!(end, Some(t(FEB + 20 * DAY)), "the open cycle's end");
    assert_eq!(
        ledger(&leave.after),
        (
            t(JAN + 20 * DAY)
                .checked_add(SignedDuration::from_micros(1))
                .unwrap(),
            None,
            CostUnits::ZERO,
            deposited,
            CostUnits(expired.get() + 500)
        ),
        "the paid allowance expires and nothing is deposited"
    );
    assert_eq!(
        roll(&store, FEB + 6 * DAY).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(100),
            expired: CostUnits::ZERO,
        }),
        "the cycle began in January, so February is crossed at once"
    );
    assert_eq!(roll(&store, FEB + 7 * DAY).await, None);
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(FEB + 8 * DAY))
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(FEB + 9 * DAY))
        .await
        .unwrap();
    assert_eq!(
        roll(&store, FEB + 10 * DAY).await,
        None,
        "February is not funded twice"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(600)
    );
    assert!(roll(&store, MAR).await.is_some(), "March is");
    assert_conserved(&store);
}

/// A bounded rollover page takes calendar crossings first, oldest start first,
/// then billing-period closures, earliest end first, on both backends: a
/// billing account whose period started earlier still waits for the calendar
/// one (#186).
#[tokio::test]
async fn a_rollover_page_crosses_calendar_periods_before_closing_billing_periods() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    const CALENDAR: AccountId = AccountId(2);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: CALENDAR,
            initial_balance: CostUnits(0),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    AdminStore::set_budget_schedule(&*store, CALENDAR, Some(monthly(100)), t(JAN))
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN - 25 * DAY, JAN + 5 * DAY)
        .await
        .unwrap();
    let page = |now: i64| {
        let store = &store;
        async move {
            AdminStore::roll_due_periods(&**store, t(now), NonZeroUsize::new(1).unwrap())
                .await
                .unwrap()
                .rolled()
                .iter()
                .map(|rolled| rolled.account_id)
                .collect::<Vec<_>>()
        }
    };
    // The calendar account's period now starts at JAN, after the billing
    // account's, so ordering by start alone would close the billing one first.
    assert_eq!(page(JAN).await, vec![CALENDAR]);
    assert_eq!(page(JAN).await, Vec::<AccountId>::new());
    assert_eq!(
        page(FEB + DAY).await,
        vec![CALENDAR],
        "the calendar crossing comes first"
    );
    assert_eq!(
        page(FEB + DAY).await,
        vec![ACCOUNT],
        "then the ended billing period"
    );
    assert_conserved(&store);
}

/// A cycle funds at most its highest authorized allowance, however many starts
/// it receives (#186): new ids and later ends amend it, an upgrade that keeps
/// the billing date adds only the increase, a downgrade adds nothing, and an end past both the cycle's bound
/// and the bound from now is refused. Only once the cycle has ended does a
/// start fund a full allowance again.
#[tokio::test]
async fn a_billing_cycle_funds_at_most_its_highest_allowance() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    let deposited = |store| async move {
        let store: &MemoryStore = store;
        store.conservation(ACCOUNT).unwrap().deposited
    };
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN, FEB + 5 * DAY)
        .await
        .unwrap();
    for day in 1..=5 {
        let advanced = start_period(
            &store,
            &format!("in_more_{day}"),
            JAN + day * DAY,
            FEB + 5 * DAY + day,
        )
        .await
        .unwrap();
        assert_eq!(
            amended(&advanced).1,
            CostUnits::ZERO,
            "a later end refunds nothing"
        );
    }
    assert_eq!(deposited(&store).await, CostUnits(500));
    assert_eq!(
        start_period(&store, "in_far", JAN + 6 * DAY, JAN + 52 * DAY).await,
        Err(BillingPeriodError::EndOutOfRange {
            started_at: t(JAN + 6 * DAY)
        }),
        "an amendment past both the cycle's bound and now's"
    );
    assert_eq!(
        start_period(&store, "in_next", JAN + 6 * DAY, MAR + 5 * DAY + 5).await,
        Err(BillingPeriodError::CycleOpen {
            open_until: t(FEB + 5 * DAY + 5)
        }),
        "the next cycle waits for this one to end"
    );
    for (id, allowance, deposit) in [
        ("in_up", 900, 400),
        ("in_down", 300, 0),
        ("in_up_again", 900, 0),
    ] {
        AdminStore::set_budget_schedule(
            &*store,
            ACCOUNT,
            Some(billing(allowance)),
            t(JAN + 7 * DAY),
        )
        .await
        .unwrap();
        let change = start_period(&store, id, JAN + 7 * DAY, FEB + 5 * DAY + 5)
            .await
            .unwrap();
        assert_eq!(amended(&change).1, CostUnits(deposit), "{id}");
    }
    assert_eq!(
        deposited(&store).await,
        CostUnits(900),
        "the cycle's highest allowance"
    );
    let renewal = start_period(&store, "in_next", FEB + 6 * DAY, MAR + 6 * DAY)
        .await
        .unwrap();
    assert_eq!(started(&renewal).0.allowance, CostUnits(900));
    assert_eq!(
        deposited(&store).await,
        CostUnits(1_800),
        "a new cycle funds again"
    );
    assert_conserved(&store);
}

/// Cancelling to a free plan and resubscribing within the same cycle funds
/// only the increase over that cycle (#186). A month already funded keeps at
/// most its allowance of what was unspent on exit and deposits nothing.
#[tokio::test]
async fn resubscribing_within_a_cycle_funds_only_the_increase() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    let deposited = |store| async move {
        let store: &MemoryStore = store;
        store.conservation(ACCOUNT).unwrap().deposited
    };
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(JAN))
        .await
        .unwrap();
    assert!(
        roll(&store, JAN).await.is_some(),
        "the free month is funded"
    );
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN + 5 * DAY))
        .await
        .unwrap();
    start_period(&store, "in_standard", JAN + 5 * DAY, FEB + 5 * DAY)
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(JAN + 10 * DAY))
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits::ZERO,
        "the paid allowance expires and nothing is deposited"
    );
    assert_eq!(deposited(&store).await, CostUnits(600));

    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN + 12 * DAY))
        .await
        .unwrap();
    let again = start_period(&store, "in_standard_again", JAN + 12 * DAY, FEB + 12 * DAY)
        .await
        .unwrap();
    assert_eq!(
        amended(&again),
        (
            BillingPeriod {
                period_id: BillingPeriodId::new("in_standard_again").unwrap(),
                started_at: t(JAN + 5 * DAY),
                ends_at: t(FEB + 12 * DAY),
                allowance: CostUnits(500),
            },
            CostUnits::ZERO
        ),
        "the cycle is extended, not refunded"
    );
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(900)), t(JAN + 13 * DAY))
        .await
        .unwrap();
    let upgrade = start_period(&store, "in_pro", JAN + 13 * DAY, FEB + 12 * DAY)
        .await
        .unwrap();
    assert_eq!(amended(&upgrade).1, CostUnits(400));
    assert_eq!(deposited(&store).await, CostUnits(1_000));
    assert_eq!(store.balance(ACCOUNT), CostUnits(400));
    assert_conserved(&store);
}

/// A calendar month is funded once, however an account moves between no
/// schedule, a billing cycle and the calendar plan (#186).
#[tokio::test]
async fn a_calendar_month_is_funded_once_through_any_schedule_path() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(JAN))
        .await
        .unwrap();
    assert!(roll(&store, JAN).await.is_some(), "January is funded");
    for round in 0..3 {
        let at = JAN + (1 + 3 * round) * DAY;
        AdminStore::set_budget_schedule(&*store, ACCOUNT, None, t(at))
            .await
            .unwrap();
        AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(at + DAY))
            .await
            .unwrap();
        AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(at + 2 * DAY))
            .await
            .unwrap();
    }
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(100),
        "January once"
    );
    assert_eq!(roll(&store, JAN + 20 * DAY).await, None, "and never again");
    assert_conserved(&store);
}

/// Re-entering a cycle that is still open reports that cycle's end, the one
/// its starts are judged against (#186).
#[tokio::test]
async fn reentering_an_open_cycle_reports_its_end() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN + 5 * DAY, FEB + 5 * DAY)
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, None, t(JAN + 10 * DAY))
        .await
        .unwrap();
    let enter =
        AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN + 11 * DAY))
            .await
            .unwrap();
    assert!(
        matches!(enter.after, AdminState::BudgetPeriod { period_end: Some(end), .. } if end == t(FEB + 5 * DAY)),
        "{:?}",
        enter.after
    );
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .billing_period_end,
        Some(t(FEB + 5 * DAY))
    );
    assert_eq!(
        start_period(&store, "in_2", JAN + 12 * DAY, FEB + 4 * DAY).await,
        Err(BillingPeriodError::Superseded {
            open_until: t(FEB + 5 * DAY)
        })
    );
    assert_conserved(&store);
}

/// Cycle ends advance at least 28 days, so a caller cannot refill an account by
/// opening short cycles, and a renewal that arrives early is refused rather
/// than absorbed as an amendment (#186).
#[tokio::test]
async fn a_short_cycle_cannot_refill_the_allowance() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    // A first cycle may be short, such as a stub up to a renewal date.
    start_period(&store, "in_stub", JAN, JAN + DAY)
        .await
        .unwrap();
    // Its successor must end at least 27 days after it, however soon it starts.
    assert_eq!(
        start_period(&store, "in_refill", JAN + DAY, JAN + 28 * DAY - 1).await,
        Err(BillingPeriodError::EndOutOfRange {
            started_at: t(JAN + DAY)
        })
    );
    start_period(&store, "in_month", JAN + DAY, JAN + 29 * DAY)
        .await
        .unwrap();
    assert_eq!(
        start_period(&store, "in_renewal", JAN + 28 * DAY, JAN + 57 * DAY).await,
        Err(BillingPeriodError::CycleOpen {
            open_until: t(JAN + 29 * DAY)
        }),
        "an early renewal is refused, not absorbed"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(1_000),
        "two cycles, two allowances"
    );
    assert_conserved(&store);
}

/// A renewal is spaced from the previous cycle's end, not from when it is
/// processed, so a 28-day February period, or a renewal paid days late after
/// retries, still starts (#186).
#[tokio::test]
async fn a_renewal_processed_late_still_starts() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_jan", JAN, FEB).await.unwrap();
    let february = start_period(&store, "in_feb", FEB + 5, MAR).await.unwrap();
    assert_eq!(
        started(&february).0.ends_at,
        t(MAR),
        "28 days, processed late"
    );
    let late = start_period(&store, "in_mar", MAR + 3 * DAY, MAR + 31 * DAY)
        .await
        .unwrap();
    assert_eq!(
        started(&late).0.started_at,
        t(MAR + 3 * DAY),
        "paid three days late"
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(1_500)
    );
    assert_conserved(&store);
}

/// Leaving a cycle that began this month funds the calendar plan at the next
/// boundary, not again for this month (#186).
#[tokio::test]
async fn leaving_a_cycle_begun_this_month_funds_the_calendar_plan_next_month() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(JAN))
        .await
        .unwrap();
    assert!(roll(&store, JAN).await.is_some(), "January is funded");
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN + DAY))
        .await
        .unwrap();
    start_period(&store, "in_1", FEB + 2 * DAY, MAR + 2 * DAY)
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, None, t(FEB + 5 * DAY))
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(FEB + 6 * DAY))
        .await
        .unwrap();
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(monthly(100)), t(FEB + 7 * DAY))
        .await
        .unwrap();
    assert_eq!(
        store.balance(ACCOUNT),
        CostUnits::ZERO,
        "the paid allowance expired"
    );
    assert_eq!(
        roll(&store, FEB + 8 * DAY).await,
        None,
        "February began a paid cycle"
    );
    assert!(roll(&store, MAR).await.is_some(), "March is funded");
    assert_eq!(store.balance(ACCOUNT), CostUnits(100));
    assert_eq!(
        store.conservation(ACCOUNT).unwrap().deposited,
        CostUnits(700)
    );
    assert_conserved(&store);
}

/// A billing account's budget view, which instances admit against, reports
/// its cycle's end (#186).
#[tokio::test]
async fn a_billing_accounts_budget_view_reports_its_cycle_end() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN, FEB + 5 * DAY)
        .await
        .unwrap();
    let principal = Principal(0x186);
    AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap();
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    let budget = fetched.budget.unwrap();
    assert_eq!(budget.period_end, Some(t(FEB + 5 * DAY)));
    assert_eq!(budget.balance, CostUnits(500));
}

/// A start judged after the rollover closed its cycle, with a clock read
/// before the lock, is a late event: it moves nothing and never amends the
/// closed cycle (#186).
#[tokio::test]
async fn a_start_racing_the_close_of_its_cycle_is_refused() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN, FEB).await.unwrap();
    assert!(
        roll(&store, FEB).await.is_some(),
        "the rollover closes the cycle"
    );
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(900)), t(FEB - 1))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).unwrap();
    assert_eq!(
        start_period(&store, "in_upgrade", FEB - 1, FEB).await,
        Err(BillingPeriodError::Superseded { open_until: t(FEB) })
    );
    assert_eq!(
        store.conservation(ACCOUNT).unwrap(),
        before,
        "nothing moved"
    );
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .billing_period_end,
        None
    );
    assert_conserved(&store);
}

/// A rollover page reports its accounts oldest period start first, whatever
/// kinds of crossing it holds and in whatever order it selected them, on both
/// backends (#186).
#[tokio::test]
async fn a_rollover_page_reports_its_accounts_oldest_period_start_first() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    const LATER: AccountId = AccountId(2);
    const CALENDAR: AccountId = AccountId(3);
    for account in [LATER, CALENDAR] {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: account,
                initial_balance: CostUnits(0),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    for account in [ACCOUNT, LATER] {
        AdminStore::set_budget_schedule(&*store, account, Some(billing(500)), t(JAN))
            .await
            .unwrap();
    }
    AdminStore::set_budget_schedule(&*store, CALENDAR, Some(monthly(100)), t(JAN))
        .await
        .unwrap();
    // ACCOUNT began first and ends last; LATER began later and ends first.
    AdminStore::start_billing_period(
        &*store,
        ACCOUNT,
        period_start("in_a", JAN + 9 * DAY),
        t(JAN - 30 * DAY),
    )
    .await
    .unwrap();
    AdminStore::start_billing_period(
        &*store,
        LATER,
        period_start("in_b", JAN + 2 * DAY),
        t(JAN - 26 * DAY),
    )
    .await
    .unwrap();
    let rolled: Vec<AccountId> =
        AdminStore::roll_due_periods(&*store, t(JAN + 10 * DAY), NonZeroUsize::new(3).unwrap())
            .await
            .unwrap()
            .rolled()
            .iter()
            .map(|rolled| rolled.account_id)
            .collect();
    assert_eq!(rolled, vec![CALENDAR, ACCOUNT, LATER]);
    assert_conserved(&store);
}

/// Billing closes that end together are taken lowest account id first, on
/// both backends, so a bounded page selects the same accounts (#186).
#[tokio::test]
async fn billing_closes_ending_together_are_taken_lowest_account_first() {
    let store = store_with_balance(full_grant_policy(), 0).await;
    const SECOND: AccountId = AccountId(2);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: SECOND,
            initial_balance: CostUnits(0),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    // The higher id is started first, so neither insertion nor start order
    // agrees with the id order.
    for (account, id) in [(SECOND, "in_second"), (ACCOUNT, "in_first")] {
        AdminStore::set_budget_schedule(&*store, account, Some(billing(500)), t(JAN))
            .await
            .unwrap();
        AdminStore::start_billing_period(&*store, account, period_start(id, FEB), t(JAN))
            .await
            .unwrap();
    }
    let page = |now: i64| {
        let store = &store;
        async move {
            AdminStore::roll_due_periods(&**store, t(now), NonZeroUsize::new(1).unwrap())
                .await
                .unwrap()
                .rolled()
                .iter()
                .map(|rolled| rolled.account_id)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(page(FEB).await, vec![ACCOUNT]);
    assert_eq!(page(FEB).await, vec![SECOND]);
    assert_conserved(&store);
}

/// `signup-service`'s own accounts, no unattributed ones, granted both
/// classes, as a manifest listing `Assured` for it does (#186).
fn signup_scope() -> tollgate_store::ProvisionerScope {
    tollgate_store::ProvisionerScope::new(signup(), false)
        .granting_capacity_classes([CapacityClass::BestEffort, CapacityClass::Assured])
}

// Fleet-scoped limit shares (#208).

const SHARE_TTL: SignedDuration = SignedDuration::from_secs(10);

fn fleet_limits(rate: u32, burst: u32, ceiling: u32) -> ResolvedLimits {
    ResolvedLimits::new(64)
        .with_weighted_rate(u64::from(rate) * 10, 10_000)
        .with_request_rate(
            std::num::NonZeroU32::new(rate).unwrap(),
            std::num::NonZeroU32::new(burst).unwrap(),
        )
        .with_concurrency(std::num::NonZeroU32::new(ceiling).unwrap(), None)
        .unwrap()
        .with_limit_scope(LimitScope::Fleet)
}

/// One holder's side of the protocol: it enforces what it was last answered
/// and attests exactly that.
struct Holder {
    id: HolderId,
    enforcing: LimitShare,
    /// The number its last claim carried; each claim carries the next.
    sequence: u64,
}

impl Holder {
    fn new(id: u128) -> Self {
        Holder {
            id: HolderId(id),
            enforcing: LimitShare::ZERO,
            sequence: 0,
        }
    }

    async fn claim(
        &mut self,
        store: &impl ShareAllocator,
        concurrency: u64,
        now: Timestamp,
    ) -> ShareGrant {
        self.sequence += 1;
        let claim = ShareClaim {
            account: ACCOUNT,
            sequence: self.sequence,
            enforcing: self.enforcing,
            demand: ShareDemand {
                rates_256: None,
                requests: concurrency,
                weighted: concurrency,
                weighted_needed: 0,
                concurrency,
            },
        };
        let outcomes = ShareAllocator::claim_shares(store, self.id, &[claim], SHARE_TTL, now)
            .await
            .unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].account, ACCOUNT);
        let ShareAnswer::Granted(grant) = outcomes[0].answer else {
            panic!("a fleet-scoped account is granted a share");
        };
        self.enforcing = grant.share;
        grant
    }
}

/// Two instances serving one fleet-scoped account are each granted part of
/// its limits, the parts sum to the limits, and share moves between them only
/// once its holder has attested giving it up.
#[tokio::test]
async fn fleet_limits_are_divided_between_holders_and_sum_to_the_limit() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let now = t(0);
    let (mut first, mut second) = (Holder::new(1), Holder::new(2));

    let alone = first.claim(&*store, 1, now).await;
    assert_eq!(alone.share.concurrency, 10);
    assert_eq!(alone.share.requests, RateShare::of(50, 50, 150));
    assert_eq!(alone.limits_revision, 1);
    assert_eq!(alone.expires_at, now + SHARE_TTL);
    assert!(!alone.pending.any());

    // Everything is held: the newcomer is granted nothing and told to wait.
    let arrival = second.claim(&*store, 1, now).await;
    assert!(arrival.share.is_zero());
    assert!(arrival.pending.concurrency && arrival.pending.requests);

    // The first holder is told to shrink; until it attests, nothing moves.
    assert_eq!(first.claim(&*store, 1, now).await.share.concurrency, 5);
    assert!(second.claim(&*store, 1, now).await.share.is_zero());
    first.claim(&*store, 1, now).await;

    let settled = second.claim(&*store, 1, now).await;
    assert_eq!(settled.share.concurrency, 5);
    assert!(!settled.pending.any());
    assert_eq!(
        first.enforcing.concurrency + second.enforcing.concurrency,
        10
    );
    assert_eq!(
        first.enforcing.requests.rate() + second.enforcing.requests.rate(),
        50
    );
    assert_eq!(
        first.enforcing.requests.burst() + second.enforcing.requests.burst(),
        150
    );
}

/// Only a fleet-scoped account is divided. An account with instance-scoped
/// limits, with none, or that does not exist is answered `Unshared`, and one
/// batch answers every claim in order.
#[tokio::test]
async fn an_account_that_is_not_fleet_scoped_is_answered_unshared() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, owned_limits(10, 4)))
        .await
        .unwrap();
    let claim = |account| ShareClaim {
        account,
        sequence: 0,
        enforcing: LimitShare::ZERO,
        demand: ShareDemand {
            concurrency: 1,
            ..ShareDemand::default()
        },
    };
    let outcomes = ShareAllocator::claim_shares(
        &*store,
        HolderId(1),
        &[claim(ACCOUNT), claim(AccountId(404))],
        SHARE_TTL,
        t(0),
    )
    .await
    .unwrap();
    assert_eq!(
        outcomes,
        vec![
            ShareOutcome {
                account: ACCOUNT,
                answer: ShareAnswer::Unshared
            },
            ShareOutcome {
                account: AccountId(404),
                answer: ShareAnswer::Unshared
            },
        ]
    );

    // Scoping the account to the fleet makes the same claim a grant, and
    // scoping it back withdraws the division.
    AdminStore::set_account_limits(&*store, ACCOUNT, fleet_limits(50, 150, 10).account_limits())
        .await
        .unwrap();
    let mut holder = Holder::new(1);
    assert_eq!(holder.claim(&*store, 1, t(0)).await.share.concurrency, 10);
    AdminStore::set_account_limits(&*store, ACCOUNT, owned_limits(10, 4).account_limits())
        .await
        .unwrap();
    let outcomes =
        ShareAllocator::claim_shares(&*store, HolderId(1), &[claim(ACCOUNT)], SHARE_TTL, t(0))
            .await
            .unwrap();
    assert_eq!(outcomes[0].answer, ShareAnswer::Unshared);

    // That answer dropped what the holder held, so nothing of the old
    // division is reserved when the account is scoped to the fleet again:
    // another holder is granted the whole limit at once.
    AdminStore::set_account_limits(&*store, ACCOUNT, fleet_limits(50, 150, 10).account_limits())
        .await
        .unwrap();
    let whole = Holder::new(2).claim(&*store, 1, t(0)).await;
    assert_eq!(whole.share.concurrency, 10);
    assert!(!whole.pending.any());
}

/// A holder that stops claiming keeps its share reserved through the reclaim
/// grace. Once its grant lapses the survivor is told the rest is pending, and
/// once the grace runs out the survivor is granted it.
#[tokio::test]
async fn a_dead_holders_share_is_pending_at_lapse_and_granted_after_the_grace() {
    let policy = GrantPolicy {
        reclaim_grace: SignedDuration::from_secs(30),
        ..full_grant_policy()
    };
    let store = store_with_balance(policy, 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let (mut dead, mut survivor) = (Holder::new(1), Holder::new(2));
    for _ in 0..3 {
        dead.claim(&*store, 9, t(0)).await;
        survivor.claim(&*store, 1, t(0)).await;
    }
    assert_eq!(
        (dead.enforcing.concurrency, survivor.enforcing.concurrency),
        (9, 1)
    );

    // Still inside the dead holder's grant: it is taken at its word.
    let before = survivor.claim(&*store, 1, t(9)).await;
    assert_eq!(before.share.concurrency, 1);
    assert!(!before.pending.any());

    // Lapsed, inside the grace. A survivor that needs no more than it holds
    // waits for nothing.
    let content = survivor.claim(&*store, 1, t(10)).await;
    assert_eq!(content.share.concurrency, 1);
    assert!(!content.pending.any());
    // The dead holder's traffic reaches it: what it now needs is reserved,
    // and no longer deferred to.
    let lapsed = survivor.claim(&*store, 10, t(10)).await;
    assert_eq!(lapsed.share.concurrency, 1);
    assert!(lapsed.pending.concurrency && lapsed.pending.requests);

    // The grace has run out.
    let after = survivor.claim(&*store, 10, t(40)).await;
    assert_eq!(after.share.concurrency, 10);
    assert_eq!(after.share.requests, RateShare::of(50, 50, 150));
    assert!(!after.pending.any());
}

/// A holder that releases gives everything up at once, on every account.
#[tokio::test]
async fn released_shares_are_grantable_at_once() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let (mut leaving, mut staying) = (Holder::new(1), Holder::new(2));
    leaving.claim(&*store, 1, t(0)).await;
    assert!(staying.claim(&*store, 1, t(0)).await.share.is_zero());

    ShareAllocator::release_shares(&*store, leaving.id)
        .await
        .unwrap();
    let granted = staying.claim(&*store, 1, t(0)).await;
    assert_eq!(granted.share.concurrency, 10);
    assert!(!granted.pending.any());
    // Releasing nothing is not an error.
    ShareAllocator::release_shares(&*store, leaving.id)
        .await
        .unwrap();
}

/// A claim delayed past its sender's patience can arrive after the claim that
/// followed it. It attests what the holder enforced then; applied late it
/// would free share the holder has since been granted and is enforcing. It
/// changes nothing.
#[tokio::test]
async fn a_claim_overtaken_by_a_later_one_frees_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let (mut holder, mut leaving, mut arriving) = (Holder::new(1), Holder::new(2), Holder::new(3));
    for _ in 0..3 {
        holder.claim(&*store, 5, t(0)).await;
        leaving.claim(&*store, 5, t(0)).await;
    }
    assert_eq!(holder.enforcing.concurrency, 5);
    // The claim that will be delayed: the holder's next, enforcing five.
    holder.sequence += 1;
    let delayed = ShareClaim {
        account: ACCOUNT,
        sequence: holder.sequence,
        enforcing: holder.enforcing,
        demand: ShareDemand {
            rates_256: None,
            requests: 5,
            weighted: 5,
            weighted_needed: 0,
            concurrency: 5,
        },
    };
    // Meanwhile the other holder leaves, and the claim after the delayed one
    // is granted everything.
    ShareAllocator::release_shares(&*store, leaving.id)
        .await
        .unwrap();
    let grown = holder.claim(&*store, 10, t(2)).await;
    assert_eq!(grown.share.concurrency, 10);

    // The delayed claim arrives, after its successor and stamped later than
    // it: the allocator stamps arrival, and it is the number that orders
    // them. It is answered with what stands, and frees nothing of what the
    // holder now enforces.
    let outcomes = ShareAllocator::claim_shares(&*store, holder.id, &[delayed], SHARE_TTL, t(3))
        .await
        .unwrap();
    let ShareAnswer::Granted(standing) = outcomes[0].answer else {
        panic!("a fleet-scoped account is granted a share");
    };
    assert_eq!(standing.share, grown.share);
    assert_eq!(standing.expires_at, grown.expires_at);
    assert!(!standing.pending.any());
    let newcomer = arriving.claim(&*store, 5, t(2)).await;
    assert!(newcomer.share.is_zero(), "{newcomer:?}");

    // The claim on record delivered a second time is no different. It
    // attested five and was granted ten; settled again it would attest five
    // against the ten and free the rest.
    let again = ShareClaim {
        sequence: holder.sequence,
        demand: ShareDemand {
            rates_256: None,
            requests: 10,
            weighted: 10,
            weighted_needed: 0,
            concurrency: 10,
        },
        ..delayed
    };
    let outcomes = ShareAllocator::claim_shares(&*store, holder.id, &[again], SHARE_TTL, t(3))
        .await
        .unwrap();
    let ShareAnswer::Granted(standing) = outcomes[0].answer else {
        panic!("a fleet-scoped account is granted a share");
    };
    assert_eq!(standing.share, grown.share);
    assert!(arriving.claim(&*store, 5, t(2)).await.share.is_zero());

    // The holder's next claim is its latest, and is settled.
    holder.enforcing.concurrency = 4;
    let attested = holder.claim(&*store, 4, t(2)).await;
    assert_eq!(attested.share.concurrency, 4);
    assert!(!arriving.claim(&*store, 5, t(2)).await.share.is_zero());
}

/// A limit of one slot seats one holder. Another that wants the slot is
/// answered none and told it is waiting, for as long as the seated holder
/// wants it, so that it serves against the published limit and does not
/// refuse.
#[tokio::test]
async fn a_holder_with_no_seat_is_told_it_is_waiting() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 1)))
        .await
        .unwrap();
    let (mut seated, mut waiting) = (Holder::new(1), Holder::new(2));
    assert_eq!(seated.claim(&*store, 1, t(0)).await.share.concurrency, 1);
    let mut answer = waiting.claim(&*store, 1, t(0)).await;
    for _ in 0..4 {
        assert_eq!(answer.share.concurrency, 0);
        assert!(answer.pending.concurrency, "{answer:?}");
        assert_eq!(seated.claim(&*store, 1, t(0)).await.share.concurrency, 1);
        answer = waiting.claim(&*store, 1, t(0)).await;
    }
    // The rate divides: once it has settled it is not waiting for that.
    assert!(!answer.share.requests.is_zero(), "{answer:?}");
    assert!(!answer.pending.requests, "{answer:?}");
    assert!(answer.pending.concurrency, "{answer:?}");
    // Its claim delivered a second time changes nothing and says the same:
    // it is still waiting. Told otherwise it would enforce the nothing it
    // holds, and refuse.
    let again = ShareClaim {
        account: ACCOUNT,
        sequence: waiting.sequence,
        enforcing: waiting.enforcing,
        demand: ShareDemand {
            rates_256: None,
            requests: 1,
            weighted: 1,
            weighted_needed: 0,
            concurrency: 1,
        },
    };
    let outcomes = ShareAllocator::claim_shares(&*store, waiting.id, &[again], SHARE_TTL, t(0))
        .await
        .unwrap();
    let ShareAnswer::Granted(repeated) = outcomes[0].answer else {
        panic!("a fleet-scoped account is granted a share");
    };
    assert_eq!(repeated.share, answer.share);
    assert!(repeated.pending.concurrency, "{repeated:?}");
    assert!(!repeated.pending.requests, "{repeated:?}");
    // A number past what a backend can record is recorded as the highest it
    // can, on every backend alike, and is then the holder's last.
    waiting.sequence = u64::MAX - 1;
    let last = waiting.claim(&*store, 1, t(0)).await;
    assert!(last.pending.concurrency);
    waiting.sequence = tollgate_store::MAX_SEQUENCE - 1;
    let repeated = waiting.claim(&*store, 0, t(0)).await;
    assert!(
        repeated.pending.concurrency,
        "numbered as the record: not settled, so still as it stood"
    );
}

#[tokio::test]
async fn fractional_shares_survive_renewal_and_replay() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(5, 10, 10)))
        .await
        .unwrap();
    let mut shares = [LimitShare::ZERO; 2];
    for sequence in 1..=5 {
        for (index, ticks) in [128u64, 1152].into_iter().enumerate() {
            let holder = HolderId(index as u128 + 1);
            let claim = ShareClaim {
                account: ACCOUNT,
                sequence,
                enforcing: shares[index],
                demand: ShareDemand {
                    requests: ticks.div_ceil(256),
                    weighted: (ticks * 10).div_ceil(256),
                    rates_256: Some(tollgate_store::RateDemand {
                        requests: ticks,
                        weighted: ticks * 10 + 1,
                    }),
                    weighted_needed: 100,
                    concurrency: 0,
                },
            };
            let attempt = || {
                ShareAllocator::claim_shares(
                    &*store,
                    holder,
                    std::slice::from_ref(&claim),
                    SHARE_TTL,
                    t(0),
                )
            };
            let answer = attempt().await.unwrap();
            assert_eq!(attempt().await.unwrap(), answer);
            let ShareAnswer::Granted(grant) = answer[0].answer else {
                panic!("expected fleet grant")
            };
            shares[index] = grant.share;
            assert!(shares.iter().map(|s| s.requests.ticks()).sum::<u64>() <= 5 * 256);
            assert!(shares.iter().map(|s| s.weighted.ticks()).sum::<u64>() <= 50 * 256);
            if sequence >= 3 {
                assert!(!grant.pending.any());
                assert_eq!(grant.share.requests.ticks(), ticks);
                assert_eq!(
                    grant.share.weighted.ticks(),
                    if index == 0 { 1281 } else { 11519 }
                );
                assert!(grant.share.weighted.burst() >= 100);
            }
        }
    }
}

#[tokio::test]
async fn share_replay_preserves_the_shrink_and_the_settled_fair_part() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(10, 30, 10)))
        .await
        .unwrap();
    let (mut a, mut b) = (Holder::new(1), Holder::new(2));
    a.claim(&*store, 100, t(0)).await;
    b.claim(&*store, 100, t(0)).await;
    // First answer shrinks the share while the full ten remain reserved.
    for demand in [100, 100, 5] {
        let previous = a.enforcing;
        let answer = a.claim(&*store, demand, t(1)).await;
        assert_eq!(answer.share.requests.rate(), 5);
        assert!(!answer.pending.requests);
        let retry = ShareClaim {
            account: ACCOUNT,
            sequence: a.sequence,
            enforcing: previous,
            demand: ShareDemand {
                rates_256: None,
                requests: demand,
                weighted: demand,
                weighted_needed: 0,
                concurrency: demand,
            },
        };
        let replay = ShareAllocator::claim_shares(&*store, a.id, &[retry], SHARE_TTL, t(2))
            .await
            .unwrap();
        assert_eq!(replay[0].answer, ShareAnswer::Granted(answer));
        b.claim(&*store, 100, t(1)).await;
    }
}

#[tokio::test]
async fn share_revision_can_advance_while_work_remains_in_flight() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let limits = |rate| {
        ResolvedLimits::new(64)
            .with_weighted_rate(rate, 1000)
            .with_limit_scope(LimitScope::Fleet)
    };
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, limits(50)))
        .await
        .unwrap();
    let mut holder = Holder::new(1);
    holder.claim(&*store, 10, t(0)).await;
    AdminStore::set_account_limits(&*store, ACCOUNT, limits(20).account_limits())
        .await
        .unwrap();
    let stale = holder.claim(&*store, 10, t(1)).await;
    assert!(stale.share.is_zero());
    assert!(stale.pending.weighted);
    holder.enforcing.concurrency = 3;
    let fresh = holder.claim(&*store, 10, t(2)).await;
    assert_eq!(fresh.limits_revision, 2);
    assert_eq!(fresh.share.weighted.rate(), 20);
    assert!(!fresh.pending.any());
}

/// Changing an account's limits starts the division again: a holder gives up
/// the share cut from the old limits before it is granted any of the new.
#[tokio::test]
async fn a_limits_change_is_divided_again_from_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let mut holder = Holder::new(1);
    holder.claim(&*store, 1, t(0)).await;

    AdminStore::set_account_limits(&*store, ACCOUNT, fleet_limits(20, 60, 4).account_limits())
        .await
        .unwrap();
    let stale = holder.claim(&*store, 1, t(1)).await;
    assert_eq!(stale.limits_revision, 2);
    assert!(stale.share.is_zero());
    assert!(stale.pending.concurrency && stale.pending.requests && stale.pending.weighted);

    // The stale answer names the new revision even while the record
    // still reserves the old rates. Replaying must preserve that answer.
    let duplicate = ShareClaim {
        account: ACCOUNT,
        sequence: holder.sequence,
        enforcing: LimitShare::ZERO,
        demand: ShareDemand::default(),
    };
    let replay = ShareAllocator::claim_shares(&*store, holder.id, &[duplicate], SHARE_TTL, t(2))
        .await
        .unwrap();
    assert_eq!(replay[0].answer, ShareAnswer::Granted(stale));

    // Six requests remain active across a drop to four. New rates can
    // settle now. Only the ceiling surplus must wait for drain.
    holder.enforcing.concurrency = 6;
    let fresh = holder.claim(&*store, 1, t(1)).await;
    assert_eq!(fresh.share.concurrency, 4);
    assert_eq!(fresh.share.requests, RateShare::of(20, 20, 60));
    assert!(!fresh.pending.any());
    let mut other = Holder::new(2);
    assert_eq!(other.claim(&*store, 2, t(2)).await.share.concurrency, 0);
    holder.enforcing.concurrency = 6;
    assert_eq!(holder.claim(&*store, 2, t(2)).await.share.concurrency, 2);
    assert_eq!(other.claim(&*store, 2, t(2)).await.share.concurrency, 0);
    holder.claim(&*store, 2, t(2)).await;
    assert_eq!(other.claim(&*store, 2, t(2)).await.share.concurrency, 2);
}

/// Each old reservation fits individually. Their sum no longer fits.
#[tokio::test]
async fn a_lower_fleet_ceiling_shrinks_every_busy_holder() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    let policy = |slots| {
        ResolvedLimits::new(1)
            .with_concurrency(std::num::NonZeroU32::new(slots).unwrap(), None)
            .unwrap()
            .with_limit_scope(LimitScope::Fleet)
    };
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, policy(10)))
        .await
        .unwrap();
    let mut holders = [Holder::new(1), Holder::new(2)];
    for _ in 0..3 {
        for holder in &mut holders {
            holder.claim(&*store, 5, t(0)).await;
        }
    }
    assert!(holders.iter().all(|h| h.enforcing.concurrency == 5));
    AdminStore::set_account_limits(&*store, ACCOUNT, policy(6).account_limits())
        .await
        .unwrap();
    // The old work remains in flight for two rounds, then drains.
    for occupied in [5, 5, 3, 3] {
        for holder in &mut holders {
            holder.enforcing.concurrency = occupied;
            let grant = holder.claim(&*store, 5, t(1)).await;
            assert_eq!(grant.limits_revision, 2);
            assert_eq!(grant.share.concurrency, 3);
            assert!(!grant.pending.any());
        }
    }
}

/// A claim that cannot be answered changes nothing.
#[tokio::test]
async fn an_invalid_share_claim_changes_nothing() {
    let store = store_with_balance(full_grant_policy(), 100).await;
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    let claim = ShareClaim {
        account: ACCOUNT,
        sequence: 0,
        enforcing: LimitShare::ZERO,
        demand: ShareDemand {
            concurrency: 1,
            ..ShareDemand::default()
        },
    };
    for ttl in [SignedDuration::ZERO, SignedDuration::from_secs(-1)] {
        assert_eq!(
            ShareAllocator::claim_shares(&*store, HolderId(1), &[claim], ttl, t(0))
                .await
                .unwrap_err(),
            ShareError::InvalidTtl
        );
    }
    assert_eq!(
        ShareAllocator::claim_shares(&*store, HolderId(1), &[claim, claim], SHARE_TTL, t(0))
            .await
            .unwrap_err(),
        ShareError::DuplicateAccount(ACCOUNT)
    );
    // A grant that would expire past the end of representable time is a
    // failure of the store, not a judgement of the lifetime asked for.
    assert!(matches!(
        ShareAllocator::claim_shares(&*store, HolderId(1), &[claim], SHARE_TTL, Timestamp::MAX)
            .await
            .unwrap_err(),
        ShareError::Storage(_)
    ));
    // Nothing was reserved for the refused holder.
    assert_eq!(
        Holder::new(2)
            .claim(&*store, 1, t(0))
            .await
            .share
            .concurrency,
        10
    );
}

//! The backend correctness suite against a real PostgreSQL — mirrors
//! `tollgate-store/tests/store_suite.rs` scenario for scenario. A backend that
//! passes both proves the settlement rules are backend-independent
//! (INVARIANTS.md GL-1, GL-4, GL-7, GL-9).
//!
//! Env-gated: set `TOLLGATE_PG_URL` (see docker-compose.yml). Without it every
//! test prints a skip note and exits — never a silent green that pretends
//! Postgres was covered.
//!
//! Tests share one database, so they serialize on a global lock and truncate
//! before running.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};
use tokio::sync::Mutex;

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
    CreditNote, CreditOutcome, DEFAULT_RECLAIM_BATCH_LIMIT, ForfeitScope, GrantPolicy,
    IngestReport, KeyDirectory, KeyError, KeyRecord, KeySnapshotError, LeaseAllocator,
    MAX_BILLING_PERIOD, PublishSnapshotError, RecordedCharge, ReportedFailures, Reporter,
    RestoreError, RestoreOutcome, RestoredAmounts, Revocation, RolledAccount, SetLimitsError,
    SetStatusError, ShareAllocator, ShareAnswer, ShareClaim, ShareDemand, ShareError, ShareGrant,
    ShareOutcome, SnapshotPush, SnapshotResolution, SnapshotSource, UsageSink,
};
use tollgate_store_postgres::test_support::{queue_nothing, wait_patiently};
use tollgate_store_postgres::{PoolConfig, PostgresStore};

static DB_LOCK: Mutex<()> = Mutex::const_new(());

fn t(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

const TTL: SignedDuration = SignedDuration::from_secs(60);
const ACCOUNT: AccountId = AccountId(1);

fn publishable(snapshot: Arc<AccountSnapshot>) -> PublishableSnapshot {
    PublishableSnapshot::try_new(snapshot).expect("test snapshot limits are valid")
}

fn full_grant_policy() -> GrantPolicy {
    GrantPolicy {
        shrink_divisor: 1,
        min_grant: CostUnits(1),
        max_ttl: SignedDuration::from_secs(300),
        reclaim_grace: SignedDuration::ZERO,
    }
}

/// INVARIANTS.md GL-16/#18: pool bounds are validated before any network use,
/// and an unbounded acquire is not an option a caller can pick by accident.
#[tokio::test]
async fn invalid_pool_config_is_rejected_before_connecting() {
    use tollgate_store_postgres::PoolConfig;

    for config in [
        PoolConfig {
            max_connections: 0,
            ..PoolConfig::default()
        },
        PoolConfig {
            acquire_timeout: std::time::Duration::ZERO,
            ..PoolConfig::default()
        },
    ] {
        assert!(config.validate().is_err());
        assert!(
            PostgresStore::connect_with("postgres://invalid", full_grant_policy(), config)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn invalid_grant_policy_is_rejected_before_connecting() {
    let policy = GrantPolicy {
        reclaim_grace: SignedDuration::from_secs(-1),
        ..GrantPolicy::default()
    };
    assert!(
        PostgresStore::connect("postgres://invalid", policy)
            .await
            .is_err()
    );
}

/// The URL with userinfo stripped, safe to put in a panic message.
fn redact_url(url: &str) -> String {
    match url.split_once('@') {
        Some((_, host)) => format!("postgres://<redacted>@{host}"),
        None => url.to_owned(),
    }
}

/// Connect (or skip) and truncate, leaving no account behind.
///
/// `store_with_balance` creates the standard account, which a scenario that
/// administers its own account from scratch would collide with.
async fn empty_store(policy: GrantPolicy) -> Option<Arc<PostgresStore>> {
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "TOLLGATE_PG_URL is unset but TOLLGATE_REQUIRE_PG is set; \
             the Postgres gate must not pass without a database"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set (see docker-compose.yml)");
        return None;
    };
    let store = PostgresStore::connect(&url, policy)
        .await
        .unwrap_or_else(|e| panic!("postgres unreachable at {}: {e}", redact_url(&url)));
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
    Some(store)
}

/// Connect (or skip), truncate, create the standard account.
///
/// `TOLLGATE_REQUIRE_PG` turns the local-development skip into a failure, so
/// the CI gate that sets it cannot go green without a live database — the
/// harness enforces this even if the CI YAML is refactored out from under it.
async fn store_with_balance(policy: GrantPolicy, balance: u64) -> Option<Arc<PostgresStore>> {
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "TOLLGATE_PG_URL is unset but TOLLGATE_REQUIRE_PG is set; \
             the Postgres gate must not pass without a database"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set (see docker-compose.yml)");
        return None;
    };
    let store = PostgresStore::connect(&url, policy)
        .await
        .unwrap_or_else(|e| panic!("postgres unreachable at {}: {e}", redact_url(&url)));
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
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
    Some(store)
}

#[tokio::test]
async fn nonpositive_lease_ttl_is_rejected_without_debiting() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    assert_eq!(
        store
            .acquire(ACCOUNT, CostUnits(10), SignedDuration::ZERO, t(0))
            .await
            .unwrap_err(),
        AllocateError::InvalidTtl
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));

    // The memory suite's second half, mirrored (GL-85). `now.checked_add(ttl)`
    // runs after the `FOR UPDATE` read but before the balance `UPDATE`, so a
    // reordering of those two statements would debit an account for a lease
    // whose expiry cannot be represented. Without this the PostgreSQL side
    // asserted only the non-positive TTL, and that reordering would have gone
    // unnoticed here while the memory suite caught it.
    assert!(
        store
            .acquire(ACCOUNT, CostUnits(10), TTL, Timestamp::MAX)
            .await
            .is_err()
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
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

async fn assert_conserved(store: &PostgresStore) {
    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert!(
        conservation.holds(),
        "conservation violated: {conservation:?}"
    );
}

#[tokio::test]
async fn adaptive_grant_shrinks_near_exhaustion() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };

    let grant = store
        .acquire(ACCOUNT, CostUnits(600), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(grant.units, CostUnits(500));
    let grant = store
        .acquire(ACCOUNT, CostUnits(600), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(grant.units, CostUnits(250));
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert_conserved(&store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_double_spend_across_instances() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 100_000).await else {
        return;
    };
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert_conserved(&store).await;
}

#[tokio::test]
async fn newer_lease_does_not_invalidate_older_active_capability() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(925));
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(75));
    assert_conserved(&store).await;
}

#[tokio::test]
async fn wrong_token_release_leaves_lease_reclaimable() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    // A failed release must finish rolling back before it returns. Reclaim
    // uses SKIP LOCKED, so a drop-queued rollback could otherwise make this
    // immediately following sweep miss the stale lease intermittently.
    let reclaimed = store.reclaim_expired(t(61)).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].lease_id, lease.lease_id);
    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );
    assert_conserved(&store).await;
}

#[tokio::test]
async fn usage_rejects_mismatched_lease_capability() {
    const OTHER: AccountId = AccountId(2);
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );
    assert_eq!(store.usage_recorded(OTHER).await.unwrap(), CostUnits::ZERO);
    assert_conserved(&store).await;
    assert!(store.conservation(OTHER).await.unwrap().unwrap().holds());
}

/// INVARIANTS.md GL-9 (GL-136): a holder that never released cannot prove any
/// unit unspent, so its lease's remainder is forfeited at TTL as provisional
/// settlement loss. Nothing returns to the balance: executed-but-unflushed
/// work cannot become spendable again.
#[tokio::test]
async fn reclaim_forfeits_an_unreleased_remainder_as_provisional_loss() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));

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
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(500),
        "nothing returns"
    );
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(120));
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits(380)
    );
    assert_conserved(&store).await;
}

/// GL-136: usage the holder committed but had not flushed at the sweep, from a
/// holder that outlived an outage, fits in the forfeit and is billed. It can
/// never exceed what was forfeited.
#[tokio::test]
async fn straggler_usage_after_reclaim_is_billed_against_the_forfeit() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(420));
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
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(c.settlement_loss, CostUnits::ZERO);
    assert_eq!(c.settled_usage, CostUnits(500));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    assert_conserved(&store).await;
}

/// INVARIANTS.md GL-9: the production backend commits an outage backlog in
/// bounded chunks while preserving exact per-account conservation.
#[tokio::test]
async fn expired_backlog_is_reclaimed_in_bounded_batches() {
    const OTHER: AccountId = AccountId(2);
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 200).await else {
        return;
    };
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert_eq!(store.balance(OTHER).await.unwrap(), CostUnits::ZERO);
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits(175)
    );
    assert_eq!(
        store
            .conservation(OTHER)
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits(350)
    );
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(25));
    assert_eq!(store.usage_recorded(OTHER).await.unwrap(), CostUnits(50));
    assert_conserved(&store).await;
    let other_conservation = store.conservation(OTHER).await.unwrap().unwrap();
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_eq!(store.balance(AccountId(1)).await.unwrap(), CostUnits::ZERO);
    assert_eq!(
        store
            .conservation(AccountId(1))
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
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
    assert_eq!(store.balance(AccountId(1)).await.unwrap(), CostUnits::ZERO);
    assert_eq!(
        store
            .conservation(AccountId(1))
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits(100)
    );
    assert_conserved(&store).await;
}

#[tokio::test]
async fn usage_replay_is_idempotent() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(120));

    // A duplicate *within* one batch is also caught, once.
    let with_dup = [usage(&lease, 3, 10, 12), usage(&lease, 3, 10, 12)];
    let report = store.ingest(&with_dup, t(12)).await.unwrap();
    assert_eq!((report.accepted, report.duplicate), (1, 1));
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(130));
    assert_conserved(&store).await;
}

/// INVARIANTS.md GL-7: a successful mixed batch classifies every event once
/// while applying only accepted deltas across active and settled leases.
#[tokio::test]
async fn mixed_usage_batch_preserves_partial_acceptance() {
    const OTHER: AccountId = AccountId(2);
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_eq!(store.usage_recorded(OTHER).await.unwrap(), CostUnits(40));
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .overage_recorded,
        CostUnits(25),
        "the overage event funds the units it billed"
    );
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits::ZERO
    );
    assert_conserved(&store).await;
    let other_conservation = store.conservation(OTHER).await.unwrap().unwrap();
    assert!(
        other_conservation.holds(),
        "conservation violated: {other_conservation:?}"
    );
}

#[tokio::test]
async fn unrepresentable_usage_rejects_only_that_event_and_does_not_claim_its_id() {
    let _guard = DB_LOCK.lock().await;
    for leased in [false, true] {
        for invalid in [i64::MAX as u64 + 1, u64::MAX] {
            let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
                return;
            };
            let lease = store
                .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
                .await
                .unwrap()
                .grant;
            let event = |id, units| {
                if leased {
                    usage(&lease, id, units, 0)
                } else {
                    overage_usage(ACCOUNT, id, units, 0)
                }
            };
            let batch = [
                event(1, 10),
                event(2, invalid),
                event(2, 20),
                event(2, invalid),
                event(3, 30),
            ];
            let report = store.ingest(&batch, t(1)).await.unwrap();
            report.validate(batch.len()).unwrap();
            assert_eq!(
                (report.accepted, report.duplicate, report.rejected),
                (3, 1, 1)
            );
            assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(60));
            assert_conserved(&store).await;
            let replay = store.ingest(&batch, t(2)).await.unwrap();
            assert_eq!(
                (replay.accepted, replay.duplicate, replay.rejected),
                (0, 5, 0)
            );
            let pool = corruption_pool().await;
            let stored: Vec<i64> =
                sqlx::query_scalar("SELECT units FROM tollgate_usage_events ORDER BY request_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(stored, [10, 20, 30]);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_multi_account_batches_use_stable_lock_order() {
    const OTHER: AccountId = AccountId(2);
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: OTHER,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();

    let a1 = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let a2 = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let b1 = store
        .acquire(OTHER, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let b2 = store
        .acquire(OTHER, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));

    let left = tokio::spawn({
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        async move {
            for i in 0..64u128 {
                barrier.wait().await;
                store
                    .ingest(
                        &[usage(&a1, 10_000 + i, 1, 1), usage(&b1, 20_000 + i, 1, 1)],
                        t(1),
                    )
                    .await?;
            }
            Ok::<(), tollgate_store::IngestError>(())
        }
    });
    let right = tokio::spawn({
        let store = Arc::clone(&store);
        async move {
            for i in 0..64u128 {
                barrier.wait().await;
                store
                    .ingest(
                        &[usage(&b2, 30_000 + i, 1, 1), usage(&a2, 40_000 + i, 1, 1)],
                        t(1),
                    )
                    .await?;
            }
            Ok::<(), tollgate_store::IngestError>(())
        }
    });

    left.await.unwrap().unwrap();
    right.await.unwrap().unwrap();
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(128));
    assert_eq!(store.usage_recorded(OTHER).await.unwrap(), CostUnits(128));
}

#[tokio::test]
async fn graceful_release_returns_unspent() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 100, 5)], t(5))
        .await
        .unwrap();

    assert_eq!(
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(450), t(10))
            .await
            .unwrap_err(),
        AllocateError::InvalidRelease
    );

    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(400), t(10))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(900));
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_conserved(&store).await;

    assert_eq!(
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(0), t(11))
            .await
            .unwrap_err(),
        AllocateError::LeaseNotActive
    );
}

/// GL-109, mirrored: a consolidation may grow a holding or leave it alone, and
/// never shrink it. Under the default `shrink_divisor` the separated
/// release-then-acquire form hands back less than it took, which is the whole
/// reason this is one transaction.
#[tokio::test]
async fn consolidation_never_grants_less_than_it_folded_in() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 58).await else {
        return;
    };
    let first = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(first.units, CostUnits(29));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(29));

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
    assert_ne!(folded.lease_id, first.lease_id);
    assert!(folded.fencing_token > first.fencing_token);
    assert_conserved(&store).await;

    assert_eq!(
        store
            .release(first.lease_id, first.fencing_token, CostUnits(0), t(2))
            .await
            .unwrap_err(),
        AllocateError::LeaseNotActive
    );
}

/// The reported case: a tail grant plus the ledger become one lease that can
/// fund the quote neither could alone.
#[tokio::test]
async fn consolidation_folds_the_tail_grant_and_the_ledger_into_one_lease() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 58).await else {
        return;
    };
    let tail = store
        .acquire(ACCOUNT, CostUnits(49), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(tail.units, CostUnits(49));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(9));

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
    assert_eq!(folded.units, CostUnits(58));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert_conserved(&store).await;
}

/// GL-131: under the default divisor of 2, 30 held and 30 in the ledger
/// re-granted as 30 however often a 51-unit quote was refused. A refused
/// quote the restored balance can fund is demand, and the exchange grows to it.
#[tokio::test]
async fn consolidation_grows_to_a_proven_quote_under_a_shrinking_policy() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 60).await else {
        return;
    };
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(9));
    assert_conserved(&store).await;
}

/// Demand the restored balance cannot fund grows nothing: no grant would
/// serve it, and taking everything would park the balance behind a holder
/// that still refuses.
#[tokio::test]
async fn consolidation_never_grows_past_the_restored_balance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 60).await else {
        return;
    };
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(30));
    assert_conserved(&store).await;
}

/// Growth takes one proven quote, not the balance: another instance still
/// acquires from what is left, under the ordinary shrinking policy.
#[tokio::test]
async fn growth_leaves_the_rest_for_another_instance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// All-or-nothing, and which way it fails decides whether the holder may keep
/// serving: a refusal from inside the transaction rolls back, leaving the
/// lease active and still the caller's.
#[tokio::test]
async fn a_refused_consolidation_leaves_the_original_lease_spendable() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);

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
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(100), t(2))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_conserved(&store).await;
}

/// A stale or unknown capability consolidates nothing (INVARIANTS.md GL-4), and
/// an over-claim refuses on the release half before the grant half draws.
#[tokio::test]
async fn consolidating_without_the_lease_capability_moves_no_units() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let before = store.balance(ACCOUNT).await.unwrap();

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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), before);
    assert_conserved(&store).await;
}

/// An invalid TTL is rejected before the transaction opens, so a consolidation
/// never settles a lease it then cannot replace.
#[tokio::test]
async fn a_consolidation_with_an_invalid_ttl_settles_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Review finding GL-1, store half: reclaim waits out the grace window past
/// expiry; a graceful release during grace is honored (mirrors the memory
/// suite scenario for scenario).
#[tokio::test]
async fn reclaim_waits_for_grace_and_release_works_within_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(
        GrantPolicy {
            shrink_divisor: 1,
            min_grant: CostUnits(1),
            max_ttl: SignedDuration::from_secs(300),
            reclaim_grace: SignedDuration::from_secs(30),
        },
        1_000,
    )
    .await
    else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant; // expires t(60), reclaimable from t(90)

    assert!(store.reclaim_expired(t(60)).await.unwrap().is_empty());
    assert!(store.reclaim_expired(t(89)).await.unwrap().is_empty());
    let report = store
        .ingest(&[usage(&lease, 1, 120, 59)], t(65))
        .await
        .unwrap();
    assert_eq!(report.accepted, 1);

    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(380), t(70))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(880));
    assert_conserved(&store).await;

    let lease2 = store
        .acquire(ACCOUNT, CostUnits(400), TTL, t(70))
        .await
        .unwrap()
        .grant; // expires t(130)
    assert!(store.reclaim_expired(t(159)).await.unwrap().is_empty());
    let reclaimed = store.reclaim_expired(t(160)).await.unwrap();
    assert_eq!(reclaimed[0].lease_id, lease2.lease_id);
    assert_eq!(reclaimed[0].forfeited, CostUnits(400));
    assert_conserved(&store).await;
}

#[tokio::test]
async fn straggler_usage_after_release_is_billed() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;

    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(470), t(10))
        .await
        .unwrap();
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(c.settlement_loss, CostUnits(30));

    let report = store
        .ingest(&[usage(&lease, 1, 30, 5)], t(11))
        .await
        .unwrap();
    assert_eq!(report.accepted, 1);
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(c.settlement_loss, CostUnits::ZERO);
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(30));
    assert!(c.holds());

    let report = store
        .ingest(&[usage(&lease, 2, 1, 12)], t(12))
        .await
        .unwrap();
    assert_eq!(report.rejected, 1);
}

/// A publish that changed the row must reach subscribers, and one that was
/// superseded must not: push latency is the difference between propagating
/// in milliseconds and waiting for the next refresh interval.
#[tokio::test]
async fn publish_pushes_to_subscribers_only_when_the_row_changes() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let principal = Principal(4242);
    let mut updates = SnapshotSource::subscribe(&*store);

    let snapshot = |generation: u64| {
        publishable(Arc::new(
            AccountSnapshot::builder(
                ACCOUNT,
                Generation(generation),
                AccountStatus::Active,
                t(10_000),
                PermissionBits::ALL,
                ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
            )
            .build(),
        ))
    };

    store
        .publish_snapshot(principal, snapshot(5))
        .await
        .unwrap();
    let pushed = updates.try_recv().expect("a new generation is pushed");
    assert_eq!(pushed.principal, principal);

    // Superseded: the row is unchanged, so there is nothing to tell anyone.
    store
        .publish_snapshot(principal, snapshot(4))
        .await
        .unwrap();
    store.remove_snapshot(principal).await.unwrap();
    let pushed = updates.try_recv().expect("the revocation is pushed");
    assert!(
        matches!(pushed.resolution, SnapshotResolution::Revoked { .. }),
        "the stale publish must not have produced a push of its own"
    );
}

/// Review finding GL-7 (mirrors the memory suite).
#[tokio::test]
async fn recreate_account_is_refused_and_nondestructive() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(600));
    let replacement = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(1))
        .await
        .unwrap()
        .grant;
    assert!(replacement.fencing_token > lease.fencing_token);
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_non_active_account_refuses_leases`.
#[tokio::test]
async fn a_non_active_account_refuses_leases() {
    let _guard = DB_LOCK.lock().await;
    for status in [AccountStatus::Suspended, AccountStatus::Closed] {
        let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
            return;
        };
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

/// Mirrors `store_suite::unknown_account_status_update_is_refused`.
#[tokio::test]
async fn unknown_account_status_update_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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

/// Mirrors `store_suite::creating_a_suspended_account_denies_from_birth`.
#[tokio::test]
async fn creating_a_suspended_account_denies_from_birth() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let suspended = AccountId(4_242);
    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: suspended,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Suspended,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .expect("creation succeeds");

    assert_eq!(
        store
            .acquire(suspended, CostUnits(100), TTL, t(0))
            .await
            .unwrap_err(),
        AllocateError::AccountInactive,
        "a suspended account refuses from creation, not only after a transition"
    );
}

/// Mirrors `store_suite::enumerating_principals_includes_revoked_ones`.
#[tokio::test]
async fn enumerating_principals_includes_revoked_ones() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
        .unwrap();
    AdminStore::publish_snapshot(&*store, revoked, snapshot())
        .await
        .unwrap();
    AdminStore::remove_snapshot(&*store, revoked).await.unwrap();

    let mut listed = store.principals().await.unwrap().expect("enumerable");
    listed.sort_by_key(|principal| principal.0);
    assert_eq!(listed, vec![live, revoked]);
}

/// Mirrors `store_suite::a_ttl_beyond_the_policy_maximum_is_clamped`.
#[tokio::test]
async fn a_ttl_beyond_the_policy_maximum_is_clamped() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

/// Mirrors `store_suite::depositing_funds_the_account_and_the_ledger_agrees`.
/// Neither suite exercised `deposit` before GL-43 found it on the memory side,
/// and a mirror that covers a scenario on only one backend is how the two
/// drift apart in the first place.
#[tokio::test]
async fn depositing_funds_the_account_and_the_ledger_agrees() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));

    AdminStore::deposit(&*store, ACCOUNT, CostUnits(400))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));

    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(conservation.deposited, CostUnits(500));
    assert!(conservation.holds(), "conservation: {conservation:?}");

    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(lease.units, CostUnits(500));
    assert_conserved(&store).await;

    assert_eq!(
        AdminStore::deposit(&*store, AccountId(999), CostUnits(1))
            .await
            .unwrap_err(),
        AllocateError::UnknownAccount,
        "an unknown account is refused, not silently created"
    );
}

#[tokio::test]
async fn snapshot_publish_fetch_and_generation_monotonicity() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(42);
    let snapshot = |generation: u64| {
        publishable(Arc::new(
            AccountSnapshot::builder(
                ACCOUNT,
                Generation(generation),
                AccountStatus::Active,
                t(10_000),
                PermissionBits::ALL,
                ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
            )
            .build(),
        ))
    };

    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Unknown
    ));
    store
        .publish_snapshot(principal, snapshot(3))
        .await
        .unwrap();
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    assert_eq!(fetched.generation, Generation(3));

    // Replayed older generation must not roll the row back.
    store
        .publish_snapshot(principal, snapshot(2))
        .await
        .unwrap();
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("newest snapshot must remain present");
    };
    assert_eq!(fetched.generation, Generation(3));

    store.remove_snapshot(principal).await.unwrap();
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Revoked {
            generation: Generation(3)
        }
    ));

    // The deleted row is a generation-3 tombstone, so a delayed older
    // publication cannot resurrect it.
    store
        .publish_snapshot(principal, snapshot(2))
        .await
        .unwrap();
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Revoked {
            generation: Generation(3)
        }
    ));
    store
        .publish_snapshot(principal, snapshot(4))
        .await
        .unwrap();
    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("newer snapshot must supersede revocation");
    };
    assert_eq!(fetched.generation, Generation(4));

    assert!(
        store
            .publish_snapshot(principal, snapshot(i64::MAX as u64 + 1))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn staged_limits_round_trip_through_postgres() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
    store
        .publish_snapshot(principal, publishable(Arc::new(snapshot)))
        .await
        .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    assert_eq!(fetched.limits, limits);
}

#[test]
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

#[tokio::test]
async fn snapshot_json_preserves_legacy_numbers_and_encodes_high_ids_exactly() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let key = KeyId((1u128 << 127) | 2);
    let principal = Principal((1u128 << 127) | 3);
    let mut digest = [0x77; 32];
    digest[..16].copy_from_slice(&principal.0.to_be_bytes());
    store
        .insert_key(KeyRecord {
            key_id: key,
            account_id: ACCOUNT,
            principal,
            digest,
            not_after: None,
        })
        .await
        .unwrap();
    let snapshot = publishable(Arc::new(
        AccountSnapshot::builder(
            ACCOUNT,
            Generation(1),
            AccountStatus::Active,
            t(10_000),
            PermissionBits::ALL,
            ResolvedLimits::new(64).with_weighted_rate(1_000, 1_000),
            Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
        )
        .key_id(key)
        .build(),
    ));
    store.publish_snapshot(principal, snapshot).await.unwrap();

    let pool = corruption_pool().await;
    let row = sqlx::query("SELECT snapshot FROM tollgate_snapshots WHERE principal = $1")
        .bind(principal.0.to_be_bytes().to_vec())
        .fetch_one(&pool)
        .await
        .unwrap();
    let stored: serde_json::Value = sqlx::Row::get(&row, 0);
    assert_eq!(stored["account_id"], serde_json::json!(ACCOUNT.0));
    assert_eq!(stored["key_id"], serde_json::json!(key.to_string()));
    // The generation lives in the column and nowhere else (GL-54). This is the
    // witness that matters: a test that only pins *which* copy wins would keep
    // passing if a second copy came back, and the duplication would be
    // restored with a green suite.
    assert!(
        stored.get("generation").is_none(),
        "the column is the only stored copy of the generation: {stored}"
    );

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the storage-local representation must decode");
    };
    assert_eq!(fetched.account_id, ACCOUNT);
    assert_eq!(fetched.key_id, Some(key));
}

/// A stored row that does not decode is an answer about that principal, at the
/// row's generation, and not a storage error: both a document that fails
/// publication validation and one naming a value this build does not know
/// (INVARIANTS.md GL-22). `MemoryStore` holds validated snapshots and has no
/// mirror.
#[tokio::test]
async fn a_stored_row_that_does_not_decode_resolves_unreadable() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(47);
    let pool = corruption_pool().await;
    let snapshot = serde_json::json!({
        "account_id": 1,
        "key_id": null,
        "generation": 1,
        "status": "Active",
        "valid_until": "2100-01-01T00:00:00Z",
        "permissions": 1,
        "limits": {
            "max_items_per_request": 64,
            "rate_units_per_second": 1000,
            "rate_burst_units": 113
        },
        "cost_table": {
            "fixed_request": 50,
            "minimum_charge": 50,
            "weights": [1]
        }
    });
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 1, $2, FALSE)",
    )
    .bind(principal.0.to_be_bytes().to_vec())
    .bind(snapshot.clone())
    .execute(&pool)
    .await
    .unwrap();
    assert_unreadable(&store, principal, Generation(1)).await;

    let mut unknown_status = snapshot;
    unknown_status["limits"]["rate_burst_units"] = serde_json::json!(1_000);
    unknown_status["status"] = serde_json::json!("Quarantined");
    sqlx::query("UPDATE tollgate_snapshots SET generation = 2, snapshot = $2 WHERE principal = $1")
        .bind(principal.0.to_be_bytes().to_vec())
        .bind(unknown_status)
        .execute(&pool)
        .await
        .unwrap();
    assert_unreadable(&store, principal, Generation(2)).await;

    // A tombstone is never decoded: revoking the row is the other way out.
    AdminStore::remove_snapshot(&*store, principal)
        .await
        .unwrap();
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Revoked {
            generation: Generation(2)
        }
    ));
}

async fn assert_unreadable(store: &PostgresStore, principal: Principal, expected: Generation) {
    match store.snapshot(principal).await.unwrap() {
        SnapshotResolution::Unreadable { generation } => assert_eq!(generation, expected),
        other => panic!("principal {principal} must be unreadable, got {other:?}"),
    }
}

/// Issue GL-12: `conservation` is the reconciliation primitive, and its
/// active-lease sum filtered on `account_id` with nothing indexing it.
///
/// The mechanism is not the one the issue describes. `tollgate_leases_expiry`
/// is already partial on `state = 0`, so PostgreSQL scans *that* and discards
/// non-matching accounts — the cost never grew with the table's lifetime rows,
/// it grew with the number of live leases **fleet-wide**. A per-account
/// reconciliation query paying for every other account's live set.
///
/// So the property to pin is not "no sequential scan" (there was not one) but
/// that the account predicate is answered *by an index* rather than by reading
/// rows and throwing them away. Without the migration `account_id` can only
/// ever be a `Filter`, since no other index leads with it; with it, the
/// predicate becomes an `Index Cond`. The fixture spreads live leases across
/// many accounts because that is the only shape in which the two plans differ.
#[tokio::test]
async fn the_account_filter_is_answered_by_an_index_not_by_discarding_rows() {
    /// Live leases held by *other* accounts. These are what the expiry index
    /// makes this query read and discard when nothing indexes `account_id`.
    const OTHER_ACCOUNTS: u128 = 40;
    const LIVE_PER_ACCOUNT: usize = 25;
    /// Rotations on the measured account, settled and left behind: the table
    /// is never pruned, so this is the shape a long-running fleet has.
    const SETTLED: usize = 500;

    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000_000).await else {
        return;
    };
    for id in 2..=(OTHER_ACCOUNTS + 1) {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits(1_000_000),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }

    let long = SignedDuration::from_secs(300);
    let short = SignedDuration::from_secs(60);
    for _ in 0..SETTLED {
        store
            .acquire(ACCOUNT, CostUnits(1), short, t(0))
            .await
            .unwrap();
    }
    for account in std::iter::once(ACCOUNT).chain((2..=(OTHER_ACCOUNTS + 1)).map(AccountId)) {
        for _ in 0..LIVE_PER_ACCOUNT {
            store
                .acquire(account, CostUnits(1), long, t(0))
                .await
                .unwrap();
        }
    }
    let settled = store.reclaim_expired(t(120)).await.unwrap();
    assert_eq!(settled.len(), SETTLED, "only the short-TTL leases are due");

    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert!(
        conservation.holds(),
        "conservation violated: {conservation:?}"
    );
    assert_eq!(
        conservation.active_lease_grants,
        CostUnits(LIVE_PER_ACCOUNT as u64),
        "the measured account holds its own live leases and no one else's"
    );

    let plan = tollgate_store_postgres::test_support::explain_active_lease_sum(&store, ACCOUNT)
        .await
        .unwrap();
    assert!(
        plan.contains("tollgate_leases_account_active"),
        "the reconciliation query must reach its index; plan was:\n{plan}"
    );
    assert!(
        !plan.contains("Filter: (account_id"),
        "the account predicate is still being applied by discarding rows other \
         accounts own, which is the cost GL-12 exists to remove; plan was:\n{plan}"
    );
}

/// Issue GL-65: the sweep's `LIMIT` must stop an index walk, not slice a sort of
/// the whole backlog.
///
/// The predicate always matched `tollgate_leases_expiry`. What did not was the
/// `ORDER BY`: `(account_id, lease_id)` is answered by no index, so the planner
/// read every expired row and sorted it to return one bounded page — making a
/// drain quadratic in the backlog it exists to clear. A `Sort` above the scan
/// is exactly that defect, so its absence is the property pinned here.
#[tokio::test]
async fn the_expiry_sweep_stops_at_its_batch_instead_of_sorting_the_backlog() {
    /// Enough expired rows that a sort of them is visibly not the batch, and
    /// that the planner prefers the index over reading the relation.
    const BACKLOG: usize = 1_200;

    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000_000).await else {
        return;
    };
    // Distinct expiries, so ordering by the expiry pair is a total order here
    // and the walk's stopping point is unambiguous.
    for i in 0..BACKLOG {
        store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(i as i64))
            .await
            .unwrap();
    }

    let limit = i64::try_from(DEFAULT_RECLAIM_BATCH_LIMIT.get()).unwrap();
    let plan = tollgate_store_postgres::test_support::explain_reclaim_due_leases(
        &store,
        t(BACKLOG as i64 + 1_000),
        limit,
    )
    .await
    .unwrap();
    assert!(
        plan.contains("tollgate_leases_expiry"),
        "the sweep must reach its partial expiry index; plan was:\n{plan}"
    );
    assert!(
        !plan.contains("Sort"),
        "the batch is still being taken from a sort of the whole backlog, which \
         is the cost GL-65 exists to remove; plan was:\n{plan}"
    );
}

/// GL-65's sibling, at the plan: the rollover sweep's bounded page must be an
/// index-range stop too.
///
/// The shape that matters is the production one — many accounts carrying a
/// schedule, few of them actually past a boundary on any given tick, which is
/// what `tollgate_accounts_due_rollover` was added for. `ORDER BY account_id`
/// could not be answered by that index, so the due set was sorted before the
/// `LIMIT` could cut it; `budget_period = $1` is an equality, so ordering by
/// `period_start_us` is the index's own order within that prefix.
#[tokio::test]
async fn the_rollover_sweep_reaches_its_index_instead_of_sorting_the_due_set() {
    const ACCOUNTS: u128 = 400;
    const DUE: u128 = 5;

    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    for id in 2..=ACCOUNTS {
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
    }
    for id in 1..=ACCOUNTS {
        AdminStore::set_budget_schedule(
            &*store,
            AccountId(id),
            Some(monthly(100)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    }

    // Everyone is current except a handful, the shape a sweep tick actually
    // sees. Planted directly because the schedule API takes no clock.
    let pool = corruption_pool().await;
    sqlx::query("UPDATE tollgate_accounts SET period_start_us = $1")
        .bind(FEB * 1_000_000)
        .execute(&pool)
        .await
        .unwrap();
    for id in 1..=DUE {
        sqlx::query("UPDATE tollgate_accounts SET period_start_us = $2 WHERE account_id = $1")
            .bind(id.to_be_bytes().to_vec())
            .bind(JAN * 1_000_000)
            .execute(&pool)
            .await
            .unwrap();
    }

    let plan = tollgate_store_postgres::test_support::explain_due_periods(
        &store,
        "monthly",
        FEB * 1_000_000,
        64,
    )
    .await
    .unwrap();
    assert!(
        plan.contains("tollgate_accounts_due_rollover"),
        "the rollover sweep must reach its partial index; plan was:\n{plan}"
    );
    assert!(
        !plan.contains("Sort"),
        "the bounded page is still taken from a sort of every due account, \
         which is the cost GL-65 exists to remove; plan was:\n{plan}"
    );
}

/// GL-65's sibling: a bounded rollover page takes the *most overdue* accounts.
///
/// `budget_period = $1` is an equality, so within that prefix of
/// `tollgate_accounts_due_rollover (budget_period, period_start_us)` the scan
/// is already ordered by `period_start_us` — ordering by it costs nothing and
/// crosses the oldest boundary first, where `ORDER BY account_id` sorted every
/// due account and then served them in an order unrelated to how overdue they
/// were. The boundaries here are planted directly because the schedule API
/// takes no clock, and account id order is made to contradict them.
#[tokio::test]
async fn a_bounded_rollover_page_crosses_the_oldest_boundaries_first() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    for id in 2..=4u128 {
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
    }
    for id in 1..=4u128 {
        AdminStore::set_budget_schedule(
            &*store,
            AccountId(id),
            Some(monthly(100)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    }

    // Lowest account id is the *least* overdue, so an account-ordered page and
    // a boundary-ordered one cannot agree.
    let pool = corruption_pool().await;
    for (id, months_behind) in [(1u128, 1i64), (2, 2), (3, 3), (4, 4)] {
        sqlx::query("UPDATE tollgate_accounts SET period_start_us = $2 WHERE account_id = $1")
            .bind(id.to_be_bytes().to_vec())
            .bind((JAN - months_behind * 86_400 * 31) * 1_000_000)
            .execute(&pool)
            .await
            .unwrap();
    }

    let batch = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(2).unwrap())
        .await
        .unwrap();
    assert!(
        batch.is_saturated(),
        "the page is full, so ordering decides it"
    );
    let rolled: Vec<u128> = batch
        .rolled()
        .iter()
        .map(|account| account.account_id.0)
        .collect();
    assert_eq!(
        rolled,
        vec![4, 3],
        "the two oldest boundaries cross first; account order would have given [1, 2]"
    );
}

// ---- stored-value corruption surfacing (issues GL-15, GL-45) ------------------
//
// A negative unit column or fence counter is corruption the store must
// refuse loudly — never clamp or alias to zero, which would let
// `Conservation::holds()` pass over exactly the discrepancy it exists to
// expose (or misattribute a corrupt fence to the caller as `Fenced`).
// These tests plant corrupt states with
// a raw connection and assert every read path errors and every write path
// rolls back. The memory backend has no mirror: `CostUnits` is `u64` there,
// so negative state is unrepresentable by construction.

/// Raw connection for planting corrupt states the store API cannot produce.
async fn corruption_pool() -> sqlx::PgPool {
    let url = std::env::var("TOLLGATE_PG_URL").expect("caller already gated on TOLLGATE_PG_URL");
    sqlx::PgPool::connect(&url)
        .await
        .unwrap_or_else(|e| panic!("postgres unreachable at {}: {e}", redact_url(&url)))
}

fn account_bytes() -> Vec<u8> {
    ACCOUNT.0.to_be_bytes().to_vec()
}

/// A damaged credential row, however it came to be, is withheld from the feed
/// and the rest of the feed keeps advancing: a revocation behind it is read at
/// once. A row whose id cannot be decoded is counted, on the first page only
/// and only while it is active (INVARIANTS.md 34). `MemoryStore` holds typed
/// records, so of these only a principal that is not its digest's can reach it.
#[tokio::test]
async fn a_damaged_credential_row_is_withheld_and_the_feed_advances() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    use tollgate_store::KeySource;
    for id in 1..=3_u128 {
        let mut digest = [0x07; 32];
        digest[..16].copy_from_slice(&id.to_be_bytes());
        store
            .insert_key(KeyRecord {
                key_id: KeyId(id),
                account_id: ACCOUNT,
                principal: Principal(id),
                digest,
                not_after: None,
            })
            .await
            .unwrap();
    }
    let limit = NonZeroUsize::new(2).unwrap();
    let healthy = store.active_keys_page(t(100), None, limit).await.unwrap();

    let pool = corruption_pool().await;
    sqlx::query("UPDATE tollgate_credential_keys SET digest = $1 WHERE key_id = $2")
        .bind(vec![0xee_u8; 32])
        .bind(2_u128.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    // Two rows whose ids are not sixteen bytes, one of them already expired.
    for (id, principal, expiry) in [(vec![0_u8], 0xa0_u8, None), (vec![9_u8; 17], 0xa1, Some(0))] {
        sqlx::query(
            "INSERT INTO tollgate_credential_keys
             (key_id, account_id, principal, digest, not_after_floor_us,
              not_after_submicro_ns, not_after_is_lower_bound, revoked_at_us)
             VALUES ($1, $2, $3, $4, $5, $6, FALSE, NULL)",
        )
        .bind(id)
        .bind(account_bytes())
        .bind(vec![principal; 16])
        .bind(vec![principal; 32])
        .bind(expiry.map(|micros: i32| i64::from(micros)))
        .bind(expiry.map(|_| 0_i16))
        .execute(&pool)
        .await
        .unwrap();
    }
    store.revoke_key(KeyId(1), t(100)).await.unwrap();

    let first = store.active_keys_page(t(100), None, limit).await.unwrap();
    assert!(first.revision() > healthy.revision());
    assert_eq!(
        first.records().iter().map(|k| k.key_id).collect::<Vec<_>>(),
        vec![KeyId(3)]
    );
    assert_eq!(first.unreadable().key_ids, vec![KeyId(2)]);
    assert_eq!(first.unreadable().unnamed, 1);
    assert_eq!(first.next_after(), None);
    let later = store
        .active_keys_page(t(100), Some(KeyId(2)), limit)
        .await
        .unwrap();
    assert_eq!(later.unreadable().unnamed, 0);
    logged_rows::capture();
    let active = store.active_keys(t(100)).await.unwrap();
    assert_eq!(logged_rows::take(), vec![1]);
    assert_eq!(
        active.keys.iter().map(|k| k.key_id).collect::<Vec<_>>(),
        vec![KeyId(3)]
    );
    assert_eq!(active.unreadable.key_ids, vec![KeyId(2)]);
    assert_eq!(active.unreadable.unnamed, 1);

    // Repairing the row restores it.
    let mut digest = [0x07; 32];
    digest[..16].copy_from_slice(&2_u128.to_be_bytes());
    sqlx::query("UPDATE tollgate_credential_keys SET digest = $1 WHERE key_id = $2")
        .bind(digest.to_vec())
        .bind(2_u128.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM tollgate_credential_keys WHERE octet_length(key_id) <> 16")
        .execute(&pool)
        .await
        .unwrap();
    let repaired = store.active_keys_page(t(100), None, limit).await.unwrap();
    assert!(repaired.revision() > first.revision());
    assert_eq!(repaired.records().len(), 2);
    assert_eq!(repaired.unreadable(), &Default::default());
    pool.close().await;
}

/// An account listing row, or a credential's activity, that cannot be read
/// costs that entry alone (INVARIANTS.md 34, 35). A row without a usable id is
/// counted on the first page and consumes none of it; a NULL where the schema
/// forbids one is withheld rather than panicking the read.
#[tokio::test]
async fn damaged_listing_and_activity_rows_are_withheld_one_by_one() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    use tollgate_store::{CredentialActivityState, KeySource};
    for id in 1..=5_u128 {
        store.insert_key(key(id, id, id as u8, None)).await.unwrap();
    }
    let pool = corruption_pool().await;
    for id in [vec![0_u8], vec![9_u8; 17]] {
        sqlx::query(
            "INSERT INTO tollgate_credential_keys
             (key_id, account_id, principal, digest, not_after_is_lower_bound)
             VALUES ($1, $2, $3, $4, FALSE)",
        )
        .bind(&id)
        .bind(account_bytes())
        .bind(vec![id[0] + 0x40; 16])
        .bind(vec![id[0] + 0x40; 32])
        .execute(&pool)
        .await
        .unwrap();
    }
    // 2: a NULL the schema forbids. 3: a revocation outside the timestamp
    // domain. 4: a NULL digest, which the listing never reads.
    tollgate_store_postgres::test_support::damage_credential_listing(&store, KeyId(2))
        .await
        .unwrap();
    plant_value(
        &pool,
        "tollgate_credential_keys",
        "revoked_at_us",
        "key_id",
        3_u128.to_be_bytes().to_vec(),
        i64::MAX,
    )
    .await;
    sqlx::query("ALTER TABLE tollgate_credential_keys ALTER COLUMN digest DROP NOT NULL")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE tollgate_credential_keys SET digest = NULL WHERE key_id = $1")
        .bind(4_u128.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();

    let limit = NonZeroUsize::new(2).unwrap();
    logged_rows::capture();
    let read = async |after: Option<u128>, limit: NonZeroUsize| {
        let page = store
            .account_keys(ACCOUNT, after.map(KeyId), limit)
            .await
            .unwrap();
        (
            page.keys.iter().map(|k| k.key_id.0).collect::<Vec<_>>(),
            page.unreadable
                .key_ids
                .iter()
                .map(|id| id.0)
                .collect::<Vec<_>>(),
            page.unreadable.unnamed,
            page.next_after.map(|id| id.0),
        )
    };
    assert_eq!(read(None, limit).await, (vec![1], vec![2], 2, Some(2)));
    assert_eq!(logged_rows::take(), vec![2]);
    logged_rows::capture();
    assert_eq!(read(Some(2), limit).await, (vec![4], vec![3], 0, Some(4)));
    assert_eq!(logged_rows::take(), Vec::<u64>::new());
    assert_eq!(read(Some(4), limit).await, (vec![5], vec![], 0, None));
    // A page with nothing readable on it still continues.
    let one = NonZeroUsize::new(1).unwrap();
    assert_eq!(read(Some(1), one).await, (vec![], vec![2], 0, Some(2)));

    let page = store.active_keys_page(t(100), None, limit).await.unwrap();
    assert_eq!(
        page.records()
            .iter()
            .map(|k| k.key_id.0)
            .collect::<Vec<_>>(),
        vec![1, 5]
    );
    // 3 is revoked, however unreadably, so the feed does not select it.
    assert_eq!(page.unreadable().key_ids, vec![KeyId(2), KeyId(4)]);
    let active = store.active_keys(t(100)).await.unwrap();
    assert_eq!(
        active.keys.iter().map(|k| k.key_id.0).collect::<Vec<_>>(),
        vec![1, 5]
    );
    assert_eq!(active.unreadable.key_ids, vec![KeyId(2), KeyId(4)]);

    // A withheld row is retired by its id.
    assert_eq!(
        store.revoke_key(KeyId(2), t(100)).await.unwrap(),
        Revocation::Retired
    );

    for id in [1_u128, 5] {
        sqlx::query("INSERT INTO tollgate_credential_activity VALUES ($1, 7)")
            .bind(id.to_be_bytes().to_vec())
            .execute(&pool)
            .await
            .unwrap();
    }
    plant_value(
        &pool,
        "tollgate_credential_activity",
        "last_committed_at_us",
        "key_id",
        5_u128.to_be_bytes().to_vec(),
        i64::MAX,
    )
    .await;
    let activity = store
        .credential_activity(&[KeyId(5), KeyId(1), KeyId(4), KeyId(99)])
        .await
        .unwrap();
    assert_eq!(
        activity.iter().map(|entry| entry.state).collect::<Vec<_>>(),
        vec![
            CredentialActivityState::Unreadable,
            CredentialActivityState::Committed {
                last_committed_at: Timestamp::from_microsecond(7).unwrap()
            },
            CredentialActivityState::Unobserved,
            CredentialActivityState::Unknown,
        ]
    );

    // An operation naming one damaged row fails with an error, not a panic.
    for column in ["account_id", "principal"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE tollgate_credential_keys ALTER COLUMN {column} DROP NOT NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query("UPDATE tollgate_credential_keys SET account_id = NULL WHERE key_id = $1")
        .bind(1_u128.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store.revoke_key(KeyId(1), t(100)).await,
        Err(KeyError::Storage(_))
    ));
    sqlx::query("UPDATE tollgate_credential_keys SET principal = NULL WHERE key_id = $1")
        .bind(5_u128.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store.remove_key_snapshot(ACCOUNT, KeyId(5)).await,
        Err(tollgate_store::KeySnapshotError::Storage(_))
    ));

    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
    for column in ["account_id", "principal", "digest"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE tollgate_credential_keys ALTER COLUMN {column} SET NOT NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    pool.close().await;
}

/// Suspend every CHECK constraint on `table` whose definition mentions
/// `column`, except `keep`, and report what was dropped so it can be restored.
///
/// Matched by definition text rather than by a name convention, because a
/// column is no longer guarded only by its own `{table}_{column}_nonneg`: GL-97
/// added cross-column checks (`allowance_balance <= balance`,
/// `from_allowance <= granted`), and a corruption fixture that dropped one
/// constraint and tripped another would fail on the schema rather than on the
/// behaviour it is testing. Matching the text means a check added later is
/// suspended without anyone remembering to list it here.
async fn suspend_checks(
    pool: &sqlx::PgPool,
    table: &str,
    column: &str,
    keep: Option<&str>,
) -> Vec<(String, String)> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT conname, pg_get_constraintdef(oid)
         FROM pg_constraint
         WHERE conrelid = $1::regclass AND contype = 'c'
           AND pg_get_constraintdef(oid) LIKE '%' || $2 || '%'",
    )
    .bind(table)
    .bind(column)
    .fetch_all(pool)
    .await
    .unwrap();
    let dropped: Vec<_> = rows
        .into_iter()
        .filter(|(name, _)| Some(name.as_str()) != keep)
        .collect();
    for (name, _) in &dropped {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {table} DROP CONSTRAINT {name}"
        )))
        .execute(pool)
        .await
        .unwrap();
    }
    dropped
}

/// Put back what [`suspend_checks`] dropped, `NOT VALID` so a planted row
/// survives while every future write stays checked.
async fn restore_checks(pool: &sqlx::PgPool, table: &str, dropped: Vec<(String, String)>) {
    for (name, definition) in dropped {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {table} ADD CONSTRAINT {name} {definition} NOT VALID"
        )))
        .execute(pool)
        .await
        .unwrap();
    }
}

/// Set one checked column to a value its constraints forbid, so a read path
/// can be shown to surface the corruption rather than absorb it.
async fn plant_value(
    pool: &sqlx::PgPool,
    table: &str,
    column: &str,
    id_column: &str,
    id: Vec<u8>,
    value: i64,
) {
    let dropped = suspend_checks(pool, table, column, None).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET {column} = $1 WHERE {id_column} = $2"
    )))
    .bind(value)
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    restore_checks(pool, table, dropped).await;
}

async fn set_account_column(pool: &sqlx::PgPool, column: &str, value: i64) {
    plant_value(
        pool,
        "tollgate_accounts",
        column,
        "account_id",
        account_bytes(),
        value,
    )
    .await;
}

async fn set_lease_column(pool: &sqlx::PgPool, lease: u128, column: &str, value: i64) {
    plant_value(
        pool,
        "tollgate_leases",
        column,
        "lease_id",
        lease.to_be_bytes().to_vec(),
        value,
    )
    .await;
}

#[tokio::test]
async fn negative_account_column_fails_conservation_read() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;

    // (column, restore value): the standard account starts at
    // balance = deposited = 100, usage_recorded = settlement_loss = 0.
    for (column, restore) in [
        ("deposited", 100),
        ("balance", 100),
        ("usage_recorded", 0),
        ("settlement_loss", 0),
        ("overage_recorded", 0),
    ] {
        set_account_column(&pool, column, -1).await;
        let err = store.conservation(ACCOUNT).await.unwrap_err();
        assert!(
            err.0.contains(column) && err.0.contains("negative"),
            "conservation over negative {column} must name it, got: {err}"
        );
        set_account_column(&pool, column, restore).await;
    }
    assert_conserved(&store).await;
}

#[tokio::test]
async fn negative_account_column_fails_balance_and_usage_reads() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;

    set_account_column(&pool, "balance", -1).await;
    let err = store.balance(ACCOUNT).await.unwrap_err();
    assert!(err.0.contains("account balance"), "got: {err}");
    set_account_column(&pool, "balance", 100).await;

    set_account_column(&pool, "usage_recorded", -1).await;
    let err = store.usage_recorded(ACCOUNT).await.unwrap_err();
    assert!(err.0.contains("account usage_recorded"), "got: {err}");
}

#[tokio::test]
async fn negative_lease_sum_fails_conservation_read() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;

    set_lease_column(&pool, lease.lease_id.0, "granted", -1).await;
    let err = store.conservation(ACCOUNT).await.unwrap_err();
    assert!(err.0.contains("active lease grants"), "got: {err}");

    set_lease_column(&pool, lease.lease_id.0, "granted", 500).await;
    set_lease_column(&pool, lease.lease_id.0, "used", -1).await;
    let err = store.conservation(ACCOUNT).await.unwrap_err();
    assert!(err.0.contains("active lease usage"), "got: {err}");
}

/// Issue GL-56: a reconciliation read must see one instant, even while the
/// ledger is moving under it.
///
/// The two halves of the equation move together under `ingest`: it raises the
/// account's `usage_recorded` and the lease's `used` in one transaction. Read
/// as two statements on two pooled connections, an `ingest` committing between
/// them paired a pre-write total with a post-write sum — reporting corruption
/// on a correct ledger, or underflowing the subtraction and panicking inside a
/// library call on a read-only path.
///
/// The existing `no_double_spend_across_instances` cannot catch this: it
/// reconciles only after every task has joined, at quiescence, where any
/// interleaving reads the same answer. This one reads *during* the writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reconciliation_read_never_observes_a_torn_ledger() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(50_000), TTL, t(0))
        .await
        .unwrap()
        .grant;

    const WRITES: u32 = 200;
    // The writer's progress, so the reader can prove it read *during* the
    // writes. `conservation`'s own output cannot show that: `ingest` raises
    // `usage_recorded` and the lease's `used` together, so every field this
    // read returns is invariant under the writes. Without this counter the
    // test would pass just as happily against a quiesced ledger, which is the
    // one thing it must not do.
    let written = Arc::new(std::sync::atomic::AtomicU32::new(0));

    // Writer: each ingest moves `usage_recorded` and the lease's `used`
    // together in one transaction, so every commit is a window a torn read
    // could fall into.
    let writers = tokio::spawn({
        let store = Arc::clone(&store);
        let written = Arc::clone(&written);
        async move {
            for request in 0..u128::from(WRITES) {
                UsageSink::ingest(&*store, &[usage(&lease, request, 1, 0)], t(1))
                    .await
                    .unwrap();
                written.fetch_add(1, std::sync::atomic::Ordering::Release);
            }
        }
    });

    // Reader: reconcile continuously against the moving ledger. Before the
    // fix this either panicked or returned `holds() == false`.
    let reader = tokio::spawn({
        let store = Arc::clone(&store);
        let written = Arc::clone(&written);
        async move {
            let mut overlapping = 0u32;
            let mut reads = 0u32;
            loop {
                let before = written.load(std::sync::atomic::Ordering::Acquire);
                let observed = store
                    .conservation(ACCOUNT)
                    .await
                    .expect("a reconciliation read must not fail on a healthy ledger")
                    .expect("the account exists");
                assert!(
                    observed.holds(),
                    "reconciliation reported corruption on a correct ledger: {observed:?}"
                );
                reads += 1;
                // A read that began after the first commit and ended before
                // the last one straddles at least one commit boundary.
                let after = written.load(std::sync::atomic::Ordering::Acquire);
                if before > 0 && after < WRITES {
                    overlapping += 1;
                }
                // Terminates on the writer's own progress rather than on a
                // completion flag, so at least one read always happens
                // whatever the scheduler does. A reader that never ran would
                // otherwise fail this test for timing rather than for the
                // defect it exists to catch.
                if after >= WRITES || reads > 10_000 {
                    break;
                }
            }
            (reads, overlapping)
        }
    });

    writers.await.unwrap();
    let (reads, overlapping) = reader.await.unwrap();
    assert!(reads > 0, "the reader must have run at all");
    assert!(
        overlapping > 0,
        "every read landed outside the write sequence, so nothing was raced: \
         {reads} reads, {overlapping} overlapping"
    );
    assert_conserved(&store).await;
}

/// Issue GL-56: usage recorded below the live leases' own usage is corruption to
/// report, not to panic on."""
///
/// The subtraction runs over two stored columns of a database this process
/// does not exclusively own, so it is the "surface it" case (INVARIANTS.md
/// GL-11), not a documented internal invariant a caller could not violate.
/// `MemoryStore` keeps its `expect` because there the counters are maintained
/// by one process under one lock, and the state is unrepresentable.
#[tokio::test]
async fn usage_below_the_live_lease_sum_fails_the_conservation_read() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;

    // The lease has spent 100 of its grant while the account's total says
    // nothing was ever spent — the shape a torn two-statement read produced
    // on a correct ledger, and which a restore or an external write can
    // produce on a real one.
    set_lease_column(&pool, lease.lease_id.0, "used", 100).await;

    let err = store
        .conservation(ACCOUNT)
        .await
        .expect_err("a read that cannot subtract must report, not panic");
    assert!(
        err.0.contains("exceeds recorded usage"),
        "the error must name the discrepancy it found; got: {err}"
    );
}

#[tokio::test]
async fn acquire_surfaces_negative_stored_balance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;
    set_account_column(&pool, "balance", -5).await;

    let err = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, AllocateError::Storage(e) if e.0.contains("account balance")),
        "corrupt balance must surface as storage corruption, got: {err}"
    );
}

#[tokio::test]
async fn reclaim_refuses_a_negative_remainder() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    // used > granted makes the remainder negative; recording it would shrink
    // the account's loss rather than account for the lease.
    sqlx::query("UPDATE tollgate_leases SET used = 600 WHERE lease_id = $1")
        .bind(lease.lease_id.0.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();

    let err = store.reclaim_expired(t(120)).await.unwrap_err();
    assert!(err.source.0.contains("reclaim remainder"), "got: {err}");
    assert!(err.committed.is_empty());
    // The transaction rolled back: the lease is unsettled and no loss landed.
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    sqlx::query("UPDATE tollgate_leases SET used = 0 WHERE lease_id = $1")
        .bind(lease.lease_id.0.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .settlement_loss,
        CostUnits::ZERO
    );
}

#[tokio::test]
async fn straggler_exceeding_recorded_loss_fails_ingest() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(470), t(10))
        .await
        .unwrap();
    let pool = corruption_pool().await;
    // Understate the recorded loss (10 < the lease's provisional 30) so the
    // straggler's settlement would drive the column negative.
    set_account_column(&pool, "settlement_loss", 10).await;

    let err = store
        .ingest(&[usage(&lease, 1, 30, 5)], t(11))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("settlement_loss underflow"),
        "got: {err}"
    );
    // The whole batch rolled back: nothing was billed.
    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );
}

/// A lease whose recorded consumption cannot fit its grant is corruption, not
/// an event that does not fit: a rejection is terminal, so answering one would
/// discard the charge for work that ran (INVARIANTS.md 11). Mirrors
/// `corrupt_lease_consumption_fails_ingest_without_rejecting` in the memory
/// backend.
#[tokio::test]
async fn corrupt_lease_consumption_fails_ingest_without_rejecting() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    let events = [usage(&lease, 1, 30, 5)];

    for (used, credited, named) in [
        (501, 0, "lease accounting exceeds grant"),
        (400, 101, "lease accounting exceeds grant"),
        (i64::MAX, 1, "lease accounting overflow"),
    ] {
        set_lease_column(&pool, lease.lease_id.0, "used", used).await;
        set_lease_column(&pool, lease.lease_id.0, "credited", credited).await;
        let error = store.ingest(&events, t(11)).await.unwrap_err();
        assert!(error.to_string().contains(named), "got: {error}");
        assert!(
            error.is_retryable(),
            "a repaired ledger accepts it: {error}"
        );
        assert_eq!(
            store.usage_recorded(ACCOUNT).await.unwrap(),
            CostUnits::ZERO
        );
    }

    // Exactly full is not corrupt: the event is the one that does not fit.
    set_lease_column(&pool, lease.lease_id.0, "credited", 0).await;
    set_lease_column(&pool, lease.lease_id.0, "used", 500).await;
    let report = store.ingest(&events, t(12)).await.unwrap();
    assert_eq!((report.accepted, report.rejected), (0, 1));

    // Repaired, the same event is billed: nothing claimed its request id.
    set_lease_column(&pool, lease.lease_id.0, "used", 0).await;
    let report = store.ingest(&events, t(12)).await.unwrap();
    assert_eq!((report.accepted, report.rejected), (1, 0));
}

/// Ingest refuses to add to a negative stored column, naming it, and records
/// nothing (INVARIANTS.md 11).
#[tokio::test]
async fn ingest_refuses_negative_stored_columns() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    let leased = [usage(&lease, 1, 30, 5)];
    let overage = [overage_usage(ACCOUNT, 2, 40, 5)];

    for (column, restore) in [("granted", 500), ("used", 0), ("credited", 0)] {
        set_lease_column(&pool, lease.lease_id.0, column, -1).await;
        let error = store.ingest(&leased, t(11)).await.unwrap_err();
        assert!(
            error.to_string().contains(&format!("lease {column}")),
            "got: {error}"
        );
        assert!(error.is_retryable(), "{error}");
        set_lease_column(&pool, lease.lease_id.0, column, restore).await;
    }
    for column in ["usage_recorded", "settlement_loss", "overage_recorded"] {
        set_account_column(&pool, column, -1).await;
        let error = store.ingest(&overage, t(11)).await.unwrap_err();
        assert!(
            error.to_string().contains(&format!("account {column}")),
            "got: {error}"
        );
        assert!(error.is_retryable(), "{error}");
        set_account_column(&pool, column, 0).await;
    }

    let report = store.ingest(&[leased[0], overage[0]], t(12)).await.unwrap();
    assert_eq!((report.accepted, report.duplicate), (2, 0));
    assert_conserved(&store).await;
}

/// The funding half of an overage charge overflows on its own only when the
/// stored column is already ahead of recorded usage. The batch is refused and
/// neither column moves.
#[tokio::test]
async fn an_overage_funding_overflow_alone_refuses_the_batch() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;
    set_account_column(&pool, "overage_recorded", i64::MAX).await;

    let error = store
        .ingest(&[overage_usage(ACCOUNT, 1, 1, 1)], t(1))
        .await
        .unwrap_err();

    assert!(
        error.to_string().contains("overage_recorded overflow"),
        "got: {error}"
    );
    assert!(!error.is_retryable());
    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );
    set_account_column(&pool, "overage_recorded", 0).await;
    assert_conserved(&store).await;
}

/// Make the database silently skip every `operation` on `table`, which is what
/// a rule added outside this store's migrations can do, or stop doing so.
async fn skip_writes(pool: &sqlx::PgPool, table: &str, operation: &str, skip: bool) {
    let statement = if skip {
        format!(
            "CREATE OR REPLACE FUNCTION tollgate_test_skip() RETURNS trigger
                 LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
             DROP TRIGGER IF EXISTS tollgate_test_skip ON {table};
             CREATE TRIGGER tollgate_test_skip BEFORE {operation} ON {table}
                 FOR EACH ROW EXECUTE FUNCTION tollgate_test_skip()"
        )
    } else {
        format!("DROP TRIGGER tollgate_test_skip ON {table}")
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
        .execute(pool)
        .await
        .unwrap();
}

/// A write the database accepts but does not perform is never reported as done:
/// ingest rolls the whole batch back as retryable, and a publication fails.
#[tokio::test]
async fn a_silently_skipped_write_is_never_reported_as_done() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    let events = [usage(&lease, 1, 30, 5)];
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();

    for (table, operation, named) in [
        (
            "tollgate_usage_events",
            "INSERT",
            "inserted 0 of 1 accepted usage rows",
        ),
        (
            "tollgate_leases",
            "UPDATE",
            "updated 0 of 1 locked lease rows",
        ),
        (
            "tollgate_accounts",
            "UPDATE",
            "updated 0 of 1 locked account rows",
        ),
    ] {
        skip_writes(&pool, table, operation, true).await;
        let outcome = store.ingest(&events, t(11)).await;
        skip_writes(&pool, table, operation, false).await;
        let error = outcome.unwrap_err();
        assert!(error.to_string().contains(named), "got: {error}");
        assert!(error.is_retryable(), "{error}");
        assert_eq!(
            store.conservation(ACCOUNT).await.unwrap().unwrap(),
            before,
            "{table}"
        );
    }
    let report = store.ingest(&events, t(12)).await.unwrap();
    assert_eq!((report.accepted, report.duplicate), (1, 0));

    let principal = Principal(115);
    skip_writes(&pool, "tollgate_snapshots", "INSERT", true).await;
    let outcome = AdminStore::publish_snapshot(
        &*store,
        principal,
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await;
    skip_writes(&pool, "tollgate_snapshots", "INSERT", false).await;
    assert!(
        matches!(&outcome, Err(PublishSnapshotError::Storage(error))
            if error.0.contains("disappeared during publication")),
        "got: {outcome:?}"
    );
    assert!(matches!(
        store.snapshot(principal).await.unwrap(),
        SnapshotResolution::Unknown
    ));
}

/// A stored digest of the wrong length is never padded or truncated into one:
/// the row is withheld from the feed and the others are served. A negative
/// feed revision orders nothing, so the whole page is an error.
#[tokio::test]
async fn a_wrong_length_digest_is_withheld_and_a_negative_revision_refused() {
    use tollgate_store::KeySource;
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    for id in 1..=2_u128 {
        store.insert_key(key(id, id, id as u8, None)).await.unwrap();
    }
    let pool = corruption_pool().await;
    let limit = NonZeroUsize::new(8).unwrap();
    let healthy = store.active_keys_page(t(100), None, limit).await.unwrap();

    for length in [31_usize, 33] {
        let dropped = suspend_checks(&pool, "tollgate_credential_keys", "digest", None).await;
        let mut digest = vec![0_u8; length];
        digest[..16].copy_from_slice(&1_u128.to_be_bytes());
        sqlx::query("UPDATE tollgate_credential_keys SET digest = $1 WHERE key_id = $2")
            .bind(digest)
            .bind(1_u128.to_be_bytes().to_vec())
            .execute(&pool)
            .await
            .unwrap();
        restore_checks(&pool, "tollgate_credential_keys", dropped).await;

        let page = store.active_keys_page(t(100), None, limit).await.unwrap();
        assert_eq!(
            page.records().iter().map(|k| k.key_id).collect::<Vec<_>>(),
            vec![KeyId(2)],
            "{length}"
        );
        assert_eq!(page.unreadable().key_ids, vec![KeyId(1)], "{length}");
    }

    let revision: i64 =
        sqlx::query_scalar("SELECT revision FROM tollgate_credential_revision WHERE singleton")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(revision > healthy.revision() as i64);
    let dropped = suspend_checks(&pool, "tollgate_credential_revision", "revision", None).await;
    sqlx::query("UPDATE tollgate_credential_revision SET revision = -1")
        .execute(&pool)
        .await
        .unwrap();
    let outcome = store.active_keys_page(t(100), None, limit).await;
    sqlx::query("UPDATE tollgate_credential_revision SET revision = $1")
        .bind(revision)
        .execute(&pool)
        .await
        .unwrap();
    restore_checks(&pool, "tollgate_credential_revision", dropped).await;
    let error = outcome.unwrap_err();
    assert!(
        error.0.contains("credential revision is negative"),
        "got: {error}"
    );
}

#[tokio::test]
async fn acquire_surfaces_nonpositive_stored_fence() {
    for invalid in [-1, 0] {
        let _guard = DB_LOCK.lock().await;
        let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
            return;
        };
        let pool = corruption_pool().await;
        set_account_column(&pool, "next_fence", invalid).await;

        let err = store
            .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, AllocateError::Storage(e) if e.0.contains("fencing token")),
            "corrupt fence must surface as storage corruption, got: {err}"
        );
    }
}

#[tokio::test]
async fn release_and_ingest_surface_nonpositive_stored_fence() {
    for invalid in [-1, 0] {
        let _guard = DB_LOCK.lock().await;
        let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
            return;
        };
        let lease = store
            .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
            .await
            .unwrap()
            .grant;
        let pool = corruption_pool().await;
        set_lease_column(&pool, lease.lease_id.0, "fencing_token", invalid).await;

        // A corrupt stored fence is a storage error, not a Fenced rejection that
        // misattributes the cause to the caller.
        let err = store
            .release(lease.lease_id, lease.fencing_token, CostUnits(500), t(1))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, AllocateError::Storage(e) if e.0.contains("fencing token")),
            "got: {err}"
        );

        let err = store
            .ingest(&[usage(&lease, 1, 10, 2)], t(2))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("fencing token"), "got: {err}");
    }
}

#[tokio::test]
async fn checked_ledger_columns_reject_negative_writes() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let event = usage(&lease, 1, 0, 0);
    store.ingest(&[event], t(0)).await.unwrap();
    let pool = corruption_pool().await;

    let account_columns = [
        "deposited",
        "balance",
        "usage_recorded",
        "settlement_loss",
        "overage_recorded",
        "next_fence",
        "allowance_balance",
        "expired",
        "budget_allowance",
        "restored",
        "overage_forgiven",
    ]
    .map(|c| ("tollgate_accounts", c, "account_id", account_bytes()));
    let lease_columns = [
        "fencing_token",
        "granted",
        "used",
        "credited",
        "from_allowance",
        "restored",
        "restored_topup",
    ]
    .map(|c| {
        (
            "tollgate_leases",
            c,
            "lease_id",
            lease.lease_id.0.to_be_bytes().to_vec(),
        )
    });
    let usage_columns = ["units", "fencing_token"].map(|column| {
        (
            "tollgate_usage_events",
            column,
            "request_id",
            event.request_id.0.to_be_bytes().to_vec(),
        )
    });
    for (table, column, id_column, id) in account_columns
        .into_iter()
        .chain(lease_columns)
        .chain(usage_columns)
    {
        // Only the column's own guard is left standing. A negative balance
        // also violates `allowance_balance <= balance`, and whichever of the
        // two PostgreSQL happened to evaluate first would decide the message —
        // so the cross-column checks step aside and the assertion stays about
        // the one constraint this test is named for.
        let suffix = if matches!(column, "next_fence" | "fencing_token") {
            "positive"
        } else {
            "nonneg"
        };
        let nonneg = format!("{table}_{column}_{suffix}");
        let dropped = suspend_checks(&pool, table, column, Some(&nonneg)).await;
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET {column} = -1 WHERE {id_column} = $1"
        )))
        .bind(id)
        .execute(&pool)
        .await;
        // Restored before the assertion, never after. The suite shares one
        // database across every test, so a panic between the drop and the
        // restore would leave the schema missing a constraint for the rest of
        // the run — and the failures that followed would point at the wrong
        // code entirely.
        restore_checks(&pool, table, dropped).await;
        let err = result.expect_err("a negative write must be refused");
        assert!(
            err.to_string().contains(&nonneg),
            "negative {table}.{column} write must violate its CHECK constraint, got: {err}"
        );
    }
}

#[tokio::test]
async fn zero_fences_are_refused_in_every_persisted_capability() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(lease.fencing_token, FencingToken(1));
    let event = usage(&lease, 1, 0, 0);
    store
        .ingest(&[event, overage_usage(ACCOUNT, 2, 0, 0)], t(0))
        .await
        .unwrap();
    let pool = corruption_pool().await;
    for (table, column, id_column, id) in [
        (
            "tollgate_accounts",
            "next_fence",
            "account_id",
            account_bytes(),
        ),
        (
            "tollgate_leases",
            "fencing_token",
            "lease_id",
            lease.lease_id.0.to_be_bytes().to_vec(),
        ),
        (
            "tollgate_usage_events",
            "fencing_token",
            "request_id",
            event.request_id.0.to_be_bytes().to_vec(),
        ),
    ] {
        let error = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET {column} = 0 WHERE {id_column} = $1"
        )))
        .bind(id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().constraint(),
            Some(format!("{table}_{column}_positive").as_str())
        );
    }
    let second = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(1))
        .await
        .unwrap()
        .grant;
    assert_eq!(second.fencing_token, FencingToken(2));
    assert_conserved(&store).await;
}

/// The cross-column guards GL-97 added: the allowance portion is part of the
/// balance, and a lease's allowance funding part of its grant. Neither is
/// derivable from a per-column check, and a split that drifts is exactly how
/// an account would come to expire units it never had.
#[tokio::test]
async fn the_allowance_split_cannot_exceed_what_it_is_part_of() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(10), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;

    for (table, column, id_column, id, value, constraint) in [
        (
            "tollgate_accounts",
            "allowance_balance",
            "account_id",
            account_bytes(),
            1_000,
            "tollgate_accounts_allowance_within_balance",
        ),
        (
            "tollgate_leases",
            "from_allowance",
            "lease_id",
            lease.lease_id.0.to_be_bytes().to_vec(),
            1_000,
            "tollgate_leases_from_allowance_within_grant",
        ),
    ] {
        let err = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET {column} = $1 WHERE {id_column} = $2"
        )))
        .bind(value)
        .bind(id)
        .execute(&pool)
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains(constraint),
            "{table}.{column} beyond its whole must violate {constraint}, got: {err}"
        );
    }
}

// ---- unified account suspension (GL-51) -------------------------------------
//
// Mirrors `store_suite`'s section scenario for scenario. This is where the
// generated `account_id` column and the `jsonb_set` republish are actually
// exercised: the memory backend can find an account's snapshots by scanning,
// while PostgreSQL has to have been given a way to ask.

/// Mirrors `store_suite::account_snapshot`.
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

async fn status_of(store: &PostgresStore, principal: Principal) -> (AccountStatus, Generation) {
    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("principal {principal} must be present");
    };
    (snapshot.status, snapshot.generation)
}

async fn publish(store: &PostgresStore, principal: Principal, snapshot: AccountSnapshot) {
    AdminStore::publish_snapshot(store, principal, publishable(Arc::new(snapshot)))
        .await
        .unwrap();
}

/// Mirrors `store_suite::suspending_an_account_stops_leases_and_republishes_its_snapshots`.
#[tokio::test]
async fn suspending_an_account_stops_leases_and_republishes_its_snapshots() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let first = Principal(10);
    let second = Principal(11);
    for principal in [first, second] {
        publish(
            &store,
            principal,
            account_snapshot(ACCOUNT, 3, AccountStatus::Active),
        )
        .await;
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

/// Mirrors `store_suite::suspension_republishes_only_the_suspended_accounts_snapshots`.
#[tokio::test]
async fn suspension_republishes_only_the_suspended_accounts_snapshots() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
    publish(
        &store,
        mine,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;
    publish(
        &store,
        theirs,
        account_snapshot(other_account, 7, AccountStatus::Active),
    )
    .await;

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

/// Mirrors `store_suite::suspending_an_account_does_not_resurrect_revoked_principals`.
#[tokio::test]
async fn suspending_an_account_does_not_resurrect_revoked_principals() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let live = Principal(10);
    let revoked = Principal(11);
    for principal in [live, revoked] {
        publish(
            &store,
            principal,
            account_snapshot(ACCOUNT, 3, AccountStatus::Active),
        )
        .await;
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

/// Mirrors `store_suite::reactivating_an_account_restores_admission_and_bumps_generations`.
#[tokio::test]
async fn reactivating_an_account_restores_admission_and_bumps_generations() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;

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

/// Mirrors `store_suite::a_closed_account_cannot_be_reactivated`.
#[tokio::test]
async fn a_closed_account_cannot_be_reactivated() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;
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

/// Mirrors `store_suite::a_capacity_class_change_republishes_every_live_snapshot`.
///
/// Free on the memory side; not here. This one goes through `jsonb_set` and a
/// `FOR UPDATE` lock, and the JSON key it patches did not exist before GL-99 —
/// so this is also where the migration's own note is checked: a pre-GL-99
/// document has SQL NULL at that key, `IS DISTINCT FROM` matches it, and the
/// first change rewrites every row exactly once.
#[tokio::test]
async fn a_capacity_class_change_republishes_every_live_snapshot() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
        assert_eq!(snapshot.status, AccountStatus::Active);
    }

    // The stored document is what a later reader decodes, so its shape is the
    // contract rather than the Rust value that happened to round-trip.
    let pool = corruption_pool().await;
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT snapshot FROM tollgate_snapshots WHERE principal = $1")
            .bind(first.0.to_be_bytes().to_vec())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored["capacity_class"],
        serde_json::Value::String("BestEffort".to_owned())
    );
}

/// Mirrors `store_suite::repeating_a_capacity_class_change_publishes_nothing_new`.
#[tokio::test]
async fn repeating_a_capacity_class_change_publishes_nothing_new() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(snapshot.generation, Generation(4));
}

/// Mirrors `store_suite::a_capacity_class_change_does_not_resurrect_revoked_principals`.
///
/// The backends reach the same verdict by different mechanisms — memory skips
/// tombstones because they have lost their account attribution, PostgreSQL by
/// `deleted = FALSE` with the JSON still present — which is exactly what a
/// mirrored test is for.
#[tokio::test]
async fn a_capacity_class_change_does_not_resurrect_revoked_principals() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(change.outcome.republished, 1);
    assert!(matches!(
        store.snapshot(revoked).await.unwrap(),
        SnapshotResolution::Revoked { .. }
    ));
}

/// Mirrors `store_suite::a_publish_contradicting_the_ledger_class_is_refused`.
#[tokio::test]
async fn a_publish_contradicting_the_ledger_class_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let mut snapshot = account_snapshot(ACCOUNT, 3, AccountStatus::Active);
    snapshot.capacity_class = CapacityClass::BestEffort;
    let error =
        AdminStore::publish_snapshot(&*store, Principal(10), publishable(Arc::new(snapshot)))
            .await
            .expect_err("a publish may not change the account's class");
    assert!(matches!(
        error,
        PublishSnapshotError::CapacityClassMismatch {
            ledger: CapacityClass::Assured,
            submitted: CapacityClass::BestEffort,
        }
    ));
}

/// Mirrors `store_suite::a_publish_matching_a_reclassified_ledger_is_accepted`.
///
/// This is the only test in either suite that decodes a stored `BestEffort`.
/// Mutation testing is what made that visible: `decode_capacity_class`'s
/// `BestEffort` arm could be replaced with `false` — turning every
/// best-effort account's publish into "unrecognized capacity class" — and the
/// whole class suite stayed green, because every other scenario either writes
/// the column without reading it or reads an `Assured` one.
#[tokio::test]
async fn a_publish_matching_a_reclassified_ledger_is_accepted() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();

    let mut matching = account_snapshot(ACCOUNT, 3, AccountStatus::Active);
    matching.capacity_class = CapacityClass::BestEffort;
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(matching)))
        .await
        .expect("a publish carrying the ledger's current class is accepted");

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
/// This is the class sibling of `creating_a_suspended_account_denies_from_birth`,
/// and mirrors `store_suite::an_account_can_be_born_best_effort`.
#[tokio::test]
async fn an_account_can_be_born_best_effort() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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

/// Mirrors `store_suite::a_capacity_class_change_that_cannot_republish_moves_neither_record`,
/// the class sibling of `a_status_change_that_cannot_republish_moves_neither_record`.
///
/// The two transitions share one republish routine, so the *plan-before-apply*
/// rule is proved once for both; what this adds is that the class change's own
/// ledger write is inside that atomicity rather than beside it. Writing the
/// column and then republishing would leave a best-effort account with assured
/// snapshots behind an overflow — the divergence INVARIANTS.md GL-22 forbids,
/// reached from inside the mechanism that exists to prevent it.
#[tokio::test]
async fn a_capacity_class_change_that_cannot_republish_moves_neither_record() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    // `BIGINT`'s ceiling, not `u64::MAX`: `publish_snapshot` refuses anything
    // above it, exactly as the status mirror notes.
    let ceiling = i64::MAX as u64;
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, ceiling, AccountStatus::Active),
    )
    .await;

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
        (CapacityClass::Assured, Generation(ceiling)),
        "the snapshot half did not move"
    );

    // And neither did the ledger: a publish carrying `Assured` is still the
    // one that matches, which is only true if the column rolled back.
    publish(
        &store,
        Principal(11),
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;
}

/// A class change reports the rows it changed but could not decode, exactly as
/// a status change does.
///
/// The same reasoning as `a_status_change_reports_and_withdraws_rows_it_cannot_
/// decode`, and the same defect family: the account-wide mutation was mirrored
/// from status, so its partial-result witness belongs to both. Mutation testing
/// showed the class change's counts could be wrong with every class scenario
/// green while none of them planted a row that cannot decode.
///
/// Memory has no mirror, for the reason the status test gives: it holds
/// validated snapshots rather than encoded ones, so `unreadable` is
/// structurally zero there.
#[tokio::test]
async fn a_capacity_class_change_reports_and_withdraws_rows_it_cannot_decode() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let readable = Principal(62);
    let undecodable = Principal(63);
    publish(
        &store,
        readable,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;

    // `rate_burst_units` below the worst quote, so `PublishableSnapshot::try_new`
    // refuses it on read — the same row the status test plants, for the same
    // reason: it has to go in behind the API, because the API is what rejects it.
    let pool = corruption_pool().await;
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 3, $2, FALSE)",
    )
    .bind(undecodable.0.to_be_bytes().to_vec())
    .bind(serde_json::json!({
        "account_id": ACCOUNT.0,
        "key_id": null,
        "generation": 3,
        "status": "Active",
        "valid_until": "2100-01-01T00:00:00Z",
        "permissions": 1,
        "limits": {
            "max_items_per_request": 64,
            "rate_units_per_second": 1000,
            "rate_burst_units": 113
        },
        "cost_table": { "fixed_request": 50, "minimum_charge": 50, "weights": [1] }
    }))
    .execute(&pool)
    .await
    .unwrap();

    let mut updates = store.subscribe();
    let change = AdminStore::set_capacity_class(&*store, ACCOUNT, CapacityClass::BestEffort)
        .await
        .unwrap();

    assert_eq!(
        (change.outcome.republished, change.outcome.unreadable),
        (2, 1),
        "both rows changed durably; one of them could not be decoded"
    );

    assert_pushed_readable_and_unreadable(&mut updates, readable, undecodable);

    let SnapshotResolution::Present(snapshot) = store.snapshot(readable).await.unwrap() else {
        panic!("the readable snapshot must still be present");
    };
    assert_eq!(snapshot.capacity_class, CapacityClass::BestEffort);
    assert_eq!(snapshot.generation, Generation(4));
    assert_unreadable(&store, undecodable, Generation(4)).await;
}

/// Exactly two pushes, in principal order: the row that decodes as present and
/// the one that does not as unreadable, each at its new generation.
fn assert_pushed_readable_and_unreadable(
    updates: &mut tokio::sync::broadcast::Receiver<SnapshotPush>,
    readable: Principal,
    undecodable: Principal,
) {
    let first = updates
        .try_recv()
        .expect("the readable principal is pushed");
    assert_eq!(first.principal, readable);
    assert!(matches!(
        first.resolution,
        SnapshotResolution::Present(snapshot) if snapshot.generation == Generation(4)
    ));
    let second = updates
        .try_recv()
        .expect("the undecodable principal is pushed too");
    assert_eq!(second.principal, undecodable);
    assert!(matches!(
        second.resolution,
        SnapshotResolution::Unreadable {
            generation: Generation(4)
        }
    ));
    assert!(updates.try_recv().is_err(), "and nothing else");
}

/// Mirrors `store_suite::reclassifying_an_unknown_or_closed_account_is_refused`.
#[tokio::test]
async fn reclassifying_an_unknown_or_closed_account_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

/// A stored class the `CHECK` constraint should have made impossible is
/// refused on read, never defaulted to `Assured`. Admitting corruption as the
/// permissive class would turn a bad row into free capacity — the rule
/// `decode_status` follows for status, applied to the class.
///
/// The publish path is where the decoder runs, and deliberately so.
/// `set_capacity_class` *writes* the column and never reads the old value, so
/// it repairs a corrupt row rather than refusing to touch it; it is
/// `publish_snapshot`, which must compare the submitted class against the
/// ledger's, that has to decode what is stored.
#[tokio::test]
async fn an_unrecognized_stored_capacity_class_is_refused_on_publish() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let pool = corruption_pool().await;
    let dropped = suspend_checks(&pool, "tollgate_accounts", "capacity_class", None).await;
    sqlx::query("UPDATE tollgate_accounts SET capacity_class = $2 WHERE account_id = $1")
        .bind(account_bytes())
        .bind("Preferred")
        .execute(&pool)
        .await
        .unwrap();

    let error = AdminStore::publish_snapshot(
        &*store,
        Principal(10),
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            3,
            AccountStatus::Active,
        ))),
    )
    .await
    .expect_err("an unrecognized stored class must not decode");
    assert!(
        format!("{error}").contains("unrecognized capacity class"),
        "expected a decode refusal, got {error}"
    );

    restore_checks(&pool, "tollgate_accounts", dropped).await;
}

/// Mirrors `store_suite::repeating_a_status_change_publishes_nothing_new`.
#[tokio::test]
async fn repeating_a_status_change_publishes_nothing_new() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;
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

/// Mirrors `store_suite::a_status_change_pushes_every_republished_principal`.
#[tokio::test]
async fn a_status_change_pushes_every_republished_principal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let first = Principal(10);
    let second = Principal(11);
    let revoked = Principal(12);
    for principal in [first, second, revoked] {
        publish(
            &store,
            principal,
            account_snapshot(ACCOUNT, 3, AccountStatus::Active),
        )
        .await;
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

/// Mirrors `store_suite::a_capacity_class_change_pushes_every_republished_principal`.
#[tokio::test]
async fn a_capacity_class_change_pushes_every_republished_principal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let first = Principal(10);
    let second = Principal(11);
    let revoked = Principal(12);
    for principal in [first, second, revoked] {
        publish(
            &store,
            principal,
            account_snapshot(ACCOUNT, 3, AccountStatus::Active),
        )
        .await;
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

/// Mirrors `store_suite::publishing_a_snapshot_that_contradicts_the_ledger_is_refused`.
#[tokio::test]
async fn publishing_a_snapshot_that_contradicts_the_ledger_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
                AccountStatus::Active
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

    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 3, AccountStatus::Suspended),
    )
    .await;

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

/// The dual-representation trap, exercised end to end (GL-51).
///
/// `StoredId` writes an id that fits `u64` as a JSON *number* and anything
/// larger as a 32-hex *string*, so the derived `account_id` column has to
/// handle both. A predicate that matched only one spelling would silently skip
/// half an account's credentials — this issue's own defect, one layer down.
/// Asserted through behaviour rather than by reading the column, so it stays
/// true whichever way the column is derived.
#[tokio::test]
async fn the_account_column_is_derived_for_both_stored_id_spellings() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    // Above u64::MAX, so `StoredId` spells it as a string; and one in the
    // legacy u64 range, spelled as a number.
    let high_account = AccountId((1u128 << 127) | 5);
    let legacy_account = AccountId(u128::from(u64::MAX));
    for account in [high_account, legacy_account] {
        AdminStore::create_account(
            &*store,
            AccountConfig {
                account_id: account,
                initial_balance: CostUnits(1_000),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    let high_principal = Principal(30);
    let legacy_principal = Principal(31);
    publish(
        &store,
        high_principal,
        account_snapshot(high_account, 3, AccountStatus::Active),
    )
    .await;
    publish(
        &store,
        legacy_principal,
        account_snapshot(legacy_account, 3, AccountStatus::Active),
    )
    .await;

    for (account, principal) in [
        (high_account, high_principal),
        (legacy_account, legacy_principal),
    ] {
        AdminStore::set_account_status(&*store, account, AccountStatus::Suspended)
            .await
            .unwrap();
        assert_eq!(
            status_of(&store, principal).await,
            (AccountStatus::Suspended, Generation(4)),
            "the status change must reach {account}, whichever way its id is spelled"
        );
    }
}

/// Every `AccountStatus` variant survives the ledger column, so the SQL CHECK
/// constraint and `AccountStatus::as_str` cover the same three values.
///
/// The Rust side is pinned by `account_status_text_matches_its_serde_spelling`;
/// this is the half that only a real database can answer. A variant the CHECK
/// rejected would fail here rather than in production, and a spelling drift
/// between the two would show up as a constraint violation on write.
#[tokio::test]
async fn every_account_status_variant_round_trips_the_status_column() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;

    // Active last would be refused out of Closed, so walk the reachable order
    // and let the terminal one end it.
    for (step, status) in [
        AccountStatus::Suspended,
        AccountStatus::Active,
        AccountStatus::Closed,
    ]
    .into_iter()
    .enumerate()
    {
        AdminStore::set_account_status(&*store, ACCOUNT, status)
            .await
            .unwrap_or_else(|e| panic!("{status:?} must be storable: {e}"));
        let (stored, _) = status_of(&store, principal).await;
        assert_eq!(
            stored, status,
            "step {step}: {status:?} must round-trip the ledger column and the JSONB"
        );
    }
}

/// A status column outside the vocabulary is a storage error, never a silent
/// default to `Active`. Corruption must not be served as service — the rule
/// INVARIANTS.md GL-11 applies to the ledger's numbers, applied to its status.
#[tokio::test]
async fn an_unrecognized_status_column_is_a_storage_error() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let pool = corruption_pool().await;
    // The CHECK constraint is what normally makes this unrepresentable, so it
    // has to be dropped to plant the value at all — which is itself the
    // evidence that the constraint covers the vocabulary.
    //
    // Restored *before* the assertions, and dropped with IF EXISTS, following
    // `plant_value`. These tests share one database, so a helper that only
    // restores on the happy path leaves every later run broken — which is
    // exactly what happened when a mutant made the assertion below fail.
    sqlx::raw_sql(
        "ALTER TABLE tollgate_accounts DROP CONSTRAINT IF EXISTS tollgate_accounts_status_known",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE tollgate_accounts SET status = 'Bogus' WHERE account_id = $1")
        .bind(account_bytes())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "ALTER TABLE tollgate_accounts ADD CONSTRAINT tollgate_accounts_status_known \
         CHECK (status IN ('Active', 'Suspended', 'Closed')) NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();

    let error = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap_err();
    assert!(
        matches!(error, AllocateError::Storage(_)),
        "an unrecognized status must surface, not be read as Active: {error:?}"
    );
}

/// Mirrors `store_suite::a_status_change_that_cannot_republish_moves_neither_record`.
///
/// The ceiling differs by backend — `u64::MAX` in memory, `BIGINT`'s `i64::MAX`
/// here, since `publish_snapshot` refuses anything above it — but the pinned
/// behaviour is identical: a transition that cannot republish moves neither
/// record. Here the transaction is what guarantees it; in memory it is the
/// plan-then-apply split.
#[tokio::test]
async fn a_status_change_that_cannot_republish_moves_neither_record() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(10);
    let ceiling = i64::MAX as u64;
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, ceiling, AccountStatus::Active),
    )
    .await;

    let error = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap_err();
    assert!(
        matches!(error, SetStatusError::Storage(_)),
        "an unrepublishable snapshot surfaces, rather than being skipped: {error:?}"
    );

    assert_eq!(
        status_of(&store, principal).await,
        (AccountStatus::Active, Generation(ceiling)),
        "the snapshot half did not move"
    );
    store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .expect("and neither did the ledger half");
}

/// A status change reports the rows it changed but could not push, rather than
/// letting a partial result look like a clean one.
///
/// The republish deliberately does not fail whole over one corrupt credential:
/// that row was already unreadable before the transition touched it, and
/// refusing to suspend an account because of it is the worse outcome. But the
/// row *did* change durably and cannot be decoded until it is published again —
/// which is exactly the "partial data is surfaced, never silently absorbed"
/// case, and why `StatusChange::unreadable` exists. It is pushed and pulled as
/// unreadable; what an instance does with that is witnessed by
/// `an_unreadable_principal_is_withdrawn_from_every_instance_until_repaired` in
/// the client's snapshot-manager suite.
///
/// Mutation testing is what caught this being untested: `unreadable += 1` could
/// be flipped to `-=` or `*=` and every other scenario stayed green, because
/// none of them plants a row that cannot decode.
///
/// Memory has no mirror: it holds validated snapshots rather than encoded ones,
/// so an undecodable record is unrepresentable there and `unreadable` is
/// structurally zero.
#[tokio::test]
async fn a_status_change_reports_and_withdraws_rows_it_cannot_decode() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let readable = Principal(60);
    let undecodable = Principal(61);
    publish(
        &store,
        readable,
        account_snapshot(ACCOUNT, 3, AccountStatus::Active),
    )
    .await;

    // `rate_burst_units` below the worst quote, so `PublishableSnapshot::try_new`
    // refuses it on read — the same shape `legacy_invalid_snapshot_is_rejected_on_read`
    // plants. It has to go in behind the API, because the API is what rejects it.
    let pool = corruption_pool().await;
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 3, $2, FALSE)",
    )
    .bind(undecodable.0.to_be_bytes().to_vec())
    .bind(serde_json::json!({
        "account_id": ACCOUNT.0,
        "key_id": null,
        "generation": 3,
        "status": "Active",
        "valid_until": "2100-01-01T00:00:00Z",
        "permissions": 1,
        "limits": {
            "max_items_per_request": 64,
            "rate_units_per_second": 1000,
            "rate_burst_units": 113
        },
        "cost_table": { "fixed_request": 50, "minimum_charge": 50, "weights": [1] }
    }))
    .execute(&pool)
    .await
    .unwrap();

    let mut updates = store.subscribe();
    let change = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();

    assert_eq!(
        (change.outcome.republished, change.outcome.unreadable),
        (2, 1),
        "both rows changed durably; one of them could not be decoded"
    );

    assert_pushed_readable_and_unreadable(&mut updates, readable, undecodable);

    // The undecodable row still changed: it is suspended in the ledger's sense,
    // and a pull says at which generation it cannot be read.
    assert_eq!(
        status_of(&store, readable).await,
        (AccountStatus::Suspended, Generation(4))
    );
    assert_unreadable(&store, undecodable, Generation(4)).await;

    // Publishing a valid snapshot above the restamped generation repairs it.
    publish(
        &store,
        undecodable,
        account_snapshot(ACCOUNT, 5, AccountStatus::Suspended),
    )
    .await;
    let SnapshotResolution::Present(repaired) = store.snapshot(undecodable).await.unwrap() else {
        panic!("the repaired snapshot must be readable");
    };
    assert_eq!(
        (repaired.status, repaired.generation),
        (AccountStatus::Suspended, Generation(5))
    );
}

/// A row whose column and JSONB generation disagree resolves from the column,
/// on both branches (GL-54).
///
/// No writer in this repository can produce such a row — the copies were kept
/// equal by caller discipline, not by construction — so this plants one the way
/// the corruption block plants every other impossible state. It is what an
/// existing database's rows look like from the reader's point of view once the
/// writer stops maintaining the JSONB copy: a vestigial key that must be
/// ignored.
///
/// Before GL-54 the same row answered *two different generations* depending on
/// which branch you reached: the live read decoded 1 from the JSONB, while
/// revoking it reported 7 from the column. Making the two branches agree is the
/// point of the change, and this is the test that says so.
#[tokio::test]
async fn a_vestigial_jsonb_generation_is_ignored_in_favour_of_the_column() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let principal = Principal(70);
    let pool = corruption_pool().await;
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 7, $2, FALSE)",
    )
    .bind(principal.0.to_be_bytes().to_vec())
    .bind(serde_json::json!({
        "account_id": ACCOUNT.0,
        "key_id": null,
        "generation": 1,
        "status": "Active",
        "valid_until": "2100-01-01T00:00:00Z",
        "permissions": 1,
        "limits": {
            "max_items_per_request": 64,
            "rate_units_per_second": 1000,
            "rate_burst_units": 1000
        },
        "cost_table": { "fixed_request": 50, "minimum_charge": 50, "weights": [1] }
    }))
    .execute(&pool)
    .await
    .unwrap();

    let SnapshotResolution::Present(live) = store.snapshot(principal).await.unwrap() else {
        panic!("the planted row is live");
    };
    assert_eq!(
        live.generation,
        Generation(7),
        "the live read resolves from the column, not the vestigial JSONB key"
    );

    // And the tombstone branch, which always read the column, still agrees --
    // that agreement is what did not exist before.
    AdminStore::remove_snapshot(&*store, principal)
        .await
        .unwrap();
    assert!(
        matches!(
            store.snapshot(principal).await.unwrap(),
            SnapshotResolution::Revoked {
                generation: Generation(7)
            }
        ),
        "both branches report the same generation for the same row"
    );
}

/// Mirrors `overage_usage_is_billed_and_funds_itself` in the memory suite.
#[tokio::test]
async fn overage_usage_is_billed_and_funds_itself() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(before.overage_recorded, CostUnits::ZERO);

    let report = store
        .ingest(&[overage_usage(ACCOUNT, 1, 40, 1)], t(1))
        .await
        .unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (1, 0, 0)
    );

    let after = store.conservation(ACCOUNT).await.unwrap().unwrap();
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
    assert_eq!(store.usage_recorded(ACCOUNT).await.unwrap(), CostUnits(40));
}

/// A fallback happens *because* the lease's usability window lapsed, and the
/// receipt it held returns to the lease: the lease never funded that work. So
/// the bill names no lease capability. A leased-sourced bill for the same work
/// would claim lease units the settlement already accounted for: credited by
/// a release, where it is rejected and the charge is lost, or forfeited at
/// reclaim (GL-136), where it would bill the work against loss it did not cause.
/// The overage-sourced bill is accepted and funds itself either way.
#[tokio::test]
async fn a_commit_time_fallback_is_ingested_as_overage_after_its_lease_settles() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );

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

    let after = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(after.settled_usage, CostUnits(60), "the work is billed");
    assert_eq!(after.overage_recorded, CostUnits(60), "and it is funded");
    assert_eq!(
        after.settlement_loss, swept.units,
        "the swept lease's forfeit is untouched by the fallback's bill"
    );
    assert!(after.holds(), "conservation violated: {after:?}");
    assert_conserved(&store).await;
}

/// Mirrors `overage_usage_for_an_unknown_account_is_rejected`.
///
/// The backends reach the same verdict by different routes: memory looks the
/// account up directly, while this one probes for existence before
/// classification because a leased event proves its account exists by
/// resolving a lease row and an overage event has no such proof.
#[tokio::test]
async fn overage_usage_for_an_unknown_account_is_rejected() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let report = store
        .ingest(&[overage_usage(AccountId(u128::MAX), 1, 40, 1)], t(1))
        .await
        .unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 0, 1)
    );
    assert_conserved(&store).await;
}

/// Mirrors `an_overage_replay_is_idempotent`.
#[tokio::test]
async fn an_overage_replay_is_idempotent() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let event = overage_usage(ACCOUNT, 1, 40, 1);
    assert_eq!(store.ingest(&[event], t(1)).await.unwrap().accepted, 1);
    let report = store.ingest(&[event, event], t(2)).await.unwrap();
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 2, 0)
    );
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .overage_recorded,
        CostUnits(40),
        "a replay bills once, so it funds once"
    );
    assert_conserved(&store).await;
}

/// Mirrors `overage_accounting_overflow_is_surfaced` in the memory suite.
///
/// This backend's domain is `i64` rather than `u64` — the ledger columns are
/// `BIGINT` — so the top of the domain is `i64::MAX`. The verdict is the same
/// one for the same reason: an unrepresentable total is corruption of a
/// monotonic column, surfaced as a store error rather than wrapped, and the
/// whole batch rolls back so neither column moves.
#[tokio::test]
async fn overage_accounting_overflow_is_surfaced() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let ceiling = u64::try_from(i64::MAX).unwrap();
    assert_eq!(
        store
            .ingest(&[overage_usage(ACCOUNT, 1, ceiling, 1)], t(1))
            .await
            .unwrap()
            .accepted,
        1
    );
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(before.overage_recorded, CostUnits(ceiling));

    let error = store
        .ingest(&[overage_usage(ACCOUNT, 2, 1, 2)], t(2))
        .await
        .expect_err("a total that cannot be represented must be surfaced");
    assert!(
        error.to_string().contains("overflow"),
        "unexpected error: {error}"
    );

    assert!(
        !error.is_retryable(),
        "a monotonic overflow cannot recover on retry"
    );

    let after = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        (after.overage_recorded, after.settled_usage),
        (before.overage_recorded, before.settled_usage),
        "a rolled-back batch moves neither column"
    );
}

/// Mirrors `settlement_is_unaffected_by_an_account_carrying_overage`.
///
/// This backend is where the failure would have been worst: a negative
/// reclaim credit aborts the sweep transaction, and it would abort again on
/// every retry, so the account's expired leases would never be reclaimed.
#[tokio::test]
async fn settlement_is_unaffected_by_an_account_carrying_overage() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    store
        .release(
            released.lease_id,
            released.fencing_token,
            CostUnits(200),
            t(2),
        )
        .await
        .unwrap();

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

    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(conservation.overage_recorded, CostUnits(90));
    assert!(
        conservation.holds(),
        "conservation violated: {conservation:?}"
    );
}

/// A row with half a capability satisfies neither ingest path, and the schema
/// makes it unrepresentable — the storage half of `UsageSource`'s guarantee.
#[tokio::test]
async fn a_usage_row_cannot_carry_half_a_capability() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let pool = corruption_pool().await;
    for (request, lease_id, fencing_token) in [
        (901u128, Some(7u128.to_be_bytes().to_vec()), None::<i64>),
        (902u128, None::<Vec<u8>>, Some(3i64)),
    ] {
        let error = sqlx::query(
            "INSERT INTO tollgate_usage_events
             (request_id, account_id, lease_id, fencing_token, units, occurred_at_us)
             VALUES ($1, $2, $3, $4, 1, 0)",
        )
        .bind(request.to_be_bytes().to_vec())
        .bind(account_bytes())
        .bind(&lease_id)
        .bind(fencing_token)
        .execute(&pool)
        .await
        .expect_err("half a capability must be refused");
        assert!(
            error.to_string().contains("lease_all_or_nothing"),
            "unexpected error: {error}"
        );
    }
    assert_conserved(&store).await;
}

// ---------------------------------------------------------------------------
// Credential lifecycle (GL-104). Mirrors `store_suite.rs` scenario for scenario:
// a projection built from either backend must see the same live credential
// set, so both must agree on what "active" means.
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

/// A database refusal this code cannot classify must stay a storage failure,
/// never a domain answer.
///
/// `insert_key` maps two specific constraint violations to `UnknownAccount`
/// and `AlreadyExists`. Everything else the database can refuse — a statement
/// timeout, a deadlock, an admin shutdown — is *not* a statement about the
/// credential, and reporting one as "already exists" would send an operator
/// looking for a key that was never issued. Same rule the lease manager holds
/// for a hung allocator: a timeout is not a refusal.
///
/// No memory mirror: `MemoryStore` has no storage layer to fail, so the
/// distinction is unrepresentable there.
///
/// A stored expiry that is neither absent nor complete is reported, not read
/// as "no expiry".
///
/// Migration 0018 makes the state unrepresentable: its
/// `tollgate_credential_keys_expiry_domain` check requires both expiry columns
/// NULL *and* `not_after_is_lower_bound` false, or both columns present. The
/// decode still tests the flag, and this is what that arm is for — a schema
/// that is wrong, or a row that predates the constraint, must not be read as a
/// credential that never expires. Absorbing it would hand back a credential
/// the listing calls permanent while its real expiry is unknown, which is the
/// silent-absorption failure rather than a reported one.
///
/// The check is suspended to plant the row and restored `NOT VALID`, so the
/// planted row survives and every later write stays guarded.
#[tokio::test]
async fn a_half_written_credential_expiry_is_withheld_not_read_as_absent() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    store
        .insert_key(key(77, 77, 0xc3, None))
        .await
        .expect("a credential with no expiry is the honest form of this row");

    let pool = corruption_pool().await;
    let dropped = suspend_checks(
        &pool,
        "tollgate_credential_keys",
        "not_after_is_lower_bound",
        None,
    )
    .await;
    assert!(
        !dropped.is_empty(),
        "0018's expiry-domain check must exist, or this fixture is proving nothing"
    );
    sqlx::query(
        "UPDATE tollgate_credential_keys SET not_after_is_lower_bound = TRUE WHERE key_id = $1",
    )
    .bind(77u128.to_be_bytes().to_vec())
    .execute(&pool)
    .await
    .unwrap();
    restore_checks(&pool, "tollgate_credential_keys", dropped).await;

    let listed = store
        .account_keys(ACCOUNT, None, NonZeroUsize::new(10).unwrap())
        .await
        .unwrap();
    assert!(
        listed.keys.is_empty(),
        "a lower-bound flag with no expiry was absorbed as absent"
    );
    assert_eq!(listed.unreadable.key_ids, vec![KeyId(77)]);
}

/// The constraint is dropped before any assertion runs, so a failure here
/// cannot leave it behind for the tests that follow.
#[tokio::test]
async fn an_unclassified_database_refusal_is_storage_not_a_domain_answer() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;
    sqlx::raw_sql(
        "ALTER TABLE tollgate_credential_keys
         ADD CONSTRAINT tollgate_credential_keys_test_refuse CHECK (false) NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();

    let refused = store.insert_key(key(1, 11, 0xa1, None)).await;

    sqlx::raw_sql(
        "ALTER TABLE tollgate_credential_keys
         DROP CONSTRAINT tollgate_credential_keys_test_refuse",
    )
    .execute(&pool)
    .await
    .unwrap();

    match refused {
        Err(KeyError::Storage(_)) => {}
        other => panic!(
            "an unclassifiable database refusal must be Storage, not a domain answer: {other:?}"
        ),
    }
}

/// Two credentials cannot share a principal: that value is the identity
/// admission decides with, so a collision would let one account's revocation
/// withdraw another's credential.
#[tokio::test]
async fn two_credentials_cannot_share_a_principal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    store.insert_key(key(1, 11, 0xa1, None)).await.unwrap();
    assert_eq!(
        store.insert_key(key(2, 11, 0xb2, None)).await,
        Err(KeyError::AlreadyExists)
    );
    assert_eq!(store.active_keys(t(0)).await.unwrap().keys.len(), 1);
}

// ---------------------------------------------------------------------------
// Failed operations move nothing (GL-57). Mirrors `store_suite.rs` by name. This
// backend was already correct — `deposit` moves both columns in one statement
// and `ingest` runs the batch in one transaction — so these assert the parity
// the reference implementation had drifted from, at this backend's ceiling:
// `BIGINT`, where memory's is `u64`.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_deposit_moves_neither_column() {
    let _guard = DB_LOCK.lock().await;
    let ceiling = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), ceiling).await else {
        return;
    };
    // Spend some balance so `balance < deposited`, the ordering that makes
    // `deposited` overflow while `balance` still has room.
    store
        .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert!(before.holds(), "fixture must start conserved: {before:?}");

    let refused = AdminStore::deposit(&*store, ACCOUNT, CostUnits(500)).await;
    assert_eq!(refused.unwrap_err(), AllocateError::BalanceOverflow);

    let after = store.conservation(ACCOUNT).await.unwrap().unwrap();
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

#[tokio::test]
async fn a_failed_ingest_batch_leaves_the_ledger_untouched() {
    for overage_first in [false, true] {
        let _guard = DB_LOCK.lock().await;
        let Some(store) = store_with_balance(full_grant_policy(), 10_000).await else {
            return;
        };
        let lease = store
            .acquire(ACCOUNT, CostUnits(1_000), TTL, t(0))
            .await
            .unwrap()
            .grant;
        let before = store.conservation(ACCOUNT).await.unwrap().unwrap();

        let ceiling = u64::try_from(i64::MAX).unwrap();
        let mut events = [
            usage(&lease, 1, 100, 0),
            overage_usage(ACCOUNT, 2, ceiling, 0),
        ];
        if overage_first {
            events.reverse();
        }
        let failed = UsageSink::ingest(&*store, &events, t(1)).await;
        assert!(
            matches!(failed, Err(tollgate_store::IngestError::Refused(_))),
            "the accounting total cannot be represented: {failed:?}"
        );

        assert_eq!(
            store.usage_recorded(ACCOUNT).await.unwrap(),
            CostUnits::ZERO,
            "the first event of a failed batch was applied anyway"
        );
        let after = store.conservation(ACCOUNT).await.unwrap().unwrap();
        assert_eq!(after.settled_usage, before.settled_usage);
        assert!(
            after.holds(),
            "conservation after a failed batch: {after:?}"
        );

        // The decisive one: the caller was told the batch failed, so a replay must
        // accept the event rather than report it as already recorded.
        let replay = UsageSink::ingest(&*store, &[usage(&lease, 1, 100, 0)], t(2))
            .await
            .unwrap();
        assert_eq!(
            (replay.accepted, replay.duplicate),
            (1, 0),
            "an event from a failed batch was left indexed, so the replay saw a duplicate"
        );
    }
}

// --- Periodic budgets (GL-97) -------------------------------------------------
//
// Mirrors `store_suite.rs`'s budget block scenario for scenario. The rules are
// the same; only the mechanism differs — a row lock and a `CASE` where the
// reference backend uses a mutex and an `if`.

/// 2026-01-01T00:00:00Z.
const JAN: i64 = 1_767_225_600;
/// 2026-02-01T00:00:00Z.
const FEB: i64 = 1_769_904_000;
/// 2026-03-01T00:00:00Z.
const MAR: i64 = 1_772_323_200;

fn monthly(allowance: u64) -> BudgetSchedule {
    BudgetSchedule::monthly(CostUnits(allowance))
}

/// Roll every due account, and report what the pass did to `ACCOUNT`.
async fn roll(store: &PostgresStore, now: i64) -> Option<RolledAccount> {
    let batch = AdminStore::roll_due_periods(store, t(now), NonZeroUsize::new(64).unwrap())
        .await
        .expect("the rollover pass succeeds");
    batch
        .rolled()
        .iter()
        .find(|rolled| rolled.account_id == ACCOUNT)
        .copied()
}

#[tokio::test]
async fn setting_a_schedule_deposits_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();

    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_conserved(&store).await;
}

#[tokio::test]
async fn setting_a_schedule_on_an_unknown_account_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    assert_eq!(
        AdminStore::set_budget_schedule(
            &*store,
            AccountId(999),
            Some(monthly(500)),
            jiff::Timestamp::UNIX_EPOCH
        )
        .await
        .unwrap_err(),
        BudgetError::UnknownAccount
    );
}

#[tokio::test]
async fn racing_passes_cross_a_boundary_exactly_once() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();

    // Genuinely concurrent, on two pooled connections: the row lock is the
    // whole mechanism, and a sequential pair would not exercise it.
    let (first, second) = tokio::join!(roll(&store, FEB), roll(&store, FEB));

    let rolled = [first, second];
    let winners: Vec<_> = rolled.iter().flatten().collect();
    assert_eq!(winners.len(), 1, "exactly one pass crosses the boundary");
    assert_eq!(winners[0].deposited, CostUnits(500));
    assert_eq!(winners[0].expired, CostUnits::ZERO);
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(500),
        "the loser must not deposit a second allowance"
    );
    assert_conserved(&store).await;
}

/// Every acquire locks its account, so an account whose instances keep asking
/// for a lease it cannot fund has its row held almost continuously. A pass that
/// only skipped held rows would withhold its next allowance for as long as they
/// kept asking (GH-80).
#[tokio::test]
async fn a_rollover_pass_queues_for_an_account_that_other_work_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    let pool = corruption_pool().await;
    let mut blocker = pool.begin().await.unwrap();
    // The lock an acquire takes, held as one in flight would hold it.
    sqlx::query(tollgate_store_postgres::test_support::issuance_sql::ACCOUNT_LOCK)
        .bind(account_bytes())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();

    let mut passes = tokio::task::JoinSet::new();
    for _ in 0..2 {
        let store = Arc::clone(&store);
        passes.spawn(async move { roll(&store, FEB).await });
    }
    wait_for_blocked_operations(&pool, blocker_pid, 2).await;
    blocker.commit().await.unwrap();

    let rolled: Vec<_> = passes.join_all().await.into_iter().flatten().collect();
    assert_eq!(rolled.len(), 1, "both passes waited, and one crossed");
    assert_eq!(rolled[0].deposited, CostUnits(500));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    assert_conserved(&store).await;
}

/// A held row delays only its own crossing: the pass takes the rest of the page
/// first, and counts the one it waited for against the same limit.
#[tokio::test]
async fn a_rollover_pass_crosses_the_free_accounts_before_waiting_for_a_held_one() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    for id in 2..=3u128 {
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
    }
    for id in 1..=3u128 {
        AdminStore::set_budget_schedule(
            &*store,
            AccountId(id),
            Some(monthly(500)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    }
    let pool = corruption_pool().await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(tollgate_store_postgres::test_support::issuance_sql::ACCOUNT_LOCK)
        .bind(account_bytes())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();

    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(3).unwrap()).await
        })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    // The others are already funded, while the pass still waits.
    for id in 2..=3u128 {
        assert_eq!(store.balance(AccountId(id)).await.unwrap(), CostUnits(500));
    }
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap().unwrap();
    assert!(batch.is_saturated(), "three due, three crossed");
    assert_eq!(batch.len(), 3);
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
}

/// Accounts 1 to `count`, each owed an allowance of 500, the lowest id the most
/// overdue.
async fn due_accounts(store: &PostgresStore, pool: &sqlx::PgPool, count: u128) {
    for id in 2..=count {
        AdminStore::create_account(
            store,
            AccountConfig {
                account_id: AccountId(id),
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            },
        )
        .await
        .unwrap();
    }
    for id in 1..=count {
        AdminStore::set_budget_schedule(
            store,
            AccountId(id),
            Some(monthly(500)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
        sqlx::query("UPDATE tollgate_accounts SET period_start_us = $2 WHERE account_id = $1")
            .bind(id.to_be_bytes().to_vec())
            .bind(i64::try_from(id).unwrap())
            .execute(pool)
            .await
            .unwrap();
    }
}

/// Hold the rows of `accounts` as work in flight would, until the transaction
/// ends.
async fn hold(
    pool: &sqlx::PgPool,
    accounts: &[u128],
) -> (sqlx::Transaction<'static, sqlx::Postgres>, i32) {
    let mut blocker = pool.begin().await.unwrap();
    for id in accounts {
        sqlx::query(tollgate_store_postgres::test_support::issuance_sql::ACCOUNT_LOCK)
            .bind(id.to_be_bytes().to_vec())
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
    }
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    (blocker, pid)
}

/// One pass over everything due, which must return however long rows stay held.
async fn bounded_pass(store: &PostgresStore, limit: usize) -> tollgate_store::RolloverBatch {
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        AdminStore::roll_due_periods(store, t(FEB), NonZeroUsize::new(limit).unwrap()),
    )
    .await
    .expect("a held row must not park the pass")
    .expect("a held row is not a failure")
}

/// A session that keeps an account's row neither parks the pass nor stops the
/// others rolling or expired leases being reclaimed. The pass says what it left,
/// and crosses it once the row is free (INVARIANTS.md GL-18).
#[tokio::test]
async fn a_pass_gives_up_on_a_held_account_and_reports_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    AdminStore::deposit(&*store, AccountId(2), CostUnits(100))
        .await
        .unwrap();
    let lease = store
        .acquire(AccountId(2), CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 64).await;

    let rolled: Vec<u128> = batch
        .rolled()
        .iter()
        .map(|account| account.account_id.0)
        .collect();
    assert_eq!(rolled, vec![2, 3]);
    assert_eq!(batch.deferred(), 1);
    assert!(!batch.is_saturated());
    let reclaimed = store.reclaim_expired(t(FEB)).await.unwrap();
    assert_eq!(reclaimed.len(), 1, "maintenance goes on past the held row");
    assert_eq!(reclaimed[0].lease_id, lease.lease_id);

    blocker.commit().await.unwrap();
    let batch = bounded_pass(&store, 64).await;
    assert_eq!(batch.len(), 1);
    assert_eq!(batch.deferred(), 0);
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
}

/// However many accounts are held, one call's waiting is bounded as a whole and
/// not only per account: three held rows at two seconds each would take six.
#[tokio::test]
async fn a_pass_bounds_its_waiting_across_held_accounts() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    let (blocker, _) = hold(&pool, &[1, 2, 3]).await;

    let started = std::time::Instant::now();
    let batch = bounded_pass(&store, 64).await;

    assert!(
        started.elapsed() < std::time::Duration::from_secs(6),
        "{:?}",
        started.elapsed()
    );
    assert!(batch.is_empty());
    assert_eq!(batch.deferred(), 3);
    blocker.commit().await.unwrap();
}

/// Accounts held for good, and more overdue, cannot keep taking the budget: each
/// pass starts one further along, so an account whose row does come free is
/// queued for within as many passes as there are accounts behind.
#[tokio::test]
async fn rotation_reaches_an_account_behind_ones_that_stay_held() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    // Two would spend a whole pass between them, every time, if taken in order.
    let (held, _) = hold(&pool, &[1, 2]).await;
    let (busy, busy_pid) = hold(&pool, &[3]).await;
    let released = {
        let pool = pool.clone();
        tokio::spawn(async move {
            // Free as soon as a pass is found waiting for it.
            wait_for_blocked_operations(&pool, busy_pid, 1).await;
            busy.commit().await.unwrap();
        })
    };

    let mut crossed = Vec::new();
    // Three passes queue for it first once; more allow for a host too busy to
    // release the row inside that wait, after which the page takes it.
    for _ in 0..12 {
        let batch = bounded_pass(&store, 64).await;
        crossed.extend(batch.rolled().iter().map(|account| account.account_id.0));
        if !crossed.is_empty() {
            break;
        }
    }

    assert_eq!(crossed, vec![3]);
    released.await.unwrap();
    held.commit().await.unwrap();
}

/// A queued crossing counts against the batch like any other.
#[tokio::test]
async fn queued_crossings_stop_at_the_batch_limit() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    let (blocker, blocker_pid) = hold(&pool, &[1, 2]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 2).await })
    };
    // Account 3 takes one place in the page, leaving one for the two held.
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap();
    assert!(batch.is_saturated());
    assert_eq!(batch.len(), 2);
    assert_eq!(batch.deferred(), 0);
}

/// A `lock_timeout` the operator configured, shorter than the pass would wait,
/// defers the account in the same way.
#[tokio::test]
async fn a_configured_lock_timeout_defers_the_account_too() {
    let _guard = DB_LOCK.lock().await;
    let Some(fixture) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&fixture, &pool, 1).await;
    let url = std::env::var("TOLLGATE_PG_URL").unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let store = PostgresStore::connect(
        &format!("{url}{separator}options=-c%20lock_timeout%3D100"),
        full_grant_policy(),
    )
    .await
    .unwrap();
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 64).await;

    assert!(batch.is_empty());
    assert_eq!(batch.deferred(), 1);
    blocker.commit().await.unwrap();
}

/// A `statement_timeout` the operator configured ends the queued wait sooner
/// than the pass would, and is not replaced by the pass's own.
#[tokio::test]
async fn a_configured_statement_timeout_defers_the_account_too() {
    let _guard = DB_LOCK.lock().await;
    let Some(fixture) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&fixture, &pool, 1).await;
    let mut store = store_with_options("-c%20statement_timeout%3D500", 4).await;
    // The pass's own bound is now far longer than the test allows.
    wait_patiently(&mut store);
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 64).await;

    assert!(batch.is_empty());
    assert_eq!(batch.deferred(), 1);
    blocker.commit().await.unwrap();
}

/// [`a_configured_statement_timeout_defers_the_account_too`] for a billing
/// period that has ended (#186): its queued close is bounded by the shorter
/// configured timeout too.
#[tokio::test]
async fn a_configured_statement_timeout_defers_an_ended_billing_period_too() {
    let _guard = DB_LOCK.lock().await;
    let Some(fixture) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(&*fixture, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&fixture, "in_1", JAN, JAN + 28 * DAY)
        .await
        .unwrap();
    let pool = corruption_pool().await;
    let mut store = store_with_options("-c%20statement_timeout%3D500", 4).await;
    // The pass's own bound is now far longer than the test allows.
    wait_patiently(&mut store);
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 64).await;

    assert!(batch.is_empty());
    assert_eq!(batch.deferred(), 1);
    blocker.commit().await.unwrap();
}

/// A table another session holds, as a schema change does, is waited for no
/// longer than a row: every write gives up and changes nothing, the probe that
/// names held accounts included (INVARIANTS.md GL-18).
#[tokio::test]
async fn every_write_gives_up_on_a_held_table_and_changes_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some((_, leases)) = leased_accounts(1).await else {
        return;
    };
    let store = store_with_options("", 20).await;
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 1).await;
    let lease = leases[0];
    let balance = store.balance(ACCOUNT).await.unwrap();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables
         WHERE schemaname = current_schema() AND tablename LIKE 'tollgate\\_%'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
        tables.join(", ")
    )))
    .execute(&mut *blocker)
    .await
    .unwrap();

    macro_rules! write {
        ($name:literal, |$store:ident| $call:expr) => {{
            let $store = Arc::clone(&store);
            ($name, attempt(async move { $call.await }))
        }};
    }
    let writes: Vec<(&str, Attempt)> = vec![
        write!("acquire", |s| s.acquire(ACCOUNT, CostUnits(1), TTL, t(2))),
        write!("release", |s| s.release(
            lease.lease_id,
            lease.fencing_token,
            CostUnits(10),
            t(2)
        )),
        write!("deposit", |s| AdminStore::deposit(
            &*s,
            ACCOUNT,
            CostUnits(1)
        )),
        write!("issue credential", |s| s
            .insert_key(key(10, 10, 0xa1, None))),
        write!("revoke credential", |s| s.revoke_key(KeyId(10), t(2))),
        write!("remove snapshot", |s| AdminStore::remove_snapshot(
            &*s,
            Principal(30)
        )),
        write!("rollover", |s| AdminStore::roll_due_periods(
            &*s,
            t(FEB),
            NonZeroUsize::MIN
        )),
        write!("reclaim", |s| s.reclaim_expired(t(FEB))),
        write!("ingest", |s| {
            let events = [usage(&lease, 70, 1, 1)];
            async move { UsageSink::ingest(&*s, &events, t(2)).await }
        }),
        write!("deferring ingest", |s| {
            let events = [usage(&lease, 71, 1, 1)];
            async move { s.ingest_deferring(&events, t(2)).await }
        }),
    ];
    let running: Vec<_> = writes
        .into_iter()
        .map(|(name, call)| (name, tokio::spawn(tokio::time::timeout(UNBOUNDED, call))))
        .collect();
    for (name, call) in running {
        call.await
            .unwrap()
            .unwrap_or_else(|_| panic!("{name}: a held table parked the write"))
            .expect_err(name);
    }

    blocker.rollback().await.unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), balance);
    assert_eq!(
        store.usage_recorded(ACCOUNT).await.unwrap(),
        CostUnits::ZERO
    );
}

/// The accounts a report names as crossed.
fn crossed(batch: &tollgate_store::RolloverBatch) -> Vec<AccountId> {
    batch
        .rolled()
        .iter()
        .map(|rolled| rolled.account_id)
        .collect()
}

/// A call that fails after crossings committed reports them, because no later
/// call will: here the page's, before a queued crossing that overflows.
#[tokio::test]
async fn a_failed_pass_reports_exactly_the_crossings_it_committed() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    corrupt_expiry(&pool, 2).await;
    let (blocker, blocker_pid) = hold(&pool, &[2]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(10).unwrap()).await
        })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let error = pass.await.unwrap().expect_err("an overflow fails the call");

    assert_eq!(crossed(&error.committed), [AccountId(1), AccountId(3)]);
    for rolled in error.committed.rolled() {
        assert_eq!(rolled.deposited, CostUnits(500));
        assert_eq!(rolled.expired, CostUnits::ZERO);
        assert_eq!(
            store.balance(rolled.account_id).await.unwrap(),
            CostUnits(500)
        );
    }
    assert!(!error.committed.is_saturated());
    assert_eq!(store.balance(AccountId(2)).await.unwrap(), CostUnits(1));
    // The next call finds the reported accounts current.
    AdminStore::set_budget_schedule(&*store, AccountId(2), None, jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    assert!(bounded_pass(&store, 10).await.is_empty());
}

/// The advisory lock [`fail_the_read_after_crossing`] parks a crossing on.
const CROSSING_GATE: i64 = 0x0113;

/// A crossing held open until a table lock is queued behind it, so that the
/// pass's next read waits for that lock, where [`fail_next_read`] ends it.
struct CrossingGate {
    gate: sqlx::Transaction<'static, sqlx::Postgres>,
    pid: i32,
}

/// Park the transaction that crosses `account` just before it commits.
async fn gate_crossing(pool: &sqlx::PgPool, account: u128) -> CrossingGate {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE OR REPLACE FUNCTION tollgate_test_gate_crossing() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
             PERFORM pg_advisory_xact_lock({CROSSING_GATE});
             RETURN NULL;
         END $$;
         DROP TRIGGER IF EXISTS tollgate_test_gate_crossing ON tollgate_accounts;
         CREATE TRIGGER tollgate_test_gate_crossing AFTER UPDATE ON tollgate_accounts
             FOR EACH ROW
             WHEN (NEW.account_id = decode('{account:032x}', 'hex')
                   AND NEW.period_start_us > OLD.period_start_us)
             EXECUTE FUNCTION tollgate_test_gate_crossing()"
    )))
    .execute(pool)
    .await
    .unwrap();
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(CROSSING_GATE)
        .execute(&mut *gate)
        .await
        .unwrap();
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    CrossingGate { gate, pid }
}

/// Once the gated crossing is parked, let it commit and end the session that
/// runs the pass's next read of the accounts table.
async fn fail_next_read(pool: &sqlx::PgPool, CrossingGate { gate, pid }: CrossingGate) {
    wait_for_blocked_operations(pool, pid, 1).await;
    let mut locker = pool.begin().await.unwrap();
    let locker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *locker)
        .await
        .unwrap();
    let locking = tokio::spawn(async move {
        sqlx::raw_sql("LOCK TABLE tollgate_accounts IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *locker)
            .await
            .unwrap();
        locker
    });
    // The table lock is queued behind the crossing, ahead of any later read.
    wait_for_blocked_operations(pool, pid, 2).await;
    gate.commit().await.unwrap();
    let locker = locking.await.unwrap();
    terminate_waiter(pool, locker_pid).await;
    locker.rollback().await.unwrap();
    sqlx::raw_sql("DROP TRIGGER tollgate_test_gate_crossing ON tollgate_accounts")
        .execute(pool)
        .await
        .unwrap();
}

/// The read of the accounts a page left behind runs after the page committed.
#[tokio::test]
async fn a_failed_overdue_read_reports_the_page_it_followed() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 2).await;
    let gate = gate_crossing(&pool, 1).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(10).unwrap()).await
        })
    };
    fail_next_read(&pool, gate).await;

    let error = pass.await.unwrap().expect_err("the read's session ended");

    assert_eq!(crossed(&error.committed), [AccountId(1), AccountId(2)]);
    for id in 1..=2 {
        assert_eq!(store.balance(AccountId(id)).await.unwrap(), CostUnits(500));
    }
}

/// The read of the refused accounts runs after every crossing of the call, the
/// queued ones included.
#[tokio::test]
async fn a_failed_refusal_read_reports_every_crossing_before_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 2).await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let gate = gate_crossing(&pool, 1).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(10).unwrap()).await
        })
    };
    // Account 2 crosses in the page; account 1 is queued for, then gated.
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();
    fail_next_read(&pool, gate).await;

    let error = pass.await.unwrap().expect_err("the read's session ended");

    assert_eq!(crossed(&error.committed), [AccountId(1), AccountId(2)]);
    assert!(error.committed.refused().is_empty());
    for id in 1..=2 {
        assert_eq!(store.balance(AccountId(id)).await.unwrap(), CostUnits(500));
    }
}

/// A crossing that fails for any other reason is a failed pass, not an account
/// quietly left for later.
#[tokio::test]
async fn a_failed_queued_crossing_is_an_error() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 1).await;
    corrupt_expiry(&pool, 1).await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::MIN).await
        })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let error = pass
        .await
        .unwrap()
        .expect_err("an overflow is not a held row");
    assert!(error.committed.is_empty());
    assert_eq!(error.committed.deferred(), 0);
}

/// Make an account's next crossing fail for a reason that is not a refusal:
/// expiring its unspent unit overflows a column, which only a corrupt row can.
async fn corrupt_expiry(pool: &sqlx::PgPool, account: u128) {
    sqlx::query(
        "UPDATE tollgate_accounts SET balance = 1, allowance_balance = 1, expired = $2
         WHERE account_id = $1",
    )
    .bind(account.to_be_bytes().as_slice())
    .bind(i64::MAX)
    .execute(pool)
    .await
    .unwrap();
}

/// The accounts a page selects cross in one statement: when it fails, none of
/// them has moved, so no crossing happens that the caller was never told about.
#[tokio::test]
async fn a_page_that_fails_moves_no_account() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 2).await;
    corrupt_expiry(&pool, 2).await;

    let error = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(10).unwrap())
        .await
        .expect_err("the page cannot be written");
    assert!(error.committed.is_empty());

    assert_eq!(store.balance(AccountId(1)).await.unwrap(), CostUnits::ZERO);
    // With the offending schedule gone, the other account is still due.
    AdminStore::set_budget_schedule(&*store, AccountId(2), None, jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();
    let batch = bounded_pass(&store, 10).await;
    assert_eq!(
        batch
            .rolled()
            .iter()
            .map(|rolled| rolled.account_id)
            .collect::<Vec<_>>(),
        [AccountId(1)]
    );
}

/// Deposit all the lifetime column can still take, so no allowance fits.
async fn fill_deposited(store: &PostgresStore, account: u128) {
    AdminStore::deposit(
        store,
        AccountId(account),
        CostUnits(u64::try_from(i64::MAX).unwrap()),
    )
    .await
    .unwrap();
}

/// A held row that could not be funded anyway is refused, not waited for and
/// reported as deferred.
#[tokio::test]
async fn a_held_account_that_cannot_be_funded_is_refused_rather_than_deferred() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 2).await;
    fill_deposited(&store, 1).await;
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 64).await;

    assert_eq!(batch.deferred(), 0);
    assert_eq!(batch.refused(), &[AccountId(1)]);
    assert_eq!(batch.rolled().len(), 1);
    blocker.rollback().await.unwrap();
}

/// The queue for held rows is bounded by the batch limit, oldest first. Refused
/// accounts take no place in it, however many are older than the held one.
#[tokio::test]
async fn refused_accounts_take_no_place_in_the_queue_for_held_rows() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    fill_deposited(&store, 1).await;
    fill_deposited(&store, 2).await;
    let (blocker, blocker_pid) = hold(&pool, &[3]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 2).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap();
    assert_eq!(
        batch
            .rolled()
            .iter()
            .map(|rolled| rolled.account_id)
            .collect::<Vec<_>>(),
        [AccountId(3)]
    );
    assert_eq!(batch.refused(), &[AccountId(1), AccountId(2)]);
    assert_eq!(batch.deferred(), 0);
}

/// A deposit that lands while a crossing waits for the row is seen by it: the
/// account is refused by that same call, not failed and not left unmentioned.
#[tokio::test]
async fn an_account_filled_while_a_pass_waits_for_it_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 1).await;
    let (mut blocker, blocker_pid) = hold(&pool, &[1]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 64).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    sqlx::query("UPDATE tollgate_accounts SET deposited = $2, balance = $2 WHERE account_id = $1")
        .bind(account_bytes())
        .bind(i64::MAX)
        .execute(&mut *blocker)
        .await
        .unwrap();
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap();
    assert!(batch.is_empty());
    assert_eq!(batch.deferred(), 0);
    assert_eq!(batch.refused(), &[AccountId(1)]);
    assert_conserved(&store).await;
}

/// The queued statement's timeout ends with its own transaction: the one pooled
/// connection afterwards has the statement timeout it started with.
#[tokio::test]
async fn the_rollover_timeout_does_not_stay_on_the_connection() {
    let _guard = DB_LOCK.lock().await;
    let Some(fixture) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&fixture, &pool, 1).await;
    // Once for a crossing that gave up, once for one that committed, which
    // waits patiently so that releasing the row does not race its bound.
    for commits in [false, true] {
        let mut store = store_with_options("-c%20statement_timeout%3D1h", 1).await;
        if commits {
            wait_patiently(&mut store);
        }
        let (blocker, blocker_pid) = hold(&pool, &[1]).await;
        let pass = {
            let store = Arc::clone(&store);
            tokio::spawn(async move { bounded_pass(&store, 64).await })
        };
        wait_for_blocked_operations(&pool, blocker_pid, 1).await;
        let blocker = if commits {
            blocker.commit().await.unwrap();
            None
        } else {
            Some(blocker)
        };
        assert_eq!(pass.await.unwrap().len(), usize::from(commits));
        if let Some(blocker) = blocker {
            blocker.commit().await.unwrap();
        }

        let left: String = sqlx::query_scalar("SELECT current_setting('statement_timeout')")
            .fetch_one(&tollgate_store_postgres::test_support::pool(&store))
            .await
            .unwrap();
        assert_eq!(left, "1h", "no statement timeout was left behind");
    }
}

/// Abandoning a queued crossing leaves no transaction open: the database
/// finishes the one statement message and commits it, visibly to others.
#[tokio::test]
async fn a_cancelled_queued_crossing_leaves_no_open_transaction() {
    let _guard = DB_LOCK.lock().await;
    let Some(fixture) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&fixture, &pool, 1).await;
    let url = std::env::var("TOLLGATE_PG_URL").unwrap();
    let mut store = PostgresStore::connect_with(
        &url,
        full_grant_policy(),
        PoolConfig {
            max_connections: 1,
            ..PoolConfig::default()
        },
    )
    .await
    .unwrap();
    wait_patiently(&mut store);
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 64).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    pass.abort();
    assert!(pass.await.unwrap_err().is_cancelled());
    blocker.commit().await.unwrap();

    // The same connection serves the next write, which others then see.
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(7))
        .await
        .unwrap();
    assert_eq!(fixture.balance(ACCOUNT).await.unwrap(), CostUnits(507));
}

#[tokio::test]
async fn a_pass_inside_the_current_period_changes_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, FEB).await;

    assert_eq!(roll(&store, FEB + 10 * 86_400).await, None);
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
}

#[tokio::test]
async fn an_account_without_a_schedule_is_untouched() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    assert_eq!(roll(&store, FEB).await, None);
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_top_up_survives_rollover_but_the_allowance_does_not() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(70))
        .await
        .unwrap();
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(570));

    assert_eq!(
        roll(&store, FEB).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(500),
            expired: CostUnits(500),
        }),
        "the whole unspent allowance expires; the top-up is not touched"
    );
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(570),
        "one fresh allowance plus the surviving top-up"
    );
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_missed_period_does_not_accrue_a_backlog() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;

    // Two boundaries have passed (February and March).
    assert_eq!(
        roll(&store, MAR + 86_400).await,
        Some(RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits(500),
            expired: CostUnits(500),
        })
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_lease_from_the_closed_period_expires_its_unspent_allowance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;

    let lease = store
        .acquire(ACCOUNT, CostUnits(200), TTL, t(FEB - 30))
        .await
        .unwrap()
        .grant;
    roll(&store, FEB).await;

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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(500),
        "the released units belonged to the closed period; only the new allowance remains"
    );
    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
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

#[tokio::test]
async fn a_lease_funded_by_a_top_up_is_unaffected_by_a_boundary() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 300).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(800),
        "the 300 top-up is intact and the new allowance sits beside it"
    );
    assert_eq!(
        store.conservation(ACCOUNT).await.unwrap().unwrap().expired,
        CostUnits::ZERO
    );
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_split_funded_lease_charges_the_allowance_half_first() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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

    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        conservation.expired,
        CostUnits(50),
        "the 10 units spent came out of the 60-unit allowance half, leaving 50 to expire"
    );
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(160),
        "the whole top-up survives, beside the new allowance"
    );
    assert!(conservation.holds(), "{conservation:?}");
}

#[tokio::test]
async fn reclaim_never_resurrects_a_closed_period_lease_it_sweeps() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(500),
        "only the new period's allowance is spendable"
    );
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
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
    assert_conserved(&store).await;
}

#[tokio::test]
async fn clearing_a_schedule_leaves_the_balance_alone() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    AdminStore::set_budget_schedule(&*store, ACCOUNT, None, jiff::Timestamp::UNIX_EPOCH)
        .await
        .unwrap();

    assert_eq!(roll(&store, FEB).await, None);
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    assert_conserved(&store).await;
}

/// An allowance the ledger cannot absorb is refused for its account alone. The
/// refused accounts have the oldest boundaries and outnumber a batch, and still
/// take no place in one: every other account crosses, at this boundary and the
/// next. The batch that ends a drain names them, and an account crosses once its
/// schedule fits.
#[tokio::test]
async fn an_allowance_the_ledger_cannot_absorb_is_refused_without_stopping_the_pass() {
    let _guard = DB_LOCK.lock().await;
    // The ledger columns are `BIGINT`, so this backend's ceiling is `i64`.
    let ceiling = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), ceiling - 100).await else {
        return;
    };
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
        untouched.push(store.conservation(account).await.unwrap().unwrap());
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
            assert_eq!(&store.conservation(account).await.unwrap().unwrap(), before);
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
    assert_conserved(&store).await;
}

/// A call that selects accounts from two boundaries reports its refused oldest
/// boundary first, whatever the account ids.
#[tokio::test]
async fn refused_accounts_are_reported_oldest_boundary_first() {
    let _guard = DB_LOCK.lock().await;
    // The ledger columns are `BIGINT`, so this backend's ceiling is `i64`.
    let ceiling = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), ceiling - 100).await else {
        return;
    };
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

#[tokio::test]
async fn the_rollover_pass_is_bounded_and_saturation_says_there_is_more() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    for id in 2..=5u128 {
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
    }
    for id in 1..=5u128 {
        AdminStore::set_budget_schedule(
            &*store,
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
        let batch = AdminStore::roll_due_periods(&*store, t(FEB), limit)
            .await
            .unwrap();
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

#[tokio::test]
async fn an_unscheduled_account_is_never_selected() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 10).await else {
        return;
    };
    for id in 2..=3u128 {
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
    AdminStore::set_budget_schedule(
        &*store,
        AccountId(2),
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();

    let batch = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();

    assert_eq!(batch.len(), 1);
    assert_eq!(batch.rolled()[0].account_id, AccountId(2));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(10));
    assert_eq!(store.balance(AccountId(3)).await.unwrap(), CostUnits(10));
}

#[tokio::test]
async fn a_grant_spends_the_expiring_allowance_before_a_top_up() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(60)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(120),
        "60 - 40 allowance, plus the untouched top-up"
    );

    assert_eq!(
        roll(&store, FEB).await.map(|rolled| rolled.expired),
        Some(CostUnits(20)),
        "the 40 spent came out of the allowance, so only 20 of it was left to expire"
    );
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(160),
        "the whole 100 top-up survives beside the new allowance"
    );
    assert_conserved(&store).await;
}

/// The mutation gate's finding, and the common case: a consolidation *inside*
/// a lease's own period expires nothing, so the whole allowance half funds the
/// replacement. Only the cross-boundary case was witnessed, which left the
/// boundary comparison free to move — a `<=` there would have quietly expired
/// the allowance of every consolidation, which is every one GL-109 performs.
#[tokio::test]
async fn consolidating_inside_a_lease_own_period_expires_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store.conservation(ACCOUNT).await.unwrap().unwrap().expired,
        CostUnits::ZERO,
        "nothing lapsed"
    );
    assert_conserved(&store).await;
}

/// GL-97/#109 together, mirrored: a consolidation is a settlement, so the
/// allowance half of a lease funded by a closed period expires rather than
/// returning, and the replacement is sized against what the credit restores.
#[tokio::test]
async fn consolidating_across_a_boundary_regrants_only_what_the_credit_restores() {
    let _guard = DB_LOCK.lock().await;
    const LONG: SignedDuration = SignedDuration::from_secs(60 * 24 * 3_600);
    let Some(store) = store_with_balance(
        GrantPolicy {
            max_ttl: LONG,
            ..full_grant_policy()
        },
        0,
    )
    .await
    else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(100))
        .await
        .unwrap();

    let january = store
        .acquire(ACCOUNT, CostUnits(600), LONG, t(JAN + 2))
        .await
        .unwrap()
        .grant;
    assert_eq!(january.units, CostUnits(600));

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
    assert_eq!(february.units, CostUnits(600));
    assert_eq!(
        store.conservation(ACCOUNT).await.unwrap().unwrap().expired,
        CostUnits(500),
        "the lapsed allowance is written off, not re-leased"
    );
    assert_conserved(&store).await;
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(policy, 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_lease_released_inside_its_own_period_expires_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store.conservation(ACCOUNT).await.unwrap().unwrap().expired,
        CostUnits::ZERO
    );
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(500),
        "the allowance is whole again"
    );
    assert_conserved(&store).await;
}

#[tokio::test]
async fn a_lease_reclaimed_inside_its_own_period_expires_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(c.expired, CostUnits::ZERO);
    assert_eq!(c.settlement_loss, CostUnits(200));
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(300));
    assert_conserved(&store).await;
}

/// Mirrors `a_snapshot_revision_round_trips_through_the_store`.
///
/// Free on the memory side; not here. Snapshots go through storage-local
/// DTOs and are rebuilt via the builder, so a field missing from either would
/// be silently dropped on every read — which is the failure this pins.
#[tokio::test]
async fn a_snapshot_revision_round_trips_through_postgres() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    // And it is on the wire inside the JSONB, spelled canonically — the
    // stored document is what a future reader decodes, so its shape is the
    // contract rather than the Rust value that happened to round-trip.
    let pool = corruption_pool().await;
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT snapshot FROM tollgate_snapshots WHERE principal = $1")
            .bind(principal.0.to_be_bytes().to_vec())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored["policy_revision"],
        serde_json::Value::String("7e".repeat(32))
    );
}

/// A snapshot document written before GL-94 has no revision key, and must decode
/// rather than deny. A required field here would make every pre-existing row
/// fail to decode and the request path deny every principal until the whole
/// catalogue was republished — the silent outage `enforcement_mode` and
/// `budget` each avoided the same way.
#[tokio::test]
async fn a_legacy_snapshot_document_defaults_the_revision_to_unstated() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let principal = Principal(0x96);

    let submitted = account_snapshot(ACCOUNT, 1, AccountStatus::Active);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(submitted)))
        .await
        .unwrap();

    // Strip the key from the stored document, exactly as a control plane that
    // predates the field would have written it.
    let pool = corruption_pool().await;
    sqlx::query("UPDATE tollgate_snapshots SET snapshot = snapshot - 'policy_revision' WHERE principal = $1")
        .bind(principal.0.to_be_bytes().to_vec())
        .execute(&pool)
        .await
        .unwrap();
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT snapshot FROM tollgate_snapshots WHERE principal = $1")
            .bind(principal.0.to_be_bytes().to_vec())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        stored.get("policy_revision").is_none(),
        "the fixture must actually be a pre-GL-94 document"
    );

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("a legacy document must still decode");
    };
    assert!(fetched.policy_revision.is_unstated());
}

/// The charge's revision reaches the column, byte for byte.
///
/// Read back with raw SQL rather than through the sink, because no store API
/// reconstructs a `UsageEvent` — the only SELECT on this table is the
/// idempotency probe. Asserting the stored bytes is what can honestly be
/// checked, so that is what is checked.
#[tokio::test]
async fn a_usage_row_carries_its_policy_revision() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

    let pool = corruption_pool().await;
    let stored: Vec<u8> = sqlx::query_scalar(
        "SELECT policy_revision FROM tollgate_usage_events WHERE request_id = $1",
    )
    .bind(1u128.to_be_bytes().to_vec())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, revision.as_bytes().to_vec());

    // An unstated revision stores the zero the migration's default already
    // gives pre-existing rows, so the two are indistinguishable — which is
    // correct, because they mean the same thing.
    let plain = UsageEvent::new(
        RequestId(2),
        lease.account_id,
        UsageSource::Leased {
            lease_id: lease.lease_id,
            fencing_token: lease.fencing_token,
        },
        CostUnits(10),
        t(2),
        PolicyRevision::UNSTATED,
        None,
    );
    store.ingest(&[plain], t(2)).await.unwrap();
    let unstated: Vec<u8> = sqlx::query_scalar(
        "SELECT policy_revision FROM tollgate_usage_events WHERE request_id = $1",
    )
    .bind(2u128.to_be_bytes().to_vec())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(unstated, vec![0u8; 32]);

    // The revision funds nothing, so no conservation term may have moved.
    assert_conserved(&store).await;
}

/// The schema refuses a wrong-width revision rather than storing something a
/// reader would decode as a different policy. Mirrors
/// `a_usage_row_cannot_carry_half_a_capability`: the constraint is the
/// backstop for a codec bug the Rust types cannot express.
#[tokio::test]
async fn a_usage_row_cannot_carry_a_wrong_width_revision() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let lease = store
        .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;

    for wrong in [vec![0u8; 31], vec![0u8; 33], Vec::new()] {
        let error = sqlx::query(
            "INSERT INTO tollgate_usage_events
             (request_id, account_id, lease_id, fencing_token, units, occurred_at_us, policy_revision)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(vec![9u8; 16])
        .bind(lease.account_id.0.to_be_bytes().to_vec())
        .bind(lease.lease_id.0.to_be_bytes().to_vec())
        .bind(i64::try_from(lease.fencing_token.0).unwrap())
        .bind(1i64)
        .bind(1i64)
        .bind(&wrong)
        .execute(&pool)
        .await
        .expect_err("a revision that is not 32 bytes must be refused");
        assert!(
            error.to_string().contains("policy_revision_len"),
            "expected the length constraint, got {error}"
        );
    }
}

#[tokio::test]
async fn a_published_snapshot_carries_the_ledgers_budget() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// A ledger row that cannot be read costs the observation, never the
/// authorization: failing the fetch would let a reporting value deny once the
/// held snapshot expired. PostgreSQL only — `MemoryStore` cannot hold one.
#[tokio::test]
async fn an_unreadable_ledger_row_does_not_withhold_the_snapshot() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let principal = Principal(0x5B);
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
    let pool = corruption_pool().await;
    set_account_column(&pool, "usage_recorded", -1).await;

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must still be served");
    };
    assert_eq!(fetched.generation, Generation(1));
    assert_eq!(fetched.budget, None);
    set_account_column(&pool, "usage_recorded", 0).await;
}

#[tokio::test]
async fn the_budget_view_counts_units_out_on_lease() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

#[tokio::test]
async fn a_supplied_budget_never_survives_publication() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 700).await else {
        return;
    };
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

/// A release that accepted a snapshot ahead of its account may have left one.
/// Creating the account restamps it with the ledger's status and class
/// (INVARIANTS.md 22).
#[tokio::test]
async fn creating_an_account_restamps_a_snapshot_already_stored_for_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let principal = Principal(0x56);
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, 7, AccountStatus::Active),
    )
    .await;
    // No operation removes an account, so the orphan is made by hand.
    sqlx::query("DELETE FROM tollgate_accounts WHERE account_id = $1")
        .bind(account_bytes())
        .execute(&corruption_pool().await)
        .await
        .unwrap();
    let mut pushes = store.subscribe();

    AdminStore::create_account(
        &*store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(1),
            status: AccountStatus::Suspended,
            capacity_class: CapacityClass::BestEffort,
        },
    )
    .await
    .unwrap();

    let SnapshotResolution::Present(stored) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot is restamped, not removed");
    };
    assert_eq!(stored.status, AccountStatus::Suspended);
    assert_eq!(stored.capacity_class, CapacityClass::BestEffort);
    assert!(stored.generation > Generation(7), "{:?}", stored.generation);
    let mut last = None;
    while let Ok(push) = pushes.try_recv() {
        last = Some(push.resolution);
    }
    let Some(SnapshotResolution::Present(pushed)) = last else {
        panic!("subscribers hear of the restamp");
    };
    assert_eq!(pushed.generation, stored.generation);
    assert_eq!(pushed.status, AccountStatus::Suspended);
}

#[tokio::test]
async fn the_budget_view_does_not_report_expired_units_as_spendable() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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

#[tokio::test]
async fn the_budget_view_writes_off_settlement_loss() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Half a schedule is corruption, not a shape to interpret. The row's
/// all-or-nothing CHECK makes it unstorable, so reaching this state means the
/// constraint is gone — and a read that guessed at the missing half would
/// present a period nobody configured as if an operator had asked for it.
#[tokio::test]
async fn a_partially_populated_schedule_is_reported_not_interpreted() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;
    let dropped = suspend_checks(&pool, "tollgate_accounts", "budget_allowance", None).await;
    sqlx::query(
        "UPDATE tollgate_accounts SET budget_period = 'utc_calendar_month' WHERE account_id = $1",
    )
    .bind(account_bytes())
    .execute(&pool)
    .await
    .unwrap();
    restore_checks(&pool, "tollgate_accounts", dropped).await;

    let error = AdminStore::publish_snapshot(
        &*store,
        Principal(0x57),
        publishable(Arc::new(account_snapshot(
            ACCOUNT,
            1,
            AccountStatus::Active,
        ))),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().contains("partially populated"),
        "the publish must say what it found: {error}"
    );
}

/// A schedule name this binary cannot evaluate must not be rolled, reported,
/// or silently treated as the variant it happens to know. Both columns are
/// TEXT precisely so a variant added ahead of this one survives as a name
/// rather than being re-labelled by an ordinal — and an older binary meeting
/// that name has to refuse it.
///
/// The rollover column is the sharper of the two: reading an unknown
/// carry-over rule as `Rollover::None` would expire an allowance the operator
/// configured to carry, which is a silent deletion of units rather than a
/// visible failure.
#[tokio::test]
async fn an_unrecognized_stored_schedule_name_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let pool = corruption_pool().await;

    for (column, planted, principal) in [
        ("budget_period", "lunar_month", Principal(0x58)),
        ("budget_rollover", "carry_over", Principal(0x59)),
    ] {
        sqlx::query(
            "UPDATE tollgate_accounts
             SET budget_allowance = 500, budget_period = 'utc_calendar_month',
                 budget_rollover = 'none'
             WHERE account_id = $1",
        )
        .bind(account_bytes())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tollgate_accounts SET {column} = $1 WHERE account_id = $2"
        )))
        .bind(planted)
        .bind(account_bytes())
        .execute(&pool)
        .await
        .unwrap();

        let error = AdminStore::publish_snapshot(
            &*store,
            principal,
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                1,
                AccountStatus::Active,
            ))),
        )
        .await
        .unwrap_err();

        assert!(
            error.to_string().contains(planted),
            "the refusal must name what it could not read in {column}: {error}"
        );
    }

    // An unreadable *period* is also never selected by the rollover pass: its
    // statement matches the period names this binary knows, so the account is
    // left alone rather than rolled as if it were monthly.
    sqlx::query("UPDATE tollgate_accounts SET budget_period = 'lunar_month' WHERE account_id = $1")
        .bind(account_bytes())
        .execute(&pool)
        .await
        .unwrap();
    let batch = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(8).unwrap())
        .await
        .unwrap();
    assert!(batch.is_empty());
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
}

#[tokio::test]
async fn admin_receipts_identify_the_state_each_operation_replaced() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    tollgate_store_postgres::test_support::damage_credential_principal(
        &store,
        KeyId(4),
        Principal(5),
    )
    .await
    .unwrap();
    let withheld = store
        .active_keys_page(t(100), None, tollgate_store::DEFAULT_KEY_PAGE_LIMIT)
        .await
        .unwrap();
    assert!(withheld.records().is_empty());
    assert_eq!(withheld.unreadable().key_ids, vec![KeyId(4)]);
}

#[tokio::test]
async fn credential_pages_order_bound_skip_retired_and_expose_every_mutation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
async fn credential_revision_covers_direct_writes_rollback_and_overflow() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    use tollgate_store::{DEFAULT_KEY_PAGE_LIMIT, KeySource};
    let pool = corruption_pool().await;
    let revision = || store.active_keys_page(t(100), None, DEFAULT_KEY_PAGE_LIMIT);
    let initial = revision().await.unwrap().revision();
    let id = 1u128.to_be_bytes();
    let mut digest = [0; 32];
    digest[..16].copy_from_slice(&id);
    // Direct writers declare exact expiry but need not manage the revision.
    sqlx::query("INSERT INTO tollgate_credential_keys (key_id, account_id, principal, digest, not_after_is_lower_bound) VALUES ($1,$2,$1,$3,FALSE)")
        .bind(id.as_slice()).bind(ACCOUNT.0.to_be_bytes().as_slice()).bind(digest.as_slice())
        .execute(&pool).await.unwrap();
    let inserted = revision().await.unwrap();
    assert!(inserted.revision() > initial);
    assert_eq!(inserted.records().len(), 1);
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE tollgate_credential_keys SET revoked_at_us = 100000000")
        .execute(&mut *tx)
        .await
        .unwrap();
    let before_commit = revision().await.unwrap();
    assert_eq!(before_commit.revision(), inserted.revision());
    assert_eq!(before_commit.records(), inserted.records());
    tx.rollback().await.unwrap();
    assert_eq!(revision().await.unwrap(), inserted);
    sqlx::query("UPDATE tollgate_credential_keys SET revoked_at_us = 100000000")
        .execute(&pool)
        .await
        .unwrap();
    let revoked = revision().await.unwrap();
    assert!(revoked.revision() > inserted.revision());
    assert!(revoked.records().is_empty());
    // Overflow is transactional: the record is not inserted and the old
    // revision remains representable. Restore before releasing the suite lock.
    sqlx::query("UPDATE tollgate_credential_revision SET revision = $1")
        .bind(i64::MAX)
        .execute(&pool)
        .await
        .unwrap();
    let repeated_retirement = store.revoke_key(KeyId(1), t(100)).await;
    let unknown_retirement = store.revoke_key(KeyId(404), t(100)).await;
    let duplicate = store
        .insert_key(KeyRecord {
            key_id: KeyId(1),
            account_id: ACCOUNT,
            principal: Principal(1),
            digest,
            not_after: None,
        })
        .await;
    let mut second_digest = [0; 32];
    second_digest[..16].copy_from_slice(&2u128.to_be_bytes());
    let failed = store
        .insert_key(KeyRecord {
            key_id: KeyId(2),
            account_id: ACCOUNT,
            principal: Principal(2),
            digest: second_digest,
            not_after: None,
        })
        .await;
    let overflow_page = revision().await;
    sqlx::query("UPDATE tollgate_credential_revision SET revision = $1")
        .bind(i64::try_from(revoked.revision() + 2).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(repeated_retirement, Ok(Revocation::AlreadyRetired));
    assert_eq!(unknown_retirement, Err(KeyError::UnknownKey));
    assert_eq!(duplicate, Err(KeyError::AlreadyExists));
    assert!(matches!(failed, Err(KeyError::Storage(_))));
    let overflow_page = overflow_page.unwrap();
    assert_eq!(overflow_page.revision(), i64::MAX as u64);
    assert!(overflow_page.records().is_empty());
    sqlx::query("DELETE FROM tollgate_credential_keys")
        .execute(&pool)
        .await
        .unwrap();
    assert!(revision().await.unwrap().revision() > revoked.revision());
}

#[tokio::test]
async fn usage_accepts_zero_and_the_backends_unit_ceiling() {
    let _guard = DB_LOCK.lock().await;
    for leased in [false, true] {
        let ceiling = i64::MAX as u64;
        let Some(store) =
            store_with_balance(full_grant_policy(), if leased { ceiling } else { 0 }).await
        else {
            return;
        };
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
        assert_eq!(
            store.usage_recorded(ACCOUNT).await.unwrap(),
            CostUnits(ceiling)
        );
        assert_conserved(&store).await;
    }
}
#[tokio::test]
async fn nanosecond_lease_boundaries_preserve_release_reclaim_and_consolidation() {
    let _guard = DB_LOCK.lock().await;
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
        let Some(store) = store_with_balance(policy, 100).await else {
            return;
        };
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
        let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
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
        let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
        assert!(c.holds());
        // The unreleased lease is forfeited at the exact deadline (GL-136).
        assert_eq!(c.balance, CostUnits(90));
        assert_eq!(c.active_lease_grants, CostUnits::ZERO);
        assert_eq!(c.settlement_loss, CostUnits(10));
    }
}

#[tokio::test]
async fn a_grace_deadline_beyond_timestamp_max_never_reclaims_early() {
    let _guard = DB_LOCK.lock().await;
    for grace in [SignedDuration::from_nanos(2), SignedDuration::MAX] {
        let policy = GrantPolicy {
            reclaim_grace: grace,
            ..full_grant_policy()
        };
        let Some(store) = store_with_balance(policy, 100).await else {
            return;
        };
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
        let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
        assert!(c.holds());
        assert_eq!(c.balance, CostUnits(100));
        assert_eq!(c.active_lease_grants, CostUnits::ZERO);
    }
}
#[tokio::test]
async fn an_unrepresentable_replacement_expiry_leaves_the_original_grant_untouched() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
        let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
        assert!(c.holds());
        assert_eq!(c.balance, CostUnits(90));
        assert_eq!(c.active_lease_grants, CostUnits(10));
    }
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits(10), t(1))
        .await
        .unwrap();
    let c = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert!(c.holds());
    assert_eq!(c.balance, CostUnits(100));
    assert_eq!(c.active_lease_grants, CostUnits::ZERO);
}
#[path = "../../tollgate-store/tests/support/credential_expiry.rs"]
mod credential_expiry;

#[path = "../../tollgate-store/tests/support/credential_unreadable.rs"]
mod credential_unreadable;

#[tokio::test]
async fn credentials_sharing_a_principal_are_all_withheld() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    credential_unreadable::shared_principals_are_withheld(
        &*store,
        &*store,
        ACCOUNT,
        t(100),
        async |key, from| {
            tollgate_store_postgres::test_support::allow_shared_principals(&store)
                .await
                .unwrap();
            tollgate_store_postgres::test_support::copy_credential_identity(&store, key, from)
                .await
                .unwrap();
        },
        async |key, principal| {
            tollgate_store_postgres::test_support::damage_credential_principal(
                &store, key, principal,
            )
            .await
            .unwrap();
        },
    )
    .await;
    // The next test gets the schema back.
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
    let constraint: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint
         WHERE conname = 'tollgate_credential_keys_principal_key'",
    )
    .fetch_one(&tollgate_store_postgres::test_support::pool(&store))
    .await
    .unwrap();
    assert!(constraint >= 1);
}

#[tokio::test]
async fn unreadable_credentials_are_withheld_from_every_page() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    credential_unreadable::unreadable_credentials_are_withheld(
        &*store,
        &*store,
        ACCOUNT,
        t(100),
        async |key, principal| {
            tollgate_store_postgres::test_support::damage_credential_principal(
                &store, key, principal,
            )
            .await
            .unwrap();
        },
    )
    .await;
}

#[tokio::test]
async fn credential_expiry_is_exact_in_directory_and_every_page() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    credential_expiry::exact_expiry(&*store, ACCOUNT).await;
}

#[path = "../../tollgate-store/tests/support/account_keys.rs"]
mod account_keys;

#[tokio::test]
async fn principal_account_reads_follow_live_credentials_without_spending() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = empty_store(full_grant_policy()).await else {
        return;
    };
    account_keys::principal_reads(&*store).await;
}

/// Hold the last query after the credential and account read. A concurrent
/// suspension and revocation affect the next read, never the in-flight view.
#[tokio::test]
async fn principal_account_reads_pin_one_snapshot_during_revocation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let record = key(1, 9, 7, None);
    let principal = record.principal;
    store.insert_key(record).await.unwrap();
    let grant = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let before = store.account_view(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(before.conservation.active_lease_grants, grant.units);
    let pool = tollgate_store_postgres::test_support::pool(&store);
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE tollgate_leases IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let reader = Arc::clone(&store);
    let task = tokio::spawn(async move { reader.account_for_principal(principal, t(1)).await });
    wait_for_blocked_operations(&pool, pid, 1).await;
    store
        .set_account_status(ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    store.revoke_key(KeyId(1), t(2)).await.unwrap();
    // A fresh snapshot for the lease sum would now combine the old,
    // depleted balance with no active grant, violating conservation.
    tollgate_store_postgres::test_support::release_unspent_in_tx(
        &store,
        &mut blocker,
        &grant,
        t(2),
    )
    .await
    .unwrap();
    blocker.commit().await.unwrap();
    let summary = task.await.unwrap().unwrap().unwrap();
    assert_eq!(summary.conservation, before.conservation);
    let after = store.account_view(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(after.conservation.active_lease_grants, CostUnits::ZERO);
    assert_eq!(after.conservation.balance, CostUnits(100));
    assert_eq!(after.status, AccountStatus::Suspended);
    assert_eq!(summary.status, AccountStatus::Active);
    assert_eq!(
        store.account_for_principal(principal, t(3)).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn principal_account_reads_preserve_credits_and_late_usage_across_rollover() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::listing_is_scoped_ordered_and_paged(&*store).await;
}

#[tokio::test]
async fn account_key_listing_separates_expiry_from_revocation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::listing_separates_expiry_from_revocation(&*store).await;
}

#[tokio::test]
async fn the_active_key_bound_counts_only_live_credentials() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::the_active_bound_counts_only_live_credentials(&*store).await;
}

#[tokio::test]
async fn the_active_key_bound_is_per_account_and_preserves_issuance_rules() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::the_bound_is_per_account_and_preserves_issuance_rules(&*store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_issuers_cannot_exceed_the_active_key_bound() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::concurrent_issuers_cannot_exceed_the_bound(store).await;
}

/// The race `insert_key_within` takes the account row to prevent, shown.
///
/// `concurrent_issuers_cannot_exceed_the_bound` asserts the outcome but cannot
/// discriminate: its transactions are too short to overlap where it matters,
/// and it passes with the lock removed. So the hazard is demonstrated directly
/// here instead, by driving the *same* statements the method uses — exported
/// as consts so this cannot drift from the implementation — in two overlapping
/// transactions with the lock deliberately withheld.
///
/// Both count below the bound, because under READ COMMITTED neither sees the
/// other's uncommitted insert. That is the whole argument for the lock, and it
/// is a property of the isolation level rather than of timing, which is why it
/// can be shown deterministically here and not by racing tasks.
#[tokio::test]
async fn without_the_account_lock_two_issuers_both_see_room_under_the_bound() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let pool = tollgate_store_postgres::test_support::pool(&store);
    let count_sql = tollgate_store_postgres::test_support::issuance_sql::LIVE_KEY_COUNT;
    // The 16-byte big-endian encoding the backend stores ids in.
    let bytes = |value: u128| value.to_be_bytes().to_vec();
    let account = bytes(ACCOUNT.0);

    // Two transactions open at once, interleaved by hand. No account lock is
    // taken, which is the only difference from `insert_key_within`.
    let mut first = pool.begin().await.unwrap();
    let mut second = pool.begin().await.unwrap();

    let seen_by_first: i64 = sqlx::query_scalar(count_sql)
        .bind(account.clone())
        .bind(0i64)
        .bind(0i16)
        .fetch_one(&mut *first)
        .await
        .unwrap();

    // The first issuer commits a credential the second has not seen.
    sqlx::query(
        "INSERT INTO tollgate_credential_keys
         (key_id, account_id, principal, digest, not_after_floor_us,
          not_after_submicro_ns, not_after_is_lower_bound, revoked_at_us)
         VALUES ($1, $2, $3, $4, NULL, NULL, FALSE, NULL)",
    )
    .bind(bytes(1))
    .bind(account.clone())
    .bind(bytes(1))
    .bind(vec![0u8; 32])
    .execute(&mut *first)
    .await
    .unwrap();

    // The second issuer's count began before that commit and cannot see it.
    let seen_by_second: i64 = sqlx::query_scalar(count_sql)
        .bind(account.clone())
        .bind(0i64)
        .bind(0i16)
        .fetch_one(&mut *second)
        .await
        .unwrap();

    first.commit().await.unwrap();
    second.rollback().await.unwrap();

    assert_eq!(seen_by_first, 0);
    assert_eq!(
        seen_by_second, 0,
        "both issuers read a count below a bound of one, so both would insert — \
         which is why the account row is taken FOR UPDATE before the count"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_issuers_report_duplicates() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::mixed_issuers_report_duplicates(store).await;
}

/// Hold the account row until both real APIs are waiting. With the former
/// credential-first insertion, the unbounded issuer has already reserved the
/// unique-index entry when it waits on the FK; releasing the account then
/// deadlocks the bounded issuer against it. Test key and principal collisions.
#[tokio::test]
async fn mixed_issuers_waiting_on_an_account_report_duplicates() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = tollgate_store_postgres::test_support::pool(&store);
    for same_key in [true, false] {
        let id = if same_key { 10 } else { 20 };
        let first = key(id, id, 0xa1, None);
        let second = key(
            if same_key { id } else { id + 1 },
            if same_key { id + 1 } else { id },
            0xb2,
            None,
        );
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(tollgate_store_postgres::test_support::issuance_sql::ACCOUNT_LOCK)
            .bind(ACCOUNT.0.to_be_bytes().to_vec())
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        let mut attempts = tokio::task::JoinSet::new();
        let bounded_store = Arc::clone(&store);
        attempts.spawn(async move {
            bounded_store
                .insert_key_within(first, NonZeroUsize::new(32).unwrap(), t(100))
                .await
        });
        wait_for_blocked_operations(&pool, blocker_pid, 1).await;
        let unbounded_store = Arc::clone(&store);
        attempts.spawn(async move { unbounded_store.insert_key(second).await });
        wait_for_blocked_operations(&pool, blocker_pid, 2).await;
        blocker.commit().await.unwrap();

        let outcomes = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            [
                attempts.join_next().await.unwrap().unwrap(),
                attempts.join_next().await.unwrap().unwrap(),
            ]
        })
        .await
        .expect("both issuers finish after the account lock is released");
        assert!(
            matches!(
                outcomes,
                [Ok(()), Err(KeyError::AlreadyExists)] | [Err(KeyError::AlreadyExists), Ok(())]
            ),
            "one success and one duplicate, including principal collisions: {outcomes:?}"
        );
    }
    assert_eq!(store.active_keys(t(100)).await.unwrap().keys.len(), 2);
}

/// Observe the blocker and its queue through PostgreSQL's lock graph, without
/// relying on sleeps to guess whether the issuer has reached the critical point.
async fn wait_for_blocked_operations(pool: &sqlx::PgPool, blocker_pid: i32, expected: i64) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "WITH RECURSIVE blocked(pid) AS (
                    SELECT $1::integer
                    UNION
                    SELECT a.pid FROM pg_stat_activity a JOIN blocked b
                        ON b.pid = ANY(pg_blocking_pids(a.pid))
                 ) SELECT count(*) - 1 FROM blocked",
            )
            .bind(blocker_pid)
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting == expected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("issuers reach the account lock queue");
}

// --- Held rows (GH-109, INVARIANTS.md GL-18) -----------------------------------
//
// Interleavings are placed with row locks and observed through
// `pg_blocking_pids`. The deadlines below only turn a parked call into a
// failure. PostgreSQL only: `MemoryStore` has no row another session can hold.

/// Accounts 1 to `count`, each with a balance of 100 and one lease of 10,
/// the lowest id's lease expiring first.
async fn leased_accounts(
    count: u128,
) -> Option<(Arc<PostgresStore>, Vec<tollgate_core::LeaseGrant>)> {
    let store = empty_store(full_grant_policy()).await?;
    let mut leases = Vec::new();
    for id in 1..=count {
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
        let at = t(i64::try_from(id).unwrap());
        leases.push(
            store
                .acquire(AccountId(id), CostUnits(10), TTL, at)
                .await
                .unwrap()
                .grant,
        );
    }
    Some((store, leases))
}

/// Long after every lease above expired.
const LATER: i64 = 1_000;

/// Longer than any correct call waits, so that a parked one fails.
const PARKED: std::time::Duration = std::time::Duration::from_secs(30);

async fn bounded_reclaim(store: &PostgresStore, limit: usize) -> tollgate_store::ReclaimBatch {
    tokio::time::timeout(
        PARKED,
        store.reclaim_expired_batch(t(LATER), NonZeroUsize::new(limit).unwrap()),
    )
    .await
    .expect("a held row must not park reclaim")
    .expect("a held row is not a failure")
}

fn settled(batch: &tollgate_store::ReclaimBatch) -> Vec<u128> {
    batch
        .reclaimed()
        .iter()
        .map(|lease| lease.account_id.0)
        .collect()
}

async fn assert_all_conserved(store: &PostgresStore, accounts: u128) {
    for id in 1..=accounts {
        let ledger = store.conservation(AccountId(id)).await.unwrap().unwrap();
        assert!(ledger.holds(), "account {id}: {ledger:?}");
    }
}

/// Whether another session could lock the row now.
async fn is_free(pool: &sqlx::PgPool, table: &str, column: &str, id: u128) -> bool {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {table} WHERE {column} = $1 FOR UPDATE NOWAIT"
    )))
    .bind(id.to_be_bytes().to_vec())
    .fetch_one(pool)
    .await
    .is_ok()
}

/// Hold one row of `table` until the transaction ends.
async fn hold_row(
    pool: &sqlx::PgPool,
    table: &str,
    column: &str,
    id: u128,
) -> (sqlx::Transaction<'static, sqlx::Postgres>, i32) {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {table} WHERE {column} = $1 FOR UPDATE"
    )))
    .bind(id.to_be_bytes().to_vec())
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    (blocker, pid)
}

/// The held account's lease is the oldest due, so it is what a page of one
/// would take if holding its account did not remove it from the page.
#[tokio::test]
async fn a_reclaim_defers_a_held_account_and_settles_the_others() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let (blocker, _) = hold(&pool, &[1]).await;

    let page = bounded_reclaim(&store, 1).await;
    assert_eq!(settled(&page), vec![2]);
    assert!(page.is_saturated());

    let batch = bounded_reclaim(&store, 64).await;
    assert!(batch.is_empty());
    assert!(!batch.is_saturated());
    assert_eq!(batch.deferred_accounts(), [AccountId(1)]);
    assert_all_conserved(&store, 2).await;

    blocker.commit().await.unwrap();
    let batch = bounded_reclaim(&store, 64).await;
    assert_eq!(batch.len(), 1);
    assert_eq!(batch.reclaimed()[0].lease_id, leases[0].lease_id);
    assert_eq!(batch.reclaimed()[0].forfeited, CostUnits(10));
    assert!(batch.deferred_accounts().is_empty());
    assert_all_conserved(&store, 2).await;
}

#[tokio::test]
async fn a_reclaim_queues_for_an_account_that_other_work_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, leases)) = leased_accounts(1).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let sweep = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_reclaim(&store, 64).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    // Nothing is held during the wait, the waited-for account's lease included.
    assert!(is_free(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await);
    blocker.commit().await.unwrap();

    let batch = sweep.await.unwrap();
    assert_eq!(settled(&batch), vec![1]);
    assert!(batch.deferred_accounts().is_empty());
    assert_all_conserved(&store, 1).await;
}

/// A release already waiting on a held account holds its lease row, so the
/// sweep can select neither. It still names the account.
#[tokio::test]
async fn a_reclaim_names_a_held_account_whose_leases_are_locked_too() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    let (account, _) = hold(&pool, &[1]).await;
    let (lease, _) = hold_row(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await;

    let batch = bounded_reclaim(&store, 64).await;

    assert!(batch.is_empty());
    assert_eq!(batch.deferred_accounts(), [AccountId(1)]);
    lease.commit().await.unwrap();
    account.commit().await.unwrap();
}

/// Forty held rows at two seconds each would take well past the deadline: the
/// call's waiting is bounded as a whole, and every account it left is named.
#[tokio::test]
async fn a_reclaim_bounds_its_waiting_across_held_accounts() {
    const ACCOUNTS: u128 = 40;
    let _guard = DB_LOCK.lock().await;
    let Some((store, _)) = leased_accounts(ACCOUNTS).await else {
        return;
    };
    let pool = corruption_pool().await;
    let all: Vec<u128> = (1..=ACCOUNTS).collect();
    let (blocker, _) = hold(&pool, &all).await;

    let batch = bounded_reclaim(&store, 64).await;

    assert!(batch.is_empty());
    let mut deferred: Vec<u128> = batch.deferred_accounts().iter().map(|id| id.0).collect();
    deferred.sort_unstable();
    assert_eq!(deferred, all);
    blocker.commit().await.unwrap();
}

#[tokio::test]
async fn reclaim_rotation_reaches_an_account_behind_ones_that_stay_held() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, _)) = leased_accounts(3).await else {
        return;
    };
    let pool = corruption_pool().await;
    // Two would spend a whole call between them, every time, if taken in order.
    let (held, _) = hold(&pool, &[1, 2]).await;
    let (busy, busy_pid) = hold(&pool, &[3]).await;
    let released = {
        let pool = pool.clone();
        tokio::spawn(async move {
            // Free as soon as a call is found waiting for it.
            wait_for_blocked_operations(&pool, busy_pid, 1).await;
            busy.commit().await.unwrap();
        })
    };

    let mut reached = Vec::new();
    // Three calls queue for it first once; more allow for a host too busy to
    // release the row inside that wait, after which the page takes it.
    for _ in 0..12 {
        reached.extend(settled(&bounded_reclaim(&store, 64).await));
        if !reached.is_empty() {
            break;
        }
    }

    assert_eq!(reached, vec![3]);
    released.await.unwrap();
    held.commit().await.unwrap();
}

/// What the queue settles counts against the batch like the page.
#[tokio::test]
async fn queued_reclaims_stop_at_the_batch_limit() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, _)) = leased_accounts(3).await else {
        return;
    };
    wait_patiently(&mut store);
    store
        .acquire(AccountId(1), CostUnits(10), TTL, t(1))
        .await
        .unwrap();
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1, 2]).await;
    let sweep = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_reclaim(&store, 2).await })
    };
    // Account 3 takes one place in the page, leaving one for the two held.
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = sweep.await.unwrap();
    assert!(batch.is_saturated());
    assert_eq!(batch.len(), 2);
    assert!(batch.deferred_accounts().is_empty());
    assert_all_conserved(&store, 3).await;
}

#[tokio::test]
async fn a_configured_lock_timeout_defers_the_reclaim_too() {
    let _guard = DB_LOCK.lock().await;
    let Some(_fixture) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    let store = store_with_options("-c%20lock_timeout%3D100", 4).await;
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_reclaim(&store, 64).await;

    assert!(batch.is_empty());
    assert_eq!(batch.deferred_accounts(), [AccountId(1)]);
    blocker.commit().await.unwrap();
}

/// A failure after part of a call committed says what that part settled, and
/// the queued settlement that fails changes nothing.
#[tokio::test]
async fn a_failed_queued_reclaim_reports_what_the_call_had_settled() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, _)) = leased_accounts(2).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    // One more unit of loss overflows the column.
    set_account_column(&pool, "settlement_loss", i64::MAX).await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let sweep = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .reclaim_expired_batch(t(LATER), DEFAULT_RECLAIM_BATCH_LIMIT)
                .await
        })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let error = sweep
        .await
        .unwrap()
        .expect_err("an overflow is not a held row");
    let reported: Vec<_> = error
        .committed
        .reclaimed()
        .iter()
        .map(|lease| (lease.account_id, lease.forfeited))
        .collect();
    assert_eq!(reported, [(AccountId(2), CostUnits(10))], "{error}");
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tollgate_leases WHERE account_id = $1 AND state = 0",
    )
    .bind(account_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(active, 1);
}

/// A queued account lock that fails for any other reason, on a session that
/// stays usable, is a failed call and not an account quietly left for later.
/// Under repeatable read, the row changing during the wait is such a failure.
#[tokio::test]
async fn a_queued_reclaim_whose_account_lock_fails_otherwise_is_an_error() {
    let _guard = DB_LOCK.lock().await;
    let Some((_fixture, _)) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    let mut store = store_with_options(
        "-c%20default_transaction_isolation%3Drepeatable%5C%20read",
        4,
    )
    .await;
    wait_patiently(&mut store);
    let (mut blocker, blocker_pid) = hold(&pool, &[1]).await;
    sqlx::query("UPDATE tollgate_accounts SET next_fence = next_fence WHERE account_id = $1")
        .bind(account_bytes())
        .execute(&mut *blocker)
        .await
        .unwrap();
    let sweep = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .reclaim_expired_batch(t(LATER), DEFAULT_RECLAIM_BATCH_LIMIT)
                .await
        })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let error = sweep
        .await
        .unwrap()
        .expect_err("a serialization failure is not a held row");
    assert!(error.source.0.contains("could not serialize"), "{error}");
    assert!(error.committed.is_empty());
}

/// End the session found waiting behind `blocker_pid`.
async fn terminate_waiter(pool: &sqlx::PgPool, blocker_pid: i32) {
    wait_for_blocked_operations(pool, blocker_pid, 1).await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE $1 = ANY(pg_blocking_pids(pid))",
    )
    .bind(blocker_pid)
    .execute(pool)
    .await
    .unwrap();
}

fn overage(account: u128, request: u128) -> UsageEvent {
    UsageEvent::new(
        RequestId(request),
        AccountId(account),
        UsageSource::Overage,
        CostUnits(1),
        t(1),
        PolicyRevision::UNSTATED,
        None,
    )
}

/// The refusal of a batch that waited too long, which must return.
async fn gave_up(store: &PostgresStore, events: &[UsageEvent]) -> String {
    let outcome = tokio::time::timeout(PARKED, UsageSink::ingest(store, events, t(2)))
        .await
        .expect("a held row must not park ingest");
    let Err(tollgate_store::IngestError::Unavailable(error)) = outcome else {
        panic!("a held row is retryable: {outcome:?}");
    };
    assert!(error.0.contains("ingest gave up waiting"), "{error}");
    error.0
}

async fn recorded_events(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM tollgate_usage_events")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// One held account refuses the whole batch, names that account, and leaves
/// the other account's rows free for its own work. The replay is exact.
#[tokio::test]
async fn ingest_gives_up_on_a_held_account_and_records_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let events = [usage(&leases[0], 1, 3, 1), usage(&leases[1], 2, 4, 2)];
    let (blocker, _) = hold(&pool, &[1]).await;

    let error = gave_up(&store, &events).await;

    assert!(
        error.contains(&format!("(held accounts: {})", AccountId(1))),
        "{error}"
    );
    assert_eq!(recorded_events(&pool).await, 0);
    assert!(is_free(&pool, "tollgate_accounts", "account_id", 2).await);
    assert!(is_free(&pool, "tollgate_leases", "lease_id", leases[1].lease_id.0).await);
    // The other account's own batch is accepted while the first stays held.
    let alone = UsageSink::ingest(&*store, &events[1..], t(2))
        .await
        .unwrap();
    assert_eq!(alone.accepted, 1);

    blocker.commit().await.unwrap();
    let replay = UsageSink::ingest(&*store, &events, t(3)).await.unwrap();
    assert_eq!((replay.accepted, replay.duplicate), (1, 1));
    assert_all_conserved(&store, 2).await;
}

#[tokio::test]
async fn ingest_gives_up_on_a_held_lease_row() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    let events = [usage(&leases[0], 1, 3, 1)];
    let (blocker, _) = hold_row(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await;

    let error = gave_up(&store, &events).await;

    assert!(
        error.contains("none of its account rows is held"),
        "{error}"
    );
    assert_eq!(recorded_events(&pool).await, 0);
    blocker.commit().await.unwrap();
    let replay = UsageSink::ingest(&*store, &events, t(3)).await.unwrap();
    assert_eq!(replay.accepted, 1);
}

/// The waits ingest does not make by selecting rows: an activity insert behind
/// its credential row, and an event insert behind an uncommitted one with the
/// same request id.
#[tokio::test]
async fn ingest_gives_up_on_rows_its_inserts_wait_for() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, _)) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    store.insert_key(key(7, 11, 0xa1, None)).await.unwrap();
    let mut attributed = overage(1, 1);
    attributed.key_id = Some(KeyId(7));
    let (credential, _) = hold_row(&pool, "tollgate_credential_keys", "key_id", 7).await;
    gave_up(&store, &[attributed]).await;
    assert_eq!(recorded_events(&pool).await, 0);
    credential.commit().await.unwrap();

    let mut rival = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO tollgate_usage_events (request_id, account_id, units, occurred_at_us)
         VALUES ($1, $2, 1, 0)",
    )
    .bind(2u128.to_be_bytes().to_vec())
    .bind(account_bytes())
    .execute(&mut *rival)
    .await
    .unwrap();
    gave_up(&store, &[overage(1, 2)]).await;
    rival.rollback().await.unwrap();

    let replay = UsageSink::ingest(&*store, &[attributed, overage(1, 2)], t(3))
        .await
        .unwrap();
    assert_eq!(replay.accepted, 2);
    assert_all_conserved(&store, 1).await;
}

#[tokio::test]
async fn ingest_queues_for_an_account_that_other_work_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, leases)) = leased_accounts(1).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let ingest = {
        let store = Arc::clone(&store);
        let event = usage(&leases[0], 1, 3, 1);
        tokio::spawn(async move { UsageSink::ingest(&*store, &[event], t(2)).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    assert_eq!(ingest.await.unwrap().unwrap().accepted, 1);
    assert_all_conserved(&store, 1).await;
}

#[tokio::test]
async fn an_ingest_that_loses_its_session_is_not_reported_as_a_held_row() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, leases)) = leased_accounts(1).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let ingest = {
        let store = Arc::clone(&store);
        let event = usage(&leases[0], 1, 3, 1);
        tokio::spawn(async move { UsageSink::ingest(&*store, &[event], t(2)).await })
    };
    terminate_waiter(&pool, blocker_pid).await;

    let error = ingest.await.unwrap().expect_err("the session ended");
    assert!(error.is_retryable());
    assert!(!error.to_string().contains("gave up waiting"), "{error}");
    blocker.commit().await.unwrap();
}

// --- Deferred ingest (#131, INVARIANTS.md 7 and 18) ----------------------------

/// A deferring ingest that must return, and the events it left.
async fn deferring(
    store: &PostgresStore,
    events: &[UsageEvent],
) -> (tollgate_store::IngestReport, Vec<u128>) {
    let outcome = tokio::time::timeout(PARKED, store.ingest_deferring(events, t(2)))
        .await
        .expect("a held row must not park ingest")
        .expect("a held row is deferred, not a failure");
    let mut left = events.to_vec();
    let report = outcome.settle(&mut left).unwrap();
    (
        report,
        left.iter().map(|event| event.request_id.0).collect(),
    )
}

#[tokio::test]
async fn a_deferring_ingest_records_the_free_accounts_and_defers_a_held_one() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let events = [
        usage(&leases[0], 1, 3, 1),
        usage(&leases[1], 2, 4, 2),
        overage(1, 3),
        overage(2, 4),
    ];
    let (blocker, _) = hold(&pool, &[1]).await;
    logged_rows::capture();

    let (report, left) = deferring(&store, &events).await;

    assert_eq!((report.accepted, report.rejected), (2, 0));
    assert_eq!(report.unattributed, Some(2));
    assert_eq!(left, [1, 3]);
    assert_eq!(recorded_events(&pool).await, 2);
    assert_eq!(logged_rows::deferrals(), [(1, AccountId(1).to_string())]);
    assert!(is_free(&pool, "tollgate_accounts", "account_id", 2).await);
    assert!(is_free(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await);

    // A batch of the held account alone records nothing, and says so.
    let (report, left) = deferring(&store, &[events[0], events[2]]).await;
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (0, 0, 0)
    );
    assert_eq!(left, [1, 3]);

    blocker.commit().await.unwrap();
    logged_rows::capture();
    // Deferred request ids were never claimed.
    let (report, left) = deferring(&store, &events).await;
    assert_eq!((report.accepted, report.duplicate), (2, 2));
    assert!(left.is_empty());
    assert!(logged_rows::deferrals().is_empty());
    assert_all_conserved(&store, 2).await;
}

/// A lease row held with its account free defers that account. An event that
/// names the held lease for another account is a mismatch whatever the lease's
/// state, so it is rejected and defers nobody.
#[tokio::test]
async fn a_deferring_ingest_defers_the_account_of_a_held_lease() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let mut mismatched = usage(&leases[0], 3, 1, 1);
    mismatched.account_id = AccountId(2);
    let events = [
        usage(&leases[0], 1, 3, 1),
        usage(&leases[1], 2, 4, 2),
        mismatched,
        overage(1, 4),
    ];
    let (blocker, _) = hold_row(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await;

    let (report, left) = deferring(&store, &events).await;

    assert_eq!((report.accepted, report.rejected), (1, 1));
    assert_eq!(left, [1, 4]);
    blocker.commit().await.unwrap();
    let (report, left) = deferring(&store, &events).await;
    assert_eq!(
        (report.accepted, report.duplicate, report.rejected),
        (2, 1, 1)
    );
    assert!(left.is_empty());
    assert_all_conserved(&store, 2).await;
}

/// The rows an activity insert waits for: the credential it references and the
/// activity row it updates. Each defers its own account, and only for an event
/// that names the credential for that account.
#[tokio::test]
async fn a_deferring_ingest_defers_the_account_of_a_held_credential() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, _)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    store.insert_key(key(7, 11, 0xa1, None)).await.unwrap();
    let mut second = key(8, 12, 0xa2, None);
    second.account_id = AccountId(2);
    store.insert_key(second).await.unwrap();
    let attributed = |account: u128, request: u128, key: u128| {
        let mut event = overage(account, request);
        event.key_id = Some(KeyId(key));
        event
    };

    for (round, (table, activity_recorded)) in [
        ("tollgate_credential_keys", false),
        ("tollgate_credential_activity", true),
    ]
    .into_iter()
    .enumerate()
    {
        let request = 10 * (round as u128 + 1);
        if activity_recorded {
            // Both activity rows exist, with older times than what follows.
            sqlx::query("UPDATE tollgate_credential_activity SET last_committed_at_us = 0")
                .execute(&pool)
                .await
                .unwrap();
        }
        let (blocker, _) = hold_row(&pool, table, "key_id", 7).await;
        let events = [
            attributed(1, request, 7),
            attributed(2, request + 1, 8),
            // Names account 1's credential for account 2: unattributed.
            attributed(2, request + 2, 7),
        ];

        let (report, left) = deferring(&store, &events).await;

        assert_eq!(left, [request], "{table}");
        assert_eq!(
            (report.accepted, report.unattributed),
            (2, Some(1)),
            "{table}"
        );
        blocker.commit().await.unwrap();
        let (report, left) = deferring(&store, &events[..1]).await;
        assert_eq!(
            (report.accepted, report.unattributed),
            (1, Some(0)),
            "{table}"
        );
        assert!(left.is_empty());
    }
    assert_all_conserved(&store, 2).await;
}

/// A credential with no activity row yet has none to wait for.
#[tokio::test]
async fn a_deferring_ingest_keeps_a_credential_never_yet_active() {
    let _guard = DB_LOCK.lock().await;
    let Some((store, _)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let mut second = key(8, 12, 0xa2, None);
    second.account_id = AccountId(2);
    store.insert_key(second).await.unwrap();
    let mut event = overage(2, 1);
    event.key_id = Some(KeyId(8));
    let (blocker, _) = hold(&pool, &[1]).await;

    let (report, left) = deferring(&store, &[overage(1, 2), event]).await;

    assert_eq!((report.accepted, report.unattributed), (1, Some(0)));
    assert_eq!(left, [2]);
    blocker.commit().await.unwrap();
}

/// Ordinary contention is waited out, as by `ingest`, and defers nothing.
#[tokio::test]
async fn a_deferring_ingest_queues_for_an_account_that_other_work_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, leases)) = leased_accounts(1).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let ingest = {
        let store = Arc::clone(&store);
        let event = usage(&leases[0], 1, 3, 1);
        tokio::spawn(async move { store.ingest_deferring(&[event], t(2)).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    assert_eq!(
        ingest.await.unwrap().unwrap(),
        tollgate_store::IngestOutcome::complete(tollgate_store::IngestReport {
            accepted: 1,
            unattributed: Some(1),
            ..Default::default()
        })
    );
}

/// Only a wait that ran out leads to deferral. A lost session is a failure of
/// the call, and so is a wait that skipping rows cannot avoid: an insert behind
/// an uncommitted event with the same request id.
#[tokio::test]
async fn a_deferring_ingest_fails_for_what_deferral_cannot_answer() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, _)) = leased_accounts(1).await else {
        return;
    };
    let pool = corruption_pool().await;
    let mut rival = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO tollgate_usage_events (request_id, account_id, units, occurred_at_us)
         VALUES ($1, $2, 1, 0)",
    )
    .bind(2u128.to_be_bytes().to_vec())
    .bind(account_bytes())
    .execute(&mut *rival)
    .await
    .unwrap();
    let refused = tokio::time::timeout(PARKED, store.ingest_deferring(&[overage(1, 2)], t(2)))
        .await
        .expect("a held row must not park ingest")
        .expect_err("the insert still waits");
    assert!(refused.is_retryable());
    assert!(
        refused.to_string().contains("ingest gave up waiting"),
        "{refused}"
    );
    rival.rollback().await.unwrap();

    wait_patiently(&mut store);
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let ingest = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { store.ingest_deferring(&[overage(1, 3)], t(2)).await })
    };
    terminate_waiter(&pool, blocker_pid).await;
    let error = ingest.await.unwrap().expect_err("the session ended");
    assert!(!error.to_string().contains("gave up waiting"), "{error}");
    blocker.commit().await.unwrap();
    assert_eq!(recorded_events(&pool).await, 0);
}

/// The production writer over the production store: a held account row delays
/// no other account's billing, including events queued behind the held one, and
/// the held events are recorded once the row is free, with nothing done but
/// letting it go (INVARIANTS.md 7 and 18).
#[tokio::test]
async fn the_usage_writer_bills_free_accounts_while_a_row_is_held_and_the_rest_after() {
    use tollgate_client::{SystemClock, UsageWriter, UsageWriterConfig};

    let _guard = DB_LOCK.lock().await;
    let Some((store, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    let (recorder, writer) = UsageWriter::spawn(
        Arc::clone(&store) as Arc<dyn UsageSink>,
        Arc::new(SystemClock),
        UsageWriterConfig {
            queue_capacity: 64,
            max_batch: 8,
            flush_interval: std::time::Duration::from_millis(10),
            retry_backoff: std::time::Duration::from_millis(50),
            shutdown_drain_deadline: std::time::Duration::from_secs(20),
            ingest_timeout: std::time::Duration::from_secs(10),
        },
    )
    .unwrap();
    let record = |event: UsageEvent| recorder.try_reserve().unwrap().record(event);
    let billed = async |expected: [u64; 2]| {
        tokio::time::timeout(PARKED, async {
            loop {
                let mut units = [0; 2];
                for (id, units) in units.iter_mut().enumerate() {
                    *units = store
                        .usage_recorded(AccountId(id as u128 + 1))
                        .await
                        .unwrap()
                        .get();
                }
                if units == expected {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("billing did not reach {expected:?}"));
    };
    let (blocker, _) = hold(&pool, &[1]).await;

    // One batch of both accounts, then more behind it.
    record(usage(&leases[0], 1, 1, 1));
    record(usage(&leases[1], 2, 1, 1));
    billed([0, 1]).await;
    record(usage(&leases[0], 3, 1, 1));
    record(usage(&leases[1], 4, 1, 1));
    billed([0, 2]).await;
    tokio::time::timeout(PARKED, async {
        while recorder.health().deferred != 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both events of the held account are held");

    blocker.commit().await.unwrap();
    billed([2, 2]).await;
    let stats = writer.shutdown().await.unwrap();
    assert_eq!(
        (stats.accepted, stats.duplicate, stats.rejected, stats.lost),
        (4, 0, 0, 0)
    );
    assert_all_conserved(&store, 2).await;
}

/// A store whose sessions start with `options`, over at most `connections`.
async fn store_with_options(options: &str, connections: u32) -> Arc<PostgresStore> {
    let url = std::env::var("TOLLGATE_PG_URL").expect("caller already gated on TOLLGATE_PG_URL");
    let separator = if url.contains('?') { '&' } else { '?' };
    PostgresStore::connect_with(
        &format!("{url}{separator}options={options}"),
        full_grant_policy(),
        PoolConfig {
            max_connections: connections,
            ..PoolConfig::default()
        },
    )
    .await
    .unwrap()
}

/// The setting in force, in milliseconds, after `configured` is tightened to
/// `bound`, by the statement the store sends.
async fn tightened(pool: &sqlx::PgPool, setting: &str, configured: u32, bound: u32) -> i64 {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT set_config($1, $2, true)")
        .bind(setting)
        .bind(configured.to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(tollgate_store_postgres::test_support::TIGHTEN_TIMEOUT)
        .bind(setting)
        .bind(i64::from(bound))
        .execute(&mut *tx)
        .await
        .unwrap();
    let effective = sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM current_setting($1)::interval) * 1000)::bigint",
    )
    .bind(setting)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    effective
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(48))]

    /// A bound only tightens: whatever is configured, in whatever unit
    /// PostgreSQL reports it, the shorter of the two applies, and a disabled
    /// setting counts as longer than any bound.
    #[test]
    fn a_tightened_timeout_never_loosens_a_configured_one(
        setting in proptest::sample::select(vec!["lock_timeout", "statement_timeout"]),
        configured in proptest::prop_oneof![
            proptest::strategy::Just(0_u32),
            1_u32..5_000,
            // Whole seconds, minutes and days are reported in those units.
            proptest::strategy::Strategy::prop_map(1_u32..90, |seconds| seconds * 1_000),
            proptest::strategy::Strategy::prop_map(1_u32..90, |minutes| minutes * 60_000),
            proptest::strategy::Strategy::prop_map(1_u32..3, |days| days * 86_400_000),
        ],
        bound in 1_u32..120_000,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let effective = runtime.block_on(async {
            let _guard = DB_LOCK.lock().await;
            empty_store(full_grant_policy()).await?;
            Some(tightened(&corruption_pool().await, setting, configured, bound).await)
        });
        if let Some(effective) = effective {
            let expected = if configured == 0 { bound } else { configured.min(bound) };
            proptest::prop_assert_eq!(effective, i64::from(expected));
        }
    }
}

/// The timeouts in force for each lease update since the last call.
async fn recorded_timeouts(pool: &sqlx::PgPool) -> Vec<(String, String)> {
    sqlx::query_as("DELETE FROM tollgate_test_timeouts RETURNING statement, waiting")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// The bounds cover waiting only: the writes that follow run under the
/// session's own statement timeout, ingest keeps a configured lock timeout
/// shorter than its own, and nothing stays on the pooled connection.
#[tokio::test]
async fn bounded_waits_end_before_the_work_that_follows_them() {
    let _guard = DB_LOCK.lock().await;
    let Some((_, leases)) = leased_accounts(2).await else {
        return;
    };
    let pool = corruption_pool().await;
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS tollgate_test_timeouts;
         CREATE TABLE tollgate_test_timeouts (statement TEXT, waiting TEXT);
         CREATE OR REPLACE FUNCTION tollgate_test_record_timeouts() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
             INSERT INTO tollgate_test_timeouts VALUES
                 (current_setting('statement_timeout'), current_setting('lock_timeout'));
             RETURN NULL;
         END $$;
         DROP TRIGGER IF EXISTS tollgate_test_record_timeouts ON tollgate_leases;
         CREATE TRIGGER tollgate_test_record_timeouts AFTER UPDATE ON tollgate_leases
             FOR EACH STATEMENT EXECUTE FUNCTION tollgate_test_record_timeouts()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut ingests = Vec::new();
    let mut queued = Vec::new();
    let mut left = Vec::new();
    for (request, configured) in [(1u128, "1h"), (2, "100ms")] {
        let store = store_with_options(
            &format!("-c%20statement_timeout%3D1h%20-c%20lock_timeout%3D{configured}"),
            1,
        )
        .await;
        UsageSink::ingest(&*store, &[usage(&leases[0], request, 1, 1)], t(2))
            .await
            .unwrap();
        ingests.push(recorded_timeouts(&pool).await);
        if configured == "1h" {
            // Account 2's lease, settled through the queue.
            let mut patient =
                store_with_options("-c%20statement_timeout%3D1h%20-c%20lock_timeout%3D1h", 1).await;
            wait_patiently(&mut patient);
            // A lengthened wait is what bounds that store's ingest too.
            UsageSink::ingest(&*patient, &[usage(&leases[0], 3, 1, 1)], t(2))
                .await
                .unwrap();
            ingests.push(recorded_timeouts(&pool).await);
            let (blocker, blocker_pid) = hold(&pool, &[2]).await;
            let (other, _) =
                hold_row(&pool, "tollgate_leases", "lease_id", leases[0].lease_id.0).await;
            let sweep = {
                let store = Arc::clone(&patient);
                tokio::spawn(async move { bounded_reclaim(&store, 64).await })
            };
            wait_for_blocked_operations(&pool, blocker_pid, 1).await;
            blocker.commit().await.unwrap();
            assert_eq!(settled(&sweep.await.unwrap()), vec![2]);
            other.commit().await.unwrap();
            queued = recorded_timeouts(&pool).await;
        }
        let setting: (String, String) = sqlx::query_as(
            "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')",
        )
        .fetch_one(&tollgate_store_postgres::test_support::pool(&store))
        .await
        .unwrap();
        left.push(setting);
    }
    sqlx::raw_sql(
        "DROP FUNCTION tollgate_test_record_timeouts() CASCADE; DROP TABLE tollgate_test_timeouts",
    )
    .execute(&pool)
    .await
    .unwrap();

    let setting = |statement: &str, waiting: &str| (statement.to_owned(), waiting.to_owned());
    assert_eq!(
        ingests,
        [
            vec![setting("1h", "2s")],
            vec![setting("1h", "1min")],
            vec![setting("1h", "100ms")],
        ]
    );
    assert_eq!(queued, [setting("1h", "1min")]);
    assert_eq!(left, [setting("1h", "1h"), setting("1h", "100ms")]);
}

// --- Writes behind held rows (GH-130, INVARIANTS.md GL-18) ---------------------

type Attempt = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;

fn attempt<T, E: std::fmt::Display>(
    call: impl std::future::Future<Output = Result<T, E>> + Send + 'static,
) -> Attempt {
    Box::pin(async move { call.await.map(drop).map_err(|error| error.to_string()) })
}

/// Which of the database's two bounds a write is expected to end by: a
/// statement that locks a row has one for all of its waiting, and any other
/// wait is a single lock wait.
const SELECTION: &str = "statement timeout";
const LOCK_WAIT: &str = "lock timeout";

/// Longer than any bounded write takes, and short enough that a parked one
/// fails the test rather than timing it out.
const UNBOUNDED: std::time::Duration = std::time::Duration::from_secs(8);

/// Every write other than reclaim and ingest, each behind a row it needs, ends
/// within the store's own bound, with no caller deadline and nothing changed.
#[tokio::test]
async fn every_write_gives_up_on_a_held_row_and_changes_nothing() {
    let _guard = DB_LOCK.lock().await;
    if empty_store(full_grant_policy()).await.is_none() {
        return;
    }
    // A connection per write, so that none waits on the pool instead.
    let store = store_with_options("", 40).await;
    let pool = corruption_pool().await;

    // 1: its account row is held. 2: a lease row and a credential row are held.
    // 3: a snapshot row is held. 4: only the account row behind a lease is held.
    // 5: a snapshot row only a status change reaches is held.
    for id in 1..=5 {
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
    let mut leases = Vec::new();
    for id in [2, 4] {
        leases.push(
            store
                .acquire(AccountId(id), CostUnits(10), TTL, t(1))
                .await
                .unwrap()
                .grant,
        );
    }
    let [held_lease, behind_account] = leases.try_into().unwrap();
    // A recorded charge on each lease, of no units so that both still release
    // their whole grant.
    UsageSink::ingest(
        &*store,
        &[
            usage(&held_lease, 60, 0, 1),
            usage(&behind_account, 61, 0, 1),
        ],
        t(2),
    )
    .await
    .unwrap();
    let credential = |id: u128, account: u128| KeyRecord {
        account_id: AccountId(account),
        ..key(id, id, 0xa1, None)
    };
    store.insert_key(credential(20, 2)).await.unwrap();
    for (principal, account) in [(30, 3), (50, 5)] {
        publish(
            &store,
            Principal(principal),
            account_snapshot(AccountId(account), 1, AccountStatus::Active),
        )
        .await;
    }

    let mut blockers = vec![hold(&pool, &[1, 4]).await.0];
    for (table, column, id) in [
        ("tollgate_leases", "lease_id", held_lease.lease_id.0),
        ("tollgate_credential_keys", "key_id", 20),
        ("tollgate_snapshots", "principal", 30),
        ("tollgate_snapshots", "principal", 50),
    ] {
        blockers.push(hold_row(&pool, table, column, id).await.0);
    }
    // An account another session has created and not committed.
    let mut creator = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO tollgate_accounts
         (account_id, balance, deposited, status, capacity_class, next_fence,
          usage_recorded, settlement_loss, overage_recorded)
         VALUES ($1, 0, 0, 'Active', 'Assured', 1, 0, 0, 0)",
    )
    .bind(9u128.to_be_bytes().to_vec())
    .execute(&mut *creator)
    .await
    .unwrap();
    blockers.push(creator);

    macro_rules! write {
        ($name:literal, $bound:expr, |$store:ident| $call:expr) => {{
            let $store = Arc::clone(&store);
            ($name, $bound, attempt(async move { $call.await }))
        }};
    }
    let writes: Vec<(&str, &str, Attempt)> = vec![
        write!("acquire", SELECTION, |s| s.acquire(
            AccountId(1),
            CostUnits(1),
            TTL,
            t(2)
        )),
        write!("release, lease held", SELECTION, |s| s.release(
            held_lease.lease_id,
            held_lease.fencing_token,
            CostUnits(10),
            t(2)
        )),
        write!("release, account held", SELECTION, |s| s.release(
            behind_account.lease_id,
            behind_account.fencing_token,
            CostUnits(10),
            t(2)
        )),
        write!("consolidate, lease held", SELECTION, |s| s.consolidate(
            held_lease.lease_id,
            held_lease.fencing_token,
            CostUnits(10),
            CostUnits(10),
            CostUnits::ZERO,
            TTL,
            t(2)
        )),
        write!("credit, lease held", SELECTION, |s| {
            let note = CreditNote::operator("ops", "r").unwrap();
            async move { AdminStore::credit_usage(&*s, AccountId(2), RequestId(60), &note, t(2)).await }
        }),
        write!("credit, account held", SELECTION, |s| {
            let note = CreditNote::operator("ops", "r").unwrap();
            async move { AdminStore::credit_usage(&*s, AccountId(4), RequestId(61), &note, t(2)).await }
        }),
        write!("deposit", SELECTION, |s| AdminStore::deposit(
            &*s,
            AccountId(1),
            CostUnits(1)
        )),
        write!("create account", LOCK_WAIT, |s| AdminStore::create_account(
            &*s,
            AccountConfig {
                account_id: AccountId(9),
                initial_balance: CostUnits(1),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            }
        )),
        write!("account status", SELECTION, |s| {
            AdminStore::set_account_status(&*s, AccountId(1), AccountStatus::Suspended)
        }),
        write!("capacity class", SELECTION, |s| {
            AdminStore::set_capacity_class(&*s, AccountId(1), CapacityClass::BestEffort)
        }),
        write!("budget schedule", SELECTION, |s| {
            AdminStore::set_budget_schedule(
                &*s,
                AccountId(1),
                Some(monthly(5)),
                jiff::Timestamp::UNIX_EPOCH,
            )
        }),
        write!("issue credential", SELECTION, |s| s
            .insert_key(credential(10, 1))),
        write!("issue bounded credential", SELECTION, |s| s
            .insert_key_within(credential(11, 1), NonZeroUsize::MIN, t(2))),
        write!("publish, account held", SELECTION, |s| {
            AdminStore::publish_snapshot(
                &*s,
                Principal(40),
                publishable(Arc::new(account_snapshot(
                    AccountId(1),
                    1,
                    AccountStatus::Active,
                ))),
            )
        }),
        write!("publish, snapshot held", SELECTION, |s| {
            AdminStore::publish_snapshot(
                &*s,
                Principal(30),
                publishable(Arc::new(account_snapshot(
                    AccountId(3),
                    2,
                    AccountStatus::Active,
                ))),
            )
        }),
        write!("remove snapshot", SELECTION, |s| {
            AdminStore::remove_snapshot(&*s, Principal(30))
        }),
        write!("status restamp", LOCK_WAIT, |s| {
            AdminStore::set_account_status(&*s, AccountId(5), AccountStatus::Suspended)
        }),
        write!("revoke credential", SELECTION, |s| s
            .revoke_key(KeyId(20), t(2))),
        write!("publish for credential", SELECTION, |s| s
            .publish_key_snapshot_next(
                AccountId(2),
                KeyId(20),
                publishable(Arc::new(account_snapshot(
                    AccountId(2),
                    1,
                    AccountStatus::Active
                )))
            )),
        write!("remove for credential", SELECTION, |s| s
            .remove_key_snapshot(AccountId(2), KeyId(20))),
    ];
    let running: Vec<_> = writes
        .into_iter()
        .map(|(name, bound, call)| {
            (
                name,
                bound,
                tokio::spawn(tokio::time::timeout(UNBOUNDED, call)),
            )
        })
        .collect();
    for (name, bound, call) in running {
        let error = call
            .await
            .unwrap()
            .unwrap_or_else(|_| panic!("{name}: a held row parked the write"))
            .expect_err(name);
        assert!(error.contains(bound), "{name}: {error}");
    }

    for blocker in blockers {
        blocker.rollback().await.unwrap();
    }
    for id in 1..=5 {
        let view = AdminStore::account_view(&*store, AccountId(id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.status, AccountStatus::Active, "account {id}");
        assert_eq!(view.capacity_class, CapacityClass::Assured, "account {id}");
        assert_eq!(view.schedule, None, "account {id}");
    }
    assert_eq!(store.balance(AccountId(1)).await.unwrap(), CostUnits(100));
    assert_eq!(store.balance(AccountId(2)).await.unwrap(), CostUnits(90));
    assert_eq!(store.balance(AccountId(4)).await.unwrap(), CostUnits(90));
    assert!(store.conservation(AccountId(9)).await.unwrap().is_none());
    assert_eq!(store.active_keys(t(2)).await.unwrap().keys.len(), 1);
    for principal in [30, 50] {
        assert_eq!(
            status_of(&store, Principal(principal)).await,
            (AccountStatus::Active, Generation(1))
        );
    }
    assert_all_conserved(&store, 5).await;
    for (account, request) in [(2, 60), (4, 61)] {
        let charge = AdminStore::recorded_charge(&*store, AccountId(account), RequestId(request))
            .await
            .unwrap();
        assert_eq!(charge.credit, None, "request {request}");
    }
    // Each lease the held rows kept from settling settles now.
    for lease in [held_lease, behind_account] {
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(10), t(2))
            .await
            .unwrap();
    }
    assert_all_conserved(&store, 5).await;
}

/// A caller that stops waiting leaves its statement running on the pooled
/// connection, so only the store's own bound hands the connection back. More
/// abandoned calls than the pool has connections must not stop another
/// account's work.
#[tokio::test]
async fn abandoned_calls_on_a_held_account_do_not_exhaust_the_pool() {
    let _guard = DB_LOCK.lock().await;
    if leased_accounts(2).await.is_none() {
        return;
    }
    let store = store_with_options("", 2).await;
    let pool = corruption_pool().await;
    let (blocker, _) = hold(&pool, &[1]).await;

    for _ in 0..4 {
        let abandoned = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            store.acquire(AccountId(1), CostUnits(1), TTL, t(2)),
        )
        .await;
        assert!(!matches!(abandoned, Ok(Ok(_))), "the account is held");
    }
    tokio::time::timeout(
        UNBOUNDED,
        store.acquire(AccountId(2), CostUnits(1), TTL, t(2)),
    )
    .await
    .expect("abandoned calls must hand their connections back")
    .expect("a free account is granted while another is held");

    blocker.rollback().await.unwrap();
    assert_all_conserved(&store, 2).await;
}

/// A shorter `lock_timeout` the operator configured still ends a write's wait.
#[tokio::test]
async fn a_configured_lock_timeout_ends_a_write_sooner() {
    let _guard = DB_LOCK.lock().await;
    if leased_accounts(1).await.is_none() {
        return;
    }
    let store = store_with_options("-c%20lock_timeout%3D100ms", 1).await;
    let pool = corruption_pool().await;
    let (blocker, _) = hold(&pool, &[1]).await;

    let error = tokio::time::timeout(
        UNBOUNDED,
        AdminStore::set_budget_schedule(
            &*store,
            AccountId(1),
            Some(monthly(5)),
            jiff::Timestamp::UNIX_EPOCH,
        ),
    )
    .await
    .expect("a held row must not park the write")
    .expect_err("the account is held")
    .to_string();
    assert!(error.contains(LOCK_WAIT), "{error}");
    blocker.rollback().await.unwrap();
}

#[path = "../../tollgate-store/tests/support/account_view.rs"]
mod account_view;

#[tokio::test]
async fn an_unknown_account_view_is_absent_not_empty() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_view::an_unknown_account_is_absent_not_empty(&*store).await;
}

#[tokio::test]
async fn the_account_view_reports_what_was_administered() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = empty_store(GrantPolicy::default()).await else {
        return;
    };
    account_view::the_view_reports_what_was_administered(&*store).await;
}

#[tokio::test]
async fn funding_out_on_lease_is_not_reported_as_usage() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = empty_store(full_grant_policy()).await else {
        return;
    };
    account_view::funding_out_on_lease_is_not_reported_as_usage(&*store).await;
}

#[tokio::test]
async fn setting_a_budget_schedule_reports_what_it_replaced() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = empty_store(GrantPolicy::default()).await else {
        return;
    };
    account_view::setting_a_schedule_reports_what_it_replaced(&*store).await;
}

#[path = "../../tollgate-store/tests/support/billing_cycles.rs"]
mod billing_cycles;

#[tokio::test]
async fn a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 0).await else {
        return;
    };
    billing_cycles::a_billing_date_reset_on_the_same_plan_re_anchors_the_open_cycle(&*store).await;
}

#[tokio::test]
async fn an_upgrade_that_resets_the_billing_date_starts_a_new_cycle() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 0).await else {
        return;
    };
    billing_cycles::an_upgrade_that_resets_the_billing_date_starts_a_new_cycle(&*store).await;
}

#[tokio::test]
async fn a_billing_cycle_records_at_most_its_start_limit() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 0).await else {
        return;
    };
    billing_cycles::a_billing_cycle_records_at_most_its_start_limit(&*store).await;
}

#[tokio::test]
async fn a_provisioner_cannot_leave_an_open_cycle_an_operator_funded() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 0).await else {
        return;
    };
    billing_cycles::a_provisioner_cannot_leave_an_open_cycle_an_operator_funded(&*store).await;
}

#[path = "../../tollgate-store/tests/support/admin_receipts.rs"]
mod admin_receipts;

#[tokio::test]
async fn concurrent_budget_receipts_form_one_serial_history() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    admin_receipts::budget_receipts_form_a_serial_history(store).await;
}

#[tokio::test]
async fn credential_receipts_identify_issuance_and_concurrent_revocation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    admin_receipts::credential_receipts_capture_lifecycle(store).await;
}

/// Force the second request to start before the first can commit. An UPDATE
/// self-join retains the earlier statement snapshot here and misreports 100
/// as the predecessor of both updates.
#[tokio::test]
async fn queued_budget_updates_report_the_locked_predecessor() {
    use tollgate_store::AdminState;
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    wait_patiently(&mut store);
    store
        .set_budget_schedule(
            ACCOUNT,
            Some(admin_receipts::schedule(100)),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .unwrap();
    let pool = tollgate_store_postgres::test_support::pool(&store);
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(tollgate_store_postgres::test_support::issuance_sql::ACCOUNT_LOCK)
        .bind(ACCOUNT.0.to_be_bytes().to_vec())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for (waiting, allowance) in [(1, 200), (2, 300)] {
        let store = Arc::clone(&store);
        tasks.spawn(async move {
            (
                allowance,
                store
                    .set_budget_schedule(
                        ACCOUNT,
                        Some(admin_receipts::schedule(allowance)),
                        jiff::Timestamp::UNIX_EPOCH,
                    )
                    .await,
            )
        });
        wait_for_blocked_operations(&pool, pid, waiting).await;
    }
    blocker.commit().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(result) = tasks.join_next().await {
            let (allowance, receipt) = result.unwrap();
            let receipt = receipt.unwrap();
            assert_eq!(
                receipt.before,
                AdminState::Budget {
                    schedule: Some(admin_receipts::schedule(allowance - 100)),
                    held: true,
                }
            );
            assert_eq!(
                receipt.after,
                AdminState::Budget {
                    schedule: Some(admin_receipts::schedule(allowance)),
                    held: true,
                }
            );
        }
    })
    .await
    .expect("queued budget mutations complete");
    assert_eq!(
        store.account_view(ACCOUNT).await.unwrap().unwrap().schedule,
        Some(admin_receipts::schedule(300))
    );
}

#[tokio::test]
async fn credential_auditing_refuses_a_corrupt_owner_without_retiring_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let pool = tollgate_store_postgres::test_support::pool(&store);
    // BYTEA account IDs have no length constraint. A valid FK alone therefore
    // cannot establish that an owner can be represented by an audit receipt.
    sqlx::query(
        "INSERT INTO tollgate_accounts
        (account_id, balance, deposited, status, capacity_class, next_fence,
         usage_recorded, settlement_loss, overage_recorded)
        VALUES ($1, 0, 0, 'Active', 'Assured', 1, 0, 0, 0)",
    )
    .bind(vec![1u8])
    .execute(&pool)
    .await
    .unwrap();
    let key = KeyId(900);
    sqlx::query(
        "INSERT INTO tollgate_credential_keys
        (key_id, account_id, principal, digest, not_after_is_lower_bound)
        VALUES ($1, $2, $1, $3, FALSE)",
    )
    .bind(key.0.to_be_bytes().to_vec())
    .bind(vec![1u8])
    .bind(vec![0u8; 32])
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        store.revoke_key_audited(key, t(100)).await,
        Err(KeyError::Storage(_))
    ));
    let revoked: bool = sqlx::query_scalar(
        "SELECT revoked_at_us IS NOT NULL
        FROM tollgate_credential_keys WHERE key_id = $1",
    )
    .bind(key.0.to_be_bytes().to_vec())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        !revoked,
        "invalid audit evidence must not commit a retirement"
    );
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// GL-130: one unit left and a quote of 252. The consolidation floor re-grants
/// the tail, so only the grant's evidence can say the quote is unfundable;
/// another instance's acquire is refused with the same attested remainder.
#[tokio::test]
async fn a_partial_balance_refusal_reports_remaining_funding() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Scheduled funding bounds evidence by the stored period, on grants and on
/// refusals alike.
#[tokio::test]
async fn shortfall_evidence_names_the_stored_period() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// An empty allocatable balance is not evidence that the account spent its
/// funding: another instance may hold it, and settlement can restore it.
#[tokio::test]
async fn an_insufficient_balance_recovers_when_another_instance_returns_its_lease() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Only a release restores another instance's units. A lease its holder
/// never released is forfeited at reclaim (GL-136): the funding it held is gone,
/// and the ledger now attests exhaustion rather than a lease gap (GL-130).
#[tokio::test]
async fn a_reclaimed_lease_forfeits_its_funding_instead_of_restoring_it() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Until usage arrives, the allocator must treat a lease as potentially
/// refundable. Afterwards the same empty balance can carry exact evidence.
#[tokio::test]
async fn exhaustion_requires_recorded_consumption_and_survives_lease_expiry() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

#[tokio::test]
async fn zero_requested_units_never_produce_exhaustion_evidence() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

#[tokio::test]
async fn exhaustion_evidence_names_the_stored_period_and_rollover_restores_funding() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_provisioned_account_is_born_unfunded_suspended_and_best_effort`.
/// A provisioner's account shape is fixed by the store, not the caller (#39).
#[tokio::test]
async fn a_provisioned_account_is_born_unfunded_suspended_and_best_effort() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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

/// Mirrors `store_suite::provisioned_activation_honours_provenance_and_operator_holds`.
/// Activation for a provisioner reads provenance and the status author in the
/// same serialization point as the write (#39).
#[tokio::test]
async fn provisioned_activation_honours_provenance_and_operator_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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

/// A provisioned account with one credential policy published, so its limits
/// are set, and a second credential, both unheld (#186).
async fn unheld_policy_account(store: &PostgresStore, account: AccountId) -> (KeyId, KeyId) {
    AdminStore::create_provisioned_account(store, account, signup())
        .await
        .unwrap();
    AdminStore::activate_provisioned(store, account, &signup_scope())
        .await
        .unwrap();
    let keys = (KeyId(account.0 * 10), KeyId(account.0 * 10 + 1));
    for key_id in [keys.0, keys.1] {
        store
            .insert_key(KeyRecord {
                account_id: account,
                ..key(key_id.0, key_id.0, 0xb7, None)
            })
            .await
            .unwrap();
    }
    store
        .publish_provisioned_key_snapshot(
            account,
            keys.0,
            provisioned_policy(account, keys.0, 1),
            &signup_scope(),
        )
        .await
        .unwrap();
    (keys.0, keys.1)
}

fn provisioned_policy(account: AccountId, key_id: KeyId, generation: u64) -> PublishableSnapshot {
    let mut snapshot = account_snapshot(account, generation, AccountStatus::Active);
    snapshot.key_id = Some(key_id);
    publishable(Arc::new(snapshot)).reclassified(CapacityClass::BestEffort, Generation(generation))
}

/// Hold `account`'s row `FOR SHARE` from another connection, as a concurrent
/// publication does.
async fn share_account_row(
    pool: &sqlx::PgPool,
    account: AccountId,
) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1 FOR SHARE")
        .bind(account.0.to_be_bytes().to_vec())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    blocker
}

/// Concurrent operator policy writes on an unheld account both succeed (#186).
/// An operator publication that may set `key_policy_held` writes the account
/// row, so it takes the row exclusively from the start: two that took it
/// shared and upgraded to set the flag would each wait on the other's shared
/// lock, and one would fail. Another connection sharing the row while both
/// start puts both behind it at once.
#[tokio::test]
async fn concurrent_operator_policy_writes_on_an_unheld_account_both_succeed() {
    let _guard = DB_LOCK.lock().await;
    if empty_store(full_grant_policy()).await.is_none() {
        return;
    }
    let store = store_with_options("", 10).await;
    let pool = corruption_pool().await;
    let account = AccountId(186);
    let (first, second) = unheld_policy_account(&store, account).await;

    let blocker = share_account_row(&pool, account).await;
    let writes: Vec<_> = [first, second]
        .into_iter()
        .map(|key_id| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .publish_key_snapshot(account, key_id, provisioned_policy(account, key_id, 5))
                    .await
            })
        })
        .collect();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    blocker.rollback().await.unwrap();
    for write in writes {
        write.await.unwrap().expect("neither operator write fails");
    }
    let view = AdminStore::account_view(&*store, account)
        .await
        .unwrap()
        .unwrap();
    assert!(view.key_policy_held);
}

/// A publication that cannot set `key_policy_held` shares the account row
/// (#186): a provisioner's on an unheld account, and an operator's on an
/// already held one, each proceed while another connection shares it, rather
/// than queueing behind it as an exclusive lock would.
#[tokio::test]
async fn publications_that_set_no_hold_share_the_account_row() {
    let _guard = DB_LOCK.lock().await;
    if empty_store(full_grant_policy()).await.is_none() {
        return;
    }
    let store = store_with_options("", 10).await;
    let pool = corruption_pool().await;
    let account = AccountId(187);
    let (first, second) = unheld_policy_account(&store, account).await;

    let blocker = share_account_row(&pool, account).await;
    store
        .publish_provisioned_key_snapshot(
            account,
            second,
            provisioned_policy(account, second, 0),
            &signup_scope(),
        )
        .await
        .expect("an unheld provisioner publication shares the row");
    blocker.rollback().await.unwrap();

    store
        .publish_key_snapshot(account, first, provisioned_policy(account, first, 5))
        .await
        .unwrap();
    let blocker = share_account_row(&pool, account).await;
    store
        .publish_key_snapshot(account, first, provisioned_policy(account, first, 6))
        .await
        .expect("an operator publication on a held account shares the row");
    blocker.rollback().await.unwrap();
}

/// An operator's write that is already under way when a provisioner asks to
/// write the same value is ordered first, and the provisioner reads its hold
/// (#186). A blocker holds `principal`'s snapshot row, so the operator's write
/// parks there, uncommitted, holding whatever it locked on the way; the
/// provisioner then queues behind it. Releasing the row lets both finish.
async fn race_behind_a_snapshot_row<A, B>(
    pool: &sqlx::PgPool,
    principal: Principal,
    first: impl Future<Output = A> + Send + 'static,
    second: impl Future<Output = B> + Send + 'static,
) -> (A, B)
where
    A: Send + 'static,
    B: Send + 'static,
{
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM tollgate_snapshots WHERE principal = $1 FOR UPDATE")
        .bind(principal.0.to_be_bytes().to_vec())
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let first = tokio::spawn(first);
    wait_for_blocked_operations(pool, pid, 1).await;
    let second = tokio::spawn(second);
    wait_for_blocked_operations(pool, pid, 2).await;
    blocker.rollback().await.unwrap();
    (first.await.unwrap(), second.await.unwrap())
}

/// A provisioned account with one published, unheld credential policy, on a
/// store whose row waits outlast a deliberately parked write.
async fn racing_account(account: AccountId) -> Option<(Arc<PostgresStore>, KeyId, sqlx::PgPool)> {
    let mut store = empty_store(full_grant_policy()).await?;
    wait_patiently(&mut store);
    let (key_id, _) = unheld_policy_account(&store, account).await;
    Some((store, key_id, corruption_pool().await))
}

async fn view_of(store: &PostgresStore, account: AccountId) -> tollgate_store::AccountView {
    AdminStore::account_view(store, account)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_provisioner_publication_waits_for_an_operators_and_reads_its_hold() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(190);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    let (operator, provisioner) = (Arc::clone(&store), Arc::clone(&store));
    let (operator, provisioner) = race_behind_a_snapshot_row(
        &pool,
        Principal(key_id.0),
        async move {
            operator
                .publish_key_snapshot(account, key_id, provisioned_policy(account, key_id, 5))
                .await
        },
        async move {
            provisioner
                .publish_provisioned_key_snapshot(
                    account,
                    key_id,
                    provisioned_policy(account, key_id, 0),
                    &signup_scope(),
                )
                .await
        },
    )
    .await;
    operator.unwrap();
    assert_eq!(
        provisioner.unwrap_err(),
        tollgate_store::KeySnapshotError::OperatorHold
    );
}

#[tokio::test]
async fn a_provisioner_withdrawal_waits_for_an_operators_publication_and_reads_its_hold() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(191);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    let (operator, provisioner) = (Arc::clone(&store), Arc::clone(&store));
    let (operator, provisioner) = race_behind_a_snapshot_row(
        &pool,
        Principal(key_id.0),
        async move {
            operator
                .publish_key_snapshot(account, key_id, provisioned_policy(account, key_id, 5))
                .await
        },
        async move {
            provisioner
                .remove_provisioned_key_snapshot(account, key_id, &signup_scope())
                .await
        },
    )
    .await;
    operator.unwrap();
    assert_eq!(
        provisioner.unwrap_err(),
        tollgate_store::KeySnapshotError::OperatorHold
    );
    assert!(matches!(
        store.snapshot(Principal(key_id.0)).await.unwrap(),
        SnapshotResolution::Present(_)
    ));
}

#[tokio::test]
async fn a_provisioner_class_change_waits_for_an_operators_and_reads_its_hold() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(192);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    let (operator, provisioner) = (Arc::clone(&store), Arc::clone(&store));
    let (operator, provisioner) =
        race_behind_a_snapshot_row(
            &pool,
            Principal(key_id.0),
            async move {
                AdminStore::set_capacity_class(&*operator, account, CapacityClass::Assured).await
            },
            async move {
                AdminStore::set_provisioned_capacity_class(
                    &*provisioner,
                    account,
                    CapacityClass::BestEffort,
                    &signup_scope(),
                )
                .await
            },
        )
        .await;
    operator.unwrap();
    assert_eq!(provisioner.unwrap_err(), SetStatusError::OperatorHold);
    let view = view_of(&store, account).await;
    assert_eq!(view.capacity_class, CapacityClass::Assured);
    assert!(view.capacity_class_held);
}

/// Either acquisition order leaves the operator's limits and matching snapshots.
#[tokio::test]
async fn concurrent_limits_writes_preserve_the_operators_limits() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(205);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };

    for (operator_first, account, key_id) in [(true, account, key_id), {
        let second = AccountId(206);
        (false, second, unheld_policy_account(&store, second).await.0)
    }] {
        let target = owned_limits(50, 8).account_limits();
        let other = owned_limits(20, 4).account_limits();
        let operator = {
            let store = Arc::clone(&store);
            async move { AdminStore::set_account_limits(&*store, account, target).await }
        };
        let provisioner = {
            let store = Arc::clone(&store);
            async move {
                AdminStore::set_provisioned_account_limits(&*store, account, other, &signup_scope())
                    .await
            }
        };
        let principal = Principal(key_id.0);
        let revision = if operator_first {
            let (operator, provisioner) =
                race_behind_a_snapshot_row(&pool, principal, operator, provisioner).await;
            operator.unwrap();
            assert_eq!(provisioner.unwrap_err(), SetLimitsError::OperatorHold);
            2
        } else {
            let (provisioner, operator) =
                race_behind_a_snapshot_row(&pool, principal, provisioner, operator).await;
            provisioner.unwrap();
            operator.unwrap();
            3
        };
        let (limits, actual_revision, _) = stated(&*store, principal.0).await;
        assert_eq!(
            (limits.account_limits(), actual_revision),
            (target, revision)
        );
        assert!(view_of(&store, account).await.limits_held);
    }
}

#[tokio::test]
async fn a_provisioner_activation_waits_for_an_operators_suspension_and_reads_it() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(193);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    let (operator, provisioner) = (Arc::clone(&store), Arc::clone(&store));
    let (operator, provisioner) =
        race_behind_a_snapshot_row(
            &pool,
            Principal(key_id.0),
            async move {
                AdminStore::set_account_status(&*operator, account, AccountStatus::Suspended).await
            },
            async move {
                AdminStore::activate_provisioned(&*provisioner, account, &signup_scope()).await
            },
        )
        .await;
    operator.unwrap();
    assert_eq!(provisioner.unwrap_err(), SetStatusError::OperatorHold);
    assert_eq!(
        view_of(&store, account).await.status,
        AccountStatus::Suspended
    );
}

/// An operator's principal-route withdrawal that overlaps a provisioner
/// publishing over a tombstone withdraws that publication, and holds (#186):
/// what it withdrew is decided under the account row, not by a read taken
/// before the publication committed.
#[tokio::test]
async fn an_operator_withdrawal_overlapping_a_provisioner_publication_holds() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(194);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    store
        .remove_provisioned_key_snapshot(account, key_id, &signup_scope())
        .await
        .unwrap();
    let (operator, provisioner) = (Arc::clone(&store), Arc::clone(&store));
    let (provisioner, operator) = race_behind_a_snapshot_row(
        &pool,
        Principal(key_id.0),
        async move {
            provisioner
                .publish_provisioned_key_snapshot(
                    account,
                    key_id,
                    provisioned_policy(account, key_id, 0),
                    &signup_scope(),
                )
                .await
        },
        async move { AdminStore::remove_snapshot(&*operator, Principal(key_id.0)).await },
    )
    .await;
    provisioner.unwrap();
    operator.unwrap();
    assert!(matches!(
        store.snapshot(Principal(key_id.0)).await.unwrap(),
        SnapshotResolution::Revoked { .. }
    ));
    assert!(view_of(&store, account).await.key_policy_held);
}

/// An operator's withdrawal takes the account row before the snapshot row, on
/// both routes, as every publication does: taking them the other way round
/// would deadlock against one. While another connection shares the account,
/// the withdrawal waits there and the snapshot row stays free.
#[tokio::test]
async fn operator_withdrawals_lock_the_account_before_the_policy() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(195);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    for by_principal in [true, false] {
        let mut blocker = share_account_row(&pool, account).await;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        let operator = Arc::clone(&store);
        let withdrawal = tokio::spawn(async move {
            if by_principal {
                AdminStore::remove_snapshot(&*operator, Principal(key_id.0))
                    .await
                    .map(drop)
                    .map_err(|error| error.to_string())
            } else {
                operator
                    .remove_key_snapshot(account, key_id)
                    .await
                    .map(drop)
                    .map_err(|error| error.to_string())
            }
        });
        wait_for_blocked_operations(&pool, pid, 1).await;
        let mut probe = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM tollgate_snapshots WHERE principal = $1 FOR UPDATE NOWAIT")
            .bind(key_id.0.to_be_bytes().to_vec())
            .fetch_one(&mut *probe)
            .await
            .expect("the waiting withdrawal holds no lock on the snapshot row");
        probe.rollback().await.unwrap();
        blocker.rollback().await.unwrap();
        withdrawal.await.unwrap().unwrap();
    }
}

/// A principal-route withdrawal holds the account of the principal's
/// credential, which a provisioner's publication is checked against, whatever
/// account the policy names (#186). A policy written before the holds existed
/// can name another account with the credential's unheld; one written since
/// would have held the credential's account already.
#[tokio::test]
async fn a_principal_route_withdrawal_holds_the_credentials_account() {
    let _guard = DB_LOCK.lock().await;
    let account = AccountId(196);
    let Some((store, key_id, pool)) = racing_account(account).await else {
        return;
    };
    let named = AccountId(197);
    AdminStore::create_provisioned_account(&*store, named, signup())
        .await
        .unwrap();
    sqlx::query(
        "UPDATE tollgate_snapshots
         SET snapshot = jsonb_set(snapshot, '{account_id}', to_jsonb($2::numeric))
         WHERE principal = $1",
    )
    .bind(key_id.0.to_be_bytes().to_vec())
    .bind(i64::try_from(named.0).unwrap())
    .execute(&pool)
    .await
    .unwrap();

    AdminStore::remove_snapshot(&*store, Principal(key_id.0))
        .await
        .unwrap();
    assert!(view_of(&store, account).await.key_policy_held);
    assert!(!view_of(&store, named).await.key_policy_held);
}

// --- Operator holds under concurrent writers (#186) ---------------------------

/// What one concurrent write did: who wrote, and the policy state its receipt
/// reports before and after, read inside the write's own transaction.
#[derive(Debug, Clone)]
struct PolicyWrite {
    by_operator: bool,
    withdrawal: bool,
    before: AdminState,
    after: AdminState,
}

/// What a concurrent write did that the checks need: an operator's class or
/// budget write, or a policy write that succeeded.
enum Wrote {
    OperatorClass(u128),
    OperatorBudget(u128),
    Policy(u128, Box<PolicyWrite>),
}

/// A small deterministic generator, so a failing round can be replayed by
/// its seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % bound as u64).unwrap()
    }
}

const POLICY_ACCOUNTS: [u128; 3] = [210, 211, 212];
const CLASS_ACCOUNTS: [u128; 2] = [220, 221];
const BUDGET_ACCOUNTS: [u128; 2] = [230, 231];

fn operator_schedule() -> Option<BudgetSchedule> {
    Some(BudgetSchedule::monthly(CostUnits(7)))
}

/// One random write by an operator or the provisioner, and what it did.
/// Operators are never refused; the provisioner only for an operator's hold.
async fn concurrent_write(store: &PostgresStore, rng: &mut Rng) -> Option<Wrote> {
    // Operators are rare: each operator write holds, so a round led by
    // operators would refuse the provisioner from its first few writes on.
    let by_operator = rng.below(8) == 0;
    match rng.below(4) {
        0 => {
            let account = AccountId(CLASS_ACCOUNTS[rng.below(CLASS_ACCOUNTS.len())]);
            if by_operator {
                AdminStore::set_capacity_class(store, account, CapacityClass::Assured)
                    .await
                    .unwrap();
                return Some(Wrote::OperatorClass(account.0));
            } else if let Err(error) = AdminStore::set_provisioned_capacity_class(
                store,
                account,
                CapacityClass::BestEffort,
                &signup_scope(),
            )
            .await
            {
                assert_eq!(error, SetStatusError::OperatorHold);
            }
            None
        }
        1 => {
            let account = AccountId(BUDGET_ACCOUNTS[rng.below(BUDGET_ACCOUNTS.len())]);
            if by_operator {
                AdminStore::set_budget_schedule(
                    store,
                    account,
                    operator_schedule(),
                    jiff::Timestamp::UNIX_EPOCH,
                )
                .await
                .unwrap();
                return Some(Wrote::OperatorBudget(account.0));
            } else if let Err(error) = AdminStore::set_provisioned_budget_schedule(
                store,
                account,
                Some(BudgetSchedule::monthly(CostUnits(3))),
                jiff::Timestamp::UNIX_EPOCH,
                &signup_scope(),
            )
            .await
            {
                assert_eq!(error, BudgetError::OperatorHold);
            }
            None
        }
        _ => {
            let account = AccountId(POLICY_ACCOUNTS[rng.below(POLICY_ACCOUNTS.len())]);
            let key_id = KeyId(account.0 * 10);
            let principal = Principal(key_id.0);
            let publish = rng.below(2) == 0;
            let receipt = match (by_operator, publish, rng.below(2) == 0) {
                (true, true, true) => store
                    .publish_key_snapshot_next(
                        account,
                        key_id,
                        provisioned_policy(account, key_id, 0),
                    )
                    .await
                    .unwrap(),
                (true, true, false) => {
                    // The principal route states its generation; one that
                    // another write overtook is the generation no-op.
                    let stored = match store.snapshot(principal).await.unwrap() {
                        SnapshotResolution::Present(snapshot) => snapshot.generation.0,
                        SnapshotResolution::Revoked { generation } => generation.0,
                        SnapshotResolution::Unknown => 0,
                        SnapshotResolution::Unreadable { .. } => panic!("unreadable policy"),
                    };
                    let snapshot = account_snapshot(account, stored + 1, AccountStatus::Active);
                    let snapshot = publishable(Arc::new(snapshot))
                        .reclassified(CapacityClass::BestEffort, Generation(stored + 1));
                    AdminStore::publish_snapshot(store, principal, snapshot)
                        .await
                        .unwrap()
                }
                (true, false, true) => store.remove_key_snapshot(account, key_id).await.unwrap(),
                (true, false, false) => {
                    AdminStore::remove_snapshot(store, principal).await.unwrap()
                }
                (false, true, _) => match store
                    .publish_provisioned_key_snapshot(
                        account,
                        key_id,
                        provisioned_policy(account, key_id, 0),
                        &signup_scope(),
                    )
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        assert_eq!(error, KeySnapshotError::OperatorHold);
                        return None;
                    }
                },
                (false, false, _) => match store
                    .remove_provisioned_key_snapshot(account, key_id, &signup_scope())
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        assert_eq!(error, KeySnapshotError::OperatorHold);
                        return None;
                    }
                },
            };
            Some(Wrote::Policy(
                account.0,
                Box::new(PolicyWrite {
                    by_operator,
                    withdrawal: !publish,
                    before: receipt.before,
                    after: receipt.after,
                }),
            ))
        }
    }
}

/// Operators and a provisioner writing the same accounts at once keep every
/// hold (#186): no interleaving releases one, or lets a provisioner write land
/// after an operator's. Each of twelve rounds runs eight writers of seeded random writes
/// against three policy accounts, two class accounts and two budget accounts,
/// then checks:
/// - per policy, the writes that changed it, chained by their receipts (each
///   read inside its own transaction), account for every one of them, so
///   they were serialized, and none by the provisioner follows an operator's;
/// - each account is held exactly when an operator wrote its value;
/// - a held class or schedule is the operator's.
///
/// Interleavings are not placed, as the race tests above place them, but
/// sampled: this is the net under those tests, for orderings nobody listed.
/// Deadlocks and lock-wait failures surface as errors, which fail it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_operator_and_provisioner_writes_keep_every_hold() {
    let _guard = DB_LOCK.lock().await;
    let (mut provisioner_policy_writes, mut operator_policy_writes) = (0, 0);
    for seed in (1..=12).map(|round| 0x5eed_0000_u64 + round) {
        let Some(mut store) = empty_store(full_grant_policy()).await else {
            return;
        };
        wait_patiently(&mut store);
        for account in POLICY_ACCOUNTS
            .iter()
            .chain(&CLASS_ACCOUNTS)
            .chain(&BUDGET_ACCOUNTS)
        {
            let account = AccountId(*account);
            AdminStore::create_provisioned_account(&*store, account, signup())
                .await
                .unwrap();
            AdminStore::activate_provisioned(&*store, account, &signup_scope())
                .await
                .unwrap();
        }
        for account in POLICY_ACCOUNTS {
            store
                .insert_key(KeyRecord {
                    account_id: AccountId(account),
                    ..key(account * 10, account * 10, 0xba, None)
                })
                .await
                .unwrap();
        }

        let writers: Vec<_> = (0..8_u64)
            .map(|writer| {
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    let mut rng = Rng(seed.wrapping_mul(31).wrapping_add(writer) | 1);
                    let mut writes = Vec::new();
                    for _ in 0..30 {
                        writes.extend(concurrent_write(&store, &mut rng).await);
                    }
                    writes
                })
            })
            .collect();
        let mut wrote: Vec<Wrote> = Vec::new();
        for writer in writers {
            wrote.extend(writer.await.unwrap());
        }
        let writes: Vec<(u128, &PolicyWrite)> = wrote
            .iter()
            .filter_map(|wrote| match wrote {
                Wrote::Policy(account, write) => Some((*account, &**write)),
                _ => None,
            })
            .collect();

        for account in POLICY_ACCOUNTS {
            let mine: Vec<&PolicyWrite> = writes
                .iter()
                .filter(|(of, _)| *of == account)
                .map(|(_, write)| *write)
                .collect();
            // An operator's write holds when it changed the policy, and a
            // withdrawal also when it found one to withdraw again.
            let held = mine.iter().any(|write| {
                write.by_operator
                    && (write.before != write.after
                        || write.withdrawal && write.before != AdminState::Absent)
            });
            let view = view_of(&store, AccountId(account)).await;
            assert_eq!(
                view.key_policy_held, held,
                "seed {seed:#x}, account {account}"
            );

            let mut changes: Vec<&PolicyWrite> = mine
                .into_iter()
                .filter(|write| write.before != write.after)
                .collect();
            let mut state = AdminState::Absent;
            let mut operator_wrote = false;
            while !changes.is_empty() {
                let next = changes
                    .iter()
                    .position(|write| write.before == state)
                    .unwrap_or_else(|| {
                        panic!("seed {seed:#x}, account {account}: no write follows {state:?}")
                    });
                let write = changes.swap_remove(next);
                assert!(
                    write.by_operator || !operator_wrote,
                    "seed {seed:#x}, account {account}: a provisioner write followed an operator's"
                );
                operator_wrote |= write.by_operator;
                provisioner_policy_writes += usize::from(!write.by_operator);
                operator_policy_writes += usize::from(write.by_operator);
                state = write.after;
            }
        }

        for account in CLASS_ACCOUNTS {
            let view = view_of(&store, AccountId(account)).await;
            let held = wrote
                .iter()
                .any(|wrote| matches!(wrote, Wrote::OperatorClass(of) if *of == account));
            assert_eq!(
                view.capacity_class_held, held,
                "seed {seed:#x}, account {account}"
            );
            if held {
                assert_eq!(view.capacity_class, CapacityClass::Assured, "{account}");
            }
        }
        for account in BUDGET_ACCOUNTS {
            let view = view_of(&store, AccountId(account)).await;
            let held = wrote
                .iter()
                .any(|wrote| matches!(wrote, Wrote::OperatorBudget(of) if *of == account));
            assert_eq!(view.budget_held, held, "seed {seed:#x}, account {account}");
            if held {
                assert_eq!(view.schedule, operator_schedule(), "{account}");
            }
        }
    }
    eprintln!(
        "policy changes: {provisioner_policy_writes} by the provisioner, {operator_policy_writes} by operators"
    );
    assert!(
        provisioner_policy_writes > 0 && operator_policy_writes > 0,
        "the rounds raced nothing"
    );
}

/// A row written without the #39 columns — every account that predates the
/// migration — reads as an operator's, which grants a provisioner nothing.
#[tokio::test]
async fn accounts_predating_provenance_belong_to_operators() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let legacy = AccountId(40);
    sqlx::query(
        "INSERT INTO tollgate_accounts
         (account_id, balance, deposited, status, next_fence, usage_recorded, settlement_loss)
         VALUES ($1, 0, 0, 'Suspended', 1, 0, 0)",
    )
    .bind(legacy.0.to_be_bytes().to_vec())
    .execute(&corruption_pool().await)
    .await
    .unwrap();
    let view = AdminStore::account_view(&*store, legacy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.origin, AdminAuthority::Operator);
    assert_eq!(view.status_set_by, AdminAuthority::Operator);
    assert!(
        !view.capacity_class_held,
        "a row written without the flag holds nothing"
    );
    assert_eq!(
        AdminStore::activate_provisioned(&*store, legacy, &signup_scope())
            .await
            .unwrap_err(),
        SetStatusError::NotProvisioned
    );
}

#[tokio::test]
async fn account_key_listing_distinguishes_unknown_from_empty() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    account_keys::listing_distinguishes_unknown_from_empty(&*store).await;
}

#[tokio::test]
async fn deposits_accept_the_unit_ceiling_and_refuse_overflow() {
    let _guard = DB_LOCK.lock().await;
    let ceiling = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), ceiling - 1).await else {
        return;
    };
    // Exact fit is valid; one more unit must fail without changing any ledger term.
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(1))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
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
            assert_eq!(store.conservation(ACCOUNT).await.unwrap().unwrap(), before);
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
async fn a_deposit_outside_bigint_is_a_permanent_refusal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    for units in [i64::MAX as u64 + 1, u64::MAX] {
        assert_eq!(
            AdminStore::deposit(&*store, ACCOUNT, CostUnits(units))
                .await
                .unwrap_err(),
            AllocateError::BalanceOverflow,
        );
        assert_eq!(store.conservation(ACCOUNT).await.unwrap().unwrap(), before);
    }
}

#[tokio::test]
async fn repeating_operator_suspension_establishes_a_hold() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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
async fn publish_budget_reader(store: &PostgresStore) -> Principal {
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

async fn read_budget(store: &PostgresStore, principal: Principal) -> tollgate_core::BudgetView {
    let SnapshotResolution::Present(snapshot) = store.snapshot(principal).await.unwrap() else {
        panic!("the snapshot must be present");
    };
    snapshot.budget.expect("the ledger holds the account")
}

/// #110, mirrored. Each funding column ends at `i64::MAX`, so the highest total
/// this backend can store is `u64::MAX - 1`: it must read as a budget on every
/// path that derives one, and every writer must refuse what its column cannot
/// take.
#[tokio::test]
async fn funding_at_the_unit_ceiling_stays_readable_and_refuses_more() {
    let _guard = DB_LOCK.lock().await;
    let ceiling = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), ceiling - 100).await else {
        return;
    };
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
        .ingest(&[overage_usage(ACCOUNT, 1, ceiling, 1)], t(JAN + 2))
        .await
        .unwrap();
    AdminStore::deposit(&*store, ACCOUNT, CostUnits(60))
        .await
        .unwrap();

    let full = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(full.deposited, CostUnits(ceiling));
    assert_eq!(full.overage_recorded, CostUnits(ceiling));
    assert!(full.holds(), "{full:?}");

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
    let pass = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(64).unwrap())
        .await
        .unwrap();
    assert!(pass.rolled().is_empty());
    assert_eq!(pass.refused(), &[ACCOUNT]);
    assert_eq!(store.conservation(ACCOUNT).await.unwrap().unwrap(), full);

    let view = read_budget(&store, principal).await;
    assert_eq!(view.balance, CostUnits(ceiling));
    assert_eq!(view.consumed, Some(CostUnits(ceiling)));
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

/// A claim no lease could hold is the same over-claim at any size, never a
/// backend failure to retry (INVARIANTS.md 7).
#[tokio::test]
async fn an_over_claim_of_any_size_is_an_invalid_release() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

/// A caller's balance or allowance outside `BIGINT` is refused for good and
/// writes nothing; `i64::MAX` itself is stored (INVARIANTS.md 7).
#[tokio::test]
async fn account_units_outside_bigint_are_a_permanent_refusal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let account = AccountId(126);
    let config = |units| AccountConfig {
        account_id: account,
        initial_balance: CostUnits(units),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    };
    let schedule = |units| {
        Some(BudgetSchedule {
            allowance: CostUnits(units),
            period: tollgate_core::Period::UtcCalendarMonth,
            rollover: tollgate_core::Rollover::None,
        })
    };
    let ceiling = i64::MAX as u64;

    for units in [ceiling + 1, u64::MAX] {
        assert_eq!(
            AdminStore::create_account(&*store, config(units))
                .await
                .unwrap_err(),
            CreateAccountError::UnitsOutOfRange,
        );
        assert!(
            AdminStore::account_view(&*store, account)
                .await
                .unwrap()
                .is_none()
        );
    }
    AdminStore::create_account(&*store, config(ceiling))
        .await
        .unwrap();

    AdminStore::set_budget_schedule(
        &*store,
        account,
        schedule(ceiling),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    let before = AdminStore::account_view(&*store, account).await.unwrap();
    for units in [ceiling + 1, u64::MAX] {
        assert_eq!(
            AdminStore::set_budget_schedule(
                &*store,
                account,
                schedule(units),
                jiff::Timestamp::UNIX_EPOCH
            )
            .await
            .unwrap_err(),
            BudgetError::UnitsOutOfRange,
        );
        assert_eq!(
            AdminStore::account_view(&*store, account).await.unwrap(),
            before
        );
    }
}

/// A submitted generation outside `BIGINT` is refused for good by both
/// publication routes and publishes nothing; `i64::MAX` itself is stored.
#[tokio::test]
async fn a_generation_outside_bigint_is_a_permanent_refusal() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let principal = Principal(126);
    let ceiling = i64::MAX as u64;
    for generation in [ceiling + 1, u64::MAX] {
        let snapshot = || {
            publishable(Arc::new(account_snapshot(
                ACCOUNT,
                generation,
                AccountStatus::Active,
            )))
        };
        let expected = PublishSnapshotError::GenerationOutOfRange {
            submitted: Generation(generation),
        };
        assert_eq!(
            AdminStore::publish_snapshot(&*store, principal, snapshot())
                .await
                .unwrap_err(),
            expected,
        );
        assert_eq!(
            store
                .publish_key_snapshot(ACCOUNT, KeyId(126), snapshot())
                .await
                .unwrap_err(),
            KeySnapshotError::Publish(expected),
        );
        assert!(matches!(
            store.snapshot(principal).await.unwrap(),
            SnapshotResolution::Unknown
        ));
    }
    publish(
        &store,
        principal,
        account_snapshot(ACCOUNT, ceiling, AccountStatus::Active),
    )
    .await;
    assert_eq!(
        status_of(&store, principal).await,
        (AccountStatus::Active, Generation(ceiling))
    );
}

/// State what a compensating credit of `units` to the top-up bucket writes on
/// the account row. No operation in this release credits anything, and every
/// read has to be right on a ledger a later release has.
async fn credit_account(pool: &sqlx::PgPool, units: u64) {
    sqlx::query(
        "UPDATE tollgate_accounts SET restored = restored + $2, balance = balance + $2
         WHERE account_id = $1",
    )
    .bind(account_bytes())
    .bind(i64::try_from(units).unwrap())
    .execute(pool)
    .await
    .unwrap();
}

/// #98, mirrored: restored units are funding on every path that derives one —
/// the reconciliation view, the operator read, a snapshot read, a publication,
/// a made grant's evidence and a refused one's.
#[tokio::test]
async fn restored_units_are_funding_on_every_read() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let principal = publish_budget_reader(&store).await;
    let lease = store
        .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
        .await
        .unwrap()
        .grant;
    store
        .ingest(&[usage(&lease, 1, 100, 1)], t(1))
        .await
        .unwrap();
    store
        .release(lease.lease_id, lease.fencing_token, CostUnits::ZERO, t(2))
        .await
        .unwrap();
    assert!(matches!(
        store.acquire(ACCOUNT, CostUnits(1), TTL, t(3)).await,
        Err(AllocateError::BalanceExhausted(_))
    ));

    credit_account(&corruption_pool().await, 30).await;

    let ledger = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(ledger.restored, CostUnits(30));
    assert_eq!(ledger.settled_usage, CostUnits(100));
    assert!(ledger.holds(), "{ledger:?}");
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.conservation, ledger);
    assert_eq!(view.overage_forgiven, CostUnits::ZERO);
    let budget = read_budget(&store, principal).await;
    assert_eq!(budget.balance, CostUnits(30));
    assert_eq!(budget.consumed, Some(CostUnits(100)));

    // A publication stamps the same view.
    let mut updates = SnapshotSource::subscribe(&*store);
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
    let SnapshotResolution::Present(pushed) = updates.recv().await.unwrap().resolution else {
        panic!("a publication pushes the snapshot");
    };
    assert_eq!(pushed.budget, Some(budget));

    // Evidence from the grant's own debit, and from a refusal's own read.
    let allocation = store
        .acquire(ACCOUNT, CostUnits(30), TTL, t(4))
        .await
        .unwrap();
    assert_eq!(allocation.funding.unwrap().remaining, CostUnits(30));
    let refused = store.acquire(ACCOUNT, CostUnits(1), TTL, t(5)).await;
    assert!(
        matches!(
            refused,
            Err(AllocateError::BalanceInsufficient(evidence))
                if evidence.remaining == CostUnits(30)
        ),
        "{refused:?}"
    );
}

/// Mirrors `forgiven_overage_is_reported_outside_the_funding_equation`.
#[tokio::test]
async fn forgiven_overage_is_reported_outside_the_funding_equation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    store
        .ingest(&[overage_usage(ACCOUNT, 1, 40, 1)], t(1))
        .await
        .unwrap();
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    sqlx::query("UPDATE tollgate_accounts SET overage_forgiven = 15 WHERE account_id = $1")
        .bind(account_bytes())
        .execute(&corruption_pool().await)
        .await
        .unwrap();

    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.overage_forgiven, CostUnits(15));
    assert_eq!(view.conservation, before);
    assert!(view.conservation.holds());
}

/// #98 and #110. The restored term cannot take the total past the unit domain
/// here: recorded usage holds both the overage and every unit a credit can
/// restore, so the highest ledger this backend stores still reads as a budget,
/// and the schema refuses a restored unit usage cannot account for.
#[tokio::test]
async fn restored_units_at_the_ceiling_stay_readable() {
    let _guard = DB_LOCK.lock().await;
    let column_max = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), column_max).await else {
        return;
    };
    let principal = publish_budget_reader(&store).await;
    store
        .ingest(&[overage_usage(ACCOUNT, 1, 10, 1)], t(1))
        .await
        .unwrap();
    let pool = corruption_pool().await;
    // The whole deposit consumed through leases, on top of the overage: recorded
    // usage at its ceiling.
    sqlx::query(
        "UPDATE tollgate_accounts
         SET usage_recorded = $2, balance = balance - ($2 - 10)
         WHERE account_id = $1",
    )
    .bind(account_bytes())
    .bind(i64::MAX)
    .execute(&pool)
    .await
    .unwrap();
    credit_account(&pool, column_max - 10).await;

    let full = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert!(full.holds(), "{full:?}");
    assert_eq!(full.restored, CostUnits(column_max - 10));
    let budget = read_budget(&store, principal).await;
    assert_eq!(budget.balance, full.balance);

    let beyond = sqlx::query("UPDATE tollgate_accounts SET restored = restored + 1")
        .execute(&pool)
        .await
        .expect_err("no usage accounts for another restored unit");
    assert_eq!(
        beyond.as_database_error().unwrap().constraint(),
        Some("tollgate_accounts_restored_within_leased_usage")
    );
    assert_eq!(store.conservation(ACCOUNT).await.unwrap().unwrap(), full);
}

// ---- malformed stored identifiers (issue 119) ----------------------------------
//
// Only a credential's principal has a length constraint. These plant the other
// identifier columns at the wrong width and require a report, never a panic.
// `truncate_all` clears what they leave behind.

/// One byte where sixteen belong.
const SHORT_ID: &[u8] = &[0x7f];

async fn plant_id(pool: &sqlx::PgPool, sql: &'static str, id: u128) {
    let changed = sqlx::query(sql)
        .bind(SHORT_ID)
        .bind(id.to_be_bytes().to_vec())
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1, "the corruption was planted");
}

/// A second account renamed to [`SHORT_ID`], with whatever leases it holds.
/// The lease foreign key has no cascade, so the row is copied, its leases moved
/// and the original removed.
async fn rename_to_short_id(pool: &sqlx::PgPool, account: AccountId) {
    let old = account.0.to_be_bytes().to_vec();
    let mut tx = pool.begin().await.unwrap();
    for sql in [
        "CREATE TEMPORARY TABLE renamed ON COMMIT DROP AS
             SELECT * FROM tollgate_accounts WHERE account_id = $2 AND $1::bytea IS NOT NULL",
        "UPDATE renamed SET account_id = $1 WHERE account_id = $2",
        "INSERT INTO tollgate_accounts SELECT * FROM renamed
             WHERE $1::bytea IS NOT NULL AND $2::bytea IS NOT NULL",
        "UPDATE tollgate_leases SET account_id = $1 WHERE account_id = $2",
        "DELETE FROM tollgate_accounts WHERE account_id = $2 AND $1::bytea IS NOT NULL",
    ] {
        sqlx::query(sql)
            .bind(SHORT_ID)
            .bind(&old)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

async fn second_account(store: &PostgresStore) -> AccountId {
    let account = AccountId(119);
    AdminStore::create_account(
        store,
        AccountConfig {
            account_id: account,
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
    account
}

#[tokio::test]
async fn a_malformed_snapshot_principal_blocks_neither_enumeration_nor_a_status_change() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let (kept, damaged) = (Principal(1), Principal(2));
    for principal in [kept, damaged] {
        publish(
            &store,
            principal,
            account_snapshot(ACCOUNT, 1, AccountStatus::Active),
        )
        .await;
    }
    let pool = corruption_pool().await;
    plant_id(
        &pool,
        "UPDATE tollgate_snapshots SET principal = $1 WHERE principal = $2",
        damaged.0,
    )
    .await;

    assert_eq!(store.principals().await.unwrap(), Some(vec![kept]));

    let mut pushes = store.subscribe();
    let change = AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap()
        .outcome;
    assert_eq!((change.republished, change.unreadable), (2, 1));
    assert_eq!(pushes.try_recv().unwrap().principal, kept);
    assert!(pushes.try_recv().is_err(), "nobody to push the other to");
    assert_eq!(
        status_of(&store, kept).await,
        (AccountStatus::Suspended, Generation(2))
    );
}

#[tokio::test]
async fn releasing_a_lease_with_a_malformed_account_id_is_a_storage_error() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let account = second_account(&store).await;
    let lease = store
        .acquire(account, CostUnits(500), TTL, t(0))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    rename_to_short_id(&pool, account).await;

    let error = store
        .release(lease.lease_id, lease.fencing_token, CostUnits(500), t(1))
        .await
        .unwrap_err();
    let AllocateError::Storage(error) = error else {
        panic!("corruption is a storage error, got {error:?}");
    };
    assert!(error.0.contains("not 16 bytes"), "got: {error}");
    let (state, balance): (i16, i64) = sqlx::query_as(
        "SELECT l.state, a.balance FROM tollgate_leases l
         JOIN tollgate_accounts a USING (account_id) WHERE l.lease_id = $1",
    )
    .bind(lease.lease_id.0.to_be_bytes().to_vec())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((state, balance), (0, 500), "nothing settled");
}

/// A lease the report cannot name stays unsettled, and never fills a page: with
/// a limit of one, the leases due after it are still reclaimed.
#[tokio::test]
async fn unnameable_leases_do_not_hold_back_reclamation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let account = second_account(&store).await;
    let mut leases = Vec::new();
    for (account, at) in [(ACCOUNT, 0), (account, 1), (ACCOUNT, 2)] {
        leases.push(
            store
                .acquire(account, CostUnits(100), TTL, t(at))
                .await
                .unwrap()
                .grant,
        );
    }
    let pool = corruption_pool().await;
    // The two oldest: one by its own identifier, one by its account's.
    plant_id(
        &pool,
        "UPDATE tollgate_leases SET lease_id = $1 WHERE lease_id = $2",
        leases[0].lease_id.0,
    )
    .await;
    rename_to_short_id(&pool, account).await;

    let batch = store
        .reclaim_expired_batch(t(1_000), NonZeroUsize::MIN)
        .await
        .unwrap();
    let reclaimed: Vec<_> = batch
        .reclaimed()
        .iter()
        .map(|lease| lease.lease_id)
        .collect();
    assert_eq!(reclaimed, vec![leases[2].lease_id]);
    assert!(store.reclaim_expired(t(1_000)).await.unwrap().is_empty());
    let active: i64 = sqlx::query_scalar("SELECT count(*) FROM tollgate_leases WHERE state = 0")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(active, 2, "neither was settled");
}

/// Free or held, an account that cannot be named leaves the rest of the pass,
/// and its report, intact.
#[tokio::test]
async fn an_unnameable_account_does_not_fail_a_rollover_pass() {
    let _guard = DB_LOCK.lock().await;
    for held in [false, true] {
        let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
            return;
        };
        let account = second_account(&store).await;
        for account in [ACCOUNT, account] {
            AdminStore::set_budget_schedule(
                &*store,
                account,
                Some(monthly(50)),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await
            .unwrap();
        }
        let pool = corruption_pool().await;
        rename_to_short_id(&pool, account).await;
        let mut blocker = pool.begin().await.unwrap();
        if held {
            sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE")
                .bind(SHORT_ID)
                .fetch_one(&mut *blocker)
                .await
                .unwrap();
        }

        let batch = AdminStore::roll_due_periods(&*store, t(FEB), NonZeroUsize::new(8).unwrap())
            .await
            .unwrap();
        let crossed: Vec<_> = batch
            .rolled()
            .iter()
            .map(|rolled| rolled.account_id)
            .collect();
        assert_eq!(crossed, vec![ACCOUNT], "held: {held}");
        assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(50));
        blocker.rollback().await.unwrap();
    }
}

/// The queue for held rows is taken from the leases a report can name: an older
/// one that cannot be named takes no place in it, and fails neither the
/// selection of accounts nor that of one account's leases.
#[tokio::test]
async fn unnameable_leases_take_no_place_in_the_reclaim_queue() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut store, leases)) = leased_accounts(2).await else {
        return;
    };
    wait_patiently(&mut store);
    let behind = store
        .acquire(AccountId(2), CostUnits(10), TTL, t(3))
        .await
        .unwrap()
        .grant;
    let pool = corruption_pool().await;
    // The two oldest: one by its account's identifier, one by its own.
    rename_to_short_id(&pool, AccountId(1)).await;
    plant_id(
        &pool,
        "UPDATE tollgate_leases SET lease_id = $1 WHERE lease_id = $2",
        leases[1].lease_id.0,
    )
    .await;
    let (blocker, blocker_pid) = hold(&pool, &[2]).await;
    let sweep = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_reclaim(&store, 1).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = sweep.await.unwrap();
    let reclaimed: Vec<_> = batch
        .reclaimed()
        .iter()
        .map(|lease| lease.lease_id)
        .collect();
    assert_eq!(reclaimed, vec![behind.lease_id]);
    assert!(batch.deferred_accounts().is_empty());
}

/// Account 1, the oldest boundary, is renamed beyond naming: crossing it fills a
/// row of the page but no place in the batch, which therefore still says that
/// accounts are left.
#[tokio::test]
async fn a_crossed_unnameable_account_does_not_hide_saturation() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 4).await;
    rename_to_short_id(&pool, AccountId(1)).await;

    let first = bounded_pass(&store, 2).await;

    assert_eq!(crossed(&first), [AccountId(2), AccountId(3)]);
    assert!(first.is_saturated());
    let rest = bounded_pass(&store, 2).await;
    assert_eq!(crossed(&rest), [AccountId(4)]);
    assert!(!rest.is_saturated());
}

/// A row the page can take free costs no queue budget: after a full page that
/// held an unnameable account, the next page crosses what its place left.
#[tokio::test]
async fn the_room_an_unnameable_account_leaves_needs_no_queue() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    queue_nothing(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 3).await;
    rename_to_short_id(&pool, AccountId(1)).await;

    let batch = bounded_pass(&store, 2).await;

    assert_eq!(crossed(&batch), [AccountId(2), AccountId(3)]);
    assert_eq!(batch.deferred(), 0);
}

/// With its queue budget spent, a call defers a held account at once, however
/// long a single row could be waited for.
#[tokio::test]
async fn a_spent_queue_budget_defers_a_held_account_without_waiting() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    // A queued wait would outlast the pass's own bound.
    wait_patiently(&mut store);
    queue_nothing(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 1).await;
    let (blocker, _) = hold(&pool, &[1]).await;

    let batch = bounded_pass(&store, 2).await;

    assert_eq!(crossed(&batch), []);
    assert_eq!(batch.deferred(), 1);
    blocker.rollback().await.unwrap();
}

/// The accounts to queue for are those a report can name: an older held one that
/// cannot be named takes no place among them.
#[tokio::test]
async fn unnameable_accounts_take_no_place_in_the_rollover_queue() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 2).await;
    rename_to_short_id(&pool, AccountId(1)).await;
    let mut unnameable = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE")
        .bind(SHORT_ID)
        .fetch_one(&mut *unnameable)
        .await
        .unwrap();
    let (blocker, blocker_pid) = hold(&pool, &[2]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 1).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap();
    assert_eq!(crossed(&batch), [AccountId(2)]);
    assert_eq!(batch.deferred(), 0);
    unnameable.rollback().await.unwrap();
}

/// A crossed account that cannot be named uses none of the room the page leaves
/// for the held accounts.
#[tokio::test]
async fn a_crossed_unnameable_account_leaves_its_room_to_the_rollover_queue() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 4).await;
    rename_to_short_id(&pool, AccountId(1)).await;
    let (blocker, blocker_pid) = hold(&pool, &[2, 4]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 3).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();

    let batch = pass.await.unwrap();
    assert_eq!(crossed(&batch), [AccountId(2), AccountId(3), AccountId(4)]);
    assert!(batch.is_saturated());
}

/// A refused account that cannot be named leaves the pass intact and takes no
/// place in the bounded list of refusals.
#[tokio::test]
async fn an_unnameable_refused_account_takes_no_place_in_the_report() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let pool = corruption_pool().await;
    due_accounts(&store, &pool, 4).await;
    for account in 1..=4 {
        fill_deposited(&store, account).await;
    }
    rename_to_short_id(&pool, AccountId(1)).await;

    let batch = bounded_pass(&store, 2).await;

    assert!(batch.rolled().is_empty());
    assert_eq!(batch.refused(), &[AccountId(2), AccountId(3)]);
    assert!(batch.refused_truncated());
}

/// A record whose principal is not its digest's could never verify. Both
/// issuance routes refuse it and leave nothing behind (INVARIANTS.md 34).
#[tokio::test]
async fn a_principal_its_digest_does_not_name_is_refused_at_issuance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

/// The `rows` field of each error event this thread logs while `capture` lives.
/// One global subscriber with a per-thread sink: a subscriber scoped to one
/// test would let another test cache a callsite as disabled first.
mod logged_rows {
    use std::cell::RefCell;
    use std::sync::Once;

    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

    thread_local! {
        static ROWS: RefCell<Option<Vec<u64>>> = const { RefCell::new(None) };
        static DEFERRALS: RefCell<Vec<(u64, String)>> = const { RefCell::new(Vec::new()) };
        static ADOPTIONS: RefCell<Vec<(String, String)>> = const { RefCell::new(Vec::new()) };
    }

    /// An adoption warning's chosen and differing principals.
    #[derive(Default)]
    struct Adoption(Option<String>, Option<String>);

    impl Visit for Adoption {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            match field.name() {
                "from_principal" => self.0 = Some(format!("{value:?}")),
                "differing" => self.1 = Some(format!("{value:?}")),
                _ => {}
            }
        }
    }

    /// An ingest deferral warning's fields.
    #[derive(Default)]
    struct Deferral(Option<u64>, String);

    impl Visit for Deferral {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "account_ids" {
                self.1 = format!("{value:?}");
            }
        }

        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "held_accounts" {
                self.0 = Some(value);
            }
        }
    }

    struct Rows;

    impl Visit for Rows {
        fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}

        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "rows" {
                ROWS.with_borrow_mut(|rows| {
                    if let Some(rows) = rows {
                        rows.push(value);
                    }
                });
            }
        }
    }

    struct Router;

    impl<S: tracing::Subscriber> Layer<S> for Router {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if *event.metadata().level() == tracing::Level::ERROR {
                event.record(&mut Rows);
            }
            if *event.metadata().level() == tracing::Level::WARN {
                let mut deferral = Deferral::default();
                event.record(&mut deferral);
                if let Deferral(Some(held), accounts) = deferral {
                    DEFERRALS.with_borrow_mut(|seen| seen.push((held, accounts)));
                }
                let mut adoption = Adoption::default();
                event.record(&mut adoption);
                if let Adoption(Some(from), Some(differing)) = adoption {
                    ADOPTIONS.with_borrow_mut(|seen| seen.push((from, differing)));
                }
            }
        }
    }

    pub fn capture() {
        static INSTALLED: Once = Once::new();
        INSTALLED.call_once(|| {
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Router))
                .expect("this binary installs the global subscriber exactly once");
        });
        ROWS.set(Some(Vec::new()));
        DEFERRALS.set(Vec::new());
        ADOPTIONS.set(Vec::new());
    }

    /// The adoption warnings this thread logged since the last call.
    pub fn adoptions() -> Vec<(String, String)> {
        ADOPTIONS.take()
    }

    /// The deferral warnings this thread logged since the last call.
    pub fn deferrals() -> Vec<(u64, String)> {
        DEFERRALS.take()
    }

    pub fn take() -> Vec<u64> {
        ROWS.take().expect("capture() was called")
    }
}

/// An enumeration says how many rows it left out, and says nothing when it
/// left out none.
#[tokio::test]
async fn an_enumeration_reports_how_many_principals_it_could_not_name() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    for principal in 1..=3 {
        publish(
            &store,
            Principal(principal),
            account_snapshot(ACCOUNT, 1, AccountStatus::Active),
        )
        .await;
    }
    logged_rows::capture();
    store.principals().await.unwrap();
    assert_eq!(logged_rows::take(), Vec::<u64>::new());

    let pool = corruption_pool().await;
    for (damaged, short) in [(2_u128, SHORT_ID), (3, &[0x7e])] {
        sqlx::query("UPDATE tollgate_snapshots SET principal = $1 WHERE principal = $2")
            .bind(short)
            .bind(damaged.to_be_bytes().to_vec())
            .execute(&pool)
            .await
            .unwrap();
    }

    logged_rows::capture();
    assert_eq!(store.principals().await.unwrap(), Some(vec![Principal(1)]));
    assert_eq!(logged_rows::take(), vec![2]);
}

/// Deferral is an answer only a held row can cause: with none held, the
/// deferring call records exactly what `ingest` records, and refuses a batch it
/// would refuse, whole.
#[tokio::test]
async fn a_deferring_ingest_with_nothing_held_records_what_ingest_records() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

// ---------------------------------------------------------------------------
// Compensating credits (#98, INVARIANTS.md 44). Mirrored by name.
// ---------------------------------------------------------------------------

fn note(actor: &str, reason: &str) -> CreditNote {
    CreditNote::operator(actor, reason).unwrap()
}

async fn credit(store: &PostgresStore, request: u128, at: i64) -> CreditOutcome {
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
async fn credited_ledger(store: &PostgresStore) -> Conservation {
    let ledger = AdminStore::account_view(store, ACCOUNT)
        .await
        .unwrap()
        .unwrap()
        .conservation;
    assert!(ledger.holds(), "{ledger:?}");
    ledger
}

/// One settled lease of `units`, wholly spent by request `request`.
async fn spend(store: &PostgresStore, request: u128, units: u64, at: i64) {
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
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

/// The highest ledger this backend stores has room for a credit: restored units
/// come out of recorded usage, so the three funding columns cannot pass the
/// unit domain together (`MemoryStore` has the refusal's witness).
#[tokio::test]
async fn a_credit_at_the_highest_storable_funding_is_accepted() {
    let _guard = DB_LOCK.lock().await;
    let column_max = u64::try_from(i64::MAX).unwrap();
    let Some(store) = store_with_balance(full_grant_policy(), column_max).await else {
        return;
    };
    spend(&store, 1, column_max - 10, 1).await;
    store
        .ingest(&[overage_usage(ACCOUNT, 2, 10, 1)], t(1))
        .await
        .unwrap();
    let principal = publish_budget_reader(&store).await;
    assert!(credit(&store, 1, 2).await.applied);
    assert!(credit(&store, 2, 3).await.applied);
    let ledger = credited_ledger(&store).await;
    assert_eq!(ledger.restored, CostUnits(column_max - 10));
    assert_eq!(ledger.balance, CostUnits(column_max));
    assert_eq!(
        read_budget(&store, principal).await.balance,
        CostUnits(column_max)
    );
}

/// A recorded charge whose stored identifiers have the wrong width is
/// reported by the read and by the credit, which changes nothing (INVARIANTS.md
/// 19).
#[tokio::test]
async fn a_charge_with_a_malformed_identifier_is_reported() {
    let _guard = DB_LOCK.lock().await;
    if empty_store(full_grant_policy()).await.is_none() {
        return;
    }
    let pool = corruption_pool().await;
    for (sql, what) in [
        (
            "UPDATE tollgate_usage_events SET lease_id = $1 WHERE request_id = $2",
            "stored usage lease",
        ),
        (
            "UPDATE tollgate_usage_events SET account_id = $1 WHERE request_id = $2",
            "stored usage account",
        ),
    ] {
        let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
            return;
        };
        spend(&store, 1, 10, 1).await;
        plant_id(&pool, sql, 1).await;
        let expected = format!("{what} is not 16 bytes");
        let read = AdminStore::recorded_charge(&*store, ACCOUNT, RequestId(1))
            .await
            .unwrap_err()
            .to_string();
        assert!(read.contains(&expected), "{read}");
        // The lease is looked up by the stored bytes, so a credit meets the
        // malformed lease identifier as a lease that is not there.
        let credited =
            AdminStore::credit_usage(&*store, ACCOUNT, RequestId(1), &note("ops", "r"), t(2))
                .await
                .unwrap_err()
                .to_string();
        let expected = if what == "stored usage lease" {
            "names a missing lease"
        } else {
            &expected
        };
        assert!(credited.contains(expected), "{credited}");
        assert_eq!(
            store.conservation(ACCOUNT).await.unwrap().unwrap().restored,
            CostUnits::ZERO
        );
    }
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

fn digest_for(principal: u128, fill: u8) -> [u8; 32] {
    let mut digest = [fill; 32];
    digest[..16].copy_from_slice(&principal.to_be_bytes());
    digest
}

/// Mirrors `store_suite::an_operators_policy_holds_the_accounts_limits_against_a_provisioner`.
/// The account-wide limits are stamped into every live snapshot, so an
/// operator's credential policy holds them against a provisioner as well (#205,
/// INVARIANTS.md 41). A repeat of the stamped limits changes nothing and is
/// allowed.
#[tokio::test]
async fn an_operators_policy_holds_the_accounts_limits_against_a_provisioner() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

#[tokio::test]
async fn provisioned_limits_honour_provenance_and_operator_holds() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };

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

/// If one live snapshot cannot carry the new limits, none moves and neither
/// does the account (INVARIANTS.md 47).
#[tokio::test]
async fn limits_a_live_snapshot_cannot_carry_change_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

/// A snapshot stored before the rate ceiling (#197) may carry a rate governor
/// has always enforced as the ceiling. Reading it keeps it serving, at that
/// rate, rather than withdrawing a principal that has been admitting; the
/// read warns, and republishing within the ceiling restores a rate that means
/// what it says.
#[tokio::test]
async fn a_stored_rate_above_the_ceiling_keeps_serving() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 1_000).await else {
        return;
    };
    let principal = Principal(0x97);
    let submitted = account_snapshot(ACCOUNT, 1, AccountStatus::Active);
    AdminStore::publish_snapshot(&*store, principal, publishable(Arc::new(submitted)))
        .await
        .unwrap();

    // Write the rate as a store that predates the ceiling would have.
    let faster = tollgate_core::MAX_RATE_PER_SECOND + 1;
    let pool = corruption_pool().await;
    sqlx::query(
        "UPDATE tollgate_snapshots
         SET snapshot = jsonb_set(snapshot, '{limits,rate_units_per_second}', to_jsonb($2::bigint))
         WHERE principal = $1",
    )
    .bind(principal.0.to_be_bytes().to_vec())
    .bind(i64::try_from(faster).unwrap())
    .execute(&pool)
    .await
    .unwrap();

    let SnapshotResolution::Present(fetched) = store.snapshot(principal).await.unwrap() else {
        panic!("a stored rate above the ceiling must keep serving");
    };
    let weighted = fetched
        .limits
        .weighted_rate()
        .expect("the fixture enables the bucket");
    assert_eq!(weighted.units_per_second(), faster, "read as stored");
    assert!(
        fetched
            .limits
            .account_rate_policy()
            .check_enforceable()
            .is_err(),
        "and reported as above the ceiling"
    );
}

/// A database written before accounts owned their limits is brought to one set
/// per account when a store connects: the newest live snapshot's, restamped
/// onto the rest (INVARIANTS.md 47).
#[tokio::test]
async fn connecting_adopts_the_newest_snapshots_limits_for_an_account_with_none() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let older = owned_limits(10, 4);
    for (principal, generation) in [(1, 9), (2, 3)] {
        AdminStore::publish_snapshot(&*store, Principal(principal), limited(generation, older))
            .await
            .unwrap();
    }
    // As an earlier release left them: no limits on the account, no revision in
    // a snapshot, and the keys disagreeing.
    let newer = owned_limits(25, 6);
    let pool = corruption_pool().await;
    sqlx::query("UPDATE tollgate_accounts SET account_limits = NULL, limits_revision = 0")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE tollgate_snapshots SET snapshot = snapshot - 'limits_revision'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE tollgate_snapshots SET snapshot = jsonb_set(snapshot, '{limits}', $2)
          WHERE principal = $1",
    )
    .bind(1_u128.to_be_bytes().to_vec())
    .bind(serde_json::to_value(newer).unwrap())
    .execute(&pool)
    .await
    .unwrap();

    let url = std::env::var("TOLLGATE_PG_URL").unwrap();
    logged_rows::capture();
    let restarted = PostgresStore::connect(&url, full_grant_policy())
        .await
        .unwrap();

    // The disagreement is reported: whose limits won, and who differed.
    assert_eq!(
        logged_rows::adoptions(),
        vec![(Principal(1).to_string(), Principal(2).to_string())]
    );
    assert_eq!(stated(&*restarted, 1).await, (newer, 1, 10));
    assert_eq!(stated(&*restarted, 2).await, (newer, 1, 4));
    assert!(matches!(
        AdminStore::publish_snapshot(&*restarted, Principal(2), limited(50, older)).await,
        Err(PublishSnapshotError::AccountLimitsMismatch { .. })
    ));
    // A second start finds nothing left to adopt.
    PostgresStore::connect(&url, full_grant_policy())
        .await
        .unwrap();
    assert_eq!(stated(&*restarted, 1).await, (newer, 1, 10));
    // Adopting from snapshots that already agree reports no disagreement.
    sqlx::query("UPDATE tollgate_accounts SET account_limits = NULL, limits_revision = 0")
        .execute(&pool)
        .await
        .unwrap();
    logged_rows::capture();
    PostgresStore::connect(&url, full_grant_policy())
        .await
        .unwrap();
    assert_eq!(logged_rows::adoptions(), Vec::<(String, String)>::new());
    assert_eq!(stated(&*restarted, 1).await, (newer, 1, 11));
}

/// A live snapshot that does not decode cannot carry a change of limits. It is
/// counted and left as it is, and the rest of the account moves.
#[tokio::test]
async fn a_limit_change_counts_the_snapshots_it_cannot_read() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    let first = owned_limits(10, 4);
    for principal in 1..=3 {
        AdminStore::publish_snapshot(&*store, Principal(principal), limited(1, first))
            .await
            .unwrap();
    }
    for principal in [2_u128, 3] {
        sqlx::query(
            "UPDATE tollgate_snapshots SET snapshot = jsonb_set(snapshot, '{status}', '\"Unheard\"')
              WHERE principal = $1",
        )
        .bind(principal.to_be_bytes().to_vec())
        .execute(&corruption_pool().await)
        .await
        .unwrap();
    }
    let second = owned_limits(20, 4);

    let receipt = AdminStore::set_account_limits(&*store, ACCOUNT, second.account_limits())
        .await
        .unwrap();

    assert_eq!(
        (receipt.outcome.republished, receipt.outcome.unreadable),
        (1, 2)
    );
    assert_eq!(stated(&*store, 1).await, (second, 2, 2));
    assert!(matches!(
        store.snapshot(Principal(2)).await.unwrap(),
        SnapshotResolution::Unreadable {
            generation: Generation(1)
        }
    ));
}

// ---------------------------------------------------------------------------
// Reported failures (#140, INVARIANTS.md 48). Mirrored by name.
// ---------------------------------------------------------------------------

fn failed(mut event: UsageEvent, code: u16) -> UsageEvent {
    event.failure = Some(FailureCode(code));
    event
}

async fn report(store: &PostgresStore, events: &[UsageEvent], at: i64) -> IngestReport {
    let reporter = Reporter::new("worker-7").unwrap();
    let outcome = UsageSink::ingest_from(store, &reporter, events, false, t(at))
        .await
        .expect("the batch is recorded");
    let mut batch = events.to_vec();
    outcome.settle(&mut batch).expect("nothing is deferred")
}

async fn charge(store: &PostgresStore, request: u128) -> RecordedCharge {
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

async fn credit_again(store: &PostgresStore, request: u128) -> bool {
    credit(store, request, 10).await.applied
}

/// The first record of a request stands, with what it declared: a replay can
/// neither add a failure nor withdraw one, within a batch or across batches.
#[tokio::test]
async fn a_replayed_charge_keeps_its_first_declaration() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    store: &PostgresStore,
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
    store: &PostgresStore,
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 400).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    for closed in [false, true] {
        let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
            return;
        };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 400).await else {
        return;
    };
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

/// Mirrors `store_suite::an_accounts_creator_never_changes`.
/// The creator is written once and never changed (#187), which is what lets the
/// server check it with a read separate from the write it guards. Every write
/// to the account row leaves it as created.
#[tokio::test]
async fn an_accounts_creator_never_changes() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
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

/// The scope `signup()` acts with: its own accounts, no unattributed ones.
/// `signup-service`'s own accounts, no unattributed ones, granted both
/// classes, as a manifest listing `Assured` for it does (#186).
fn signup_scope() -> tollgate_store::ProvisionerScope {
    tollgate_store::ProvisionerScope::new(signup(), false)
        .granting_capacity_classes([CapacityClass::BestEffort, CapacityClass::Assured])
}

/// A provisioner's account from before creators were recorded reads as
/// unattributed, and the schema keeps a creator off any account an operator
/// created and outside the identity alphabet (#187).
#[tokio::test]
async fn accounts_predating_creators_are_unattributed() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(GrantPolicy::default(), 1_000).await else {
        return;
    };
    let legacy = AccountId(41);
    sqlx::query(
        "INSERT INTO tollgate_accounts
         (account_id, balance, deposited, status, next_fence, usage_recorded, settlement_loss,
          origin, status_set_by)
         VALUES ($1, 0, 0, 'Suspended', 1, 0, 0, 'Provisioner', 'Provisioner')",
    )
    .bind(legacy.0.to_be_bytes().to_vec())
    .execute(&corruption_pool().await)
    .await
    .unwrap();
    let view = AdminStore::account_view(&*store, legacy)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.origin, AdminAuthority::Provisioner);
    assert_eq!(view.created_by, None);
    assert!(
        !view.capacity_class_held,
        "a binary that predates the column creates an account whose class its creator set (#186)"
    );

    for (account, creator) in [(ACCOUNT, "signup-service"), (legacy, "not an identity")] {
        let refused =
            sqlx::query("UPDATE tollgate_accounts SET created_by = $2 WHERE account_id = $1")
                .bind(account.0.to_be_bytes().to_vec())
                .bind(creator)
                .execute(&corruption_pool().await)
                .await;
        assert!(refused.is_err(), "{account} {creator}");
    }
}

// ---------------------------------------------------------------------------
// Billing-cycle periods (#186), mirroring `store_suite` scenario for scenario.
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
    store: &PostgresStore,
    id: &str,
    now: i64,
    ends_at: i64,
) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
    AdminStore::start_billing_period(store, ACCOUNT, period_start(id, ends_at), t(now)).await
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

/// Mirrors `store_suite::a_billing_period_start_replaces_the_allowance_and_keeps_top_ups`.
/// A start is a boundary crossing on the caller's date: the unspent allowance
/// expires, a top-up survives, and the schedule's allowance is deposited in its
/// place, never beside it.
#[tokio::test]
async fn a_billing_period_start_replaces_the_allowance_and_keeps_top_ups() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 70).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(570));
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(570),
        "replaced, not added"
    );
    let view = AdminStore::account_view(&*store, ACCOUNT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.period_start, t(FEB + 5 * DAY));
    assert_eq!(view.billing_period_end, Some(t(MAR + 5 * DAY)));
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_repeated_billing_period_start_moves_nothing`.
/// The id is the idempotency key for the account's lifetime: a retried or
/// reordered event never funds the account twice, and the same id cannot be
/// reused for a different period.
#[tokio::test]
async fn a_repeated_billing_period_start_moves_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        conservation.deposited,
        CostUnits(500),
        "one cycle funds its allowance once"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::racing_starts_of_one_billing_period_deposit_once`.
/// Two replicas delivering the same event at once deposit once.
#[tokio::test]
async fn racing_starts_of_one_billing_period_deposit_once() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(500)
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_billing_period_needs_a_billing_cycle_account`.
/// Only a billing-cycle account has caller-started periods. Refusals move
/// nothing.
#[tokio::test]
async fn a_billing_period_needs_a_billing_cycle_account() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    assert_eq!(
        AdminStore::start_billing_period(
            &*store,
            AccountId(999),
            period_start("in_1", FEB),
            t(JAN)
        )
        .await,
        Err(BillingPeriodError::UnknownAccount)
    );
    assert_eq!(
        start_period(&store, "in_1", JAN, FEB).await,
        Err(BillingPeriodError::NotBillingCycle),
        "no schedule"
    );
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert_eq!(
        start_period(&store, "in_1", JAN, FEB).await,
        Err(BillingPeriodError::NotBillingCycle),
        "a calendar schedule"
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert!(
        start_period(&store, "in_1", JAN, FEB).await.is_ok(),
        "a refused id is not remembered"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_billing_period_end_is_bounded`.
/// A period ends after it starts and within the bound, so a subscription that
/// stops renewing stops funding the account within weeks.
#[tokio::test]
async fn a_billing_period_end_is_bounded() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert!(start_period(&store, "in_1", JAN, JAN + bound).await.is_ok());
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_billing_period_above_the_callers_ceiling_is_refused`.
/// The ceiling is compared with the schedule's allowance under the deposit's
/// own lock.
#[tokio::test]
async fn a_billing_period_above_the_callers_ceiling_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    let mut capped = period_start("in_1", FEB);
    capped.allowance_ceiling = Some(CostUnits(499));
    assert_eq!(
        AdminStore::start_billing_period(&*store, ACCOUNT, capped.clone(), t(JAN)).await,
        Err(BillingPeriodError::AboveCeiling {
            allowance: CostUnits(500),
            ceiling: CostUnits(499),
        })
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    capped.allowance_ceiling = Some(CostUnits(500));
    assert!(
        AdminStore::start_billing_period(&*store, ACCOUNT, capped, t(JAN))
            .await
            .is_ok()
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::an_ended_billing_period_expires_and_deposits_nothing`.
/// A period that ends with no successor expires its allowance and deposits
/// nothing: a lapsed subscription cannot keep paid units.
#[tokio::test]
async fn an_ended_billing_period_expires_and_deposits_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 70).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(70),
        "the top-up survives"
    );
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(570),
        "a renewal funds it again"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_lease_from_a_replaced_billing_period_expires_its_unspent_allowance`.
/// Drain then expire, as at a calendar boundary: a lease taken in the replaced
/// period keeps serving, and its unspent allowance expires when it settles.
#[tokio::test]
async fn a_lease_from_a_replaced_billing_period_expires_its_unspent_allowance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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

    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    let conservation = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        conservation.expired,
        CostUnits(450),
        "300 unspent at the start plus the lease's 150"
    );
    assert!(conservation.holds(), "{conservation:?}");
}

/// Mirrors `store_suite::a_billing_period_starts_after_the_one_it_replaces`.
/// A period starts strictly after the one it replaces even when the caller's
/// clock is behind the ledger, so a lease from the old period always lapses.
#[tokio::test]
async fn a_billing_period_starts_after_the_one_it_replaces() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::entering_a_billing_cycle_keeps_the_calendar_allowance_until_its_period_ends`.
/// Into a billing cycle: the calendar allowance stays until its month ends,
/// unless a billing period starts first.
#[tokio::test]
async fn entering_a_billing_cycle_keeps_the_calendar_allowance_until_its_period_ends() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(monthly(100)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    roll(&store, JAN + 1).await;
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    assert_eq!(
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(100),
        "nothing moves"
    );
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::leaving_a_billing_cycle_expires_its_allowance_at_once`.
/// Leaving a billing cycle expires its allowance at once and deposits nothing;
/// a calendar schedule is funded by the rollover, once, at its next crossing.
#[tokio::test]
async fn leaving_a_billing_cycle_expires_its_allowance_at_once() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 70).await else {
        return;
    };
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(70),
        "only the top-up remains"
    );
    assert_eq!(
        store.conservation(ACCOUNT).await.unwrap().unwrap().expired,
        CostUnits(500)
    );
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits(70),
        "only the top-up remains"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::an_earlier_billing_period_never_replaces_a_later_one`.
/// Periods are ordered by their end: a late event for an earlier cycle is
/// refused and moves nothing, while a mid-cycle change that keeps the end (an
/// upgrade on the same renewal date) or extends it starts.
#[tokio::test]
async fn an_earlier_billing_period_never_replaces_a_later_one() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(500)),
        jiff::Timestamp::UNIX_EPOCH,
    )
    .await
    .unwrap();
    start_period(&store, "in_dec", JAN, FEB).await.unwrap();
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        start_period(&store, "in_nov", JAN + DAY, FEB - DAY).await,
        Err(BillingPeriodError::Superseded { open_until: t(FEB) })
    );
    assert_eq!(
        store.conservation(ACCOUNT).await.unwrap().unwrap(),
        before,
        "nothing moved"
    );
    assert_eq!(
        AdminStore::account_view(&*store, ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .billing_period_end,
        Some(t(FEB))
    );

    AdminStore::set_budget_schedule(
        &*store,
        ACCOUNT,
        Some(billing(900)),
        jiff::Timestamp::UNIX_EPOCH,
    )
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(900));
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_carried_calendar_allowance_never_holds_off_the_first_billing_period`.
/// A calendar allowance carried into a billing cycle has an end but is not a
/// billing period, so it never holds off the first one, whatever its end
/// (#186).
#[tokio::test]
async fn a_carried_calendar_allowance_never_holds_off_the_first_billing_period() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(500));
    assert_eq!(
        start_period(&store, "in_stale", JAN + 2 * DAY, JAN + 28 * DAY).await,
        Err(BillingPeriodError::Superseded {
            open_until: t(JAN + 29 * DAY)
        }),
        "a started period does order the next"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::leaving_a_billing_cycle_waits_for_the_rollover_to_fund_a_calendar_plan`.
/// Leaving a cycle that began in an earlier month: the rollover funds the
/// calendar plan on its next pass, and only once that month, however the
/// account enters and leaves again; the receipt records the expiry (#186).
#[tokio::test]
async fn leaving_a_billing_cycle_waits_for_the_rollover_to_fund_a_calendar_plan() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(600)
    );
    assert!(roll(&store, MAR).await.is_some(), "March is");
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_rollover_page_crosses_calendar_periods_before_closing_billing_periods`.
/// A bounded rollover page takes calendar crossings first, oldest start first,
/// then billing-period closures, earliest end first, on both backends: a
/// billing account whose period started earlier still waits for the calendar
/// one (#186).
#[tokio::test]
async fn a_rollover_page_crosses_calendar_periods_before_closing_billing_periods() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_billing_cycle_funds_at_most_its_highest_allowance`.
/// A cycle funds at most its highest authorized allowance, however many starts
/// it receives (#186): new ids and later ends amend it, an upgrade that keeps
/// the billing date adds only the increase, a downgrade adds nothing, and an end past both the cycle's bound
/// and the bound from now is refused. Only once the cycle has ended does a
/// start fund a full allowance again.
#[tokio::test]
async fn a_billing_cycle_funds_at_most_its_highest_allowance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let deposited = |store| async move {
        let store: &PostgresStore = store;
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::resubscribing_within_a_cycle_funds_only_the_increase`.
/// Cancelling to a free plan and resubscribing within the same cycle funds
/// only the increase over that cycle (#186). A month already funded keeps at
/// most its allowance of what was unspent on exit and deposits nothing.
#[tokio::test]
async fn resubscribing_within_a_cycle_funds_only_the_increase() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    let deposited = |store| async move {
        let store: &PostgresStore = store;
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited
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
        store.balance(ACCOUNT).await.unwrap(),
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
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(400));
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_calendar_month_is_funded_once_through_any_schedule_path`.
/// A calendar month is funded once, however an account moves between no
/// schedule, a billing cycle and the calendar plan (#186).
#[tokio::test]
async fn a_calendar_month_is_funded_once_through_any_schedule_path() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(100),
        "January once"
    );
    assert_eq!(roll(&store, JAN + 20 * DAY).await, None, "and never again");
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::reentering_an_open_cycle_reports_its_end`.
/// Re-entering a cycle that is still open reports that cycle's end, the one
/// its starts are judged against (#186).
#[tokio::test]
async fn reentering_an_open_cycle_reports_its_end() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_short_cycle_cannot_refill_the_allowance`.
/// Cycle ends advance at least 28 days, so a caller cannot refill an account by
/// opening short cycles, and a renewal that arrives early is refused rather
/// than absorbed as an amendment (#186).
#[tokio::test]
async fn a_short_cycle_cannot_refill_the_allowance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(1_000),
        "two cycles, two allowances"
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_renewal_processed_late_still_starts`.
/// A renewal is spaced from the previous cycle's end, not from when it is
/// processed, so a 28-day February period, or a renewal paid days late after
/// retries, still starts (#186).
#[tokio::test]
async fn a_renewal_processed_late_still_starts() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(1_500)
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::leaving_a_cycle_begun_this_month_funds_the_calendar_plan_next_month`.
/// Leaving a cycle that began this month funds the calendar plan at the next
/// boundary, not again for this month (#186).
#[tokio::test]
async fn leaving_a_cycle_begun_this_month_funds_the_calendar_plan_next_month() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
        store.balance(ACCOUNT).await.unwrap(),
        CostUnits::ZERO,
        "the paid allowance expired"
    );
    assert_eq!(
        roll(&store, FEB + 8 * DAY).await,
        None,
        "February began a paid cycle"
    );
    assert!(roll(&store, MAR).await.is_some(), "March is funded");
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits(100));
    assert_eq!(
        store
            .conservation(ACCOUNT)
            .await
            .unwrap()
            .unwrap()
            .deposited,
        CostUnits(700)
    );
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_billing_accounts_budget_view_reports_its_cycle_end`.
/// A billing account's budget view, which instances admit against, reports
/// its cycle's end (#186).
#[tokio::test]
async fn a_billing_accounts_budget_view_reports_its_cycle_end() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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

/// A held billing account's queued close, once its row is free, closes the
/// ended cycle: it expires the allowance and deposits nothing, never the
/// calendar crossing's allowance (#186).
#[tokio::test]
async fn a_queued_close_of_an_ended_billing_cycle_deposits_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Some(mut store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
    wait_patiently(&mut store);
    AdminStore::set_budget_schedule(&*store, ACCOUNT, Some(billing(500)), t(JAN))
        .await
        .unwrap();
    start_period(&store, "in_1", JAN, JAN + 28 * DAY)
        .await
        .unwrap();
    let pool = corruption_pool().await;
    let (blocker, blocker_pid) = hold(&pool, &[1]).await;
    let pass = {
        let store = Arc::clone(&store);
        tokio::spawn(async move { bounded_pass(&store, 64).await })
    };
    wait_for_blocked_operations(&pool, blocker_pid, 1).await;
    blocker.commit().await.unwrap();
    let batch = pass.await.unwrap();
    assert_eq!(
        batch.rolled(),
        &[RolledAccount {
            account_id: ACCOUNT,
            deposited: CostUnits::ZERO,
            expired: CostUnits(500),
        }]
    );
    assert_eq!(store.balance(ACCOUNT).await.unwrap(), CostUnits::ZERO);
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_start_racing_the_close_of_its_cycle_is_refused`.
/// A start judged after the rollover closed its cycle, with a clock read
/// before the lock, is a late event: it moves nothing and never amends the
/// closed cycle (#186).
#[tokio::test]
async fn a_start_racing_the_close_of_its_cycle_is_refused() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    let before = store.conservation(ACCOUNT).await.unwrap().unwrap();
    assert_eq!(
        start_period(&store, "in_upgrade", FEB - 1, FEB).await,
        Err(BillingPeriodError::Superseded { open_until: t(FEB) })
    );
    assert_eq!(
        store.conservation(ACCOUNT).await.unwrap().unwrap(),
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::a_rollover_page_reports_its_accounts_oldest_period_start_first`.
/// A rollover page reports its accounts oldest period start first, whatever
/// kinds of crossing it holds and in whatever order it selected them, on both
/// backends (#186).
#[tokio::test]
async fn a_rollover_page_reports_its_accounts_oldest_period_start_first() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
}

/// Mirrors `store_suite::billing_closes_ending_together_are_taken_lowest_account_first`.
/// Billing closes that end together are taken lowest account id first, on
/// both backends, so a bounded page selects the same accounts (#186).
#[tokio::test]
async fn billing_closes_ending_together_are_taken_lowest_account_first() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 0).await else {
        return;
    };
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
    assert_conserved(&store).await;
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(policy, 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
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

/// Holders arriving together are settled one at a time: none is granted what
/// another was granted in the same instant, so the first claims already sum
/// to no more than the limit. A row lock cannot give this, because a
/// newcomer's row does not exist to be locked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn holders_arriving_together_are_never_granted_past_the_limit() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(50, 150, 10)))
        .await
        .unwrap();
    for round in 0..8_u128 {
        let arrivals = (0..8_u128).map(|index| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                Holder::new(round * 100 + index + 1)
                    .claim(&*store, 1, t(0))
                    .await
            })
        });
        let mut granted = Vec::new();
        for arrival in arrivals.collect::<Vec<_>>() {
            granted.push(arrival.await.unwrap());
        }
        let concurrency: u32 = granted.iter().map(|grant| grant.share.concurrency).sum();
        let rate: u64 = granted
            .iter()
            .map(|grant| grant.share.requests.rate())
            .sum();
        let burst: u64 = granted
            .iter()
            .map(|grant| grant.share.requests.burst())
            .sum();
        assert!(
            concurrency <= 10,
            "round {round}: {concurrency} slots granted"
        );
        assert!(rate <= 50 && burst <= 150, "round {round}: {rate}/{burst}");
        // Every round starts from nothing held.
        for index in 0..8_u128 {
            ShareAllocator::release_shares(&*store, HolderId(round * 100 + index + 1))
                .await
                .unwrap();
        }
    }
}

/// Rows from migration 0035 or an older writer lack a matching answer.
/// Refuse replay, preserve the reservation, and let a new claim renew it.
#[tokio::test]
async fn share_replay_across_a_legacy_writer_requires_a_fresh_sequence() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = store_with_balance(full_grant_policy(), 100).await else {
        return;
    };
    AdminStore::publish_snapshot(&*store, Principal(1), limited(1, fleet_limits(10, 30, 10)))
        .await
        .unwrap();
    let mut holder = Holder::new(1);
    holder.claim(&*store, 10, t(0)).await;
    let pool = corruption_pool().await;
    for legacy in [
        "UPDATE tollgate_limit_shares SET answer_sequence = NULL, answer = NULL WHERE account_id = $1 RETURNING claim_sequence",
        "UPDATE tollgate_limit_shares SET claim_sequence = claim_sequence + 1 WHERE account_id = $1 RETURNING claim_sequence",
    ] {
        let sequence: i64 = sqlx::query_scalar(legacy)
            .bind(account_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
        holder.sequence = sequence as u64;
        let replay = ShareClaim {
            account: ACCOUNT,
            sequence: holder.sequence,
            enforcing: holder.enforcing,
            demand: ShareDemand::default(),
        };
        assert!(matches!(
            ShareAllocator::claim_shares(&*store, holder.id, &[replay], SHARE_TTL, t(1)).await,
            Err(ShareError::Storage(_))
        ));
        assert_eq!(holder.claim(&*store, 10, t(1)).await.share.concurrency, 10);
    }
}

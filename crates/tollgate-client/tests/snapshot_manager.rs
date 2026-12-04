//! SnapshotManager behavior (review finding GL-5): initial load gates
//! readiness, pushes propagate, refresh recovers, and revocation reaches
//! running instances.

#![allow(
    clippy::disallowed_methods,
    reason = "builds an arbitrary `now` the assertions are relative to; no assertion depends on \
              what the clock actually said"
)]

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use jiff::{SignedDuration, Timestamp};

use tollgate_admission::{AdmissionEngine, ArcSwapSnapshotMap, MapEntry, SnapshotMap};
use tollgate_client::{
    ManualClock, SlotRegistry, SnapshotManager, SnapshotManagerConfig, SystemClock,
    TrackedPrincipals,
};
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits, DenyReason,
    DiscardedUsage, EnforcementMode, FencingToken, Generation, LeaseGrant, LeaseId, LocalLease,
    LocalSharding, OpIndex, PermissionBits, Principal, PublishableSnapshot, ResolvedLimits,
};
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;
use delegating::{DelegatingStore, RejectingStore, rejecting};

use tollgate_store::{
    AccountConfig, AdminStore, GrantPolicy, MemoryStore, SnapshotPush, SnapshotResolution,
    SnapshotSource, StoreError,
};

#[path = "support/snapshot_source.rs"]
mod snapshot_source;
use snapshot_source::DrivenPushSource;
#[path = "../../tollgate-store/tests/support/pull_only.rs"]
mod pull_only;
use pull_only::{PullOnly, pull_only};

const ACCOUNT: AccountId = AccountId(1);
const PRINCIPAL: Principal = Principal(7);

#[derive(Clone, Copy)]
struct PriceOp;
impl OpIndex for PriceOp {
    fn index(&self) -> usize {
        0
    }
}

fn t(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

fn snapshot(generation: u64, permissions: PermissionBits) -> Arc<AccountSnapshot> {
    Arc::new(
        AccountSnapshot::builder(
            ACCOUNT,
            Generation(generation),
            AccountStatus::Active,
            t(100_000),
            permissions,
            ResolvedLimits::new(64).with_weighted_rate(1_000_000, 1_000_000),
            Arc::new(
                CostTable::builder(CostUnits(50), CostUnits(50))
                    .weight(&PriceOp, CostUnits(1))
                    .build(),
            ),
        )
        .build(),
    )
}

fn publishable(snapshot: Arc<AccountSnapshot>) -> PublishableSnapshot {
    PublishableSnapshot::try_new(snapshot).expect("test snapshot limits are valid")
}

struct Fixture {
    engine: AdmissionEngine<Arc<ArcSwapSnapshotMap>>,
    slots: Arc<SlotRegistry>,
    manager: SnapshotManager,
}

fn fixture(store: Arc<MemoryStore>) -> Fixture {
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let engine = AdmissionEngine::new(Arc::clone(&map));
    let slots = SlotRegistry::new();
    let manager = SnapshotManager::spawn(
        store.clone(),
        map,
        Arc::clone(&slots),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    Fixture {
        engine,
        slots,
        manager,
    }
}

fn base_store() -> Arc<MemoryStore> {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(1_000_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    store
}

/// Fund the account's slot directly so admission outcomes isolate snapshot
/// behavior.
fn stock_slot(fixture: &Fixture) {
    stock(fixture, ACCOUNT, LeaseId(1));
}

fn stock(fixture: &Fixture, account: AccountId, lease_id: LeaseId) {
    drop(
        fixture
            .slots
            .slot(account)
            .replace(Arc::new(LocalLease::new(
                LeaseGrant {
                    lease_id,
                    account_id: account,
                    fencing_token: FencingToken(1),
                    units: CostUnits(1_000_000),
                    expires_at: t(100_000),
                },
                CostUnits::ZERO,
            ))),
    );
}

fn admit(fixture: &Fixture) -> Result<(), DenyReason> {
    fixture
        .engine
        .begin(PRINCIPAL, PermissionBits::bit(0), t(1))
        .and_then(|context| context.admit(&[(PriceOp, 1)], DiscardedUsage::new().slot(), t(1)))
        .map(|pending| {
            pending.cancel();
        })
}

async fn settle() {
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
}

#[tokio::test(start_paused = true)]
async fn initial_load_gates_readiness_and_installs() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    let fixture = fixture(store);
    stock_slot(&fixture);

    let mut ready = fixture.manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("manager must become ready");
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn snapshot_readiness_is_false_after_shutdown_or_owner_drop() {
    for stop in 0..3 {
        let fixture = fixture(base_store());
        let mut ready = fixture.manager.ready();
        while !*ready.borrow_and_update() {
            ready.changed().await.unwrap();
        }
        match stop {
            0 => assert!(!fixture.manager.shutdown().await.task_died),
            1 => drop(fixture.manager),
            _ => drop(fixture.manager.shutdown()),
        }
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while ready.changed().await.is_ok() {}
        })
        .await
        .expect("task must release its readiness publisher");
        assert!(!*ready.borrow(), "closed readiness must retain false");
    }
}

/// Dropping the handle aborts the task: a change the source pushed but the
/// task has not applied yet is never published after the owner is gone. A task
/// merely told to stop would still choose between that push and the stop
/// signal, so the claim is repeated until losing every choice is implausible.
#[tokio::test(start_paused = true)]
async fn dropping_the_manager_publishes_nothing_afterwards() {
    for trial in 0..64 {
        let (source, pulls) = DrivenPushSource::new(SnapshotResolution::Present(publishable(
            snapshot(1, PermissionBits::bit(0)),
        )));
        let map = Arc::new(ArcSwapSnapshotMap::new());
        let manager = SnapshotManager::spawn(
            pulls,
            map.clone(),
            SlotRegistry::new(),
            Arc::new(ManualClock::new(t(0))),
            push_only_config(),
        )
        .unwrap();
        let mut ready = manager.ready();
        while !*ready.borrow_and_update() {
            ready.changed().await.unwrap();
        }
        // Ready is published inside the initial load; let the task park in its
        // loop before there is anything for it to choose between.
        tokio::task::yield_now().await;
        source.send(
            PRINCIPAL,
            SnapshotResolution::Revoked {
                generation: Generation(7),
            },
        );
        drop(manager);
        while ready.changed().await.is_ok() {}
        assert!(
            matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))),
            "trial {trial}: published after its owner was dropped"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_task_panic_withdraws_the_retained_readiness_value() {
    struct PanicClock(AtomicBool);
    impl tollgate_store::Clock for PanicClock {
        fn now(&self) -> Timestamp {
            assert!(!self.0.load(Ordering::Relaxed), "fixture clock panic");
            t(0)
        }
    }
    let clock = Arc::new(PanicClock(AtomicBool::new(false)));
    let (source, pulls) = DrivenPushSource::new(SnapshotResolution::Unknown);
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        Arc::new(ArcSwapSnapshotMap::new()),
        SlotRegistry::new(),
        clock.clone(),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_secs(60),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_secs(1),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    let mut ready = manager.ready();
    while !*ready.borrow_and_update() {
        ready.changed().await.unwrap();
    }
    clock.0.store(true, Ordering::Relaxed);
    source.send(PRINCIPAL, SnapshotResolution::Unknown);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while ready.changed().await.is_ok() {}
    })
    .await
    .expect("panicked task must release its readiness publisher");
    assert!(!*ready.borrow());
    assert!(manager.shutdown().await.task_died);
}

#[tokio::test(start_paused = true)]
async fn push_update_propagates_permission_change() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    // The refresh is ten minutes away, so only the push can carry the change.
    let fixture = spawn_with(store.clone(), push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));

    // The control plane strips the permission in generation 2.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(2, PermissionBits::NONE)))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(admit(&fixture), Err(DenyReason::MissingPermission));
    fixture.manager.shutdown().await;
}

/// A fixed set whose scheduled pulls are all far beyond the test, so a change
/// observed within it arrived by push.
fn push_only_config() -> SnapshotManagerConfig {
    SnapshotManagerConfig {
        principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
        ..discovering_config(600_000)
    }
}

/// One instance of a pull-only deployment, serving two principals of
/// [`ACCOUNT`] and one of [`OTHER_ACCOUNT`] from `clock`.
fn pulling_instance(store: &Arc<MemoryStore>, clock: &Arc<ManualClock>) -> Fixture {
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let engine = AdmissionEngine::new(Arc::clone(&map));
    let slots = SlotRegistry::new();
    let manager = SnapshotManager::spawn(
        pull_only(Arc::clone(store)),
        map,
        Arc::clone(&slots),
        clock.clone(),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL, LATER_PRINCIPAL, OTHER_PRINCIPAL]),
            ..discovering_config(20)
        },
    )
    .unwrap();
    let fixture = Fixture {
        engine,
        slots,
        manager,
    };
    stock_slot(&fixture);
    stock(&fixture, OTHER_ACCOUNT, LeaseId(2));
    fixture
}

const OTHER_ACCOUNT: AccountId = AccountId(2);
const OTHER_PRINCIPAL: Principal = Principal(9);

/// [`base_store`] plus a second account, each principal published at
/// generation 1.
fn two_account_store() -> Arc<MemoryStore> {
    let store = base_store();
    store.create_account(AccountConfig {
        account_id: OTHER_ACCOUNT,
        initial_balance: CostUnits(1_000_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    for principal in [PRINCIPAL, LATER_PRINCIPAL] {
        store
            .publish_snapshot(principal, publishable(snapshot(1, PermissionBits::bit(0))))
            .expect("snapshot fixture matches its account and credential");
    }
    let mut other = AccountSnapshot::clone(&snapshot(1, PermissionBits::bit(0)));
    other.account_id = OTHER_ACCOUNT;
    store
        .publish_snapshot(OTHER_PRINCIPAL, publishable(Arc::new(other)))
        .expect("snapshot fixture matches its account and credential");
    store
}

/// Revocation reaches every running instance through its own periodic refresh:
/// the source sends no pushes. The account's other principal and another
/// account are untouched. Coming back takes a newer generation, which the
/// instance fetches when the tombstone's own TTL elapses and not before.
#[tokio::test(start_paused = true)]
async fn revocation_reaches_instances_via_refresh() {
    let store = two_account_store();
    let clock = Arc::new(ManualClock::new(t(0)));
    let instances = [
        pulling_instance(&store, &clock),
        pulling_instance(&store, &clock),
    ];
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Ok(()));
    }

    store.remove_snapshot(PRINCIPAL);
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Err(DenyReason::UnknownPrincipal));
        assert_eq!(admit_as(instance, LATER_PRINCIPAL), Ok(()));
        assert_eq!(admit_as(instance, OTHER_PRINCIPAL), Ok(()));
    }

    // Generation 1 is older than the retained tombstone and cannot resurrect
    // the key, even once the tombstone is rechecked.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    clock.set(t(3_600));
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Err(DenyReason::UnknownPrincipal));
    }

    // A genuinely newer generation can, at the next recheck.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(2, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    for instance in &instances {
        assert_eq!(
            admit(instance),
            Err(DenyReason::UnknownPrincipal),
            "the refresh skips tombstones, so reinstatement waits for revoked_ttl"
        );
    }
    clock.set(t(7_200));
    settle().await;
    for instance in instances {
        assert_eq!(admit(&instance), Ok(()));
        instance.manager.shutdown().await;
    }
}

/// An account status change reaches every running instance through refresh
/// alone, for every principal of the account and no other account's
/// (INVARIANTS.md GL-22).
#[tokio::test(start_paused = true)]
async fn a_status_change_reaches_every_instance_through_refresh() {
    let store = two_account_store();
    let clock = Arc::new(ManualClock::new(t(0)));
    let instances = [
        pulling_instance(&store, &clock),
        pulling_instance(&store, &clock),
    ];
    settle().await;

    for (status, expected) in [
        (AccountStatus::Suspended, Err(DenyReason::AccountSuspended)),
        (AccountStatus::Active, Ok(())),
    ] {
        AdminStore::set_account_status(&*store, ACCOUNT, status)
            .await
            .unwrap();
        settle().await;
        for instance in &instances {
            for principal in [PRINCIPAL, LATER_PRINCIPAL] {
                assert_eq!(admit_as(instance, principal), expected, "{status:?}");
            }
            assert_eq!(admit_as(instance, OTHER_PRINCIPAL), Ok(()));
        }
    }
    for instance in instances {
        instance.manager.shutdown().await;
    }
}

/// The bound on a status change while one principal's pull fails: the instance
/// keeps admitting it on the snapshot it holds, reported as a refresh failure,
/// until that snapshot's `valid_until`; its sibling converges at the next
/// refresh, and so does it once the source answers (INVARIANTS.md GL-22).
#[tokio::test(start_paused = true)]
async fn a_failed_pull_keeps_the_held_snapshot_until_it_expires() {
    let store = two_account_store();
    let failing = Arc::new(AtomicBool::new(false));
    let source = {
        let failing = Arc::clone(&failing);
        pull_only(Arc::new(
            DelegatingStore::wrapping(Arc::clone(&store)).on_snapshot(move |inner, principal| {
                let fails = principal == PRINCIPAL && failing.load(Ordering::Acquire);
                async move {
                    if fails {
                        return Err(StoreError("source unreachable".into()));
                    }
                    SnapshotSource::snapshot(&*inner, principal).await
                }
            }),
        ))
    };
    let fixture = spawn_with(
        source,
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL, LATER_PRINCIPAL]),
            ..discovering_config(20)
        },
    );
    stock_slot(&fixture);
    settle().await;
    let admit_at = |principal, now| {
        fixture
            .engine
            .begin(principal, PermissionBits::bit(0), now)
            .map(drop)
    };

    failing.store(true, Ordering::Release);
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    settle().await;

    assert_eq!(
        admit_at(LATER_PRINCIPAL, t(1)),
        Err(DenyReason::AccountSuspended)
    );
    assert_eq!(admit_at(PRINCIPAL, t(99_999)), Ok(()), "still the old one");
    assert_eq!(
        admit_at(PRINCIPAL, t(100_000)),
        Err(DenyReason::SnapshotExpired),
        "and never past its validity"
    );
    let stats = fixture.manager.counters().snapshot();
    assert!(stats.refresh_failures > 0);
    assert_eq!(stats.unreadable_snapshots, 0);

    failing.store(false, Ordering::Release);
    settle().await;
    assert_eq!(admit_at(PRINCIPAL, t(1)), Err(DenyReason::AccountSuspended));
    fixture.manager.shutdown().await;
}

/// A source over `store` that, while `unreadable` is set, answers [`PRINCIPAL`]
/// as a stored backend answers a row it cannot decode: unreadable, at the
/// generation the row carries. It sends no pushes.
fn damaged_source(
    store: &Arc<MemoryStore>,
    unreadable: &Arc<AtomicBool>,
) -> Arc<PullOnly<DelegatingStore<MemoryStore>>> {
    let unreadable = Arc::clone(unreadable);
    pull_only(Arc::new(
        DelegatingStore::wrapping(Arc::clone(store)).on_snapshot(move |inner, principal| {
            let damaged = principal == PRINCIPAL && unreadable.load(Ordering::Acquire);
            async move {
                let stored = SnapshotSource::snapshot(&*inner, principal).await?;
                Ok(match stored {
                    SnapshotResolution::Present(snapshot) if damaged => {
                        SnapshotResolution::Unreadable {
                            generation: snapshot.generation,
                        }
                    }
                    other => other,
                })
            }
        }),
    ))
}

/// A status change that restamps a row no instance can read still reaches every
/// instance: each withdraws that principal at its next refresh, an elastic one
/// included, while its sibling converges and another account is untouched. A
/// valid publication above the row's generation restores service when the
/// withdrawal's `unknown_ttl` elapses (INVARIANTS.md GL-22).
#[tokio::test(start_paused = true)]
async fn an_unreadable_principal_is_withdrawn_from_every_instance_until_repaired() {
    let store = two_account_store();
    // Elastic, the one mode that admits past a funding refusal: a withdrawal is
    // not one.
    let mut elastic = AccountSnapshot::clone(&snapshot(2, PermissionBits::bit(0)));
    elastic.enforcement_mode = EnforcementMode::Elastic {
        overage_cap: CostUnits(1_000_000),
    };
    store
        .publish_snapshot(PRINCIPAL, publishable(Arc::new(elastic)))
        .expect("snapshot fixture matches its account and credential");
    let unreadable = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(ManualClock::new(t(0)));
    let instances = [(), ()].map(|()| {
        let fixture = spawn_clocked(
            damaged_source(&store, &unreadable),
            &clock,
            SnapshotManagerConfig {
                principals: TrackedPrincipals::Fixed(vec![
                    PRINCIPAL,
                    LATER_PRINCIPAL,
                    OTHER_PRINCIPAL,
                ]),
                ..discovering_config(20)
            },
        );
        stock_slot(&fixture);
        stock(&fixture, OTHER_ACCOUNT, LeaseId(2));
        fixture
    });
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Ok(()));
    }

    unreadable.store(true, Ordering::Release);
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Err(DenyReason::UnknownPrincipal));
        assert_eq!(
            admit_as(instance, LATER_PRINCIPAL),
            Err(DenyReason::AccountSuspended)
        );
        assert_eq!(admit_as(instance, OTHER_PRINCIPAL), Ok(()));
        assert!(
            *instance.manager.ready().borrow(),
            "one unreadable row withdraws its principal, not the instance"
        );
        let stats = instance.manager.counters().snapshot();
        assert!(stats.unreadable_snapshots > 0);
        assert_eq!((stats.refresh_failures, stats.refused_updates), (0, 0));
    }

    // Repair: the suspension replaced the row at generation 3, so 4 clears it.
    let mut repaired = AccountSnapshot::clone(&snapshot(4, PermissionBits::bit(0)));
    repaired.status = AccountStatus::Suspended;
    store
        .publish_snapshot(PRINCIPAL, publishable(Arc::new(repaired)))
        .expect("the repair carries the ledger's status");
    unreadable.store(false, Ordering::Release);
    settle().await;
    for instance in &instances {
        assert_eq!(
            admit(instance),
            Err(DenyReason::UnknownPrincipal),
            "the sweep skips a withdrawn principal until its TTL"
        );
    }
    clock.set(t(30));
    settle().await;
    for instance in &instances {
        assert_eq!(admit(instance), Err(DenyReason::AccountSuspended));
    }
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    settle().await;
    for instance in instances {
        assert_eq!(admit(&instance), Ok(()));
        instance.manager.shutdown().await;
    }
}

fn present(generation: u64) -> SnapshotResolution {
    SnapshotResolution::Present(publishable(snapshot(generation, PermissionBits::bit(0))))
}

fn unreadable(generation: u64) -> SnapshotResolution {
    SnapshotResolution::Unreadable {
        generation: Generation(generation),
    }
}

/// A pushed unreadable answer withdraws at once and is ordered by its
/// generation: older snapshots stay refused, the same generation is accepted
/// once it reads, an older answer withdraws nothing, and a tombstone is never
/// weakened by one (INVARIANTS.md GL-15, GL-22).
#[tokio::test(start_paused = true)]
async fn a_pushed_unreadable_answer_orders_snapshots_without_being_dead() {
    let (source, pulls) = DrivenPushSource::new(present(5));
    let clock = Arc::new(ManualClock::new(t(0)));
    let fixture = spawn_clocked(pulls, &clock, push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    let refused = || fixture.manager.counters().snapshot().refused_updates;
    let push = async |resolution| {
        source.send(PRINCIPAL, resolution);
        settle().await;
    };

    push(unreadable(4)).await;
    assert_eq!(admit(&fixture), Ok(()), "an older answer withdraws nothing");
    assert_eq!(refused(), 1);

    push(unreadable(6)).await;
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));
    push(present(5)).await;
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));
    assert_eq!(refused(), 2, "the pre-change snapshot stays dead");

    // The same generation, once this reader can decode it.
    push(present(6)).await;
    assert_eq!(admit(&fixture), Ok(()));
    push(unreadable(6)).await;
    assert_eq!(
        admit(&fixture),
        Err(DenyReason::UnknownPrincipal),
        "the generation being served withdraws too"
    );

    push(SnapshotResolution::Revoked {
        generation: Generation(7),
    })
    .await;
    push(unreadable(7)).await;
    assert_eq!(refused(), 3);
    push(present(7)).await;
    assert_eq!(
        refused(),
        4,
        "the tombstone still refuses its own generation"
    );
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));
    assert_eq!(
        fixture.manager.counters().snapshot().unreadable_snapshots,
        4
    );
    fixture.manager.shutdown().await;
}

/// A pushed withdrawal is rechecked on `unknown_ttl`, not the tombstone's.
#[tokio::test(start_paused = true)]
async fn a_pushed_withdrawal_is_rechecked_after_the_unknown_ttl() {
    let (source, pulls) = DrivenPushSource::new(present(1));
    let clock = Arc::new(ManualClock::new(t(0)));
    let fixture = spawn_clocked(pulls, &clock, push_only_config());
    stock_slot(&fixture);
    settle().await;
    source.set_pull(present(2));
    source.send(PRINCIPAL, unreadable(2));
    settle().await;
    clock.set(t(29));
    // Any push wakes the loop; this one changes nothing.
    source.send(PRINCIPAL, unreadable(1));
    settle().await;
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));
    clock.set(t(30));
    source.send(PRINCIPAL, unreadable(1));
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// A pulled unreadable answer older than the snapshot held, as a lagging
/// replica gives, withdraws nothing.
#[tokio::test(start_paused = true)]
async fn an_older_pulled_unreadable_answer_withdraws_nothing() {
    let (source, pulls) = DrivenPushSource::new(present(5));
    let fixture = spawn_with(pulls, discovering_config(20));
    stock_slot(&fixture);
    settle().await;
    source.set_pull(unreadable(4));
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    let stats = fixture.manager.counters().snapshot();
    assert!(stats.unreadable_snapshots > 0);
    assert!(stats.refused_updates > 0);
    fixture.manager.shutdown().await;
}

/// One row unreadable from the start does not hold the instance in its initial
/// load: readiness arrives and the other principals keep converging.
#[tokio::test(start_paused = true)]
async fn a_row_unreadable_from_the_start_does_not_hold_the_initial_load() {
    let store = two_account_store();
    let damaged = Arc::new(AtomicBool::new(true));
    let fixture = spawn_with(
        damaged_source(&store, &damaged),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL, LATER_PRINCIPAL]),
            ..discovering_config(20)
        },
    );
    stock_slot(&fixture);
    settle().await;
    assert!(*fixture.manager.ready().borrow());
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));
    assert_eq!(admit_as(&fixture, LATER_PRINCIPAL), Ok(()));

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    settle().await;
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::AccountSuspended)
    );
    fixture.manager.shutdown().await;
}

/// A source that is down at startup is retried on `retry_backoff`, not left to
/// the refresh interval, and the instance becomes ready once it answers.
#[tokio::test(start_paused = true)]
async fn a_failed_initial_load_is_retried_until_the_source_answers() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Failing);
    let fixture = spawn_with(pulls.clone(), push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert!(!*fixture.manager.ready().borrow());
    assert!(source.calls.load(Ordering::Acquire) > 2, "still retrying");

    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    settle().await;
    assert!(*fixture.manager.ready().borrow());
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// A lagged push stream has lost messages for good, so the manager refetches
/// every tracked principal, tombstones included. Nothing else could repair this
/// here: the refresh and the tombstone's recheck are both far off.
#[tokio::test(start_paused = true)]
async fn a_lagged_push_stream_refetches_every_tracked_principal() {
    let (source, pulls) = DrivenPushSource::new(SnapshotResolution::Revoked {
        generation: Generation(9),
    });
    let fixture = spawn_with(pulls.clone(), push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));

    let reinstated = SnapshotResolution::Present(publishable(snapshot(10, PermissionBits::bit(0))));
    source.set_pull(reinstated.clone());
    // Sent without yielding, so the manager cannot drain: the eight-slot
    // channel overflows and drops the oldest, which names the principal. The
    // rest name a principal this instance does not serve.
    source.send(PRINCIPAL, reinstated);
    for _ in 0..8 {
        source.send(LATER_PRINCIPAL, SnapshotResolution::Unknown);
    }
    settle().await;

    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn unknown_principal_resolves_once_published() {
    // Nothing published yet: initial load negative-caches, readiness still
    // arrives (the principal is *resolved* — as unknown).
    let store = base_store();
    let fixture = spawn_with(store.clone(), push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit(&fixture), Err(DenyReason::UnknownPrincipal));

    // The push carries a later publication. Without one the recheck is the
    // negative TTL's: `negative_ttl_retry_is_backed_off_and_recovers_without_push`.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

#[derive(Clone)]
enum MutableMode {
    Unknown,
    Revoked,
    Present(Arc<AccountSnapshot>),
    Failing,
}

/// A scripted source with its push stream closed: [`PullOnly`] owns that, so
/// no hook on the double can open it.
type PulledSource = PullOnly<DelegatingStore<RejectingStore>>;

/// The shape most fixtures here have: no catalogue. Wrap it in [`pull_only`].
///
/// The answer is *stated*. `principals` has a default body -- the `Ok(None)`
/// sentinel -- and these doubles used to get it by omission, which is the same
/// silence that made wrappers elsewhere lie about a catalogue they did have
/// (GL-83). Saying it is the difference between the two.
fn bare_source(reason: &'static str) -> DelegatingStore<RejectingStore> {
    rejecting(reason).on_principals(|_| async { Ok(None) })
}

/// A source whose answer the test rewrites between passes.
struct MutableNoPushSource {
    mode: Mutex<MutableMode>,
    calls: AtomicUsize,
}

impl MutableNoPushSource {
    /// The handle and the source to hand [`SnapshotManager::spawn`].
    fn new() -> (Arc<Self>, Arc<PulledSource>) {
        let source = Arc::new(Self {
            mode: Mutex::new(MutableMode::Unknown),
            calls: AtomicUsize::new(0),
        });
        let pulls = Arc::clone(&source);
        (
            source,
            pull_only(Arc::new(
                bare_source("a mutable fixture answers snapshots and nothing else").on_snapshot(
                    move |_, _principal| {
                        let source = Arc::clone(&pulls);
                        async move {
                            source.calls.fetch_add(1, Ordering::AcqRel);
                            match source.mode.lock().expect("source mode poisoned").clone() {
                                MutableMode::Unknown => Ok(SnapshotResolution::Unknown),
                                MutableMode::Revoked => Ok(SnapshotResolution::Revoked {
                                    generation: Generation(9),
                                }),
                                MutableMode::Present(snapshot) => {
                                    Ok(SnapshotResolution::Present(publishable(snapshot)))
                                }
                                MutableMode::Failing => {
                                    Err(StoreError("injected targeted-refetch outage".into()))
                                }
                            }
                        }
                    },
                ),
            )),
        )
    }

    fn set(&self, mode: MutableMode) {
        *self.mode.lock().expect("source mode poisoned") = mode;
    }
}

#[tokio::test]
async fn negative_ttl_retry_is_backed_off_and_recovers_without_push() {
    let (source, pulls) = MutableNoPushSource::new();
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_secs(60),
            unknown_ttl: SignedDuration::from_millis(40),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(80),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("initial unknown must resolve");

    source.set(MutableMode::Failing);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while source.calls.load(Ordering::Acquire) < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("negative TTL must trigger the first targeted refetch");
    let calls_after_failure = source.calls.load(Ordering::Acquire);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(
        source.calls.load(Ordering::Acquire),
        calls_after_failure,
        "a source error must not cause a zero-delay retry loop"
    );

    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("backed-off targeted refetch must recover");

    manager.shutdown().await;
}

/// A source with live pushes whose pulls can be switched to failing.
struct ToggleSource {
    fail: AtomicBool,
    push: tokio::sync::broadcast::Sender<SnapshotPush>,
}

impl ToggleSource {
    fn new(snapshot: Arc<AccountSnapshot>) -> (Arc<Self>, Arc<DelegatingStore<RejectingStore>>) {
        let (push, _) = tokio::sync::broadcast::channel(4);
        let source = Arc::new(Self {
            fail: AtomicBool::new(false),
            push,
        });
        let (pulls, subs) = (Arc::clone(&source), Arc::clone(&source));
        (
            source,
            Arc::new(
                rejecting("a toggle fixture answers snapshots and nothing else")
                    .on_snapshot(move |_, _principal| {
                        let (source, snapshot) = (Arc::clone(&pulls), Arc::clone(&snapshot));
                        async move {
                            if source.fail.load(Ordering::Acquire) {
                                Err(StoreError("injected snapshot outage".into()))
                            } else {
                                Ok(SnapshotResolution::Present(publishable(snapshot)))
                            }
                        }
                    })
                    .on_subscribe(move |_| subs.push.subscribe())
                    .on_principals(|_| async { Ok(None) }),
            ),
        )
    }
}

/// Readiness falls when a resolution lapses, not at the next scheduled pull:
/// the manager wakes at the deadline itself. The refresh interval here is far
/// beyond the test, so no tick can explain the transition (INVARIANTS.md GL-10).
#[tokio::test(start_paused = true)]
async fn readiness_falls_at_expiry_between_refreshes() {
    let store = two_account_store();
    let clock = Arc::new(ManualClock::new(t(0)));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pull_only(store),
        map,
        SlotRegistry::new(),
        clock.clone(),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            ..discovering_config(1_000_000_000)
        },
    )
    .unwrap();
    let ready = manager.ready();
    settle().await;
    assert!(*ready.borrow());

    // The fixture's snapshots are valid until second 100,000.
    clock.set(t(100_000));
    tokio::time::sleep(std::time::Duration::from_secs(100_001)).await;
    assert!(!*ready.borrow());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn readiness_falls_when_snapshot_expires_during_outage() {
    let (source, pulls) = ToggleSource::new(snapshot(1, PermissionBits::bit(0)));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let slots = SlotRegistry::new();
    let clock = Arc::new(ManualClock::new(t(0)));
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map,
        slots,
        Arc::clone(&clock) as _,
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 2,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    let ready = manager.ready();
    settle().await;
    assert!(*ready.borrow());

    source.fail.store(true, Ordering::Release);
    clock.set(t(100_000));
    settle().await;
    assert!(!*ready.borrow());
    manager.shutdown().await;
}

/// Issue GL-4: `ready` answers one bit, which is the right shape for a probe
/// and the wrong shape for diagnosis — it cannot say whether one principal is
/// unresolved or a thousand, nor whether the source has been failing all
/// morning. The counters are what distinguish those, and `unresolved` is
/// computed from the same pass that decides readiness, so the two agree by
/// construction rather than by luck.
#[tokio::test(start_paused = true)]
async fn snapshot_counters_track_failures_and_the_unresolved_gauge() {
    let (source, pulls) = ToggleSource::new(snapshot(1, PermissionBits::bit(0)));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let slots = SlotRegistry::new();
    let clock = Arc::new(ManualClock::new(t(0)));
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map,
        slots,
        Arc::clone(&clock) as _,
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 2,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    let counters = manager.counters();
    let ready = manager.ready();
    settle().await;

    let healthy = counters.snapshot();
    assert!(healthy.refresh_attempts > 0, "the loop is fetching");
    assert_eq!(healthy.refresh_failures, 0);
    assert_eq!(
        healthy.unresolved,
        0,
        "resolved, and readiness agrees: {}",
        *ready.borrow()
    );
    assert!(*ready.borrow());

    // The source goes down and the resolution lapses. Readiness falls, and
    // the gauge says how much of the tracked set is affected — the thing a
    // boolean cannot report.
    source.fail.store(true, Ordering::Release);
    clock.set(t(100_000));
    settle().await;

    let outage = counters.snapshot();
    assert!(!*ready.borrow());
    assert_eq!(outage.unresolved, 1, "one tracked principal, unresolved");
    assert!(
        outage.refresh_failures > 0,
        "a failing source is distinguishable from an idle one"
    );
    assert!(outage.refresh_attempts > healthy.refresh_attempts);

    manager.shutdown().await;
}

/// Answers the first pull, then never answers again.
fn first_then_hangs_source(
    snapshot: Arc<AccountSnapshot>,
    push: tokio::sync::broadcast::Sender<SnapshotPush>,
) -> Arc<DelegatingStore<RejectingStore>> {
    let calls = Arc::new(AtomicUsize::new(0));
    Arc::new(
        rejecting("a first-then-hangs fixture answers snapshots and nothing else")
            .on_snapshot(move |_, _principal| {
                let (calls, snapshot) = (Arc::clone(&calls), Arc::clone(&snapshot));
                async move {
                    if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                        Ok(SnapshotResolution::Present(publishable(snapshot)))
                    } else {
                        std::future::pending().await
                    }
                }
            })
            .on_subscribe(move |_| push.subscribe())
            .on_principals(|_| async { Ok(None) }),
    )
}

#[tokio::test]
async fn readiness_falls_if_refresh_hangs_across_snapshot_expiry() {
    let mut expiring = (*snapshot(1, PermissionBits::bit(0))).clone();
    expiring.valid_until = Timestamp::now()
        .checked_add(SignedDuration::from_millis(500))
        .unwrap();
    let (push, _) = tokio::sync::broadcast::channel(4);
    let source = first_then_hangs_source(Arc::new(expiring), push);
    let manager = SnapshotManager::spawn(
        source,
        Arc::new(ArcSwapSnapshotMap::new()),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(5),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("initial snapshot must make the manager ready");

    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert!(!*ready.borrow());
    tokio::time::timeout(std::time::Duration::from_millis(100), manager.shutdown())
        .await
        .expect("shutdown must cancel the hung refresh");
}

/// A pull that never returns.
fn hanging_source(
    push: tokio::sync::broadcast::Sender<SnapshotPush>,
) -> Arc<DelegatingStore<RejectingStore>> {
    Arc::new(
        rejecting("a hanging fixture answers snapshots and nothing else")
            .on_snapshot(|_, _principal| async { std::future::pending().await })
            .on_subscribe(move |_| push.subscribe())
            .on_principals(|_| async { Ok(None) }),
    )
}

#[tokio::test]
async fn shutdown_cancels_in_flight_snapshot_fetches() {
    let (push, _) = tokio::sync::broadcast::channel(4);
    let manager = SnapshotManager::spawn(
        hanging_source(push),
        Arc::new(ArcSwapSnapshotMap::new()),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed((0..64).map(Principal).collect()),
            refresh_interval: std::time::Duration::from_secs(1),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    tokio::task::yield_now().await;
    let report = tokio::time::timeout(std::time::Duration::from_millis(100), manager.shutdown())
        .await
        .expect("shutdown must cancel outstanding source futures");
    assert!(
        !report.task_died,
        "cancelling a hung fetch is a clean stop, not a death"
    );
}

/// A source that panics kills only its own fetch task: the manager keeps
/// sweeping and still reports a clean stop. The panic is not swallowed — it
/// surfaces as an event (issue GL-36) — but it must not be mistaken for the
/// manager itself dying, which is what `task_died` is for.
#[tokio::test]
async fn a_panicking_fetch_does_not_kill_the_manager() {
    let (push, _keep) = tokio::sync::broadcast::channel(4);
    let manager = SnapshotManager::spawn(
        Arc::new(
            rejecting("a panicking fixture answers snapshots and nothing else")
                .on_snapshot(|_, _principal| async { panic!("source exploded") })
                .on_subscribe(move |_| push.subscribe())
                .on_principals(|_| async { Ok(None) }),
        ),
        Arc::new(ArcSwapSnapshotMap::new()),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(10),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let report = manager.shutdown().await;
    assert!(
        !report.task_died,
        "the sweep survives a fetch that panicked; only the fetch died"
    );
}

/// INVARIANTS.md GL-16: no config field is silently repaired.
#[test]
fn a_zero_fetch_timeout_is_rejected() {
    let config = SnapshotManagerConfig {
        principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
        refresh_interval: std::time::Duration::from_millis(20),
        unknown_ttl: SignedDuration::from_secs(30),
        revoked_ttl: SignedDuration::from_secs(3_600),
        retry_backoff: std::time::Duration::from_millis(5),
        max_concurrent_fetches: 4,
        fetch_timeout: std::time::Duration::ZERO,
        enumeration_timeout: std::time::Duration::from_secs(30),
    };
    assert_eq!(
        config.validate().unwrap_err().to_string(),
        "fetch_timeout must be positive"
    );
}

#[test]
fn invalid_snapshot_manager_intervals_are_rejected() {
    let config = SnapshotManagerConfig {
        principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
        refresh_interval: std::time::Duration::ZERO,
        unknown_ttl: SignedDuration::from_secs(30),
        revoked_ttl: SignedDuration::from_secs(3_600),
        retry_backoff: std::time::Duration::from_millis(5),
        max_concurrent_fetches: 4,
        fetch_timeout: std::time::Duration::from_secs(5),
        enumeration_timeout: std::time::Duration::from_secs(30),
    };
    assert!(config.validate().is_err());
}

/// INVARIANTS.md GL-16: a TTL or backoff that would make a negative answer
/// lapse at once, or retry without pause, is refused by name, as is a starting
/// set that names a principal twice.
#[test]
fn each_unusable_snapshot_setting_is_rejected_by_name() {
    type Break = fn(&mut SnapshotManagerConfig);
    let cases: [(Break, &str); 5] = [
        (
            |c| c.unknown_ttl = SignedDuration::ZERO,
            "unknown_ttl must be positive",
        ),
        (
            |c| c.revoked_ttl = SignedDuration::ZERO,
            "revoked_ttl must be positive",
        ),
        (
            |c| c.revoked_ttl = SignedDuration::from_nanos(-1),
            "revoked_ttl must be positive",
        ),
        (
            |c| c.retry_backoff = std::time::Duration::ZERO,
            "retry_backoff must be positive",
        ),
        (
            |c| c.principals = TrackedPrincipals::Fixed(vec![PRINCIPAL, PRINCIPAL]),
            "principals must not contain duplicates",
        ),
    ];
    assert_eq!(push_only_config().validate(), Ok(()));
    for (break_it, rule) in cases {
        let mut config = push_only_config();
        break_it(&mut config);
        assert_eq!(config.validate().unwrap_err().to_string(), rule);
    }
}

#[tokio::test]
async fn mismatched_local_sharding_is_rejected_before_tasks_start() {
    let sharding = LocalSharding::new(NonZeroUsize::new(8).unwrap());
    let result = SnapshotManager::spawn(
        base_store(),
        Arc::new(ArcSwapSnapshotMap::with_sharding(sharding)),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    );
    let error = match result {
        Ok(_) => panic!("mismatched sharding must not start"),
        Err(error) => error,
    };
    assert_eq!(
        error.0,
        "snapshot map and lease slots must use the same local sharding"
    );
}

// ---- dynamic principal discovery (GL-48) ------------------------------------

const LATER_PRINCIPAL: Principal = Principal(8);

/// A discovering fixture, seeded with nothing: the set comes from the source.
fn discovering_fixture(store: Arc<MemoryStore>) -> Fixture {
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let engine = AdmissionEngine::new(Arc::clone(&map));
    let slots = SlotRegistry::new();
    let manager = SnapshotManager::spawn(
        store.clone(),
        map,
        Arc::clone(&slots),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::All { seed: Vec::new() },
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    Fixture {
        engine,
        slots,
        manager,
    }
}

fn admit_as(fixture: &Fixture, principal: Principal) -> Result<(), DenyReason> {
    fixture
        .engine
        .begin(principal, PermissionBits::bit(0), t(1))
        .and_then(|context| context.admit(&[(PriceOp, 1)], DiscardedUsage::new().slot(), t(1)))
        .map(|pending| {
            pending.cancel();
        })
}

/// The point of GL-48: a principal published *after* the instance started is
/// served without a restart. Before this, the tracked set was fixed at
/// construction and a newly provisioned customer was denied until a redeploy.
#[tokio::test(start_paused = true)]
async fn a_principal_published_after_start_is_discovered_and_served() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    // No pushes: only the periodic enumeration can reveal the new principal.
    let fixture = spawn_with(pull_only(Arc::clone(&store)), discovering_config(20));
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit_as(&fixture, PRINCIPAL), Ok(()));
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "not published yet, so denied fail-closed"
    );

    store
        .publish_snapshot(
            LATER_PRINCIPAL,
            publishable(snapshot(1, PermissionBits::bit(0))),
        )
        .expect("snapshot fixture matches its account and credential");
    settle().await;

    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Ok(()),
        "a principal this instance was never configured with must now be served"
    );
    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Ok(()),
        "and the original still is"
    );
}

/// Discovery is opt-in: a `Fixed` instance must not pick the new principal up,
/// so upgrading changes no existing deployment's behaviour.
#[tokio::test(start_paused = true)]
async fn a_fixed_instance_ignores_principals_it_was_not_configured_with() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    let fixture = fixture(store.clone());
    stock_slot(&fixture);
    settle().await;

    store
        .publish_snapshot(
            LATER_PRINCIPAL,
            publishable(snapshot(1, PermissionBits::bit(0))),
        )
        .expect("snapshot fixture matches its account and credential");
    settle().await;

    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "Fixed means fixed: this instance serves its configured slice only"
    );
    assert_eq!(admit_as(&fixture, PRINCIPAL), Ok(()));
}

/// Revocation and removal-from-the-catalogue are different things, and
/// conflating them is how a revoked principal gets resurrected
/// (INVARIANTS.md GL-15).
///
/// `remove_snapshot` leaves a tombstone, so the principal stays *enumerated*
/// and therefore stays tracked. It is denied because its resolution is
/// negative, not because it was forgotten — and the generation watermark it
/// keeps is what makes a replayed older snapshot a no-op.
#[tokio::test(start_paused = true)]
async fn a_revoked_principal_stays_tracked_and_cannot_be_resurrected() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(5, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    let fixture = discovering_fixture(store.clone());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit_as(&fixture, PRINCIPAL), Ok(()));

    store.remove_snapshot(PRINCIPAL);
    settle().await;
    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "revocation reaches a running instance"
    );

    // A delayed publish at an older generation must not bring it back.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(4, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "the tombstone's watermark outranks the replay"
    );

    // Nor at the tombstone's *own* generation. This is the case GL-53 must not
    // loosen: an absence lets its generation back because nothing declared it
    // dead, but a revocation declared exactly this one dead. Nothing pinned
    // equality here before — every recovery test stepped strictly over the
    // watermark — so the accept side had never been exercised at it.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(5, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "a replay at the tombstone's own generation stays dead"
    );

    // A genuinely newer one does.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(6, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(admit_as(&fixture, PRINCIPAL), Ok(()));
}

/// A source that enumerates two principals but can only answer for one.
///
/// A *revoked* principal is not unresolvable — it resolves negatively, and a
/// negative resolution counts as resolved. The only thing that genuinely
/// leaves a principal unresolved is a fetch that errors, so that is what this
/// injects.
/// Answers for one principal and permanently refuses the other, while
/// enumerating both.
fn one_unanswerable_source(good: Arc<AccountSnapshot>) -> Arc<PulledSource> {
    pull_only(Arc::new(
        rejecting("an unanswerable fixture answers snapshots and enumeration")
            .on_snapshot(move |_, principal| {
                let good = Arc::clone(&good);
                async move {
                    if principal == PRINCIPAL {
                        Ok(SnapshotResolution::Present(publishable(good)))
                    } else {
                        Err(StoreError("injected permanent fetch failure".into()))
                    }
                }
            })
            .on_principals(|_| async { Ok(Some(vec![PRINCIPAL, LATER_PRINCIPAL])) }),
    ))
}

/// Readiness under `All` means "I can serve someone", not "I can serve
/// everyone": one principal the source cannot answer for must not hold an
/// otherwise healthy instance out of rotation (INVARIANTS.md GL-10). Under
/// `Fixed` the strict all-resolved reading is kept, and this same source
/// leaves that instance unready — the two readings are asserted against one
/// fixture so the difference is the rule, not the setup.
#[tokio::test(start_paused = true)]
async fn one_unanswerable_principal_unreadies_only_a_fixed_instance() {
    fn spawn(mode: TrackedPrincipals) -> Fixture {
        let source = one_unanswerable_source(snapshot(1, PermissionBits::bit(0)));
        let map = Arc::new(ArcSwapSnapshotMap::new());
        let engine = AdmissionEngine::new(Arc::clone(&map));
        let slots = SlotRegistry::new();
        let manager = SnapshotManager::spawn(
            source,
            map,
            Arc::clone(&slots),
            Arc::new(ManualClock::new(t(0))),
            SnapshotManagerConfig {
                principals: mode,
                refresh_interval: std::time::Duration::from_millis(20),
                unknown_ttl: SignedDuration::from_secs(30),
                revoked_ttl: SignedDuration::from_secs(3_600),
                retry_backoff: std::time::Duration::from_millis(5),
                max_concurrent_fetches: 4,
                fetch_timeout: std::time::Duration::from_secs(5),
                enumeration_timeout: std::time::Duration::from_secs(30),
            },
        )
        .unwrap();
        Fixture {
            engine,
            slots,
            manager,
        }
    }

    let discovering = spawn(TrackedPrincipals::All { seed: Vec::new() });
    stock_slot(&discovering);
    settle().await;
    assert!(
        *discovering.manager.ready().borrow(),
        "one of two principals is serviceable, so the instance belongs in rotation"
    );
    assert_eq!(admit_as(&discovering, PRINCIPAL), Ok(()));
    assert_eq!(
        admit_as(&discovering, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "and the unanswerable one is still denied, fail-closed"
    );

    let fixed = spawn(TrackedPrincipals::Fixed(vec![PRINCIPAL, LATER_PRINCIPAL]));
    stock_slot(&fixed);
    settle().await;
    assert!(
        !*fixed.manager.ready().borrow(),
        "a configured slice is small and hand-picked, so an unanswerable \
         member is a real gap and readiness still says so"
    );
}

/// A source with no catalogue at all: it answers snapshots and takes the
/// trait's default `principals`. Not a `DelegatingStore`, which states every
/// answer itself and so would never reach that default.
struct NoCatalogue(Arc<AccountSnapshot>);

#[async_trait::async_trait]
impl SnapshotSource for NoCatalogue {
    async fn snapshot(&self, _principal: Principal) -> Result<SnapshotResolution, StoreError> {
        Ok(SnapshotResolution::Present(publishable(Arc::clone(
            &self.0,
        ))))
    }

    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<SnapshotPush> {
        // Closed: the sender is dropped here.
        tokio::sync::broadcast::channel(1).1
    }
}

/// A source that enumerates but always fails to.
fn failing_catalogue_source(
    snapshot: Arc<AccountSnapshot>,
    failures: &Arc<AtomicUsize>,
) -> Arc<PulledSource> {
    let failures = Arc::clone(failures);
    pull_only(Arc::new(
        rejecting("a failing-catalogue fixture answers snapshots and enumeration")
            .on_snapshot(move |_, _principal| {
                let snapshot = Arc::clone(&snapshot);
                async move { Ok(SnapshotResolution::Present(publishable(snapshot))) }
            })
            .on_principals(move |_| {
                let failures = Arc::clone(&failures);
                async move {
                    failures.fetch_add(1, Ordering::AcqRel);
                    Err(StoreError("injected catalogue outage".into()))
                }
            }),
    ))
}

/// A source that answers snapshots but never answers enumeration.
fn hanging_catalogue_source(snapshot: Arc<AccountSnapshot>) -> Arc<PulledSource> {
    pull_only(Arc::new(
        rejecting("a hanging-catalogue fixture answers snapshots and enumeration")
            .on_snapshot(move |_, _principal| {
                let snapshot = Arc::clone(&snapshot);
                async move { Ok(SnapshotResolution::Present(publishable(snapshot))) }
            })
            .on_principals(|_| async { std::future::pending().await }),
    ))
}

/// A source whose enumeration hangs until released, and which answers
/// snapshots normally throughout.
fn hangs_on_enumeration_source(
    snapshot: Arc<AccountSnapshot>,
    release: &Arc<tokio::sync::Notify>,
    enumerations: &Arc<AtomicUsize>,
) -> Arc<PulledSource> {
    let (release, enumerations) = (Arc::clone(release), Arc::clone(enumerations));
    pull_only(Arc::new(
        rejecting("an enumeration-hang fixture answers snapshots and enumeration")
            .on_snapshot(move |_, _principal| {
                let snapshot = Arc::clone(&snapshot);
                async move { Ok(SnapshotResolution::Present(publishable(snapshot))) }
            })
            .on_principals(move |_| {
                let (release, enumerations) = (Arc::clone(&release), Arc::clone(&enumerations));
                async move {
                    enumerations.fetch_add(1, Ordering::AcqRel);
                    release.notified().await;
                    Ok(Some(vec![PRINCIPAL]))
                }
            }),
    ))
}

/// Issue GL-59: an enumeration that never answers is abandoned at
/// `enumeration_timeout`, so the loop keeps sweeping.
///
/// GL-78 raced this call against the shutdown watch, which stopped a wedged
/// enumeration holding shutdown open — but nothing else escaped it. During
/// ordinary operation the loop stayed parked in `discover`, stopped sweeping,
/// and never recovered. That is the shape GL-103 fixed for fetches, on the one
/// source call it did not cover.
///
/// The counter is the evidence the loop kept running: a manager parked inside
/// one enumeration never starts a second.
#[tokio::test(start_paused = true)]
async fn a_hung_enumeration_is_abandoned_so_the_loop_keeps_sweeping() {
    let release = Arc::new(tokio::sync::Notify::new());
    let enumerations = Arc::new(AtomicUsize::new(0));
    let fixture = spawn_with(
        hangs_on_enumeration_source(snapshot(1, PermissionBits::bit(0)), &release, &enumerations),
        SnapshotManagerConfig {
            // `All` is what makes the manager enumerate at all.
            principals: TrackedPrincipals::All {
                seed: vec![PRINCIPAL],
            },
            refresh_interval: std::time::Duration::from_millis(50),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_millis(100),
        },
    );
    let counters = fixture.manager.counters();

    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let attempted = enumerations.load(Ordering::Acquire);
    assert!(
        attempted >= 2,
        "the loop must keep sweeping and re-enumerating, got {attempted} attempts"
    );
    let stats = counters.snapshot();
    assert!(
        stats.discovery_failures >= 2,
        "an abandoned enumeration is a discovery failure, so a frozen tracked \
         set is visible to a scrape; got {}",
        stats.discovery_failures
    );
    assert!(
        stats.refresh_attempts > 0,
        "the seeded principal must still be refreshed while enumeration is wedged"
    );

    release.notify_waiters();
    fixture.manager.shutdown().await;
}

/// INVARIANTS.md GL-16: no config field is silently repaired.
#[test]
fn a_zero_enumeration_timeout_is_rejected() {
    let config = SnapshotManagerConfig {
        principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
        refresh_interval: std::time::Duration::from_millis(20),
        unknown_ttl: SignedDuration::from_secs(30),
        revoked_ttl: SignedDuration::from_secs(3_600),
        retry_backoff: std::time::Duration::from_millis(5),
        max_concurrent_fetches: 4,
        fetch_timeout: std::time::Duration::from_secs(5),
        enumeration_timeout: std::time::Duration::ZERO,
    };
    assert_eq!(
        config.validate().unwrap_err().to_string(),
        "enumeration_timeout must be positive"
    );
}

/// INVARIANTS.md GL-18, issue GL-78's sibling: no snapshot-source call carries a
/// wall-clock timeout — the manager bounds them by cancellation — so every
/// loop-body await must be raced against the shutdown watch. Enumeration was
/// the one that was not, which let a source that hangs on `principals()`
/// hold shutdown open indefinitely.
#[tokio::test(start_paused = true)]
async fn a_hung_enumeration_does_not_hold_shutdown_open() {
    let fixture = spawn_with(
        hanging_catalogue_source(snapshot(1, PermissionBits::bit(0))),
        SnapshotManagerConfig {
            // `All` is what makes the manager enumerate at all.
            principals: TrackedPrincipals::All { seed: Vec::new() },
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    );
    settle().await;

    let report = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.manager.shutdown(),
    )
    .await
    .expect("a hung enumeration must not hold shutdown open");
    assert!(!report.task_died, "the task returned rather than hanging");
}

/// A source that hangs on one principal until released, and answers every
/// other principal normally.
/// Blocks on one principal and answers the rest.
fn hangs_on_one_source(
    snapshot: Arc<AccountSnapshot>,
    hung: Principal,
    release: &Arc<tokio::sync::Notify>,
    answered: &Arc<AtomicUsize>,
) -> Arc<PulledSource> {
    let (release, answered) = (Arc::clone(release), Arc::clone(answered));
    pull_only(Arc::new(
        bare_source("a one-hang fixture answers snapshots and nothing else").on_snapshot(
            move |_, principal| {
                let (snapshot, release, answered) = (
                    Arc::clone(&snapshot),
                    Arc::clone(&release),
                    Arc::clone(&answered),
                );
                async move {
                    if principal == hung {
                        release.notified().await;
                    }
                    answered.fetch_add(1, Ordering::AcqRel);
                    Ok(SnapshotResolution::Present(publishable(snapshot)))
                }
            },
        ),
    ))
}

/// Issue GL-103: a fetch that never resolves is abandoned at `fetch_timeout`,
/// so the sweep returns and the loop keeps running. Before this, one hung
/// fetch left `refresh_all_cancellable` waiting on a `JoinSet` that could
/// never empty: no tick, push, or control wakeup was processed again for the
/// life of the process, and readiness fell without ever recovering.
///
/// The recovery half is the point. `readiness_falls_if_refresh_hangs_across_snapshot_expiry`
/// already pins that readiness *falls*; both existing hung-source tests then
/// shut down, so nothing asserted the instance could come back.
#[tokio::test(start_paused = true)]
async fn a_hung_fetch_is_abandoned_so_the_sweep_keeps_running() {
    let release = Arc::new(tokio::sync::Notify::new());
    let answered = Arc::new(AtomicUsize::new(0));
    let hung = Principal(99);
    let fixture = spawn_with(
        hangs_on_one_source(
            snapshot(1, PermissionBits::bit(0)),
            hung,
            &release,
            &answered,
        ),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL, hung]),
            refresh_interval: std::time::Duration::from_millis(50),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_millis(100),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    );
    let counters = fixture.manager.counters();

    // The loop must keep sweeping while one principal never answers: the
    // attempt counter is the code's own stated signal that it has not stopped.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let during = counters.snapshot();
    assert!(
        during.refresh_timeouts >= 2,
        "the hung principal must be abandoned repeatedly, got {}",
        during.refresh_timeouts
    );
    assert!(
        during.refresh_attempts > during.refresh_timeouts,
        "the answering principal must keep being refreshed alongside it"
    );
    assert_eq!(
        during.refresh_failures, 0,
        "a timeout is not a refusal and must not be counted as one"
    );

    // Recovery: once the source answers, the instance comes back without a
    // restart — the half neither existing hung-source test covers.
    release.notify_waiters();
    let recovered = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut ready = fixture.manager.ready();
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await;
    recovered.expect("readiness must recover once the source answers");
    assert!(
        answered.load(Ordering::Acquire) > 0,
        "the recovered fetch must have been re-attempted"
    );

    fixture.manager.shutdown().await;
}

/// Answers `Unknown` once — putting the principal into a negative resolution
/// with a live refetch deadline — and hangs on every fetch after that.
/// Answers `Unknown` once, then never answers again.
fn unknown_then_hangs_source(calls: &Arc<AtomicUsize>) -> Arc<PulledSource> {
    let calls = Arc::clone(calls);
    pull_only(Arc::new(
        bare_source("an unknown-then-hangs fixture answers snapshots and nothing else")
            .on_snapshot(move |_, _principal| {
                let calls = Arc::clone(&calls);
                async move {
                    if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                        return Ok(SnapshotResolution::Unknown);
                    }
                    std::future::pending().await
                }
            }),
    ))
}

/// Issue GL-103 meets issue GL-53: an abandoned fetch must land in the failed set
/// that re-arms `next_refetch`, exactly as a refusal does.
///
/// `back_off` only moves a principal already holding a negative resolution,
/// so a hung fetch on a *never-resolved* principal cannot reach it — which is
/// why this needs its own fixture rather than an extra assertion on the
/// abandonment test. Marking the abandoned principal completed instead leaves
/// its deadline in the past, the control wakeup re-fires at zero delay, and
/// the manager refetches at source latency: the shape GL-53 measured at 410
/// fetches in 600 ms.
///
/// Real time and a real clock, like `readiness_falls_if_refresh_hangs_across_snapshot_expiry`:
/// the retry deadline is a business-clock timestamp, so a manual clock that
/// never advances would never make one due and the test would pass while
/// measuring nothing.
#[tokio::test]
async fn an_abandoned_fetch_is_throttled_like_a_refusal() {
    let calls = Arc::new(AtomicUsize::new(0));
    let manager = SnapshotManager::spawn(
        unknown_then_hangs_source(&calls),
        Arc::new(ArcSwapSnapshotMap::new()),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            // Long, so the periodic sweep is not what drives the retries:
            // a negative principal is skipped by `due_for_sweep`, and the
            // control wakeup is the path GL-53 was measured on.
            refresh_interval: std::time::Duration::from_secs(10),
            unknown_ttl: SignedDuration::from_millis(50),
            revoked_ttl: SignedDuration::from_secs(3_600),
            // Well above `fetch_timeout`, so a throttled retry and an
            // unthrottled one are an order of magnitude apart rather than
            // both being paced by the abandonment itself.
            retry_backoff: std::time::Duration::from_millis(300),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_millis(20),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();
    let counters = manager.counters();

    tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;

    let stats = counters.snapshot();
    assert!(
        stats.refresh_timeouts >= 2,
        "the hung principal must keep being retried, got {}",
        stats.refresh_timeouts
    );
    // Paced by `retry_backoff` (300ms), not by `fetch_timeout` (20ms):
    // roughly four attempts across this window rather than roughly sixty.
    assert!(
        stats.refresh_timeouts <= 12,
        "abandoned fetches are spinning rather than backing off: {} in 1.2s",
        stats.refresh_timeouts
    );

    manager.shutdown().await;
}

fn spawn_with(source: Arc<dyn SnapshotSource>, config: SnapshotManagerConfig) -> Fixture {
    spawn_clocked(source, &Arc::new(ManualClock::new(t(0))), config)
}

fn spawn_clocked(
    source: Arc<dyn SnapshotSource>,
    clock: &Arc<ManualClock>,
    config: SnapshotManagerConfig,
) -> Fixture {
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let engine = AdmissionEngine::new(Arc::clone(&map));
    let slots = SlotRegistry::new();
    let manager =
        SnapshotManager::spawn(source, map, Arc::clone(&slots), clock.clone(), config).unwrap();
    Fixture {
        engine,
        slots,
        manager,
    }
}

fn discovering_config(refresh_ms: u64) -> SnapshotManagerConfig {
    SnapshotManagerConfig {
        principals: TrackedPrincipals::All {
            seed: vec![PRINCIPAL],
        },
        refresh_interval: std::time::Duration::from_millis(refresh_ms),
        unknown_ttl: SignedDuration::from_secs(30),
        revoked_ttl: SignedDuration::from_secs(3_600),
        retry_backoff: std::time::Duration::from_millis(5),
        max_concurrent_fetches: 4,
        fetch_timeout: std::time::Duration::from_secs(5),
        enumeration_timeout: std::time::Duration::from_secs(30),
    }
}

/// "Cannot enumerate" and "the catalogue is empty" lead an instance to
/// opposite conclusions, and the trait's default must mean the first: keep
/// the configured set. Returning `Some(vec![])` instead would untrack
/// everyone and serve nobody — from a source whose only failing is that it
/// predates the seam.
#[tokio::test(start_paused = true)]
async fn a_source_that_cannot_enumerate_keeps_the_configured_set() {
    let fixture = spawn_with(
        Arc::new(NoCatalogue(snapshot(1, PermissionBits::bit(0)))),
        discovering_config(20),
    );
    stock_slot(&fixture);
    settle().await;

    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Ok(()),
        "the seed must survive a source with no catalogue"
    );
    assert!(*fixture.manager.ready().borrow());
}

/// A failing enumeration is not a silent no-op: it keeps the current set —
/// so everything already known carries on working — and says so in its own
/// counter, because that is the only place it is visible. `unresolved` cannot
/// show it: nothing became unresolved, new principals just stopped arriving.
#[tokio::test(start_paused = true)]
async fn a_failing_enumeration_is_counted_and_keeps_the_current_set() {
    let failures = Arc::new(AtomicUsize::new(0));
    let fixture = spawn_with(
        failing_catalogue_source(snapshot(1, PermissionBits::bit(0)), &failures),
        discovering_config(20),
    );
    stock_slot(&fixture);
    settle().await;

    assert!(failures.load(Ordering::Acquire) > 0, "it was attempted");
    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Ok(()),
        "the seeded principal keeps being served through the outage"
    );
    let stats = fixture.manager.counters().snapshot();
    assert!(
        stats.discovery_failures > 0,
        "a frozen tracked set must be visible somewhere: {stats:?}"
    );
    assert_eq!(
        stats.unresolved, 0,
        "and it is not visible in `unresolved`, which is why it needs its own counter"
    );
}

fn empty_seed_config() -> SnapshotManagerConfig {
    SnapshotManagerConfig {
        principals: TrackedPrincipals::All { seed: Vec::new() },
        ..discovering_config(20)
    }
}

/// GH-121: until an enumeration answers, an empty tracked set means nothing is
/// known, so a failing first one leaves the instance out of rotation. The next
/// successful one restores it, including when the catalogue is truly empty.
#[tokio::test(start_paused = true)]
async fn a_discovering_instance_that_tracks_nobody_is_unready_until_an_enumeration_answers() {
    let available = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let source = {
        let (available, attempts) = (Arc::clone(&available), Arc::clone(&attempts));
        pull_only(Arc::new(
            rejecting("a recovering-catalogue fixture answers enumeration").on_principals(
                move |_| {
                    let (available, attempts) = (Arc::clone(&available), Arc::clone(&attempts));
                    async move {
                        attempts.fetch_add(1, Ordering::AcqRel);
                        if available.load(Ordering::Acquire) {
                            Ok(Some(Vec::new()))
                        } else {
                            Err(StoreError("injected catalogue outage".into()))
                        }
                    }
                },
            ),
        ))
    };
    let fixture = spawn_with(source, empty_seed_config());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert!(attempts.load(Ordering::Acquire) > 1, "it keeps trying");
    assert!(
        !*fixture.manager.ready().borrow(),
        "no enumeration has answered, so nobody can be served"
    );

    available.store(true, Ordering::Release);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        *fixture.manager.ready().borrow(),
        "an empty catalogue that was actually read is healthy"
    );
    fixture.manager.shutdown().await;
}

/// An abandoned enumeration is not an answer either.
#[tokio::test(start_paused = true)]
async fn a_hung_first_enumeration_leaves_an_empty_instance_unready() {
    let fixture = spawn_with(
        hanging_catalogue_source(snapshot(1, PermissionBits::bit(0))),
        SnapshotManagerConfig {
            enumeration_timeout: std::time::Duration::from_millis(10),
            ..empty_seed_config()
        },
    );
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert!(fixture.manager.counters().snapshot().discovery_failures > 0);
    assert!(!*fixture.manager.ready().borrow());
    fixture.manager.shutdown().await;
}

/// "Cannot enumerate" is an answer: the configured set is permanent, and an
/// empty one is what the operator asked for.
#[tokio::test(start_paused = true)]
async fn a_source_that_cannot_enumerate_leaves_an_empty_instance_ready() {
    let fixture = spawn_with(
        Arc::new(NoCatalogue(snapshot(1, PermissionBits::bit(0)))),
        empty_seed_config(),
    );
    settle().await;

    assert!(*fixture.manager.ready().borrow());
    fixture.manager.shutdown().await;
}

/// A push is discovery in its own right: the principal it names is tracked and
/// installed without waiting for the next enumeration. The refresh interval
/// here is longer than the test, so only the push can explain the result.
#[tokio::test(start_paused = true)]
async fn a_push_discovers_the_principal_it_names() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    let fixture = spawn_with(store.clone(), discovering_config(600_000));
    stock_slot(&fixture);
    settle().await;
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal)
    );

    store
        .publish_snapshot(
            LATER_PRINCIPAL,
            publishable(snapshot(1, PermissionBits::bit(0))),
        )
        .expect("snapshot fixture matches its account and credential");
    settle().await;

    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Ok(()),
        "the push carried the principal; the next refresh is ten minutes away"
    );
}

/// The other half of the readiness rule: `All` falls unready when *nothing*
/// resolves. "Serving someone" is the bar, and an instance serving nobody is
/// below it however many principals it tracks.
#[tokio::test(start_paused = true)]
async fn a_discovering_instance_with_nothing_resolvable_is_unready() {
    let fixture = spawn_with(
        pull_only(Arc::new(
            rejecting("an all-fail fixture answers snapshots and enumeration")
                .on_snapshot(|_, _principal| async {
                    Err(StoreError("injected total source outage".into()))
                })
                .on_principals(|_| async { Ok(Some(vec![PRINCIPAL, LATER_PRINCIPAL])) }),
        )),
        discovering_config(20),
    );
    stock_slot(&fixture);
    settle().await;

    assert!(
        !*fixture.manager.ready().borrow(),
        "two principals tracked and neither resolvable: this instance serves nobody"
    );
}

// ---- churned catalogues (GL-52) ---------------------------------------------

/// A source that counts fetches per principal and can be flipped between
/// serving and revoking, so a test can watch what a sweep actually asks for.
/// Counts pulls per half of a two-principal catalogue, one of which the test
/// can revoke.
struct CountingSource {
    revoked: AtomicBool,
    live_calls: AtomicUsize,
    dead_calls: AtomicUsize,
}

impl CountingSource {
    /// The handle and the source to hand [`SnapshotManager::spawn`].
    fn new() -> (Arc<Self>, Arc<PulledSource>) {
        let source = Arc::new(CountingSource {
            revoked: AtomicBool::new(false),
            live_calls: AtomicUsize::new(0),
            dead_calls: AtomicUsize::new(0),
        });
        let snapshot = snapshot(1, PermissionBits::bit(0));
        let pulls = Arc::clone(&source);
        (
            source,
            pull_only(Arc::new(
                rejecting("a counting fixture answers snapshots and enumeration")
                    .on_snapshot(move |_, principal| {
                        let (source, snapshot) = (Arc::clone(&pulls), Arc::clone(&snapshot));
                        async move {
                            if principal == LATER_PRINCIPAL {
                                // The permanently-dead half of the catalogue.
                                source.dead_calls.fetch_add(1, Ordering::AcqRel);
                                return Ok(SnapshotResolution::Revoked {
                                    generation: Generation(9),
                                });
                            }
                            source.live_calls.fetch_add(1, Ordering::AcqRel);
                            if source.revoked.load(Ordering::Acquire) {
                                Ok(SnapshotResolution::Revoked {
                                    generation: Generation(9),
                                })
                            } else {
                                Ok(SnapshotResolution::Present(publishable(snapshot)))
                            }
                        }
                    })
                    .on_principals(|_| async { Ok(Some(vec![PRINCIPAL, LATER_PRINCIPAL])) }),
            )),
        )
    }
}

fn churn_config(revoked_ttl: SignedDuration) -> SnapshotManagerConfig {
    SnapshotManagerConfig {
        principals: TrackedPrincipals::All { seed: Vec::new() },
        refresh_interval: std::time::Duration::from_millis(10),
        unknown_ttl: SignedDuration::from_millis(10),
        revoked_ttl,
        retry_backoff: std::time::Duration::from_millis(5),
        max_concurrent_fetches: 4,
        fetch_timeout: std::time::Duration::from_secs(5),
        enumeration_timeout: std::time::Duration::from_secs(30),
    }
}

/// **The one that matters.** Withdrawing a principal must still propagate
/// within `refresh_interval`, however long `revoked_ttl` is — a live principal
/// is always swept, so revocation never rides the tombstone schedule. If this
/// is wrong, GL-52 traded away the wrong direction.
#[tokio::test(start_paused = true)]
async fn revocation_still_propagates_within_the_refresh_interval() {
    let (source, pulls) = CountingSource::new();
    let fixture = spawn_with(
        Arc::clone(&pulls) as Arc<dyn SnapshotSource>,
        // A revoked TTL far longer than the test could ever wait.
        churn_config(SignedDuration::from_secs(86_400)),
    );
    stock_slot(&fixture);
    settle().await;
    assert_eq!(admit_as(&fixture, PRINCIPAL), Ok(()));

    source.revoked.store(true, Ordering::Release);
    settle().await;

    assert_eq!(
        admit_as(&fixture, PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "a live principal is swept every refresh, so withdrawing it lands there"
    );
}

/// The saving: a tombstone is fetched on its own schedule, not on every sweep
/// as well. With a revoked TTL longer than the test, the dead half of the
/// catalogue is fetched once — during the initial load — while the live half
/// keeps being refreshed.
#[tokio::test(start_paused = true)]
async fn the_sweep_does_not_refetch_tombstones() {
    let (source, pulls) = CountingSource::new();
    let fixture = spawn_with(
        Arc::clone(&pulls) as Arc<dyn SnapshotSource>,
        churn_config(SignedDuration::from_secs(86_400)),
    );
    stock_slot(&fixture);
    settle().await;

    let dead = source.dead_calls.load(Ordering::Acquire);
    let live = source.live_calls.load(Ordering::Acquire);
    assert_eq!(
        dead, 1,
        "the tombstone is resolved once and then left to its own TTL"
    );
    assert!(
        live > dead,
        "while the live principal keeps being swept: {live} live vs {dead} dead"
    );
}

/// A principal the instance has served, whose row then goes *absent*, must
/// recover on `unknown_ttl` — not sit stranded for `revoked_ttl`.
///
/// `Unknown` is not a withdrawal. A source that is restarting, failing over,
/// or serving a lagging replica reports principals it has served for years as
/// absent, and an earlier cut of GL-52 keyed the TTL on the locally remembered
/// generation, so exactly those principals inherited the hour-long
/// reinstatement TTL. With the sweep no longer covering negatives and
/// `subscribe` closed on the HTTP transport, nothing else would have repaired
/// them: the instance denies every request for an hour while readiness still
/// reports healthy, because a negative counts as resolved.
///
/// The refresh interval here is far longer than the wait, so passing requires
/// the *targeted* refetch to have fired on the short TTL.
#[tokio::test]
async fn a_live_principal_that_goes_absent_recovers_on_the_unknown_ttl() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            // Short enough to carry Present -> Unknown, long enough that it
            // cannot be what carries Unknown -> Present back.
            refresh_interval: std::time::Duration::from_millis(30),
            unknown_ttl: SignedDuration::from_millis(40),
            // An hour: if the absence took this TTL, the test would time out.
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the principal must be served before its row disappears");

    // The source loses the row without ever publishing a tombstone.
    source.set(MutableMode::Unknown);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("a sweep must observe the absence");

    // The source comes back with the *same* snapshot it always had. Nothing
    // changed while the row was missing, so nothing bumped the generation --
    // that is what a transient absence looks like, and it must be enough to
    // restore the principal (GL-53). Requiring a higher generation here would
    // mean a customer stays denied until someone happens to republish.
    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("an absent row must recover at its own generation, not only above it");

    manager.shutdown().await;
}

/// `revoked_ttl` must actually drive a refetch, so a reinstated principal
/// comes back without a restart.
///
/// The sibling tests pin the sweep *filter* under a `ManualClock` that never
/// advances, so no TTL elapses in them and `revoked_ttl` could have been wired
/// to nothing at all. This is the end-to-end half: a real clock, a tombstone,
/// and a reinstatement that only the tombstone's own schedule can deliver.
#[tokio::test]
async fn a_reinstated_principal_comes_back_on_the_revoked_ttl() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Revoked);
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            // Longer than the wait below: the sweep cannot be what recovers it,
            // and it would skip this principal anyway once it is negative.
            refresh_interval: std::time::Duration::from_secs(60),
            // Longer than the wait too, so passing pins `revoked_ttl`
            // specifically rather than whichever TTL happens to be shorter.
            unknown_ttl: SignedDuration::from_secs(60),
            revoked_ttl: SignedDuration::from_millis(40),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("the tombstone must resolve the initial load");
    assert!(
        !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))),
        "a revoked principal is not served"
    );

    // Above the tombstone's generation: reinstatement is a *higher* publish,
    // and INVARIANTS GL-15 refuses anything at or below it.
    source.set(MutableMode::Present(snapshot(10, PermissionBits::bit(0))));
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("revoked_ttl must schedule the refetch that finds the reinstatement");

    manager.shutdown().await;
}

/// A snapshot whose validity lapses at `valid_until`, for tests that care what
/// deadline the manager adopts rather than what generation it serves.
fn expiring_snapshot(generation: u64, valid_until: Timestamp) -> Arc<AccountSnapshot> {
    let mut snapshot = AccountSnapshot::clone(&snapshot(generation, PermissionBits::bit(0)));
    snapshot.valid_until = valid_until;
    Arc::new(snapshot)
}

/// A stale positive cannot drag readiness down.
///
/// It is tempting to think the manager's generation gate is redundant, since
/// the map refuses a rolled-back generation anyway and admission is therefore
/// safe either way. It is not redundant: the manager *also* records the
/// accepted snapshot's `valid_until` as its own deadline, and readiness is
/// computed from those deadlines. Accepting a stale snapshot adopts a stale
/// deadline, so an instance that is serving perfectly well from the newer
/// snapshot would withdraw itself from rotation.
///
/// Mutation testing is what surfaced this: `Resolutions::accepts_positive`
/// could be replaced with `true` and every other test stayed green, because
/// they all observe the *map*, which protects itself.
#[tokio::test]
async fn a_stale_positive_cannot_drop_readiness() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Present(snapshot(5, PermissionBits::bit(0))));
    let clock = Arc::new(ManualClock::new(t(0)));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        clock,
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_millis(10),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(5),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("the live snapshot must make the instance ready");

    // An older generation whose validity has *already* lapsed at the manual
    // clock's instant. Refusing it keeps the generation-5 deadline; accepting
    // it would adopt an expired one.
    source.set(MutableMode::Present(expiring_snapshot(4, t(0))));
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    assert!(
        *manager.ready().borrow(),
        "a refused stale snapshot must not unready an instance that is still serving"
    );
    assert!(
        matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))),
        "and the newer snapshot is still installed"
    );

    manager.shutdown().await;
}

/// GL-53 on the **push** path: a principal that goes absent and is then
/// reinstated by a push at its original generation must come back.
///
/// The sweep half is pinned by
/// `a_live_principal_that_goes_absent_recovers_on_the_unknown_ttl`. This is its
/// counterpart, and it exists because mutation probing showed the push site's
/// `visible` read could be replaced with `true` — reinstating GL-53 on the path
/// most deployments actually use — with the whole suite still green.
#[tokio::test]
async fn a_push_reinstates_an_absent_principal_at_its_own_generation() {
    let live = SnapshotResolution::Present(publishable(snapshot(5, PermissionBits::bit(0))));
    let (source, pulls) = DrivenPushSource::new(live.clone());
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            // Long: the sweep must not be what carries either transition, or
            // this would silently retest the sweep path.
            refresh_interval: std::time::Duration::from_secs(3_600),
            unknown_ttl: SignedDuration::from_secs(3_600),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_secs(3_600),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the initial load must install the principal");

    // The row disappears, announced by push rather than discovered by a sweep.
    source.send(PRINCIPAL, SnapshotResolution::Unknown);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the absence must reach the map");

    // And comes back, unchanged, at the generation it always had.
    source.set_pull(live.clone());
    source.send(PRINCIPAL, live);
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("a push must reinstate an absent principal at its own generation");

    assert_eq!(manager.counters().snapshot().refused_updates, 0);
    manager.shutdown().await;
}

/// A refused answer must stay *throttled*.
///
/// Refusing is correct when a source offers a generation this instance already
/// holds a revocation for — a lagging replica, say. What must not happen is
/// refusing at source latency: the refusal has to re-arm the retry deadline, or
/// the control wakeup re-fires at zero delay and the client hammers the store
/// for as long as the replica lags.
///
/// This exists because that is exactly what a fix for a *reporting* complaint
/// did: moving refusals out of the set that drives `back_off` made a throttled
/// retry unthrottled — 410 fetches in this window instead of 3. Nothing caught
/// it, because the suite pinned what the refusal *decided* and never how often
/// it was retried.
#[tokio::test]
async fn a_refused_answer_is_retried_with_backoff_not_at_source_latency() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Revoked);
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let manager = SnapshotManager::spawn(
        pulls.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            // Only the tombstone's own schedule may drive a refetch here.
            refresh_interval: std::time::Duration::from_secs(3_600),
            unknown_ttl: SignedDuration::from_secs(3_600),
            revoked_ttl: SignedDuration::from_millis(40),
            retry_backoff: std::time::Duration::from_millis(200),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // A lagging replica answers with the very generation the tombstone holds.
    source.set(MutableMode::Present(snapshot(9, PermissionBits::bit(0))));
    let before = source.calls.load(Ordering::Acquire);
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    let fetches = source.calls.load(Ordering::Acquire) - before;

    // 600ms / 200ms of backoff is a handful; the unthrottled loop was ~400.
    assert!(
        fetches <= 12,
        "a refused answer must be retried on the backoff, not spun: {fetches} fetches"
    );
    assert!(
        matches!(
            map.get(&PRINCIPAL),
            Some(MapEntry::NegativeUntil { .. }) | None
        ),
        "and the refusal still holds: the revoked principal is not resurrected"
    );

    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reclaimed_principals_refetch_authority_instead_of_replaying_a_push() {
    for map in [
        Arc::new(ArcSwapSnapshotMap::with_capacities(
            LocalSharding::SINGLE,
            1,
            NonZeroUsize::new(1).unwrap(),
        )) as Arc<dyn SnapshotMap>,
        Arc::new(tollgate_admission::MokaSnapshotMap::with_capacities(
            8,
            LocalSharding::SINGLE,
            NonZeroUsize::new(1).unwrap(),
        )),
    ] {
        let (source, pulls) = DrivenPushSource::new(SnapshotResolution::Revoked {
            generation: Generation(9),
        });
        let slots = SlotRegistry::new();
        let original_slot = slots.slot(ACCOUNT);
        let mut config = discovering_config(3_600_000);
        config.max_concurrent_fetches = 8;
        let manager = SnapshotManager::spawn(
            pulls.clone(),
            map.clone(),
            slots.clone(),
            Arc::new(ManualClock::new(t(0))),
            config,
        )
        .unwrap();
        settle().await;
        assert!(matches!(
            map.get(&PRINCIPAL),
            Some(MapEntry::NegativeUntil { .. })
        ));

        let later = Principal(8);
        let live = SnapshotResolution::Present(publishable(snapshot(1, PermissionBits::bit(0))));
        source.set_pull(live.clone());
        source.send(later, live);
        settle().await;
        assert!(
            map.get(&PRINCIPAL).is_none(),
            "history reclamation removes its visible tombstone"
        );
        assert!(matches!(map.get(&later), Some(MapEntry::Present(_))));
        assert_eq!(manager.counters().snapshot().unresolved, 1);
        assert_eq!(manager.counters().snapshot().history_evictions, 1);

        source.set_pull(SnapshotResolution::Revoked {
            generation: Generation(9),
        });
        // This message is still valid at the caller's time, but the source has
        // revoked it. The forgotten principal's push can only request a pull.
        source.send(
            PRINCIPAL,
            SnapshotResolution::Present(publishable(snapshot(9, PermissionBits::ALL))),
        );
        settle().await;
        assert!(matches!(
            map.get(&PRINCIPAL),
            Some(MapEntry::NegativeUntil { .. })
        ));
        assert!(map.get(&later).is_none());
        assert_eq!(map.history_stats().unwrap().retained, 1);
        assert_eq!(manager.counters().snapshot().history_evictions, 2);
        assert_eq!(manager.counters().snapshot().unresolved, 1);
        assert!(
            Arc::ptr_eq(&original_slot, &slots.slot(ACCOUNT)),
            "history eviction must preserve irreversible account spend state"
        );
        manager.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_discovered_catalogue_larger_than_history_is_refreshed_in_bounded_batches() {
    let (_source, pulls) = CountingSource::new();
    let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
        LocalSharding::SINGLE,
        1,
        NonZeroUsize::new(1).unwrap(),
    ));
    let mut config = churn_config(SignedDuration::from_secs(3_600));
    config.refresh_interval = std::time::Duration::from_secs(3_600);
    let manager = SnapshotManager::spawn(
        pulls,
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        config,
    )
    .unwrap();
    settle().await;
    assert_eq!(map.history_stats().unwrap().retained, 1);
    assert_eq!(manager.counters().snapshot().history_evictions, 1);
    assert_eq!(manager.counters().snapshot().publication_failures, 0);
    assert_eq!(manager.counters().snapshot().refresh_attempts, 2);
    assert_eq!(manager.counters().snapshot().unresolved, 1);
    assert!(*manager.ready().borrow());
    manager.shutdown().await;
}

#[tokio::test]
async fn a_fixed_set_larger_than_history_is_rejected_before_tasks_start() {
    let (_source, pulls) = DrivenPushSource::new(SnapshotResolution::Unknown);
    let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
        LocalSharding::SINGLE,
        1,
        NonZeroUsize::new(1).unwrap(),
    ));
    let mut config = discovering_config(1000);
    config.principals = TrackedPrincipals::Fixed(vec![Principal(1), Principal(2)]);
    let error = SnapshotManager::spawn(
        pulls,
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        config,
    )
    .err()
    .expect("oversized fixed set must be rejected");
    assert_eq!(
        error.0,
        "fixed principals exceed snapshot generation capacity"
    );
    assert_eq!(map.history_stats().unwrap().retained, 0);
}

#[tokio::test(start_paused = true)]
async fn same_generation_refresh_repairs_a_visible_cache_eviction() {
    for map in [
        Arc::new(ArcSwapSnapshotMap::new()) as Arc<dyn SnapshotMap>,
        Arc::new(tollgate_admission::MokaSnapshotMap::new(8)),
    ] {
        let (source, pulls) = MutableNoPushSource::new();
        source.set(MutableMode::Present(snapshot(5, PermissionBits::bit(0))));
        let mut config = discovering_config(1000);
        config.principals = TrackedPrincipals::Fixed(vec![PRINCIPAL]);
        let manager = SnapshotManager::spawn(
            pulls,
            map.clone(),
            SlotRegistry::new(),
            Arc::new(ManualClock::new(t(0))),
            config,
        )
        .unwrap();
        settle().await;
        assert!(matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))));
        map.remove(&PRINCIPAL);
        assert!(!map.contains_cached(&PRINCIPAL));
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        settle().await;
        let Some(MapEntry::Present(state)) = map.get(&PRINCIPAL) else {
            panic!("equal-generation refresh must repair a visible eviction")
        };
        assert_eq!(state.snapshot.generation, Generation(5));
        assert_eq!(manager.counters().snapshot().refused_updates, 0);
        manager.shutdown().await;
    }
}

/// Records the size of every reservation a refresh pass makes, and refuses as
/// many as a test asks.
///
/// Still hand-written after GL-83: `SnapshotMap` belongs to `tollgate-admission`,
/// so a delegating double for it is a second shared module in a second crate
/// for one call site. Its seven inherited defaults are all written over `Self`
/// methods this double does override, so nothing is bypassed. GL-120 tracks it. The pass must
/// reserve at the retention budget: reserving one principal at a time would
/// still resolve the catalogue, but it would pay a reservation, a publication
/// and a concurrency window per principal instead of per budget-sized chunk.
struct ReservationSizes {
    inner: ArcSwapSnapshotMap,
    sizes: Mutex<Vec<usize>>,
    /// Reservations still to refuse.
    refusals: AtomicUsize,
}

impl ReservationSizes {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: ArcSwapSnapshotMap::with_capacities(
                LocalSharding::SINGLE,
                capacity,
                NonZeroUsize::new(capacity).unwrap(),
            ),
            sizes: Mutex::new(Vec::new()),
            refusals: AtomicUsize::new(0),
        })
    }

    fn recorded(&self) -> Vec<usize> {
        self.sizes
            .lock()
            .expect("reservation sizes poisoned")
            .clone()
    }
}

impl SnapshotMap for ReservationSizes {
    #[allow(
        deprecated,
        reason = "`try_update` is unstable on the minimum supported Rust 1.94"
    )]
    fn prepare_refreshes(
        &self,
        principals: &[Principal],
    ) -> Result<tollgate_admission::RefreshBatch, tollgate_admission::PublicationError> {
        self.sizes
            .lock()
            .expect("reservation sizes poisoned")
            .push(principals.len());
        if self
            .refusals
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(tollgate_admission::PublicationError::IdentityExhausted);
        }
        self.inner.prepare_refreshes(principals)
    }
    fn apply_refreshed_many_at(
        &self,
        updates: Vec<tollgate_admission::Refreshed<tollgate_admission::PublishableSnapshotUpdate>>,
        now: Timestamp,
    ) -> Result<(), tollgate_admission::PublicationError> {
        self.inner.apply_refreshed_many_at(updates, now)
    }
    fn generation_capacity(&self) -> NonZeroUsize {
        self.inner.generation_capacity()
    }
    fn needs_refresh(&self, principal: Principal) -> bool {
        self.inner.needs_refresh(principal)
    }
    fn contains_cached(&self, principal: &Principal) -> bool {
        self.inner.contains_cached(principal)
    }
    fn history_stats(&self) -> Option<tollgate_admission::SnapshotHistoryStats> {
        self.inner.history_stats()
    }
    fn local_sharding(&self) -> LocalSharding {
        self.inner.local_sharding()
    }
    fn get(&self, principal: &Principal) -> Option<MapEntry> {
        self.inner.get(principal)
    }
    fn get_at(&self, principal: &Principal, locality: tollgate_core::Locality) -> Option<MapEntry> {
        self.inner.get_at(principal, locality)
    }
    fn counters(&self) -> &Arc<tollgate_admission::AdmissionCounters> {
        self.inner.counters()
    }
    fn install(
        &self,
        principal: Principal,
        snapshot: Arc<AccountSnapshot>,
        lease: Arc<tollgate_admission::LeaseSlot>,
    ) -> Result<(), tollgate_admission::PublicationError> {
        self.inner.install(principal, snapshot, lease)
    }
    fn install_revoked(
        &self,
        principal: Principal,
        until: Timestamp,
        generation: Generation,
    ) -> Result<(), tollgate_admission::PublicationError> {
        self.inner.install_revoked(principal, until, generation)
    }
    fn install_unknown(
        &self,
        principal: Principal,
        until: Timestamp,
    ) -> Result<(), tollgate_admission::PublicationError> {
        self.inner.install_unknown(principal, until)
    }
    fn remove(&self, principal: &Principal) {
        self.inner.remove(principal);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refresh_pass_reserves_at_the_retention_budget_not_per_principal() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    let map = ReservationSizes::new(3);
    let mut config = discovering_config(3_600_000);
    config.principals = TrackedPrincipals::Fixed(vec![Principal(1), Principal(2), Principal(3)]);
    let manager = SnapshotManager::spawn(
        pulls,
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        config,
    )
    .unwrap();
    settle().await;
    assert_eq!(
        map.recorded(),
        vec![3],
        "the whole budget-sized set belongs to one reservation"
    );
    assert_eq!(map.history_stats().unwrap().retained, 3);
    manager.shutdown().await;
}

/// A principal whose reservation the map refused is retried on its own
/// schedule, long before the next refresh.
#[tokio::test(start_paused = true)]
async fn a_refused_reservation_is_retried_on_the_backoff() {
    let (source, pulls) = MutableNoPushSource::new();
    source.set(MutableMode::Present(snapshot(1, PermissionBits::bit(0))));
    let map = ReservationSizes::new(1);
    map.refusals.store(1, Ordering::Release);
    let manager = SnapshotManager::spawn(
        pulls,
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        push_only_config(),
    )
    .unwrap();
    settle().await;
    assert!(matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))));
    assert_eq!(manager.counters().snapshot().publication_failures, 1);
    manager.shutdown().await;
}

/// An answer the map refuses to publish, because another reservation reclaimed
/// the history it was read for, is read again on its own schedule, long before the next refresh.
#[tokio::test(start_paused = true)]
async fn a_refused_publication_is_retried_on_the_backoff() {
    let scripted = Scripted::new([Step::Gated(present(1)), Step::Answer(present(1))]);
    let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
        LocalSharding::SINGLE,
        1,
        NonZeroUsize::MIN,
    ));
    let manager = SnapshotManager::spawn(
        scripted.source.clone(),
        map.clone(),
        SlotRegistry::new(),
        Arc::new(ManualClock::new(t(0))),
        push_only_config(),
    )
    .unwrap();
    settle().await;
    assert_eq!(scripted.calls(), 1, "the first read is in flight");

    // With room for one history, another reservation reclaims this read's.
    map.prepare_refreshes(&[LATER_PRINCIPAL])
        .expect("one principal fits");
    scripted.release.notify_one();
    settle().await;
    assert_eq!(manager.counters().snapshot().publication_failures, 1);
    assert_eq!(scripted.calls(), 2);
    assert!(matches!(map.get(&PRINCIPAL), Some(MapEntry::Present(_))));
    manager.shutdown().await;
}

/// A push *names* a principal this instance has never resolved; it does not
/// carry authority for one. Discovery therefore fetches, and the source's
/// answer is what lands -- so a push that has been superseded, replayed, or
/// simply raced by a revocation cannot install a snapshot the source no longer
/// publishes. Only a principal this instance already holds may be advanced by
/// the push's own payload.
#[tokio::test(start_paused = true)]
async fn a_push_for_an_unresolved_principal_is_discovery_not_authority() {
    let (source, pulls) = DrivenPushSource::new(SnapshotResolution::Revoked {
        generation: Generation(9),
    });
    let fixture = spawn_with(pulls.clone(), discovering_config(600_000));
    stock_slot(&fixture);
    settle().await;
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal)
    );

    source.send(
        LATER_PRINCIPAL,
        SnapshotResolution::Present(publishable(snapshot(5, PermissionBits::bit(0)))),
    );
    settle().await;

    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::UnknownPrincipal),
        "the authoritative read decides a newly discovered principal, not the push that named it"
    );
}

const ANSWERS: u8 = 0;
const FAILS: u8 = 1;
const HANGS: u8 = 2;

/// What the source does when asked for [`PRINCIPAL`], and how often it was.
#[derive(Default)]
struct Fault {
    mode: AtomicU8,
    calls: AtomicUsize,
}

impl Fault {
    fn new(mode: u8) -> Arc<Self> {
        let fault = Arc::new(Self::default());
        fault.set(mode);
        fault
    }

    fn set(&self, mode: u8) {
        self.mode.store(mode, Ordering::Release);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }
}

/// `store`, except that [`PRINCIPAL`] is answered as `fault` says. Every other
/// principal, and the push stream, are the store's own.
fn faulty(store: &Arc<MemoryStore>, fault: &Arc<Fault>) -> DelegatingStore<MemoryStore> {
    let fault = Arc::clone(fault);
    DelegatingStore::wrapping(Arc::clone(store)).on_snapshot(move |inner, principal| {
        let mode = if principal == PRINCIPAL {
            fault.calls.fetch_add(1, Ordering::AcqRel);
            fault.mode.load(Ordering::Acquire)
        } else {
            ANSWERS
        };
        async move {
            match mode {
                FAILS => Err(StoreError("one principal is unavailable".into())),
                HANGS => std::future::pending().await,
                _ => SnapshotSource::snapshot(&*inner, principal).await,
            }
        }
    })
}

fn three_principals() -> TrackedPrincipals {
    TrackedPrincipals::Fixed(vec![PRINCIPAL, LATER_PRINCIPAL, OTHER_PRINCIPAL])
}

/// Longer than the five-second `fetch_timeout` these fixtures configure.
async fn past_a_fetch_timeout() {
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
}

/// One principal the source cannot answer for, from the first pass on, holds
/// nothing back from the others: every instance still delivers them a
/// suspension, a reactivation and a revocation by refresh alone, within one
/// interval, and the failing principal arrives once the source answers
/// (INVARIANTS.md GL-10).
#[tokio::test(start_paused = true)]
async fn one_unanswered_principal_does_not_hold_back_the_others() {
    for mode in [FAILS, HANGS] {
        let store = two_account_store();
        let fault = Fault::new(mode);
        let clock = Arc::new(ManualClock::new(t(0)));
        let instances = [(), ()].map(|()| {
            let fixture = spawn_clocked(
                pull_only(Arc::new(faulty(&store, &fault))),
                &clock,
                SnapshotManagerConfig {
                    principals: three_principals(),
                    ..discovering_config(20)
                },
            );
            stock_slot(&fixture);
            stock(&fixture, OTHER_ACCOUNT, LeaseId(2));
            fixture
        });
        past_a_fetch_timeout().await;
        for instance in &instances {
            assert!(!*instance.manager.ready().borrow(), "fixed: one is missing");
            assert_eq!(instance.manager.counters().snapshot().unresolved, 1);
            assert_eq!(admit(instance), Err(DenyReason::UnknownPrincipal));
            assert_eq!(admit_as(instance, LATER_PRINCIPAL), Ok(()));
            assert_eq!(admit_as(instance, OTHER_PRINCIPAL), Ok(()));
        }

        for (status, expected) in [
            (AccountStatus::Suspended, Err(DenyReason::AccountSuspended)),
            (AccountStatus::Active, Ok(())),
            (AccountStatus::Suspended, Err(DenyReason::AccountSuspended)),
        ] {
            AdminStore::set_account_status(&*store, ACCOUNT, status)
                .await
                .unwrap();
            settle().await;
            for instance in &instances {
                assert_eq!(
                    admit_as(instance, LATER_PRINCIPAL),
                    expected,
                    "mode {mode}, {status:?}"
                );
                assert_eq!(admit_as(instance, OTHER_PRINCIPAL), Ok(()));
            }
        }
        store.remove_snapshot(OTHER_PRINCIPAL);
        settle().await;
        for instance in &instances {
            assert_eq!(
                admit_as(instance, OTHER_PRINCIPAL),
                Err(DenyReason::UnknownPrincipal)
            );
            let stats = instance.manager.counters().snapshot();
            if mode == HANGS {
                assert!(stats.refresh_timeouts > 0);
            } else {
                assert!(stats.refresh_failures > 0);
            }
        }

        fault.set(ANSWERS);
        past_a_fetch_timeout().await;
        for instance in instances {
            assert_eq!(admit(&instance), Err(DenyReason::AccountSuspended));
            assert!(*instance.manager.ready().borrow());
            instance.manager.shutdown().await;
        }
    }
}

/// The same holds for the push stream: with every scheduled pull beyond the
/// test, a publication and a revocation arrive while one principal is still
/// unanswered.
#[tokio::test(start_paused = true)]
async fn pushes_are_applied_while_a_principal_is_unanswered() {
    for mode in [FAILS, HANGS] {
        let store = two_account_store();
        let fixture = spawn_with(
            Arc::new(faulty(&store, &Fault::new(mode))),
            SnapshotManagerConfig {
                principals: three_principals(),
                ..push_only_config()
            },
        );
        stock_slot(&fixture);
        stock(&fixture, OTHER_ACCOUNT, LeaseId(2));
        past_a_fetch_timeout().await;
        assert_eq!(admit_as(&fixture, LATER_PRINCIPAL), Ok(()));

        store
            .publish_snapshot(
                LATER_PRINCIPAL,
                publishable(snapshot(2, PermissionBits::NONE)),
            )
            .expect("snapshot fixture matches its account and credential");
        store.remove_snapshot(OTHER_PRINCIPAL);
        settle().await;
        assert_eq!(
            admit_as(&fixture, LATER_PRINCIPAL),
            Err(DenyReason::MissingPermission),
            "mode {mode}"
        );
        assert_eq!(
            admit_as(&fixture, OTHER_PRINCIPAL),
            Err(DenyReason::UnknownPrincipal)
        );
        fixture.manager.shutdown().await;
    }
}

/// A principal first heard of from a push, which the source then does not
/// answer for, holds back no other principal's revocation, however long the
/// read is allowed to take (INVARIANTS.md GL-10).
#[tokio::test(start_paused = true)]
async fn a_pushed_principal_the_source_cannot_answer_holds_back_no_revocation() {
    for mode in [FAILS, HANGS] {
        let store = base_store();
        store
            .publish_snapshot(
                OTHER_PRINCIPAL,
                publishable(snapshot(1, PermissionBits::bit(0))),
            )
            .expect("snapshot fixture matches its account and credential");
        let fixture = spawn_with(
            Arc::new(faulty(&store, &Fault::new(mode))),
            discovering_config(600_000),
        );
        stock_slot(&fixture);
        settle().await;
        assert_eq!(admit_as(&fixture, OTHER_PRINCIPAL), Ok(()));

        store
            .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
            .expect("snapshot fixture matches its account and credential");
        settle().await;
        store.remove_snapshot(OTHER_PRINCIPAL);
        settle().await;

        assert_eq!(
            admit_as(&fixture, OTHER_PRINCIPAL),
            Err(DenyReason::UnknownPrincipal),
            "mode {mode}"
        );
        fixture.manager.shutdown().await;
    }
}

/// Discovery starts as soon as the first pass ends, whatever it left
/// unanswered.
#[tokio::test(start_paused = true)]
async fn discovery_proceeds_while_a_principal_is_unanswered() {
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(1, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    let fixture = spawn_with(
        pull_only(Arc::new(faulty(&store, &Fault::new(HANGS)))),
        discovering_config(20),
    );
    stock_slot(&fixture);
    past_a_fetch_timeout().await;
    store
        .publish_snapshot(
            LATER_PRINCIPAL,
            publishable(snapshot(1, PermissionBits::bit(0))),
        )
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(admit_as(&fixture, LATER_PRINCIPAL), Ok(()));
    assert!(*fixture.manager.ready().borrow(), "all: someone is served");
    fixture.manager.shutdown().await;
}

/// A principal that stops answering after it was served holds up one sweep, by
/// at most `fetch_timeout`. After that it is retried beside the refresh, keeps
/// what it holds, and converges once the source answers.
#[tokio::test(start_paused = true)]
async fn a_held_principal_that_stops_answering_leaves_the_sweep() {
    let store = two_account_store();
    let fault = Fault::new(ANSWERS);
    let fixture = spawn_with(
        pull_only(Arc::new(faulty(&store, &fault))),
        SnapshotManagerConfig {
            principals: three_principals(),
            ..discovering_config(20)
        },
    );
    stock_slot(&fixture);
    settle().await;

    fault.set(HANGS);
    past_a_fetch_timeout().await;
    for (status, expected) in [
        (AccountStatus::Suspended, Err(DenyReason::AccountSuspended)),
        (AccountStatus::Active, Ok(())),
        (AccountStatus::Suspended, Err(DenyReason::AccountSuspended)),
    ] {
        AdminStore::set_account_status(&*store, ACCOUNT, status)
            .await
            .unwrap();
        settle().await;
        assert_eq!(admit_as(&fixture, LATER_PRINCIPAL), expected, "{status:?}");
        assert_eq!(admit(&fixture), Ok(()), "still the held snapshot");
    }

    fault.set(ANSWERS);
    past_a_fetch_timeout().await;
    assert_eq!(admit(&fixture), Err(DenyReason::AccountSuspended));
    // And the sweep covers it again.
    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// A held principal is retried at the cadence it was refreshed at; one with
/// nothing is retried after the backoff.
#[tokio::test(start_paused = true)]
async fn retries_are_paced_by_whether_a_snapshot_is_held() {
    for (initial, expected) in [(ANSWERS, 4..=7), (FAILS, 90..=101)] {
        let store = two_account_store();
        let fault = Fault::new(initial);
        let fixture = spawn_with(
            pull_only(Arc::new(faulty(&store, &fault))),
            SnapshotManagerConfig {
                retry_backoff: std::time::Duration::from_millis(100),
                ..discovering_config(1_700)
            },
        );
        settle().await;
        fault.set(FAILS);
        let before = fault.calls();
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        let calls = fault.calls() - before;
        assert!(expected.contains(&calls), "{initial}: {calls} calls");
        fixture.manager.shutdown().await;
    }
}

/// A push naming a principal that is waiting out its backoff brings its retry
/// forward.
#[tokio::test(start_paused = true)]
async fn a_push_brings_an_unanswered_principals_retry_forward() {
    let store = two_account_store();
    let fault = Fault::new(FAILS);
    let fixture = spawn_with(
        Arc::new(faulty(&store, &fault)),
        SnapshotManagerConfig {
            retry_backoff: std::time::Duration::from_secs(600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    settle().await;
    fault.set(ANSWERS);
    settle().await;
    assert_eq!(fault.calls(), 1, "nothing is due yet");

    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot(2, PermissionBits::bit(0))))
        .expect("snapshot fixture matches its account and credential");
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    assert_eq!(fault.calls(), 2);
    fixture.manager.shutdown().await;
}

/// A lagged push stream may have dropped the push that would have brought a
/// retry forward, so lag recovery retries at once.
#[tokio::test(start_paused = true)]
async fn lag_recovery_retries_an_unanswered_principal_at_once() {
    let store = two_account_store();
    let fault = Fault::new(FAILS);
    let (pushes, _) = tokio::sync::broadcast::channel(8);
    let subscribers = pushes.clone();
    let fixture = spawn_with(
        Arc::new(faulty(&store, &fault).on_subscribe(move |_| subscribers.subscribe())),
        SnapshotManagerConfig {
            retry_backoff: std::time::Duration::from_secs(600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    settle().await;
    fault.set(ANSWERS);
    // Sent without yielding, so the eight-slot channel overflows.
    for _ in 0..9 {
        pushes
            .send(SnapshotPush {
                principal: LATER_PRINCIPAL,
                resolution: SnapshotResolution::Unknown,
            })
            .expect("the manager is subscribed");
    }
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// Lag recovery refetches inline only what the loop may wait for, so a
/// principal that is not being answered does not delay the pushes behind it.
#[tokio::test(start_paused = true)]
async fn lag_recovery_does_not_wait_for_an_unanswered_principal() {
    let store = two_account_store();
    let (pushes, _) = tokio::sync::broadcast::channel(8);
    let subscribers = pushes.clone();
    let fixture = spawn_with(
        Arc::new(faulty(&store, &Fault::new(HANGS)).on_subscribe(move |_| subscribers.subscribe())),
        SnapshotManagerConfig {
            principals: three_principals(),
            retry_backoff: std::time::Duration::from_secs(600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    past_a_fetch_timeout().await;
    assert_eq!(admit_as(&fixture, LATER_PRINCIPAL), Ok(()));

    // Sent without yielding, so the eight-slot channel overflows.
    for _ in 0..9 {
        pushes
            .send(SnapshotPush {
                principal: LATER_PRINCIPAL,
                resolution: narrowed(2),
            })
            .expect("the manager is subscribed");
    }
    settle().await;
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::MissingPermission)
    );
    fixture.manager.shutdown().await;
}

/// One scripted pull.
#[derive(Clone)]
enum Step {
    Answer(SnapshotResolution),
    Fail,
    /// Answer once the test releases it.
    Gated(SnapshotResolution),
    /// Fail once the test releases it.
    GatedFail,
}

/// A source whose pulls follow a script and then never answer, so no later read
/// can paper over an applied stale answer. Pushes are the test's.
struct Scripted {
    source: Arc<DelegatingStore<RejectingStore>>,
    pushes: tokio::sync::broadcast::Sender<SnapshotPush>,
    release: Arc<tokio::sync::Notify>,
    calls: Arc<AtomicUsize>,
}

impl Scripted {
    fn new(script: impl IntoIterator<Item = Step>) -> Self {
        let script: Arc<Vec<Step>> = Arc::new(script.into_iter().collect());
        let (pushes, _) = tokio::sync::broadcast::channel(8);
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let source = {
            let (subscribers, release, calls) =
                (pushes.clone(), Arc::clone(&release), Arc::clone(&calls));
            rejecting("a scripted fixture answers snapshots and nothing else")
                .on_subscribe(move |_| subscribers.subscribe())
                .on_principals(|_| async { Ok(None) })
                .on_snapshot(move |_, _| {
                    let step = script.get(calls.fetch_add(1, Ordering::AcqRel)).cloned();
                    let release = Arc::clone(&release);
                    async move {
                        match step {
                            Some(Step::Answer(resolution)) => Ok(resolution),
                            Some(Step::Fail) => Err(StoreError("scripted failure".into())),
                            Some(Step::Gated(resolution)) => {
                                release.notified().await;
                                Ok(resolution)
                            }
                            Some(Step::GatedFail) => {
                                release.notified().await;
                                Err(StoreError("scripted failure".into()))
                            }
                            None => std::future::pending().await,
                        }
                    }
                })
        };
        Scripted {
            source: Arc::new(source),
            pushes,
            release,
            calls,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }

    fn push(&self, resolution: SnapshotResolution) {
        self.pushes
            .send(SnapshotPush {
                principal: PRINCIPAL,
                resolution,
            })
            .expect("the manager is subscribed");
    }
}

/// A push applied while a retry is in flight is newer than that read, so the
/// read's answer is discarded: here, an absence that would otherwise withdraw
/// what the push delivered.
#[tokio::test(start_paused = true)]
async fn a_push_overtakes_a_retry_of_a_held_principal() {
    let scripted = Scripted::new([
        Step::Answer(present(1)),
        Step::Fail,
        Step::Gated(SnapshotResolution::Unknown),
    ]);
    let fixture = spawn_with(
        scripted.source.clone(),
        SnapshotManagerConfig {
            fetch_timeout: std::time::Duration::from_secs(3_600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    // The first sweep fails, and the retry an interval later is held open.
    tokio::time::sleep(std::time::Duration::from_secs(1_201)).await;
    assert_eq!(scripted.calls(), 3, "the retry is in flight");

    scripted.push(present(2));
    settle().await;
    scripted.release.notify_one();
    settle().await;
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

fn narrowed(generation: u64) -> SnapshotResolution {
    SnapshotResolution::Present(publishable(snapshot(generation, PermissionBits::NONE)))
}

fn revoked(generation: u64) -> SnapshotResolution {
    SnapshotResolution::Revoked {
        generation: Generation(generation),
    }
}

/// Pushes for a principal whose first read is being retried are applied on top
/// of that read's answer, so what they superseded is never served: whatever
/// arrived during the read, the outcome is that of the answer followed by every
/// push (INVARIANTS.md GL-10, GL-15).
#[tokio::test(start_paused = true)]
async fn pushes_during_an_unresolved_read_apply_on_top_of_its_answer() {
    let denied = Err(DenyReason::UnknownPrincipal);
    let narrow = Err(DenyReason::MissingPermission);
    for (answer, pushes, expected, replay) in [
        (present(1), vec![narrowed(2)], narrow, Some(1)),
        (narrowed(2), vec![present(1)], narrow, None),
        (present(1), vec![revoked(2)], denied, Some(2)),
        (present(1), vec![SnapshotResolution::Unknown], denied, None),
        (present(1), vec![unreadable(2)], denied, Some(1)),
        (present(1), vec![revoked(2), present(2)], denied, Some(2)),
        (
            present(1),
            vec![SnapshotResolution::Unknown, narrowed(2)],
            narrow,
            None,
        ),
        (
            present(1),
            vec![narrowed(2), SnapshotResolution::Unknown],
            denied,
            Some(1),
        ),
        (
            SnapshotResolution::Unknown,
            vec![revoked(9)],
            denied,
            Some(9),
        ),
        (revoked(9), vec![present(8)], denied, Some(9)),
    ] {
        let scripted = Scripted::new([Step::Fail, Step::Gated(answer.clone())]);
        let fixture = spawn_with(scripted.source.clone(), push_only_config());
        stock_slot(&fixture);
        settle().await;
        assert_eq!(scripted.calls(), 2, "the retry is in flight");

        for push in &pushes {
            scripted.push(push.clone());
        }
        settle().await;
        scripted.release.notify_one();
        settle().await;
        let case = format!("{answer:?} then {pushes:?}");
        assert_eq!(admit(&fixture), expected, "{case}");
        assert_eq!(scripted.calls(), 2, "{case}: the answer was used");
        // The ordering the pushes established is retained.
        if let Some(generation) = replay {
            scripted.push(present(generation));
            settle().await;
            assert_eq!(admit(&fixture), expected, "{case}: replay");
        }
        fixture.manager.shutdown().await;
    }
}

/// A read in flight when the push stream lags may predate a dropped push, so
/// its answer is never served and the principal is read again.
#[tokio::test(start_paused = true)]
async fn lag_recovery_discards_a_read_already_in_flight() {
    let scripted = Scripted::new([
        Step::Fail,
        Step::Gated(present(1)),
        Step::Answer(revoked(2)),
    ]);
    let fixture = spawn_with(scripted.source.clone(), push_only_config());
    stock_slot(&fixture);
    settle().await;
    assert_eq!(scripted.calls(), 2, "the retry is in flight");

    // Sent without yielding, so the eight-slot channel overflows. None of them
    // names a principal this instance serves.
    for _ in 0..9 {
        scripted
            .pushes
            .send(SnapshotPush {
                principal: LATER_PRINCIPAL,
                resolution: SnapshotResolution::Unknown,
            })
            .expect("the manager is subscribed");
    }
    settle().await;
    scripted.release.notify_one();
    settle().await;
    assert_eq!(
        admit(&fixture),
        Err(DenyReason::UnknownPrincipal),
        "the answer predates the lag"
    );
    assert_eq!(scripted.calls(), 3, "read again");
    fixture.manager.shutdown().await;
}

/// A push is not authority for a principal the answer does not hold: a newer
/// snapshot pushed during a read that found none only has it read again, at
/// once.
#[tokio::test(start_paused = true)]
async fn a_newer_push_over_a_negative_answer_is_read_again_not_installed() {
    for answer in [SnapshotResolution::Unknown, revoked(9), unreadable(9)] {
        let scripted = Scripted::new([Step::Fail, Step::Gated(answer.clone())]);
        let fixture = spawn_with(scripted.source.clone(), push_only_config());
        stock_slot(&fixture);
        settle().await;
        scripted.push(present(10));
        settle().await;
        scripted.release.notify_one();
        settle().await;
        assert_eq!(
            admit(&fixture),
            Err(DenyReason::UnknownPrincipal),
            "{answer:?}"
        );
        assert_eq!(scripted.calls(), 3, "{answer:?}: read again at once");
        fixture.manager.shutdown().await;
    }
}

/// A push that arrived during a read the source then failed brings the next
/// attempt forward.
#[tokio::test(start_paused = true)]
async fn a_push_during_a_failed_read_retries_at_once() {
    let scripted = Scripted::new([Step::Fail, Step::GatedFail, Step::Answer(present(2))]);
    let fixture = spawn_with(
        scripted.source.clone(),
        SnapshotManagerConfig {
            retry_backoff: std::time::Duration::from_secs(600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    settle().await;
    scripted.push(present(2));
    settle().await;
    assert_eq!(scripted.calls(), 2, "the push brought the retry forward");
    scripted.push(present(2));
    settle().await;
    scripted.release.notify_one();
    settle().await;
    assert_eq!(scripted.calls(), 3);
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// A principal whose pushes arrive faster than the source answers still
/// resolves, while they keep arriving, and then follows them (INVARIANTS.md
/// GL-10). The source answers with what it held when asked, so every answer is
/// already behind the publications made while it was in flight.
#[tokio::test(start_paused = true)]
async fn a_principal_resolves_while_pushes_keep_arriving() {
    let store = two_account_store();
    let first = Arc::new(AtomicBool::new(true));
    let source = Arc::new(DelegatingStore::wrapping(Arc::clone(&store)).on_snapshot(
        move |inner, principal| {
            let fails = first.swap(false, Ordering::AcqRel);
            async move {
                if fails {
                    return Err(StoreError("not yet".into()));
                }
                let stored = SnapshotSource::snapshot(&*inner, principal).await;
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                stored
            }
        },
    ));
    let fixture = spawn_with(source, push_only_config());
    stock_slot(&fixture);

    let publish = async |generation, permissions| {
        store
            .publish_snapshot(PRINCIPAL, publishable(snapshot(generation, permissions)))
            .expect("snapshot fixture matches its account and credential");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    for generation in 2..50 {
        publish(generation, PermissionBits::bit(0)).await;
    }
    assert_eq!(admit(&fixture), Ok(()), "resolved during the stream");
    publish(50, PermissionBits::NONE).await;
    assert_eq!(admit(&fixture), Err(DenyReason::MissingPermission));
    fixture.manager.shutdown().await;
}

/// Due retries start between pushes, without waiting for a timer a stream of
/// them could hold off. No time passes here while they arrive.
#[tokio::test(start_paused = true)]
async fn a_due_retry_starts_while_pushes_leave_no_idle_moment() {
    let store = two_account_store();
    let fault = Fault::new(FAILS);
    let fixture = spawn_with(
        Arc::new(faulty(&store, &fault)),
        SnapshotManagerConfig {
            retry_backoff: std::time::Duration::from_secs(600),
            ..push_only_config()
        },
    );
    stock_slot(&fixture);
    settle().await;
    fault.set(ANSWERS);
    // Off the timer's millisecond boundary, so that even a zero-length wait
    // lies ahead of a clock that does not move.
    tokio::time::advance(std::time::Duration::from_micros(500)).await;
    let started = tokio::time::Instant::now();
    for generation in 2..200 {
        store
            .publish_snapshot(
                PRINCIPAL,
                publishable(snapshot(generation, PermissionBits::bit(0))),
            )
            .expect("snapshot fixture matches its account and credential");
        tokio::task::yield_now().await;
    }
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    assert_eq!(admit(&fixture), Ok(()));
    fixture.manager.shutdown().await;
}

/// A tombstone's recheck that never answers runs beside the loop too.
#[tokio::test(start_paused = true)]
async fn a_hanging_recheck_does_not_hold_back_the_others() {
    let store = two_account_store();
    store.remove_snapshot(PRINCIPAL);
    let fault = Fault::new(ANSWERS);
    let clock = Arc::new(ManualClock::new(t(0)));
    let fixture = spawn_clocked(
        pull_only(Arc::new(faulty(&store, &fault))),
        &clock,
        SnapshotManagerConfig {
            principals: three_principals(),
            ..discovering_config(20)
        },
    );
    stock_slot(&fixture);
    settle().await;
    fault.set(HANGS);
    clock.set(t(3_600));
    settle().await;
    assert_eq!(fault.calls(), 2, "the recheck is in flight");

    AdminStore::set_account_status(&*store, ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    settle().await;
    assert_eq!(
        admit_as(&fixture, LATER_PRINCIPAL),
        Err(DenyReason::AccountSuspended)
    );
    // Shutdown does not wait for the read in flight.
    let started = tokio::time::Instant::now();
    fixture.manager.shutdown().await;
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
}

/// A key whose generation ran far ahead is revoked, and an operator then
/// narrows the account. The instance already running and one started
/// afterwards both enforce the new ceiling on the surviving key, by their own
/// refresh alone (INVARIANTS.md 47).
#[tokio::test(start_paused = true)]
async fn a_changed_account_limit_binds_running_and_restarted_instances_alike() {
    let ceiling = |requests| {
        ResolvedLimits::new(64)
            .with_weighted_rate(1_000_000, 1_000_000)
            .with_concurrency(std::num::NonZeroU32::new(requests).unwrap(), None)
            .unwrap()
    };
    let published = |generation| {
        let mut live = AccountSnapshot::clone(&snapshot(generation, PermissionBits::bit(0)));
        live.limits = ceiling(2);
        publishable(Arc::new(live))
    };
    let store = base_store();
    store
        .publish_snapshot(PRINCIPAL, published(900))
        .expect("the first publication sets the account's limits");
    store
        .publish_snapshot(LATER_PRINCIPAL, published(1))
        .expect("the sibling carries the same limits");
    let clock = Arc::new(ManualClock::new(t(0)));
    let running = pulling_instance(&store, &clock);
    settle().await;

    store.remove_snapshot(PRINCIPAL);
    AdminStore::set_account_limits(&*store, ACCOUNT, ceiling(1).account_limits())
        .await
        .unwrap();
    settle().await;
    let restarted = pulling_instance(&store, &clock);
    settle().await;

    for (name, instance) in [("running", &running), ("restarted", &restarted)] {
        let admit = || {
            instance
                .engine
                .begin(LATER_PRINCIPAL, PermissionBits::bit(0), t(1))
                .and_then(|context| {
                    context.admit(&[(PriceOp, 1)], DiscardedUsage::new().slot(), t(1))
                })
        };
        let held = admit().expect(name);
        assert_eq!(
            admit().map(|_| ()),
            Err(DenyReason::ConcurrencyLimited),
            "{name}"
        );
        held.cancel();
    }
    running.manager.shutdown().await;
    restarted.manager.shutdown().await;
}

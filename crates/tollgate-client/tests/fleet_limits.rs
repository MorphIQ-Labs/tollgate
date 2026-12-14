//! Fleet-scoped limits, end to end in one process (#208, INVARIANTS.md 50).
//!
//! Every scenario runs production components only: two or more
//! [`InstanceRuntime`]s over one [`MemoryStore`], each with its own snapshot
//! manager, share manager and admission engine. A test makes requests and
//! lets time pass; nothing installs a snapshot, enforces a share or steps a
//! task by hand.
//!
//! The in-flight ceiling is the dimension observed, because holding a request
//! open makes occupancy exact; the rate buckets take the same path and are
//! covered where their own state lives.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tollgate_admission::Pending;
use tollgate_client::{
    AccountLeaseConfig, InstanceRuntime, InstanceRuntimeConfig, ManualClock, RuntimeHandle,
    ShareClaimConfig, SnapshotManagerConfig, TrackedPrincipals, UsagePermit, UsageWriterConfig,
};
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits, DenyReason,
    Generation, LimitScope, OpIndex, PermissionBits, Principal, PublishableSnapshot,
    ResolvedLimits,
};
use tollgate_store::{
    AccountConfig, AdminStore, Clock, GrantPolicy, MemoryStore, ShareAllocator, ShareError,
    StoreError,
};

#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;
use delegating::DelegatingStore;

#[derive(Clone, Copy)]
struct Op;
impl OpIndex for Op {
    fn index(&self) -> usize {
        0
    }
}

const ACCOUNT: AccountId = AccountId(1);
const PRINCIPAL: Principal = Principal(11);
const CLAIM_INTERVAL: Duration = Duration::from_millis(20);

fn t(n: i64) -> Timestamp {
    Timestamp::from_second(n).unwrap()
}

fn config() -> InstanceRuntimeConfig {
    InstanceRuntimeConfig {
        snapshot_history_capacity:
            tollgate_admission::ArcSwapSnapshotMap::DEFAULT_GENERATION_CAPACITY,
        snapshots: SnapshotManagerConfig {
            principals: TrackedPrincipals::All { seed: vec![] },
            refresh_interval: Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(1),
            revoked_ttl: SignedDuration::from_secs(1),
            retry_backoff: Duration::from_millis(5),
            max_concurrent_fetches: 4,
            fetch_timeout: Duration::from_millis(100),
            enumeration_timeout: Duration::from_millis(100),
        },
        leases: AccountLeaseConfig {
            target_grant: CostUnits(500),
            low_water: CostUnits(20),
            lease_ttl: SignedDuration::from_secs(300),
            expiry_safety_margin: SignedDuration::from_secs(2),
            poll_interval: Duration::from_millis(5),
            store_call_timeout: Duration::from_millis(100),
            shutdown_release_deadline: Duration::from_millis(100),
        },
        usage: UsageWriterConfig {
            queue_capacity: 64,
            max_batch: 8,
            flush_interval: Duration::from_millis(5),
            retry_backoff: Duration::from_millis(5),
            shutdown_drain_deadline: Duration::from_millis(100),
            ingest_timeout: Duration::from_millis(100),
        },
        shares: ShareClaimConfig {
            claim_interval: CLAIM_INTERVAL,
            share_ttl: Duration::from_secs(10),
            claim_timeout: Duration::from_millis(100),
        },
        sharding: tollgate_core::LocalSharding::SINGLE,
        idle_account_linger: Duration::from_millis(30),
        manager_restart_backoff: Duration::from_millis(20),
        shutdown_deadline: Duration::from_millis(250),
    }
}

fn limits(ceiling: u32, scope: LimitScope) -> ResolvedLimits {
    ResolvedLimits::new(100)
        .with_concurrency(NonZeroU32::new(ceiling).unwrap(), None)
        .unwrap()
        .with_limit_scope(scope)
}

/// A store holding one account whose in-flight ceiling is `ceiling`.
fn store_with(ceiling: u32, scope: LimitScope) -> Arc<MemoryStore> {
    store_limited(limits(ceiling, scope))
}

/// A store holding one account with `limits`.
fn store_limited(limits: ResolvedLimits) -> Arc<MemoryStore> {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(1_000_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let snapshot = AccountSnapshot::builder(
        ACCOUNT,
        Generation(1),
        AccountStatus::Active,
        t(100_000),
        PermissionBits::bit(0),
        limits,
        Arc::new(
            CostTable::builder(CostUnits(0), CostUnits(0))
                .weight(&Op, CostUnits(1))
                .build(),
        ),
    )
    .build();
    store
        .publish_snapshot(
            PRINCIPAL,
            PublishableSnapshot::try_new(Arc::new(snapshot)).unwrap(),
        )
        .expect("the fixture snapshot matches its account");
    store
}

/// One instance of the fleet: a whole runtime over the shared store.
struct Instance {
    runtime: InstanceRuntime,
    handle: RuntimeHandle,
    held: Vec<Pending<UsagePermit>>,
}

impl Instance {
    async fn start(store: &Arc<MemoryStore>, clock: &Arc<ManualClock>) -> Self {
        Self::start_claiming(store, store.clone(), clock).await
    }

    async fn start_claiming(
        store: &Arc<MemoryStore>,
        shares: Arc<dyn ShareAllocator>,
        clock: &Arc<ManualClock>,
    ) -> Self {
        let (runtime, handle) = InstanceRuntime::spawn(
            store.clone(),
            store.clone(),
            shares,
            store.clone(),
            clock.clone(),
            config(),
        )
        .unwrap();
        let instance = Instance {
            runtime,
            handle,
            held: Vec::new(),
        };
        let now = clock.now();
        wait(|| instance.handle.readiness(now).is_ready()).await;
        instance
    }

    /// One request, held open if admitted.
    fn request(&mut self) -> Result<(), DenyReason> {
        let now = t(100);
        let pending = self
            .handle
            .begin(PRINCIPAL, PermissionBits::bit(0), now)?
            .admit(&[(Op, 1)], self.handle.recorder().try_reserve()?, now)?;
        self.held.push(pending);
        Ok(())
    }

    /// Finish every request held open, then open as many as are admitted.
    /// The number held afterwards is what this instance serves at once.
    fn saturate(&mut self) -> usize {
        self.finish();
        while self.request().is_ok() {
            assert!(self.held.len() <= 64, "the account ceiling is enforced");
        }
        self.held.len()
    }

    fn finish(&mut self) {
        self.held.clear();
    }

    /// One request that finishes at once. Whether it was served.
    fn serve(&mut self) -> bool {
        let served = self.request().is_ok();
        self.finish();
        served
    }

    fn claims(&self) -> u64 {
        self.handle.report().shares.claims
    }

    /// Let this instance's share manager answer `rounds` more claims.
    async fn rounds(&self, rounds: u64) {
        let target = self.claims() + rounds;
        wait(|| self.claims() >= target).await;
    }
}

async fn wait(mut condition: impl FnMut() -> bool) {
    for _ in 0..5_000 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(condition(), "the fleet did not reach the expected state");
}

/// Both instances keep asking for all they can get until what they serve at
/// once stops changing for several rounds; returns what each then serves.
async fn settle(first: &mut Instance, second: &mut Instance) -> (usize, usize) {
    let mut last = (usize::MAX, usize::MAX);
    let mut stable = 0;
    for _ in 0..200 {
        let now = (first.saturate(), second.saturate());
        first.rounds(1).await;
        second.rounds(1).await;
        if now == last {
            stable += 1;
            if stable == 6 {
                return now;
            }
        } else {
            stable = 0;
            last = now;
        }
    }
    panic!("what the instances serve never settled; last {last:?}");
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(t(100)))
}

/// The contract in one scenario. Two instances under sustained demand settle
/// on shares that sum to exactly the published ceiling: the fleet serves the
/// limit, not twice it and not less.
#[tokio::test(start_paused = true)]
async fn two_busy_instances_settle_on_exactly_the_account_ceiling() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;

    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4, "the fleet serves the published ceiling");
    assert!(a >= 1 && b >= 1, "both busy instances hold part of it");
    assert_eq!(first.handle.report().shares.accounts, 1);
    assert_eq!(first.handle.report().shares.accounts_pending, 0);

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// The same fleet with limits that bound one instance serves the ceiling on
/// each: the scope is what divides it, and it is opt-in.
#[tokio::test(start_paused = true)]
async fn instance_scoped_limits_are_not_divided() {
    let store = store_with(4, LimitScope::Instance);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;

    tokio::time::sleep(CLAIM_INTERVAL * 5).await;
    assert_eq!((first.saturate(), second.saturate()), (4, 4));
    assert_eq!(first.handle.report().shares.accounts, 0);
    assert_eq!(first.handle.report().shares.claims, 0);

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// Traffic pinned to one instance gets the whole limit there, and an
/// instance the traffic has not reached serves its first request rather than
/// refusing it.
#[tokio::test(start_paused = true)]
async fn traffic_pinned_to_one_instance_is_served_the_whole_limit() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut busy = Instance::start(&store, &clock).await;
    let mut idle = Instance::start(&store, &clock).await;

    for _ in 0..8 {
        assert_eq!(busy.saturate(), 4, "the pinned instance is never short");
        busy.rounds(1).await;
        idle.rounds(1).await;
    }
    // The idle instance holds no share, and its first request is served.
    assert_eq!(idle.request(), Ok(()));

    busy.runtime.shutdown().await.unwrap();
    idle.runtime.shutdown().await.unwrap();
}

/// When traffic moves from one instance to the other, the share follows it:
/// the instance it left gives the limit up and the one it reached ends with
/// all of it.
#[tokio::test(start_paused = true)]
async fn share_follows_traffic_from_one_instance_to_the_other() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;

    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    // Everything on the first instance finishes and nothing more arrives.
    first.finish();
    let mut served = 0;
    for _ in 0..40 {
        served = second.saturate();
        assert!(served >= b, "the instance still serving never loses share");
        first.rounds(1).await;
        second.rounds(1).await;
        if served == 4 && second.handle.report().shares.accounts_pending == 0 {
            break;
        }
    }
    assert_eq!(served, 4, "the whole limit followed the traffic");
    // Settled, not merely waiting: it holds the whole limit as its share.
    for _ in 0..4 {
        second.rounds(1).await;
        assert_eq!(second.saturate(), 4);
    }

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// A one-slot limit cannot be divided. While one instance uses it the other
/// is refused, and it moves when the instance holding it goes quiet.
#[tokio::test(start_paused = true)]
async fn a_one_slot_limit_stays_with_the_instance_using_it_and_moves_when_it_stops() {
    let store = store_with(1, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;

    assert_eq!(first.saturate(), 1);
    first.rounds(2).await;
    // The second instance's first request is served against the published
    // limit: for that moment the fleet holds two.
    assert_eq!(second.saturate(), 1);
    // Once both have reported, the slot is the first's and the second is
    // refused rather than left serving a second slot for good.
    let mut refused = false;
    for _ in 0..40 {
        assert_eq!(first.saturate(), 1, "the instance using the slot keeps it");
        first.rounds(1).await;
        second.rounds(1).await;
        second.finish();
        if second.request() == Err(DenyReason::ConcurrencyLimited) {
            refused = true;
            break;
        }
    }
    assert!(
        refused,
        "the slot was never withheld from the second instance"
    );
    // The refusal is reported with the instance's next claim.
    wait(|| second.handle.report().shares.refused.concurrency >= 1).await;
    assert_eq!(second.handle.report().shares.accounts_without_share, 1);

    // The first instance goes quiet; the second keeps asking.
    first.finish();
    let mut moved = false;
    for _ in 0..40 {
        first.rounds(1).await;
        second.rounds(1).await;
        if second.saturate() == 1 {
            moved = true;
            break;
        }
    }
    assert!(moved, "the slot never moved to the instance asking for it");

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// A graceful shutdown releases what the instance held, so the survivor is
/// granted the whole limit at its next claim.
#[tokio::test(start_paused = true)]
async fn an_instance_that_shuts_down_returns_its_share_at_once() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    first.finish();
    first.runtime.shutdown().await.unwrap();
    // No time passes on the control-plane clock: this is the release, not
    // the grant lapsing.
    let mut served = 0;
    for _ in 0..6 {
        second.rounds(1).await;
        served = second.saturate();
    }
    assert_eq!(served, 4);
    assert_eq!(second.handle.report().shares.accounts_pending, 0);

    second.runtime.shutdown().await.unwrap();
}

/// An instance that dies without releasing keeps its reservation until its
/// grant lapses. The survivor is told share is coming and serves against the
/// published limit meanwhile, never less than it had; after the grace the
/// whole limit is its share.
#[tokio::test(start_paused = true)]
async fn a_killed_instances_share_returns_after_its_grant_lapses() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    // Dropped, not shut down: its tasks are aborted and nothing is released.
    first.finish();
    drop(first);
    for _ in 0..6 {
        second.rounds(1).await;
        assert_eq!(
            second.saturate(),
            b,
            "the dead instance's share is still reserved"
        );
    }

    // Its grant lapses: the survivor is answered pending, and serves the
    // published limit while the reservation is waited out.
    clock.advance(SignedDuration::from_secs(11));
    let mut served = 0;
    for _ in 0..6 {
        second.rounds(1).await;
        served = second.saturate();
    }
    assert_eq!(served, 4);
    assert_eq!(second.handle.report().shares.accounts_pending, 1);

    // After the reclaim grace the reservation is gone and the share is whole.
    clock.advance(SignedDuration::from_secs(3_600));
    for _ in 0..6 {
        second.rounds(1).await;
        served = second.saturate();
    }
    assert_eq!(served, 4);
    assert_eq!(second.handle.report().shares.accounts_pending, 0);

    second.runtime.shutdown().await.unwrap();
}

/// An instance that cannot reach the allocator keeps enforcing the share it
/// last applied, and says so. The stated bound is witnessed both ways: it
/// neither falls back to the whole limit nor drops to nothing, and the next
/// answered claim clears the report.
#[tokio::test(start_paused = true)]
async fn an_unreachable_allocator_leaves_the_last_share_enforced() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let flaky: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let down = Arc::clone(&down);
            move |store, holder, claims, ttl, now| {
                let down = Arc::clone(&down);
                async move {
                    if down.load(Ordering::SeqCst) {
                        return Err(ShareError::Storage(StoreError("partitioned".into())));
                    }
                    store.claim_shares(holder, &claims, ttl, now).await
                }
            }
        }),
    );
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start_claiming(&store, flaky, &clock).await;
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    down.store(true, Ordering::SeqCst);
    let failures = second.handle.report().shares.claim_failures;
    wait(|| second.handle.report().shares.claim_failures >= failures + 3).await;
    assert_eq!(
        second.saturate(),
        b,
        "the last share is still what it enforces"
    );
    assert!(second.handle.report().shares.consecutive_claim_failures >= 3);

    down.store(false, Ordering::SeqCst);
    second.rounds(1).await;
    assert_eq!(second.handle.report().shares.consecutive_claim_failures, 0);
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// A limits change reaches the fleet through the store alone: the old shares
/// are given up, and the instances settle on the new ceiling.
#[tokio::test(start_paused = true)]
async fn a_limits_change_is_divided_again_across_the_fleet() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);

    AdminStore::set_account_limits(
        &*store,
        ACCOUNT,
        limits(8, LimitScope::Fleet).account_limits(),
    )
    .await
    .unwrap();
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 8, "the fleet serves the new ceiling");

    // Scoping the account back to one instance stops the division.
    AdminStore::set_account_limits(
        &*store,
        ACCOUNT,
        limits(8, LimitScope::Instance).account_limits(),
    )
    .await
    .unwrap();
    wait(|| first.handle.report().shares.accounts == 0).await;
    wait(|| second.handle.report().shares.accounts == 0).await;
    assert_eq!((first.saturate(), second.saturate()), (8, 8));

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

// --- Rate limits, in real time -------------------------------------------
//
// A share's bucket refills on the monotonic clock, so these run unpaused and
// measure requests served in a window. The bounds are wide on purpose: they
// separate a fleet that serves the limit once from one that serves it once
// per instance, and leave room for the burst, for the intervals in which
// share is moving and for a loaded machine.

const RATE: u32 = 200;
const BURST: u32 = 20;

fn rate_limited() -> ResolvedLimits {
    ResolvedLimits::new(100)
        .with_request_rate(
            NonZeroU32::new(RATE).unwrap(),
            NonZeroU32::new(BURST).unwrap(),
        )
        .with_limit_scope(LimitScope::Fleet)
}

/// Offer every instance in `busy` a request about every half millisecond for
/// `window`, and count what the fleet served.
async fn served(busy: &mut [&mut Instance], window: Duration) -> u64 {
    let until = std::time::Instant::now() + window;
    let mut served = 0;
    while std::time::Instant::now() < until {
        for instance in busy.iter_mut() {
            served += u64::from(instance.serve());
        }
        tokio::time::sleep(Duration::from_micros(500)).await;
    }
    served
}

/// What the published limit serves in `window`, from full.
fn limit_over(window: Duration) -> u64 {
    u64::from(BURST) + u64::from(RATE) * window.as_millis() as u64 / 1_000
}

/// Three instances under sustained pressure serve the published rate between
/// them: about once, where copying the limit would serve it three times.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_busy_instances_serve_a_fleet_rate_limit_once() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let mut a = Instance::start(&store, &clock).await;
    let mut b = Instance::start(&store, &clock).await;
    let mut c = Instance::start(&store, &clock).await;

    // Shares settle while every instance is already under pressure.
    served(&mut [&mut a, &mut b, &mut c], Duration::from_millis(1_500)).await;
    let window = Duration::from_secs(2);
    let fleet = served(&mut [&mut a, &mut b, &mut c], window).await;
    let limit = limit_over(window);
    assert!(
        fleet >= limit * 7 / 10,
        "the fleet served {fleet}, under the {limit} its limit allows"
    );
    assert!(
        fleet <= limit * 3 / 2,
        "the fleet served {fleet}, well past the {limit} its limit allows"
    );
    for instance in [&a, &b, &c] {
        assert_eq!(instance.handle.report().shares.accounts, 1);
    }

    for instance in [a, b, c] {
        instance.runtime.shutdown().await.unwrap();
    }
}

/// The rate follows the traffic: with two of three instances idle, the one
/// taking requests serves the whole published rate, not a third of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fleet_rate_limit_is_served_whole_by_the_one_busy_instance() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let mut a = Instance::start(&store, &clock).await;
    let b = Instance::start(&store, &clock).await;
    let c = Instance::start(&store, &clock).await;

    served(&mut [&mut a], Duration::from_millis(1_000)).await;
    let window = Duration::from_secs(2);
    let alone = served(&mut [&mut a], window).await;
    let limit = limit_over(window);
    assert!(
        alone >= limit * 7 / 10,
        "the busy instance served {alone} of the {limit} its limit allows"
    );
    assert!(alone <= limit * 3 / 2, "{alone} served against {limit}");

    for instance in [a, b, c] {
        instance.runtime.shutdown().await.unwrap();
    }
}

/// Traffic moves from two instances to a third. The fleet goes on serving
/// about the published rate throughout: never much less while share is on its
/// way to the instance now taking the traffic, and once more settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fleet_rate_limit_keeps_being_served_while_traffic_moves() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let mut a = Instance::start(&store, &clock).await;
    let mut b = Instance::start(&store, &clock).await;
    let mut c = Instance::start(&store, &clock).await;
    served(&mut [&mut a, &mut b], Duration::from_millis(1_500)).await;

    // All of it arrives at the instance that held no share.
    let window = Duration::from_secs(2);
    let moving = served(&mut [&mut c], window).await;
    let limit = limit_over(window);
    assert!(
        moving >= limit * 7 / 10,
        "{moving} served of {limit} while the share moved"
    );
    let settled = served(&mut [&mut c], window).await;
    assert!(
        settled >= limit * 7 / 10 && settled <= limit * 3 / 2,
        "{settled} served of {limit} once the share had moved"
    );

    for instance in [a, b, c] {
        instance.runtime.shutdown().await.unwrap();
    }
}

/// Three busy instances and an in-flight ceiling: the shares sum to it.
#[tokio::test(start_paused = true)]
async fn three_busy_instances_settle_on_exactly_the_account_ceiling() {
    let store = store_with(6, LimitScope::Fleet);
    let clock = clock();
    let mut fleet = [
        Instance::start(&store, &clock).await,
        Instance::start(&store, &clock).await,
        Instance::start(&store, &clock).await,
    ];

    let mut last = [usize::MAX; 3];
    let mut stable = 0;
    for _ in 0..300 {
        let mut now = [0; 3];
        for (held, instance) in now.iter_mut().zip(fleet.iter_mut()) {
            *held = instance.saturate();
        }
        for instance in &fleet {
            instance.rounds(1).await;
        }
        if now == last {
            stable += 1;
            if stable == 6 {
                break;
            }
        } else {
            stable = 0;
            last = now;
        }
    }
    assert_eq!(
        stable, 6,
        "what the instances serve never settled: {last:?}"
    );
    assert_eq!(last.iter().sum::<usize>(), 6, "{last:?}");
    assert!(last.iter().all(|held| *held >= 1), "{last:?}");

    // One of them leaves; the two that remain end with all of it.
    let [first, mut second, mut third] = fleet;
    drop(first.held);
    first.runtime.shutdown().await.unwrap();
    let (b, c) = settle(&mut second, &mut third).await;
    assert_eq!(b + c, 6);

    second.runtime.shutdown().await.unwrap();
    third.runtime.shutdown().await.unwrap();
}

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
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tollgate_admission::Pending;
use tollgate_client::{
    AccountLeaseConfig, InstanceRuntime, InstanceRuntimeConfig, ManualClock, RuntimeHandle,
    ShareClaimConfig, SnapshotManagerConfig, TrackedPrincipals, UsagePermit, UsageWriterConfig,
};
use tollgate_core::HolderId;
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits, DenyReason,
    Generation, LimitScope, OpIndex, PermissionBits, Principal, PublishableSnapshot,
    ResolvedLimits,
};
use tollgate_store::{
    AccountConfig, AdminStore, Clock, GrantPolicy, MemoryStore, ShareAllocator, ShareAnswer,
    ShareClaim, ShareError, ShareOutcome, StoreError,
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
    store_under(GrantPolicy::default(), limits)
}

/// A store holding one account with `limits`, granting under `policy`.
fn store_under(policy: GrantPolicy, limits: ResolvedLimits) -> Arc<MemoryStore> {
    let store = MemoryStore::new(policy).unwrap();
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
        Self::start_with(store, shares, clock, config()).await
    }

    async fn start_with(
        store: &Arc<MemoryStore>,
        shares: Arc<dyn ShareAllocator>,
        clock: &Arc<ManualClock>,
        config: InstanceRuntimeConfig,
    ) -> Self {
        let (runtime, handle) = InstanceRuntime::spawn(
            store.clone(),
            store.clone(),
            shares,
            store.clone(),
            clock.clone(),
            config,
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
        self.request_at(t(100))
    }

    /// One request made at `now`, held open if admitted.
    fn request_at(&mut self, now: Timestamp) -> Result<(), DenyReason> {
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

/// A one-slot limit cannot be divided. The limit is the least an account is
/// served, so while two instances both want the slot neither is refused: one
/// holds it as its share and the other, told it is waiting for a seat, serves
/// against the published ceiling. The fleet then holds two, which is what it
/// held before the limit was scoped to it, and never more than one an
/// instance. When one stops wanting it the other holds it as its share.
#[tokio::test(start_paused = true)]
async fn a_one_slot_limit_refuses_neither_instance_that_wants_it_and_settles_when_one_stops() {
    let store = store_with(1, LimitScope::Fleet);
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;

    assert_eq!(first.saturate(), 1);
    first.rounds(2).await;
    for round in 0..40 {
        assert_eq!(first.saturate(), 1, "round {round}: the holder keeps it");
        assert_eq!(
            second.saturate(),
            1,
            "round {round}: the one waiting is served its one, and no more"
        );
        first.rounds(1).await;
        second.rounds(1).await;
    }
    let (holding, waiting) = (first.handle.report().shares, second.handle.report().shares);
    assert_eq!(holding.accounts_pending, 0);
    assert_eq!(waiting.accounts_pending, 1, "it is reported as waiting");
    assert_eq!(waiting.accounts_without_share, 0, "and is not refusing");

    // The first instance goes quiet; the second keeps asking, and comes to
    // hold the slot as its own share.
    first.finish();
    let mut settled = false;
    for _ in 0..40 {
        first.rounds(1).await;
        second.rounds(1).await;
        assert_eq!(second.saturate(), 1);
        if second.handle.report().shares.accounts_pending == 0 {
            settled = true;
            break;
        }
    }
    assert!(
        settled,
        "the slot never became the share of the one using it"
    );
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

/// Hold each instance exactly at its share. A refused sixth request would
/// mask the bug by making the allocator see another holder as short.
#[tokio::test(start_paused = true)]
async fn a_lower_ceiling_applies_to_fresh_work_after_both_holders_drain() {
    let store = store_with(10, LimitScope::Fleet);
    let clock = clock();
    let mut a = Instance::start(&store, &clock).await;
    let mut b = Instance::start(&store, &clock).await;
    for _ in 0..40 {
        for holder in [&mut a, &mut b] {
            while holder.held.len() < 5 && holder.request().is_ok() {}
        }
        a.rounds(1).await;
    }
    assert_eq!((a.held.len(), b.held.len()), (5, 5));
    AdminStore::set_account_limits(
        &*store,
        ACCOUNT,
        limits(6, LimitScope::Fleet).account_limits(),
    )
    .await
    .unwrap();
    a.rounds(10).await;
    assert_eq!((a.held.len(), b.held.len()), (5, 5));
    for _ in 0..10 {
        for holder in [&mut a, &mut b] {
            assert_eq!(holder.handle.report().shares.accounts_pending, 0);
            assert_eq!(holder.saturate(), 3);
        }
        a.rounds(1).await;
    }
    for mut holder in [a, b] {
        holder.finish();
        holder.runtime.shutdown().await.unwrap();
    }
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

#[tokio::test(start_paused = true)]
async fn removing_a_fleet_ceiling_keeps_the_rate_limited_account_usable() {
    let store = store_limited(
        rate_limited()
            .with_concurrency(NonZeroU32::MIN, None)
            .unwrap(),
    );
    let clock = clock();
    let mut instance = Instance::start(&store, &clock).await;
    instance.request().unwrap();
    instance.rounds(2).await;
    assert_eq!(instance.request(), Err(DenyReason::ConcurrencyLimited));

    AdminStore::set_account_limits(&*store, ACCOUNT, rate_limited().account_limits())
        .await
        .unwrap();
    instance.rounds(5).await;
    assert!(instance.handle.readiness(clock.now()).is_ready());
    for _ in 0..4 {
        instance.request().unwrap();
    }
    assert_eq!(instance.handle.report().shares.accounts_without_share, 0);
    instance.finish();
    instance.runtime.shutdown().await.unwrap();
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

/// Drive real admission tallies, runtime claims and store settlement. The
/// paused clock controls claim cadence only. Observe what the holders attest
/// next, so initial tokens cannot hide insufficient steady refill.
#[tokio::test(start_paused = true)]
async fn five_runtimes_keep_fractional_refill_for_uneven_traffic() {
    let store = store_limited(
        limits(1, LimitScope::Fleet)
            .with_request_rate(NonZeroU32::new(5).unwrap(), NonZeroU32::new(10).unwrap()),
    );
    let clock = clock();
    let mut cfg = config();
    cfg.shares.claim_interval = Duration::from_secs(2);
    let mut fleet = Vec::new();
    let rates = Arc::new(Mutex::new([0; 5]));
    for index in 0..5 {
        let recording = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let rates = Arc::clone(&rates);
            move |store, holder, claims, ttl, now| {
                rates.lock().unwrap()[index] = claims[0].enforcing.requests.ticks();
                async move { store.claim_shares(holder, &claims, ttl, now).await }
            }
        });
        fleet.push(Instance::start_with(&store, Arc::new(recording), &clock, cfg.clone()).await);
    }
    for round in 0..12 {
        for (instance, count) in fleet.iter_mut().zip([1, 1, 1, 1, 5]) {
            for _ in 0..count {
                instance.serve();
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        if round >= 8 {
            let ticks = *rates.lock().unwrap();
            assert!(ticks[..4].iter().all(|&rate| rate >= 128), "{ticks:?}");
            assert!(ticks[4] >= 640, "{ticks:?}");
            assert!(ticks.iter().sum::<u64>() <= 5 * 256, "{ticks:?}");
        }
    }
    for instance in fleet {
        instance.runtime.shutdown().await.unwrap();
    }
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
    let changes = |fleet: [&Instance; 3]| -> u64 {
        fleet
            .iter()
            .map(|instance| instance.handle.report().shares.share_changes)
            .sum()
    };
    let settled = changes([&a, &b, &c]);
    let fleet = served(&mut [&mut a, &mut b, &mut c], window).await;
    // Steady traffic: a share is adjusted within its band now and then, a
    // tenth as often as it is claimed at the very most, where a rule that
    // followed each interval's count would change it with every claim.
    let moved = changes([&a, &b, &c]) - settled;
    let claims = 3 * (window.as_millis() / CLAIM_INTERVAL.as_millis()) as u64;
    assert!(
        moved <= claims / 10,
        "shares changed {moved} times in {claims} claims under steady traffic"
    );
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

/// Offer each instance its own steady rate, in requests a second, for
/// `window`; returns what each was offered and what it was refused.
async fn paced(fleet: &mut [(&mut Instance, u64)], window: Duration) -> Vec<(u64, u64)> {
    let started = std::time::Instant::now();
    let mut tally = vec![(0u64, 0u64); fleet.len()];
    while started.elapsed() < window {
        let due = started.elapsed().as_micros() as u64;
        for ((instance, rate), (offered, refused)) in fleet.iter_mut().zip(tally.iter_mut()) {
            // As many as the rate has made due by now.
            while *offered < due * *rate / 1_000_000 {
                *offered += 1;
                *refused += u64::from(!instance.serve());
            }
        }
        tokio::time::sleep(Duration::from_micros(500)).await;
    }
    tally
}

/// The limit is the least a fleet serves. Unequal traffic that adds up to
/// well under the limit is served in full on every instance: an instance
/// taking a fifth of the limit is not refused because another is taking
/// three fifths of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unequal_traffic_under_a_fleet_rate_limit_is_not_refused() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let mut heavy = Instance::start(&store, &clock).await;
    let mut light = Instance::start(&store, &clock).await;
    let mut idle = Instance::start(&store, &clock).await;
    // Three fifths, a fifth and nothing: four fifths of the limit in all.
    let (most, some) = (u64::from(RATE) * 3 / 5, u64::from(RATE) / 5);

    paced(
        &mut [(&mut heavy, most), (&mut light, some), (&mut idle, 0)],
        Duration::from_millis(1_500),
    )
    .await;
    let settled = [&heavy, &light, &idle]
        .map(|instance| instance.handle.report().shares.share_changes)
        .iter()
        .sum::<u64>();
    let window = Duration::from_secs(3);
    let tally = paced(
        &mut [(&mut heavy, most), (&mut light, some), (&mut idle, 0)],
        window,
    )
    .await;
    for (name, (offered, refused)) in ["heavy", "light"].iter().zip(&tally) {
        assert!(*offered > 0, "the {name} instance was offered traffic");
        assert!(
            refused * 50 <= *offered,
            "the {name} instance was refused {refused} of {offered} under the limit"
        );
    }
    let moved = [&heavy, &light, &idle]
        .map(|instance| instance.handle.report().shares.share_changes)
        .iter()
        .sum::<u64>()
        - settled;
    let claims = 3 * (window.as_millis() / CLAIM_INTERVAL.as_millis()) as u64;
    assert!(
        moved <= claims / 10,
        "shares changed {moved} times in {claims} claims under steady traffic"
    );

    for instance in [heavy, light, idle] {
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

/// Six busy instances serve a fleet rate limit once between them: a sixth of
/// what copying it would serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn six_busy_instances_serve_a_fleet_rate_limit_once() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let mut fleet = Vec::new();
    for _ in 0..6 {
        fleet.push(Instance::start(&store, &clock).await);
    }
    let mut busy: Vec<&mut Instance> = fleet.iter_mut().collect();
    served(&mut busy, Duration::from_millis(2_000)).await;
    let window = Duration::from_secs(2);
    let total = served(&mut busy, window).await;
    let limit = limit_over(window);
    assert!(
        total >= limit * 7 / 10,
        "six instances served {total}, under the {limit} the limit allows"
    );
    assert!(
        total <= limit * 3 / 2,
        "six instances served {total}, well past the {limit} the limit allows"
    );

    for instance in fleet {
        instance.runtime.shutdown().await.unwrap();
    }
}

/// The worst case for serving too little, witnessed with whole runtimes and
/// bounded in both directions. The allocator becomes unreachable and then
/// the traffic moves.
///
/// - The instance the traffic moves to goes on enforcing the share it last
///   applied: it serves that much, not the whole ceiling and not nothing.
/// - An instance that starts during the outage has never been answered, so
///   it serves against the published ceiling.
/// - When the allocator returns, the instance now taking the traffic is
///   granted the whole ceiling.
#[tokio::test(start_paused = true)]
async fn traffic_that_moves_during_an_outage_is_served_the_last_share_until_it_ends() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let flaky = || -> Arc<dyn ShareAllocator> {
        let down = Arc::clone(&down);
        Arc::new(
            DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares(
                move |store, holder, claims, ttl, now| {
                    let down = Arc::clone(&down);
                    async move {
                        if down.load(Ordering::SeqCst) {
                            return Err(ShareError::Storage(StoreError("partitioned".into())));
                        }
                        store.claim_shares(holder, &claims, ttl, now).await
                    }
                },
            ),
        )
    };
    let mut first = Instance::start_claiming(&store, flaky(), &clock).await;
    let mut second = Instance::start_claiming(&store, flaky(), &clock).await;
    let (a, b) = settle(&mut first, &mut second).await;
    assert_eq!(a + b, 4);
    assert!(b < 4, "the second instance holds only part of the ceiling");

    down.store(true, Ordering::SeqCst);
    // All of the traffic moves to the second instance.
    first.finish();
    let failures = second.handle.report().shares.claim_failures;
    for _ in 0..5 {
        wait(|| second.handle.report().shares.claim_failures > failures).await;
        assert_eq!(
            second.saturate(),
            b,
            "it serves the share it last applied, no more and no less"
        );
    }
    assert!(second.handle.report().shares.consecutive_claim_failures >= 1);

    // An instance that starts now has no share and no answer.
    let mut newcomer = Instance::start_claiming(&store, flaky(), &clock).await;
    assert_eq!(
        newcomer.saturate(),
        4,
        "it serves against the published ceiling"
    );
    newcomer.finish();

    // The allocator returns: the traffic is where it is, and so is the limit.
    down.store(false, Ordering::SeqCst);
    let mut served = 0;
    for _ in 0..60 {
        first.rounds(1).await;
        second.rounds(1).await;
        newcomer.rounds(1).await;
        served = second.saturate();
        if served == 4 && second.handle.report().shares.accounts_pending == 0 {
            break;
        }
    }
    assert_eq!(served, 4, "the whole ceiling followed the traffic");
    assert_eq!(second.handle.report().shares.consecutive_claim_failures, 0);

    for instance in [first, second, newcomer] {
        instance.runtime.shutdown().await.unwrap();
    }
}

/// Traffic that goes quiet on an instance and comes back, again and again,
/// while another instance stays busy. Every return is served, the busy
/// instance is never left with less than it held, and once the returning
/// instance has gone quiet again the busy one holds the whole ceiling.
#[tokio::test(start_paused = true)]
async fn traffic_that_goes_quiet_and_returns_is_served_every_time() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut busy = Instance::start(&store, &clock).await;
    let mut sometimes = Instance::start(&store, &clock).await;

    for cycle in 0..5 {
        // Quiet for long enough to be taken as quiet: the busy instance
        // ends up holding the whole ceiling.
        let mut alone = 0;
        for _ in 0..40 {
            alone = busy.saturate();
            busy.rounds(1).await;
            sometimes.rounds(1).await;
            if alone == 4 && busy.handle.report().shares.accounts_pending == 0 {
                break;
            }
        }
        assert_eq!(
            alone, 4,
            "cycle {cycle}: the busy instance holds the ceiling"
        );

        // It comes back: the first request is served, not refused.
        assert_eq!(
            sometimes.request(),
            Ok(()),
            "cycle {cycle}: the return is served"
        );
        // And while it stays, the two settle on shares that sum to the
        // ceiling, each with part of it.
        let (a, b) = settle(&mut busy, &mut sometimes).await;
        assert_eq!(a + b, 4, "cycle {cycle}");
        assert!(a >= 1 && b >= 1, "cycle {cycle}: {a} and {b}");
        sometimes.finish();
    }

    busy.runtime.shutdown().await.unwrap();
    sometimes.runtime.shutdown().await.unwrap();
}

/// An account that stops being served and comes back is measured from where
/// it left off. What the instance observed of it is kept with the tallies it
/// was read from, so its return is not claimed for as if everything the
/// account ever did here had happened in one interval.
#[tokio::test(start_paused = true)]
async fn an_account_that_is_suspended_and_returns_is_measured_from_where_it_left_off() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let wanted = Arc::new(Mutex::new(Vec::<u64>::new()));
    let numbers = Arc::new(Mutex::new(Vec::<u64>::new()));
    let recording: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let (wanted, numbers) = (Arc::clone(&wanted), Arc::clone(&numbers));
            move |store, holder, claims, ttl, now| {
                let (wanted, numbers) = (Arc::clone(&wanted), Arc::clone(&numbers));
                async move {
                    numbers
                        .lock()
                        .unwrap()
                        .extend(claims.iter().map(|claim| claim.sequence));
                    wanted
                        .lock()
                        .unwrap()
                        .extend(claims.iter().map(|claim| claim.demand.concurrency));
                    store.claim_shares(holder, &claims, ttl, now).await
                }
            }
        }),
    );
    let mut instance = Instance::start_claiming(&store, recording, &clock).await;
    // Busy for a while: every round, requests past the ceiling are refused.
    for _ in 0..30 {
        assert_eq!(instance.saturate(), 4);
        instance.rounds(1).await;
    }
    instance.finish();
    instance.rounds(1).await;
    let before = instance.handle.report().shares;
    assert!(
        before.refused.concurrency >= 20,
        "the scenario refuses: {before:?}"
    );

    store
        .set_account_status(ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 0).await;
    tokio::time::sleep(CLAIM_INTERVAL * 5).await;
    wanted.lock().unwrap().clear();
    store
        .set_account_status(ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 1).await;
    instance.rounds(3).await;

    let wanted = wanted.lock().unwrap().clone();
    assert!(!wanted.is_empty());
    assert!(
        wanted.iter().all(|&slots| slots <= 5),
        "nothing is in flight and nothing new was refused: {wanted:?}"
    );
    assert_eq!(
        instance.handle.report().shares.refused,
        before.refused,
        "refusals are counted once"
    );
    // Every round of claims is numbered after the one before, so the
    // allocator can tell a delayed claim from the holder's latest.
    let numbers = numbers.lock().unwrap().clone();
    assert!(numbers[0] >= 1);
    assert!(
        numbers.windows(2).all(|pair| pair[1] > pair[0]),
        "{numbers:?}"
    );

    instance.runtime.shutdown().await.unwrap();
}

/// An allocator may allow a shorter lifetime than an instance asks for. The
/// instance notices from the grant, reports it, and claims often enough to
/// keep what it holds, whatever interval it was configured with.
#[tokio::test(start_paused = true)]
async fn a_lifetime_the_allocator_shortens_is_claimed_for_before_it_lapses() {
    let policy = GrantPolicy {
        max_ttl: SignedDuration::from_secs(5),
        ..GrantPolicy::default()
    };
    let store = store_under(policy, limits(4, LimitScope::Fleet));
    let clock = clock();
    // Asked for ten seconds and claimed every four: sound, were ten granted.
    let config = InstanceRuntimeConfig {
        shares: ShareClaimConfig {
            claim_interval: Duration::from_secs(4),
            share_ttl: Duration::from_secs(10),
            claim_timeout: Duration::from_millis(100),
        },
        ..config()
    };
    let mut instance = Instance::start_with(&store, store.clone(), &clock, config).await;
    assert_eq!(instance.request(), Ok(()));
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(instance.handle.report().shares.accounts_short_lived, 1);

    // Five are granted, so it claims every two and a half.
    let claims = instance.claims();
    tokio::time::sleep(Duration::from_secs(100)).await;
    let claimed = instance.claims() - claims;
    assert!(
        (35..=45).contains(&claimed),
        "{claimed} claims in a hundred seconds"
    );

    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_returning_account_reports_its_first_interval_at_full_rate() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let rates = Arc::new(Mutex::new(Vec::new()));
    let recording = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let rates = Arc::clone(&rates);
        move |store, holder, claims, ttl, now| {
            rates.lock().unwrap().push(claims[0].demand.requests);
            async move { store.claim_shares(holder, &claims, ttl, now).await }
        }
    });
    let mut cfg = config();
    cfg.shares.claim_interval = Duration::from_secs(1);
    let mut instance = Instance::start_with(&store, Arc::new(recording), &clock, cfg).await;
    assert!(instance.serve());
    instance.rounds(1).await;
    store
        .set_account_status(ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 0).await;
    tokio::time::sleep(Duration::from_secs(30)).await;
    rates.lock().unwrap().clear();
    store
        .set_account_status(ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    wait(|| instance.handle.readiness(clock.now()).is_ready()).await;
    for _ in 0..10 {
        assert!(instance.serve());
    }
    instance.rounds(1).await;
    assert_eq!(rates.lock().unwrap().first(), Some(&10));
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_hung_single_batch_cannot_block_renewal_past_the_grant() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let stalled = Arc::new(AtomicBool::new(false));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let stalled = Arc::clone(&stalled);
        move |store, holder, claims, ttl, now| {
            let hang = stalled.swap(false, Ordering::SeqCst);
            async move {
                if hang {
                    std::future::pending::<()>().await;
                }
                store.claim_shares(holder, &claims, ttl, now).await
            }
        }
    });
    let mut cfg = config();
    cfg.shares.share_ttl = CLAIM_INTERVAL * 2;
    cfg.shares.claim_timeout = Duration::from_secs(5);
    let instance = Instance::start_with(&store, Arc::new(allocator), &clock, cfg).await;
    instance.rounds(2).await;
    // At the next attempt there are only five milliseconds of cover left.
    clock.advance(SignedDuration::from_millis(35));
    stalled.store(true, Ordering::SeqCst);
    wait(|| !stalled.load(Ordering::SeqCst)).await;
    tokio::time::timeout(Duration::from_millis(10), instance.rounds(1))
        .await
        .unwrap();
    assert_eq!(instance.handle.report().shares.claim_failures, 1);
    instance.runtime.shutdown().await.unwrap();
}

/// An allocator that answers until `stalled` is set and never after.
struct Stalling {
    store: Arc<MemoryStore>,
    stalled: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl ShareAllocator for Stalling {
    async fn claim_shares(
        &self,
        holder: HolderId,
        claims: &[ShareClaim],
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Vec<ShareOutcome>, ShareError> {
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.store.claim_shares(holder, claims, ttl, now).await
    }

    async fn release_shares(&self, holder: HolderId) -> Result<(), ShareError> {
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.store.release_shares(holder).await
    }
}

/// Giving shares back at shutdown is bounded by one claim's allowance. An
/// allocator that does not answer costs the fleet a wait for the grant to
/// lapse; it does not cost this instance the time its leases are returned in.
#[tokio::test(start_paused = true)]
async fn an_allocator_that_hangs_at_shutdown_does_not_strand_the_leases() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let stalled = Arc::new(AtomicBool::new(false));
    let stalling: Arc<dyn ShareAllocator> = Arc::new(Stalling {
        store: Arc::clone(&store),
        stalled: Arc::clone(&stalled),
    });
    let mut instance = Instance::start_claiming(&store, stalling, &clock).await;
    assert!(instance.serve());
    instance.rounds(2).await;

    stalled.store(true, Ordering::SeqCst);
    // Long enough for a claim to be in flight when the runtime stops.
    tokio::time::sleep(CLAIM_INTERVAL * 2).await;
    let report = instance.runtime.shutdown().await.unwrap();
    assert!(!report.deadline_expired, "{report:?}");
    assert!(report.unfinished_accounts.is_empty(), "{report:?}");
    let leases = report.accounts[&ACCOUNT];
    assert_eq!((leases.abandoned, leases.task_died), (0, false));
    assert!(leases.released >= 1, "{leases:?}");
}

/// A weighted limit is divided by the quotes the account's principals
/// actually present. The heaviest quote a principal could present here is
/// more than half the bucket's capacity, so a share sized to hold that could
/// be held by one instance only, and the other would refuse everything while
/// the fleet used a fraction of the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_weighted_fleet_limit_is_divided_by_the_quotes_presented() {
    // A hundred items a request could cost a hundred units of a capacity of
    // a hundred and fifty. Every request here costs one.
    let store = store_limited(
        ResolvedLimits::new(100)
            .with_weighted_rate(u64::from(RATE), 150)
            .with_limit_scope(LimitScope::Fleet),
    );
    let clock = clock();
    let mut first = Instance::start(&store, &clock).await;
    let mut second = Instance::start(&store, &clock).await;
    // Three tenths of the limit each.
    let rate = u64::from(RATE) * 3 / 10;

    paced(
        &mut [(&mut first, rate), (&mut second, rate)],
        Duration::from_millis(1_500),
    )
    .await;
    let tally = paced(
        &mut [(&mut first, rate), (&mut second, rate)],
        Duration::from_secs(2),
    )
    .await;
    for (name, (offered, refused)) in ["first", "second"].iter().zip(&tally) {
        assert!(*offered > 0, "the {name} instance was offered traffic");
        assert!(
            refused * 50 <= *offered,
            "the {name} instance was refused {refused} of {offered} under the limit"
        );
    }

    first.runtime.shutdown().await.unwrap();
    second.runtime.shutdown().await.unwrap();
}

/// A flaky allocator: it answers until `down` is set.
fn failing_when(store: &Arc<MemoryStore>, down: &Arc<AtomicBool>) -> Arc<dyn ShareAllocator> {
    Arc::new(
        DelegatingStore::wrapping(Arc::clone(store)).on_claim_shares({
            let down = Arc::clone(down);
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
    )
}

/// One instance loses the allocator while the other keeps it. While the
/// cut-off instance's grant stands it enforces its last share. Once the
/// grant has lapsed the allocator is free to give that share to the instance
/// that can still claim, and does: so from the lapse the cut-off instance
/// serves nothing, and the fleet never serves the limit and that share
/// again. When its claims are answered it is divided back in.
#[tokio::test(start_paused = true)]
async fn an_instance_that_cannot_claim_stops_serving_when_its_grant_lapses() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let mut healthy = Instance::start(&store, &clock).await;
    let mut cut_off = Instance::start_claiming(&store, failing_when(&store, &down), &clock).await;
    let (a, b) = settle(&mut healthy, &mut cut_off).await;
    assert_eq!(a + b, 4);
    assert!(b >= 1, "the instance that will be cut off holds a share");

    down.store(true, Ordering::SeqCst);
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    let failed = failures(&cut_off);
    wait(|| failures(&cut_off) >= failed + 3).await;
    assert_eq!(cut_off.saturate(), b, "its grant stands: its last share");
    assert_eq!(cut_off.handle.report().shares.accounts_fenced, 0);

    // The grant lapses. The allocator still reserves the share through its
    // grace, and the instance has already stopped enforcing it.
    clock.advance(SignedDuration::from_secs(11));
    let failed = failures(&cut_off);
    wait(|| failures(&cut_off) >= failed + 2).await;
    assert_eq!(cut_off.saturate(), 0, "nothing backs its share any longer");
    assert_eq!(cut_off.request(), Err(DenyReason::ConcurrencyLimited));
    assert_eq!(cut_off.handle.report().shares.accounts_fenced, 1);

    // Past the grace the healthy instance is granted the whole limit, and
    // the fleet serves the limit once: four, not four and the lapsed share.
    clock.advance(SignedDuration::from_secs(3_600));
    let mut served = 0;
    for _ in 0..6 {
        healthy.rounds(1).await;
        served = healthy.saturate();
    }
    assert_eq!(served, 4);
    assert_eq!(healthy.handle.report().shares.accounts_pending, 0);
    let failed = failures(&cut_off);
    wait(|| failures(&cut_off) >= failed + 2).await;
    assert_eq!(cut_off.saturate(), 0);

    // Its claims are answered again: it is no longer fenced, and the two
    // settle on the limit between them.
    down.store(false, Ordering::SeqCst);
    cut_off.rounds(1).await;
    assert_eq!(cut_off.handle.report().shares.accounts_fenced, 0);
    let (a, b) = settle(&mut healthy, &mut cut_off).await;
    assert_eq!(a + b, 4);
    assert!(b >= 1, "it serves again");

    healthy.runtime.shutdown().await.unwrap();
    cut_off.runtime.shutdown().await.unwrap();
}

/// An instance that has never been answered serves against the published
/// limit, for one share lifetime from its first claim and no longer: an
/// allocator that is never reached does not leave every instance serving the
/// whole limit for good.
#[tokio::test(start_paused = true)]
async fn an_instance_never_answered_stops_serving_after_one_share_lifetime() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(true));
    let mut instance = Instance::start_claiming(&store, failing_when(&store, &down), &clock).await;
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    wait(|| failures(&instance) >= 3).await;
    assert_eq!(
        instance.saturate(),
        4,
        "the published limit, while it waits"
    );
    assert_eq!(instance.handle.report().shares.accounts_fenced, 0);

    clock.advance(SignedDuration::from_secs(11));
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 2).await;
    assert_eq!(instance.saturate(), 0);
    assert_eq!(instance.handle.report().shares.accounts_fenced, 1);

    down.store(false, Ordering::SeqCst);
    instance.rounds(2).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, 0);
    assert_eq!(instance.saturate(), 4);

    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_lapse_counts_every_refusal_but_requests_only_one_slot_on_recovery() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let wanted = Arc::new(Mutex::new(Vec::new()));
    let recording = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let down = Arc::clone(&down);
        let wanted = Arc::clone(&wanted);
        move |store, holder, claims, ttl, now| {
            let failed = down.load(Ordering::SeqCst);
            if !failed {
                wanted.lock().unwrap().push(claims[0].demand.concurrency);
            }
            async move {
                if failed {
                    return Err(ShareError::Storage(StoreError("partitioned".into())));
                }
                store.claim_shares(holder, &claims, ttl, now).await
            }
        }
    });
    let mut instance = Instance::start_claiming(&store, Arc::new(recording), &clock).await;
    assert!(instance.serve());
    instance.rounds(2).await;
    down.store(true, Ordering::SeqCst);
    clock.advance(SignedDuration::from_secs(11));
    wait(|| instance.handle.report().shares.accounts_fenced == 1).await;
    for _ in 0..500 {
        assert_eq!(
            instance.request_at(clock.now()),
            Err(DenyReason::ConcurrencyLimited)
        );
    }
    wanted.lock().unwrap().clear();
    down.store(false, Ordering::SeqCst);
    instance.rounds(1).await;
    assert_eq!(instance.handle.report().shares.refused.concurrency, 500);
    assert_eq!(wanted.lock().unwrap().first(), Some(&1));
    instance.request_at(clock.now()).unwrap();
    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

/// Slots wanted together are remembered until a claim that reports them is
/// answered. A claim that fails has reported nothing, and the reading it
/// took must not be lost with it.
#[tokio::test(start_paused = true)]
async fn slots_wanted_together_survive_a_claim_that_fails() {
    let store = store_with(2, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let wanted = Arc::new(Mutex::new(Vec::<u64>::new()));
    let allocator: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let (down, wanted) = (Arc::clone(&down), Arc::clone(&wanted));
            move |store, holder, claims, ttl, now| {
                let (down, wanted) = (Arc::clone(&down), Arc::clone(&wanted));
                async move {
                    if down.load(Ordering::SeqCst) {
                        return Err(ShareError::Storage(StoreError("partitioned".into())));
                    }
                    wanted
                        .lock()
                        .unwrap()
                        .extend(claims.iter().map(|claim| claim.demand.concurrency));
                    store.claim_shares(holder, &claims, ttl, now).await
                }
            }
        }),
    );
    let mut other = Instance::start(&store, &clock).await;
    let mut instance = Instance::start_claiming(&store, allocator, &clock).await;
    assert_eq!(settle(&mut other, &mut instance).await, (1, 1));
    // One request at a time, until one slot is what it reports wanting and
    // one slot is its share.
    for _ in 0..80 {
        other.saturate();
        instance.finish();
        assert_eq!(instance.request(), Ok(()));
        other.rounds(1).await;
        instance.rounds(1).await;
    }
    assert_eq!(wanted.lock().unwrap().last(), Some(&1));
    instance.finish();

    // Two arrive together while its claims fail: one is served, one is
    // refused, and both are gone before any claim is answered.
    down.store(true, Ordering::SeqCst);
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    let failed = failures(&instance);
    wait(|| failures(&instance) > failed).await;
    assert_eq!(instance.request(), Ok(()));
    assert_eq!(instance.request(), Err(DenyReason::ConcurrencyLimited));
    instance.finish();
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 3).await;

    // The first claim that is answered says two were wanted.
    wanted.lock().unwrap().clear();
    down.store(false, Ordering::SeqCst);
    instance.rounds(1).await;
    assert_eq!(wanted.lock().unwrap().first(), Some(&2));
    // Once heard it is not said again: one request at a time is one slot.
    for _ in 0..80 {
        other.saturate();
        instance.finish();
        assert_eq!(instance.request(), Ok(()));
        other.rounds(1).await;
        instance.rounds(1).await;
    }
    assert_eq!(wanted.lock().unwrap().last(), Some(&1));
    instance.finish();

    other.finish();
    other.runtime.shutdown().await.unwrap();
    instance.runtime.shutdown().await.unwrap();
}

fn store_with_two_batches() -> (Arc<MemoryStore>, AccountId) {
    let accounts = tollgate_store::MAX_SHARE_CLAIMS as u128 + 1;
    let last = AccountId(accounts);
    let store = store_with(4, LimitScope::Fleet);
    for account in 2..=accounts {
        store.create_account(AccountConfig {
            account_id: AccountId(account),
            initial_balance: CostUnits(1_000),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        });
        let snapshot = AccountSnapshot::builder(
            AccountId(account),
            Generation(1),
            AccountStatus::Active,
            t(100_000),
            PermissionBits::bit(0),
            limits(4, LimitScope::Fleet),
            Arc::new(
                CostTable::builder(CostUnits(0), CostUnits(0))
                    .weight(&Op, CostUnits(1))
                    .build(),
            ),
        )
        .build();
        store
            .publish_snapshot(
                Principal(1_000 + account),
                PublishableSnapshot::try_new(Arc::new(snapshot)).unwrap(),
            )
            .unwrap();
    }
    (store, last)
}

#[tokio::test(start_paused = true)]
async fn a_retry_keeps_the_batch_budget_after_a_shortened_wait() {
    let (store, last) = store_with_two_batches();
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let down = Arc::clone(&down);
        move |store, holder, claims, ttl, now| {
            let failed = down.load(Ordering::SeqCst);
            async move {
                if failed {
                    return Err(ShareError::Storage(StoreError("partitioned".into())));
                }
                tokio::time::sleep(Duration::from_millis(6)).await;
                store.claim_shares(holder, &claims, ttl, now).await
            }
        }
    });
    let mut cfg = config();
    cfg.shares.share_ttl = CLAIM_INTERVAL * 2;
    let instance = Instance::start_with(&store, Arc::new(allocator), &clock, cfg).await;
    wait(|| instance.handle.report().shares.accounts == last.0 as u64).await;
    instance.rounds(2).await;
    down.store(true, Ordering::SeqCst);
    clock.advance(SignedDuration::from_millis(25));
    wait(|| instance.handle.report().shares.consecutive_claim_failures >= 2).await;
    down.store(false, Ordering::SeqCst);
    tokio::time::timeout(CLAIM_INTERVAL * 2, instance.rounds(1))
        .await
        .unwrap();
    assert_eq!(
        instance.handle.report().shares.consecutive_claim_failures,
        0
    );
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn another_batch_attesting_a_shrink_cannot_erase_an_unreported_peak() {
    let (store, last) = store_with_two_batches();
    let clock = clock();
    let fail_once = Arc::new(AtomicBool::new(false));
    let wanted = Arc::new(Mutex::new(Vec::new()));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let fail_once = Arc::clone(&fail_once);
        let wanted = Arc::clone(&wanted);
        move |store, holder, claims, ttl, now| {
            let failed = claims[0].account == last && fail_once.swap(false, Ordering::SeqCst);
            if claims[0].account == last && !failed {
                wanted.lock().unwrap().push(claims[0].demand.concurrency);
            }
            async move {
                if failed {
                    return Err(ShareError::Storage(StoreError("lost measurement".into())));
                }
                store.claim_shares(holder, &claims, ttl, now).await
            }
        }
    });
    let mut instance = Instance::start_claiming(&store, Arc::new(allocator), &clock).await;
    wait(|| instance.handle.report().shares.accounts == last.0 as u64).await;
    // The first account will surrender its slot on its fourth quiet reading.
    assert!(instance.serve());
    instance.rounds(4).await;
    let mut work = Vec::new();
    for _ in 0..3 {
        work.push(
            instance
                .handle
                .begin(
                    Principal(1_000 + last.0),
                    PermissionBits::bit(0),
                    clock.now(),
                )
                .unwrap()
                .admit(
                    &[(Op, 1)],
                    instance.handle.recorder().try_reserve().unwrap(),
                    clock.now(),
                )
                .unwrap(),
        );
    }
    drop(work);
    wanted.lock().unwrap().clear();
    fail_once.store(true, Ordering::SeqCst);
    instance.rounds(2).await;
    // The immediate attestation repeated the old demand. Only the next
    // measured claim could carry the three requests that finished together.
    assert_eq!(&*wanted.lock().unwrap(), &[0, 3]);
    instance.runtime.shutdown().await.unwrap();
}

/// An instance serving more accounts than one claim carries sends several
/// batches. One that fails says nothing of the batches answered before it:
/// their grants were renewed, and they are not fenced when the failing
/// batch's lapse.
#[tokio::test(start_paused = true)]
async fn a_failed_batch_does_not_fence_the_accounts_of_an_answered_one() {
    let (store, last) = store_with_two_batches();
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let stall_last = Arc::new(AtomicBool::new(false));
    let fail_first = Arc::new(AtomicBool::new(false));
    let allocator: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let down = Arc::clone(&down);
            let stall_last = Arc::clone(&stall_last);
            let fail_first = Arc::clone(&fail_first);
            move |store, holder, claims, ttl, now| {
                let down = Arc::clone(&down);
                let stall = stall_last.load(Ordering::SeqCst) && claims[0].account == last;
                let failing = if fail_first.load(Ordering::SeqCst) {
                    ACCOUNT
                } else {
                    last
                };
                async move {
                    if stall {
                        std::future::pending::<()>().await;
                    }
                    if down.load(Ordering::SeqCst)
                        && claims.iter().any(|claim| claim.account == failing)
                    {
                        return Err(ShareError::Storage(StoreError("partitioned".into())));
                    }
                    store.claim_shares(holder, &claims, ttl, now).await
                }
            }
        }),
    );
    let mut cfg = config();
    cfg.shares.share_ttl = CLAIM_INTERVAL * 2;
    let mut instance = Instance::start_with(&store, allocator, &clock, cfg).await;
    let every = last.0 as u64;
    for _ in 0..600 {
        if instance.handle.report().shares.accounts == every {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(instance.handle.report().shares.accounts, every);
    instance.rounds(2).await;

    // The last batch never returns, and its configured timeout alone
    // exceeds a TTL. Keep advancing both clocks across several renewals.
    stall_last.store(true, Ordering::SeqCst);
    for _ in 0..120 {
        tokio::time::sleep(Duration::from_millis(1)).await;
        clock.advance(SignedDuration::from_millis(1));
        assert_eq!(instance.request_at(clock.now()), Ok(()));
        instance.finish();
    }
    assert_eq!(instance.handle.readiness(clock.now()).fenced_accounts, 1);
    stall_last.store(false, Ordering::SeqCst);
    instance.rounds(2).await;

    down.store(true, Ordering::SeqCst);
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 2).await;
    // Every grant from before the failures lapses. The first batch is still
    // being answered, so its accounts' grants are renewed.
    clock.advance(SignedDuration::from_secs(11));
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 2).await;
    assert_eq!(
        instance.handle.report().shares.accounts_fenced,
        1,
        "only the account whose own claim went unanswered"
    );
    assert_eq!(instance.saturate(), 4, "an account of the answered batch");

    // Now the first batch fails every time. The independent last
    // account must recover and remain renewed past another lifetime.
    fail_first.store(true, Ordering::SeqCst);
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 3).await;
    clock.advance(SignedDuration::from_secs(11));
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 3).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, every - 1);
    let probe = instance.handle.readiness(clock.now());
    assert_eq!(probe.fenced_accounts, every as usize - 1);
    assert!(probe.is_ready(), "{probe:?}");

    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

/// The lapse of a grant is enforced where requests are admitted, from the
/// time each request states. It does not wait for the claiming task: a
/// request stamped after the lapse is refused while every claim is still
/// being answered and nothing has failed.
#[tokio::test(start_paused = true)]
async fn a_request_after_its_grants_lapse_is_refused_whatever_the_claiming_task_is_doing() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut instance = Instance::start(&store, &clock).await;
    assert_eq!(instance.request(), Ok(()));
    instance.rounds(2).await;
    instance.finish();
    assert_eq!(instance.handle.report().shares.claim_failures, 0);

    // Grants are for ten seconds from the control plane's clock, which
    // stands at a hundred.
    assert_eq!(instance.request_at(t(109)), Ok(()));
    instance.finish();
    assert_eq!(
        instance.request_at(t(110)),
        Err(DenyReason::ConcurrencyLimited)
    );
    assert_eq!(
        instance.request_at(t(500)),
        Err(DenyReason::ConcurrencyLimited)
    );
    // The control plane's clock moves on and the grant is renewed: that
    // instant is inside it.
    clock.advance(SignedDuration::from_secs(400));
    instance.rounds(2).await;
    assert_eq!(instance.request_at(t(500)), Ok(()));
    assert_eq!(instance.handle.report().shares.claim_failures, 0);

    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

/// A fence stops new work and revokes none. A request already running on an
/// instance when its grant lapses keeps its slot until it finishes, and the
/// allocator, which cannot see it, grants the whole ceiling elsewhere once
/// the grace is over. So the fleet can hold the ceiling and the work that
/// was in flight on the fenced instance at the lapse: that much, no more,
/// and only until that work finishes.
#[tokio::test(start_paused = true)]
async fn work_in_flight_on_a_fenced_instance_is_the_most_the_ceiling_is_passed_by() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let mut healthy = Instance::start(&store, &clock).await;
    let mut cut_off = Instance::start_claiming(&store, failing_when(&store, &down), &clock).await;
    let (a, b) = settle(&mut healthy, &mut cut_off).await;
    assert_eq!(a + b, 4);
    assert!(b >= 1);

    // The cut-off instance holds its share's worth of requests open across
    // the lapse and the whole of the grace.
    down.store(true, Ordering::SeqCst);
    assert_eq!(cut_off.held.len(), b);
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    clock.advance(SignedDuration::from_secs(3_700));
    let failed = failures(&cut_off);
    wait(|| failures(&cut_off) >= failed + 2).await;
    assert_eq!(cut_off.handle.report().shares.accounts_fenced, 1);
    assert_eq!(
        cut_off.request(),
        Err(DenyReason::ConcurrencyLimited),
        "it takes no new work"
    );
    assert_eq!(cut_off.held.len(), b, "and the work it had is not revoked");

    let mut served = 0;
    for _ in 0..8 {
        healthy.rounds(1).await;
        served = healthy.saturate();
    }
    assert_eq!(served, 4, "the allocator has granted the whole ceiling");
    // The bound: the ceiling, and what was in flight at the lapse.
    assert_eq!(healthy.held.len() + cut_off.held.len(), 4 + b);

    // It lasts until that work finishes, and cannot be renewed: the fenced
    // instance admits nothing in its place.
    cut_off.finish();
    assert_eq!(cut_off.request(), Err(DenyReason::ConcurrencyLimited));
    assert_eq!(healthy.held.len() + cut_off.held.len(), 4);

    healthy.finish();
    healthy.runtime.shutdown().await.unwrap();
    cut_off.runtime.shutdown().await.unwrap();
}

/// An account that was not claimed for while its grant lapsed, because it
/// was suspended, is waited for when it returns as a new account is: served,
/// for one share lifetime, and not refused on the strength of a grant that
/// lapsed while nobody was asking.
#[tokio::test(start_paused = true)]
async fn an_account_that_returns_after_its_grant_lapsed_is_waited_for_like_a_new_one() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let mut instance = Instance::start_claiming(&store, failing_when(&store, &down), &clock).await;
    assert_eq!(instance.request(), Ok(()));
    instance.rounds(2).await;
    instance.finish();

    store
        .set_account_status(ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 0).await;
    // Its grant lapses while it is away, and the allocator cannot be reached
    // when it comes back.
    clock.advance(SignedDuration::from_secs(11));
    down.store(true, Ordering::SeqCst);
    store
        .set_account_status(ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 1).await;
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 2).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, 0);
    assert_eq!(instance.request_at(clock.now()), Ok(()));
    instance.finish();

    // One share lifetime, and no more.
    clock.advance(SignedDuration::from_secs(11));
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 2).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, 1);
    assert_eq!(
        instance.request_at(clock.now()),
        Err(DenyReason::ConcurrencyLimited)
    );

    // An account no longer claimed for is no longer reported fenced.
    store
        .set_account_status(ACCOUNT, AccountStatus::Suspended)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 0).await;
    wait(|| instance.handle.report().shares.accounts_fenced == 0).await;

    // The old zero ceiling must be removed on resumption.
    store
        .set_account_status(ACCOUNT, AccountStatus::Active)
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 1).await;
    let failed = failures(&instance);
    wait(|| failures(&instance) > failed).await;
    assert_eq!(instance.request_at(clock.now()), Ok(()));
    instance.finish();

    instance.runtime.shutdown().await.unwrap();
}

/// An account the allocator says it does not divide is bounded on each
/// instance alone. Nothing of it was granted, so nothing of it lapses: it is
/// served through an outage of any length.
#[tokio::test(start_paused = true)]
async fn an_account_the_allocator_does_not_divide_is_never_fenced() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let undivided: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
            let down = Arc::clone(&down);
            move |_store, _holder, claims, _ttl, _now| {
                let down = Arc::clone(&down);
                async move {
                    if down.load(Ordering::SeqCst) {
                        return Err(ShareError::Storage(StoreError("partitioned".into())));
                    }
                    Ok(claims
                        .iter()
                        .map(|claim| ShareOutcome {
                            account: claim.account,
                            answer: ShareAnswer::Unshared,
                        })
                        .collect())
                }
            }
        }),
    );
    let mut instance = Instance::start_claiming(&store, undivided, &clock).await;
    assert_eq!(instance.request(), Ok(()));
    instance.rounds(3).await;
    instance.finish();

    down.store(true, Ordering::SeqCst);
    clock.advance(SignedDuration::from_secs(3_600));
    let failures = |instance: &Instance| instance.handle.report().shares.claim_failures;
    let failed = failures(&instance);
    wait(|| failures(&instance) >= failed + 3).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, 0);
    assert_eq!(instance.request_at(clock.now()), Ok(()));

    instance.finish();
    // A later return to fleet scope gets one TTL, even if the last
    // successful answer before the gap was Unshared.
    store
        .set_account_limits(ACCOUNT, limits(4, LimitScope::Instance).account_limits())
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 0).await;
    store
        .set_account_limits(ACCOUNT, limits(4, LimitScope::Fleet).account_limits())
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.accounts == 1).await;
    clock.advance(SignedDuration::from_secs(11));
    wait(|| instance.handle.report().shares.accounts_fenced == 1).await;
    assert_eq!(
        instance.request_at(clock.now()),
        Err(DenyReason::ConcurrencyLimited)
    );
    instance.runtime.shutdown().await.unwrap();
}

/// A grant with next to no life left is claimed for sooner, but not without
/// limit: sixteen times as often as configured at the most. A lifetime that
/// reads as almost nothing is as likely a clock that disagrees as a policy,
/// and the answer to neither is a claim every millisecond.
#[tokio::test(start_paused = true)]
async fn a_grant_with_almost_no_life_left_is_not_claimed_for_without_limit() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let fleeting: Arc<dyn ShareAllocator> = Arc::new(
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares(
            move |store, holder, claims, ttl, now| async move {
                let mut outcomes = store.claim_shares(holder, &claims, ttl, now).await?;
                for outcome in &mut outcomes {
                    if let ShareAnswer::Granted(grant) = &mut outcome.answer {
                        grant.expires_at = now + SignedDuration::from_millis(200);
                    }
                }
                Ok(outcomes)
            },
        ),
    );
    let config = InstanceRuntimeConfig {
        shares: ShareClaimConfig {
            claim_interval: Duration::from_secs(4),
            share_ttl: Duration::from_secs(10),
            claim_timeout: Duration::from_millis(100),
        },
        ..config()
    };
    let mut instance = Instance::start_with(&store, fleeting, &clock, config).await;
    assert_eq!(instance.request(), Ok(()));
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(instance.handle.report().shares.accounts_short_lived, 1);

    // Every quarter of a second: a sixteenth of four seconds.
    let claims = instance.claims();
    tokio::time::sleep(Duration::from_secs(100)).await;
    let claimed = instance.claims() - claims;
    assert!(
        (380..=420).contains(&claimed),
        "{claimed} claims in a hundred seconds"
    );

    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_keeps_undrained_slots_reserved_until_expiry() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let mut instance = Instance::start(&store, &clock).await;
    assert_eq!(instance.saturate(), 4);
    instance.rounds(3).await;
    instance.runtime.shutdown().await.unwrap();
    let claim = ShareClaim {
        account: ACCOUNT,
        sequence: 1,
        enforcing: tollgate_core::LimitShare::ZERO,
        demand: tollgate_store::ShareDemand {
            concurrency: 4,
            ..Default::default()
        },
    };
    let answer = store
        .claim_shares(
            HolderId(999),
            &[claim],
            SignedDuration::from_secs(10),
            clock.now(),
        )
        .await
        .unwrap();
    let ShareAnswer::Granted(grant) = answer[0].answer else {
        panic!("expected fleet grant")
    };
    assert_eq!(grant.share.concurrency, 0);
    assert!(grant.pending.concurrency);
    drop(instance.held);
    clock.advance(SignedDuration::from_secs(3700));
    let answer = store
        .claim_shares(
            HolderId(999),
            &[ShareClaim {
                sequence: 2,
                ..claim
            }],
            SignedDuration::from_secs(10),
            clock.now(),
        )
        .await
        .unwrap();
    let ShareAnswer::Granted(grant) = answer[0].answer else {
        panic!("expected fleet grant")
    };
    assert_eq!(grant.share.concurrency, 4);
}

#[tokio::test(start_paused = true)]
async fn a_fleet_scope_without_limits_stays_usable_past_lapse() {
    let store = store_limited(ResolvedLimits::new(100).with_limit_scope(LimitScope::Fleet));
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let mut instance = Instance::start_claiming(&store, failing_when(&store, &down), &clock).await;
    instance.rounds(2).await;
    down.store(true, Ordering::SeqCst);
    clock.advance(SignedDuration::from_secs(11));
    wait(|| instance.handle.report().shares.consecutive_claim_failures >= 2).await;
    let readiness = instance.handle.readiness(clock.now());
    assert!(readiness.is_ready());
    assert_eq!(readiness.fenced_accounts, 0);
    assert_eq!(instance.handle.report().shares.accounts_fenced, 0);
    assert_eq!(instance.request_at(clock.now()), Ok(()));
    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

/// An allocator whose release takes `delay`.
struct SlowRelease {
    store: Arc<MemoryStore>,
    delay: Duration,
}

#[async_trait::async_trait]
impl ShareAllocator for SlowRelease {
    async fn claim_shares(
        &self,
        holder: HolderId,
        claims: &[ShareClaim],
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Vec<ShareOutcome>, ShareError> {
        self.store.claim_shares(holder, claims, ttl, now).await
    }

    async fn release_shares(&self, holder: HolderId) -> Result<(), ShareError> {
        tokio::time::sleep(self.delay).await;
        self.store.release_shares(holder).await
    }
}

/// Shutting down waits for the release, for as long as it is allowed: by
/// the time the runtime has stopped, what it held is free. A release that
/// takes most of its allowance is still a release.
#[tokio::test(start_paused = true)]
async fn a_shutdown_has_returned_the_shares_by_the_time_it_is_over() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    // A claim is allowed a hundred milliseconds, and the release two.
    let slow: Arc<dyn ShareAllocator> = Arc::new(SlowRelease {
        store: Arc::clone(&store),
        delay: Duration::from_millis(150),
    });
    let mut instance = Instance::start_claiming(&store, slow, &clock).await;
    for _ in 0..4 {
        assert_eq!(instance.saturate(), 4);
        instance.rounds(1).await;
    }
    instance.finish();
    instance.runtime.shutdown().await.unwrap();

    // No time passes: another holder is granted everything at once.
    let claim = ShareClaim {
        account: ACCOUNT,
        sequence: 1,
        enforcing: tollgate_core::LimitShare::ZERO,
        demand: tollgate_store::ShareDemand {
            concurrency: 4,
            ..Default::default()
        },
    };
    let outcomes = store
        .claim_shares(
            HolderId(999),
            &[claim],
            SignedDuration::from_secs(10),
            clock.now(),
        )
        .await
        .unwrap();
    let ShareAnswer::Granted(grant) = outcomes[0].answer else {
        panic!("the account is fleet-scoped");
    };
    assert_eq!(grant.share.concurrency, 4);
    assert!(!grant.pending.any());
}

#[tokio::test(start_paused = true)]
async fn expired_share_answers_are_failed_renewals() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let expired = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares(
        move |store, holder, claims, ttl, now| async move {
            let mut answers = store.claim_shares(holder, &claims, ttl, now).await?;
            for outcome in &mut answers {
                if let ShareAnswer::Granted(grant) = &mut outcome.answer {
                    grant.expires_at = now;
                }
            }
            Ok(answers)
        },
    );
    let instance = Instance::start_claiming(&store, Arc::new(expired), &clock).await;
    wait(|| instance.handle.report().shares.claim_failures >= 3).await;
    let stats = instance.handle.report().shares;
    assert_eq!(stats.claims, 0);
    assert_eq!(stats.consecutive_claim_failures, stats.claim_failures);
    assert_eq!(stats.accounts_short_lived, 1);
    clock.advance(SignedDuration::from_secs(11));
    wait(|| instance.handle.report().shares.accounts_fenced == 1).await;
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn readiness_tracks_share_lapse_at_probe_time_and_recovers_on_renewal() {
    for tracking in [
        TrackedPrincipals::Fixed(vec![PRINCIPAL]),
        TrackedPrincipals::All { seed: vec![] },
    ] {
        let store = store_with(4, LimitScope::Fleet);
        let clock = clock();
        let down = Arc::new(AtomicBool::new(false));
        let mut cfg = config();
        cfg.snapshots.principals = tracking;
        let instance = Instance::start_with(&store, failing_when(&store, &down), &clock, cfg).await;
        instance.rounds(2).await;
        down.store(true, Ordering::SeqCst);
        let now = clock.now();
        let lapse = now + SignedDuration::from_secs(10);
        assert!(instance.handle.readiness(now).is_ready());
        let probe = instance.handle.readiness(lapse);
        assert_eq!(probe.fenced_accounts, 1);
        assert_eq!(probe.unfundable_accounts, 0);
        assert!(!probe.is_ready());
        clock.advance(SignedDuration::from_secs(10));
        wait(|| instance.handle.report().shares.accounts_fenced == 1).await;
        down.store(false, Ordering::SeqCst);
        instance.rounds(2).await;
        assert!(instance.handle.readiness(lapse).is_ready());
        instance.runtime.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_large_share_timeout_cannot_overflow_shutdown() {
    let store = store_with(4, LimitScope::Instance);
    let clock = clock();
    let mut cfg = config();
    cfg.shares.claim_timeout = Duration::from_secs(5_000_000_000_000_000_000);
    if tokio::time::Instant::now()
        .checked_add(cfg.shares.claim_timeout)
        .is_some()
    {
        let instance = Instance::start_with(&store, store.clone(), &clock, cfg).await;
        instance.runtime.shutdown().await.unwrap();
    }
}

/// Let the allocator advance a revision well before the next scheduled
/// refresh. Keep work open throughout both kinds of transition.
#[tokio::test(start_paused = true)]
async fn a_busy_rate_holder_keeps_deferred_grants_and_surrenders_superseded_rates() {
    let store = store_limited(rate_limited());
    let clock = clock();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let observed = Arc::clone(&observed);
        move |store, holder, claims, ttl, now| {
            let observed = Arc::clone(&observed);
            async move {
                let answers = store.claim_shares(holder, &claims, ttl, now).await?;
                if let ShareAnswer::Granted(grant) = answers[0].answer {
                    observed.lock().unwrap().push((claims[0].enforcing, grant));
                }
                Ok(answers)
            }
        }
    });
    let mut cfg = config();
    cfg.snapshots.refresh_interval = Duration::from_millis(200);
    // Suppress push delivery so the production refresh timer determines
    // when each new policy becomes visible, just as over polling HTTP.
    let (quiet, _) = tokio::sync::broadcast::channel(1);
    let source =
        DelegatingStore::wrapping(Arc::clone(&store)).on_subscribe(move |_| quiet.subscribe());
    let (runtime, handle) = InstanceRuntime::spawn(
        Arc::new(source),
        store.clone(),
        Arc::new(allocator),
        store.clone(),
        clock.clone(),
        cfg,
    )
    .unwrap();
    let mut instance = Instance {
        runtime,
        handle,
        held: Vec::new(),
    };
    wait(|| instance.handle.readiness(clock.now()).is_ready()).await;
    instance.rounds(2).await;
    let change = |rate| {
        ResolvedLimits::new(100)
            .with_request_rate(
                NonZeroU32::new(rate).unwrap(),
                NonZeroU32::new(1000).unwrap(),
            )
            .with_limit_scope(LimitScope::Fleet)
            .account_limits()
    };
    // No previous reservation. Revision 2 can grant immediately even
    // though the instance still serves revision 1.
    store
        .set_account_limits(ACCOUNT, change(100))
        .await
        .unwrap();
    instance.request().unwrap();
    instance.rounds(2).await;
    {
        let claims = observed.lock().unwrap();
        let (enforcing, answer) = claims.last().unwrap();
        assert_eq!(answer.limits_revision, 2);
        assert_eq!(answer.share.requests.rate(), 100);
        assert_eq!(enforcing.requests.rate(), 100);
        assert_eq!(enforcing.concurrency, 0);
    }
    while instance.claims() < 13 {
        instance.request().unwrap();
        instance.rounds(1).await;
    }
    store.set_account_limits(ACCOUNT, change(50)).await.unwrap();
    for _ in 0..15 {
        if instance.held.len() > 1 {
            instance.held.pop();
        }
        instance.request().unwrap();
        instance.rounds(1).await;
    }
    {
        let claims = observed.lock().unwrap();
        assert!(
            claims
                .iter()
                .any(|(_, grant)| grant.limits_revision == 3 && grant.pending.requests)
        );
        let (_, answer) = claims.last().unwrap();
        assert_eq!(answer.limits_revision, 3);
        assert_eq!(answer.share.requests.rate(), 50);
        assert!(!answer.pending.requests);
    }
    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

/// With no gap in eligibility, the new revision itself has to end the
/// exemption from grant expiry.
#[tokio::test(start_paused = true)]
async fn unshared_expires_on_a_new_fleet_revision_without_a_gap() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let down = Arc::new(AtomicBool::new(false));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let down = Arc::clone(&down);
        move |_, _, claims, _, _| {
            let down = Arc::clone(&down);
            async move {
                if down.load(Ordering::SeqCst) {
                    return Err(ShareError::Storage(StoreError("partitioned".into())));
                }
                Ok(vec![ShareOutcome {
                    account: claims[0].account,
                    answer: ShareAnswer::Unshared,
                }])
            }
        }
    });
    let instance = Instance::start_claiming(&store, Arc::new(allocator), &clock).await;
    instance.rounds(2).await;
    down.store(true, Ordering::SeqCst);
    store
        .set_account_limits(ACCOUNT, limits(5, LimitScope::Fleet).account_limits())
        .await
        .unwrap();
    wait(|| instance.handle.report().shares.claim_failures >= 5).await;
    assert_eq!(instance.handle.report().shares.accounts, 1);
    clock.advance(SignedDuration::from_secs(11));
    wait(|| instance.handle.report().shares.accounts_fenced == 1).await;
    assert_eq!(instance.handle.readiness(clock.now()).fenced_accounts, 1);
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_shrink_to_zero_is_reported_and_attested_before_the_next_interval() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let shrink = Arc::new(AtomicBool::new(false));
    let observed = Arc::new(Mutex::new(Vec::new()));
    let allocator = DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares({
        let shrink = Arc::clone(&shrink);
        let observed = Arc::clone(&observed);
        move |store, holder, claims, ttl, now| {
            let shrink = Arc::clone(&shrink);
            let observed = Arc::clone(&observed);
            async move {
                let mut answers = store.claim_shares(holder, &claims, ttl, now).await?;
                if shrink.load(Ordering::SeqCst) {
                    observed
                        .lock()
                        .unwrap()
                        .push((tokio::time::Instant::now(), claims[0].enforcing.concurrency));
                    if let ShareAnswer::Granted(grant) = &mut answers[0].answer {
                        grant.share.concurrency = 0;
                        grant.pending.concurrency = false;
                    }
                }
                Ok(answers)
            }
        }
    });
    let mut instance = Instance::start_claiming(&store, Arc::new(allocator), &clock).await;
    instance.request().unwrap();
    instance.rounds(2).await;
    assert_eq!(instance.handle.report().shares.accounts_without_share, 0);
    let changes = instance.handle.report().shares.share_changes;
    shrink.store(true, Ordering::SeqCst);
    instance.rounds(2).await;
    {
        let claims = observed.lock().unwrap();
        assert_eq!(claims[0].1, 4);
        assert_eq!(claims[1].1, 1, "only the in-flight request is retained");
        assert!(claims[1].0 - claims[0].0 < CLAIM_INTERVAL);
    }
    let stats = instance.handle.report().shares;
    assert_eq!(stats.accounts_without_share, 1);
    assert_eq!(stats.share_changes, changes + 1);
    assert!(!instance.handle.readiness(clock.now()).is_ready());
    assert_eq!(instance.request(), Err(DenyReason::ConcurrencyLimited));
    instance.finish();
    instance.runtime.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_reply_for_a_different_account_leaves_the_claim_unanswered() {
    let store = store_with(4, LimitScope::Fleet);
    let clock = clock();
    let allocator =
        DelegatingStore::wrapping(Arc::clone(&store)).on_claim_shares(|_, _, _, _, _| async move {
            Ok(vec![ShareOutcome {
                account: AccountId(2),
                answer: ShareAnswer::Unshared,
            }])
        });
    let instance = Instance::start_claiming(&store, Arc::new(allocator), &clock).await;
    tokio::time::sleep(CLAIM_INTERVAL * 3).await;
    let stats = instance.handle.report().shares;
    assert!(stats.claim_failures >= 2);
    assert_eq!(stats.claims, 0);
    assert_eq!(stats.share_changes, 0);
    clock.advance(SignedDuration::from_secs(10));
    tokio::time::sleep(CLAIM_INTERVAL * 2).await;
    assert_eq!(instance.handle.report().shares.accounts_fenced, 1);
    instance.runtime.shutdown().await.unwrap();
}

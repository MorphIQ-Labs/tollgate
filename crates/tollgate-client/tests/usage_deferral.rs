//! The usage writer's handling of accounts its sink defers (INVARIANTS.md 7,
//! 8, 13 and 18).
//!
//! The sink here is the reference store behind a gate that stands for a held
//! account row: a deferring call records the free accounts and defers the held
//! ones, and an all-or-nothing call waits and then fails. The PostgreSQL suite
//! witnesses the same behaviour with real rows.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use tokio::time::Instant;
use tollgate_client::{ManualClock, UsageRecorder, UsageWriter, UsageWriterConfig};
use tollgate_core::{
    AccountId, AccountStatus, CapacityClass, CostUnits, DenyReason, PolicyRevision, RequestId,
    UsageEvent, UsageSource,
};
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;
use delegating::DelegatingStore;
use tollgate_store::{
    AccountConfig, GrantPolicy, IngestError, IngestOutcome, IngestReport, MemoryStore, StoreError,
    UsageSink,
};

const A: u128 = 1;
const B: u128 = 2;
const C: u128 = 3;

/// How one all-or-nothing call, which is what retries a held account, behaves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Retry {
    /// Fail while the account is held, record once it is not.
    #[default]
    FollowsGate,
    /// Never answer.
    Hangs,
    /// Refuse for good.
    Refuses,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Call {
    deferring: bool,
    /// One entry per event, in order.
    requests: Vec<u128>,
    accounts: BTreeSet<u128>,
    at: Duration,
}

#[derive(Default)]
struct Gate {
    held: BTreeSet<u128>,
    retry: Retry,
    /// How long an all-or-nothing call takes to answer.
    retry_takes: Duration,
    /// Accounts whose deferring calls never answer.
    stalled: BTreeSet<u128>,
    /// Whether each coming all-or-nothing call fails, gate open or not.
    retry_script: VecDeque<bool>,
    /// Deferring calls still to answer with an acknowledgement naming an
    /// account the batch does not hold.
    nonsense: u32,
    calls: Vec<Call>,
}

struct Fixture {
    store: Arc<MemoryStore>,
    gate: Arc<Mutex<Gate>>,
    began: Instant,
}

fn call(deferring: bool, events: &[UsageEvent], began: Instant) -> Call {
    Call {
        deferring,
        requests: events.iter().map(|event| event.request_id.0).collect(),
        accounts: events.iter().map(|event| event.account_id.0).collect(),
        at: began.elapsed(),
    }
}

impl Fixture {
    fn new() -> Fixture {
        let store = MemoryStore::new(GrantPolicy::default()).unwrap();
        for account in [A, B, C] {
            store.create_account(AccountConfig {
                account_id: AccountId(account),
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            });
        }
        Fixture {
            store,
            gate: Arc::default(),
            began: Instant::now(),
        }
    }

    fn sink(&self) -> Arc<dyn UsageSink> {
        let (deferring, retrying) = (Arc::clone(&self.gate), Arc::clone(&self.gate));
        let began = self.began;
        Arc::new(
            DelegatingStore::wrapping(Arc::clone(&self.store))
                .on_ingest_deferring(move |inner, mut events, now| {
                    let gate = Arc::clone(&deferring);
                    async move {
                        let (held, stalled, nonsense) = {
                            let mut gate = gate.lock().unwrap();
                            let call = call(true, &events, began);
                            let stalled = !call.accounts.is_disjoint(&gate.stalled);
                            gate.calls.push(call);
                            let nonsense = gate.nonsense > 0;
                            gate.nonsense = gate.nonsense.saturating_sub(1);
                            (gate.held.clone(), stalled, nonsense)
                        };
                        if stalled {
                            std::future::pending::<()>().await;
                        }
                        if nonsense {
                            return Ok(IngestOutcome::deferring(
                                IngestReport::default(),
                                [AccountId(99)],
                            ));
                        }
                        let deferred: BTreeSet<AccountId> = events
                            .iter()
                            .map(|event| event.account_id)
                            .filter(|account| held.contains(&account.0))
                            .collect();
                        events.retain(|event| !deferred.contains(&event.account_id));
                        let report = inner.ingest(&events, now).await?;
                        Ok(IngestOutcome::deferring(report, deferred))
                    }
                })
                .on_ingest(move |inner, events, now| {
                    let gate = Arc::clone(&retrying);
                    async move {
                        let (retry, takes) = {
                            let mut gate = gate.lock().unwrap();
                            gate.calls.push(call(false, &events, began));
                            (gate.retry, gate.retry_takes)
                        };
                        tokio::time::sleep(takes).await;
                        match retry {
                            Retry::Hangs => std::future::pending().await,
                            Retry::Refuses => Err(IngestError::Refused(StoreError(
                                "accounting overflow".into(),
                            ))),
                            Retry::FollowsGate => {
                                let unavailable = {
                                    let mut gate = gate.lock().unwrap();
                                    let failing = gate.retry_script.pop_front() == Some(true);
                                    failing
                                        || events
                                            .iter()
                                            .any(|e| gate.held.contains(&e.account_id.0))
                                };
                                if unavailable {
                                    return Err(StoreError("row held".into()).into());
                                }
                                inner.ingest(&events, now).await
                            }
                        }
                    }
                }),
        )
    }

    fn spawn(&self, config: UsageWriterConfig) -> (UsageRecorder, UsageWriter) {
        UsageWriter::spawn(
            self.sink(),
            Arc::new(ManualClock::new(Timestamp::from_second(100).unwrap())),
            config,
        )
        .unwrap()
    }

    fn gate(&self) -> std::sync::MutexGuard<'_, Gate> {
        self.gate.lock().unwrap()
    }

    fn hold(&self, accounts: &[u128]) {
        self.gate().held = accounts.iter().copied().collect();
    }

    fn release(&self) {
        self.hold(&[]);
    }

    /// Request ids the ledger holds, per account.
    fn billed(&self) -> BTreeMap<u128, u64> {
        [A, B, C]
            .into_iter()
            .map(|id| (id, self.store.usage_recorded(AccountId(id)).get()))
            .collect()
    }

    fn retries(&self) -> Vec<Call> {
        let calls = &self.gate().calls;
        calls.iter().filter(|c| !c.deferring).cloned().collect()
    }
}

fn config() -> UsageWriterConfig {
    UsageWriterConfig {
        queue_capacity: 64,
        max_batch: 8,
        flush_interval: Duration::from_millis(10),
        retry_backoff: Duration::from_millis(100),
        shutdown_drain_deadline: Duration::from_secs(5),
        ingest_timeout: Duration::from_secs(5),
    }
}

/// One unit per event, so the ledger's totals count events.
fn record(recorder: &UsageRecorder, account: u128, request: u128) {
    recorder.try_reserve().unwrap().record(UsageEvent::new(
        RequestId(request),
        AccountId(account),
        UsageSource::Overage,
        CostUnits(1),
        Timestamp::from_second(100).unwrap(),
        PolicyRevision::UNSTATED,
        None,
    ));
}

async fn after(millis: u64) {
    tokio::time::sleep(Duration::from_millis(millis)).await;
}

fn billed(a: u64, b: u64, c: u64) -> BTreeMap<u128, u64> {
    BTreeMap::from([(A, a), (B, b), (C, c)])
}

#[tokio::test(start_paused = true)]
async fn a_held_account_delays_no_other_accounts_billing() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    record(&recorder, B, 2);
    after(20).await;
    assert_eq!(fixture.billed(), billed(0, 1, 0));
    let health = recorder.health();
    assert_eq!(
        (
            health.deferred,
            health.deferred_accounts,
            health.unaccounted
        ),
        (1, 1, 1)
    );

    // Events queued behind the held one, of both accounts.
    for request in 3..9 {
        record(&recorder, if request % 2 == 0 { B } else { A }, request);
        after(20).await;
    }
    assert_eq!(fixture.billed(), billed(0, 4, 0));
    let health = recorder.health();
    assert_eq!(
        (
            health.deferred,
            health.deferred_accounts,
            health.unaccounted
        ),
        (4, 1, 4)
    );
    assert_eq!(health.queue_depth, 0, "held events hold no queue slot");
    // Once deferred, the account's events are not offered with others again.
    let offered = fixture
        .gate()
        .calls
        .iter()
        .filter(|c| c.deferring && c.accounts.contains(&A))
        .count();
    assert_eq!(offered, 1);

    fixture.release();
    after(200).await;
    assert_eq!(fixture.billed(), billed(4, 4, 0));
    let health = recorder.health();
    assert_eq!(
        (
            health.deferred,
            health.deferred_accounts,
            health.unaccounted
        ),
        (0, 0, 0)
    );
    let recorded = fixture.retries().pop().unwrap();
    assert_eq!(recorded.requests, [1, 3, 5, 7], "oldest first");

    // The account is offered with others again.
    record(&recorder, A, 9);
    after(20).await;
    assert_eq!(fixture.billed(), billed(5, 4, 0));
    assert!(fixture.gate().calls.last().unwrap().deferring);
    let stats = writer.shutdown().await.unwrap();
    assert_eq!((stats.accepted, stats.duplicate, stats.lost), (9, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn a_held_account_is_retried_alone_once_per_backoff() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        retry_backoff: Duration::from_secs(1),
        max_batch: 2,
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    after(20).await;
    for request in 2..5 {
        record(&recorder, A, request);
    }
    after(3_400).await;
    let retries = fixture.retries();
    let deferred_at = Duration::from_millis(10);
    assert_eq!(
        retries.iter().map(|c| c.at).collect::<Vec<_>>(),
        (1..=3)
            .map(|n| deferred_at + Duration::from_secs(n))
            .collect::<Vec<_>>()
    );
    for retry in &retries {
        assert_eq!(retry.requests, [1, 2], "one batch of one account");
    }
    // Once it answers, the rest follows without waiting for another backoff.
    fixture.release();
    after(700).await;
    let retries = fixture.retries();
    assert_eq!(fixture.billed(), billed(4, 0, 0));
    assert_eq!(retries[3].requests, [1, 2]);
    assert_eq!(retries[4].requests, [3, 4]);
    assert!(retries[4].at - retries[3].at < Duration::from_millis(5));
    writer.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_held_account_does_not_keep_the_accounts_behind_it_waiting() {
    let fixture = Fixture::new();
    fixture.hold(&[A, C]);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    record(&recorder, C, 2);
    after(20).await;
    assert_eq!(recorder.health().deferred_accounts, 2);
    after(500).await;
    let order: Vec<BTreeSet<u128>> = fixture.retries().into_iter().map(|c| c.accounts).collect();
    assert!(order.len() >= 6, "{order:?}");
    for pair in order.windows(2) {
        assert_ne!(pair[0], pair[1], "the accounts take turns: {order:?}");
    }
    // The one behind a still-held account is recorded once it is free.
    fixture.hold(&[A]);
    after(300).await;
    assert_eq!(fixture.billed(), billed(0, 0, 1));
    assert_eq!(recorder.health().deferred_accounts, 1);
    fixture.release();
    after(300).await;
    assert_eq!(fixture.billed(), billed(1, 0, 1));
    writer.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_slow_retry_does_not_hold_back_fresh_batches() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().retry_takes = Duration::from_secs(2);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    after(500).await;
    assert_eq!(fixture.retries().len(), 1, "in flight");
    record(&recorder, B, 2);
    after(20).await;
    assert_eq!(fixture.billed(), billed(0, 1, 0));
    fixture.release();
    writer.shutdown().await.unwrap();
}

/// A sink that hangs for another account does not stop the held one's retries.
#[tokio::test(start_paused = true)]
async fn held_accounts_are_retried_while_a_fresh_batch_waits() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().stalled.insert(C);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    after(20).await;
    record(&recorder, C, 2);
    after(20).await;
    fixture.release();
    after(1_000).await;
    assert_eq!(fixture.billed(), billed(1, 0, 0));
    assert_eq!(recorder.health().unaccounted, 1);
    fixture.gate().stalled.clear();
    writer.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_hung_retry_is_abandoned_and_the_account_retried() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().retry = Retry::Hangs;
    let config = UsageWriterConfig {
        ingest_timeout: Duration::from_millis(300),
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    after(200).await;
    assert_eq!(fixture.retries().len(), 1);
    fixture.release();
    fixture.gate().retry = Retry::FollowsGate;
    after(500).await;
    assert_eq!(fixture.billed(), billed(1, 0, 0));
    assert_eq!(recorder.health().unaccounted, 0);
    writer.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_refused_retry_is_counted_lost_and_the_account_released() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().retry = Retry::Refuses;
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    record(&recorder, A, 2);
    after(200).await;
    let health = recorder.health();
    assert_eq!(
        (health.stats.lost, health.deferred, health.unaccounted),
        (2, 0, 0)
    );
    assert_eq!(fixture.retries().len(), 1, "not repeated");
    fixture.release();
    record(&recorder, A, 3);
    after(20).await;
    assert_eq!(fixture.billed(), billed(1, 0, 0));
    assert_eq!(writer.shutdown().await.unwrap().lost, 2);
}

#[tokio::test(start_paused = true)]
async fn an_acknowledgement_that_does_not_describe_the_batch_is_retried() {
    let fixture = Fixture::new();
    fixture.gate().nonsense = 2;
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    after(500).await;
    assert_eq!(fixture.billed(), billed(1, 0, 0));
    assert_eq!(fixture.gate().calls.len(), 3);
    let stats = writer.shutdown().await.unwrap();
    assert_eq!((stats.accepted, stats.lost), (1, 0));
}

/// Held events are bounded by `queue_capacity`: past it the writer leaves the
/// queue to fill, and the queue sheds as it does in an outage.
#[tokio::test(start_paused = true)]
async fn held_events_at_their_bound_leave_the_queue_to_fill_and_shed() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        queue_capacity: 8,
        max_batch: 4,
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    // Eight reach the bound, one event at a time.
    for request in 0..8 {
        record(&recorder, A, request);
        after(20).await;
    }
    let health = recorder.health();
    assert_eq!((health.deferred, health.queue_depth), (8, 0));
    // The ninth stays queued, and so does everything behind it, until the
    // queue itself is full.
    record(&recorder, A, 8);
    for request in 9..16 {
        record(&recorder, B, request);
    }
    after(500).await;
    let health = recorder.health();
    assert_eq!(
        (health.deferred, health.queue_depth, health.unaccounted),
        (8, 8, 16)
    );
    assert_eq!(fixture.billed(), billed(0, 0, 0));
    assert_eq!(
        recorder.try_reserve().err(),
        Some(DenyReason::AccountingBackpressure)
    );

    fixture.release();
    after(500).await;
    assert_eq!(fixture.billed(), billed(9, 7, 0));
    assert_eq!(recorder.health().unaccounted, 0);
    let stats = writer.shutdown().await.unwrap();
    assert_eq!((stats.accepted, stats.lost), (16, 0));
}

/// The drain takes the queue whatever is already held: nothing is left behind
/// uncounted because the bound was reached.
#[tokio::test(start_paused = true)]
async fn the_drain_accounts_for_a_queue_behind_a_full_hold() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        queue_capacity: 8,
        max_batch: 4,
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    for request in 0..8 {
        record(&recorder, A, request);
        after(20).await;
    }
    for request in 8..16 {
        record(&recorder, if request < 12 { A } else { B }, request);
    }
    let began = Instant::now();
    let stats = writer.shutdown().await.unwrap();
    assert!(began.elapsed() < Duration::from_secs(1));
    assert_eq!(fixture.billed(), billed(0, 4, 0));
    assert_eq!((stats.accepted, stats.lost, stats.unresolved), (4, 12, 0));
    let health = recorder.health();
    assert_eq!(
        (
            health.deferred,
            health.deferred_accounts,
            health.unaccounted
        ),
        (0, 0, 0)
    );
}

/// A final batch that the sink defers is held and retried, not lost.
#[tokio::test(start_paused = true)]
async fn the_final_flush_holds_what_the_sink_defers_until_it_is_free() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        flush_interval: Duration::from_secs(60),
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    record(&recorder, B, 2);
    let gate = Arc::clone(&fixture.gate);
    let release = tokio::spawn(async move {
        after(150).await;
        gate.lock().unwrap().held.clear();
    });
    let stats = writer.shutdown().await.unwrap();
    release.await.unwrap();
    assert_eq!((stats.accepted, stats.lost), (2, 0));
    assert_eq!(fixture.billed(), billed(1, 1, 0));
}

/// Retries made before shutdown do not use up the drain's attempts, and an
/// account that never comes free costs the drain three, not its deadline.
#[tokio::test(start_paused = true)]
async fn the_drain_gives_a_held_account_three_attempts_then_counts_it_lost() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        max_batch: 1,
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    record(&recorder, A, 2);
    after(550).await;
    let before = fixture.retries().len();
    assert!(before >= 3);
    let began = Instant::now();
    let stats = writer.shutdown().await.unwrap();
    assert_eq!(fixture.retries().len() - before, 3);
    // The first at once, then one per backoff.
    let took = began.elapsed();
    assert!(
        took >= Duration::from_millis(200) && took < Duration::from_millis(210),
        "{took:?}"
    );
    assert_eq!((stats.accepted, stats.lost), (0, 2));
    let health = recorder.health();
    assert_eq!(
        (
            health.deferred,
            health.deferred_accounts,
            health.unaccounted
        ),
        (0, 0, 0)
    );
}

#[tokio::test(start_paused = true)]
async fn a_batch_recorded_during_the_drain_restores_the_accounts_attempts() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        max_batch: 1,
        retry_backoff: Duration::from_secs(1),
        shutdown_drain_deadline: Duration::from_secs(30),
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    record(&recorder, A, 2);
    after(20).await;
    // Two failures before each of the two batches: four in all, never three
    // in a row.
    fixture.release();
    fixture.gate().retry_script = [true, true, false, true, true, false].into();
    let stats = writer.shutdown().await.unwrap();
    assert_eq!((stats.accepted, stats.lost), (2, 0));
    assert_eq!(fixture.retries().len(), 6);
}

/// A held account waiting out a long backoff is tried as the drain begins.
#[tokio::test(start_paused = true)]
async fn the_drain_retries_a_held_account_without_waiting_out_its_backoff() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let config = UsageWriterConfig {
        retry_backoff: Duration::from_secs(60),
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    after(20).await;
    fixture.release();
    let began = Instant::now();
    let stats = writer.shutdown().await.unwrap();
    assert!(began.elapsed() < Duration::from_millis(10));
    assert_eq!((stats.accepted, stats.lost), (1, 0));
}

#[tokio::test(start_paused = true)]
async fn a_retry_in_flight_at_shutdown_is_finished_not_resent() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().retry_takes = Duration::from_secs(1);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    after(500).await;
    assert_eq!(fixture.retries().len(), 1);
    fixture.release();
    let stats = writer.shutdown().await.unwrap();
    assert_eq!(fixture.retries().len(), 1);
    assert_eq!((stats.accepted, stats.duplicate, stats.lost), (1, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn the_drain_deadline_bounds_a_retry_that_never_answers() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    fixture.gate().retry = Retry::Hangs;
    let config = UsageWriterConfig {
        ingest_timeout: Duration::from_secs(60),
        shutdown_drain_deadline: Duration::from_secs(1),
        ..config()
    };
    let (recorder, writer) = fixture.spawn(config);
    record(&recorder, A, 1);
    after(500).await;
    let began = Instant::now();
    let stats = writer.shutdown().await.unwrap();
    assert_eq!(began.elapsed(), Duration::from_secs(1));
    assert_eq!((stats.accepted, stats.lost), (0, 1));
    assert_eq!(recorder.health().unaccounted, 0);
}

#[tokio::test(start_paused = true)]
async fn held_accounts_are_retried_while_the_drain_waits_for_a_permit() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    after(20).await;
    let outstanding = recorder.try_reserve().unwrap();
    let gate = Arc::clone(&fixture.gate);
    let release = tokio::spawn(async move {
        after(50).await;
        gate.lock().unwrap().held.clear();
    });
    // The permit is held to the deadline, so only a retry made while waiting
    // for it can record the held event.
    let stats = writer.shutdown().await.unwrap();
    release.await.unwrap();
    drop(outstanding);
    assert_eq!(stats.unresolved, 1);
    assert_eq!((stats.accepted, stats.lost), (1, 0));
}

/// A writer that dies with events held reports them among what it never
/// accounted for.
#[tokio::test(start_paused = true)]
async fn held_events_stay_unaccounted_if_the_writer_is_aborted() {
    let fixture = Fixture::new();
    fixture.hold(&[A]);
    let (recorder, writer) = fixture.spawn(config());
    record(&recorder, A, 1);
    record(&recorder, B, 2);
    after(20).await;
    drop(writer);
    after(20).await;
    assert_eq!(recorder.health().unaccounted, 1);
}

//! The batched usage writer.
//!
//! A bounded queue separates the request path from billing I/O. The request
//! path reserves a slot *before* admitting work
//! ([`UsageRecorder::try_reserve`]); a full queue is
//! `DenyReason::AccountingBackpressure` — shed with zero units charged,
//! never a silent drop, never an unbounded block (INVARIANTS.md GL-8). The
//! permit outlives execution, and the shutdown drain below waits for it, so
//! a post-commit send is either ingested or explicitly counted — never
//! silently dropped (INVARIANTS.md GL-13).
//!
//! The queue is a set of lanes, each a bounded set of slots, chosen by the
//! request thread's sticky locality and sized to split `queue_capacity`
//! exactly (GL-137). A request reserves in its own lane and tries the others
//! before shedding, so the shed point is the whole queue. Lanes keep one
//! thread's sender count, semaphore, tail and entry counter off every other
//! thread's lines; one shared channel put all of them, for every account, on
//! the same few. Reserving, releasing and sending take no lock. Events within a lane keep their order; events that overflow
//! into another lane are delivered in that lane's order.
//!
//! The writer never parks on a lane, so a send wakes nothing. It drains every
//! lane on its flush tick — when a partial batch was due anyway — and earlier
//! when a lane reaches its ring point, which rings a doorbell once per fill
//! rather than once per event. Each batch starts at the lane after the one that
//! filled the last, so a lane that never empties cannot keep the others
//! waiting.
//!
//! The writer task drains the lanes into batches and ingests them through
//! the [`UsageSink`]. Ingest is idempotent on
//! request id (INVARIANTS.md GL-7), so retrying a whole batch after a backend
//! error is always safe. A failing backend is retried with backoff forever
//! while the channel backs up and sheds upstream.
//!
//! A sink that can record some accounts and not others — PostgreSQL while
//! another session holds an account's row — defers the others
//! ([`UsageSink::ingest_deferring`]). The writer holds those events beside the
//! queue and diverts the account's later ones to them, so one held account
//! delays no other account's billing. A second ingest call, running beside the
//! first, retries one held account at a time through [`UsageSink::ingest`],
//! which waits for the record, once per
//! [`UsageWriterConfig::retry_backoff`] until it is recorded. Held events stay
//! unaccounted until then. Once they number `queue_capacity` the writer stops
//! draining the queue, which fills and sheds as in an outage, so memory stays
//! bounded at the channel, `queue_capacity` held events and two batches.
//!
//! Every ingest is wall-clock bounded by
//! [`UsageWriterConfig::ingest_timeout`] (INVARIANTS.md GL-18): a sink that
//! hangs rather than erroring is indistinguishable from one that is merely
//! slow, and neither may park the task. A timed-out call is a failed
//! attempt — during shutdown it counts toward the three the drain gives a
//! batch, never toward success. A batch is counted `lost` only when the sink
//! refused it or, in the drain, once those attempts or the deadline are spent
//! (INVARIANTS.md 45).
//!
//! Shutdown is level-triggered: every loop consults the watch's *current*
//! value, never only its edge notification, so a shutdown signalled during a
//! retry backoff still reaches the bounded final flush (this was review
//! finding GL-2 — the original edge-triggered design could consume the
//! notification inside the retry loop and then wait forever for a second one
//! that never came). Dropping the [`UsageWriter`] handle without calling
//! [`shutdown`](UsageWriter::shutdown) aborts the task outright — enqueued
//! events are lost in that path, which is why graceful code always calls
//! `shutdown`.
//!
//! The final flush closes every lane (new reservations deny from that
//! instant), then drains until every lane reports disconnected — empty *and*
//! every outstanding permit resolved by sending or dropping, never merely
//! momentarily empty — waking on each permit that resolves, bounded
//! by [`UsageWriterConfig::shutdown_drain_deadline`]. Permits still
//! unresolved at the deadline are reported in [`WriterStats::unresolved`];
//! their charges are locally committed but unbilled, bounded thereafter by
//! TTL reclaim (INVARIANTS.md GL-9).
//!
//! Every charge that enters the queue is counted until the writer gives it a
//! billing outcome, in a counter held outside the task. A writer that dies
//! instead of reporting therefore still says how many committed charges it
//! was carrying: [`shutdown`](UsageWriter::shutdown) yields
//! [`WriterShutdownError`], never a zeroed [`WriterStats`] that would read
//! exactly like a clean run (INVARIANTS.md GL-8).
//!
//! Lifecycle order the embedder must follow: stop admitting, quiesce the
//! request tasks holding permits or committed `Committed` guards, `shutdown()`
//! this writer, and only then shut the lease manager down — events must land
//! while their lease is live (INVARIANTS.md GL-12). Size the drain deadline
//! within `expiry_safety_margin + reclaim_grace`, so a slow drain surfaces
//! as `rejected` at the sink rather than silent loss.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use jiff::{SignedDuration, Timestamp};
use tokio::sync::watch;
use tracing::Instrument as _;

use tollgate_core::{AccountId, DenyReason, LocalSharding, Locality, UsageEvent};
use tollgate_store::Clock;
use tollgate_store::{IngestError, IngestReport, MAX_INGEST_BATCH, UsageSink};

use crate::doorbell::Doorbell;
use crate::lane::{Refusal, Slots};

/// The usage queue's size and the writer's batching, retry and shutdown
/// timing.
///
/// There are no defaults; every value is a deployment decision.
/// [`validate`](Self::validate) runs before the task starts
/// (INVARIANTS.md 16).
#[derive(Debug, Clone, Copy)]
pub struct UsageWriterConfig {
    /// Channel capacity — the shed point. Size it to cover the sink's worst
    /// tolerable outage at peak admission rate.
    ///
    /// Counted in usage events, one per in-flight or committed-but-unwritten
    /// request. Every reserved permit holds a slot, so it also caps
    /// concurrent admitted requests. It also bounds, separately, the events
    /// held for accounts the sink deferred, which leave the queue to wait
    /// beside it. Too small sheds
    /// (`AccountingBackpressure`, zero charge) during brief sink hiccups or
    /// bursts; too large lets a longer outage pile up unbilled events in
    /// memory and in the shutdown drain. The writer splits it exactly into
    /// lanes by host parallelism, with at least 64 slots a lane when there is
    /// more than one, and allocates every slot when it starts: size it knowing
    /// that each one holds a [`UsageEvent`] for the writer's lifetime. Must be
    /// positive.
    pub queue_capacity: usize,
    /// Largest batch handed to one `ingest` call.
    ///
    /// Counted in events. Too small multiplies sink calls under load; too
    /// large makes each call, and each retry of a failing one, heavier. It
    /// also sets how full a lane gets before it wakes the writer early. Must
    /// be positive and at most [`MAX_INGEST_BATCH`], the ingest endpoint's
    /// limit.
    pub max_batch: usize,
    /// A partial batch is flushed after at most this long.
    ///
    /// The latency between a charge being recorded and the sink seeing it at
    /// low traffic. Too long delays billing and leaves more events in the
    /// queue when a process dies; too short sends many small batches. Must be
    /// positive.
    pub flush_interval: std::time::Duration,
    /// Backoff between retries of a failing ingest, and between retries of a
    /// deferred account.
    ///
    /// A failing sink is retried forever at this pace while the queue fills
    /// and sheds upstream. Too short hot-spins against a failing sink; too
    /// long delays recovery after it returns. Must be positive.
    pub retry_backoff: std::time::Duration,
    /// Wall-clock bound on the shutdown drain: how long `shutdown` waits for
    /// outstanding permits (slots reserved by in-flight requests or committed
    /// committed guards) to resolve, *including* the ingest calls it makes along
    /// the way. Must be positive. Size it within
    /// `expiry_safety_margin + reclaim_grace`, so that the leases can still be
    /// released after it.
    ///
    /// Too short reports permits as [`WriterStats::unresolved`] and batches
    /// as [`WriterStats::lost`] that a longer drain would have billed. Too
    /// long lets the expiry sweep settle a lease before it is released, which
    /// forfeits its unspent units (INVARIANTS.md GL-9); usage arriving after
    /// that is still billed against the forfeit. Under an
    /// [`InstanceRuntime`](crate::InstanceRuntime) the runtime's
    /// `shutdown_deadline` must cover it.
    pub shutdown_drain_deadline: std::time::Duration,
    /// Wall-clock bound on one `UsageSink::ingest` call. A sink that hangs
    /// rather than erroring would otherwise park the writer task forever, and
    /// with it every later shutdown step. Must be positive.
    ///
    /// A timed-out call is a failed attempt and is retried; the sink may
    /// still have recorded the batch, which the retry then reports as
    /// `duplicate`. Set it above the sink's slowest legitimate ingest of a
    /// full batch, including the time the sink spends waiting before it defers
    /// an account: too short turns a slow sink into endless retries, and a
    /// deferral that is never heard; too long holds the queue behind a hung
    /// call.
    pub ingest_timeout: std::time::Duration,
}

/// Why a [`UsageWriterConfig`] was refused: the first rule it broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageWriterConfigError(pub &'static str);

impl std::fmt::Display for UsageWriterConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for UsageWriterConfigError {}

impl UsageWriterConfig {
    /// Every field is a contract, so none of them is silently repaired
    /// (INVARIANTS.md GL-16): a zero capacity or batch size has no sensible
    /// coercion, a zero backoff hot-spins against a failing sink, and a zero
    /// deadline or timeout reports failure without waiting at all.
    pub fn validate(&self) -> Result<(), UsageWriterConfigError> {
        if self.queue_capacity == 0 {
            return Err(UsageWriterConfigError("queue_capacity must be positive"));
        }
        if self.max_batch > MAX_INGEST_BATCH {
            return Err(UsageWriterConfigError(
                "max_batch exceeds the ingest endpoint's documented limit",
            ));
        }
        if self.max_batch == 0 {
            return Err(UsageWriterConfigError("max_batch must be positive"));
        }
        if self.flush_interval.is_zero() {
            return Err(UsageWriterConfigError("flush_interval must be positive"));
        }
        if self.retry_backoff.is_zero() {
            return Err(UsageWriterConfigError("retry_backoff must be positive"));
        }
        if self.shutdown_drain_deadline.is_zero() {
            return Err(UsageWriterConfigError(
                "shutdown_drain_deadline must be positive",
            ));
        }
        if self.ingest_timeout.is_zero() {
            return Err(UsageWriterConfigError("ingest_timeout must be positive"));
        }
        Ok(())
    }
}

/// A counter written from the request path, on a cache line of its own.
///
/// `#[repr(align(128))]` rounds the type's size up to its alignment, so no two
/// of these — and nothing else in the struct — can share a line on the
/// 128-byte Apple Silicon target or on 64-byte-line x86-64. The counters the
/// writer task alone updates need no such treatment: one writer cannot
/// contend with itself.
#[repr(align(128))]
#[derive(Debug)]
struct Contended(AtomicU64);

impl Contended {
    const fn zero() -> Self {
        Contended(AtomicU64::new(0))
    }

    #[inline]
    fn bump(&self, by: u64) {
        self.0.fetch_add(by, Ordering::Relaxed);
    }

    #[inline]
    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Every accounting number the writer produces, held outside the task.
///
/// The tally used to be a `WriterStats` local on the task's stack, materialised
/// only when the task exited — so a process that crashed, was killed, or simply
/// kept running reported nothing, and `lost` was observable only after the one
/// kind of shutdown where loss is least likely (GL-38). Living out here it is
/// readable at any time, and it survives the task's death exactly as the
/// unaccounted count always has (INVARIANTS.md GL-8).
///
/// These are also the *only* copy: [`UsageWriter::shutdown`] returns a snapshot
/// of these counters rather than a parallel tally, so the running totals and the
/// final report cannot disagree.
///
/// `Relaxed` throughout, like the admission counters: nothing is published
/// through them, and atomicity — no lost increments — is all they need.
#[derive(Debug)]
pub struct WriterCounters {
    unattributed: AtomicU64,
    attribution_unreported_batches: AtomicU64,
    attribution_degraded: AtomicBool,
    counter_overflow: AtomicBool,
    // Written only by the writer task, between batches.
    accepted: AtomicU64,
    duplicate: AtomicU64,
    rejected: AtomicU64,
    failures_credited: AtomicU64,
    failure_units_credited: AtomicU64,
    failures_declined: AtomicU64,
    lost: AtomicU64,
    unresolved: AtomicU64,
    /// When the sink last answered an ingest, in milliseconds since the epoch.
    /// `i64::MIN` means "never": zero cannot be the sentinel, because the epoch
    /// itself is a legitimate timestamp that tests use routinely.
    last_ingest_ms: AtomicI64,
    /// Charges the writer has given an outcome. Written only by the task.
    settled: AtomicU64,
    /// Events held for deferred accounts, and how many accounts. Written only
    /// by the task.
    deferred: AtomicU64,
    deferred_accounts: AtomicU64,
    /// Each lane's count of charges that entered it (GL-137). Set once when the
    /// writer spawns; a counter set nobody attached reads as holding nothing.
    lanes: OnceLock<Arc<[LaneStats]>>,
    // Written from the request path, by as many cores as serve requests.
    shed: Contended,
}

impl WriterCounters {
    /// A counter set that has recorded nothing and is attached to no lanes.
    #[must_use]
    pub const fn new() -> Self {
        WriterCounters {
            unattributed: AtomicU64::new(0),
            attribution_unreported_batches: AtomicU64::new(0),
            attribution_degraded: AtomicBool::new(false),
            counter_overflow: AtomicBool::new(false),
            accepted: AtomicU64::new(0),
            duplicate: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            failures_credited: AtomicU64::new(0),
            failure_units_credited: AtomicU64::new(0),
            failures_declined: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            unresolved: AtomicU64::new(0),
            last_ingest_ms: AtomicI64::new(i64::MIN),
            settled: AtomicU64::new(0),
            deferred: AtomicU64::new(0),
            deferred_accounts: AtomicU64::new(0),
            lanes: OnceLock::new(),
            shed: Contended::zero(),
        }
    }

    /// The sink answered. Recorded even when every event in the batch was
    /// refused: `rejected` is an answer, and what this timestamp distinguishes
    /// is a reachable sink from an unreachable one.
    fn record_ingest(&self, report: &tollgate_store::IngestReport, at: Timestamp) {
        self.add_outcome(&self.accepted, report.accepted);
        self.add_outcome(&self.duplicate, report.duplicate);
        self.add_outcome(&self.rejected, report.rejected);
        let failures = &report.failures;
        self.add_outcome(&self.failures_credited, failures.credited);
        self.add_outcome(&self.failure_units_credited, failures.credited_units);
        self.add_outcome(&self.failures_declined, failures.declined);
        match report.unattributed {
            Some(n) => self.add_outcome(&self.unattributed, n),
            None => self.add_outcome(&self.attribution_unreported_batches, 1),
        }
        let degraded = report.unattributed != Some(0);
        let previous = self.attribution_degraded.swap(degraded, Ordering::Relaxed);
        if degraded && !previous {
            tracing::warn!(coverage_complete = false, unattributed = ?report.unattributed,
                "credential activity coverage is incomplete or unavailable");
        } else if previous && !degraded {
            tracing::info!(
                coverage_complete = true,
                "credential attribution reporting recovered for this batch"
            );
        }
        self.last_ingest_ms
            .store(at.as_millisecond(), Ordering::Relaxed);
    }

    fn record_lost(&self, events: u64) {
        self.add_outcome(&self.lost, events);
    }

    // Off-path cumulative outcomes saturate visibly. The request-side queue
    // accounting counters retain their existing mechanism and budget.
    #[allow(
        deprecated,
        reason = "`try_update` is unstable on the minimum supported Rust 1.94"
    )]
    fn add_outcome(&self, counter: &AtomicU64, delta: u64) {
        if counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                old.checked_add(delta)
            })
            .is_err()
        {
            counter.store(u64::MAX, Ordering::Relaxed);
            if !self.counter_overflow.swap(true, Ordering::Relaxed) {
                tracing::error!(
                    counter_overflow = true,
                    "usage outcome counter overflow; totals are saturated"
                );
            }
        }
    }

    fn set_unresolved(&self, permits: u64) {
        self.unresolved.store(permits, Ordering::Relaxed);
    }

    /// `events` charges have been given a billing outcome — delivered or
    /// reported lost — so they no longer count as unaccounted.
    fn settled(&self, events: u64) {
        self.settled.fetch_add(events, Ordering::Relaxed);
    }

    /// Charges in the queue with no billing outcome yet: every lane's entries
    /// less everything the writer has settled. Each entry is counted before its
    /// event is sent, and settled only after it is received, so the difference
    /// never undercounts what a dying writer holds.
    fn unaccounted(&self) -> u64 {
        let entered = self.lanes.get().map_or(0, |lanes| {
            lanes.iter().fold(0u64, |total, lane| {
                total.wrapping_add(lane.enqueued.load(Ordering::Relaxed))
            })
        });
        entered.saturating_sub(self.settled.load(Ordering::Relaxed))
    }

    /// A backpressure refusal, counted where it happens rather than by the
    /// caller: `try_reserve` is the only way to be refused, so counting here
    /// cannot be forgotten by an embedder.
    fn record_shed(&self) {
        self.shed.bump(1);
    }

    /// The numbers [`UsageWriter::shutdown`] reports.
    #[must_use]
    pub fn stats(&self) -> WriterStats {
        WriterStats {
            unattributed: self.unattributed.load(Ordering::Relaxed),
            attribution_unreported_batches: self
                .attribution_unreported_batches
                .load(Ordering::Relaxed),
            counter_overflow: self.counter_overflow.load(Ordering::Relaxed),
            accepted: self.accepted.load(Ordering::Relaxed),
            duplicate: self.duplicate.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            failures_credited: self.failures_credited.load(Ordering::Relaxed),
            failure_units_credited: self.failure_units_credited.load(Ordering::Relaxed),
            failures_declined: self.failures_declined.load(Ordering::Relaxed),
            lost: self.lost.load(Ordering::Relaxed),
            unresolved: self.unresolved.load(Ordering::Relaxed),
        }
    }

    fn last_ingest_at(&self) -> Option<Timestamp> {
        let millis = self.last_ingest_ms.load(Ordering::Relaxed);
        (millis != i64::MIN)
            .then(|| Timestamp::from_millisecond(millis).ok())
            .flatten()
    }

    /// Everything readable while the writer runs, given the queue's shape —
    /// which only a holder of the channel can supply.
    fn health(&self, queue_depth: usize, queue_capacity: usize) -> WriterHealth {
        WriterHealth {
            stats: self.stats(),
            unaccounted: self.unaccounted(),
            deferred: self.deferred.load(Ordering::Relaxed),
            deferred_accounts: self.deferred_accounts.load(Ordering::Relaxed),
            shed: self.shed.get(),
            queue_depth,
            queue_capacity,
            last_ingest_at: self.last_ingest_at(),
        }
    }
}

impl Default for WriterCounters {
    fn default() -> Self {
        Self::new()
    }
}

/// A reading of the writer's accounting health, safe to serialise.
///
/// Note what `lost` does *not* tell you at runtime: the steady-state path
/// retries an *unavailable* sink, and a deferred account, forever, so neither
/// declares anything lost until the final flush gives up. A healthy-but-cut-off process reports
/// `lost == 0` for its whole life. The one steady-state loss is a batch the
/// sink *refuses* (a permanent error, such as an accounting overflow): it is
/// counted in `lost` and dropped at once, because replaying it would earn the
/// same refusal forever and block every event behind it. The leading indicators are [`WriterHealth::ingest_age`], a
/// `queue_depth` approaching `queue_capacity`, `deferred` events that do not
/// drain, and `stats.rejected` — which the sink has already refused, and which
/// is bounded billing loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterHealth {
    /// The same accounting and coverage diagnostics a clean shutdown returns, read live.
    pub stats: WriterStats,
    /// Charges in the queue with no billing outcome yet.
    pub unaccounted: u64,
    /// Of `unaccounted`, the events held beside the queue for accounts the sink
    /// deferred. They hold no queue slot.
    pub deferred: u64,
    /// The accounts those events belong to.
    pub deferred_accounts: u64,
    /// Requests refused for want of queue capacity (INVARIANTS.md GL-8).
    pub shed: u64,
    /// Slots currently held by queued events and outstanding permits.
    pub queue_depth: usize,
    /// The shed point: `queue_depth` reaching this denies the next request.
    pub queue_capacity: usize,
    /// When the sink last answered, or `None` if it never has.
    pub last_ingest_at: Option<Timestamp>,
}

impl WriterHealth {
    /// How long since the sink last answered — the signal that separates "no
    /// traffic" from "the sink has been unreachable for twenty minutes".
    /// `None` while no ingest has ever succeeded, which is also the state of a
    /// freshly started process.
    #[must_use]
    pub fn ingest_age(&self, now: Timestamp) -> Option<SignedDuration> {
        self.last_ingest_at.map(|at| now.duration_since(at))
    }
}

/// One lane's request-written state, on a cache line of its own (GL-137).
#[repr(align(128))]
#[derive(Debug)]
struct LaneStats {
    /// Charges that entered this lane. Read with every other lane's, less what
    /// the writer settled, as the instance's unaccounted count.
    enqueued: AtomicU64,
    /// Set by the send that finds the lane at its ring point, cleared by the
    /// writer before it drains the lane: one doorbell per fill, not per event.
    rung: AtomicBool,
}

/// What the lanes and the writer share. Never cloned per request: a permit
/// reaches it through its own lane, so no request touches this `Arc`'s count.
#[derive(Debug)]
struct Queue {
    stats: Arc<[LaneStats]>,
    /// Set once a lane's last handle is gone. Written once each.
    abandoned: Box<[AtomicBool]>,
    /// Wakes the writer early: a lane reaching its ring point, a lane whose
    /// last handle went away, and, while draining, every permit that resolves.
    doorbell: Doorbell,
    /// Raised when the writer closes the lanes, or ends without doing so. Only
    /// background tasks wait on it.
    closed: watch::Sender<bool>,
    /// How full a lane gets before its send rings the doorbell.
    ring_at: usize,
    counters: Arc<WriterCounters>,
}

/// One lane of the usage queue: the slots a subset of request threads reserve
/// in, on lines no other lane's threads write. Recorders and permits hold it;
/// the writer holds only its slots.
#[repr(align(128))]
#[derive(Debug)]
struct Lane {
    slots: Arc<Slots>,
    index: usize,
    queue: Arc<Queue>,
}

/// Rings when a lane's last handle goes away, so that a writer nobody can send
/// to any more stops without waiting for its tick.
impl Drop for Lane {
    fn drop(&mut self) {
        // Release, after every send and release made through this lane: a
        // writer that sees it sees the slots' final state.
        self.queue.abandoned[self.index].store(true, Ordering::Release);
        self.queue.doorbell.ring();
    }
}

/// Cheap-to-clone handle for request handlers.
///
/// The queue is partitioned into lanes by the request thread's sticky
/// locality (GL-137). One shared channel put every request of every account on
/// the same sender count, semaphore, tail and waker lines, and woke the writer
/// once per event: eight threads measured 3.2 µs per reserve-and-record. A
/// request reserves in its own lane and tries the others before shedding, so
/// the shed point is still exactly `queue_capacity` — a partition, not a
/// reservation.
#[derive(Clone)]
pub struct UsageRecorder {
    lanes: Arc<[Arc<Lane>]>,
    layout: LocalSharding,
    queue: Arc<Queue>,
}

impl UsageRecorder {
    /// Reserve accounting capacity for one request, *before* admission. A
    /// full queue denies here — before any units are reserved or any work
    /// runs.
    pub fn try_reserve(&self) -> Result<UsagePermit, DenyReason> {
        let count = self.lanes.len();
        let mut index = Locality::current().index(self.layout);
        for _ in 0..count {
            let lane = &self.lanes[index];
            match lane.slots.reserve() {
                Ok(()) => {
                    return Ok(UsagePermit {
                        held: true,
                        lane: Arc::clone(lane),
                    });
                }
                // A full lane is not a full queue: another lane may have room.
                Err(Refusal::Full) => {}
                // Closed lanes close together, at shutdown.
                Err(Refusal::Closed) => break,
            }
            index += 1;
            if index == count {
                index = 0;
            }
        }
        self.queue.counters.record_shed();
        Err(DenyReason::AccountingBackpressure)
    }

    /// Whether the writer task has exited and can no longer accept events.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.lanes[0].slots.is_closed()
    }

    pub(crate) async fn closed(&self) {
        // Every lane closes together: the writer closes them all.
        let mut closed = self.queue.closed.subscribe();
        // The sender lives in `self`, so the wait ends only on the value.
        closed.wait_for(|closed| *closed).await.ok();
    }

    /// The writer's accounting health, readable at any time.
    ///
    /// Deliberately on the *recorder*: a service holds this handle in its
    /// request state, while the [`UsageWriter`] is usually moved into whatever
    /// owns shutdown — so exposing the numbers only there would put them out of
    /// reach of the endpoint that needs to report them.
    #[must_use]
    pub fn health(&self) -> WriterHealth {
        let (depth, capacity) = self.lanes.iter().fold((0, 0), |(depth, capacity), lane| {
            (depth + lane.slots.held(), capacity + lane.slots.capacity())
        });
        self.queue.counters.health(depth, capacity)
    }
}

/// One reserved accounting slot. Send the committed request's event with
/// [`record`](UsagePermit::record); dropping the permit (deny, cancel,
/// zero-charge path) releases the slot.
pub struct UsagePermit {
    /// Whether the slot is still this permit's to release: false only after
    /// `record` has sent into it.
    held: bool,
    lane: Arc<Lane>,
}

impl UsagePermit {
    /// Send the committed request's event into the reserved slot. Never
    /// blocks and cannot fail: the slot was reserved before admission. The
    /// event counts as unaccounted until the writer gives it a billing
    /// outcome.
    pub fn record(mut self, event: UsageEvent) {
        let queue = &self.lane.queue;
        let stats = &queue.stats[self.lane.index];
        // Counted from the moment it enters the queue until the writer gives
        // it a billing outcome; a writer that dies in between is therefore
        // able to say how many charges it was carrying. Counted before the
        // send, so the writer can never settle an event that was not counted.
        stats.enqueued.fetch_add(1, Ordering::Relaxed);
        let sent = self.lane.slots.send(event);
        self.held = false;
        // No wake per event: the writer drains on its flush tick. A lane that
        // reaches its ring point rings once, so a burst cannot outrun the
        // tick. A draining writer waits on every send.
        if sent.closed
            || (sent.held >= queue.ring_at
                && !stats.rung.load(Ordering::Relaxed)
                && !stats.rung.swap(true, Ordering::AcqRel))
        {
            queue.doorbell.ring();
        }
    }
}

impl Drop for UsagePermit {
    fn drop(&mut self) {
        // The slot is released first, so a draining writer woken here finds
        // it released rather than still outstanding.
        if self.held && self.lane.slots.release() {
            self.lane.queue.doorbell.ring();
        }
    }
}

impl tollgate_core::UsageSlot for UsagePermit {
    fn record(self, event: UsageEvent) {
        UsagePermit::record(self, event);
    }
}

/// Terminal accounting of a writer's lifetime, returned by
/// [`UsageWriter::shutdown`]. `lost` counts events that will never reach the
/// ledger; `unresolved` counts permits still outstanding when the drain
/// deadline expired — both reported, never silent.
///
/// Deliberately not [`Default`]: a zeroed report must never be conjurable
/// from a failure (`unwrap_or_default` on a dead task's `JoinError` is the
/// bug this type's history records — issue GL-41). Use [`WriterStats::ZERO`]
/// when a starting value is genuinely meant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterStats {
    /// Confirmed unattributed newly accepted events. Lost acknowledgements
    /// followed by duplicate replies cannot reconstruct historical counts.
    pub unattributed: u64,
    /// Acknowledged batches whose sink did not report attribution support.
    pub attribution_unreported_batches: u64,
    /// At least one cumulative outcome exceeded u64; its value is saturated.
    pub counter_overflow: bool,
    /// Events the sink newly recorded: billed.
    pub accepted: u64,
    /// Events whose request id the sink had already recorded, from a retried
    /// batch whose acknowledgement was lost. Ingest is idempotent
    /// (INVARIANTS.md 7), so these are not double charges; a steady rate
    /// points at acknowledgements lost to timeouts.
    pub duplicate: u64,
    /// Events the sink refused: unknown lease, lease-capability mismatch, no
    /// remaining accounting capacity, or units outside its storage domain.
    /// Bounded billing loss that has already happened, left for
    /// reconciliation. Normal is zero; a trickle usually means events land
    /// after their lease settled, so the drain deadline sits too close to
    /// `expiry_safety_margin + reclaim_grace`.
    pub rejected: u64,
    /// Newly billed charges declared failed that the sink credited as it
    /// recorded them (INVARIANTS.md 48). Alert on a rise: it is money returned
    /// on this application's own word.
    pub failures_credited: u64,
    /// The units of those charges.
    pub failure_units_credited: u64,
    /// Charges declared failed that the sink billed without a credit. An
    /// operator may still credit them.
    pub failures_declined: u64,
    /// Events that will never reach the ledger: batches the sink refused
    /// with a non-retryable error, and events the final flush could not
    /// deliver before its deadline, a deferred account's among them. Any nonzero value is committed charges
    /// that went unbilled. A healthy but unreachable sink leaves this at zero
    /// until shutdown, so alert on [`WriterHealth::ingest_age`] instead.
    pub lost: u64,
    /// Permits (in-flight requests or committed guards) that neither sent
    /// nor dropped before the drain deadline. Their charges are locally
    /// committed but unbilled; TTL reclaim bounds them (INVARIANTS.md GL-9).
    pub unresolved: u64,
}

impl WriterStats {
    /// A writer that has accounted for nothing yet.
    pub const ZERO: WriterStats = WriterStats {
        unattributed: 0,
        attribution_unreported_batches: 0,
        counter_overflow: false,
        accepted: 0,
        duplicate: 0,
        rejected: 0,
        failures_credited: 0,
        failure_units_credited: 0,
        failures_declined: 0,
        lost: 0,
        unresolved: 0,
    };
}

/// The writer task ended without reporting: it panicked, or it was aborted.
/// `unaccounted` is a *lower bound* on committed charges left with no billing
/// record — the events that had entered the queue but had not yet been given
/// an outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterShutdownError {
    /// Lower bound on committed charges that entered the queue and received
    /// no billing outcome before the task ended.
    pub unaccounted: u64,
    /// True when the task panicked, false when it was cancelled or aborted.
    pub panicked: bool,
}

impl std::fmt::Display for WriterShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cause = if self.panicked { "panicked" } else { "aborted" };
        write!(
            f,
            "usage writer {cause} before reporting; at least {} committed charge(s) have no billing record",
            self.unaccounted
        )
    }
}

impl std::error::Error for WriterShutdownError {}

/// Handle to the writer task.
pub struct UsageWriter {
    shutdown: watch::Sender<bool>,
    deadline: Arc<crate::ShutdownDeadline>,
    handle: Option<tokio::task::JoinHandle<WriterStats>>,
    counters: Arc<WriterCounters>,
    /// Only to read the queue's depth for [`UsageWriter::health`]: the slots,
    /// not the lanes, so this handle never keeps a lane open by itself.
    queue: Arc<[Arc<Slots>]>,
    queue_capacity: usize,
}

/// The fewest slots a lane is given.
///
/// A lane smaller than a burst turns the sibling fallback into the routine
/// path, and events that overflow into another lane are delivered in that
/// lane's order rather than their thread's. Within one lane a thread's events
/// keep their order; a queue too small for two such lanes keeps one, exactly
/// the single channel it replaced.
const MIN_LANE_CAPACITY: usize = 64;

/// How many lanes a queue of `capacity` slots gets: the host's parallelism as
/// a power of two, so the locality reduction is a mask, but never so many that
/// a lane falls below [`MIN_LANE_CAPACITY`].
fn lane_count(capacity: usize) -> usize {
    let parallelism = LocalSharding::available_parallelism()
        .get()
        .next_power_of_two();
    let affordable = capacity / MIN_LANE_CAPACITY;
    if affordable < 2 {
        return 1;
    }
    // A power of two no larger than what the capacity affords.
    parallelism.min(1 << affordable.ilog2())
}

/// `total` slots split exactly across `count` lanes; the sizes sum to `total`.
fn lane_capacity(total: usize, count: usize, index: usize) -> usize {
    total / count + usize::from(index < total % count)
}

impl UsageWriter {
    /// Validate `config` and start the writer task. Returns the cloneable
    /// request-side [`UsageRecorder`] and this owning handle, which must be
    /// retained and shut down; dropping it aborts the task and loses
    /// whatever is queued. Must be called within a Tokio runtime.
    ///
    /// # Errors
    ///
    /// [`UsageWriterConfigError`] when `config` fails validation; nothing is
    /// started.
    pub fn spawn(
        sink: Arc<dyn UsageSink>,
        clock: Arc<dyn Clock>,
        config: UsageWriterConfig,
    ) -> Result<(UsageRecorder, UsageWriter), UsageWriterConfigError> {
        config.validate()?;
        Ok(Self::spawn_lanes(
            sink,
            clock,
            config,
            lane_count(config.queue_capacity),
        ))
    }

    /// `spawn` with an explicit lane count, so the multi-lane paths can be
    /// tested on any host. `config` is already validated and `count` is at
    /// least one and at most `queue_capacity`.
    fn spawn_lanes(
        sink: Arc<dyn UsageSink>,
        clock: Arc<dyn Clock>,
        config: UsageWriterConfig,
        count: usize,
    ) -> (UsageRecorder, UsageWriter) {
        let slots: Arc<[Arc<Slots>]> = (0..count)
            .map(|index| {
                Arc::new(Slots::new(lane_capacity(
                    config.queue_capacity,
                    count,
                    index,
                )))
            })
            .collect();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let counters = Arc::new(WriterCounters::new());
        let stats: Arc<[LaneStats]> = (0..count)
            .map(|_| LaneStats {
                enqueued: AtomicU64::new(0),
                rung: AtomicBool::new(false),
            })
            .collect();
        counters
            .lanes
            .set(Arc::clone(&stats))
            .expect("a fresh counter set has no lanes yet");
        let smallest_lane = config.queue_capacity / count;
        let queue = Arc::new(Queue {
            stats,
            abandoned: (0..count).map(|_| AtomicBool::new(false)).collect(),
            doorbell: Doorbell::default(),
            closed: watch::Sender::new(false),
            // Ring at a batch, or at half a small lane so a burst rings before
            // the lane is full rather than only as it sheds.
            ring_at: config.max_batch.min(smallest_lane / 2).max(1),
            counters: Arc::clone(&counters),
        });
        let lanes: Arc<[Arc<Lane>]> = slots
            .iter()
            .enumerate()
            .map(|(index, slots)| {
                Arc::new(Lane {
                    slots: Arc::clone(slots),
                    index,
                    queue: Arc::clone(&queue),
                })
            })
            .collect();
        let deadline = Arc::new(crate::ShutdownDeadline::default());
        let handle = tokio::spawn(
            run(
                Writer {
                    sink,
                    clock,
                    config,
                    counters: Arc::clone(&counters),
                    deadline: Arc::clone(&deadline),
                },
                Lanes {
                    slots: Arc::clone(&slots),
                    next: 0,
                    queue: Arc::clone(&queue),
                },
                shutdown_rx,
            )
            // One writer serves every account, so the span carries the
            // queue's shape; account and lease identify individual events.
            .instrument(tracing::info_span!(
                "usage_writer",
                queue_capacity = config.queue_capacity,
                lanes = count,
                max_batch = config.max_batch
            )),
        );
        (
            UsageRecorder {
                lanes,
                layout: LocalSharding::new(
                    std::num::NonZeroUsize::new(count).expect("lane_count is at least one"),
                ),
                queue,
            },
            UsageWriter {
                shutdown,
                deadline,
                handle: Some(handle),
                counters,
                queue: slots,
                queue_capacity: config.queue_capacity,
            },
        )
    }

    /// The writer's accounting health, readable at any time — the same numbers
    /// [`UsageRecorder::health`] reports, for an embedder that holds this half.
    #[must_use]
    pub fn health(&self) -> WriterHealth {
        let depth = self.queue.iter().map(|slots| slots.held()).sum();
        self.counters.health(depth, self.queue_capacity)
    }

    /// Flush everything already enqueued, then stop. Call this *before*
    /// releasing leases — events must land while their lease is live.
    ///
    /// A writer task that died instead of reporting yields
    /// [`WriterShutdownError`] carrying the charges it was still holding —
    /// never a zeroed [`WriterStats`], which would be indistinguishable from
    /// a clean shutdown (INVARIANTS.md GL-8).
    pub async fn shutdown(mut self) -> Result<WriterStats, WriterShutdownError> {
        crate::signal(&self.shutdown, true, "usage-writer shutdown");
        let Some(handle) = self.handle.as_mut() else {
            // Unreachable through the public API: `shutdown` consumes the
            // handle, and `Drop` runs only afterwards.
            return Err(self.died(false));
        };
        // Borrow the handle so cancelling this future cannot detach billing.
        match handle.await {
            Ok(stats) => Ok(stats),
            Err(join) => Err(self.died(join.is_panic())),
        }
    }

    /// Constrain cleanup before signalling it, so a runtime's total budget
    /// governs the actual receives, ingests, and backoffs.
    pub(crate) fn stop_at(&self, deadline: tokio::time::Instant) {
        self.deadline.constrain(deadline);
        crate::signal(&self.shutdown, true, "usage-writer shutdown");
    }

    fn died(&self, panicked: bool) -> WriterShutdownError {
        WriterShutdownError {
            unaccounted: self.counters.unaccounted(),
            panicked,
        }
    }
}

impl Drop for UsageWriter {
    fn drop(&mut self) {
        // Dropped without shutdown(): abort rather than leak a detached
        // task. Ungraceful by definition — enqueued events die with it.
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// The writer's collaborators, fixed for the task's lifetime.
struct Writer {
    sink: Arc<dyn UsageSink>,
    clock: Arc<dyn Clock>,
    config: UsageWriterConfig,
    counters: Arc<WriterCounters>,
    deadline: Arc<crate::ShutdownDeadline>,
}

impl Writer {
    /// `events` events now have a billing outcome, so they no longer count
    /// against what a dying writer would be holding.
    fn account_for(&self, events: usize) {
        self.counters.settled(events as u64);
    }
}

/// The writer's half of the lanes.
struct Lanes {
    slots: Arc<[Arc<Slots>]>,
    /// The lane the next collection starts at.
    next: usize,
    queue: Arc<Queue>,
}

/// What one pass over the lanes found.
enum Collected {
    /// `batch` reached `max_batch`: deliver it before collecting more.
    Full,
    /// Every lane is empty for now. `disconnected` when no lane can ever yield
    /// again: every handle is gone, or the lanes were closed and every permit
    /// has resolved.
    Empty { disconnected: bool },
    /// The held events are at their bound, so the lanes are left to fill.
    Blocked,
}

impl Lanes {
    /// Refuse new reservations from this instant. Permits already handed out
    /// keep their slots and can still deliver into the drain. A closed lane
    /// reports disconnected only once it holds no slot: it is empty and every
    /// one of its permits has sent or dropped, never merely momentarily empty.
    /// Every permit that resolves from here rings the doorbell, so the drain
    /// waits on it rather than polling. Idempotent.
    fn close(&mut self) {
        for slots in self.slots.iter() {
            slots.close();
        }
        self.queue.closed.send_replace(true);
    }

    /// Move whatever the lanes hold into `batch`, up to `max_batch`, without
    /// waiting. An event of a deferred account joins the held ones instead. A
    /// lane's doorbell flag is cleared *before* the lane is read, so a send
    /// that lands after the read rings again rather than waiting a tick.
    ///
    /// The collection starts where the last one stopped: at the lane after one
    /// that gave events before the pass ended, or at one that was never read.
    /// A lane that never empties therefore delays each other lane by at most
    /// one batch per lane (INVARIANTS.md 8).
    fn collect(
        &mut self,
        held: &mut Held,
        batch: &mut Vec<UsageEvent>,
        max_batch: usize,
    ) -> Collected {
        let count = self.slots.len();
        let start = self.next;
        let mut disconnected = true;
        for index in (start..count).chain(0..start) {
            self.queue.stats[index].rung.store(false, Ordering::Release);
            let slots = &self.slots[index];
            let mut taken = false;
            loop {
                let stopped = if batch.len() >= max_batch {
                    Some(Collected::Full)
                } else if held.blocks() {
                    Some(Collected::Blocked)
                } else {
                    None
                };
                if let Some(stopped) = stopped {
                    self.next = if taken { (index + 1) % count } else { index };
                    return stopped;
                }
                let Some(event) = slots.take() else {
                    // Closed or abandoned, no slot can be reserved again, so
                    // holding none is final.
                    let sealed =
                        slots.is_closed() || self.queue.abandoned[index].load(Ordering::Acquire);
                    disconnected &= sealed && slots.held() == 0;
                    break;
                };
                taken = true;
                if let Some(event) = held.divert(event) {
                    batch.push(event);
                }
            }
        }
        Collected::Empty { disconnected }
    }
}

/// A writer that ends without draining — it panicked, or was aborted — closes
/// the queue, so that requests are shed rather than admitted against slots
/// nothing will read.
impl Drop for Lanes {
    fn drop(&mut self) {
        self.close();
        for slots in self.slots.iter() {
            while slots.take().is_some() {}
        }
    }
}

async fn run(writer: Writer, mut lanes: Lanes, mut shutdown: watch::Receiver<bool>) -> WriterStats {
    let config = writer.config;
    let max_batch = config.max_batch;
    let mut batch: Vec<UsageEvent> = Vec::with_capacity(max_batch);
    let mut held = Held::new(config.queue_capacity, Arc::clone(&writer.counters));

    loop {
        // Level check at every loop boundary: a shutdown observed anywhere
        // below (including inside the retry backoff) lands here.
        if *shutdown.borrow() {
            return final_flush(&writer, &mut lanes, &mut held, &mut batch).await;
        }

        // The writer never parks on a lane's receiver, so a send finds no
        // waker to wake (GL-137). It drains on this tick, which is when a
        // partial batch was due anyway, and earlier only when a lane rings.
        let deadline = tokio::time::sleep(config.flush_interval);
        tokio::pin!(deadline);
        let stop = loop {
            let due = tokio::select! {
                () = lanes.queue.doorbell.rung() => false,
                () = &mut deadline => true,
                changed = shutdown.changed() => {
                    // Err = sender dropped without shutdown(); treat both as
                    // stop so the task can never outlive its handle usefully.
                    if changed.is_err() || *shutdown.borrow() {
                        break true;
                    }
                    continue;
                }
                never = held.drive(&writer) => match never {},
            };
            let disconnected = loop {
                match lanes.collect(&mut held, &mut batch, max_batch) {
                    Collected::Full => {
                        // Retry until delivered or shutdown interrupts; either
                        // way the loop-top level check decides what happens next.
                        flush_retrying(&writer, &mut lanes, &mut held, &mut batch, &mut shutdown)
                            .await;
                        if *shutdown.borrow() || shutdown.has_changed().is_err() {
                            break false;
                        }
                    }
                    Collected::Empty { disconnected } => break disconnected,
                    Collected::Blocked => break false,
                }
            };
            if *shutdown.borrow() || shutdown.has_changed().is_err() {
                break true;
            }
            if due && !batch.is_empty() {
                flush_retrying(&writer, &mut lanes, &mut held, &mut batch, &mut shutdown).await;
            }
            // Every handle is gone: nothing can arrive, so stop as the channel's
            // close used to (the recorder's lanes ring as they drop).
            if disconnected {
                break true;
            }
            if due {
                break false;
            }
        };
        if stop {
            return final_flush(&writer, &mut lanes, &mut held, &mut batch).await;
        }
    }
}

/// Ingest `batch`, retrying with backoff until the sink answers (batch
/// cleared, anything it deferred moved to `held`) or shutdown is observed
/// (batch left intact for the final flush). Held accounts are retried meanwhile.
///
/// A call already in flight when shutdown arrives is finished rather than
/// dropped: the sink may have committed it, and discarding its answer would
/// send the batch again and report charges this writer billed as duplicates.
/// The wait spends the drain budget, which starts at that moment.
async fn flush_retrying(
    writer: &Writer,
    lanes: &mut Lanes,
    held: &mut Held,
    batch: &mut Vec<UsageEvent>,
    shutdown: &mut watch::Receiver<bool>,
) {
    let Writer {
        sink,
        clock,
        config,
        counters,
        ..
    } = writer;
    // An outage is a *duration*, not an event: retrying forever is the
    // designed behavior, so the only way it becomes visible is by reporting
    // when it began, and how long it lasted once it ends. `WriterStats` sees
    // none of this — a recovered outage produces a perfectly clean report.
    let mut outage: Option<(tokio::time::Instant, u64)> = None;
    loop {
        // A sink that hangs is indistinguishable from one that is merely slow,
        // and neither may park this task: the timeout turns both into the
        // ordinary retry path.
        // The same instant the batch is ingested with is the one recorded as
        // the last time the sink answered, so the health reading and the
        // ledger agree about when this batch happened.
        let now = clock.now();
        let outcome = alongside(writer, held, async {
            let ingest = tokio::time::timeout(config.ingest_timeout, deliver(&**sink, batch, now));
            tokio::pin!(ingest);
            tokio::select! {
                outcome = &mut ingest => Some(outcome),
                _ = shutdown.changed() => {
                    // New reservations are refused from the signal, not from
                    // the end of this call.
                    lanes.close();
                    let deadline = writer.deadline.begin(config.shutdown_drain_deadline);
                    tokio::time::timeout_at(deadline, ingest).await.ok()
                }
            }
        })
        .await;
        let Some(outcome) = outcome else {
            return;
        };
        match outcome {
            Ok(Ok(delivered)) => {
                if let Some((began, attempts)) = outage {
                    tracing::info!(
                        attempts,
                        outage_ms = began.elapsed().as_millis(),
                        "usage sink recovered"
                    );
                }
                counters.record_ingest(&delivered.report, now);
                writer.account_for(delivered.classified);
                held.defer(writer, batch);
                return;
            }
            // A refusal is a fact about this batch, not about the sink's
            // availability: replaying it unchanged earns the same answer
            // forever, and every event queued behind it waits for a recovery
            // that cannot come. Counted lost and dropped, so the queue drains
            // and later events bill — a permanent configuration or contract
            // error must not become an unbounded billing outage (GL-61).
            //
            // `lost` is the honest word for it: these events entered the queue
            // and will never reach the ledger. INVARIANTS GL-8 asks that they be
            // counted rather than silently dropped, not that they be delivered
            // by a sink that refuses them.
            Ok(Err(refused)) if !refused.is_retryable() => {
                counters.record_lost(batch.len() as u64);
                tracing::error!(
                    events = batch.len(),
                    %refused,
                    "usage sink refused this batch and will refuse it again; \
                     counted lost so later events are not blocked behind it"
                );
                writer.account_for(batch.len());
                batch.clear();
                return;
            }
            outcome => {
                let timed_out = outcome.is_err();
                let attempts = match &mut outage {
                    Some((_, attempts)) => {
                        *attempts += 1;
                        *attempts
                    }
                    none => {
                        // First failure of this outage: say so once at warn,
                        // then stay quiet at debug so a long outage does not
                        // become a log flood.
                        *none = Some((tokio::time::Instant::now(), 1));
                        // Which answer it was is what an operator acts on: a
                        // missing route is retried like an outage.
                        let cause: &dyn std::fmt::Display = match &outcome {
                            Ok(Err(error)) => error,
                            _ => &"the call timed out",
                        };
                        tracing::warn!(
                            events = batch.len(),
                            timed_out,
                            %cause,
                            "usage sink failing; batching up and retrying"
                        );
                        1
                    }
                };
                if attempts > 1 {
                    tracing::debug!(attempts, timed_out, "usage sink still failing");
                }
                // A signal observed during the call has been consumed, so a
                // stopping writer must not sit out the backoff waiting for it.
                if !(*shutdown.borrow() || shutdown.has_changed().is_err()) {
                    alongside(writer, held, async {
                        tokio::select! {
                            _ = tokio::time::sleep(config.retry_backoff) => {}
                            _ = shutdown.changed() => {}
                        }
                    })
                    .await;
                }
                // Level check covers every wake-up path: backoff elapsed,
                // signal received, or sender dropped.
                if *shutdown.borrow() || shutdown.has_changed().is_err() {
                    if let Some((began, attempts)) = outage {
                        tracing::warn!(
                            attempts,
                            outage_ms = began.elapsed().as_millis(),
                            events = batch.len(),
                            "shutdown observed during a sink outage; \
                             the final flush decides these events' fate"
                        );
                    }
                    return;
                }
            }
        }
    }
}

/// Drain the channel until every outstanding permit resolves or the
/// configured deadline expires, giving each batch a bounded number of
/// delivery attempts. Whatever cannot be delivered is *reported* lost;
/// permits still outstanding at the deadline are *reported* unresolved. A
/// deadline expiry can therefore never look like a clean flush, and the
/// drain can never block past its bound. Held accounts are retried alongside,
/// and until the deadline once the lanes are drained; each is given the same
/// bounded number of failed attempts before its events are reported lost.
async fn final_flush(
    writer: &Writer,
    lanes: &mut Lanes,
    held: &mut Held,
    batch: &mut Vec<UsageEvent>,
) -> WriterStats {
    let config = &writer.config;
    let max_batch = config.max_batch;
    lanes.close();
    held.begin_drain();
    let deadline = writer.deadline.within(config.shutdown_drain_deadline);
    let mut expired = false;
    loop {
        let drained = loop {
            match lanes.collect(held, batch, max_batch) {
                Collected::Full => flush_bounded(writer, held, batch, deadline).await,
                Collected::Empty { disconnected } => break disconnected,
                // A draining writer takes everything the lanes hold.
                Collected::Blocked => break false,
            }
        };
        if drained || expired {
            if !batch.is_empty() {
                flush_bounded(writer, held, batch, deadline).await;
            }
            // A final sweep after the deadline has already collected anything
            // that was queued, so what remains outstanding is permits.
            if !drained {
                writer
                    .counters
                    .set_unresolved(outstanding_permits(&lanes.slots));
            }
            // Expiry is reported below, by what is still held.
            tokio::time::timeout_at(deadline, held.finish(writer))
                .await
                .ok();
            held.abandon(writer);
            return writer.counters.stats();
        }
        // Each wake is a resolved permit, a dropped lane, or the deadline; the
        // finite permit set bounds the loop. One more sweep follows an expiry.
        let resolved = tokio::time::timeout_at(deadline, lanes.queue.doorbell.rung());
        if alongside(writer, held, resolved).await.is_err() {
            expired = true;
        }
    }
}

/// Attempts the final flush gives a batch, and a deferred account, before it
/// counts their events lost.
const FINAL_FLUSH_ATTEMPTS: u32 = 3;

/// Ingest `batch` with a bounded number of attempts, none of which may run
/// past the drain `deadline`; an undeliverable batch is counted lost, and
/// whatever the sink deferred moves to `held`. The batch is cleared either way.
async fn flush_bounded(
    writer: &Writer,
    held: &mut Held,
    batch: &mut Vec<UsageEvent>,
    deadline: tokio::time::Instant,
) {
    let Writer {
        sink,
        clock,
        config,
        counters,
        ..
    } = writer;
    let mut classified = None;
    for attempt in 1..=FINAL_FLUSH_ATTEMPTS {
        // Two bounds, whichever is sooner: one call may not exceed the ingest
        // timeout, and the drain as a whole may not exceed its deadline. A
        // timed-out call is a failed attempt — never a silent success.
        let attempt_deadline = deadline.min(tokio::time::Instant::now() + config.ingest_timeout);
        let now = clock.now();
        let attempted = tokio::time::timeout_at(attempt_deadline, deliver(&**sink, batch, now));
        match alongside(writer, held, attempted).await {
            Ok(Ok(delivered)) => {
                counters.record_ingest(&delivered.report, now);
                classified = Some(delivered.classified);
                break;
            }
            // The sink's refusal is final, so the batches behind this one get
            // what is left of the budget.
            Ok(Err(refused)) if !refused.is_retryable() => break,
            // An error and a call that ran out of time are the same failed
            // attempt: only the attempts and the deadline give up on a batch.
            _ if attempt < FINAL_FLUSH_ATTEMPTS => {
                // The backoff sleeps into whatever budget is left, never past
                // it. Sleeping the full `retry_backoff` here overran the
                // deadline by up to `2 * retry_backoff`, because the comment
                // claiming otherwise was attached to the *timeout* arm while
                // this one — an ordinary store error, and the common case —
                // slept unconditionally (GL-63).
                //
                // That overrun is not merely a slow shutdown. The drain's
                // budget is sized inside `expiry_safety_margin + reclaim_grace`
                // (GL-12), and the leases are released after it: overrunning
                // lets the expiry sweep settle them first and forfeit their
                // unspent units. Bounding by attempt *count* alone is not a
                // bound (GL-18).
                let backoff = tokio::time::sleep_until(
                    deadline.min(tokio::time::Instant::now() + config.retry_backoff),
                );
                alongside(writer, held, backoff).await;
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
            }
            _ => {}
        }
    }
    // Delivered or lost, every event is reported or held for a later report.
    if let Some(classified) = classified {
        writer.account_for(classified);
        held.defer(writer, batch);
    } else {
        counters.record_lost(batch.len() as u64);
        writer.account_for(batch.len());
        batch.clear();
    }
}

/// What a fresh batch's ingest classified.
struct Delivered {
    report: IngestReport,
    /// How many events left the batch with an outcome.
    classified: usize,
}

/// Offer `batch` to the sink, accepting a deferral. On success only the
/// deferred events remain in `batch`; otherwise it is unchanged, as it is if
/// this future is dropped.
async fn deliver(
    sink: &dyn UsageSink,
    batch: &mut Vec<UsageEvent>,
    now: Timestamp,
) -> Result<Delivered, IngestError> {
    let outcome = sink.ingest_deferring(batch, now).await?;
    let submitted = batch.len();
    let report = outcome.settle(batch).map_err(IngestError::Unavailable)?;
    Ok(Delivered {
        report,
        classified: submitted - batch.len(),
    })
}

/// Offer `events` to the sink all or nothing, so that it waits for a held
/// record rather than deferring it again.
async fn ingest_checked(
    sink: &dyn UsageSink,
    events: &[UsageEvent],
    now: Timestamp,
) -> Result<IngestReport, IngestError> {
    let report = sink.ingest(events, now).await?;
    report
        .validate(events.len())
        .map_err(IngestError::Unavailable)?;
    Ok(report)
}

/// Run `work`, retrying held accounts while it is pending.
async fn alongside<T>(writer: &Writer, held: &mut Held, work: impl Future<Output = T>) -> T {
    tokio::select! {
        output = work => output,
        never = held.drive(writer) => match never {},
    }
}

/// The events of deferred accounts, held beside the queue until the sink
/// records them, and the one retry in flight for them.
///
/// Each event is still unaccounted: it leaves this structure only recorded or
/// counted lost. An account is retried alone, through [`UsageSink::ingest`],
/// so the sink waits for its record and no other account's events wait with it.
struct Held {
    backlogs: BTreeMap<AccountId, Backlog>,
    /// Events across every backlog.
    events: usize,
    /// How many may be held before the lanes are left to fill. A batch already
    /// with the sink can add its own events beyond it.
    limit: usize,
    /// Set by the final flush: nothing blocks, and failed attempts are counted.
    draining: bool,
    /// The bound has been reported and has not been left since.
    reported_full: bool,
    retry: Option<Retry>,
    /// Where the held counts are published, on every change.
    counters: Arc<WriterCounters>,
}

struct Backlog {
    /// Oldest first.
    events: VecDeque<UsageEvent>,
    /// When the account is next retried. The account due longest goes first,
    /// so one that keeps failing cannot keep the others waiting.
    due: tokio::time::Instant,
    since: tokio::time::Instant,
    /// Consecutive failed attempts since the drain began.
    failed: u32,
}

type RetryCall = Pin<
    Box<
        dyn Future<Output = Result<Result<IngestReport, IngestError>, tokio::time::error::Elapsed>>
            + Send,
    >,
>;

/// One account's retry. It is kept here, not in a caller's future, so that it
/// is finished rather than dropped when the writer moves on to something else,
/// shutdown included (INVARIANTS.md 18).
struct Retry {
    account: AccountId,
    /// How many of the backlog's oldest events the call carries.
    events: usize,
    now: Timestamp,
    call: RetryCall,
}

impl Held {
    fn new(limit: usize, counters: Arc<WriterCounters>) -> Held {
        Held {
            backlogs: BTreeMap::new(),
            events: 0,
            limit,
            draining: false,
            reported_full: false,
            retry: None,
            counters,
        }
    }

    /// Whether the lanes must be left alone for now.
    fn blocks(&mut self) -> bool {
        let full = !self.draining && self.events >= self.limit;
        if full && !self.reported_full {
            self.reported_full = true;
            tracing::warn!(
                deferred = self.events,
                limit = self.limit,
                "deferred usage is at its bound; the queue is left to fill until \
                 a held account is recorded"
            );
        }
        full
    }

    /// Keep `event` if its account is held, so that it cannot overtake the ones
    /// waiting; otherwise hand it back.
    fn divert(&mut self, event: UsageEvent) -> Option<UsageEvent> {
        let Some(backlog) = self.backlogs.get_mut(&event.account_id) else {
            return Some(event);
        };
        backlog.events.push_back(event);
        self.events += 1;
        self.publish();
        None
    }

    /// Take everything left in `batch`, which the sink deferred. An account
    /// held from now is retried after one backoff.
    fn defer(&mut self, writer: &Writer, batch: &mut Vec<UsageEvent>) {
        let now = tokio::time::Instant::now();
        for event in batch.drain(..) {
            let backlog = self.backlogs.entry(event.account_id).or_insert_with(|| {
                tracing::warn!(
                    account = %event.account_id,
                    "usage sink deferred an account; holding its events and retrying them \
                     apart from other accounts"
                );
                Backlog {
                    events: VecDeque::new(),
                    due: now + writer.config.retry_backoff,
                    since: now,
                    failed: 0,
                }
            });
            backlog.events.push_back(event);
            self.events += 1;
        }
        self.publish();
    }

    /// Retry held accounts, never returning. Dropping the future loses nothing:
    /// a call in flight stays in `self`.
    async fn drive(&mut self, writer: &Writer) -> Infallible {
        self.finish(writer).await;
        std::future::pending().await
    }

    /// Retry held accounts until none is left.
    async fn finish(&mut self, writer: &Writer) {
        while !self.backlogs.is_empty() {
            self.step(writer).await;
        }
    }

    /// Finish the retry in flight, first starting one for the account that has
    /// been due longest if there is none.
    async fn step(&mut self, writer: &Writer) {
        if self.retry.is_none() {
            let (&account, backlog) = self
                .backlogs
                .iter()
                .min_by_key(|(_, backlog)| backlog.due)
                .expect("a step is taken only while an account is held");
            tokio::time::sleep_until(backlog.due).await;
            let events: Vec<UsageEvent> = backlog
                .events
                .iter()
                .take(writer.config.max_batch)
                .copied()
                .collect();
            let sink = Arc::clone(&writer.sink);
            let timeout = writer.config.ingest_timeout;
            let now = writer.clock.now();
            self.retry = Some(Retry {
                account,
                events: events.len(),
                now,
                call: Box::pin(async move {
                    tokio::time::timeout(timeout, ingest_checked(&*sink, &events, now)).await
                }),
            });
        }
        let retry = self.retry.as_mut().expect("started above");
        let outcome = retry.call.as_mut().await;
        let retry = self.retry.take().expect("it just answered");
        self.answered(writer, &retry, outcome);
    }

    fn answered(
        &mut self,
        writer: &Writer,
        retry: &Retry,
        outcome: Result<Result<IngestReport, IngestError>, tokio::time::error::Elapsed>,
    ) {
        let account = retry.account;
        match outcome {
            Ok(Ok(report)) => {
                writer.counters.record_ingest(&report, retry.now);
                self.resolve(writer, account, retry.events);
            }
            // Final for these events, as for a fresh batch.
            Ok(Err(error)) if !error.is_retryable() => {
                writer.counters.record_lost(retry.events as u64);
                tracing::error!(
                    %account,
                    events = retry.events,
                    refused = %error,
                    "usage sink refused a deferred account's events and will refuse \
                     them again; counted lost"
                );
                self.resolve(writer, account, retry.events);
            }
            outcome => {
                let backlog = self
                    .backlogs
                    .get_mut(&account)
                    .expect("a retried account stays held until it answers");
                tracing::debug!(
                    %account,
                    timed_out = outcome.is_err(),
                    "deferred account still not recorded"
                );
                if self.draining {
                    backlog.failed += 1;
                    if backlog.failed == FINAL_FLUSH_ATTEMPTS {
                        let events = backlog.events.len();
                        writer.counters.record_lost(events as u64);
                        self.resolve(writer, account, events);
                        return;
                    }
                }
                backlog.due = tokio::time::Instant::now() + writer.config.retry_backoff;
            }
        }
    }

    /// The oldest `events` of `account`'s backlog now have an outcome. What
    /// remains is due at once, behind any account that has waited longer.
    fn resolve(&mut self, writer: &Writer, account: AccountId, events: usize) {
        let backlog = self
            .backlogs
            .get_mut(&account)
            .expect("a retried account stays held until it answers");
        backlog.events.drain(..events);
        backlog.failed = 0;
        backlog.due = tokio::time::Instant::now();
        if backlog.events.is_empty() {
            tracing::info!(
                %account,
                held_ms = backlog.since.elapsed().as_millis(),
                "deferred account has no events left held"
            );
            self.backlogs.remove(&account);
        }
        self.events -= events;
        self.reported_full &= self.events >= self.limit;
        self.publish();
        writer.account_for(events);
    }

    /// The final flush has begun: every account is due, and failures count.
    fn begin_drain(&mut self) {
        self.draining = true;
        let now = tokio::time::Instant::now();
        for backlog in self.backlogs.values_mut() {
            backlog.due = now;
        }
    }

    /// The drain is over. Whatever is still held will never be recorded by this
    /// writer, including a retry still in flight.
    fn abandon(&mut self, writer: &Writer) {
        self.retry = None;
        writer.counters.record_lost(self.events as u64);
        writer.account_for(self.events);
        self.backlogs.clear();
        self.events = 0;
        self.publish();
    }

    fn publish(&self) {
        self.counters
            .deferred
            .store(self.events as u64, Ordering::Relaxed);
        self.counters
            .deferred_accounts
            .store(self.backlogs.len() as u64, Ordering::Relaxed);
    }
}

/// Slots still held at the drain deadline.
fn outstanding_permits(lanes: &[Arc<Slots>]) -> u64 {
    lanes.iter().map(|slots| slots.held() as u64).sum()
}

#[cfg(test)]
mod layout_tests {
    #[test]
    fn attribution_and_existing_outcome_counters_saturate_visibly() {
        use super::*;
        use tracing_subscriber::layer::SubscriberExt;
        #[derive(Clone)]
        struct OverflowEvents(Arc<AtomicU64>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for OverflowEvents {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                struct Fields(bool);
                impl tracing::field::Visit for Fields {
                    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {
                    }
                    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
                        if field.name() == "counter_overflow" {
                            self.0 = value;
                        }
                    }
                }
                let mut fields = Fields(false);
                event.record(&mut fields);
                if fields.0 {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let events = Arc::new(AtomicU64::new(0));
        // This unit-test binary has one subscriber. Overflow is reached only
        // here; global installation also makes tracing's callsite cache stable.
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(OverflowEvents(events.clone())),
        )
        .unwrap();
        let counters = WriterCounters::new();
        for counter in [
            &counters.accepted,
            &counters.duplicate,
            &counters.rejected,
            &counters.failures_credited,
            &counters.failure_units_credited,
            &counters.failures_declined,
            &counters.lost,
            &counters.unattributed,
            &counters.attribution_unreported_batches,
        ] {
            counter.store(u64::MAX - 1, Ordering::Relaxed);
            counters.add_outcome(counter, 1);
            assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
            counters.add_outcome(counter, 1);
            assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
        }
        assert!(counters.stats().counter_overflow);
        assert_eq!(events.load(Ordering::Relaxed), 1);
        let counters = WriterCounters::new();
        counters.record_ingest(
            &tollgate_store::IngestReport {
                accepted: 4,
                duplicate: 2,
                rejected: 1,
                unattributed: Some(3),
                failures: tollgate_store::ReportedFailures {
                    credited: 2,
                    credited_units: 50,
                    declined: 1,
                },
            },
            Timestamp::UNIX_EPOCH,
        );
        counters.record_ingest(
            &tollgate_store::IngestReport::default(),
            Timestamp::UNIX_EPOCH,
        );
        let stats = counters.stats();
        assert_eq!(
            (
                stats.failures_credited,
                stats.failure_units_credited,
                stats.failures_declined,
            ),
            (2, 50, 1)
        );
        assert_eq!(
            (
                stats.accepted,
                stats.duplicate,
                stats.rejected,
                stats.unattributed,
                stats.attribution_unreported_batches
            ),
            (4, 2, 1, 3, 1)
        );
        assert!(!stats.counter_overflow);
    }

    use super::{Contended, UsageWriter, UsageWriterConfig};
    use jiff::Timestamp;
    use std::sync::Arc;

    #[tokio::test(start_paused = true)]
    async fn a_runtime_stop_closes_the_queue_and_bounds_the_actual_drain() {
        let (recorder, writer) = UsageWriter::spawn(
            tollgate_store::MemoryStore::new(tollgate_store::GrantPolicy::default()).unwrap(),
            Arc::new(crate::ManualClock::new(
                Timestamp::from_second(100).unwrap(),
            )),
            UsageWriterConfig {
                queue_capacity: 1,
                max_batch: 1,
                flush_interval: std::time::Duration::from_millis(1),
                retry_backoff: std::time::Duration::from_millis(1),
                shutdown_drain_deadline: std::time::Duration::from_millis(100),
                ingest_timeout: std::time::Duration::from_millis(1),
            },
        )
        .unwrap();
        let permit = recorder.try_reserve().unwrap();
        let began = tokio::time::Instant::now();
        writer.stop_at(began + std::time::Duration::from_millis(5));
        tokio::time::timeout(std::time::Duration::from_millis(1), recorder.closed())
            .await
            .unwrap();
        let stats = writer.shutdown().await.unwrap();
        assert_eq!(stats.unresolved, 1);
        assert_eq!(began.elapsed(), std::time::Duration::from_millis(5));
        drop(permit);
    }

    #[test]
    fn request_path_counters_are_isolated_on_supported_cache_lines() {
        assert_eq!(align_of::<Contended>(), 128);
        assert_eq!(size_of::<Contended>(), 128);
    }
}

#[cfg(test)]
mod lane_tests {
    use super::*;
    use std::sync::Mutex;
    use std::time::Duration;
    use tollgate_core::{AccountId, CostUnits, PolicyRevision, RequestId, UsageSource};
    use tollgate_store::{IngestError, IngestReport};

    /// Accepts everything and remembers which request ids it was given.
    #[derive(Default)]
    struct Recording(Mutex<Vec<u128>>);

    #[async_trait::async_trait]
    impl UsageSink for Recording {
        async fn ingest(
            &self,
            events: &[UsageEvent],
            _now: Timestamp,
        ) -> Result<IngestReport, IngestError> {
            self.0
                .lock()
                .unwrap()
                .extend(events.iter().map(|event| event.request_id.0));
            Ok(IngestReport {
                accepted: events.len() as u64,
                unattributed: Some(0),
                ..IngestReport::default()
            })
        }
    }

    /// How one call to a [`Scripted`] sink ends.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Call {
        Answers,
        Errors,
        Hangs,
        Refuses,
    }

    /// Plays one outcome per call, then answers.
    struct Scripted {
        script: Vec<Call>,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl UsageSink for Scripted {
        async fn ingest(
            &self,
            events: &[UsageEvent],
            _now: Timestamp,
        ) -> Result<IngestReport, IngestError> {
            let call = self.calls.fetch_add(1, Ordering::Relaxed);
            let unwell = tollgate_store::StoreError("scripted".into());
            match self.script.get(call).copied().unwrap_or(Call::Answers) {
                Call::Answers => Ok(IngestReport {
                    accepted: events.len() as u64,
                    unattributed: Some(0),
                    ..IngestReport::default()
                }),
                Call::Errors => Err(IngestError::Unavailable(unwell)),
                Call::Hangs => std::future::pending().await,
                Call::Refuses => Err(IngestError::Refused(unwell)),
            }
        }
    }

    /// Queue one event, shut down, and return what the drain made of it, the
    /// calls it made and how long it took.
    fn drain(script: &[Call], config: UsageWriterConfig) -> (WriterStats, usize, Duration) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let sink = Arc::new(Scripted {
                script: script.to_vec(),
                calls: Default::default(),
            });
            let (recorder, writer) = UsageWriter::spawn(
                Arc::clone(&sink) as Arc<dyn UsageSink>,
                Arc::new(crate::ManualClock::new(
                    Timestamp::from_second(100).unwrap(),
                )),
                config,
            )
            .unwrap();
            recorder.try_reserve().unwrap().record(event(1));
            // The task has not run yet, so the drain makes every call.
            let began = tokio::time::Instant::now();
            let stats = writer.shutdown().await.unwrap();
            (stats, sink.calls.load(Ordering::Relaxed), began.elapsed())
        })
    }

    /// One timed-out call is one failed attempt, with the rest of the budget
    /// still to spend (INVARIANTS.md 45).
    #[test]
    fn the_drain_retries_a_call_that_timed_out() {
        let mut config = config(8, 8);
        config.ingest_timeout = Duration::from_secs(2);
        config.shutdown_drain_deadline = Duration::from_secs(30);
        let (stats, calls, _) = drain(&[Call::Hangs], config);
        assert_eq!((stats.accepted, stats.lost, calls), (1, 0, 2));
    }

    #[test]
    fn the_drain_offers_a_refused_batch_once() {
        let (stats, calls, took) = drain(&[Call::Refuses], config(8, 8));
        assert_eq!((stats.accepted, stats.lost, calls), (0, 1, 1));
        assert!(took < config(8, 8).retry_backoff, "{took:?}");
    }

    proptest::proptest! {
        /// Whatever the sink does and however the bounds relate, the drain
        /// gives up on a batch only once it was refused, its attempts are spent
        /// or the deadline has passed (INVARIANTS.md 45).
        #[test]
        fn the_drain_gives_up_only_for_a_stated_reason(
            script in proptest::collection::vec(
                proptest::sample::select(vec![
                    Call::Answers, Call::Errors, Call::Hangs, Call::Refuses,
                ]),
                0..5,
            ),
            timeout in 1_u64..8,
            backoff in 1_u64..8,
            budget in 1_u64..30,
        ) {
            let mut config = config(8, 8);
            config.ingest_timeout = Duration::from_millis(timeout * 10);
            config.retry_backoff = Duration::from_millis(backoff * 10);
            config.shutdown_drain_deadline = Duration::from_millis(budget * 10);
            let (stats, calls, took) = drain(&script, config);

            // The contract, walked in units of ten milliseconds.
            let (mut at, mut made, mut delivered) = (0, 0, false);
            while made < FINAL_FLUSH_ATTEMPTS as usize {
                let call = script.get(made).copied().unwrap_or(Call::Answers);
                made += 1;
                match call {
                    Call::Answers => delivered = true,
                    Call::Errors => {}
                    Call::Hangs => at = budget.min(at + timeout),
                    Call::Refuses => {}
                }
                if delivered || call == Call::Refuses || made == FINAL_FLUSH_ATTEMPTS as usize {
                    break;
                }
                at = budget.min(at + backoff);
                if at >= budget {
                    break;
                }
            }
            proptest::prop_assert_eq!(calls, made);
            proptest::prop_assert_eq!(
                (stats.accepted, stats.lost),
                if delivered { (1, 0) } else { (0, 1) }
            );
            proptest::prop_assert!(took <= config.shutdown_drain_deadline + Duration::from_millis(2));
        }
    }

    fn event(id: u128) -> UsageEvent {
        UsageEvent::new(
            RequestId(id),
            AccountId(1),
            UsageSource::Overage,
            CostUnits(1),
            Timestamp::from_second(100).unwrap(),
            PolicyRevision::UNSTATED,
            None,
        )
    }

    fn config(queue_capacity: usize, max_batch: usize) -> UsageWriterConfig {
        UsageWriterConfig {
            queue_capacity,
            max_batch,
            flush_interval: Duration::from_secs(60),
            retry_backoff: Duration::from_millis(10),
            shutdown_drain_deadline: Duration::from_secs(5),
            ingest_timeout: Duration::from_secs(5),
        }
    }

    fn spawn(
        sink: &Arc<Recording>,
        queue_capacity: usize,
        max_batch: usize,
        lanes: usize,
    ) -> (UsageRecorder, UsageWriter) {
        UsageWriter::spawn_lanes(
            Arc::clone(sink) as Arc<dyn UsageSink>,
            Arc::new(crate::ManualClock::new(
                Timestamp::from_second(100).unwrap(),
            )),
            config(queue_capacity, max_batch),
            lanes,
        )
    }

    #[test]
    fn lanes_partition_the_capacity_exactly_and_never_go_below_their_floor() {
        for (total, count) in [(256, 4), (4_096, 16), (100, 3), (7, 7)] {
            let sizes: Vec<usize> = (0..count).map(|i| lane_capacity(total, count, i)).collect();
            assert_eq!(sizes.iter().sum::<usize>(), total, "{total}/{count}");
            assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1);
        }
        assert_eq!(lane_count(1), 1);
        assert_eq!(
            lane_count(MIN_LANE_CAPACITY * 2 - 1),
            1,
            "one lane below two floors"
        );
        for capacity in [128, 4_096, 65_536] {
            let count = lane_count(capacity);
            assert!(count.is_power_of_two());
            assert!(
                capacity / count >= MIN_LANE_CAPACITY,
                "{capacity} -> {count}"
            );
        }
    }

    /// A full lane is not a full queue: one thread, whose own lane fills first,
    /// still reserves every slot of every lane, and the next request sheds at
    /// exactly `queue_capacity` (INVARIANTS.md GL-8).
    #[tokio::test(start_paused = true)]
    async fn the_shed_point_is_the_whole_queue_across_lanes() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        let permits: Vec<_> = (0..256).map(|_| recorder.try_reserve().unwrap()).collect();
        assert_eq!(recorder.health().queue_depth, 256);
        assert_eq!(recorder.health().queue_capacity, 256);
        assert_eq!(
            recorder.try_reserve().err(),
            Some(DenyReason::AccountingBackpressure)
        );
        assert_eq!(recorder.health().shed, 1);
        drop(permits);
        assert_eq!(recorder.health().queue_depth, 0);
        assert!(writer.shutdown().await.unwrap().unresolved == 0);
    }

    /// Events in every lane are delivered by the drain, and permits still held
    /// in several lanes at the deadline are all reported unresolved.
    #[tokio::test(start_paused = true)]
    async fn the_drain_delivers_every_lane_and_reports_every_lanes_permits() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 256, 4);
        // 200 records from one thread fill its lane and spill into the rest.
        for id in 0..200 {
            recorder.try_reserve().unwrap().record(event(id));
        }
        assert_eq!(recorder.health().unaccounted, 200);
        let held: Vec<_> = (0..40).map(|_| recorder.try_reserve().unwrap()).collect();
        let stats = writer.shutdown().await.unwrap();
        let mut delivered = sink.0.lock().unwrap().clone();
        delivered.sort_unstable();
        assert_eq!(
            delivered,
            (0..200).collect::<Vec<_>>(),
            "every lane drained"
        );
        assert_eq!(stats.accepted, 200);
        assert_eq!(
            stats.unresolved, 40,
            "permits held across lanes are all reported"
        );
        assert_eq!(recorder.health().unaccounted, 0);
        drop(held);
    }

    /// A permit that resolves during the drain wakes it: the drain returns as
    /// soon as the last one does, not at its deadline.
    #[tokio::test(start_paused = true)]
    async fn a_resolving_permit_in_any_lane_completes_the_drain() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        let held: Vec<_> = (0..100).map(|_| recorder.try_reserve().unwrap()).collect();
        let began = tokio::time::Instant::now();
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            for (id, permit) in (0..).zip(held) {
                permit.record(event(id));
            }
        });
        let stats = writer.shutdown().await.unwrap();
        release.await.unwrap();
        assert_eq!(stats.accepted, 100);
        assert_eq!(stats.unresolved, 0);
        assert_eq!(
            began.elapsed(),
            Duration::from_millis(50),
            "woken, not timed out"
        );
    }

    /// A lane that reaches its ring point is delivered before the flush tick,
    /// so a burst cannot back up to the shed point waiting for it.
    #[tokio::test(start_paused = true)]
    async fn a_full_batch_is_delivered_before_the_tick() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 16, 4);
        for id in 0..16 {
            recorder.try_reserve().unwrap().record(event(id));
        }
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(sink.0.lock().unwrap().len(), 16, "delivered without a tick");
        assert_eq!(writer.shutdown().await.unwrap().accepted, 16);
    }

    /// Below the ring point nothing wakes the writer; the tick delivers.
    #[tokio::test(start_paused = true)]
    async fn a_partial_batch_waits_for_the_tick() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        for id in 0..3 {
            recorder.try_reserve().unwrap().record(event(id));
        }
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(sink.0.lock().unwrap().is_empty(), "no wake per event");
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(sink.0.lock().unwrap().len(), 3, "the tick delivered it");
        assert_eq!(writer.shutdown().await.unwrap().accepted, 3);
    }

    /// Lanes exist so request threads stay off one another's cache lines: a
    /// queue with room for it gets a lane per hardware thread, and the
    /// smallest queue that affords two floors gets two (GL-137).
    #[test]
    fn an_ample_queue_has_a_lane_for_every_hardware_thread() {
        let parallelism = LocalSharding::available_parallelism().get();
        let ample = parallelism.next_power_of_two() * MIN_LANE_CAPACITY;
        for capacity in [ample, ample * 4] {
            assert!(lane_count(capacity) >= parallelism, "{capacity}");
        }
        assert_eq!(lane_count(MIN_LANE_CAPACITY * 2), parallelism.min(2));
    }

    /// Below its ring point a lane wakes nobody, so the writer does not even
    /// read it before the tick; reaching the ring point — half a lane, when
    /// that is less than a batch — wakes it (GL-137).
    #[tokio::test(start_paused = true)]
    async fn a_lane_rings_the_writer_at_half_its_capacity_and_not_before() {
        let sink = Arc::new(Recording::default());
        // Four lanes of 64 slots, so the ring point is 32; one thread records
        // into one lane.
        let (recorder, writer) = spawn(&sink, 256, 256, 4);
        for id in 0..31 {
            recorder.try_reserve().unwrap().record(event(id));
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                u128::try_from(recorder.health().queue_depth).unwrap(),
                id + 1,
                "event {id} woke the writer"
            );
        }
        recorder.try_reserve().unwrap().record(event(31));
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(recorder.health().queue_depth, 0, "the ring point drains");
        assert_eq!(writer.shutdown().await.unwrap().accepted, 32);
    }

    /// A permit dropped unrecorded — a denial or a cancellation — also
    /// resolves it, so the drain finishes then and not at its deadline.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_permit_completes_the_drain() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        let held: Vec<_> = (0..3).map(|_| recorder.try_reserve().unwrap()).collect();
        let began = tokio::time::Instant::now();
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(held);
        });
        let stats = writer.shutdown().await.unwrap();
        release.await.unwrap();
        assert_eq!(stats.unresolved, 0);
        assert_eq!(
            began.elapsed(),
            Duration::from_millis(50),
            "woken, not timed out"
        );
    }

    /// Reserve in lane `index`, whichever lane this thread would choose.
    fn reserve_in(recorder: &UsageRecorder, index: usize) -> UsagePermit {
        let lane = &recorder.lanes[index];
        lane.slots.reserve().expect("the lane has room");
        UsagePermit {
            held: true,
            lane: Arc::clone(lane),
        }
    }

    /// Records each batch and, until it has taken `rounds` of them, sends two
    /// more events into lane zero, so that lane is never found empty.
    struct Replenishing {
        recorder: std::sync::OnceLock<UsageRecorder>,
        batches: Mutex<Vec<Vec<u128>>>,
        rounds: usize,
    }

    #[async_trait::async_trait]
    impl UsageSink for Replenishing {
        async fn ingest(
            &self,
            events: &[UsageEvent],
            _now: Timestamp,
        ) -> Result<IngestReport, IngestError> {
            let taken = {
                let mut batches = self.batches.lock().unwrap();
                batches.push(events.iter().map(|event| event.request_id.0).collect());
                batches.len()
            };
            if taken < self.rounds {
                let recorder = self.recorder.get().expect("set before any send");
                for id in 0..2 {
                    reserve_in(recorder, 0).record(event(1000 + 2 * taken as u128 + id));
                }
            }
            Ok(IngestReport {
                accepted: events.len() as u64,
                unattributed: Some(0),
                ..IngestReport::default()
            })
        }
    }

    /// A lane that is refilled during every ingest delays each other lane by at
    /// most one batch per lane: each batch starts after the lane that filled
    /// the last, and a lane the batch had no room to read is read first
    /// (INVARIANTS.md 8).
    #[tokio::test(start_paused = true)]
    async fn a_lane_that_never_empties_does_not_starve_the_others() {
        let sink = Arc::new(Replenishing {
            recorder: std::sync::OnceLock::new(),
            batches: Mutex::default(),
            rounds: 50,
        });
        let (recorder, writer) = UsageWriter::spawn_lanes(
            sink.clone(),
            Arc::new(crate::ManualClock::new(
                Timestamp::from_second(100).unwrap(),
            )),
            UsageWriterConfig {
                queue_capacity: 192,
                max_batch: 2,
                flush_interval: Duration::from_secs(60),
                retry_backoff: Duration::from_millis(1),
                shutdown_drain_deadline: Duration::from_secs(5),
                ingest_timeout: Duration::from_secs(1),
            },
            3,
        );
        assert!(sink.recorder.set(recorder.clone()).is_ok());
        for (lane, id) in [(1, 101), (1, 102), (1, 103), (1, 104), (2, 201), (2, 202)] {
            reserve_in(&recorder, lane).record(event(id));
        }
        for id in [1, 2] {
            reserve_in(&recorder, 0).record(event(id));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while sink.batches.lock().unwrap().len() < 5 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a full batch is delivered without a tick");

        let first: Vec<Vec<u128>> = sink.batches.lock().unwrap()[..5].to_vec();
        assert_eq!(
            first,
            [
                vec![1, 2],
                vec![101, 102],
                vec![201, 202],
                vec![1002, 1003],
                vec![103, 104],
            ]
        );
        writer.shutdown().await.unwrap();
    }

    /// A draining writer is woken by a send as well as by a dropped permit,
    /// however far below its ring point the lane is.
    #[tokio::test(start_paused = true)]
    async fn a_single_send_during_the_drain_completes_it() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        let permit = recorder.try_reserve().unwrap();
        let began = tokio::time::Instant::now();
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            permit.record(event(1));
        });
        let stats = writer.shutdown().await.unwrap();
        release.await.unwrap();
        assert_eq!((stats.accepted, stats.unresolved), (1, 0));
        assert_eq!(
            began.elapsed(),
            Duration::from_millis(50),
            "woken, not timed out"
        );
    }

    /// A writer that dies closes the queue: requests are shed rather than
    /// admitted against slots nothing will read, and only the permits still
    /// outstanding count as held.
    #[tokio::test(start_paused = true)]
    async fn a_dead_writer_closes_the_queue() {
        let sink = Arc::new(Recording::default());
        let (recorder, writer) = spawn(&sink, 256, 64, 4);
        let outstanding = recorder.try_reserve().unwrap();
        for id in 0..3 {
            recorder.try_reserve().unwrap().record(event(id));
        }
        assert!(!recorder.is_closed());
        drop(writer);
        tokio::time::timeout(Duration::from_millis(1), recorder.closed())
            .await
            .expect("the aborted writer closes the queue");
        assert!(recorder.is_closed());
        assert_eq!(
            recorder.try_reserve().err(),
            Some(DenyReason::AccountingBackpressure)
        );
        let health = recorder.health();
        assert_eq!((health.queue_depth, health.unaccounted), (1, 3));
        drop(outstanding);
        assert_eq!(recorder.health().queue_depth, 0);
    }

    /// Dropping every recorder handle stops the writer without a tick: the
    /// lanes ring as their last handles go.
    #[tokio::test(start_paused = true)]
    async fn dropping_the_recorder_stops_the_writer_promptly() {
        let sink = Arc::new(Recording::default());
        let (recorder, mut writer) = spawn(&sink, 256, 64, 4);
        recorder.try_reserve().unwrap().record(event(1));
        drop(recorder);
        let handle = writer.handle.take().unwrap();
        let stats = tokio::time::timeout(Duration::from_millis(1), handle)
            .await
            .expect("stopped before any tick")
            .unwrap();
        assert_eq!(stats.accepted, 1);
    }
}

//! An instance's share of a fleet-scoped account's limits, as the request
//! path enforces it (#208).
//!
//! An account whose limits are [`LimitScope::Fleet`](tollgate_core::LimitScope)
//! is bounded across every instance. The control plane divides each limit and
//! tells this instance its part; the request path enforces that part with the
//! state here, in place of the published limit, and never consults anything
//! else.
//!
//! In each dimension an instance is in one of two states. Either it enforces
//! a share, or it enforces the whole published limit: the second is the
//! state of an instance that has not been answered yet, or was told that more
//! is coming. That is what makes the published limit the least a fleet
//! serves — an instance waiting for share to move serves against the limit
//! rather than refusing — and it is the only way a fleet admits past it.
//!
//! A share is cut from one limits revision. One that names a revision other
//! than the limits installed here is not enforced at all.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use arc_swap::ArcSwapOption;
use governor::clock::{Clock, DefaultClock, Reference};
use jiff::Timestamp;
use portable_atomic::AtomicU128;
use tollgate_core::{LimitShare, RateShare};

const NANOS_PER_SECOND: u64 = 1_000_000_000;

// One unit is 256 billion ticks of debt. At the largest supported
// rate and burst even (u64::MAX * MAX_BUCKET_RATE * 256 + u64::MAX *
// DEBT_PER_UNIT) is below 2^108, leaving CLOSED unreachable.
const DEBT_PER_UNIT: u128 = (NANOS_PER_SECOND * RateShare::SCALE) as u128;
#[cfg(test)]
const MAX_CAPACITY: u64 = u64::MAX;
const MAX_BUCKET_RATE: u64 = u64::MAX / NANOS_PER_SECOND;
const CLOSED: u128 = u128::MAX;

/// The part of a fleet-scoped account's limits this instance enforces.
///
/// `None` in a dimension means the instance enforces the whole published
/// limit there: it has no usable answer, or was told more is coming. `Some`
/// is enforced in place of the published limit, and a zero share admits
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnforcedShare {
    /// The limits revision the share was cut from. It is enforced only while
    /// those are the limits installed.
    pub limits_revision: u32,
    /// The share of the request-count bucket.
    pub requests: Option<RateShare>,
    /// The share of the cost-weighted bucket.
    pub weighted: Option<RateShare>,
    /// The share of the in-flight ceiling.
    pub concurrency: Option<u32>,
}

/// Running totals for one fleet-scoped account on this instance, one per
/// dimension. They only grow; a reader takes differences.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ShareTally {
    /// Requests, for the request-count bucket.
    pub requests: u64,
    /// Cost units, for the weighted bucket.
    pub weighted: u64,
    /// Requests, for the in-flight ceiling.
    pub concurrency: u64,
}

/// What this instance observes of a fleet-scoped account: the evidence the
/// control plane sizes its next claim from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShareReport {
    /// The limits revision installed.
    pub limits_revision: u32,
    /// The published limits, whole, in a share's terms: what a share of
    /// everything would be. A dimension the account does not limit is zero.
    pub published: LimitShare,
    /// Requests in flight on the account now.
    pub in_flight: u32,
    /// The heaviest quote any principal of the account can present, in cost
    /// units, or the whole published burst where a principal has not stated
    /// one: the most a share could ever be asked to hold at once. Zero when
    /// the account limits no cost rate. What a share is sized to hold is the
    /// heaviest quote actually presented, which
    /// [`take_heaviest_quote`](crate::AccountAdmissionState::take_heaviest_quote)
    /// reads; this is its bound.
    pub heaviest_quote: u64,
    /// Everything that reached each limit, admitted or not.
    pub asked: ShareTally,
    /// What a share refused that the published limit, enforced here alone,
    /// had not been asked to refuse.
    pub refused: ShareTally,
}

/// A token bucket whose rate and capacity can be replaced without forgetting
/// what was spent.
///
/// At time t the refill line is t * rate in 256ths of a nanounit. Debt above that
/// line is what the bucket lacks. A take raises debt from at least the
/// line, discarding idle time exactly when full. A resize closes the old
/// counter with one exchange, so every successful CAS enters the transfer.
#[derive(Debug)]
#[repr(align(128))]
pub(crate) struct ShareBucket {
    rate: u64,
    capacity: u128,
    debt: AtomicU128,
}

impl ShareBucket {
    pub(crate) fn new(share: RateShare) -> Self {
        Self {
            rate: share.ticks().min(MAX_BUCKET_RATE * RateShare::SCALE),
            capacity: u128::from(share.burst()) * DEBT_PER_UNIT,
            debt: AtomicU128::new(0),
        }
    }

    fn line(&self, now: u64) -> u128 {
        u128::from(now) * u128::from(self.rate)
    }

    fn balance(&self, now: u64, debt: u128) -> u128 {
        self.capacity
            .saturating_sub(debt.saturating_sub(self.line(now)))
    }

    fn transfer(&self, next: &mut Self, clock: impl FnOnce() -> u64) {
        let debt = self.debt.swap(CLOSED, Ordering::Relaxed);
        // Sample after closing. A withdrawal immediately before the exchange
        // may have observed a later clock than the start of the resize.
        let now = clock();
        let missing = next.capacity.saturating_sub(self.balance(now, debt));
        *next.debt.get_mut() = next.line(now) + missing;
    }

    #[cfg(test)]
    fn resized(&self, share: RateShare, now: u64) -> Self {
        let mut next = Self::new(share);
        self.transfer(&mut next, || now);
        next
    }

    /// A closed bucket refuses stale readers. No reader waits for publication.
    pub(crate) fn try_take(&self, weight: u64, now: u64) -> bool {
        let cost = u128::from(weight) * DEBT_PER_UNIT;
        if self.capacity == 0 || cost > self.capacity {
            return false;
        }
        let line = self.line(now);
        let last = line + (self.capacity - cost);
        let mut debt = self.debt.load(Ordering::Relaxed);
        while debt <= last {
            let next = debt.max(line) + cost;
            match self
                .debt
                .compare_exchange_weak(debt, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return true,
                Err(observed) => debt = observed,
            }
        }
        false
    }

    #[cfg(test)]
    fn available(&self, now: u64) -> u64 {
        (self.balance(now, self.debt.load(Ordering::Relaxed)) / DEBT_PER_UNIT) as u64
    }
}

/// Raise `most` to `value` if it is below it.
///
/// Read first, because it is read by every request and raised by few: a
/// request that does not raise it writes nothing to the line the others
/// read.
fn raise_to(most: &AtomicU64, value: u64) {
    if value > most.load(Ordering::Relaxed) {
        most.fetch_max(value, Ordering::Relaxed);
    }
}

/// One enforced share and the buckets that enforce it. Immutable but for the
/// buckets' own state; a change of share publishes a successor.
#[derive(Debug)]
pub(crate) struct ShareState {
    enforced: EnforcedShare,
    requests: Option<ShareBucket>,
    weighted: Option<ShareBucket>,
}

impl ShareState {
    pub(crate) fn requests(&self) -> Option<&ShareBucket> {
        self.requests.as_ref()
    }

    pub(crate) fn weighted(&self) -> Option<&ShareBucket> {
        self.weighted.as_ref()
    }

    pub(crate) fn concurrency(&self) -> Option<u32> {
        self.enforced.concurrency
    }
}

/// The three tallies of one kind, each on the cache line its writers share.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Tallies {
    requests: AtomicU64,
    weighted: AtomicU64,
    concurrency: AtomicU64,
}

impl Tallies {
    fn read(&self) -> ShareTally {
        ShareTally {
            requests: self.requests.load(Ordering::Relaxed),
            weighted: self.weighted.load(Ordering::Relaxed),
            concurrency: self.concurrency.load(Ordering::Relaxed),
        }
    }
}

/// Which limit a tally is for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Dimension {
    Requests,
    Weighted,
    Concurrency,
}

/// An account's share state, stable for the account's life on this instance
/// so that neither a publication nor a new share forgets what was observed.
#[derive(Debug)]
pub(crate) struct FleetState {
    share: ArcSwapOption<ShareState>,
    clock: DefaultClock,
    origin: <DefaultClock as Clock>::Instant,
    asked: Tallies,
    refused: Tallies,
    /// The most slots known to be wanted at once since it was last taken:
    /// written only when a share of the ceiling refuses.
    wanted: AtomicU64,
    /// The instant from which nothing the control plane has said backs what
    /// is enforced here, in microseconds; `i64::MAX` before it has said
    /// anything. Read by every request for the account.
    stands_until: AtomicI64,
    /// A share cut from limits not installed here yet, kept until they are.
    /// Control plane only.
    ahead: std::sync::Mutex<Option<EnforcedShare>>,
    /// The heaviest quote presented since it was last taken. On no line of
    /// its own: it is read by every weighted request beside `asked`, which
    /// that request writes, and written only by a quote heavier than any
    /// since the last reading.
    heaviest: AtomicU64,
}

impl FleetState {
    pub(crate) fn new() -> Self {
        let clock = DefaultClock::default();
        let origin = clock.now();
        Self {
            share: ArcSwapOption::empty(),
            clock,
            origin,
            asked: Tallies::default(),
            refused: Tallies::default(),
            wanted: AtomicU64::new(0),
            stands_until: AtomicI64::new(i64::MAX),
            ahead: std::sync::Mutex::new(None),
            heaviest: AtomicU64::new(0),
        }
    }

    /// Nanoseconds since this account's origin, on the monotonic clock the
    /// published-limit buckets read.
    pub(crate) fn now(&self) -> u64 {
        self.clock.now().duration_since(self.origin).as_u64()
    }

    /// The share enforced, whatever revision it names.
    pub(crate) fn load(&self) -> arc_swap::Guard<Option<Arc<ShareState>>> {
        self.share.load()
    }

    pub(crate) fn ask(&self, dimension: Dimension, units: u64) {
        Self::tally(&self.asked, dimension, units);
        if matches!(dimension, Dimension::Weighted) {
            raise_to(&self.heaviest, units);
        }
    }

    /// A share of the ceiling refused a request. `held` is how many slots
    /// are known to have been held when it did: that many and one more were
    /// wanted. `None` when that is not known, because the share was lowered
    /// under the request; the refusal is counted and says no more.
    ///
    /// What is in flight when a claim is planned says nothing of this. Two
    /// requests that arrive together at a share of one slot, and are both
    /// gone before the next claim, wanted two.
    pub(crate) fn refuse_slot(&self, held: Option<u32>) {
        Self::tally(&self.refused, Dimension::Concurrency, 1);
        let Some(held) = held else {
            return;
        };
        raise_to(&self.wanted, u64::from(held) + 1);
    }

    /// `held` slots are held at once, a request having just taken one.
    ///
    /// A refusal is not the only evidence of what is wanted. An instance
    /// that serves two requests together, and has finished both before the
    /// next claim, wanted two slots and refused nothing.
    pub(crate) fn occupy(&self, held: u32) {
        raise_to(&self.wanted, u64::from(held));
    }

    /// What is enforced here is backed by the control plane until `until`.
    pub(crate) fn stand_until(&self, until: Timestamp) {
        self.stands_until
            .store(until.as_microsecond(), Ordering::Relaxed);
    }

    /// Whether nothing backs what is enforced here at `now`: the grant it
    /// was cut from has lapsed and has not been renewed.
    ///
    /// Decided on the request path, from the instant the caller supplies, so
    /// that it does not wait on the task that claims: a claim that is slow,
    /// or stuck, cannot keep a lapsed share admitting.
    pub(crate) fn lapsed(&self, now: Timestamp) -> bool {
        now.as_microsecond() >= self.stands_until.load(Ordering::Relaxed)
    }

    /// The most slots known to be wanted at once since this was last called,
    /// and start again from nothing. One reader owns the reading.
    pub(crate) fn take_wanted(&self) -> u64 {
        self.wanted.swap(0, Ordering::Relaxed)
    }

    /// Whether the share of the ceiling enforced now allows fewer than
    /// `ceiling` slots. An unbounded caller may have raced activation.
    pub(crate) fn ceiling_is_below(&self, ceiling: Option<std::num::NonZeroU32>) -> bool {
        self.share.load().as_deref().is_some_and(|state| {
            state
                .enforced
                .concurrency
                .is_some_and(|now| ceiling.is_none_or(|before| now < before.get()))
        })
    }

    /// The heaviest quote that reached the weighted limit since this was last
    /// called, and start again from nothing. One reader owns the reading.
    pub(crate) fn take_heaviest(&self) -> u64 {
        self.heaviest.swap(0, Ordering::Relaxed)
    }

    pub(crate) fn refuse(&self, dimension: Dimension, units: u64) {
        Self::tally(&self.refused, dimension, units);
    }

    fn tally(tallies: &Tallies, dimension: Dimension, units: u64) {
        let counter = match dimension {
            Dimension::Requests => &tallies.requests,
            Dimension::Weighted => &tallies.weighted,
            Dimension::Concurrency => &tallies.concurrency,
        };
        counter.fetch_add(units, Ordering::Relaxed);
    }

    pub(crate) fn asked(&self) -> ShareTally {
        self.asked.read()
    }

    pub(crate) fn refused(&self) -> ShareTally {
        self.refused.read()
    }

    pub(crate) fn enforced(&self) -> Option<EnforcedShare> {
        self.share.load().as_deref().map(|state| state.enforced)
    }

    /// Begin enforcing the whole published limit of each rate through a
    /// bucket of its own, for limits `revision`. Only called on a change of
    /// scope, revision or unstamped limits. The caller serialises writers.
    ///
    /// This is what gives a rate one bucket for as long as its limits stand:
    /// the published limit an instance serves before it is told a share is
    /// spent from the bucket the share will be cut from, so nothing spent
    /// before the answer can be spent again after it.
    pub(crate) fn begin(&self, revision: u32, whole: LimitShare) {
        // Publish once. A grant that arrived first must already apply
        // when a reader sees the new revision.
        let ahead = self
            .ahead
            .lock()
            .expect("deferred share poisoned")
            .take_if(|share| share.limits_revision <= revision);
        let share = ahead
            .filter(|share| share.limits_revision == revision)
            .unwrap_or(EnforcedShare {
                limits_revision: revision,
                requests: None,
                weighted: None,
                concurrency: None,
            });
        self.install(share, whole);
    }

    /// Resolve both immediate and deferred answers against the limits they
    /// were cut from. Demand can outlive a dimension. A zero grant for a
    /// removed ceiling must never close a previously activated central gauge.
    pub(crate) fn install(&self, share: EnforcedShare, whole: LimitShare) {
        let rate = |part: Option<RateShare>, published: RateShare| {
            (!published.is_zero()).then_some(part.unwrap_or(published))
        };
        self.enforce(EnforcedShare {
            requests: rate(share.requests, whole.requests),
            weighted: rate(share.weighted, whole.weighted),
            concurrency: std::num::NonZeroU32::new(whole.concurrency).and(share.concurrency),
            ..share
        });
    }

    /// Keep `share`, cut from limits not installed here, until they are.
    ///
    /// The share in force is left alone: it is the one the limits installed
    /// are enforced through, and replacing it would leave them to a bucket
    /// that has spent nothing. [`FleetState::begin`] applies what is kept
    /// when its limits arrive, and forgets it if other limits do.
    pub(crate) fn defer(&self, share: Option<EnforcedShare>) {
        *self.ahead.lock().expect("deferred share poisoned") = share;
    }

    /// Enforce `share` from now on. The caller serialises writers.
    ///
    /// A bucket whose share changes within one limits revision keeps what it
    /// had spent. A stale reader racing the transfer can be refused.
    pub(crate) fn enforce(&self, share: EnforcedShare) {
        let current = self.share.load_full();
        if current.as_deref().map(|state| state.enforced) == Some(share) {
            return;
        }
        let current = current
            .as_deref()
            .filter(|state| state.enforced.limits_revision == share.limits_revision);
        // Allocate before closing either counter to keep the handoff short.
        let mut next = Arc::new(ShareState {
            enforced: share,
            requests: share.requests.map(ShareBucket::new),
            weighted: share.weighted.map(ShareBucket::new),
        });
        if let Some(old) = current {
            let state = Arc::get_mut(&mut next).expect("successor is still private");
            if let (Some(from), Some(to)) = (old.requests(), &mut state.requests) {
                from.transfer(to, || self.now());
            }
            if let (Some(from), Some(to)) = (old.weighted(), &mut state.weighted) {
                from.transfer(to, || self.now());
            }
        }
        self.share.store(Some(next));
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const SECOND: u64 = NANOS_PER_SECOND;

    fn share(rate: u64, burst: u64) -> RateShare {
        RateShare::recorded(rate, burst)
    }

    #[test]
    fn fractional_refill_survives_resize_without_rounding_or_a_second_burst() {
        let half = ShareBucket::new(RateShare::from_ticks(128, 1));
        assert!(half.try_take(1, 0));
        assert!(!half.try_take(1, 2 * SECOND - 1));
        assert!(half.try_take(1, 2 * SECOND));
        // 1/2 refilled at the old rate. The remaining 1/2 takes 2s at 1/4.
        let quarter = half.resized(RateShare::from_ticks(64, 2), 3 * SECOND);
        assert!(!quarter.try_take(1, 5 * SECOND - 1));
        assert!(quarter.try_take(1, 5 * SECOND));
        assert!(!quarter.try_take(1, 5 * SECOND));
        let weighted = quarter.resized(RateShare::from_ticks(1152, 9), 5 * SECOND);
        assert!(!weighted.try_take(9, 7 * SECOND - 1));
        assert!(weighted.try_take(9, 7 * SECOND));
    }

    #[test]
    fn a_full_bucket_holds_its_capacity_and_refills_at_its_rate() {
        let bucket = ShareBucket::new(share(10, 30));
        assert_eq!(bucket.available(0), 30);
        assert!(bucket.try_take(30, 0));
        assert!(!bucket.try_take(1, 0));
        // One unit a tenth of a second, and not a nanosecond sooner.
        assert!(!bucket.try_take(1, SECOND / 10 - 1));
        assert!(bucket.try_take(1, SECOND / 10));
        // Idle time refills to the capacity and no further.
        assert_eq!(bucket.available(1000 * SECOND), 30);
    }

    #[test]
    fn a_refusal_takes_nothing() {
        let bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(20, 0));
        assert!(!bucket.try_take(11, 0));
        assert_eq!(bucket.available(0), 10);
        // A weight past the whole capacity never passes, however long idle.
        assert!(!bucket.try_take(31, 1000 * SECOND));
        assert!(!bucket.try_take(u64::MAX, 1000 * SECOND));
    }

    #[test]
    fn a_zero_share_admits_nothing() {
        let bucket = ShareBucket::new(RateShare::ZERO);
        assert!(!bucket.try_take(1, 1000 * SECOND));
        assert!(!bucket.try_take(0, 1000 * SECOND));
        assert_eq!(bucket.available(1000 * SECOND), 0);
    }

    #[test]
    fn a_larger_share_is_handed_nothing_and_refills_at_its_new_rate() {
        let bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(20, 0));
        let grown = bucket.resized(share(20, 60), 0);
        // The ten it held, and no more for having grown.
        assert_eq!(grown.available(0), 10);
        // Twenty a second from here, up to its larger capacity.
        assert_eq!(grown.available(SECOND), 30);
        assert_eq!(grown.available(10 * SECOND), 60);
        // The same share again changes nothing.
        assert_eq!(grown.resized(share(20, 60), 0).available(0), 10);
    }

    #[test]
    fn a_smaller_share_keeps_what_it_held_up_to_what_it_can_hold() {
        // Fifty held of sixty: a capacity of thirty holds thirty of them.
        let bucket = ShareBucket::new(share(20, 60));
        assert!(bucket.try_take(10, 0));
        assert_eq!(bucket.resized(share(10, 30), 0).available(0), 30);
        // Ten held: ten.
        let bucket = ShareBucket::new(share(20, 60));
        assert!(bucket.try_take(50, 0));
        let shrunk = bucket.resized(share(10, 30), 0);
        assert_eq!(shrunk.available(0), 10);
        assert_eq!(shrunk.available(SECOND / 10), 11);
        // Shrinking and growing back hands out nothing.
        assert_eq!(shrunk.resized(share(20, 60), 0).available(0), 10);
    }

    #[test]
    fn a_share_from_nothing_starts_empty_and_to_nothing_holds_nothing() {
        let none = ShareBucket::new(RateShare::ZERO);
        let grown = none.resized(share(10, 30), 5 * SECOND);
        assert_eq!(grown.available(5 * SECOND), 0);
        assert_eq!(grown.available(6 * SECOND), 10);
        let some = ShareBucket::new(share(10, 30));
        assert_eq!(some.resized(RateShare::ZERO, 0).available(0), 0);
    }

    /// A share adjusted more often than it refills a unit still refills:
    /// the part of a unit that has refilled is carried across each resize.
    #[test]
    fn a_partly_refilled_unit_is_carried_across_a_resize() {
        let mut bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(30, 0));
        // Half a unit has refilled: none is whole yet, and the half is kept.
        bucket = bucket.resized(share(10, 31), SECOND / 20);
        assert_eq!(bucket.available(SECOND / 20), 0);
        assert_eq!(bucket.available(SECOND / 10), 1);
        // A part that is no whole number of the fractions a bucket counts
        // in is carried too: three tenths of a unit, and the next unit comes
        // seven tenths of an interval on.
        let slow = ShareBucket::new(share(1, 5));
        assert!(slow.try_take(5, 0));
        let slow = slow.resized(share(1, 6), 3 * SECOND / 10);
        assert_eq!(slow.available(SECOND - 1), 0);
        assert_eq!(slow.available(SECOND), 1);
        // Resized every twentieth of a second, twice as often as a unit
        // refills, it has refilled ten units by the end of a second.
        let mut bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(30, 0));
        for tick in 1..=20 {
            let burst = if tick % 2 == 0 { 30 } else { 31 };
            bucket = bucket.resized(share(10, burst), tick * SECOND / 20);
        }
        assert_eq!(bucket.available(SECOND), 10);
    }

    #[test]
    fn a_capacity_and_a_rate_past_what_is_representable_still_bound_the_bucket() {
        let bucket = ShareBucket::new(share(u64::MAX, u64::MAX));
        assert!(bucket.try_take(MAX_CAPACITY, 0));
        assert!(!bucket.try_take(1, 0));
        // It refills, at the highest rate a bucket has.
        assert_eq!(bucket.available(SECOND), MAX_BUCKET_RATE);
        assert_eq!(bucket.available(SECOND / 2), MAX_BUCKET_RATE / 2);
        // And is still a bucket after longer than it can count.
        assert_eq!(bucket.available(u64::MAX), MAX_CAPACITY);
        assert!(bucket.try_take(MAX_CAPACITY, u64::MAX));
        assert!(!bucket.try_take(1, u64::MAX));
    }

    /// A bucket refills at its rate to the unit, at the highest rate a limit
    /// may state as at the lowest: scoping a limit to the fleet does not
    /// change what the limit is.
    #[test]
    fn a_bucket_refills_at_exactly_its_rate_however_high() {
        for rate in [
            1,
            7,
            123_456_789,
            600_000_000,
            750_000_000,
            999_999_999,
            tollgate_core::MAX_RATE_PER_SECOND,
        ] {
            let bucket = ShareBucket::new(share(rate, 100 * rate));
            assert!(bucket.try_take(100 * rate, 0));
            assert_eq!(bucket.available(SECOND), rate, "{rate} a second");
            assert_eq!(bucket.available(SECOND - 1), rate - 1 - (rate - 1) / SECOND);
            assert_eq!(
                bucket.available(3 * SECOND + SECOND / 2),
                3 * rate + rate / 2
            );
            assert!(bucket.try_take(rate, SECOND));
            assert!(!bucket.try_take(1, SECOND));
        }
    }

    /// A bucket that has sat full holds its capacity and no part of a unit
    /// more. Drained just before the instant a unit would have refilled had
    /// it not been full, it does not have that unit an instant later: the
    /// next arrives a whole interval after it was drained.
    #[test]
    fn a_bucket_that_sat_full_refills_from_when_it_is_drained() {
        // One a second, holding one, idle for all but a millisecond of one.
        let bucket = ShareBucket::new(share(1, 1));
        let drained = SECOND - SECOND / 1000;
        assert!(bucket.try_take(1, drained));
        assert!(!bucket.try_take(1, SECOND));
        assert!(!bucket.try_take(1, drained + SECOND - 1));
        assert!(bucket.try_take(1, drained + SECOND));
        // The whole capacity of a full bucket is there to take, whatever
        // part of a unit it was not refilling.
        let bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(30, 7 * SECOND + 1));
        assert!(!bucket.try_take(1, 7 * SECOND + SECOND / 10));
        assert!(bucket.try_take(1, 7 * SECOND + SECOND / 10 + 1));
        // A bucket that is not full keeps the part it has refilled.
        let bucket = ShareBucket::new(share(10, 30));
        assert!(bucket.try_take(30, 0));
        assert!(bucket.try_take(1, SECOND / 10));
        assert!(bucket.try_take(1, 2 * SECOND / 10));
    }

    #[test]
    fn an_idle_burst_and_each_exact_refill_are_spendable() {
        for start in [0, 15_000_000, SECOND, SECOND + 7] {
            for burst in [1, 2] {
                let bucket = ShareBucket::new(share(1, burst));
                for _ in 0..burst {
                    assert!(bucket.try_take(1, start));
                }
                for tick in 1..=5 {
                    assert!(!bucket.try_take(1, start + tick * SECOND - 1));
                    assert!(bucket.try_take(1, start + tick * SECOND));
                }
            }
        }
    }

    #[test]
    fn a_resize_closes_the_counter_before_sampling_time() {
        let old = ShareBucket::new(share(1, 10));
        let mut next = ShareBucket::new(share(2, 12));
        assert!(old.try_take(3, SECOND));
        old.transfer(&mut next, || {
            for _ in 0..10 {
                assert!(!old.try_take(1, SECOND));
            }
            SECOND
        });
        assert!(next.try_take(7, SECOND));
        assert!(!next.try_take(1, SECOND));
        assert!(!old.try_take(1, u64::MAX));
    }

    #[test]
    fn a_full_bucket_carries_no_part_of_a_unit_into_a_resize() {
        // Full, and idle for nine tenths of the time a unit takes.
        let bucket = ShareBucket::new(share(10, 30));
        let grown = bucket.resized(share(10, 60), 9 * SECOND / 100);
        // It was refilling nothing, so the next unit is a whole interval on.
        assert_eq!(grown.available(SECOND / 10), 30);
        assert_eq!(grown.available(19 * SECOND / 100 - 1), 30);
        assert_eq!(grown.available(19 * SECOND / 100), 31);
    }

    #[test]
    fn an_enforced_share_is_replaced_only_by_a_different_one() {
        let fleet = FleetState::new();
        assert_eq!(fleet.enforced(), None);
        let first = EnforcedShare {
            limits_revision: 3,
            requests: Some(share(10, 30)),
            weighted: None,
            concurrency: Some(4),
        };
        fleet.enforce(first);
        assert_eq!(fleet.enforced(), Some(first));
        let state = fleet.load().clone().expect("a share is enforced");
        assert_eq!(state.enforced.limits_revision, 3);
        assert_eq!(state.concurrency(), Some(4));
        assert!(state.weighted().is_none());
        assert!(
            state
                .requests()
                .expect("enforced")
                .try_take(30, fleet.now())
        );

        // The same share keeps the same buckets.
        fleet.enforce(first);
        assert!(Arc::ptr_eq(
            &state,
            &fleet.load().clone().expect("a share is enforced")
        ));

        // A larger one within the revision is handed nothing for growing:
        // the thirty it held were taken above, so it holds only what has
        // refilled since, far short of its new capacity.
        fleet.enforce(EnforcedShare {
            requests: Some(share(20, 60)),
            ..first
        });
        let grown = fleet.load().clone().expect("a share is enforced");
        let now = fleet.now();
        assert!(!grown.requests().expect("enforced").try_take(30, now));

        // One cut from other limits starts whole.
        fleet.enforce(EnforcedShare {
            limits_revision: 4,
            requests: Some(share(20, 60)),
            ..first
        });
        let fresh = fleet.load().clone().expect("a share is enforced");
        assert!(
            fresh
                .requests()
                .expect("enforced")
                .try_take(60, fleet.now())
        );
    }

    #[test]
    fn tallies_count_each_dimension_apart() {
        let fleet = FleetState::new();
        fleet.ask(Dimension::Requests, 1);
        fleet.ask(Dimension::Weighted, 7);
        fleet.ask(Dimension::Concurrency, 1);
        fleet.ask(Dimension::Weighted, 5);
        fleet.refuse(Dimension::Requests, 2);
        fleet.refuse(Dimension::Weighted, 3);
        fleet.refuse(Dimension::Concurrency, 3);
        // A slot refused with no count of what was held is a refusal, and
        // says nothing of how many were wanted.
        fleet.refuse_slot(None);
        assert_eq!(fleet.take_wanted(), 0);
        fleet.refuse_slot(Some(2));
        fleet.refuse_slot(None);
        fleet.refuse_slot(Some(1));
        assert_eq!(fleet.take_wanted(), 3);
        assert_eq!(fleet.take_wanted(), 0);
        // The heaviest quote is the heaviest weighted one, of what was asked
        // and not of what was refused, since it was last taken.
        assert_eq!(fleet.take_heaviest(), 7);
        assert_eq!(fleet.take_heaviest(), 0);
        fleet.ask(Dimension::Requests, 9);
        fleet.ask(Dimension::Concurrency, 9);
        fleet.refuse(Dimension::Weighted, 9);
        assert_eq!(fleet.take_heaviest(), 0);
        fleet.ask(Dimension::Weighted, 0);
        fleet.ask(Dimension::Weighted, 2);
        fleet.ask(Dimension::Weighted, 1);
        assert_eq!(fleet.take_heaviest(), 2);
        assert_eq!(
            fleet.asked(),
            ShareTally {
                requests: 10,
                weighted: 15,
                concurrency: 10
            }
        );
        assert_eq!(
            fleet.refused(),
            ShareTally {
                requests: 2,
                weighted: 12,
                concurrency: 7
            }
        );
    }

    /// A step of a bucket's life: time passes, then something is asked of it.
    #[derive(Debug, Clone)]
    enum Step {
        Take { after: u64, weight: u64 },
        Resize { after: u64, rate: u64, burst: u64 },
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0..SECOND, 1u64..40).prop_map(|(after, weight)| Step::Take { after, weight }),
            1 => (0..SECOND, 1u64..200, 1u64..200)
                .prop_map(|(after, rate, burst)| Step::Resize { after, rate, burst }),
        ]
    }

    proptest! {
        // Independent forward simulation, integrating only between events.
        #[test]
        fn takes_and_resizes_match_an_elapsed_time_balance(
            steps in proptest::collection::vec(step(), 1..100),
        ) {
            let unit = SECOND * 256;
            let (mut rate, mut burst) = (7 * 256, 20);
            let mut bucket = ShareBucket::new(RateShare::from_ticks(rate, burst));
            let (mut now, mut balance) = (0, burst * unit);
            for event in steps {
                let after = match event { Step::Take {after,..} | Step::Resize {after,..} => after };
                now += after;
                balance = (balance + after * rate).min(burst * unit);
                match event {
                    Step::Take {weight,..} => {
                        let fits = weight * unit <= balance;
                        prop_assert_eq!(bucket.try_take(weight, now), fits);
                        if fits { balance -= weight * unit; }
                    }
                    Step::Resize {rate:r,burst:b,..} => {
                        // Vary whole rates and fractional residues independently of the clock.
                        (rate,burst) = (r * 251, b);
                        balance = balance.min(burst * unit);
                        bucket = bucket.resized(RateShare::from_ticks(rate,burst), now);
                    }
                }
                prop_assert_eq!(bucket.available(now), balance / unit);
            }
        }

        /// Whatever is taken, and however the share is resized, a bucket
        /// never admits more than the capacity it started with plus what
        /// the largest rate it ever had refills in the time that passed: a
        /// resize hands out nothing.
        #[test]
        fn a_bucket_never_admits_past_its_capacity_and_refill(
            rate in 1u64..200,
            burst in 1u64..200,
            steps in proptest::collection::vec(step(), 1..60),
        ) {
            let mut bucket = ShareBucket::new(share(rate, burst));
            let (mut now, mut admitted) = (0u64, 0u64);
            let mut most_rate = rate;
            for step in steps {
                match step {
                    Step::Take { after, weight } => {
                        now += after;
                        if bucket.try_take(weight, now) {
                            admitted += weight;
                        }
                    }
                    Step::Resize { after, rate, burst } => {
                        now += after;
                        bucket = bucket.resized(share(rate, burst), now);
                        most_rate = most_rate.max(rate);
                    }
                }
                let refilled = u128::from(now) * u128::from(most_rate) / u128::from(SECOND);
                prop_assert!(
                    u128::from(admitted) <= u128::from(burst) + refilled,
                    "admitted {admitted} by {now} ns"
                );
            }
        }

        /// No stretch of time admits more than the capacity and what the
        /// rate refills in that stretch, wherever it begins: a bucket that
        /// was full when it was drained does not have the next unit early.
        #[test]
        fn no_window_admits_more_than_the_capacity_and_its_own_refill(
            rate in 1u64..200,
            burst in 1u64..50,
            takes in proptest::collection::vec((0..3 * SECOND, 1u64..20), 1..40),
        ) {
            let bucket = ShareBucket::new(share(rate, burst));
            let (mut now, mut admitted) = (0u64, Vec::new());
            for (after, weight) in takes {
                now += after;
                if bucket.try_take(weight, now) {
                    admitted.push((now, weight));
                }
            }
            for (first, &(from, _)) in admitted.iter().enumerate() {
                let mut taken = 0u64;
                for &(at, weight) in &admitted[first..] {
                    taken += weight;
                    let refilled =
                        u128::from(at - from) * u128::from(rate) / u128::from(SECOND);
                    prop_assert!(
                        u128::from(taken) <= u128::from(burst) + refilled,
                        "{taken} admitted from {from} to {at}"
                    );
                }
            }
        }

        /// At a fixed share the bucket is never short either: left alone for
        /// as long as its capacity takes to refill, it admits all of it.
        #[test]
        fn an_idle_bucket_admits_its_whole_capacity(
            rate in 1u64..200,
            burst in 1u64..200,
            spent in 1u64..200,
        ) {
            let bucket = ShareBucket::new(share(rate, burst));
            prop_assume!(bucket.try_take(spent.min(burst), 0));
            let refill = burst * SECOND.div_ceil(rate);
            prop_assert!(bucket.try_take(burst, refill));
        }

        /// A drained bucket holds exactly what its rate has refilled, at any
        /// rate a limit may state and over any time.
        #[test]
        fn a_drained_bucket_holds_exactly_what_its_rate_refills(
            rate in 1u64..=tollgate_core::MAX_RATE_PER_SECOND,
            elapsed in 0u64..100_000 * SECOND,
        ) {
            let bucket = ShareBucket::new(share(rate, MAX_CAPACITY));
            prop_assert!(bucket.try_take(MAX_CAPACITY, 0));
            let refilled = (u128::from(elapsed) * u128::from(rate) / u128::from(SECOND)).min(u128::from(MAX_CAPACITY));
            prop_assert_eq!(u128::from(bucket.available(elapsed)), refilled);
        }

        /// A resize keeps exactly what was held, up to the new capacity.
        #[test]
        fn a_resize_keeps_what_was_held(
            rate in 1u64..200,
            burst in 1u64..200,
            spent in 0u64..200,
            next_rate in 1u64..200,
            next_burst in 1u64..200,
        ) {
            let bucket = ShareBucket::new(share(rate, burst));
            let spent = spent.min(burst);
            prop_assume!(spent == 0 || bucket.try_take(spent, 0));
            let resized = bucket.resized(share(next_rate, next_burst), 0);
            prop_assert_eq!(resized.available(0), (burst - spent).min(next_burst));
        }
    }
}

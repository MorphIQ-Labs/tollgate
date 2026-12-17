//! Claims this instance's share of every fleet-scoped account it serves, and
//! tells admission what to enforce (#208, INVARIANTS.md 50).
//!
//! One task for the runtime. Each interval it asks admission what every
//! fleet-scoped account was offered, sends one batch of claims to the
//! [`ShareAllocator`], and applies the answers. The request path is never
//! involved: it reads what this task last applied.
//!
//! What it applies, per dimension of each account:
//!
//! - a share, when the allocator granted one and nothing more is coming, or
//!   when it granted none to an instance that asked for some;
//! - the published limit, when more is coming, or when the instance asked for
//!   nothing and was granted nothing. An instance an account's traffic has
//!   not reached holds no share of it, and serves the first request against
//!   the limit rather than refusing it; that request is the demand its next
//!   claim reports.
//!
//! An unreachable allocator leaves the current share in force only until
//! its deadline. [`ShareStats`] reports failures and fenced accounts.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use tollgate_admission::{
    AccountAdmissionState, ArcSwapSnapshotMap, EnforcedShare, MapEntry, ShareReport, ShareTally,
    SnapshotMap,
};
use tollgate_core::{AccountId, HolderId, LimitShare, Locality, Principal};
use tollgate_store::{
    Clock, MAX_SHARE_CLAIMS, RateDemand, ShareAllocator, ShareAnswer, ShareClaim, ShareDemand,
    ShareGrant,
};

use crate::registry::SlotRegistry;
use crate::task_health::TaskHealth;

/// How an instance claims its share of fleet-scoped limits.
///
/// There are no defaults; each value trades how quickly share follows
/// traffic against load on the allocator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShareClaimConfig {
    /// Time between claim batches. It is how stale the demand the allocator
    /// divides by can be, and so how long an instance can go on refusing
    /// under the published limit after traffic moves to it. One round
    /// sends one request per batch of up to 1,024 accounts.
    pub claim_interval: Duration,
    /// How long a granted share stands without being claimed again. It is
    /// how long the rest of the fleet waits for the share of an instance that
    /// died, so keep it a small multiple of `claim_interval`; it must be at
    /// least twice it, or one late batch lapses every share.
    pub share_ttl: Duration,
    /// Maximum time for one batch. A single batch is bounded by the
    /// earliest live deadline. Multiple batches divide the configured
    /// interval equally, even when a failure brings the next retry forward.
    pub claim_timeout: Duration,
}

impl ShareClaimConfig {
    /// Check the values against each other.
    ///
    /// # Errors
    ///
    /// A description of the first rule broken.
    pub fn validate(&self) -> Result<(), String> {
        if self.claim_interval.is_zero() {
            return Err("shares.claim_interval must be positive".into());
        }
        if self.claim_timeout.is_zero() {
            return Err("shares.claim_timeout must be positive".into());
        }
        if self.share_ttl < self.claim_interval.saturating_mul(2) {
            return Err("shares.share_ttl must be at least twice shares.claim_interval".into());
        }
        if SignedDuration::try_from(self.share_ttl).is_err() {
            return Err("shares.share_ttl is out of range".into());
        }
        Ok(())
    }
}

/// What the share manager has done and where it stands, for operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ShareStats {
    /// Complete rounds with usable answers for every account.
    pub claims: u64,
    /// Rounds with a failed, timed out, missing or expired answer.
    pub claim_failures: u64,
    /// Consecutive failed rounds up to now; zero when the last succeeded.
    /// Above zero, the shares this instance enforces are not being renewed
    /// and the allocator will hand them to others once they lapse.
    pub consecutive_claim_failures: u64,
    /// Fleet-scoped accounts claimed for in the last round.
    pub accounts: u64,
    /// Of those, accounts in which this instance enforces the published
    /// limit in some dimension while share is on its way.
    pub accounts_pending: u64,
    /// Of those, accounts in which this instance enforces a share of nothing
    /// in some dimension it asked for: the limit is in use elsewhere.
    pub accounts_without_share: u64,
    /// Times an account's enforced share changed on this instance. Under
    /// steady traffic it stands still; a count that climbs with every claim
    /// means share is being moved back and forth, and each move leaves an
    /// instance serving against the published limit for a moment.
    pub share_changes: u64,
    /// Fleet-scoped accounts this instance has stopped serving because its
    /// claims have failed for longer than its last grant stands. The
    /// allocator may by now have granted this instance's share to others, so
    /// it enforces none until a claim is answered. Above zero, the account's
    /// requests are refused here as rate or concurrency limited.
    pub accounts_fenced: u64,
    /// Of the accounts in the last round, those whose grant lapses in less
    /// than twice the claim interval, including grants expired on arrival.
    /// Check response latency and clock skew, lower `shares.share_ttl` or raise the allocator's maximum.
    pub accounts_short_lived: u64,
    /// Requests and cost units a share refused, summed over every
    /// fleet-scoped account since the runtime started.
    pub refused: ShareTally,
}

#[derive(Debug, Default)]
pub(crate) struct ShareCounters {
    claims: AtomicU64,
    claim_failures: AtomicU64,
    consecutive_claim_failures: AtomicU64,
    accounts: AtomicU64,
    accounts_pending: AtomicU64,
    accounts_without_share: AtomicU64,
    share_changes: AtomicU64,
    accounts_short_lived: AtomicU64,
    accounts_fenced: AtomicU64,
    refused_requests: AtomicU64,
    refused_weighted: AtomicU64,
    refused_concurrency: AtomicU64,
}

impl ShareCounters {
    pub(crate) fn snapshot(&self) -> ShareStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ShareStats {
            claims: load(&self.claims),
            claim_failures: load(&self.claim_failures),
            consecutive_claim_failures: load(&self.consecutive_claim_failures),
            accounts: load(&self.accounts),
            accounts_pending: load(&self.accounts_pending),
            accounts_without_share: load(&self.accounts_without_share),
            share_changes: load(&self.share_changes),
            accounts_short_lived: load(&self.accounts_short_lived),
            accounts_fenced: load(&self.accounts_fenced),
            refused: ShareTally {
                requests: load(&self.refused_requests),
                weighted: load(&self.refused_weighted),
                concurrency: load(&self.refused_concurrency),
            },
        }
    }
}

/// What this instance holds of one account.
#[derive(Debug, Clone, Copy, Default)]
struct Held {
    /// The limits revision `share` was cut from; zero before any answer.
    limits_revision: u32,
    /// The share last granted: the most the allocator has reserved here.
    share: LimitShare,
    /// The tallies read for the last claim sent.
    asked: ShareTally,
    refused: ShareTally,
    /// Prior short intervals for estimating rates without rounding each
    /// partial second separately. Advanced only by an answered measurement.
    recent: [RateSample; 3],
    /// The demand last sent.
    demand: ShareDemand,
    /// The running level of what each interval measured, in 256ths: of a
    /// unit a second for the two rates, and of a slot for the ceiling.
    level: ShareTally,
    /// Intervals in a row in which nothing at all reached each limit.
    quiet: ShareTally,
    /// Consecutive measurements below the previous rate report, including margin.
    below: ShareTally,
    /// When the tallies above were read. A claim that fails leaves them, so
    /// the next one measures everything since, over all the time since.
    measured: Option<Instant>,
    /// The heaviest quote presented lately, in cost units.
    heaviest: u64,
    /// The most slots known to be wanted at once in the interval being
    /// planned: one more than the share that refused a request.
    slots: u64,
    /// When what this instance enforces stops being backed by the
    /// allocator: the lapse of its last grant, or, before any answer, one
    /// share lifetime after its first claim. Past it with claims failing,
    /// the instance enforces nothing; see [`Task::fence`].
    lapses_at: Option<Timestamp>,
    /// The number of the last round this account was claimed for in.
    round: u64,
    /// The allocator's last answer was that it does not divide this account:
    /// nothing of it is granted, so nothing of it lapses.
    unshared: bool,
}

/// Intervals for which the heaviest quote presented is remembered after the
/// last one that heavy. A share is sized to hold it: forgotten too soon, the
/// next quote that heavy is refused once before the share grows again.
const QUOTE_INTERVALS: u64 = 64;

/// Only undominated quotes can become the maximum. Each is appended
/// and removed once, with at most one entry per measured interval.
#[derive(Default)]
struct QuoteWindow {
    interval: u64,
    peaks: VecDeque<(u64, u64)>,
}

impl QuoteWindow {
    fn record(&mut self, presented: u64) -> u64 {
        self.interval += 1;
        if self
            .peaks
            .front()
            .is_some_and(|&(at, _)| self.interval - at >= QUOTE_INTERVALS)
        {
            self.peaks.pop_front();
        }
        while self
            .peaks
            .back()
            .is_some_and(|&(_, units)| units <= presented)
        {
            self.peaks.pop_back();
        }
        if presented != 0 {
            self.peaks.push_back((self.interval, presented));
        }
        self.peaks.front().map_or(0, |&(_, units)| units)
    }
}

impl Held {
    /// Start a fresh measurement without replaying cumulative totals or
    /// dropping peaks that haven't reached the allocator. Retain the new
    /// revision so occupancy still attests work that survived the gap.
    fn resumed(&self, limits_revision: u32) -> Self {
        Self {
            limits_revision,
            asked: self.asked,
            refused: self.refused,
            slots: self.slots,
            heaviest: self.heaviest,
            ..Self::default()
        }
    }

    /// An expired grant has no time left to protect. Recovery still needs
    /// a usable timeout, including at the exact instant of lapse.
    fn live_deadline(&self, now: Timestamp) -> Option<Timestamp> {
        self.lapses_at.filter(|&at| at > now)
    }

    /// Advance a live window even on quiet rounds. Accounts without
    /// weighted work need no entry in the window index.
    fn record_quote(
        &mut self,
        windows: &mut BTreeMap<AccountId, QuoteWindow>,
        account: AccountId,
        presented: u64,
    ) {
        if presented != 0 || self.heaviest != 0 {
            self.heaviest = windows.entry(account).or_default().record(presented);
        }
    }

    /// A zero answer for a later revision leaves the current reservation
    /// standing until publication supersedes it. This includes a grant
    /// still waiting for its own snapshot when a second revision arrives.
    fn renew(mut self, report: &ShareReport, grant: &ShareGrant) -> (Self, EnforcedShare, bool) {
        let prior = (self.limits_revision, self.share);
        let (enforced, shrank) = apply(&mut self, grant, published_for(report, grant));
        if grant.share.is_zero()
            && (report.limits_revision..grant.limits_revision).contains(&prior.0)
            && !prior.1.is_zero()
        {
            (self.limits_revision, self.share) = prior;
        }
        (self, enforced, shrank)
    }
}

/// Fixed point for [`Held::level`].
const LEVEL_ONE: u64 = tollgate_core::RateShare::SCALE;

/// Intervals with nothing offered after which an account is taken to have
/// gone quiet on this instance, and its need to be none.
const QUIET_INTERVALS: u64 = 4;

/// The running level after an interval that measured `measured`, and the
/// count of quiet intervals after it.
///
/// One interval's count is a noisy reading of the traffic: at a short claim
/// interval a steady twenty requests a second arrives as one, then three.
/// The level is an average with a memory of about eight intervals. Traffic
/// reaching an instance that had none is not averaged in from nothing: the
/// first reading is the level. Traffic that stops is not averaged out
/// forever either: after [`QUIET_INTERVALS`] with nothing, the level is
/// nothing.
fn track(level: u64, quiet: u64, reading: u64) -> (u64, u64) {
    if reading == 0 {
        let quiet = quiet.saturating_add(1);
        if quiet >= QUIET_INTERVALS {
            return (0, quiet);
        }
        return (level - level / 8, quiet);
    }
    if level == 0 {
        (reading, 0)
    } else {
        // Converge even across the last seven 256ths. A residual just
        // above an integer would permanently round demand up a unit.
        let step = level.abs_diff(reading).div_ceil(8);
        (
            match level.cmp(&reading) {
                std::cmp::Ordering::Less => level + step,
                std::cmp::Ordering::Greater => level - step,
                std::cmp::Ordering::Equal => level,
            },
            0,
        )
    }
}

/// The running level of slots wanted, after an interval in which `wanted`
/// were wanted at once.
///
/// A ceiling has no burst to ride out a peak, so what it must hold is the
/// most that is wanted at once, not the average: the level rises to a new
/// peak at once and falls from an old one by an eighth an interval.
fn track_peak(level: u64, quiet: u64, wanted: u64) -> (u64, u64) {
    let reading = wanted.saturating_mul(LEVEL_ONE);
    let (_, quiet) = track(level, quiet, reading);
    if quiet >= QUIET_INTERVALS {
        return (0, quiet);
    }
    (reading.max(level - level / 8), quiet)
}

/// A level as a whole number of units: rounded up, so traffic there is any
/// of is a need of at least one.
const fn units(level: u64) -> u64 {
    level.div_ceil(LEVEL_ONE)
}

/// Only whole sixteenths buy headroom. Rounding every small holder up
/// by another unit can consume all the spare rate in a small fleet.
/// Keep an existing report within the margin to limit churn.
fn need(using: u64, last: u64, below: &mut u64) -> u64 {
    let target = using.saturating_add(using / 16);
    // A small decline must persist for two smoothing periods. This keeps
    // noisy traffic stable without permanently holding a rounding surplus.
    if using != 0 && target < last && last - target <= (last / 8).max(1) && *below < 15 {
        *below += 1;
        return last;
    }
    *below = 0;
    if (using..=target).contains(&last) {
        last
    } else {
        target
    }
}

/// The slots to report needing, given the peak held and what was reported
/// last.
///
/// A slot count is exact, so there is no margin: the report is the peak. It
/// rises with the peak at once, and follows it down only once the peak has
/// fallen by more than a quarter, so a ceiling that is used in bursts is not
/// given up between them.
fn need_slots(peak: u64, last: u64) -> u64 {
    if u128::from(peak) * 4 < u128::from(last) * 3 {
        peak
    } else {
        peak.max(last)
    }
}

/// `count` in an interval as a rate a second, in 256ths of a unit: a reading
/// for [`track`].
///
/// In 256ths because a rate under one a second is still traffic: one request
/// every two seconds, claimed for every two seconds, is half a request a
/// second and not none. Whatever arrived reads as something, so an interval
/// with traffic is never taken for a quiet one.
fn per_second(count: u64, interval: Duration) -> u64 {
    let nanos = interval.as_nanos().max(1);
    let level = u128::from(count) * u128::from(LEVEL_ONE) * 1_000_000_000 / nanos;
    u64::try_from(level)
        .unwrap_or(u64::MAX)
        .max(u64::from(count > 0))
}

/// How far a running total has moved since it was last read as `before`.
///
/// A total only grows while the state that keeps it lives. One that reads
/// lower than it did was started again, and everything it holds is new.
fn since(total: u64, before: u64) -> u64 {
    total.checked_sub(before).unwrap_or(total)
}

/// What the account's share refused since the last claim was planned.
fn refused_since(held: &Held, report: &ShareReport) -> ShareTally {
    ShareTally {
        requests: since(report.refused.requests, held.refused.requests),
        weighted: since(report.refused.weighted, held.refused.weighted),
        concurrency: since(report.refused.concurrency, held.refused.concurrency),
    }
}

/// Whether an instance told to enforce `enforced` is refusing the account
/// outright in some dimension: the limit is in use elsewhere.
fn without_share(enforced: &EnforcedShare) -> bool {
    enforced.requests.is_some_and(|share| share.is_zero())
        || enforced.weighted.is_some_and(|share| share.is_zero())
        || enforced.concurrency == Some(0)
}

/// The record of an account the allocator says it does not divide: nothing
/// is held of it.
fn released(next: &Held, limits_revision: u32) -> Held {
    Held {
        limits_revision,
        share: LimitShare::ZERO,
        // Not divided, so not the allocator's to take back.
        lapses_at: None,
        unshared: true,
        ..*next
    }
}

/// The published limit that may stand in for a share in answer to `grant`:
/// the one installed here, if it is the revision the grant was cut from.
fn published_for(report: &ShareReport, grant: &ShareGrant) -> Option<LimitShare> {
    (report.limits_revision == grant.limits_revision).then_some(report.published)
}

/// How soon a grant with `lifetime` left must be claimed for again, if that
/// is sooner than every `interval`: half its lifetime, when it would lapse
/// before the claim after next.
fn renewal(lifetime: Duration, interval: Duration) -> Option<Duration> {
    (lifetime < interval.saturating_mul(2)).then_some(lifetime / 2)
}

/// A lone call cannot hold up recovery past the earliest live grant or
/// initial patience deadline. With several independent batches, give each
/// a stable turn. A failing batch may accelerate retries but must never
/// shorten the time available to the other calls or its own next attempt.
fn batch_timeout(
    config: ShareClaimConfig,
    batches: usize,
    remaining: Option<Duration>,
) -> Duration {
    let allowance = if batches == 1 {
        remaining.unwrap_or(config.claim_interval)
    } else {
        config.claim_interval / u32::try_from(batches).unwrap_or(u32::MAX)
    };
    config.claim_timeout.min(allowance)
}

/// How soon to claim again for an account whose claim went unanswered, if
/// that is sooner than every `interval`: judged as a grant's renewal is, from
/// what is left of the grant it still holds. `None` once nothing is left.
fn retry(lapses_at: Option<Timestamp>, now: Timestamp, interval: Duration) -> Option<Duration> {
    let left = Duration::try_from(lapses_at?.duration_since(now)).ok()?;
    renewal(left, interval)
}

/// Whether a count of accounts in some state is the first above none: the
/// moment to say so in the log, once, and not at every claim while it lasts.
const fn began(now: u64, before: u64) -> bool {
    now > 0 && before == 0
}

/// A newer grant can become active during the next RPC, so it is
/// still reserved. Only a superseded grant can be surrendered. Occupancy
/// matters only where the installed policy actually limits slots.
fn attest(held: &Held, report: &ShareReport) -> LimitShare {
    let mut enforcing = if held.limits_revision >= report.limits_revision {
        held.share
    } else {
        LimitShare::ZERO
    };
    if held.limits_revision > report.limits_revision {
        // The installed ceiling can still admit work until publication.
        // This attestation is capped at the allocator's existing reservation.
        enforcing.concurrency = enforcing.concurrency.max(report.published.concurrency);
    }
    if held.limits_revision != 0 && report.published.concurrency != 0 {
        enforcing.concurrency = enforcing.concurrency.max(report.in_flight);
    }
    enforcing
}

/// Average adjacent readings closest to a second before smoothing. Counting
/// one request on alternate half-seconds as 2/s then 0/s leaves the smoothed
/// rate oscillating across 1/s. Rounding and the decline band then pin it
/// at 2/s. Never include more than the four intervals that define silence.
#[derive(Clone, Copy, Debug, Default)]
struct RateSample {
    elapsed: Duration,
    requests: u64,
    weighted: u64,
}

impl RateSample {
    fn window(mut self, recent: &[Self]) -> Self {
        // One arrival can be separated from the next by up to three
        // quiet intervals. Include the gaps in a sparse sample. Full
        // silence is still counted separately for each dimension.
        let sparse = std::iter::once(&self)
            .chain(recent)
            .all(|s| s.requests <= 1);
        for prior in recent {
            let combined = self.elapsed.saturating_add(prior.elapsed);
            // Prefer the shorter window on a tie. Timer jitter just below
            // 500 ms must not turn two samples into three.
            let second = Duration::from_secs(1);
            if !sparse && combined.abs_diff(second) >= self.elapsed.abs_diff(second) {
                break;
            }
            self.elapsed = combined;
            self.requests = self.requests.saturating_add(prior.requests);
            self.weighted = self.weighted.saturating_add(prior.weighted);
        }
        self
    }
}

/// Quiet counts actual empty intervals. On first activity use the current
/// reading immediately, without diluting it with time spent idle.
fn track_rate(
    level: u64,
    quiet: u64,
    count: u64,
    elapsed: Duration,
    total: u64,
    span: Duration,
) -> (u64, u64) {
    if level == 0 {
        return track(level, quiet, per_second(count, elapsed));
    }
    let (next, _) = track(level, quiet, per_second(total, span));
    let empty = if count == 0 {
        quiet.saturating_add(1)
    } else {
        0
    };
    (next, empty)
}

/// The claim for one account, and the record it will be answered against.
/// `interval` is the time since the last claim was planned.
fn plan(held: &Held, report: &ShareReport, interval: Duration) -> (LimitShare, ShareDemand, Held) {
    let sample = RateSample {
        elapsed: interval,
        requests: since(report.asked.requests, held.asked.requests),
        weighted: since(report.asked.weighted, held.asked.weighted),
    };
    let window = sample.window(&held.recent);
    let (requests, quiet_requests) = track_rate(
        held.level.requests,
        held.quiet.requests,
        sample.requests,
        interval,
        window.requests,
        window.elapsed,
    );
    let (weighted, quiet_weighted) = track_rate(
        held.level.weighted,
        held.quiet.weighted,
        sample.weighted,
        interval,
        window.weighted,
        window.elapsed,
    );
    // The gauge records a known refusal as occupancy plus one. Sequential
    // refusals (especially at a fence) are not simultaneous requests.
    // An arrival with unknown occupancy establishes only a need for one.
    let wanted = u64::from(report.in_flight).max(held.slots).max(u64::from(
        since(report.asked.concurrency, held.asked.concurrency) > 0,
    ));
    let (concurrency, quiet_concurrency) =
        track_peak(held.level.concurrency, held.quiet.concurrency, wanted);
    let level = ShareTally {
        requests,
        weighted,
        concurrency,
    };
    let quiet = ShareTally {
        requests: quiet_requests,
        weighted: quiet_weighted,
        concurrency: quiet_concurrency,
    };
    let mut below = held.below;
    let last = held.demand.rates_256.unwrap_or_default();
    let rates = RateDemand {
        requests: need(requests, last.requests, &mut below.requests),
        weighted: need(weighted, last.weighted, &mut below.weighted),
    };
    let demand = ShareDemand {
        rates_256: Some(rates),
        // Older allocators get at least the measured rate, with only
        // whole units of extra margin.
        requests: units(requests).max(rates.requests / LEVEL_ONE),
        weighted: units(weighted).max(rates.weighted / LEVEL_ONE),
        // Never more than a share can be asked to hold, whatever was read.
        weighted_needed: held.heaviest.min(report.heaviest_quote),
        concurrency: need_slots(units(concurrency), held.demand.concurrency),
    };
    let enforcing = attest(held, report);
    let next = Held {
        // Committed only on an answer to this measurement. An intervening
        // attestation repeats old demand and cannot acknowledge the peak.
        slots: 0,
        recent: [sample, held.recent[0], held.recent[1]],
        asked: report.asked,
        refused: report.refused,
        demand,
        level,
        quiet,
        below,
        ..*held
    };
    (enforcing, demand, next)
}

/// What admission is told to enforce for one answer, and whether the
/// instance was told to give some of its share up.
///
/// The whole published limit of a rate bucket is enforced as a share of
/// everything: through the share's own bucket, so what the instance has spent
/// stays spent when the answer changes and a share that moves back and forth
/// admits nothing twice. That holds for an instance with no need and no
/// share as it does for one waiting: within one revision of the limits a
/// rate is enforced through one bucket, whatever it is a share of.
///
/// `published` is the limit installed here, if it is the revision the grant
/// was cut from. A grant from another revision is not enforced until those
/// limits are installed, and then nothing read from these may stand in for
/// them: where the published limit would be enforced, the dimension is left
/// to the limits installed.
fn apply(
    held: &mut Held,
    grant: &ShareGrant,
    published: Option<LimitShare>,
) -> (EnforcedShare, bool) {
    let same = held.limits_revision == grant.limits_revision;
    // Rate and burst can shrink independently, even when the rounded
    // refill ceiling has not changed.
    let shrank = same && held.share.min(grant.share) != held.share;
    held.limits_revision = grant.limits_revision;
    held.share = grant.share;
    held.lapses_at = Some(grant.expires_at);
    held.unshared = false;
    let demand = held.demand;
    // More is coming. An instance that holds most of what it needs goes on
    // enforcing its share while the rest arrives: it is short by less than an
    // eighth for a claim or two, and nothing is over-admitted. One that holds
    // less than that would refuse work the account is entitled to, so it
    // serves against the whole published limit until its share arrives.
    // Allow one tick of rounding for rates, or one slot for concurrency.
    let starved = |pending: bool, share: u64, wanted: u64| {
        pending
            && (share == 0
                || (u128::from(share) * 8 < u128::from(wanted) * 7 && wanted - share > 1))
    };
    // A share too small to hold the heaviest quote presented refuses that
    // quote however little of the rate it is short of.
    let rate = |pending: bool,
                share: tollgate_core::RateShare,
                whole: Option<tollgate_core::RateShare>,
                wanted: u64,
                needed: u64| {
        let refill = if demand.rates_256.is_some() {
            share.ticks()
        } else {
            share.rate()
        };
        if starved(pending, refill, wanted)
            || (pending && share.burst() < needed)
            || (share.is_zero() && wanted == 0)
        {
            // A dimension the account does not limit has no bucket.
            whole.filter(|whole| !whole.is_zero())
        } else {
            Some(share)
        }
    };
    let enforced = EnforcedShare {
        limits_revision: grant.limits_revision,
        requests: rate(
            grant.pending.requests,
            grant.share.requests,
            published.map(|published| published.requests),
            demand
                .rates_256
                .map_or(demand.requests, |rates| rates.requests),
            0,
        ),
        weighted: rate(
            grant.pending.weighted,
            grant.share.weighted,
            published.map(|published| published.weighted),
            demand
                .rates_256
                .map_or(demand.weighted, |rates| rates.weighted),
            demand.weighted_needed,
        ),
        concurrency: (!starved(
            grant.pending.concurrency,
            u64::from(grant.share.concurrency),
            demand.concurrency,
        ) && (grant.share.concurrency > 0 || demand.concurrency > 0))
            .then_some(grant.share.concurrency),
    };
    (enforced, shrank)
}

#[cfg(test)]
const fn unshared(limits_revision: u32) -> EnforcedShare {
    EnforcedShare {
        limits_revision,
        requests: None,
        weighted: None,
        concurrency: None,
    }
}

/// Registry membership and snapshot publication can change between
/// reads. Never pair a moved principal with its former account.
pub(crate) fn account_state(
    map: &ArcSwapSnapshotMap,
    account: AccountId,
    principal: Principal,
) -> Option<Arc<AccountAdmissionState>> {
    match map.get_at(&principal, Locality::OBSERVER)? {
        MapEntry::Present(state) if state.snapshot.account_id == account => Some(state),
        _ => None,
    }
}

struct Task {
    holder: HolderId,
    allocator: Arc<dyn ShareAllocator>,
    map: Arc<ArcSwapSnapshotMap>,
    slots: Arc<SlotRegistry>,
    clock: Arc<dyn Clock>,
    config: ShareClaimConfig,
    counters: Arc<ShareCounters>,
    held: BTreeMap<AccountId, Held>,
    quotes: BTreeMap<AccountId, QuoteWindow>,
    /// The accounts claimed for in the last round.
    serving: BTreeMap<AccountId, Arc<AccountAdmissionState>>,
    /// How long to wait before the next claim: the configured interval, or
    /// less where the allocator grants a shorter lifetime than was asked.
    wait: Duration,
    /// The number of the last round of claims sent. The allocator settles a
    /// holder's claims in this order whatever order they arrive in.
    sequence: u64,
    /// Whether any claim was ever sent. An instance that serves no
    /// fleet-scoped account holds nothing, and has nothing to give back.
    claimed: bool,
}

impl Task {
    /// One round: read, claim, apply. Returns whether any answer told this
    /// instance to shrink, which its next claim must attest without waiting.
    async fn round(&mut self, attesting: bool) -> bool {
        let now = self.clock.now();
        let measuring = Instant::now();
        let mut states: BTreeMap<AccountId, (Arc<AccountAdmissionState>, ShareReport)> =
            BTreeMap::new();
        for (account, principal) in self.slots.fleet_accounts(now) {
            let Some(state) = account_state(&self.map, account, principal) else {
                continue;
            };
            if let Some(report) = state.share_report() {
                states.insert(account, (state, report));
            }
        }
        // An account claimed for until now and not any more keeps nothing
        // that can lapse while nobody renews it. It may return between two
        // rounds, and is then waited for as a new account is, from its first
        // request and not from the next round.
        let served = states
            .iter()
            .map(|(&account, (state, _))| (account, Arc::clone(state)))
            .collect();
        for (account, state) in std::mem::replace(&mut self.serving, served) {
            if !states.contains_key(&account) {
                state.reset_share();
                state.share_stands_until(Timestamp::MAX);
            }
        }
        // An account this instance no longer serves as fleet-scoped is
        // claimed for no longer; what the allocator reserved lapses. What was
        // read of it is kept while the instance knows the account at all,
        // because the tallies it was read from are. A returning account
        // starts a fresh sampling window at its previous counter offsets.
        #[allow(
            clippy::disallowed_methods,
            reason = "pure, total predicate over an ordered map"
        )]
        self.held
            .retain(|account, _| states.contains_key(account) || self.slots.knows(*account));

        self.quotes.retain(|id, _| self.held.contains_key(id));

        // Numbered before anything is sent: a round abandoned at shutdown or
        // past its timeout has used its number, and the next is later.
        self.sequence += 1;
        let ttl = SignedDuration::try_from(self.config.share_ttl)
            .expect("the configuration was validated before the task started");
        let patience = now.checked_add(ttl).unwrap_or(Timestamp::MAX);
        let mut earliest = None;
        let mut claims = Vec::with_capacity(states.len());
        let mut planned = BTreeMap::new();
        for (&account, (state, report)) in &states {
            let held = self.held.entry(account).or_default();
            // An account claimed for again after a round or more without it
            // was suspended, or its snapshot lapsed. Its old grant says
            // nothing now; it is waited for as a new account is.
            if held.round + 1 != self.sequence
                || (held.unshared && held.limits_revision != report.limits_revision)
            {
                state.reset_share();
                *held = held.resumed(report.limits_revision);
            }
            held.round = self.sequence;
            // An instance that is never answered is given one share lifetime
            // to be, from its first claim. An account the allocator does not
            // divide has no grant to lapse.
            let lapses_at = if held.unshared {
                Timestamp::MAX
            } else {
                *held.lapses_at.get_or_insert(patience)
            };
            if let Some(at) = held.live_deadline(now) {
                earliest = Some(earliest.map_or(at, |first: Timestamp| first.min(at)));
            }
            // Admission judges the lapse itself, from the instant each
            // request states: it does not wait for this task to notice.
            state.share_stands_until(lapses_at);
            // A claim sent only to attest a shrink follows the last one at
            // once: no interval has passed to measure, so it repeats the
            // need already reported and leaves the measurement where it was.
            let (enforcing, demand, mut next) = if attesting {
                (attest(held, report), held.demand, *held)
            } else {
                // Over the time that actually passed: a claim that failed
                // left the tallies where they were, so this one measures
                // several intervals' traffic over several intervals.
                // A failed first attempt still starts the clock for the
                // next measurement, including on resumption.
                if held.measured.is_none() {
                    held.measured = measuring.checked_sub(self.config.claim_interval);
                }
                let elapsed = held.measured.map_or(self.config.claim_interval, |at| {
                    measuring.duration_since(at)
                });
                // Read once and kept here, like the refusals below: taking
                // the reading starts the next one, whether or not this claim
                // is answered.
                held.record_quote(&mut self.quotes, account, state.take_heaviest_quote());
                // Kept until a claim that reports it is answered.
                held.slots = held.slots.max(state.take_slots_wanted());
                let mut next = plan(held, report, elapsed.max(Duration::from_millis(1)));
                next.2.measured = Some(measuring);
                next
            };
            // Counted here, once, whether or not the claim that reports the
            // refusals is answered.
            let refused = refused_since(held, report);
            self.counters
                .refused_requests
                .fetch_add(refused.requests, Ordering::Relaxed);
            self.counters
                .refused_weighted
                .fetch_add(refused.weighted, Ordering::Relaxed);
            self.counters
                .refused_concurrency
                .fetch_add(refused.concurrency, Ordering::Relaxed);
            held.refused = report.refused;
            next.refused = report.refused;
            claims.push(ShareClaim {
                account,
                sequence: self.sequence,
                enforcing,
                demand,
            });
            planned.insert(account, next);
        }
        self.counters
            .accounts
            .store(claims.len() as u64, Ordering::Relaxed);
        if claims.is_empty() {
            self.counters
                .consecutive_claim_failures
                .store(0, Ordering::Relaxed);
            self.counters.accounts_pending.store(0, Ordering::Relaxed);
            self.counters
                .accounts_without_share
                .store(0, Ordering::Relaxed);
            // Nothing is claimed for, so nothing is fenced or short-lived,
            // and there is no grant to claim sooner for.
            self.counters.accounts_fenced.store(0, Ordering::Relaxed);
            self.counters
                .accounts_short_lived
                .store(0, Ordering::Relaxed);
            self.wait = self.config.claim_interval;
            return false;
        }

        self.claimed = true;
        let mut failed = false;
        let (mut pending, mut without, mut shrank) = (0u64, 0u64, false);
        let (mut short_lived, mut wait) = (0u64, self.config.claim_interval);
        // Give each independent batch one bounded attempt. Apply each
        // response immediately so a later timeout cannot age it out.
        let batches = claims.chunks(MAX_SHARE_CLAIMS);
        let remaining = earliest
            .map(|at| Duration::try_from(at.duration_since(self.clock.now())).unwrap_or_default());
        let timeout = batch_timeout(self.config, batches.len(), remaining);
        for batch in batches {
            let answers = tokio::time::timeout(
                timeout,
                self.allocator
                    .claim_shares(self.holder, batch, ttl, self.clock.now()),
            )
            .await;
            let outcomes = match answers {
                Ok(Ok(answers)) => answers,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "limit-share claim failed");
                    failed = true;
                    continue;
                }
                Err(_) => {
                    tracing::warn!("limit-share claim timed out");
                    failed = true;
                    continue;
                }
            };
            if outcomes.len() != batch.len() {
                tracing::warn!(
                    expected = batch.len(),
                    received = outcomes.len(),
                    "incomplete share batch"
                );
                failed = true;
            }
            let now = self.clock.now();
            for outcome in outcomes {
                let Some((state, report)) = states.get(&outcome.account) else {
                    continue;
                };
                // A grant that lapsed on its way here backs nothing: the account
                // went unanswered.
                if matches!(outcome.answer, ShareAnswer::Granted(grant) if grant.expires_at <= now)
                {
                    tracing::warn!(account = ?outcome.account, "share grant expired before application");
                    short_lived += 1;
                    failed = true;
                    continue;
                }
                // Taken, so that what is left when the answers run out is what
                // went unanswered.
                let Some(next) = planned.remove(&outcome.account) else {
                    continue;
                };
                let next = &next;
                let before = state.enforced_share();
                match outcome.answer {
                    ShareAnswer::Granted(grant) => {
                        let (held, enforced, told_to_shrink) = next.renew(report, &grant);
                        shrank |= told_to_shrink;
                        // The allocator may allow less than the lifetime asked
                        // for. A grant must be claimed again before it lapses, or
                        // the next claim finds nothing reserved for anyone.
                        let lifetime = Duration::try_from(grant.expires_at.duration_since(now))
                            .unwrap_or_default();
                        if let Some(sooner) = renewal(lifetime, self.config.claim_interval) {
                            short_lived += 1;
                            wait = wait.min(sooner);
                        }
                        self.held.insert(outcome.account, held);
                        state.enforce_share(enforced);
                        state.share_stands_until(grant.expires_at);
                        pending += u64::from(grant.pending.any());
                    }
                    // The allocator does not divide this account: its limits
                    // bound each instance, whatever this instance's snapshot
                    // says until it catches up.
                    ShareAnswer::Unshared => {
                        self.held
                            .insert(outcome.account, released(next, report.limits_revision));
                        state.reset_share();
                        state.share_stands_until(Timestamp::MAX);
                    }
                }
                let after = state.enforced_share();
                without += u64::from(after.as_ref().is_some_and(without_share));
                if after != before {
                    self.counters.share_changes.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let now = self.clock.now();
        if failed || !planned.is_empty() {
            self.counters.claim_failures.fetch_add(1, Ordering::Relaxed);
            self.counters
                .consecutive_claim_failures
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.claims.fetch_add(1, Ordering::Relaxed);
            self.counters
                .consecutive_claim_failures
                .store(0, Ordering::Relaxed);
        }

        self.counters
            .accounts_pending
            .store(pending, Ordering::Relaxed);
        self.counters
            .accounts_without_share
            .store(without, Ordering::Relaxed);
        // A claim that failed leaves the grant it would have renewed running
        // out: try again in time for it, not a whole interval later.
        for account in planned.keys() {
            let lapses_at = self.held.get(account).and_then(|held| held.lapses_at);
            if let Some(sooner) = retry(lapses_at, now, self.config.claim_interval) {
                wait = wait.min(sooner);
            }
        }
        // Half the shortest lifetime left, so a grant is renewed before
        // it lapses, but never more often than sixteen times the configured
        // rate: a lifetime that reads as nothing, because this instance's
        // clock runs ahead of the allocator's, must not become a claim every
        // millisecond.
        let wait = wait
            .max(self.config.claim_interval / 16)
            .max(Duration::from_millis(1));
        if began(
            short_lived,
            self.counters.accounts_short_lived.load(Ordering::Relaxed),
        ) {
            tracing::warn!(
                accounts = short_lived,
                claim_interval_ms = self.config.claim_interval.as_millis(),
                claiming_every_ms = wait.as_millis(),
                "share lifetimes below two claim intervals, check grant policy, latency and clock skew"
            );
        }
        self.counters
            .accounts_short_lived
            .store(short_lived, Ordering::Relaxed);
        self.wait = wait;
        self.fence(&states, planned.keys(), now);
        shrank
    }

    /// Stop enforcing what the allocator no longer backs.
    ///
    /// A grant stands until it lapses, and the allocator keeps it reserved
    /// for a grace past that before granting it to others. An instance whose
    /// claims fail goes on enforcing its last share while the grant stands:
    /// a short outage changes nothing. Once the grant has lapsed the share
    /// may be given to instances that can still claim, and an instance that
    /// went on enforcing it would serve the same part of the limit a second
    /// time, for as long as it could not claim. So from the lapse it
    /// enforces nothing, and the account's requests are refused here, until
    /// a claim is answered. It is the rule a lease has: usable while it
    /// stands, and failing closed after.
    ///
    /// Only the accounts whose own claim went unanswered are judged: a batch
    /// that fails says nothing of the grants an earlier batch renewed.
    fn fence<'a>(
        &mut self,
        states: &BTreeMap<AccountId, (Arc<AccountAdmissionState>, ShareReport)>,
        unanswered: impl Iterator<Item = &'a AccountId>,
        now: Timestamp,
    ) {
        let mut lapsed = 0u64;
        for account in unanswered {
            let Some((state, report)) = states.get(account) else {
                continue;
            };
            let Some(held) = self.held.get_mut(account) else {
                continue;
            };
            if held.lapses_at.is_some_and(|at| at <= now) {
                // Latch the deadline instead of resizing rates to zero.
                // Discard deferred grants before surrender, preserving
                // bucket credit for a later renewal or resumption.
                if held.lapses_at != Some(Timestamp::MIN) {
                    held.lapses_at = Some(Timestamp::MIN);
                    state.share_stands_until(Timestamp::MIN);
                    state.reset_share();
                    held.share = LimitShare::ZERO;
                }
                // With nothing limited there is nothing to refuse for.
                lapsed += u64::from(!report.published.is_zero());
            }
        }
        if began(
            lapsed,
            self.counters.accounts_fenced.load(Ordering::Relaxed),
        ) {
            tracing::error!(
                accounts = lapsed,
                "limit-share grants have lapsed with claims failing; refusing those accounts' requests until a claim is answered"
            );
        }
        self.counters
            .accounts_fenced
            .store(lapsed, Ordering::Relaxed);
    }
}

/// The running share manager.
pub(crate) struct ShareManager {
    task: JoinHandle<()>,
    stop: watch::Sender<Option<Stop>>,
    health: watch::Receiver<bool>,
    counters: Arc<ShareCounters>,
    /// The most the release at shutdown may take: one claim's allowance.
    release_timeout: Duration,
}

impl ShareManager {
    pub(crate) fn spawn(
        allocator: Arc<dyn ShareAllocator>,
        map: Arc<ArcSwapSnapshotMap>,
        slots: Arc<SlotRegistry>,
        clock: Arc<dyn Clock>,
        config: ShareClaimConfig,
    ) -> Self {
        let counters = Arc::new(ShareCounters::default());
        let (health, alive) = TaskHealth::channel(true);
        let (stop, mut stopping) = watch::channel(None::<Stop>);
        let mut task = Task {
            // Drawn here, once: a restart is another holder, and what the
            // old one held lapses like a lease.
            holder: HolderId(uuid::Uuid::new_v4().as_u128()),
            allocator,
            map,
            slots,
            clock,
            config,
            counters: Arc::clone(&counters),
            held: BTreeMap::new(),
            quotes: BTreeMap::new(),
            serving: BTreeMap::new(),
            wait: config.claim_interval,
            sequence: 0,
            claimed: false,
        };
        let task = tokio::spawn(async move {
            let _health = health;
            let Stop { deadline, drained } = loop {
                if let Some(stop) = *stopping.borrow() {
                    break stop;
                }
                // An answer that shrinks this instance frees nothing until
                // the next claim attests it, so that claim does not wait.
                // Once: a second shrink in a row waits.
                //
                // A claim in flight when the runtime stops is waited for, not
                // abandoned: one dropped here could still be settled by the
                // allocator after the release below, and leave a grant
                // standing for an instance that has gone.
                let started = Instant::now();
                if task.round(false).await {
                    task.round(true).await;
                }
                tokio::select! {
                    changed = stopping.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    () = tokio::time::sleep(task.wait.saturating_sub(started.elapsed())) => {}
                }
            };
            if !task.claimed {
                return;
            }
            if !drained {
                // Released, the slots of work still running here would be
                // granted to others at once. Left, they stand until the grant
                // lapses, which is the most that can be promised for them.
                tracing::warn!(
                    "requests still running at shutdown; limit shares are left to lapse at their expiry"
                );
                return;
            }
            // Give everything back, so the rest of the fleet does not wait
            // out the grant. A release that does not arrive lapses instead.
            let released =
                tokio::time::timeout_at(deadline, task.allocator.release_shares(task.holder)).await;
            tracing::info!(
                released = matches!(released, Ok(Ok(()))),
                "limit shares given up at shutdown; any not released lapse at their expiry"
            );
        });
        Self {
            task,
            stop,
            health: alive,
            counters,
            release_timeout: config.claim_timeout,
        }
    }

    pub(crate) fn health(&self) -> watch::Receiver<bool> {
        self.health.clone()
    }

    pub(crate) fn counters(&self) -> Arc<ShareCounters> {
        Arc::clone(&self.counters)
    }

    /// Stop claiming and, if every request has finished, start releasing what
    /// is held. `drained` says so; with work still running the shares are
    /// left to lapse, because a release makes its slots grantable at once.
    ///
    /// Called once nothing more is admitted. The release is to finish by
    /// `deadline` or within two claim allowances, whichever is sooner.
    ///
    /// Returns at once. The release runs on the manager's task while the
    /// caller goes on with its own shutdown; [`Stopping::joined`] waits for
    /// it. A share not released lapses.
    pub(crate) fn stop(self, deadline: Instant, drained: bool) -> Stopping {
        // A claim in flight is waited for, then the release: two allowances.
        let deadline = Instant::now()
            .checked_add(self.release_timeout.saturating_mul(2))
            .map_or(deadline, |end| end.min(deadline));
        self.stop.send_replace(Some(Stop { deadline, drained }));
        Stopping {
            task: self.task,
            deadline,
        }
    }
}

/// What a share manager is told when it is stopped.
#[derive(Clone, Copy)]
struct Stop {
    deadline: Instant,
    drained: bool,
}

/// A share manager that has been told to stop.
pub(crate) struct Stopping {
    task: JoinHandle<()>,
    deadline: Instant,
}

impl Stopping {
    /// Wait for the release to finish, no longer than it was given.
    pub(crate) async fn joined(mut self) {
        if tokio::time::timeout_at(self.deadline, &mut self.task)
            .await
            .is_err()
        {
            // Past its allowance; what was not released lapses.
            self.task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use tollgate_core::RateShare;
    use tollgate_store::SharePending;

    use super::*;

    fn published() -> LimitShare {
        LimitShare {
            requests: RateShare::of(50, 50, 150),
            weighted: RateShare::of(500, 500, 1500),
            concurrency: 10,
        }
    }

    /// A report after `asked` requests in all, `in_flight` of them open, and
    /// `refused` refusals by the share in each dimension.
    fn report(revision: u32, in_flight: u32, asked: u64, refused: u64) -> ShareReport {
        ShareReport {
            limits_revision: revision,
            published: published(),
            in_flight,
            heaviest_quote: 114,
            asked: ShareTally {
                requests: asked,
                weighted: asked * 51,
                concurrency: asked,
            },
            refused: ShareTally {
                requests: refused,
                weighted: refused * 51,
                concurrency: refused,
            },
        }
    }

    fn grant(revision: u32, share: LimitShare, pending: SharePending) -> ShareGrant {
        ShareGrant {
            limits_revision: revision,
            share,
            pending,
            expires_at: jiff::Timestamp::UNIX_EPOCH,
        }
    }

    fn half() -> LimitShare {
        LimitShare {
            requests: RateShare::of(25, 50, 150),
            weighted: RateShare::of(250, 500, 1500),
            concurrency: 5,
        }
    }

    #[test]
    fn resumption_preserves_counter_offsets_and_unreported_peaks() {
        let first = report(7, 2, 40, 12);
        let (_, _, mut held) = plan(&Held::default(), &first, SECOND);
        held.heaviest = 71;
        held.slots = 3;
        held.measured = Some(Instant::now());
        let fresh = held.resumed(8);
        assert!(fresh.measured.is_none());
        let current = report(8, 2, 44, 13);
        assert_eq!(refused_since(&fresh, &current).concurrency, 1);
        let (attested, demand, _) = plan(&fresh, &current, SECOND);
        assert_eq!(attested.concurrency, 2);
        assert_eq!(demand.requests, 4);
        assert_eq!(demand.weighted, 204 + 12);
        assert_eq!(demand.weighted_needed, 71);
        assert_eq!(demand.concurrency, 3);
    }

    #[test]
    fn only_a_live_grant_bounds_the_next_attempt() {
        let expiry = Timestamp::UNIX_EPOCH;
        let held = Held {
            lapses_at: Some(expiry),
            ..Held::default()
        };
        assert_eq!(
            held.live_deadline(expiry - SignedDuration::from_micros(1)),
            Some(expiry)
        );
        assert_eq!(held.live_deadline(expiry), None);
        assert_eq!(
            held.live_deadline(expiry + SignedDuration::from_micros(1)),
            None
        );
    }

    #[test]
    fn batches_share_the_renewal_interval_and_keep_their_timeout_cap() {
        let config = ShareClaimConfig {
            claim_timeout: 4 * SECOND,
            claim_interval: SECOND,
            share_ttl: 10 * SECOND,
        };
        assert_eq!(batch_timeout(config, 1, None), SECOND);
        assert_eq!(batch_timeout(config, 1, Some(SECOND / 4)), SECOND / 4);
        assert_eq!(batch_timeout(config, 1, Some(8 * SECOND)), 4 * SECOND);
        assert_eq!(batch_timeout(config, 2, Some(SECOND / 4)), SECOND / 2);
        assert_eq!(batch_timeout(config, 3, None), SECOND / 3);
        let short = ShareClaimConfig {
            claim_timeout: SECOND / 8,
            ..config
        };
        assert_eq!(batch_timeout(short, 2, None), SECOND / 8);
        let now = Timestamp::UNIX_EPOCH;
        assert_eq!(retry(None, now, SECOND), None);
        assert_eq!(
            retry(Some(now - SignedDuration::from_secs(1)), now, SECOND),
            None
        );
        assert_eq!(
            retry(Some(now + SignedDuration::from_secs(1)), now, SECOND),
            Some(SECOND / 2)
        );
        assert_eq!(
            retry(Some(now + SignedDuration::from_secs(2)), now, SECOND),
            None
        );
    }

    #[test]
    fn the_configuration_is_checked_before_anything_starts() {
        let good = ShareClaimConfig {
            claim_interval: Duration::from_secs(1),
            share_ttl: Duration::from_secs(2),
            claim_timeout: Duration::from_millis(500),
        };
        assert_eq!(good.validate(), Ok(()));
        for bad in [
            ShareClaimConfig {
                claim_interval: Duration::ZERO,
                ..good
            },
            ShareClaimConfig {
                claim_timeout: Duration::ZERO,
                ..good
            },
            ShareClaimConfig {
                share_ttl: Duration::from_millis(1_999),
                ..good
            },
            ShareClaimConfig {
                share_ttl: Duration::MAX,
                ..good
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
    }

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn the_first_reading_is_the_level_and_later_ones_are_averaged_in() {
        assert_eq!(track(0, 0, 10 * LEVEL_ONE), (10 * LEVEL_ONE, 0));
        assert_eq!(track(0, 0, 0), (0, 1));
        // An eighth of the way from eight toward sixteen.
        assert_eq!(track(8 * LEVEL_ONE, 0, 16 * LEVEL_ONE), (9 * LEVEL_ONE, 0));
        assert_eq!(track(8 * LEVEL_ONE, 3, 8 * LEVEL_ONE), (8 * LEVEL_ONE, 0));
        // A reading of less than a unit is still a reading.
        assert_eq!(track(0, 3, 1), (1, 0));
        // Unfed, it falls by an eighth an interval, and is nothing once the
        // account has been quiet for four.
        assert_eq!(track(8 * LEVEL_ONE, 0, 0), (7 * LEVEL_ONE, 1));
        assert_eq!(track(8 * LEVEL_ONE, 2, 0), (7 * LEVEL_ONE, 3));
        assert_eq!(track(8 * LEVEL_ONE, 3, 0), (0, 4));
        assert_eq!(track(8 * LEVEL_ONE, u64::MAX, 0), (0, u64::MAX));
    }

    #[test]
    fn a_level_is_a_need_of_at_least_one_unit_while_there_is_any() {
        assert_eq!(units(0), 0);
        assert_eq!(units(1), 1);
        assert_eq!(units(LEVEL_ONE), 1);
        assert_eq!(units(LEVEL_ONE + 1), 2);
        assert_eq!(units(5 * LEVEL_ONE), 5);
    }

    #[test]
    fn a_count_in_an_interval_is_a_rate_a_second() {
        assert_eq!(per_second(7, SECOND), 7 * LEVEL_ONE);
        assert_eq!(per_second(2, Duration::from_millis(100)), 20 * LEVEL_ONE);
        // A rate under one a second is kept as the part of one it is.
        assert_eq!(per_second(3, Duration::from_secs(2)), LEVEL_ONE * 3 / 2);
        assert_eq!(per_second(1, Duration::from_secs(2)), LEVEL_ONE / 2);
        assert_eq!(per_second(0, SECOND), 0);
        // Too slow to count in 256ths, and still not nothing.
        assert_eq!(per_second(1, Duration::from_secs(1_000)), 1);
        assert_eq!(per_second(u64::MAX, Duration::from_nanos(1)), u64::MAX);
        assert_eq!(per_second(5, Duration::ZERO), 5_000_000_000 * LEVEL_ONE);
    }

    #[test]
    fn a_rate_window_uses_the_nearest_second_and_breaks_ties_toward_recent_work() {
        let sample = |ms, count| RateSample {
            elapsed: Duration::from_millis(ms),
            requests: count,
            weighted: count * 7,
        };
        let prior = [sample(500, 2), sample(500, 3), sample(500, 4)];
        for (ms, expected) in [(499, 3), (500, 3), (501, 3), (749, 3), (750, 1), (1000, 1)] {
            let window = sample(ms, 1).window(&prior);
            assert_eq!(window.requests, expected);
            assert_eq!(window.weighted, expected * 7);
        }
    }

    #[test]
    fn short_rate_samples_preserve_weight_and_quiet_intervals() {
        let mut held = Held::default();
        let mut asked = 0;
        for tick in 0..100 {
            asked += tick % 2;
            let (_, demand, after) = plan(&held, &report(7, 0, asked, 0), SECOND / 2);
            assert_eq!(after.quiet.requests, if tick % 2 == 0 { 1 } else { 0 });
            if tick >= 80 {
                assert_eq!((demand.requests, demand.weighted), (1, 54));
            }
            held = after;
        }
        for quiet in 1..=QUIET_INTERVALS {
            let (_, demand, after) = plan(&held, &report(7, 0, asked, 0), SECOND / 4);
            assert_eq!(after.quiet.weighted, quiet);
            assert_eq!(demand.weighted == 0, quiet == QUIET_INTERVALS);
            held = after;
        }
    }

    /// One request in every claim interval of two seconds is traffic, not
    /// quiet: the instance reports a need and is not taken for idle.
    #[test]
    fn traffic_slower_than_one_a_second_is_still_a_need() {
        let two = Duration::from_secs(2);
        let (mut held, mut asked) = (Held::default(), 0);
        for _ in 0..12 {
            asked += 1;
            let (_, demand, next) = plan(&held, &report(7, 0, asked, 0), two);
            // The unit it uses part of.
            assert_eq!(demand.requests, 1);
            assert_eq!(next.quiet.requests, 0);
            held = next;
        }
    }

    #[test]
    fn a_peak_is_held_and_let_go_slowly() {
        // A new peak is the level at once.
        assert_eq!(track_peak(2 * LEVEL_ONE, 0, 8), (8 * LEVEL_ONE, 0));
        assert_eq!(track_peak(0, 3, 1), (LEVEL_ONE, 0));
        // An interval that wanted fewer lets an eighth of it go.
        assert_eq!(track_peak(8 * LEVEL_ONE, 0, 1), (7 * LEVEL_ONE, 0));
        assert_eq!(track_peak(8 * LEVEL_ONE, 0, 0), (7 * LEVEL_ONE, 1));
        // Quiet for four intervals: nothing.
        assert_eq!(track_peak(8 * LEVEL_ONE, 3, 0), (0, 4));
    }

    #[test]
    fn slots_are_reported_at_their_peak_and_given_up_past_a_quarter() {
        assert_eq!(need_slots(0, 0), 0);
        assert_eq!(need_slots(1, 0), 1);
        assert_eq!(need_slots(5, 4), 5);
        assert_eq!(need_slots(8, 8), 8);
        // Down to three quarters of the report: it stands.
        assert_eq!(need_slots(6, 8), 8);
        // Under three quarters: the peak.
        assert_eq!(need_slots(5, 8), 5);
        assert_eq!(need_slots(0, 8), 0);
        assert_eq!(need_slots(0, 1), 0);
        assert_eq!(need_slots(u64::MAX, u64::MAX), u64::MAX);
    }

    #[test]
    fn a_report_is_a_sixteenth_over_use_and_changes_only_outside_its_band() {
        let mut below = 0;
        assert_eq!(need(64, 0, &mut below), 68);
        assert_eq!(need(64, 68, &mut below), 68);
        assert_eq!(need(68, 68, &mut below), 68);
        // An exact reading breaks a run of small declines. Going quiet
        // from a single unit drops the report immediately.
        assert_eq!(need(0, 1, &mut below), 0);
        for _ in 0..10 {
            assert_eq!(need(57, 68, &mut below), 68);
        }
        assert_eq!(need(64, 68, &mut below), 68);
        for _ in 0..15 {
            assert_eq!(need(57, 68, &mut below), 68);
        }
        assert_eq!(need(57, 68, &mut below), 60);
        assert_eq!(need(69, 68, &mut below), 73);
        assert_eq!(need(u64::MAX, 1, &mut below), u64::MAX);
        for using in 0..16 {
            assert_eq!(need(using, 0, &mut below), using);
            assert_eq!(need(using, 68, &mut below), using);
        }
    }

    proptest::proptest! {
        /// A report is never under what the instance uses, and never more
        /// than 17/14 of it plus one unit once use has been reported.
        #[test]
        fn a_report_stays_within_its_band_of_use(
            uses in proptest::collection::vec(0u64..100_000, 1..50),
        ) {
            let mut report = 0;
            let mut below = 0;
            for using in uses {
                report = need(using, report, &mut below);
                proptest::prop_assert!(report >= using, "{report} under {using}");
                if using > 0 {
                    proptest::prop_assert!(
                        u128::from(report) * 14 <= u128::from(using) * 17 + 14,
                        "{report} over {using}"
                    );
                } else {
                    proptest::prop_assert_eq!(report, 0);
                }
            }
        }
    }

    #[test]
    fn weighted_work_opens_a_window_and_quiet_rounds_age_it_out() {
        let mut windows = BTreeMap::new();
        let mut held = Held::default();
        let id = AccountId(1);
        held.record_quote(&mut windows, id, 0);
        assert!(windows.is_empty());
        held.record_quote(&mut windows, id, 51);
        assert_eq!(held.heaviest, 51);
        for _ in 1..QUOTE_INTERVALS {
            held.record_quote(&mut windows, id, 0);
            assert_eq!(held.heaviest, 51);
        }
        held.record_quote(&mut windows, id, 0);
        assert_eq!(held.heaviest, 0);
    }

    #[test]
    fn renewal_retains_only_a_live_reservation_between_revisions() {
        let previous = Held {
            limits_revision: 7,
            share: half(),
            slots: 5,
            ..Held::default()
        };
        for (installed, answered, retain) in [
            (6, 8, true),  // a deferred grant could still activate
            (7, 8, true),  // still active
            (8, 8, false), // superseded
            (8, 9, false), // superseded before another update
            (6, 7, false), // shrink the deferred grant itself
            (7, 7, false), // normal shrink
        ] {
            let report = report(installed, 0, 0, 0);
            let answer = grant(answered, LimitShare::ZERO, SharePending::default());
            let (held, enforcement, shrank) = previous.renew(&report, &answer);
            assert_eq!(held.slots, 5, "renewal alone reports no peak");
            assert_eq!(held.lapses_at, Some(answer.expires_at));
            assert_eq!(enforcement.limits_revision, answered);
            assert_eq!(shrank, answered == 7);
            if retain {
                assert_eq!(held.limits_revision, 7);
                assert_eq!(attest(&held, &report).requests, half().requests);
            } else {
                assert_eq!(held.limits_revision, answered);
                assert_eq!(held.share, LimitShare::ZERO);
            }
        }
        let report = report(7, 0, 0, 0);
        let empty = Held {
            share: LimitShare::ZERO,
            ..previous
        };
        let zero = grant(8, LimitShare::ZERO, SharePending::default());
        assert_eq!(empty.renew(&report, &zero).0.limits_revision, 8);
        let replacement = grant(8, published(), SharePending::default());
        let renewed = previous.renew(&report, &replacement).0;
        assert_eq!(renewed.limits_revision, 8);
        assert_eq!(renewed.share, published());
    }

    #[test]
    fn a_share_is_sized_for_the_heaviest_quote_presented_lately() {
        let mut window = QuoteWindow::default();
        assert_eq!(window.record(70), 70);
        for _ in 0..QUOTE_INTERVALS - 2 {
            assert_eq!(window.record(1), 70);
        }
        assert_eq!(window.record(51), 70);
        for _ in 1..QUOTE_INTERVALS {
            assert_eq!(window.record(1), 51);
        }
        assert_eq!(window.record(0), 1);
        for _ in 1..QUOTE_INTERVALS {
            window.record(0);
        }
        assert_eq!(window.record(0), 0);

        // The claim asks for capacity to hold it, and never for more than
        // the report says a share could be asked to hold: 114.
        let needed = |heaviest: u64| {
            let held = Held {
                heaviest,
                ..Held::default()
            };
            let (_, demand, next) = plan(&held, &report(7, 2, 16, 0), SECOND);
            assert_eq!(next.heaviest, heaviest, "what was read is kept");
            demand.weighted_needed
        };
        assert_eq!(needed(70), 70);
        assert_eq!(needed(114), 114);
        assert_eq!(needed(500), 114);
    }

    #[test]
    fn a_claim_reports_what_is_used_and_attests_nothing_before_any_grant() {
        let (enforcing, demand, next) = plan(&Held::default(), &report(7, 2, 16, 0), SECOND);
        assert_eq!(enforcing, LimitShare::ZERO);
        assert_eq!(
            demand,
            ShareDemand {
                rates_256: Some(RateDemand {
                    requests: 17 * LEVEL_ONE,
                    weighted: 867 * LEVEL_ONE
                }),
                requests: 17,
                weighted: 867,
                // No quote has been read yet: the least any share can hold.
                weighted_needed: 0,
                concurrency: 2,
            }
        );
        // The same traffic over a tenth of the time is ten times the rate.
        let (_, fast, _) = plan(
            &Held::default(),
            &report(7, 2, 16, 0),
            Duration::from_millis(100),
        );
        assert_eq!((fast.requests, fast.weighted), (170, 8_670));
        assert_eq!(fast.concurrency, 2);
        // Traffic that holds its level, give or take: the report stands.
        let mut held = next;
        for asked in [31, 48, 63, 80] {
            let (_, again, next) = plan(&held, &report(7, 2, asked, 0), SECOND);
            assert_eq!(again, demand, "{asked}");
            held = next;
        }
    }

    #[test]
    fn a_report_follows_use_up_and_down() {
        let (_, first, held) = plan(&Held::default(), &report(7, 0, 16, 0), SECOND);
        assert_eq!(first.requests, 17);
        // Much more arrives. The level is an average, so the report follows
        // it, not the one reading: 16 + (160 - 16) / 8 = 34, and a
        // sixteenth more is 36.
        let (_, more, mut held) = plan(&held, &report(7, 0, 176, 0), SECOND);
        assert_eq!(more.requests, 36);
        // It keeps arriving, and the report keeps rising toward it.
        let mut asked = 176;
        let mut last = more.requests;
        for _ in 0..40 {
            asked += 160;
            let (_, demand, next) = plan(&held, &report(7, 0, asked, 0), SECOND);
            assert!(demand.requests >= last);
            last = demand.requests;
            held = next;
        }
        // It settles at or just over what is used: 160 a second.
        assert!((160..=170).contains(&last), "{last}");
        // It falls back to a tenth, and the report follows it down.
        for _ in 0..96 {
            asked += 16;
            let (_, demand, next) = plan(&held, &report(7, 0, asked, 0), SECOND);
            assert!(demand.requests <= last);
            last = demand.requests;
            held = next;
        }
        assert!((16..=17).contains(&last), "{last}");
    }

    /// Two requests arrive together at a share of one slot, one is refused,
    /// and both are gone before the claim: nothing is in flight and one was
    /// refused, and two slots were wanted.
    #[test]
    fn slots_wanted_together_between_claims_are_wanted() {
        let (_, _, held) = plan(&Held::default(), &report(7, 0, 0, 0), SECOND);
        let together = Held { slots: 2, ..held };
        let (_, demand, _) = plan(&together, &report(7, 0, 2, 1), SECOND);
        assert_eq!(demand.concurrency, 2);
        // Without a known peak only the arrivals establish a need.
        let (_, demand, _) = plan(&held, &report(7, 0, 2, 1), SECOND);
        assert_eq!(demand.concurrency, 1);
        // Current occupancy can be higher than an earlier refusal.
        let (_, demand, _) = plan(&together, &report(7, 3, 5, 1), SECOND);
        assert_eq!(demand.concurrency, 3);
    }

    #[test]
    fn a_refused_slot_is_a_slot_wanted() {
        let (_, first, held) = plan(&Held::default(), &report(7, 2, 4, 0), SECOND);
        assert_eq!(first.concurrency, 2);
        // Five successive refusals at two occupied slots require three.
        let held = Held { slots: 3, ..held };
        let (_, demand, next) = plan(&held, &report(7, 2, 9, 5), SECOND);
        assert_eq!(demand.concurrency, 3);
        assert_eq!(next.slots, 0);
        // Refusals of slots say nothing about the rate.
        assert_eq!(
            demand.requests,
            plan(&held, &report(7, 2, 9, 0), SECOND).1.requests
        );
        // A lull of an interval does not give the peak up.
        let (_, lull, _) = plan(&next, &report(7, 1, 10, 5), SECOND);
        assert_eq!(lull.concurrency, 3);
    }

    #[test]
    fn a_refusal_is_wanted_once_not_at_every_claim_after_it() {
        let (_, _, held) = plan(&Held::default(), &report(7, 0, 4, 0), SECOND);
        let (_, demand, mut held) = plan(&held, &report(7, 0, 9, 5), SECOND);
        assert_eq!(demand.concurrency, 1);
        // The tally of refusals is a running total. Nothing arrives and
        // nothing more is refused, so the slots are given up.
        let mut last = demand;
        for _ in 0..64 {
            let (_, demand, next) = plan(&held, &report(7, 0, 9, 5), SECOND);
            held = next;
            last = demand;
        }
        assert_eq!(last.concurrency, 0);
    }

    #[test]
    fn a_quiet_account_gives_its_need_up_within_a_few_intervals() {
        let (_, first, mut held) = plan(&Held::default(), &report(7, 0, 8, 0), SECOND);
        assert_eq!(first.requests, 8);
        let quiet = report(7, 0, 8, 0);
        let mut reports = Vec::new();
        for _ in 0..QUIET_INTERVALS {
            let (_, demand, next) = plan(&held, &quiet, SECOND);
            reports.push((demand.requests, demand.weighted, demand.concurrency));
            held = next;
        }
        // It only falls, and is nothing once the account has been quiet for
        // long enough.
        assert!(reports.windows(2).all(|pair| pair[1] <= pair[0]));
        assert_eq!(reports.last(), Some(&(0, 0, 0)));
        // Traffic that returns is reported at once.
        let (_, back, _) = plan(&held, &report(7, 1, 20, 0), SECOND);
        assert_eq!((back.requests, back.concurrency), (12, 1));
    }

    #[test]
    fn refusals_are_counted_since_the_last_claim_in_each_dimension() {
        let mut held = Held::default();
        let mut first = report(7, 0, 9, 0);
        first.refused = ShareTally {
            requests: 2,
            weighted: 30,
            concurrency: 4,
        };
        assert_eq!(refused_since(&held, &first), first.refused);
        held.refused = first.refused;
        assert_eq!(refused_since(&held, &first), ShareTally::default());
        let mut second = first;
        second.refused = ShareTally {
            requests: 3,
            weighted: 80,
            concurrency: 11,
        };
        assert_eq!(
            refused_since(&held, &second),
            ShareTally {
                requests: 1,
                weighted: 50,
                concurrency: 7,
            }
        );
    }

    #[test]
    fn an_instance_is_without_share_when_any_dimension_enforces_none() {
        let some = EnforcedShare {
            limits_revision: 7,
            requests: Some(half().requests),
            weighted: Some(half().weighted),
            concurrency: Some(5),
        };
        assert!(!without_share(&some));
        assert!(!without_share(&unshared(7)));
        for none in [
            EnforcedShare {
                requests: Some(RateShare::ZERO),
                ..some
            },
            EnforcedShare {
                weighted: Some(RateShare::ZERO),
                ..some
            },
            EnforcedShare {
                concurrency: Some(0),
                ..some
            },
        ] {
            assert!(without_share(&none), "{none:?}");
        }
    }

    #[test]
    fn an_account_the_allocator_does_not_divide_is_held_no_longer() {
        let mut held = Held::default();
        apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            Some(published()),
        );
        let (_, _, held) = plan(&held, &report(7, 1, 12, 2), SECOND);
        let held = Held { slots: 3, ..held };
        assert!(held.lapses_at.is_some() && !held.unshared);
        let after = released(&held, 8);
        assert_eq!(after.limits_revision, 8);
        assert_eq!(after.share, LimitShare::ZERO);
        // A release changes the grant without measuring outstanding peaks.
        assert_eq!(after.lapses_at, None);
        assert!(after.unshared);
        assert_eq!(after.slots, 3);
        // A grant, later, is a grant again.
        let mut granted = after;
        apply(
            &mut granted,
            &grant(8, half(), SharePending::default()),
            Some(published()),
        );
        assert!(granted.lapses_at.is_some() && !granted.unshared);
        // What it observed of the account is kept: the next claim measures
        // from here, not from the beginning.
        assert_eq!(after.asked, held.asked);
        assert_eq!(after.refused, held.refused);
        assert_eq!(after.demand, held.demand);
        assert_eq!(after.level, held.level);
        let (enforcing, _, _) = plan(&after, &report(8, 0, 0, 0), SECOND);
        assert_eq!(enforcing, LimitShare::ZERO);
    }

    /// The task has one owner. Dropping the manager, as an aborted
    /// supervisor does, closes the channel the task waits on, and the task
    /// ends rather than claiming for a runtime that is gone.
    #[tokio::test(start_paused = true)]
    async fn dropping_the_manager_stops_its_task() {
        let store = tollgate_store::MemoryStore::new(tollgate_store::GrantPolicy::default())
            .expect("the default policy is valid");
        let clock: Arc<dyn Clock> = Arc::new(tollgate_store::ManualClock::new(
            jiff::Timestamp::UNIX_EPOCH,
        ));
        let manager = ShareManager::spawn(
            store,
            Arc::new(ArcSwapSnapshotMap::default()),
            SlotRegistry::new(),
            clock,
            ShareClaimConfig {
                claim_interval: Duration::from_millis(10),
                share_ttl: Duration::from_secs(1),
                claim_timeout: Duration::from_millis(10),
            },
        );
        let mut health = manager.health();
        assert!(*health.borrow());
        assert_eq!(manager.counters().snapshot(), ShareStats::default());
        drop(manager);
        tokio::time::timeout(Duration::from_secs(5), async {
            while *health.borrow() {
                if health.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("the task ended with its owner");
        assert!(!*health.borrow());
    }

    #[test]
    fn one_request_in_an_interval_is_need_of_a_slot() {
        let (_, quiet, held) = plan(&Held::default(), &report(7, 0, 0, 0), SECOND);
        assert_eq!(quiet.concurrency, 0);
        let (_, demand, _) = plan(&held, &report(7, 0, 1, 0), SECOND);
        assert_eq!(demand.concurrency, 1);
    }

    /// A claim sent only to attest a shrink measures nothing: attesting is
    /// the same as the plan's attestation, and nothing else moves.
    #[test]
    fn an_attestation_is_the_plans_and_measures_nothing() {
        let mut held = Held::default();
        apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            Some(published()),
        );
        for report in [
            report(7, 2, 30, 1),
            report(7, 8, 30, 1),
            report(8, 8, 30, 1),
        ] {
            assert_eq!(attest(&held, &report), plan(&held, &report, SECOND).0);
        }
    }

    #[test]
    fn the_attestation_is_what_is_enforced_and_never_less_than_in_flight() {
        let mut held = Held::default();
        let (enforced, shrank) = apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            Some(published()),
        );
        assert!(!shrank);
        assert_eq!(enforced.limits_revision, 7);
        // A share that was granted is enforced whether or not it was asked
        // for.
        assert_eq!(enforced.requests, Some(half().requests));
        assert_eq!(enforced.weighted, Some(half().weighted));
        assert_eq!(enforced.concurrency, Some(5));

        let (enforcing, _, _) = plan(&held, &report(7, 2, 0, 0), SECOND);
        assert_eq!(enforcing, half());
        // Eight in flight under a ceiling of five: eight are still held.
        let (enforcing, _, _) = plan(&held, &report(7, 8, 0, 0), SECOND);
        assert_eq!(enforcing.concurrency, 8);
        assert_eq!(enforcing.requests, half().requests);
        // The limits changed here: the old share is not enforced at all.
        let (enforcing, _, _) = plan(&held, &report(8, 8, 0, 0), SECOND);
        assert_eq!(
            enforcing,
            LimitShare {
                concurrency: 8,
                ..LimitShare::ZERO
            }
        );
        assert_eq!(
            attest(&held, &report(6, 1, 0, 0)),
            LimitShare {
                concurrency: 10,
                ..half()
            }
        );
        let mut rate_only = report(8, 8, 0, 0);
        rate_only.published.concurrency = 0;
        assert_eq!(attest(&held, &rate_only), LimitShare::ZERO);
    }

    #[test]
    fn a_granted_share_is_enforced_and_a_starved_one_is_the_published_limit() {
        let all = SharePending {
            requests: true,
            weighted: true,
            concurrency: true,
        };
        let needing = |requests: u64, weighted: u64, concurrency: u64| Held {
            demand: ShareDemand {
                rates_256: None,
                requests,
                weighted,
                weighted_needed: 0,
                concurrency,
            },
            ..Held::default()
        };
        let granted = EnforcedShare {
            limits_revision: 7,
            requests: Some(half().requests),
            weighted: Some(half().weighted),
            concurrency: Some(5),
        };

        // Nothing more is coming: the share, whatever is needed.
        let mut held = needing(1_000, 10_000, 100);
        let (enforced, _) = apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            Some(published()),
        );
        assert_eq!(enforced, granted);

        // More is coming and the instance holds most of what it needs: the
        // share, while the rest arrives. Seven eighths is most.
        let mut held = needing(28, 285, 5);
        assert_eq!(
            apply(&mut held, &grant(7, half(), all), Some(published())).0,
            granted
        );

        // The rate covers demand, but a quote one unit beyond the
        // granted burst needs the pending fallback. Equality fits.
        for (pending, extra, expected) in [
            (all, 0, half().weighted),
            (all, 1, published().weighted),
            (SharePending::default(), 1, half().weighted),
        ] {
            let mut held = needing(1, 1, 1);
            held.demand.weighted_needed = half().weighted.burst() + extra;
            let enforced = apply(&mut held, &grant(7, half(), pending), Some(published())).0;
            assert_eq!(enforced.weighted, Some(expected));
        }

        // Exactly seven eighths, and more than a unit short, is most: the
        // boundary is on the side of keeping to the share.
        let mut held = needing(32, 320, 16);
        let at_the_line = LimitShare {
            requests: RateShare::of(28, 50, 150),
            weighted: RateShare::of(280, 500, 1500),
            concurrency: 14,
        };
        assert_eq!(
            apply(&mut held, &grant(7, at_the_line, all), Some(published())).0,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(at_the_line.requests),
                weighted: Some(at_the_line.weighted),
                concurrency: Some(14),
            }
        );
        // One under the line, in each dimension, is waiting.
        let mut held = needing(33, 321, 17);
        assert_eq!(
            apply(&mut held, &grant(7, at_the_line, all), Some(published())).0,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(published().requests),
                weighted: Some(published().weighted),
                concurrency: None,
            }
        );

        // One unit short is rounding, whatever fraction it is.
        let mut held = needing(26, 251, 6);
        let two_slots = LimitShare {
            concurrency: 5,
            ..half()
        };
        assert_eq!(
            apply(&mut held, &grant(7, two_slots, all), Some(published())).0,
            granted
        );
        // Holding nothing while more is coming is always waiting.
        let mut held = needing(1, 1, 1);
        assert_eq!(
            apply(
                &mut held,
                &grant(7, LimitShare::ZERO, all),
                Some(published())
            )
            .0,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(published().requests),
                weighted: Some(published().weighted),
                concurrency: None,
            }
        );

        // More is coming and it holds less than that: the whole published
        // limit, through the share's bucket for the rates and with no share
        // for the ceiling.
        let mut held = needing(29, 286, 7);
        assert_eq!(
            apply(&mut held, &grant(7, half(), all), Some(published())).0,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(published().requests),
                weighted: Some(published().weighted),
                concurrency: None,
            }
        );

        // Each dimension on its own.
        for pending in [
            SharePending {
                requests: true,
                ..SharePending::default()
            },
            SharePending {
                weighted: true,
                ..SharePending::default()
            },
            SharePending {
                concurrency: true,
                ..SharePending::default()
            },
        ] {
            let mut held = needing(1_000, 10_000, 100);
            let (enforced, _) = apply(&mut held, &grant(7, half(), pending), Some(published()));
            assert_eq!(
                enforced.requests == Some(published().requests),
                pending.requests
            );
            assert_eq!(
                enforced.weighted == Some(published().weighted),
                pending.weighted
            );
            assert_eq!(enforced.concurrency.is_none(), pending.concurrency);
        }
    }

    #[test]
    fn no_share_is_enforced_only_on_an_instance_that_asked_for_some() {
        // It asked, and the limit is in use elsewhere: it enforces nothing.
        let (_, _, mut asked) = plan(&Held::default(), &report(7, 1, 4, 0), SECOND);
        let (enforced, _) = apply(
            &mut asked,
            &grant(7, LimitShare::ZERO, SharePending::default()),
            Some(published()),
        );
        assert_eq!(enforced.requests, Some(RateShare::ZERO));
        assert_eq!(enforced.weighted, Some(RateShare::ZERO));
        assert_eq!(enforced.concurrency, Some(0));

        // It asked for nothing: the first request is served against the
        // published limit, not refused.
        let (_, _, mut idle) = plan(&Held::default(), &report(7, 0, 0, 0), SECOND);
        let (enforced, _) = apply(
            &mut idle,
            &grant(7, LimitShare::ZERO, SharePending::default()),
            Some(published()),
        );
        // Through the share's own bucket, as a share of everything, so that
        // what it serves now is not served again when a share arrives.
        assert_eq!(
            enforced,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(published().requests),
                weighted: Some(published().weighted),
                concurrency: None,
            }
        );

        // A dimension the account does not limit has nothing to enforce.
        let unlimited = LimitShare {
            weighted: RateShare::ZERO,
            ..published()
        };
        let (enforced, _) = apply(
            &mut idle,
            &grant(7, LimitShare::ZERO, SharePending::default()),
            Some(unlimited),
        );
        assert_eq!(enforced.weighted, None);
    }

    #[test]
    fn a_grant_cut_from_other_limits_never_enforces_the_limit_installed_here() {
        let all = SharePending {
            requests: true,
            weighted: true,
            concurrency: true,
        };
        // The allocator answers for revision 8 while revision 7 is installed
        // here: waiting, with nothing. The published limit read from 7 must
        // not be stamped 8, or it would be enforced when 8 is installed.
        let (_, _, mut held) = plan(&Held::default(), &report(7, 1, 4, 0), SECOND);
        let (enforced, _) = apply(&mut held, &grant(8, LimitShare::ZERO, all), None);
        assert_eq!(enforced, unshared(8));
        // The same answer for the revision installed is the published limit.
        let (_, _, mut held) = plan(&Held::default(), &report(7, 1, 4, 0), SECOND);
        let (enforced, _) = apply(
            &mut held,
            &grant(7, LimitShare::ZERO, all),
            Some(published()),
        );
        assert_eq!(enforced.requests, Some(published().requests));
        // A share cut from the newer limits is its own, and is enforced.
        let (enforced, _) = apply(&mut held, &grant(8, half(), SharePending::default()), None);
        assert_eq!(enforced.requests, Some(half().requests));
    }

    #[test]
    fn the_published_limit_stands_in_only_for_its_own_revision() {
        let report = report(7, 0, 0, 0);
        assert_eq!(
            published_for(&report, &grant(7, half(), SharePending::default())),
            Some(report.published)
        );
        assert_eq!(
            published_for(&report, &grant(8, half(), SharePending::default())),
            None
        );
    }

    #[test]
    fn a_grant_is_renewed_sooner_only_when_it_would_lapse_first() {
        // Two intervals of life are enough: the claim after next renews it.
        assert_eq!(renewal(2 * SECOND, SECOND), None);
        assert_eq!(renewal(3 * SECOND, SECOND), None);
        // Any less, and it is claimed for at half of what is left.
        assert_eq!(
            renewal(2 * SECOND - Duration::from_nanos(1), SECOND),
            Some(SECOND - Duration::from_nanos(1))
        );
        assert_eq!(renewal(SECOND, SECOND), Some(SECOND / 2));
        assert_eq!(renewal(Duration::ZERO, SECOND), Some(Duration::ZERO));
    }

    #[test]
    fn a_state_is_announced_when_it_begins_and_not_while_it_lasts() {
        assert!(began(1, 0));
        assert!(began(7, 0));
        assert!(!began(0, 0));
        assert!(!began(1, 1));
        assert!(!began(3, 2));
        assert!(!began(0, 2));
    }

    #[test]
    fn a_tally_that_started_again_is_read_from_its_beginning() {
        assert_eq!(since(12, 4), 8);
        assert_eq!(since(4, 4), 0);
        // Lower than it was read: the state that kept it was replaced.
        assert_eq!(since(3, 4), 3);
        let held = Held {
            refused: ShareTally {
                requests: 1000,
                weighted: 1000,
                concurrency: 1000,
            },
            ..Held::default()
        };
        assert_eq!(
            refused_since(&held, &report(7, 0, 0, 2)),
            report(7, 0, 0, 2).refused
        );
    }

    #[test]
    fn a_smaller_answer_within_one_revision_is_a_shrink() {
        let mut held = Held::default();
        apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            Some(published()),
        );
        for smaller in [
            LimitShare {
                requests: RateShare::from_ticks(
                    half().requests.ticks() - 1,
                    half().requests.burst(),
                ),
                ..half()
            },
            LimitShare {
                weighted: RateShare::from_ticks(
                    half().weighted.ticks(),
                    half().weighted.burst() - 1,
                ),
                ..half()
            },
            LimitShare {
                requests: RateShare::of(10, 50, 150),
                ..half()
            },
            LimitShare {
                weighted: RateShare::of(100, 500, 1500),
                ..half()
            },
            LimitShare {
                concurrency: 4,
                ..half()
            },
        ] {
            let mut held = held;
            let (_, shrank) = apply(
                &mut held,
                &grant(7, smaller, SharePending::default()),
                Some(published()),
            );
            assert!(shrank, "{smaller:?}");
            assert_eq!(held.share, smaller);
        }
        // The same share, or one cut from other limits, is not.
        let mut same = held;
        assert!(
            !apply(
                &mut same,
                &grant(7, half(), SharePending::default()),
                Some(published())
            )
            .1
        );
        let mut other = held;
        let (_, shrank) = apply(
            &mut other,
            &grant(8, LimitShare::ZERO, SharePending::default()),
            Some(published()),
        );
        assert!(!shrank);
        assert_eq!(other.limits_revision, 8);
    }

    // --- The rule in a closed loop ----------------------------------------
    //
    // A model fleet: each instance runs the real `plan`, `attest` and
    // `apply`, the real `settle_claim` divides the limit between them, and a
    // traffic model stands in for admission. One round is one claim interval
    // of one second. A share is a token bucket: it refills by its rate each
    // round, holds at most its capacity, and keeps what was spent when it is
    // resized, as the real one does. Only the request-count bucket is
    // modelled; the other dimensions take the same code.

    mod fleet {
        use std::num::NonZeroU32;

        use proptest::prelude::*;
        use tollgate_core::{AccountLimits, LimitScope, RateShare, ResolvedLimits};
        use tollgate_store::{HeldShare, settle_claim};

        use super::super::*;

        pub(super) const LIMIT: u64 = 1_000;

        fn limits(limit: u64, burst: u64) -> AccountLimits {
            let limit = NonZeroU32::new(limit as u32).expect("positive");
            ResolvedLimits::new(1)
                .with_request_rate(limit, NonZeroU32::new(burst as u32).unwrap())
                .with_limit_scope(LimitScope::Fleet)
                .account_limits()
        }

        fn published(limit: u64, burst: u64) -> LimitShare {
            LimitShare {
                requests: RateShare::of(limit, limit, burst),
                ..LimitShare::ZERO
            }
        }

        #[derive(Default)]
        struct Instance {
            held: Held,
            record: Option<HeldShare>,
            enforced: Option<EnforcedShare>,
            /// The share the bucket below was last sized to, and what has
            /// been spent from it and not yet refilled.
            bucket: Option<RateShare>,
            spent: u64,
            /// Told more of the limit is coming, and serving against all of
            /// it meanwhile.
            waiting: bool,
            /// Claim intervals that passed with no claim answered.
            missed: u32,
            asked: u64,
            refused: u64,
        }

        impl Instance {
            /// Offer `offered` requests for one round; returns what was
            /// admitted, and whether a share refused the rest.
            fn offer(&mut self, offered: u64, limit: u64) -> (u64, bool) {
                let share = self.enforced.and_then(|enforced| enforced.requests);
                self.asked += offered;
                let Some(share) = share else {
                    // No share: the published limit's own bucket, which the
                    // model does not carry between rounds.
                    self.bucket = None;
                    self.spent = 0;
                    return (offered.min(limit), false);
                };
                if self.bucket != Some(share) {
                    // Resized: what was held is still held, up to the new
                    // capacity, and nothing is handed out for growing. A
                    // share applied where there was none starts full.
                    let held = self.bucket.map_or(share.burst() * LEVEL_ONE, |before| {
                        before.burst() * LEVEL_ONE - self.spent
                    });
                    self.spent = (share.burst() * LEVEL_ONE).saturating_sub(held);
                    self.bucket = Some(share);
                }
                // A round's traffic arrives across the round, so it draws on
                // what the bucket held and on what refills meanwhile.
                let available =
                    (share.burst() * LEVEL_ONE - self.spent + share.ticks()) / LEVEL_ONE;
                let admitted = offered.min(available);
                self.spent = (self.spent + admitted * LEVEL_ONE).saturating_sub(share.ticks());
                self.refused += offered - admitted;
                (admitted, true)
            }
        }

        /// What one round did, fleet-wide.
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub(super) struct Round {
            pub offered: u64,
            pub admitted: u64,
            /// Requests refused by a share.
            pub refused: u64,
            /// Instances serving against the whole published limit: waiting
            /// for share, or holding none.
            pub unbounded: u64,
            /// Instances whose enforced share changed this round.
            pub moved: u64,
            /// The most the fleet's shares could have admitted this round:
            /// what each held and what refilled, and the whole limit for an
            /// instance serving against it.
            pub allowed: u64,
        }

        pub(super) struct Fleet {
            instances: Vec<Instance>,
            limit: u64,
            burst: u64,
            interval: Duration,
        }

        impl Fleet {
            pub(super) fn new(size: usize) -> Self {
                Fleet {
                    limit: LIMIT,
                    burst: LIMIT,
                    interval: Duration::from_secs(1),
                    instances: (0..size).map(|_| Instance::default()).collect(),
                }
            }

            fn claim(&mut self, index: usize, attesting: bool) -> bool {
                let instance = &self.instances[index];
                let report = ShareReport {
                    limits_revision: 1,
                    published: published(self.limit, self.burst),
                    in_flight: 0,
                    heaviest_quote: 0,
                    asked: ShareTally {
                        requests: instance.asked,
                        ..ShareTally::default()
                    },
                    refused: ShareTally {
                        requests: instance.refused,
                        ..ShareTally::default()
                    },
                };
                let (enforcing, demand, mut next) = if attesting {
                    (
                        attest(&instance.held, &report),
                        instance.held.demand,
                        instance.held,
                    )
                } else {
                    // Over the time since the last claim that was answered.
                    plan(
                        &instance.held,
                        &report,
                        self.interval * (instance.missed + 1),
                    )
                };
                let others: Vec<HeldShare> = self
                    .instances
                    .iter()
                    .enumerate()
                    .filter(|(other, _)| *other != index)
                    .filter_map(|(_, instance)| instance.record)
                    .collect();
                let settled = settle_claim(
                    limits(self.limit, self.burst),
                    1,
                    HolderId(index as u128 + 1),
                    self.instances[index].record.as_ref(),
                    &others,
                    &ShareClaim {
                        account: AccountId(1),
                        sequence: 0,
                        enforcing,
                        demand,
                    },
                );
                let grant = ShareGrant {
                    limits_revision: 1,
                    share: settled.share,
                    pending: settled.pending,
                    expires_at: jiff::Timestamp::UNIX_EPOCH,
                };
                let (enforced, shrank) =
                    apply(&mut next, &grant, Some(published(self.limit, self.burst)));
                let instance = &mut self.instances[index];
                instance.record = Some(settled.held);
                instance.held = next;
                instance.enforced = Some(enforced);
                instance.waiting = settled.pending.requests
                    && enforced.requests == Some(published(self.limit, self.burst).requests);
                instance.missed = 0;
                shrank
            }

            /// One claim interval: every instance is offered its traffic,
            /// then claims, attesting a shrink at once as the task does.
            pub(super) fn round(&mut self, offered: &[u64]) -> Round {
                self.step(offered, true)
            }

            /// A round in which the allocator cannot be reached: traffic is
            /// served by whatever each instance last applied, and no claim
            /// is answered.
            pub(super) fn stranded(&mut self, offered: &[u64]) -> Round {
                self.step(offered, false)
            }

            /// What instance `index` enforces of the request-count bucket.
            pub(super) fn share(&self, index: usize) -> Option<RateShare> {
                self.instances[index]
                    .enforced
                    .and_then(|enforced| enforced.requests)
            }

            fn step(&mut self, offered: &[u64], reachable: bool) -> Round {
                let mut round = Round::default();
                for (instance, &offered) in self.instances.iter_mut().zip(offered) {
                    let unbounded = instance.waiting
                        || (offered > 0
                            && instance
                                .enforced
                                .is_none_or(|enforced| enforced.requests.is_none()));
                    round.allowed += match instance.enforced.and_then(|e| e.requests) {
                        Some(share) => share.burst() + share.rate(),
                        None => self.limit * u64::from(offered > 0),
                    };
                    let (admitted, by_share) = instance.offer(offered, self.limit);
                    round.unbounded += u64::from(unbounded);
                    round.offered += offered;
                    round.admitted += admitted;
                    if by_share {
                        round.refused += offered - admitted;
                    }
                }
                for index in 0..self.instances.len() {
                    if !reachable {
                        self.instances[index].missed += 1;
                        continue;
                    }
                    let before = self.instances[index].enforced;
                    if self.claim(index, false) {
                        self.claim(index, true);
                    }
                    round.moved += u64::from(self.instances[index].enforced != before);
                }
                round
            }
        }

        /// Counts per period, including a quiet interval between offers.
        /// Check rates against the rational offers, without using a rounded
        /// grant or drawing on a full burst to disguise missing refill.
        #[test]
        fn fractional_fleet_rates_cover_skew_and_the_overload_floor() {
            for (rate, burst, period, counts) in [
                (5, 10, 3, vec![1, 13]),
                (5, 10, 2, vec![1, 1, 1, 1, 5]),
                (5, 10, 2, vec![1, 1, 1, 1, 8]),
                (50, 150, 4, vec![1, 1, 1, 1, 1, 1, 1, 180]),
                (5, 10, 4, vec![1, 1, 1, 1, 14]),
                (5, 10, 2, vec![1; 10]),
            ] {
                for interval in [period, 1] {
                    let mut fleet = Fleet::new(counts.len());
                    fleet.limit = rate;
                    fleet.burst = burst;
                    fleet.interval = Duration::from_secs(interval);
                    let offered = counts.iter().sum::<u64>();
                    for round in 0..160 {
                        for (i, &count) in counts.iter().enumerate() {
                            fleet.instances[i].asked = (round + 1) * count * interval / period;
                            if fleet.claim(i, false) {
                                fleet.claim(i, true);
                            }
                        }
                        if round < 100 {
                            continue;
                        }
                        let mut served = 0;
                        let mut allocated = 0;
                        let mut capacity = 0;
                        for (i, &count) in counts.iter().enumerate() {
                            let share = fleet.share(i).unwrap();
                            assert!(
                                !fleet.instances[i].waiting,
                                "{counts:?} interval {interval}, holder {i} at {round}"
                            );
                            assert!(share.burst() > 0);
                            allocated += share.ticks();
                            capacity += share.burst();
                            served += (share.ticks() * period).min(count * LEVEL_ONE);
                        }
                        assert!(allocated <= rate * LEVEL_ONE && capacity <= burst);
                        let floor = if offered * 16 <= rate * period * 15 {
                            offered * LEVEL_ONE
                        } else {
                            rate * period * LEVEL_ONE * 7 / 8
                        };
                        assert!(
                            served >= floor,
                            "{counts:?} every {period}s, interval {interval}, round {round}: {served} < {floor}"
                        );
                    }
                }
            }
        }

        /// Drive the production planner and allocator with actual counts
        /// per subsecond interval. Inspect the granted rates directly, as
        /// the one-second token simulation would overstate refill here.
        #[test]
        fn subsecond_claims_leave_the_busy_holder_its_steady_rate() {
            for periods in [2u64, 4] {
                let mut fleet = Fleet::new(6);
                fleet.limit = 16;
                fleet.burst = 16;
                fleet.interval = Duration::from_millis(1000 / periods);
                for tick in 0..200 {
                    for (index, instance) in fleet.instances.iter_mut().enumerate() {
                        let load = if index == 5 { 10 } else { 1 };
                        let phase = tick + index as u64;
                        instance.asked += ((phase + 1) * load / periods) - (phase * load / periods);
                    }
                    for index in 0..6 {
                        if fleet.claim(index, false) {
                            fleet.claim(index, true);
                        }
                    }
                    if tick >= 80 {
                        for index in 0..6 {
                            let rate = fleet.share(index).unwrap().ticks();
                            assert!(
                                rate >= if index == 5 { 10 } else { 1 } * LEVEL_ONE,
                                "tick {tick}, holder {index}, rate {rate}"
                            );
                            assert!(!fleet.instances[index].waiting);
                        }
                    }
                }
            }
        }

        #[test]
        fn small_holders_do_not_displace_steady_demand() {
            for limit in 16..=32 {
                let mut fleet = Fleet::new(6);
                fleet.limit = limit;
                fleet.burst = limit;
                let offered = [1, 1, 1, 1, 1, limit - limit.div_ceil(16) - 5];
                for _ in 0..16 {
                    fleet.round(&offered);
                }
                for _ in 0..16 {
                    let round = fleet.round(&offered);
                    assert_eq!(round.unbounded, 0);
                    assert_eq!(round.admitted, round.offered);
                    for (index, load) in offered.iter().enumerate() {
                        assert!(fleet.share(index).unwrap().ticks() >= *load * LEVEL_ONE);
                    }
                }
            }
        }

        /// Traffic that holds a level: each instance is offered its `base`
        /// give or take `noise` percent, round after round.
        fn noisy(base: &[u64], noise: u64, salt: u64, round: u64) -> Vec<u64> {
            base.iter()
                .enumerate()
                .map(|(index, &base)| {
                    // A fixed, well-mixed sequence: the property is about
                    // every such sequence, and a failure names its inputs.
                    let mut x =
                        salt ^ (round << 20) ^ ((index as u64) << 40) ^ 0x9e37_79b9_7f4a_7c15;
                    x ^= x >> 33;
                    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
                    x ^= x >> 33;
                    let swing = base * noise / 100;
                    base - swing + x % (2 * swing + 1)
                })
                .collect()
        }

        /// Up to a dozen instances, so a limit of a thousand is divided
        /// into parts from the whole of it down to a few tens.
        fn loads(most: u64) -> impl Strategy<Value = Vec<u64>> {
            proptest::collection::vec(0..=most, 1..=12)
        }

        const WARM: u64 = 100;
        const WINDOW: u64 = 300;

        proptest! {
            // Each case replays hundreds of rounds of a fleet of up to
            // twelve. The mutation profile gives these tests their own time
            // limit for that (`.config/nextest.toml`); a longer campaign is
            // `PROPTEST_CASES=20000`.
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The limit is the least a fleet serves. Traffic that holds
            /// its level and adds up to the limit less the margin instances
            /// report over what they use is, once the shares have settled,
            /// served: all of it, but for the few intervals in which an
            /// instance finds its share has become too small and says so.
            #[test]
            fn steady_traffic_under_the_limit_is_never_refused(
                base in loads(LIMIT),
                salt in any::<u64>(),
                noise in 0u64..=20,
            ) {
                // Under the limit with room for the noise, and for the
                // sixteenth an instance reports over what it uses: loads
                // that add up to more are scaled down to fit.
                let budget = LIMIT * 16 / 17 * 100 / (100 + noise) - 10;
                let total: u64 = base.iter().sum();
                let base: Vec<u64> = base
                    .iter()
                    .map(|load| load * budget / total.max(budget))
                    .collect();
                let mut fleet = Fleet::new(base.len());
                for round in 0..WARM {
                    fleet.round(&noisy(&base, noise, salt, round));
                }
                // A refusal is how an instance learns that its share has
                // become too small, so a late rise within the noise costs
                // one: the interval it happens in, and no more. Steady
                // traffic allows few of them, and they refuse next to
                // nothing.
                let (mut offered, mut refused, mut rounds) = (0, 0, 0);
                for round in WARM..WARM + WINDOW {
                    let outcome = fleet.round(&noisy(&base, noise, salt, round));
                    offered += outcome.offered;
                    refused += outcome.refused;
                    rounds += u64::from(outcome.refused > 0);
                }
                prop_assert!(
                    rounds <= 2 * base.len() as u64,
                    "refused in {} of {} rounds", rounds, WINDOW
                );
                prop_assert!(
                    refused * 500 <= offered,
                    "{} refused of {} offered", refused, offered
                );
            }

            /// Traffic past the limit is served the limit. Once settled, and
            /// over any long run, the fleet admits no more than the limit
            /// refills plus one burst, and no less than the limit less the
            /// margin its instances hold over what they use: an eighth.
            #[test]
            fn steady_traffic_past_the_limit_is_served_the_limit(
                base in loads(4 * LIMIT),
                salt in any::<u64>(),
                noise in 0u64..=20,
            ) {
                // Past the limit even at the bottom of the noise: loads that
                // add up to less have the difference put on the first.
                let floor = LIMIT * 100 / (100 - noise) + 1;
                let total: u64 = base.iter().sum();
                let mut base = base;
                base[0] += floor.saturating_sub(total);
                let mut fleet = Fleet::new(base.len());
                for round in 0..WARM {
                    fleet.round(&noisy(&base, noise, salt, round));
                }
                let (mut admitted, mut unbounded) = (0, 0);
                for round in WARM..WARM + WINDOW {
                    let outcome = fleet.round(&noisy(&base, noise, salt, round));
                    admitted += outcome.admitted;
                    unbounded += outcome.unbounded;
                }
                prop_assert!(
                    admitted >= WINDOW * LIMIT * 7 / 8,
                    "{} admitted in {} rounds", admitted, WINDOW
                );
                // A late raise leaves the instances it takes from waiting for
                // a round or two; steady traffic allows few of them.
                prop_assert!(
                    unbounded <= 4 * base.len() as u64,
                    "instances waited {} times in {} rounds", unbounded, WINDOW
                );
                // No more than the limit refills plus a burst, and the limit
                // once more for each round an instance spent waiting.
                prop_assert!(
                    admitted <= WINDOW * LIMIT + LIMIT + unbounded * LIMIT,
                    "{} admitted in {} rounds", admitted, WINDOW
                );
            }

            /// Steady traffic leaves share where it is. Whatever the loads
            /// and whatever the noise within a fifth, once the shares have
            /// settled an instance is all but never left waiting; what
            /// remains is the occasional small adjustment of a report within
            /// its band, which an instance makes while it goes on enforcing
            /// its share. A rule that followed each interval's count would
            /// adjust every instance every round.
            #[test]
            fn steady_traffic_moves_no_share(
                base in loads(4 * LIMIT),
                salt in any::<u64>(),
                noise in 0u64..=20,
            ) {
                let mut fleet = Fleet::new(base.len());
                for round in 0..WARM {
                    fleet.round(&noisy(&base, noise, salt, round));
                }
                let (mut moved, mut waited) = (0, 0);
                for round in WARM..WARM + WINDOW {
                    let outcome = fleet.round(&noisy(&base, noise, salt, round));
                    moved += outcome.moved;
                    waited += outcome.unbounded;
                }
                // An instance taking a request or two a second can find
                // itself more than a unit short of a need of three, which is
                // waiting by the rule though it is offered almost nothing.
                prop_assert!(
                    waited <= 4 * base.len() as u64,
                    "instances waited {} times in {} rounds", waited, WINDOW
                );
                // A tenth as often as every round, at the very most: the
                // worst is an instance taking one or two requests a second,
                // whose need is a whole number that noise can move.
                prop_assert!(
                    moved <= WINDOW * base.len() as u64 / 10,
                    "shares were adjusted {} times in {} rounds", moved, WINDOW
                );
            }

            /// Share follows traffic. When all of it moves to one instance,
            /// that instance is served what the limit allows from the first
            /// round, while the share is on its way, and within a few rounds
            /// holds the whole limit as its own and nothing moves again.
            #[test]
            fn traffic_that_moves_takes_the_limit_with_it(
                base in loads(2 * LIMIT),
                to in 0usize..5,
                load in 1u64..=4 * LIMIT,
            ) {
                let size = base.len().max(2);
                let mut base = base;
                base.resize(size, 0);
                let to = to % size;
                let mut fleet = Fleet::new(size);
                for _ in 0..WARM {
                    fleet.round(&base);
                }
                let mut moved = vec![0; size];
                moved[to] = load;
                let mut admitted = 0;
                for _ in 0..40 {
                    admitted += fleet.round(&moved).admitted;
                }
                prop_assert!(
                    admitted >= 40 * load.min(LIMIT) * 7 / 8,
                    "{} admitted of {} offered a round", admitted, load
                );
                let mut settled = Round::default();
                for _ in 0..20 {
                    settled = fleet.round(&moved);
                    prop_assert_eq!(settled.moved, 0, "{:?}", settled);
                }
                // All it can be served: the limit, and while a load just past
                // it is still drawing the burst down, what the burst adds.
                prop_assert!(
                    settled.admitted >= load.min(LIMIT) && settled.admitted <= load,
                    "{:?}", settled
                );
            }

            /// The worst case for serving too little, stated and bounded.
            /// While the allocator cannot be reached nothing moves: every
            /// instance goes on serving exactly the share it last applied,
            /// wherever the traffic goes. An instance holding a share serves
            /// at least that share of what it is offered, and never more
            /// than the share allows; one that traffic had not reached
            /// serves against the whole limit. When the allocator returns,
            /// the traffic is served what the limit allows again within a
            /// few rounds.
            #[test]
            fn an_outage_holds_every_share_where_it_was_and_ends(
                before in loads(2 * LIMIT),
                during in loads(2 * LIMIT),
                rounds in 1u64..60,
            ) {
                let size = before.len().max(during.len());
                let (mut before, mut during) = (before, during);
                before.resize(size, 0);
                during.resize(size, 0);
                let mut fleet = Fleet::new(size);
                for _ in 0..WARM {
                    fleet.round(&before);
                }
                let held: Vec<_> = (0..size).map(|index| fleet.share(index)).collect();

                let mut admitted = 0u64;
                for _ in 0..rounds {
                    let outcome = fleet.stranded(&during);
                    prop_assert_eq!(outcome.moved, 0);
                    prop_assert!(outcome.admitted <= outcome.allowed, "{:?}", outcome);
                    for (index, held) in held.iter().enumerate() {
                        prop_assert_eq!(fleet.share(index), *held);
                    }
                    admitted += outcome.admitted;
                }
                // Served at least what the held shares refill, of what was
                // offered, over the whole outage.
                let floor: u64 = (0..size)
                    .map(|index| match held[index] {
                        Some(share) => (rounds * during[index]).min(rounds * share.ticks() / LEVEL_ONE),
                        None => rounds * during[index].min(LIMIT),
                    })
                    .sum();
                prop_assert!(
                    admitted >= floor,
                    "{} admitted in {} rounds against a floor of {}",
                    admitted, rounds, floor
                );

                // The allocator returns.
                let total: u64 = during.iter().sum();
                for _ in 0..40 {
                    fleet.round(&during);
                }
                let mut restored = 0;
                for _ in 0..40 {
                    restored += fleet.round(&during).admitted;
                }
                prop_assert!(
                    restored >= 40 * total.min(LIMIT) * 7 / 8,
                    "{} admitted in 40 rounds of {} offered", restored, total
                );
            }

            /// Traffic that goes quiet and comes back. Each instance is
            /// offered its load for a while and nothing for a while, on its
            /// own cycle; some gaps are long enough for the account to be
            /// taken as quiet there and some are not. However the cycles
            /// fall, the fleet never admits more in a round than its shares
            /// allow, counting the whole limit for an instance the traffic
            /// has just returned to.
            #[test]
            fn traffic_that_comes_and_goes_stays_bounded(
                cycles in proptest::collection::vec((0..=4 * LIMIT, 1u64..12, 0u64..12), 1..=8),
            ) {
                let mut fleet = Fleet::new(cycles.len());
                for round in 0..600 {
                    let offered: Vec<u64> = cycles
                        .iter()
                        .map(|&(load, on, off)| if round % (on + off) < on { load } else { 0 })
                        .collect();
                    let outcome = fleet.round(&offered);
                    prop_assert!(
                        outcome.admitted <= outcome.allowed,
                        "round {}: {:?}", round, outcome
                    );
                }
            }

            /// Traffic with pauses in it is served. Each instance is busy at
            /// least twice as long as it pauses, and the loads fit the limit
            /// together; then nearly all of it is served, pauses and all.
            ///
            /// The condition is the bound. A share's capacity is divided with
            /// its rate, and its rate follows the average, so an instance
            /// that is idle most of the time and then offered a burst holds
            /// only its part of the account's burst when the burst comes.
            #[test]
            fn traffic_with_short_pauses_is_served(
                cycles in proptest::collection::vec((0..=LIMIT, 1u64..12, 0u64..6), 1..=8),
            ) {
                let budget = LIMIT * 16 / 17 - 10;
                let total: u64 = cycles.iter().map(|cycle| cycle.0).sum();
                let cycles: Vec<(u64, u64, u64)> = cycles
                    .iter()
                    .map(|&(load, on, off)| {
                        (load * budget / total.max(budget), on.max(2 * off), off)
                    })
                    .collect();
                let mut fleet = Fleet::new(cycles.len());
                let (mut offered, mut refused) = (0u64, 0u64);
                for round in 0..600 {
                    let now: Vec<u64> = cycles
                        .iter()
                        .map(|&(load, on, off)| if round % (on + off) < on { load } else { 0 })
                        .collect();
                    let outcome = fleet.round(&now);
                    if round >= WARM {
                        offered += outcome.offered;
                        refused += outcome.refused;
                    }
                }
                prop_assert!(
                    refused * 20 <= offered,
                    "{} refused of {} offered", refused, offered
                );
            }
        }
    }
}

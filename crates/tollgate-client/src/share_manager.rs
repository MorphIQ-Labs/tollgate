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
//! An allocator that cannot be reached changes nothing: the instance keeps
//! enforcing what it last applied, and says so in [`ShareStats`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::SignedDuration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use tollgate_admission::{
    AccountAdmissionState, ArcSwapSnapshotMap, EnforcedShare, MapEntry, ShareReport, ShareTally,
    SnapshotMap,
};
use tollgate_core::{AccountId, HolderId, LimitShare, Locality};
use tollgate_store::{
    Clock, MAX_SHARE_CLAIMS, ShareAllocator, ShareAnswer, ShareClaim, ShareDemand, ShareGrant,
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
    /// under the published limit after traffic moves to it. One batch is one
    /// request to the allocator, whatever the number of accounts.
    pub claim_interval: Duration,
    /// How long a granted share stands without being claimed again. It is
    /// how long the rest of the fleet waits for the share of an instance that
    /// died, so keep it a small multiple of `claim_interval`; it must be at
    /// least twice it, or one late batch lapses every share.
    pub share_ttl: Duration,
    /// How long one batch may take before it counts as failed.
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
    /// Claim batches the allocator answered.
    pub claims: u64,
    /// Claim batches that failed or timed out. The instance kept enforcing
    /// what it last applied.
    pub claim_failures: u64,
    /// Consecutive failed batches up to now; zero when the last succeeded.
    /// Above zero, the shares this instance enforces are not being renewed
    /// and the allocator will hand them to others once they lapse.
    pub consecutive_claim_failures: u64,
    /// Fleet-scoped accounts claimed for in the last batch.
    pub accounts: u64,
    /// Of those, accounts in which this instance enforces the published
    /// limit in some dimension while share is on its way.
    pub accounts_pending: u64,
    /// Of those, accounts in which this instance enforces a share of nothing
    /// in some dimension it asked for: the limit is in use elsewhere.
    pub accounts_without_share: u64,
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
    /// The demand last sent.
    demand: ShareDemand,
    /// The running level of what each interval measured, in 256ths.
    level: ShareTally,
}

/// Fixed point for [`Held::level`].
const LEVEL_ONE: u64 = 256;

/// The running level after an interval that measured `measured`.
///
/// One interval's count is a noisy reading of the traffic: at a short claim
/// interval a steady ten requests a second arrives as eight, then thirteen.
/// The level is an average with a memory of about eight intervals. Traffic
/// reaching an instance that had none is not averaged in from nothing: the
/// first reading is the level.
fn track(level: u64, measured: u64) -> u64 {
    let reading = measured.saturating_mul(LEVEL_ONE);
    if level == 0 {
        reading
    } else {
        // At least one 256th leaves each interval, so a level that stops
        // being fed reaches zero.
        level - (level / 8).max(1) + reading / 8
    }
}

/// A level as demand: the power of two at or above it, so two instances
/// under about the same load report the same figure and are divided an equal
/// part, rather than parts that follow each interval's count.
fn demand_of(level: u64) -> u64 {
    match level.saturating_add(LEVEL_ONE / 2) / LEVEL_ONE {
        0 => 0,
        units => units.checked_next_power_of_two().unwrap_or(u64::MAX),
    }
}

/// The demand to report, given this interval's figure, what was reported
/// last, and whether the instance's share refused anything in the interval.
///
/// Share moves whenever reported demand does, and every move leaves the
/// instance that gains waiting on the one that gives, serving against the
/// published limit meanwhile. So a report changes only for a reason:
///
/// - an instance reporting nothing reports its traffic when it has some;
/// - an instance whose share refused work reports more when it is offered
///   more, and otherwise stands: a share that refuses nothing is enough;
/// - an instance offered a quarter of what it reported or less reports half,
///   which is how a quiet account gives its share up over a few intervals.
fn steady(offered: u64, last: u64, refused: bool) -> u64 {
    if last == 0 {
        offered
    } else if offered <= last / 4 {
        last / 2
    } else if refused {
        offered.max(last)
    } else {
        last
    }
}

/// What the account's share refused since the last claim was planned.
fn refused_since(held: &Held, report: &ShareReport) -> ShareTally {
    ShareTally {
        requests: report
            .refused
            .requests
            .saturating_sub(held.refused.requests),
        weighted: report
            .refused
            .weighted
            .saturating_sub(held.refused.weighted),
        concurrency: report
            .refused
            .concurrency
            .saturating_sub(held.refused.concurrency),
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
fn released(next: &Held) -> Held {
    Held {
        share: LimitShare::ZERO,
        ..*next
    }
}

/// The claim for one account, and the record it will be answered against.
fn plan(held: &Held, report: &ShareReport) -> (LimitShare, ShareDemand, Held) {
    let since = |now: u64, before: u64| now.saturating_sub(before);
    let refused = refused_since(held, report);
    let level = ShareTally {
        requests: track(
            held.level.requests,
            since(report.asked.requests, held.asked.requests),
        ),
        weighted: track(
            held.level.weighted,
            since(report.asked.weighted, held.asked.weighted),
        ),
        // What is in flight is wanted now and what was refused was wanted
        // too; one request in the interval is demand for a slot even if it
        // has already finished.
        concurrency: track(
            held.level.concurrency,
            u64::from(report.in_flight)
                .saturating_add(refused.concurrency)
                .max(u64::from(report.asked.concurrency > held.asked.concurrency)),
        ),
    };
    let demand = ShareDemand {
        requests: steady(
            demand_of(level.requests),
            held.demand.requests,
            refused.requests > 0,
        ),
        weighted: steady(
            demand_of(level.weighted),
            held.demand.weighted,
            refused.weighted > 0,
        ),
        weighted_needed: report.heaviest_quote,
        concurrency: steady(
            demand_of(level.concurrency),
            held.demand.concurrency,
            refused.concurrency > 0,
        ),
    };
    // The attestation. A share cut from limits no longer installed is not
    // enforced at all. Otherwise it is what was last applied, and a ceiling
    // lowered below what is in flight is not given up until that drains.
    let enforcing = if held.limits_revision == report.limits_revision {
        LimitShare {
            concurrency: held.share.concurrency.max(report.in_flight),
            ..held.share
        }
    } else {
        LimitShare::ZERO
    };
    let next = Held {
        asked: report.asked,
        refused: report.refused,
        demand,
        level,
        ..*held
    };
    (enforcing, demand, next)
}

/// What admission is told to enforce for one answer, and whether the
/// instance was told to give some of its share up.
///
/// While more of a rate bucket is coming the instance enforces the whole
/// published limit, as a share of everything: through the share's own bucket,
/// so what it has spent stays spent when the answer changes and a share that
/// moves back and forth admits nothing twice.
fn apply(held: &mut Held, grant: &ShareGrant, published: LimitShare) -> (EnforcedShare, bool) {
    let same = held.limits_revision == grant.limits_revision;
    let shrank = same
        && (grant.share.requests.rate() < held.share.requests.rate()
            || grant.share.weighted.rate() < held.share.weighted.rate()
            || grant.share.concurrency < held.share.concurrency);
    held.limits_revision = grant.limits_revision;
    held.share = grant.share;
    let demand = held.demand;
    let rate = |pending: bool, share: tollgate_core::RateShare, whole, wanted: u64| {
        if pending {
            Some(whole)
        } else {
            (!share.is_zero() || wanted > 0).then_some(share)
        }
    };
    let enforced = EnforcedShare {
        limits_revision: grant.limits_revision,
        requests: rate(
            grant.pending.requests,
            grant.share.requests,
            published.requests,
            demand.requests,
        ),
        weighted: rate(
            grant.pending.weighted,
            grant.share.weighted,
            published.weighted,
            demand.weighted,
        ),
        concurrency: (!grant.pending.concurrency
            && (grant.share.concurrency > 0 || demand.concurrency > 0))
            .then_some(grant.share.concurrency),
    };
    (enforced, shrank)
}

/// The published limit in every dimension.
const fn unshared(limits_revision: u32) -> EnforcedShare {
    EnforcedShare {
        limits_revision,
        requests: None,
        weighted: None,
        concurrency: None,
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
}

impl Task {
    /// One round: read, claim, apply. Returns whether any answer told this
    /// instance to shrink, which its next claim must attest without waiting.
    async fn round(&mut self) -> bool {
        let now = self.clock.now();
        let mut states: BTreeMap<AccountId, (Arc<AccountAdmissionState>, ShareReport)> =
            BTreeMap::new();
        for (account, principal) in self.slots.fleet_accounts(now) {
            let Some(MapEntry::Present(state)) = self.map.get_at(&principal, Locality::OBSERVER)
            else {
                continue;
            };
            if let Some(report) = state.share_report() {
                states.insert(account, (state, report));
            }
        }
        // An account this instance no longer serves as fleet-scoped is
        // claimed for no longer; what the allocator reserved lapses.
        #[allow(
            clippy::disallowed_methods,
            reason = "pure, total predicate over an ordered map"
        )]
        self.held.retain(|account, _| states.contains_key(account));

        let mut claims = Vec::with_capacity(states.len());
        let mut planned = BTreeMap::new();
        for (&account, (_, report)) in &states {
            let held = self.held.entry(account).or_default();
            let (enforcing, demand, next) = plan(held, report);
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
            claims.push(ShareClaim {
                account,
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
            return false;
        }

        let ttl = SignedDuration::try_from(self.config.share_ttl)
            .expect("the configuration was validated before the task started");
        let mut outcomes = Vec::with_capacity(claims.len());
        for batch in claims.chunks(MAX_SHARE_CLAIMS) {
            let answered = tokio::time::timeout(
                self.config.claim_timeout,
                self.allocator.claim_shares(self.holder, batch, ttl, now),
            )
            .await;
            match answered {
                Ok(Ok(answers)) => outcomes.extend(answers),
                Ok(Err(error)) => {
                    tracing::warn!(%error, "limit-share claim failed; holding the shares already applied");
                    self.failed();
                    return false;
                }
                Err(_) => {
                    tracing::warn!(
                        "limit-share claim timed out; holding the shares already applied"
                    );
                    self.failed();
                    return false;
                }
            }
        }
        self.counters.claims.fetch_add(1, Ordering::Relaxed);
        self.counters
            .consecutive_claim_failures
            .store(0, Ordering::Relaxed);

        let (mut pending, mut without, mut shrank) = (0u64, 0u64, false);
        for outcome in outcomes {
            let Some((state, report)) = states.get(&outcome.account) else {
                continue;
            };
            let Some(next) = planned.get(&outcome.account) else {
                continue;
            };
            let enforced = match outcome.answer {
                ShareAnswer::Granted(grant) => {
                    let mut held = *next;
                    let (enforced, told_to_shrink) = apply(&mut held, &grant, report.published);
                    shrank |= told_to_shrink;
                    self.held.insert(outcome.account, held);
                    pending += u64::from(grant.pending.any());
                    without += u64::from(without_share(&enforced));
                    enforced
                }
                // The allocator does not divide this account: its limits
                // bound each instance, whatever this instance's snapshot
                // says until it catches up.
                ShareAnswer::Unshared => {
                    self.held.insert(outcome.account, released(next));
                    unshared(report.limits_revision)
                }
            };
            state.enforce_share(enforced);
        }
        self.counters
            .accounts_pending
            .store(pending, Ordering::Relaxed);
        self.counters
            .accounts_without_share
            .store(without, Ordering::Relaxed);
        shrank
    }

    fn failed(&self) {
        self.counters.claim_failures.fetch_add(1, Ordering::Relaxed);
        self.counters
            .consecutive_claim_failures
            .fetch_add(1, Ordering::Relaxed);
    }
}

/// The running share manager.
pub(crate) struct ShareManager {
    task: JoinHandle<()>,
    stop: watch::Sender<Option<Instant>>,
    health: watch::Receiver<bool>,
    counters: Arc<ShareCounters>,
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
        let (stop, mut stopping) = watch::channel(None::<Instant>);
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
        };
        let task = tokio::spawn(async move {
            let _health = health;
            let deadline = loop {
                if let Some(deadline) = *stopping.borrow() {
                    break deadline;
                }
                // An answer that shrinks this instance frees nothing until
                // the next claim attests it, so that claim does not wait.
                // Once: a second shrink in a row waits for the interval.
                if task.round().await {
                    task.round().await;
                }
                tokio::select! {
                    changed = stopping.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    () = tokio::time::sleep(task.config.claim_interval) => {}
                }
            };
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
        }
    }

    pub(crate) fn health(&self) -> watch::Receiver<bool> {
        self.health.clone()
    }

    pub(crate) fn counters(&self) -> Arc<ShareCounters> {
        Arc::clone(&self.counters)
    }

    /// Stop claiming, release what is held, and finish by `deadline`.
    pub(crate) async fn shutdown(mut self, deadline: Instant) {
        self.stop.send_replace(Some(deadline));
        if tokio::time::timeout_at(deadline, &mut self.task)
            .await
            .is_err()
        {
            // Past the deadline; what was not released lapses.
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

    #[test]
    fn the_first_reading_is_the_level_and_later_ones_are_averaged_in() {
        assert_eq!(track(0, 10), 10 * LEVEL_ONE);
        assert_eq!(track(0, 0), 0);
        // An eighth of the way from eight toward sixteen.
        assert_eq!(track(8 * LEVEL_ONE, 16), 9 * LEVEL_ONE);
        assert_eq!(track(8 * LEVEL_ONE, 8), 8 * LEVEL_ONE);
        // Unfed, it falls by an eighth an interval, and reaches nothing.
        assert_eq!(track(8 * LEVEL_ONE, 0), 7 * LEVEL_ONE);
        let mut level = 8 * LEVEL_ONE;
        for _ in 0..2_100 {
            level = track(level, 0);
        }
        assert_eq!(level, 0);
        assert_eq!(track(1, 0), 0);
        assert_eq!(track(7, 0), 6);
    }

    #[test]
    fn demand_is_the_power_of_two_at_or_above_the_level() {
        assert_eq!(demand_of(0), 0);
        assert_eq!(demand_of(LEVEL_ONE / 2 - 1), 0);
        assert_eq!(demand_of(LEVEL_ONE / 2), 1);
        assert_eq!(demand_of(LEVEL_ONE), 1);
        assert_eq!(demand_of(2 * LEVEL_ONE), 2);
        assert_eq!(demand_of(5 * LEVEL_ONE), 8);
        assert_eq!(demand_of(8 * LEVEL_ONE), 8);
        assert_eq!(demand_of(9 * LEVEL_ONE), 16);
        assert_eq!(demand_of(u64::MAX), 72_057_594_037_927_936);
    }

    #[test]
    fn a_report_changes_only_for_a_reason() {
        // Nothing was reported: traffic is.
        assert_eq!(steady(8, 0, false), 8);
        assert_eq!(steady(0, 0, false), 0);
        // A share that refuses nothing is enough, whatever is offered.
        assert_eq!(steady(64, 8, false), 8);
        // One that refuses reports more when offered more, and only then.
        assert_eq!(steady(64, 8, true), 64);
        assert_eq!(steady(8, 8, true), 8);
        assert_eq!(steady(4, 8, true), 8);
        // Offered a quarter or less: half. More than a quarter: it stands.
        assert_eq!(steady(2, 8, false), 4);
        assert_eq!(steady(0, 8, true), 4);
        assert_eq!(steady(3, 8, false), 8);
        assert_eq!(steady(0, 1, false), 0);
    }

    #[test]
    fn a_claim_reports_traffic_and_attests_nothing_before_any_grant() {
        let (enforcing, demand, next) = plan(&Held::default(), &report(7, 2, 10, 0));
        assert_eq!(enforcing, LimitShare::ZERO);
        assert_eq!(
            demand,
            ShareDemand {
                requests: 16,
                weighted: 512,
                weighted_needed: 114,
                concurrency: 2,
            }
        );
        // Steady traffic, nothing refused: the report stands, whatever the
        // next interval happened to count.
        for asked in [18, 21, 33] {
            let (_, again, _) = plan(&next, &report(7, 2, asked, 0));
            assert_eq!(again, demand, "{asked}");
        }
    }

    /// However much more arrives, in every dimension, a share that refused
    /// none of it is not asked to grow.
    #[test]
    fn a_share_that_refuses_nothing_is_not_asked_to_grow() {
        let (_, first, held) = plan(&Held::default(), &report(7, 1, 4, 0));
        for _ in 0..20 {
            let (_, demand, _) = plan(&held, &report(7, 90, 4_004, 0));
            assert_eq!(demand, first);
        }
        let mut held = held;
        for round in 1..=20 {
            let (_, demand, next) = plan(&held, &report(7, 90, 4 + round * 4_000, 0));
            assert_eq!(demand, first, "round {round}");
            held = next;
        }
    }

    #[test]
    fn a_refusing_share_reports_the_traffic_it_is_offered() {
        let (_, first, held) = plan(&Held::default(), &report(7, 0, 4, 0));
        assert_eq!(first.requests, 4);
        // Sixty more arrive and the share refuses some: the level is still
        // an average, so the report follows it up, not the one reading.
        let (_, demand, held) = plan(&held, &report(7, 0, 64, 5));
        assert_eq!(demand.requests, 16);
        assert_eq!(demand.weighted, 1024);
        // Refused requests wanted a slot each, averaged in the same way.
        assert_eq!(demand.concurrency, 2);
        // Refusals in one dimension say nothing about another.
        let mut only_slots = report(7, 0, 124, 5);
        only_slots.refused.concurrency = 9;
        let (_, demand, _) = plan(&held, &only_slots);
        assert_eq!(demand.requests, 16);
    }

    #[test]
    fn a_quiet_account_gives_its_demand_up_by_halves() {
        let (_, first, mut held) = plan(&Held::default(), &report(7, 0, 8, 0));
        assert_eq!(first.requests, 8);
        let quiet = report(7, 0, 8, 0);
        let mut reports = Vec::new();
        for _ in 0..40 {
            let (_, demand, next) = plan(&held, &quiet);
            reports.push(demand.requests);
            held = next;
        }
        // It never rises, it passes through every half, and it ends at none.
        assert!(reports.windows(2).all(|pair| pair[1] <= pair[0]));
        for level in [4, 2, 1, 0] {
            assert!(reports.contains(&level), "{level} in {reports:?}");
        }
        assert_eq!(reports.last(), Some(&0));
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
            published(),
        );
        let (_, _, held) = plan(&held, &report(7, 1, 12, 2));
        let after = released(&held);
        assert_eq!(after.share, LimitShare::ZERO);
        // What it observed of the account is kept: the next claim measures
        // from here, not from the beginning.
        assert_eq!(after.asked, held.asked);
        assert_eq!(after.refused, held.refused);
        assert_eq!(after.demand, held.demand);
        assert_eq!(after.level, held.level);
        let (enforcing, _, _) = plan(&after, &report(7, 0, 0, 0));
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
    fn one_request_in_an_interval_is_demand_for_a_slot() {
        let (_, quiet, held) = plan(&Held::default(), &report(7, 0, 0, 0));
        assert_eq!(quiet.concurrency, 0);
        let (_, demand, _) = plan(&held, &report(7, 0, 1, 0));
        assert_eq!(demand.concurrency, 1);
    }

    #[test]
    fn the_attestation_is_what_is_enforced_and_never_less_than_in_flight() {
        let mut held = Held::default();
        let (enforced, shrank) = apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            published(),
        );
        assert!(!shrank);
        assert_eq!(enforced.limits_revision, 7);
        // A share that was granted is enforced whether or not it was asked
        // for.
        assert_eq!(enforced.requests, Some(half().requests));
        assert_eq!(enforced.weighted, Some(half().weighted));
        assert_eq!(enforced.concurrency, Some(5));

        let (enforcing, _, _) = plan(&held, &report(7, 2, 0, 0));
        assert_eq!(enforcing, half());
        // Eight in flight under a ceiling of five: eight are still held.
        let (enforcing, _, _) = plan(&held, &report(7, 8, 0, 0));
        assert_eq!(enforcing.concurrency, 8);
        assert_eq!(enforcing.requests, half().requests);
        // The limits changed here: the old share is not enforced at all.
        let (enforcing, _, _) = plan(&held, &report(8, 8, 0, 0));
        assert_eq!(enforcing, LimitShare::ZERO);
    }

    #[test]
    fn a_granted_share_is_enforced_and_a_pending_one_is_the_published_limit() {
        let (_, _, mut held) = plan(&Held::default(), &report(7, 1, 4, 0));
        let (enforced, _) = apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            published(),
        );
        assert_eq!(
            enforced,
            EnforcedShare {
                limits_revision: 7,
                requests: Some(half().requests),
                weighted: Some(half().weighted),
                concurrency: Some(5),
            }
        );

        // More is coming: the whole published limit, through the share's
        // own bucket for the rates and the published ceiling for slots.
        let all = SharePending {
            requests: true,
            weighted: true,
            concurrency: true,
        };
        let (enforced, _) = apply(&mut held, &grant(7, half(), all), published());
        assert_eq!(
            enforced,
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
            let (enforced, _) = apply(&mut held, &grant(7, half(), pending), published());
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
        let (_, _, mut asked) = plan(&Held::default(), &report(7, 1, 4, 0));
        let (enforced, _) = apply(
            &mut asked,
            &grant(7, LimitShare::ZERO, SharePending::default()),
            published(),
        );
        assert_eq!(enforced.requests, Some(RateShare::ZERO));
        assert_eq!(enforced.weighted, Some(RateShare::ZERO));
        assert_eq!(enforced.concurrency, Some(0));

        // It asked for nothing: the first request is served against the
        // published limit, not refused.
        let (_, _, mut idle) = plan(&Held::default(), &report(7, 0, 0, 0));
        let (enforced, _) = apply(
            &mut idle,
            &grant(7, LimitShare::ZERO, SharePending::default()),
            published(),
        );
        assert_eq!(enforced, unshared(7));
    }

    #[test]
    fn a_smaller_answer_within_one_revision_is_a_shrink() {
        let mut held = Held::default();
        apply(
            &mut held,
            &grant(7, half(), SharePending::default()),
            published(),
        );
        for smaller in [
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
                published(),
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
                published()
            )
            .1
        );
        let mut other = held;
        let (_, shrank) = apply(
            &mut other,
            &grant(8, LimitShare::ZERO, SharePending::default()),
            published(),
        );
        assert!(!shrank);
        assert_eq!(other.limits_revision, 8);
    }
}

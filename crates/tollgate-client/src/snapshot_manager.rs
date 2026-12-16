//! Background snapshot distribution: initial load, push subscription with
//! lag recovery, periodic refresh, and revocation (review finding GL-5).
//!
//! The manager keeps an admission map stocked for a tracked set of
//! principals from a [`SnapshotSource`]:
//!
//! - **Initial load** — one pass over every tracked principal. The
//!   [`ready`](SnapshotManager::ready) watch becomes true once the resolutions
//!   (installed, or negative-cached when the source confirms it unknown) meet
//!   the configured rule, so readiness never precedes admissibility
//!   (INVARIANTS.md GL-10). It returns to false when a resolution expires or
//!   the manager exits. The pass does not wait for failures: refresh,
//!   discovery and push handling start once it ends.
//! - **Retries** — a principal whose fetch the source does not answer is
//!   retried on its own schedule, beside the loop rather than inside it, and
//!   the full refresh leaves it to that schedule until it is answered. One
//!   failing or hanging principal therefore does not hold up the others, and
//!   pushes arriving during its retry are applied on top of the answer rather
//!   than restarting it (INVARIANTS.md GL-10).
//! - **Unreadable snapshots** — a source holding a snapshot that does not
//!   decode says so at its generation, and the principal is withdrawn and
//!   negative-cached like an unknown one, refusing anything older
//!   (INVARIANTS.md GL-22). A source *error* instead keeps what is held.
//! - **Pushes** — subscribed updates install immediately (the map's
//!   generation monotonicity discards stale or reordered pushes). A lagged
//!   subscription triggers a full refetch, so a burst of missed pushes can
//!   only delay freshness, never lose it.
//! - **Periodic refresh** — re-fetches every answering principal, which is
//!   also how *revocation* propagates: a principal the source no longer
//!   knows is removed from the map and negative-cached. The revocation
//!   window is therefore bounded by the refresh interval (plus snapshot
//!   `valid_until`, which fails closed on its own).
//!
//! Lease slots come from a shared [`SlotRegistry`], so every principal of an
//! account observes the account's one slot — the same instance the account's
//! `LeaseManager` refills.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jiff::SignedDuration;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::Instrument as _;

use tollgate_admission::FleetRateSupport;
use tollgate_admission::{
    PublicationError, PublishableSnapshotUpdate, RefreshBatch, Refreshed, SnapshotMap,
    SnapshotRefresh, Watermark, accept_positive, accept_revoked, accept_unknown, accept_unreadable,
};
use tollgate_core::{Generation, Locality, Principal};
use tollgate_store::{Clock, SnapshotResolution, SnapshotSource, StoreError};

pub use crate::registry::SlotRegistry;

/// Which principals an instance serves.
///
/// A shape rather than a flag beside a list, so there is no boolean that can
/// disagree with the data it governs (GL-16's lesson, applied to GL-48).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrackedPrincipals {
    /// Exactly these, fixed for the process's life. Onboarding a principal
    /// needs a restart, and readiness means every one of them is resolved.
    Fixed(Vec<Principal>),
    /// Every principal the source knows, re-enumerated each refresh — the
    /// stateless topology, where any instance may serve any customer.
    ///
    /// Falls back to `seed` for a source that cannot enumerate, so an
    /// embedder whose adapter predates
    /// [`tollgate_store::SnapshotSource::principals`]
    /// keeps the old behaviour rather than silently tracking nothing.
    All {
        /// Tracked until the first successful enumeration, and the permanent
        /// set if the source cannot enumerate at all. Usually empty.
        seed: Vec<Principal>,
    },
}

impl TrackedPrincipals {
    /// The set to start from, before any discovery has happened.
    fn initial(&self) -> &[Principal] {
        match self {
            TrackedPrincipals::Fixed(principals) => principals,
            TrackedPrincipals::All { seed } => seed,
        }
    }

    fn discovers(&self) -> bool {
        matches!(self, TrackedPrincipals::All { .. })
    }
}

/// Which principals to serve and how to keep their snapshots fresh.
///
/// There are no defaults; every value is a deployment decision.
/// [`validate`](Self::validate) runs before the task starts
/// (INVARIANTS.md 16). `docs/SNAPSHOT_OPERATIONS.md` covers operating it.
#[derive(Debug, Clone)]
pub struct SnapshotManagerConfig {
    /// The principals this instance serves — a fixed list, or everything the
    /// source knows (GL-48).
    ///
    /// Also decides the readiness rule: `Fixed` needs every listed principal
    /// resolved, `All` needs at least one. Neither a `Fixed` list nor an
    /// `All` seed may contain duplicates, and a `Fixed` list must fit the
    /// snapshot map's generation capacity.
    pub principals: TrackedPrincipals,
    /// Full refetch cadence — also the revocation propagation bound.
    ///
    /// Each refresh re-fetches every tracked principal that is not on a
    /// schedule of its own: a negative, or one whose last fetch went
    /// unanswered (and, with `All`,
    /// re-enumerates the catalogue), which is how a withdrawn principal is
    /// removed. Too long lets a revoked principal keep admitting for up to
    /// this long, bounded also by its snapshot's `valid_until`; too short
    /// multiplies source load by the tracked set on every instance. Keep it
    /// well below snapshot validity so a live principal is refreshed before
    /// its snapshot expires. Must be positive.
    pub refresh_interval: std::time::Duration,
    /// How long a principal the source returned no row for stays negative
    /// before the manager rechecks it.
    ///
    /// Short, and it covers every absence rather than only new principals: a
    /// signup may be in flight, and a source that is rebuilding, failing over,
    /// or serving a lagging replica reports a principal it has served for
    /// years as absent too. This is the ceiling on how long such a gap can
    /// deny a live customer, so it is an availability bound, not just
    /// onboarding latency.
    ///
    /// Too long denies a customer whose row was briefly missing for that
    /// long; too short rechecks every absent tracked principal more often,
    /// one source fetch each on every instance. Must be positive.
    pub unknown_ttl: SignedDuration,
    /// How long a *published revocation tombstone* stays negative before the
    /// manager rechecks it (GL-52).
    ///
    /// Long: coming back means an operator reinstated the account, which is
    /// rare, and a catalogue accumulates these forever — every cancelled
    /// customer is one, and each recheck is a fetch on every instance.
    ///
    /// This bounds *reinstatement*, never revocation. A live principal is
    /// always swept, so withdrawing one still propagates within
    /// `refresh_interval`.
    ///
    /// It applies only when the source *said* "revoked at generation N". An
    /// absent row is an unknown principal and takes `unknown_ttl`, however
    /// long this instance has served that principal: a tombstone is a durable
    /// statement, an absence is not.
    ///
    /// Must be positive.
    pub revoked_ttl: SignedDuration,
    /// Delay before a failed or timed-out fetch is retried, for a principal
    /// with no snapshot: one never resolved, or a negative due for its
    /// recheck. A principal that holds a snapshot is retried after
    /// `refresh_interval` instead. Too short hammers a source that is already
    /// failing; too long delays readiness after the source recovers. Must be
    /// positive.
    pub retry_backoff: std::time::Duration,
    /// Maximum snapshot fetches in flight during a full refresh, and
    /// separately among retries and negative rechecks, which run beside it.
    /// One instance can therefore have twice this many in flight.
    ///
    /// Too low makes a refresh of a large tracked set take many round trips,
    /// stretching it toward or past `refresh_interval`; too high bursts
    /// concurrent load at the source on every instance at once. Must be
    /// positive.
    pub max_concurrent_fetches: usize,
    /// How long one source fetch may run before it is abandoned.
    ///
    /// The snapshot plane bounds its source calls by cancellation rather than
    /// by a wall clock everywhere else — a slow source is answered by
    /// readiness falling as resolutions expire, not by cutting the call off.
    /// That is deliberate, and it is why this bound sits at the *fetch*: what
    /// it protects is the loop's ability to come back, not the freshness of
    /// any one principal (GL-103). A future that never resolves is never
    /// joined, so without it one hung fetch stops the sweep from returning
    /// and no tick, push, or control wakeup is processed again for the life
    /// of the process.
    ///
    /// Set it above the slowest fetch the source legitimately makes, not
    /// against the fast path: an abandoned fetch keeps the principal's
    /// previous resolution and retries with backoff, so a value below real
    /// source latency turns a slow catalogue into one that never refreshes.
    /// It is independent of `refresh_interval`, which is a freshness cadence
    /// rather than a statement about call latency. Must be positive.
    pub fetch_timeout: std::time::Duration,
    /// How long one principal enumeration may run before it is abandoned.
    ///
    /// Separate from [`fetch_timeout`](Self::fetch_timeout) because the two
    /// calls have different worst cases, not because the mechanism differs:
    /// `snapshot` returns one principal's row, `principals` returns the whole
    /// catalogue. A single bound would have to be sized for the enumeration,
    /// which would leave the per-fetch bound uselessly loose — and a limit is
    /// justified against the largest legitimate input, so one value cannot
    /// serve two inputs that differ by orders of magnitude.
    ///
    /// Set it above the slowest enumeration this source legitimately
    /// performs, counted over the whole tracked set rather than a typical one.
    /// An abandoned enumeration keeps the set it already had, so a value under
    /// real catalogue latency freezes discovery while everything already
    /// tracked keeps working — the failure GL-48 exists to make visible.
    /// Must be positive.
    pub enumeration_timeout: std::time::Duration,
}

/// Why a [`SnapshotManagerConfig`] was refused, or why [`SnapshotManager::spawn`]
/// refused its map and slot registry: the first rule broken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotManagerConfigError(pub &'static str);

impl std::fmt::Display for SnapshotManagerConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SnapshotManagerConfigError {}

impl SnapshotManagerConfig {
    /// Check the configuration on its own: every duration and TTL positive,
    /// `max_concurrent_fetches` positive, and no duplicate in the starting
    /// principal set. Checks that need the map, such as capacity, happen in
    /// [`SnapshotManager::spawn`].
    ///
    /// # Errors
    ///
    /// The first rule the configuration breaks.
    pub fn validate(&self) -> Result<(), SnapshotManagerConfigError> {
        if self.refresh_interval.is_zero() {
            return Err(SnapshotManagerConfigError(
                "refresh_interval must be positive",
            ));
        }
        if self.unknown_ttl <= SignedDuration::ZERO {
            return Err(SnapshotManagerConfigError("unknown_ttl must be positive"));
        }
        if self.revoked_ttl <= SignedDuration::ZERO {
            return Err(SnapshotManagerConfigError("revoked_ttl must be positive"));
        }
        if self.retry_backoff.is_zero() {
            return Err(SnapshotManagerConfigError("retry_backoff must be positive"));
        }
        if self.fetch_timeout.is_zero() {
            return Err(SnapshotManagerConfigError("fetch_timeout must be positive"));
        }
        if self.enumeration_timeout.is_zero() {
            return Err(SnapshotManagerConfigError(
                "enumeration_timeout must be positive",
            ));
        }
        if self.max_concurrent_fetches == 0 {
            return Err(SnapshotManagerConfigError(
                "max_concurrent_fetches must be positive",
            ));
        }
        let initial = self.principals.initial();
        let distinct: HashSet<_> = initial.iter().copied().collect();
        if distinct.len() != initial.len() {
            return Err(SnapshotManagerConfigError(
                "principals must not contain duplicates",
            ));
        }
        Ok(())
    }
}

/// What a snapshot-manager shutdown observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotManagerReport {
    /// The task panicked or was aborted rather than stopping on request. Its
    /// snapshots stopped refreshing at that moment, whatever the map still
    /// holds.
    pub task_died: bool,
}

/// What the snapshot task has done, readable at any time.
///
/// [`ready`](SnapshotManager::ready) answers one bit under the configured
/// Fixed/All rule. That is the right shape for a readiness probe and the
/// wrong shape for diagnosis: it cannot say whether one principal is
/// unresolved or a thousand, nor whether the source has been failing all
/// morning (GL-4). These counters are the scrapeable half, and the
/// `unresolved` gauge is computed from the same resolutions used by readiness.
/// Task liveness is independent: a stopped manager is unready even if its
/// last resolution pass had no unresolved principals.
///
/// Written only by the snapshot task; `Relaxed` throughout.
#[derive(Debug)]
pub struct SnapshotCounters {
    refresh_attempts: AtomicU64,
    refresh_failures: AtomicU64,
    refresh_timeouts: AtomicU64,
    discovery_failures: AtomicU64,
    refused_updates: AtomicU64,
    history_evictions: AtomicU64,
    refused_observations: AtomicU64,
    unreadable_snapshots: AtomicU64,
    publication_failures: AtomicU64,
    unresolved: AtomicU64,
}

impl SnapshotCounters {
    /// A counter set that has recorded nothing.
    #[must_use]
    pub const fn new() -> Self {
        SnapshotCounters {
            refresh_attempts: AtomicU64::new(0),
            refresh_failures: AtomicU64::new(0),
            refresh_timeouts: AtomicU64::new(0),
            discovery_failures: AtomicU64::new(0),
            refused_updates: AtomicU64::new(0),
            history_evictions: AtomicU64::new(0),
            refused_observations: AtomicU64::new(0),
            unreadable_snapshots: AtomicU64::new(0),
            publication_failures: AtomicU64::new(0),
            unresolved: AtomicU64::new(0),
        }
    }

    /// One fetch of one principal, whatever its outcome.
    fn record_attempt(&self) {
        self.refresh_attempts.fetch_add(1, Ordering::Relaxed);
    }

    /// A fetch the source refused or could not answer. The principal keeps
    /// its previous resolution, so this is not itself a loss of authorization
    /// — only a loss of freshness, which `unresolved` reports once the old
    /// resolution lapses.
    fn record_failure(&self) {
        self.refresh_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// A fetch abandoned at `fetch_timeout` rather than answered (GL-103).
    ///
    /// Counted apart from `refresh_failures` for the reason the lease
    /// manager keeps `acquire_timeouts` apart from refusals: a timeout is not
    /// a domain answer. The source may well have resolved the principal and
    /// simply not said so in time, so this cannot be read as "the source
    /// could not answer" — and a rate that climbs here rather than there
    /// points at latency, not at the catalogue.
    fn record_timeout(&self) {
        self.refresh_timeouts.fetch_add(1, Ordering::Relaxed);
    }

    /// Enumeration failed, so the tracked set is whatever it already was.
    ///
    /// Counted apart from `refresh_failures` because it is a different
    /// failure with a different consequence: fetches failing means known
    /// principals go stale, while enumeration failing means *new* principals
    /// never appear at all — and that one is otherwise invisible, since
    /// everything already tracked keeps working perfectly (GL-48).
    fn record_discovery_failure(&self) {
        self.discovery_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// A fetched budget observation older than the account's held one. Reads
    /// of one account's principals can complete out of order, so an occasional
    /// one is expected; a count that keeps rising while estimates stand still
    /// means the source's ledger moved backwards.
    fn record_refused_observation(&self) {
        self.refused_observations.fetch_add(1, Ordering::Relaxed);
    }

    /// Count and report one answer saying a stored snapshot does not decode,
    /// whether or not its generation is then accepted.
    fn record_unreadable(
        &self,
        principal: Principal,
        generation: Generation,
        origin: UpdateOrigin,
    ) {
        self.unreadable_snapshots.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            %principal,
            generation = generation.0,
            origin = origin.name(),
            "stored snapshot does not decode; publish a valid one above this generation"
        );
    }

    fn set_unresolved(&self, principals: u64) {
        self.unresolved.store(principals, Ordering::Relaxed);
    }

    /// Read every counter. Each is read independently, so a reading taken
    /// while the task runs is not one atomic instant across fields.
    #[must_use]
    pub fn snapshot(&self) -> SnapshotStats {
        SnapshotStats {
            refresh_attempts: self.refresh_attempts.load(Ordering::Relaxed),
            refresh_failures: self.refresh_failures.load(Ordering::Relaxed),
            refresh_timeouts: self.refresh_timeouts.load(Ordering::Relaxed),
            discovery_failures: self.discovery_failures.load(Ordering::Relaxed),
            refused_updates: self.refused_updates.load(Ordering::Relaxed),
            history_evictions: self.history_evictions.load(Ordering::Relaxed),
            refused_observations: self.refused_observations.load(Ordering::Relaxed),
            unreadable_snapshots: self.unreadable_snapshots.load(Ordering::Relaxed),
            publication_failures: self.publication_failures.load(Ordering::Relaxed),
            unresolved: self.unresolved.load(Ordering::Relaxed),
        }
    }
}

impl Default for SnapshotCounters {
    fn default() -> Self {
        Self::new()
    }
}

/// A reading of [`SnapshotCounters`], safe to serialise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotStats {
    /// Fetches attempted, one per principal per pass.
    pub refresh_attempts: u64,
    /// Fetches the source could not answer.
    pub refresh_failures: u64,
    /// Fetches abandoned at `fetch_timeout` rather than answered. Apart from
    /// `refresh_failures` because a timeout is not a domain answer: the
    /// source may have resolved the principal and not said so in time.
    pub refresh_timeouts: u64,
    /// Principal enumerations the source could not answer. Nonzero means the
    /// tracked set is frozen: everything already known keeps being refreshed,
    /// and nothing new is ever discovered.
    pub discovery_failures: u64,
    /// Pushes or fetched updates refused by generation ordering. Excludes
    /// an already installed positive at the same generation: that is an
    /// ordinary unchanged catalogue, not a stale or revoked update.
    pub refused_updates: u64,
    /// Histories reclaimed under capacity pressure. Each removal also removes
    /// visible state and requires a fresh authoritative read to recover.
    pub history_evictions: u64,
    /// Fetched budget observations refused as older than the one held for the
    /// account. Occasional counts are reordered reads; a steady rise with
    /// unmoving estimates means the source's ledger moved backwards, and the
    /// instance keeps its newer figure until restarted.
    pub refused_observations: u64,
    /// Reservations or publications refused by the retention/fence boundary.
    /// Distinct from source failures and ordinary generation rejection.
    pub publication_failures: u64,
    /// Answers, pulled or pushed, saying a stored snapshot does not decode. The
    /// principal is withdrawn unless the answer is older than what is held, so a
    /// rising count means those principals are denied until a valid snapshot is
    /// published above the reported generation.
    pub unreadable_snapshots: u64,
    /// Principals with no currently valid resolution — a gauge, not a total.
    /// Reports the last resolution pass, not task liveness. Fixed mode needs
    /// zero unresolved; All mode needs some resolved (or an empty catalogue).
    /// Both additionally require a live task.
    pub unresolved: u64,
}

/// Handle to the snapshot task.
pub struct SnapshotManager {
    shutdown: watch::Sender<bool>,
    ready: watch::Receiver<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
    counters: Arc<SnapshotCounters>,
}

impl SnapshotManager {
    /// Validate `config` and start the snapshot task, which keeps `map`
    /// stocked for the tracked principals and binds each account to its
    /// slot in `slots`. Must be called within a Tokio runtime.
    ///
    /// Retain the handle and call [`shutdown`](Self::shutdown); dropping it
    /// aborts the task.
    ///
    /// # Errors
    ///
    /// [`SnapshotManagerConfigError`] when `config` fails validation, when a
    /// `Fixed` principal list exceeds the map's generation capacity, or when
    /// the map and `slots` use different local sharding. Nothing is started.
    pub fn spawn(
        source: Arc<dyn SnapshotSource>,
        map: Arc<dyn SnapshotMap>,
        slots: Arc<SlotRegistry>,
        clock: Arc<dyn Clock>,
        config: SnapshotManagerConfig,
    ) -> Result<Self, SnapshotManagerConfigError> {
        config.validate()?;
        if matches!(&config.principals, TrackedPrincipals::Fixed(principals) if principals.len() > map.generation_capacity().get())
        {
            return Err(SnapshotManagerConfigError(
                "fixed principals exceed snapshot generation capacity",
            ));
        }
        if map.local_sharding() != slots.sharding() {
            return Err(SnapshotManagerConfigError(
                "snapshot map and lease slots must use the same local sharding",
            ));
        }
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (ready_tx, ready) = crate::task_health::TaskHealth::channel(false);
        let principals = config.principals.initial().len();
        let counters = Arc::new(SnapshotCounters::new());
        let task_counters = Arc::clone(&counters);
        let handle = tokio::spawn(
            run(
                source,
                map,
                slots,
                clock,
                config,
                shutdown_rx,
                ready_tx,
                task_counters,
            )
            .instrument(tracing::info_span!("snapshot_manager", principals)),
        );
        Ok(SnapshotManager {
            shutdown,
            ready,
            handle: Some(handle),
            counters,
        })
    }

    /// The snapshot task's running counters.
    ///
    /// Returns the shared handle for the same reason
    /// [`LeaseManager::counters`](crate::LeaseManager::counters) does: a
    /// service keeps it in request state while the manager itself is moved
    /// into whatever owns shutdown, and the counters outlive the task.
    #[must_use]
    pub fn counters(&self) -> Arc<SnapshotCounters> {
        Arc::clone(&self.counters)
    }

    /// True while the task is alive and its current resolutions meet the
    /// configured Fixed/All readiness rule. The task stores false before the
    /// channel closes on normal return, panic or cancellation; a retained
    /// receiver's value alone cannot keep advertising an exited task as ready.
    #[must_use]
    pub fn ready(&self) -> watch::Receiver<bool> {
        self.ready.clone()
    }

    /// Signal the task and wait for it to stop, reporting whether it got
    /// there on its own.
    ///
    /// Its two peers already return what they know at shutdown; this one
    /// returned nothing, so a manager that panicked mid-refresh was visible
    /// only as snapshots quietly going stale — indistinguishable from a
    /// control plane with nothing to say (issue GL-36).
    pub async fn shutdown(mut self) -> SnapshotManagerReport {
        crate::signal(&self.shutdown, true, "snapshot-manager shutdown");
        let Some(handle) = self.handle.as_mut() else {
            return SnapshotManagerReport { task_died: true };
        };
        // Keep ownership in `self` across the await: cancelling shutdown must
        // run Drop's abort, rather than detach a taken JoinHandle.
        match handle.await {
            Ok(()) => SnapshotManagerReport { task_died: false },
            Err(error) => {
                tracing::error!(%error, "snapshot manager task died before shutdown completed");
                SnapshotManagerReport { task_died: true }
            }
        }
    }
}

impl Drop for SnapshotManager {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Resolution {
    Present {
        deadline: jiff::Timestamp,
        generation: Generation,
    },
    Negative {
        deadline: jiff::Timestamp,
        next_refetch: jiff::Timestamp,
        /// The durable generation this principal carries, and why it is
        /// durable — the same [`Watermark`] the admission map stores.
        ///
        /// It used to be a bare `Option<Generation>`, which could not say
        /// whether the number came from a published revocation or merely from
        /// the positive this negative replaced. That conflation is GL-53.
        watermark: Option<Watermark>,
    },
}

#[derive(Clone, Copy)]
enum UpdateOrigin {
    Push,
    Refresh,
}

impl UpdateOrigin {
    fn name(self) -> &'static str {
        match self {
            Self::Push => "push",
            Self::Refresh => "refresh",
        }
    }
}

impl Resolution {
    /// Test-only since GL-22: production code reads deadlines out of the
    /// ordered indexes rather than out of the resolution, and this survives
    /// as the naive reference's accessor — the thing the property test checks
    /// the indexes against.
    #[cfg(test)]
    fn deadline(self) -> jiff::Timestamp {
        match self {
            Resolution::Present { deadline, .. } | Resolution::Negative { deadline, .. } => {
                deadline
            }
        }
    }

    /// The durable watermark this resolution carries.
    ///
    /// A live snapshot's own generation is a [`Watermark::Positive`]: it orders
    /// snapshots, but it asserts nothing about that generation being dead, so
    /// the same generation arriving again is a re-observation rather than a
    /// resurrection (GL-53).
    fn watermark(self) -> Option<Watermark> {
        match self {
            Resolution::Present { generation, .. } => Some(Watermark::Positive(generation)),
            Resolution::Negative { watermark, .. } => watermark,
        }
    }
}

/// When nothing is scheduled: re-examine in an hour rather than never.
const IDLE_WAKEUP: std::time::Duration = std::time::Duration::from_secs(3_600);

enum Publications {
    Push(Vec<PublishableSnapshotUpdate>),
    Refreshed(Vec<Refreshed<PublishableSnapshotUpdate>>),
}

impl Publications {
    fn principals(&self) -> Vec<Principal> {
        match self {
            Self::Push(updates) => updates
                .iter()
                .map(PublishableSnapshotUpdate::principal)
                .collect(),
            Self::Refreshed(updates) => updates.iter().map(Refreshed::principal).collect(),
        }
    }

    /// What of this a host can enforce, and the principals it cannot. A map
    /// refuses a batch whole, so one account this host cannot serve would
    /// otherwise keep every principal read beside it from being refreshed.
    fn enforceable(self, support: FleetRateSupport) -> (Self, Vec<Principal>) {
        if let FleetRateSupport::LockFree = support {
            return (self, Vec::new());
        }
        let can = |update: &PublishableSnapshotUpdate| match update {
            PublishableSnapshotUpdate::Present { snapshot, .. } => support.allows(&snapshot.limits),
            _ => true,
        };
        let mut refused = Vec::new();
        let kept = match self {
            Self::Push(mut updates) => {
                updates.retain(|update| {
                    let keep = can(update);
                    if !keep {
                        refused.push(update.principal());
                    }
                    keep
                });
                Self::Push(updates)
            }
            Self::Refreshed(updates) => Self::Refreshed(
                updates
                    .into_iter()
                    .filter_map(|read| {
                        let principal = read.principal();
                        let kept = read.filter_map(|update| can(&update).then_some(update));
                        if kept.is_none() {
                            refused.push(principal);
                        }
                        kept
                    })
                    .collect(),
            ),
        };
        (kept, refused)
    }
}

/// The running manager's sole publication boundary. Runtime membership is
/// observed only after the map has applied its generation acceptance rule.
struct Publication {
    map: Arc<dyn SnapshotMap>,
    slots: Arc<SlotRegistry>,
    /// Whether this host can enforce a snapshot's limits.
    support: FleetRateSupport,
}

impl std::fmt::Debug for Publication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publication").finish_non_exhaustive()
    }
}

impl Publication {
    fn apply(&self, updates: Publications, now: jiff::Timestamp) -> Result<(), PublicationError> {
        let principals = if self.slots.observes() {
            updates.principals()
        } else {
            Vec::new()
        };
        match updates {
            Publications::Push(updates) => self.map.apply_publishable_many_at(updates, now)?,
            Publications::Refreshed(updates) => self.map.apply_refreshed_many_at(updates, now)?,
        }
        self.slots
            .observe_many(principals.into_iter().map(|principal| {
                // Observing our own publication is control-plane work, so it
                // reads a fixed affinity rather than claiming one (GL-124).
                (principal, self.map.get_at(&principal, Locality::OBSERVER))
            }));
        Ok(())
    }
}

/// The tracked principals' resolutions, with the three ordered questions the
/// manager asks of them answered by index rather than by rescanning.
///
/// Every answer here used to be a full scan of the map, and one of them ran
/// once per completed fetch inside the refresh sweep — so a sweep of N
/// principals did N × O(N) work (GL-22). That is invisible at today's static
/// principal counts and becomes the binding constraint under the dynamic
/// discovery seam `docs/DESIGN.md` defers.
///
/// **The map is private on purpose.** Six call sites mutate resolutions, and
/// each must keep three indexes in step; maintained by hand that is exactly
/// the convention-upheld-by-caller-discipline that AGENTS.md's enforcement
/// ladder says drifts, and a drifted index here is silent — it surfaces only
/// as readiness that is wrong. Going through methods makes a desync
/// unrepresentable instead of merely tested.
///
/// Indexes hold `(deadline, principal)` so ordering is total: `Principal` is
/// `Ord`, so two principals sharing an instant cannot collide.
#[derive(Debug)]
struct Resolutions {
    publication: Option<Publication>,
    /// The principals this instance tracks — the denominator readiness is
    /// measured against.
    ///
    /// A set rather than GL-22's `usize` because discovery can change it (GL-48),
    /// and a count alone cannot answer "is this one still ours?" when a push
    /// arrives or an enumeration drops someone.
    tracked: HashSet<Principal>,
    /// Whether the source has said what it knows: an enumeration answered,
    /// with a catalogue or with "cannot enumerate". Until then an empty
    /// `tracked` set means nothing is known, not that there is nobody to
    /// serve (GH-121).
    catalogue_answered: bool,
    /// Resolution and deadline state for retained histories. Expiry keeps the
    /// watermark; a reported history reclamation removes the whole resolution
    /// before reconstruction starts. Source-catalogue membership is separate.
    by_principal: HashMap<Principal, Resolution>,
    /// Live `Present` deadlines, drained as they pass.
    present: BTreeSet<(jiff::Timestamp, Principal)>,
    /// Live `Negative` deadlines, drained as they pass.
    negative: BTreeSet<(jiff::Timestamp, Principal)>,
    /// Every `Negative`'s `next_refetch`, including ones already due —
    /// deliberately *not* drained by time, because a past refetch time is the
    /// signal to retry now, not something to forget.
    refetch: BTreeSet<(jiff::Timestamp, Principal)>,
    /// Principals whose last read went unanswered, and those a push named that
    /// must be read, with when each is read. Never a negative one, which `refetch` already schedules. Timed
    /// by the task's own timer: this paces calls and decides nothing about
    /// validity.
    retries: HashMap<Principal, Instant>,
    /// `retries`, earliest first.
    retry_queue: BTreeSet<(Instant, Principal)>,
    /// Principals with a read running beside the loop whose answer still
    /// counts, and the pushes to apply on top of that answer. Recording a
    /// resolution removes the principal: whatever recorded it is at least as
    /// new as a read already in flight.
    reading: HashMap<Principal, Overtaking>,
    /// How long a principal with no snapshot waits after an unanswered read.
    retry_backoff: std::time::Duration,
    /// How long a principal holding a snapshot waits after an unanswered read.
    refresh_interval: std::time::Duration,
}

impl Resolutions {
    fn new(tracked: impl IntoIterator<Item = Principal>) -> Self {
        let tracked: HashSet<Principal> = tracked.into_iter().collect();
        Resolutions {
            publication: None,
            by_principal: HashMap::new(),
            tracked,
            catalogue_answered: false,
            present: BTreeSet::new(),
            negative: BTreeSet::new(),
            refetch: BTreeSet::new(),
            retries: HashMap::new(),
            retry_queue: BTreeSet::new(),
            reading: HashMap::new(),
            retry_backoff: std::time::Duration::ZERO,
            refresh_interval: std::time::Duration::ZERO,
        }
    }

    /// Adopt the pacing of unanswered reads.
    fn paced(
        mut self,
        retry_backoff: std::time::Duration,
        refresh_interval: std::time::Duration,
    ) -> Self {
        self.retry_backoff = retry_backoff;
        self.refresh_interval = refresh_interval;
        self
    }

    /// Try `principal` again at `at`, replacing any earlier schedule.
    fn schedule_retry(&mut self, principal: Principal, at: Instant) {
        if let Some(previous) = self.retries.insert(principal, at) {
            self.retry_queue.remove(&(previous, principal));
        }
        self.retry_queue.insert((at, principal));
    }

    /// The source answered for `principal`, so no retry is owed.
    fn answered(&mut self, principal: Principal) {
        if let Some(previous) = self.retries.remove(&principal) {
            self.retry_queue.remove(&(previous, principal));
        }
    }

    /// A read the source did not answer, or whose publication was refused.
    ///
    /// A negative keeps the schedule it already has. A held snapshot is tried
    /// at the cadence it was refreshed at; a principal with nothing is tried
    /// after the backoff, since every request for it is being denied.
    fn fetch_failed(&mut self, principal: Principal) {
        if !self.is_tracked(principal) {
            return;
        }
        let delay = match self.by_principal.get(&principal) {
            Some(Resolution::Negative { .. }) => return,
            Some(Resolution::Present { .. }) => self.refresh_interval,
            None => self.retry_backoff,
        };
        let now = Instant::now();
        // A delay past the timer's range is looked at again later, never at once.
        let at = now.checked_add(delay).unwrap_or_else(|| now + IDLE_WAKEUP);
        self.schedule_retry(principal, at);
    }

    /// Whether `principal`'s reads are on their own schedule or in flight
    /// beside the loop, so the loop must not wait on one.
    fn is_beside(&self, principal: Principal) -> bool {
        self.retries.contains_key(&principal) || self.reading.contains_key(&principal)
    }

    /// A push for a principal the loop must not read inline, and cannot yet
    /// be advanced by it: hold it for the read in flight, or bring a
    /// scheduled retry forward to now.
    ///
    /// Holding it, rather than discarding the read, is what lets such a
    /// principal resolve while pushes keep arriving faster than the source
    /// answers.
    fn overtake(
        &mut self,
        principal: Principal,
        push: SnapshotResolution,
        counters: &SnapshotCounters,
    ) {
        let Some(mut held) = self.reading.remove(&principal) else {
            self.hurry(principal);
            return;
        };
        if let Some((dropped, refused)) = held.hold(push)
            && let Some((generation, kind)) = versioned(&dropped)
        {
            // What compaction drops is still reported as it would have been.
            if matches!(dropped, SnapshotResolution::Unreadable { .. }) {
                counters.record_unreadable(principal, generation, UpdateOrigin::Push);
            }
            if refused {
                self.record_refusal(principal, generation, kind, UpdateOrigin::Push, counters);
            }
        }
        self.reading.insert(principal, held);
    }

    /// Have `principal` read beside the loop as soon as a batch can start.
    fn read_beside(&mut self, principal: Principal) {
        self.schedule_retry(principal, Instant::now());
    }

    /// Bring a scheduled retry forward to now.
    fn hurry(&mut self, principal: Principal) {
        if self.retries.contains_key(&principal) {
            self.schedule_retry(principal, Instant::now());
        }
    }

    /// Mark reads as running beside the loop.
    fn begin_reads(&mut self, principals: &[Principal]) {
        self.reading.extend(
            principals
                .iter()
                .map(|&principal| (principal, Overtaking::default())),
        );
    }

    /// The pushes to apply on top of a finished read, or `None` when the read
    /// no longer counts. Each counts at most once.
    fn claim_read(&mut self, principal: Principal) -> Option<Overtaking> {
        self.reading.remove(&principal)
    }

    /// What to refetch inline after pushes were dropped: every tracked
    /// principal, negatives included, except those owed a retry, which are
    /// brought forward to now instead. Reads already in flight may predate a
    /// dropped push, so their answers are discarded.
    fn recover_from_lag(&mut self) -> Vec<Principal> {
        self.reading.clear();
        let now = Instant::now();
        let waiting: Vec<Principal> = self
            .retry_queue
            .iter()
            .map(|&(_, principal)| principal)
            .collect();
        for principal in waiting {
            self.schedule_retry(principal, now);
        }
        let mut principals = self.all_tracked();
        principals.retain(|principal| !self.retries.contains_key(principal));
        principals
    }

    /// Negative rechecks and retries that are due, longest overdue first, at
    /// most `limit` of them.
    fn due_beside(&self, now: jiff::Timestamp, limit: usize) -> Vec<Principal> {
        let instant = Instant::now();
        let mut due: Vec<(std::time::Duration, Principal)> = self
            .due_for_refetch(now, limit)
            .into_iter()
            .filter_map(|principal| match self.by_principal.get(&principal) {
                Some(Resolution::Negative { next_refetch, .. }) => {
                    Some((until(now, *next_refetch), principal))
                }
                _ => None,
            })
            .chain(
                self.retry_queue
                    .iter()
                    .take_while(|(at, _)| *at <= instant)
                    .take(limit)
                    .map(|&(at, principal)| (instant.duration_since(at), principal)),
            )
            .collect();
        due.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        due.truncate(limit);
        due.into_iter().map(|(_, principal)| principal).collect()
    }

    fn publishing(
        tracked: impl IntoIterator<Item = Principal>,
        map: Arc<dyn SnapshotMap>,
        slots: Arc<SlotRegistry>,
    ) -> Self {
        let mut resolutions = Self::new(tracked);
        slots.retain(&resolutions.tracked);
        resolutions.publication = Some(Publication {
            map,
            slots,
            support: FleetRateSupport::current(),
        });
        resolutions
    }

    /// Publish `updates`, and return the principals refused: those this host
    /// cannot enforce, and, if the map refuses the rest, all of them.
    fn publish(
        &mut self,
        updates: Publications,
        now: jiff::Timestamp,
        counters: &SnapshotCounters,
    ) -> Vec<Principal> {
        let publication = self
            .publication
            .as_ref()
            .expect("a running manager owns publication");
        let (updates, mut refused) = updates.enforceable(publication.support);
        if let Some(first) = refused.first() {
            tracing::error!(
                principals = refused.len(),
                first_principal = ?first,
                error = %PublicationError::FleetAtomicsUnavailable,
                "snapshots this host cannot enforce were not published; serve these accounts elsewhere or scope their limits to the instance"
            );
        }
        let principals = updates.principals();
        if let Err(error) = publication.apply(updates, now) {
            tracing::warn!(%error, "snapshot publication refused; affected principals remain unresolved and retry");
            refused.extend(principals);
        }
        if !refused.is_empty() {
            counters
                .publication_failures
                .fetch_add(1, Ordering::Relaxed);
        }
        for &principal in &refused {
            self.discard(principal);
            self.fetch_failed(principal);
        }
        refused
    }

    fn discard(&mut self, principal: Principal) {
        if let Some(previous) = self.by_principal.remove(&principal) {
            self.forget(principal, previous);
        }
    }

    fn capacity(&self) -> usize {
        self.publication
            .as_ref()
            .expect("a running manager owns publication")
            .map
            .generation_capacity()
            .get()
    }

    fn needs_refresh(&self, principal: Principal) -> bool {
        !self.by_principal.contains_key(&principal)
            || self
                .publication
                .as_ref()
                .expect("a running manager owns publication")
                .map
                .needs_refresh(principal)
    }

    fn prepare_refreshes(
        &mut self,
        principals: &[Principal],
        counters: &SnapshotCounters,
    ) -> Result<RefreshBatch, PublicationError> {
        let publication = self
            .publication
            .as_ref()
            .expect("a running manager owns publication");
        let batch = publication.map.prepare_refreshes(principals)?;
        if !batch.evicted.is_empty() {
            counters
                .history_evictions
                .fetch_add(batch.evicted.len() as u64, Ordering::Relaxed);
            if publication.slots.observes() {
                publication
                    .slots
                    .observe_many(batch.evicted.iter().map(|&principal| (principal, None)));
            }
            tracing::warn!(
                evicted = batch.evicted.len(),
                capacity = publication.map.generation_capacity().get(),
                "snapshot history reclaimed; evicted principals require authoritative refresh"
            );
            for &principal in &batch.evicted {
                self.discard(principal);
            }
        }
        Ok(batch)
    }

    fn is_tracked(&self, principal: Principal) -> bool {
        self.tracked.contains(&principal)
    }

    /// Start tracking one principal, learned from a push rather than an
    /// enumeration. Idempotent, and leaves an existing resolution alone.
    fn track(&mut self, principal: Principal) {
        self.tracked.insert(principal);
        if let Some(publication) = &self.publication {
            publication.slots.track(principal);
        }
    }

    /// Adopt a discovered set.
    ///
    /// Untracking drops the resolution and its deadline-index entries, but
    /// **keeps nothing behind** — which is safe only because a principal
    /// leaves this set by disappearing from the source's catalogue, not by
    /// being revoked. A revoked principal is still enumerated (its tombstone
    /// is the record of the revocation), so it stays tracked and negative;
    /// conflating the two would drop a generation watermark and let a
    /// replayed older snapshot resurrect it (INVARIANTS.md GL-15).
    fn retain(&mut self, discovered: HashSet<Principal>) {
        let removed: Vec<Principal> = self
            .tracked
            .difference(&discovered)
            .copied()
            .collect::<Vec<_>>();
        if let Some(publication) = &self.publication {
            publication.map.remove_many(&removed);
            if publication.slots.observes() {
                publication
                    .slots
                    .observe_many(removed.iter().map(|&principal| (principal, None)));
            }
        }
        for principal in removed {
            if let Some(previous) = self.by_principal.remove(&principal) {
                self.forget(principal, previous);
            }
            self.answered(principal);
            self.reading.remove(&principal);
        }
        if let Some(publication) = &self.publication {
            publication.slots.retain(&discovered);
        }
        self.tracked = discovered;
        self.catalogue_answered = true;
    }

    /// The source cannot enumerate, which is an answer: the tracked set stays
    /// as configured, permanently.
    fn catalogue_unsupported(&mut self) {
        self.catalogue_answered = true;
    }

    /// The durable watermark, if this principal has ever been resolved.
    fn watermark_of(&self, principal: Principal) -> Option<Watermark> {
        self.by_principal
            .get(&principal)
            .and_then(|resolution| resolution.watermark())
    }

    /// Whether an incoming positive at `generation` may replace what this
    /// principal holds.
    ///
    /// Delegates to the admission layer's decision function rather than
    /// restating the comparison. The manager gates *before* the map is ever
    /// called, so a second copy of the rule here would decide the outcome on
    /// its own — which is how GL-53 survived a fix to the map alone.
    ///
    /// History reclamation discards this resolution before refetching. A
    /// separate visible eviction leaves history intact; probe cache membership
    /// without recording a request-frequency hit so an equal-generation pull
    /// repairs that miss. The manager owns publication, so its resolution
    /// determines whether a retained visible entry is positive or negative.
    fn accepts_positive(
        &self,
        principal: Principal,
        generation: Generation,
        origin: UpdateOrigin,
        counters: &SnapshotCounters,
    ) -> bool {
        let current = self.by_principal.get(&principal).copied();
        let (_, accepted) = accept_positive(
            current.and_then(Resolution::watermark),
            generation,
            current.is_some_and(|resolution| matches!(resolution, Resolution::Present { .. }))
                && self
                    .publication
                    .as_ref()
                    .is_none_or(|publication| publication.map.contains_cached(&principal)),
        );
        // The shared admission rule also returns false for a visible equal
        // generation. Classify that idempotent no-op without changing its
        // acceptance or retry behavior, and keep a healthy refresh quiet.
        let unchanged = matches!(current, Some(Resolution::Present { generation: held, .. })
            if held == generation);
        if !accepted && !unchanged {
            self.record_refusal(principal, generation, "positive", origin, counters);
        }
        accepted
    }

    fn revocation(
        &self,
        principal: Principal,
        generation: Generation,
        origin: UpdateOrigin,
        counters: &SnapshotCounters,
    ) -> (Option<Watermark>, bool) {
        let decision = accept_revoked(self.watermark_of(principal), generation);
        if !decision.1 {
            self.record_refusal(principal, generation, "revoked", origin, counters);
        }
        decision
    }

    fn unreadable(
        &self,
        principal: Principal,
        generation: Generation,
        origin: UpdateOrigin,
        counters: &SnapshotCounters,
    ) -> (Option<Watermark>, bool) {
        counters.record_unreadable(principal, generation, origin);
        let decision = accept_unreadable(self.watermark_of(principal), generation);
        if !decision.1 {
            self.record_refusal(principal, generation, "unreadable", origin, counters);
        }
        decision
    }

    /// Both ingress paths obtain their decision and its evidence together.
    fn record_refusal(
        &self,
        principal: Principal,
        generation: Generation,
        kind: &'static str,
        origin: UpdateOrigin,
        counters: &SnapshotCounters,
    ) {
        counters.refused_updates.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            %principal,
            offered = generation.0,
            retained = ?self.watermark_of(principal),
            origin = origin.name(),
            kind,
            "snapshot update refused; previous resolution retained"
        );
    }

    /// Record a resolution, replacing whatever this principal held.
    ///
    /// The single write path: index bookkeeping cannot be skipped because
    /// there is nowhere else to write.
    fn insert(&mut self, principal: Principal, resolution: Resolution) {
        self.reading.remove(&principal);
        if matches!(resolution, Resolution::Negative { .. }) {
            self.answered(principal);
        }
        if let Some(previous) = self.by_principal.insert(principal, resolution) {
            self.forget(principal, previous);
        }
        match resolution {
            Resolution::Present { deadline, .. } => {
                self.present.insert((deadline, principal));
            }
            Resolution::Negative {
                deadline,
                next_refetch,
                ..
            } => {
                self.negative.insert((deadline, principal));
                self.refetch.insert((next_refetch, principal));
            }
        }
    }

    /// Push a negative principal's next attempt out, after a failed refetch.
    ///
    /// The one in-place edit the manager makes to a resolution. It moves `next_refetch` only,
    /// never `deadline`, so it changes when the retry fires and never whether
    /// the instance is ready.
    fn back_off(&mut self, principal: Principal, retry_at: jiff::Timestamp) {
        let Some(Resolution::Negative { next_refetch, .. }) = self.by_principal.get_mut(&principal)
        else {
            return;
        };
        let previous = std::mem::replace(next_refetch, retry_at);
        self.refetch.remove(&(previous, principal));
        self.refetch.insert((retry_at, principal));
    }

    /// Drop a superseded resolution's index entries.
    fn forget(&mut self, principal: Principal, resolution: Resolution) {
        match resolution {
            Resolution::Present { deadline, .. } => {
                self.present.remove(&(deadline, principal));
            }
            Resolution::Negative {
                deadline,
                next_refetch,
                ..
            } => {
                self.negative.remove(&(deadline, principal));
                self.refetch.remove(&(next_refetch, principal));
            }
        }
    }

    /// Drop deadline entries that `now` has passed, so the live sets hold
    /// exactly the still-valid resolutions.
    ///
    /// Amortized O(1) per entry: each is drained at most once per insert.
    fn expire_through(&mut self, now: jiff::Timestamp) {
        // Pop the expired front, rather than splitting the set. `split_off`
        // reads naturally but rebuilds the collection on *every* call even
        // when nothing has expired, which is O(N) per query — and since the
        // sweep queries once per completed fetch, that reintroduces exactly
        // the quadratic this change exists to remove. Peeking the front is
        // O(1) when nothing is due, and each entry is popped at most once per
        // insert.
        for set in [&mut self.present, &mut self.negative] {
            while let Some((deadline, _)) = set.first() {
                if *deadline > now {
                    break;
                }
                set.pop_first();
            }
        }
    }

    /// Principals with no currently valid resolution.
    ///
    /// Readiness is derived from this rather than computed beside it: a
    /// separate predicate could drift from the gauge an operator reads,
    /// leaving `ready` false with `unresolved` at zero and nothing to explain.
    fn unresolved(&mut self, now: jiff::Timestamp) -> usize {
        self.expire_through(now);
        self.tracked.len() - self.present.len() - self.negative.len()
    }

    /// How long until the earliest resolution lapses — when readiness could
    /// next change on its own.
    fn next_readiness_check(&mut self, now: jiff::Timestamp) -> std::time::Duration {
        self.expire_through(now);
        let earliest = match (self.present.first(), self.negative.first()) {
            (Some((a, _)), Some((b, _))) => Some((*a).min(*b)),
            (Some((only, _)), None) | (None, Some((only, _))) => Some(*only),
            (None, None) => None,
        };
        earliest.map_or(IDLE_WAKEUP, |deadline| until(deadline, now))
    }

    /// How long until the control plane next has work, when nothing is running
    /// beside the loop: a live positive lapsing, or a negative or a retry
    /// becoming due.
    fn next_control_wakeup(&mut self, now: jiff::Timestamp) -> std::time::Duration {
        self.expire_through(now);
        let earliest = match (self.present.first(), self.refetch.first()) {
            (Some((a, _)), Some((b, _))) => Some((*a).min(*b)),
            (Some((only, _)), None) | (None, Some((only, _))) => Some(*only),
            (None, None) => None,
        };
        let wakeup = earliest.map_or(IDLE_WAKEUP, |deadline| until(deadline, now));
        self.retry_queue.first().map_or(wakeup, |&(at, _)| {
            wakeup.min(at.saturating_duration_since(Instant::now()))
        })
    }

    /// Principals the full refresh should cover: everything tracked whose
    /// resolution is not negative.
    ///
    /// Negatives are excluded because they already have a schedule of their
    /// own — [`Self::due_for_refetch`], on the TTL their kind carries. Sweeping
    /// them as well fetched every tombstone twice per cycle for nothing (GL-52).
    ///
    /// Principals owed a retry are excluded for the same reason, and so that
    /// one cannot hold every sweep at `fetch_timeout` (GH-106).
    ///
    /// Principals with *no* resolution and no retry stay in: that is the
    /// initial load, and every principal discovery has just added.
    ///
    /// Ordered, so a sweep visits principals the same way twice running.
    fn due_for_sweep(&self) -> Vec<Principal> {
        #[allow(
            clippy::disallowed_methods,
            reason = "sorted below before it is returned, so the hash order never reaches the caller"
        )]
        let mut principals: Vec<Principal> = self
            .tracked
            .iter()
            .filter(|principal| {
                !matches!(
                    self.by_principal.get(principal),
                    Some(Resolution::Negative { .. })
                ) && !self.is_beside(**principal)
            })
            .copied()
            .collect();
        principals.sort_unstable();
        principals
    }

    /// Every tracked principal, ordered — what the lag-recovery path sweeps.
    ///
    /// Deliberately *not* [`Self::due_for_sweep`]. A dropped push is most
    /// likely a reinstatement, Negative → Present, so the principals this
    /// path exists to repair are exactly the ones `due_for_sweep` filters
    /// out. Lag means local resolutions are untrustworthy; filtering by them
    /// would be assuming the answer (GL-52).
    fn all_tracked(&self) -> Vec<Principal> {
        #[allow(
            clippy::disallowed_methods,
            reason = "sorted on the next line before it is returned, so the hash order never reaches the caller"
        )]
        let mut principals: Vec<Principal> = self.tracked.iter().copied().collect();
        principals.sort_unstable();
        principals
    }

    /// Negative principals whose next attempt is due, earliest first, at most
    /// `limit` of them.
    ///
    /// The cap is what keeps a due *population* from becoming one unbounded
    /// await. Before GL-52 every sweep re-armed each negative's deadline, so the
    /// refetch index rarely fired at all; now a catalogue resolved in one
    /// initial load shares a deadline and comes due together. The caller
    /// awaits this batch inline, so an uncapped set would hold the select
    /// loop — and the `tick` arm with it — for the whole population, which is
    /// the arm that carries revocation within `refresh_interval`. Chunking
    /// returns to the loop between waves without losing any: whatever is
    /// still due stays due, and the range is ordered by deadline, so the
    /// earliest go first and nothing starves.
    ///
    fn due_for_refetch(&self, now: jiff::Timestamp, limit: usize) -> Vec<Principal> {
        self.refetch
            .range(..(next_instant(now), Principal(0)))
            .take(limit)
            .map(|(_, principal)| *principal)
            .collect()
    }
}

/// The smallest instant strictly after `now`, so a `..(bound)` range includes
/// everything at or before `now`. Saturates at the representable maximum.
fn next_instant(now: jiff::Timestamp) -> jiff::Timestamp {
    now.checked_add(SignedDuration::from_nanos(1))
        .unwrap_or(jiff::Timestamp::MAX)
}

/// Time remaining until `deadline`, floored at zero for one already passed.
fn until(deadline: jiff::Timestamp, now: jiff::Timestamp) -> std::time::Duration {
    if deadline <= now {
        return std::time::Duration::ZERO;
    }
    u64::try_from(deadline.duration_since(now).as_nanos())
        .map(std::time::Duration::from_nanos)
        .unwrap_or(std::time::Duration::MAX)
}

/// Whether the instance should be in rotation, and why the answer differs by
/// mode (INVARIANTS.md GL-10).
///
/// Under [`TrackedPrincipals::Fixed`] readiness is unchanged: every tracked
/// principal resolved. The set is small and hand-configured, so anything less
/// is a real gap.
///
/// Under [`TrackedPrincipals::All`] that rule inverts into a fault. The set is
/// the whole customer base, so it would hold an instance serving 15,999 of
/// 16,000 principals out of rotation for the one the source cannot answer for
/// — fail-closed correctness masquerading as *un*availability, which is the
/// same error GL-10 exists to prevent, pointed the other way. Per-principal
/// admissibility does not need readiness to enforce it: the map already denies
/// fail-closed for anything unresolved.
///
/// So under `All`, unready means **every** tracked principal is unresolved —
/// the point at which the instance can serve nobody and belongs out of
/// rotation. That still catches the case that matters (a source unreachable
/// long enough for snapshots to lapse), and it degenerates correctly for an
/// empty catalogue: an instance tracking nobody is healthy, not broken. That
/// is true only once the source has answered an enumeration. Before then an
/// empty set is the failure itself, and the instance stays unready (GH-121).
///
/// Both readings come from the same pass that sets the `unresolved` gauge, so
/// the bit and the number cannot drift.
fn ready_now(
    mode: &TrackedPrincipals,
    outstanding: usize,
    tracked: usize,
    catalogue_answered: bool,
) -> bool {
    match mode {
        TrackedPrincipals::Fixed(_) => outstanding == 0,
        TrackedPrincipals::All { .. } if tracked == 0 => catalogue_answered,
        TrackedPrincipals::All { .. } => outstanding < tracked,
    }
}

fn update_ready(
    ready: &watch::Sender<bool>,
    resolutions: &mut Resolutions,
    clock: &Arc<dyn Clock>,
    counters: &SnapshotCounters,
    mode: &TrackedPrincipals,
) {
    let outstanding = resolutions.unresolved(clock.now());
    counters.set_unresolved(outstanding as u64);
    let now_ready = ready_now(
        mode,
        outstanding,
        resolutions.tracked.len(),
        resolutions.catalogue_answered,
    );
    // Readiness transitions are the operator-visible half of INVARIANTS GL-10;
    // report the edges, not every recomputation.
    if ready.borrow().ne(&now_ready) {
        tracing::info!(ready = now_ready, "snapshot readiness changed");
    }
    crate::signal(ready, now_ready, "snapshot-manager readiness");
}

fn after_std(now: jiff::Timestamp, duration: std::time::Duration) -> jiff::Timestamp {
    let nanos = i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX);
    now.checked_add(SignedDuration::from_nanos(nanos))
        .unwrap_or(jiff::Timestamp::MAX)
}

/// Which negative TTL a resolution takes.
///
/// The distinction is the source's answer, not this instance's memory. An
/// earlier cut of GL-52 keyed the TTL on the merged generation, reasoning that
/// `Some(_)` meant "once served, now withdrawn". It does not: a principal the
/// instance has served resolves `Unknown` whenever the source's row is merely
/// *absent* — a store rebuilding after restart, a lagging replica, a failover
/// — and that inherited the hour-long reinstatement TTL. Combined with the
/// sweep no longer covering negatives, a transient absence blackholed a live
/// principal until `revoked_ttl`, with readiness still reporting healthy
/// because a negative counts as resolved.
///
/// A tombstone is a statement the source published; an absence is not, and
/// neither is a row that does not decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NegativeKind {
    /// The source published a revocation tombstone. Durable, and undone only
    /// by an operator reinstating the account, so it takes `revoked_ttl`.
    Revoked,
    /// The source has no row for this principal. May be a signup in flight or
    /// a source that has not finished coming up, so it takes `unknown_ttl`.
    Unknown,
    /// The source has a row that does not decode. A repair or an upgrade may
    /// come at any moment, so it takes `unknown_ttl`.
    Unreadable,
}

/// When a negative resolution should next be rechecked.
///
/// Keyed on [`NegativeKind`] — what the *source* answered — never on the
/// generation this instance happens to remember (GL-52).
fn negative_deadline(
    now: jiff::Timestamp,
    config: &SnapshotManagerConfig,
    kind: NegativeKind,
) -> jiff::Timestamp {
    let ttl = match kind {
        NegativeKind::Revoked => config.revoked_ttl,
        NegativeKind::Unknown | NegativeKind::Unreadable => config.unknown_ttl,
    };
    now.checked_add(ttl).unwrap_or(jiff::Timestamp::MAX)
}

/// The source's answer, or the bound it did not answer within. The inner
/// result is the source's; the outer one says whether it arrived at all.
type Fetched = Result<Result<SnapshotResolution, StoreError>, tokio::time::error::Elapsed>;

/// One set of source reads under a concurrency bound. Dropping it aborts
/// whatever is in flight.
///
/// Abandoning a fetch at `fetch_timeout` — rather than the task holding a
/// future that never resolves — is what lets the set finish (GL-103).
struct Fetches {
    source: Arc<dyn SnapshotSource>,
    bound: std::time::Duration,
    pending: std::vec::IntoIter<SnapshotRefresh>,
    tasks: JoinSet<Refreshed<Fetched>>,
    results: Vec<Refreshed<Fetched>>,
}

impl Fetches {
    fn start(
        source: &Arc<dyn SnapshotSource>,
        config: &SnapshotManagerConfig,
        reads: Vec<SnapshotRefresh>,
    ) -> Self {
        let mut fetches = Fetches {
            source: Arc::clone(source),
            bound: config.fetch_timeout,
            results: Vec::with_capacity(reads.len()),
            pending: reads.into_iter(),
            tasks: JoinSet::new(),
        };
        for _ in 0..config.max_concurrent_fetches {
            fetches.spawn_next();
        }
        fetches
    }

    fn spawn_next(&mut self) {
        let Some(read) = self.pending.next() else {
            return;
        };
        let source = Arc::clone(&self.source);
        let bound = self.bound;
        let principal = read.principal();
        self.tasks.spawn(async move {
            read.fetch(|| tokio::time::timeout(bound, source.snapshot(principal)))
                .await
        });
    }

    /// Wait until every read has finished. Cancel-safe: nothing is awaited
    /// between taking a result and keeping it.
    async fn complete(&mut self) {
        while let Some(joined) = self.tasks.join_next().await {
            match joined {
                Ok(result) => self.results.push(result),
                // A fetch task that panicked leaves its principal simply
                // absent from the results, indistinguishable from one that
                // failed cleanly — so the panic itself must be said out loud.
                Err(error) => tracing::error!(%error, "snapshot fetch task died"),
            }
            self.spawn_next();
        }
    }
}

/// The generation a resolution names, and what kind of statement it is. An
/// absence names none.
fn versioned(resolution: &SnapshotResolution) -> Option<(Generation, &'static str)> {
    match resolution {
        SnapshotResolution::Present(snapshot) => Some((snapshot.generation, "positive")),
        SnapshotResolution::Revoked { generation } => Some((*generation, "revoked")),
        SnapshotResolution::Unreadable { generation } => Some((*generation, "unreadable")),
        SnapshotResolution::Unknown => None,
    }
}

/// Pushes that arrived while a read was in flight, reduced to what can still
/// affect its answer: the newest versioned one and the last absence, in arrival
/// order. Applying these has the effect of applying every push held.
#[derive(Debug, Default)]
struct Overtaking(Vec<SnapshotResolution>);

impl Overtaking {
    /// Hold one more push. Returns whichever push no longer matters, if any,
    /// and whether generation ordering refused it rather than replaced it.
    fn hold(&mut self, push: SnapshotResolution) -> Option<(SnapshotResolution, bool)> {
        let Some((generation, _)) = versioned(&push) else {
            self.0.retain(|held| versioned(held).is_some());
            self.0.push(push);
            return None;
        };
        let newest = self.0.iter().enumerate().find_map(|(index, held)| {
            versioned(held).map(|(held_generation, _)| (index, held_generation))
        });
        let Some((index, held_generation)) = newest else {
            self.0.push(push);
            return None;
        };
        let revoked = |resolution: &SnapshotResolution| {
            matches!(resolution, SnapshotResolution::Revoked { .. })
        };
        if generation < held_generation
            || (generation == held_generation && revoked(&self.0[index]) && !revoked(&push))
        {
            return Some((push, true));
        }
        let replaced = self.0.remove(index);
        self.0.push(push);
        Some((replaced, false))
    }
}

/// Order one pushed or held resolution against what the principal holds, record
/// it if it is accepted, and return what to publish.
fn apply_push(
    resolutions: &mut Resolutions,
    slots: &Arc<SlotRegistry>,
    now: jiff::Timestamp,
    config: &SnapshotManagerConfig,
    principal: Principal,
    resolution: SnapshotResolution,
    counters: &SnapshotCounters,
) -> Option<PublishableSnapshotUpdate> {
    let ((watermark, accepted), kind, revoked) = match resolution {
        SnapshotResolution::Present(snapshot) => {
            if !resolutions.accepts_positive(
                principal,
                snapshot.generation,
                UpdateOrigin::Push,
                counters,
            ) {
                return None;
            }
            let slot = slots.slot(snapshot.account_id);
            resolutions.insert(
                principal,
                Resolution::Present {
                    deadline: snapshot.valid_until,
                    generation: snapshot.generation,
                },
            );
            return Some(PublishableSnapshotUpdate::Present {
                principal,
                snapshot,
                lease: slot,
            });
        }
        SnapshotResolution::Revoked { generation } => (
            resolutions.revocation(principal, generation, UpdateOrigin::Push, counters),
            NegativeKind::Revoked,
            Some(generation),
        ),
        SnapshotResolution::Unknown => (
            accept_unknown(resolutions.watermark_of(principal)),
            NegativeKind::Unknown,
            None,
        ),
        SnapshotResolution::Unreadable { generation } => (
            resolutions.unreadable(principal, generation, UpdateOrigin::Push, counters),
            NegativeKind::Unreadable,
            None,
        ),
    };
    if !accepted {
        return None;
    }
    let until = negative_deadline(now, config, kind);
    resolutions.insert(
        principal,
        Resolution::Negative {
            deadline: until,
            next_refetch: until,
            watermark,
        },
    );
    Some(match revoked {
        Some(generation) => PublishableSnapshotUpdate::Revoked {
            principal,
            until,
            generation,
        },
        None => PublishableSnapshotUpdate::Unknown { principal, until },
    })
}

/// Apply what arrived during a read on top of its answer, and return the one
/// update to publish for both, so nothing a push has superseded is ever
/// visible.
///
/// A held positive advances only an answer that is itself a snapshot: a push is
/// authority only for a principal already held (GL-15). Over any other answer a
/// newer positive instead has the principal read again at once.
#[allow(
    clippy::too_many_arguments,
    reason = "one read's answer and the state it applies to"
)]
fn apply_overtaking(
    held: Overtaking,
    answered_present: bool,
    mut update: PublishableSnapshotUpdate,
    resolutions: &mut Resolutions,
    slots: &Arc<SlotRegistry>,
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    principal: Principal,
    counters: &SnapshotCounters,
) -> PublishableSnapshotUpdate {
    for push in held.0 {
        match &push {
            SnapshotResolution::Present(snapshot) if !answered_present => {
                if resolutions.accepts_positive(
                    principal,
                    snapshot.generation,
                    UpdateOrigin::Push,
                    counters,
                ) {
                    resolutions.back_off(principal, clock.now());
                }
            }
            _ => {
                if let Some(newer) = apply_push(
                    resolutions,
                    slots,
                    clock.now(),
                    config,
                    principal,
                    push,
                    counters,
                ) {
                    update = newer;
                }
            }
        }
    }
    update
}

/// Start the next batch of retries and negative rechecks that are due, if any.
fn start_beside(
    source: &Arc<dyn SnapshotSource>,
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    resolutions: &mut Resolutions,
    ready: &watch::Sender<bool>,
    counters: &SnapshotCounters,
) -> Option<Beside> {
    let limit = config.max_concurrent_fetches.min(resolutions.capacity());
    let due = resolutions.due_beside(clock.now(), limit);
    if due.is_empty() {
        return None;
    }
    let reads = reserve_reads(clock, config, &due, resolutions, ready, counters)?;
    resolutions.begin_reads(&due);
    Some(Beside {
        fetches: Fetches::start(source, config, reads),
        principals: due,
    })
}

/// Whose reads are being applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pass {
    /// A refresh the loop waits for: no resolution changed while it ran.
    Inline,
    /// Retries and negative rechecks running beside the loop. A read is dropped
    /// if a resolution was recorded while it ran; pushes that could not be
    /// applied meanwhile are applied on top of it.
    Beside,
}

/// The reads running beside the loop, and who they are for.
struct Beside {
    principals: Vec<Principal>,
    fetches: Fetches,
}

/// Refresh a set of principals with bounded concurrency, then apply every
/// positive and negative result in one logical map write. A shutdown signal
/// aborts outstanding source futures immediately.
#[allow(
    clippy::too_many_arguments,
    reason = "one refresh pass's inputs, owned by the enclosing task; a parameter struct would rename that task's state"
)]
async fn refresh_all_cancellable(
    source: &Arc<dyn SnapshotSource>,
    slots: &Arc<SlotRegistry>,
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    principals: &[Principal],
    resolutions: &mut Resolutions,
    shutdown: &mut watch::Receiver<bool>,
    ready: &watch::Sender<bool>,
    counters: &SnapshotCounters,
) -> Option<()> {
    for principals in principals.chunks(resolutions.capacity()) {
        refresh_chunk_cancellable(
            source,
            slots,
            clock,
            config,
            principals,
            resolutions,
            shutdown,
            ready,
            counters,
        )
        .await?;
    }
    Some(())
}

/// Reserve the reads for one batch. A refused reservation is a failed read for
/// every principal in it, and yields nothing to fetch.
fn reserve_reads(
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    principals: &[Principal],
    resolutions: &mut Resolutions,
    ready: &watch::Sender<bool>,
    counters: &SnapshotCounters,
) -> Option<Vec<SnapshotRefresh>> {
    let reads = match resolutions.prepare_refreshes(principals, counters) {
        Ok(batch) => batch.reads,
        Err(error) => {
            counters
                .publication_failures
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%error, "snapshot refresh reservation failed; principals retry with backoff");
            let retry_at = after_std(clock.now(), config.retry_backoff);
            for &principal in principals {
                resolutions.fetch_failed(principal);
                resolutions.back_off(principal, retry_at);
            }
            return None;
        }
    };
    // Eviction changes readiness before source I/O, even if the source hangs.
    update_ready(ready, resolutions, clock, counters, &config.principals);
    Some(reads)
}

// One refresh pass's inputs, threaded rather than bundled: the enclosing task
// owns them all and hands each chunk the same set, so a parameter struct would
// be a second name for that task's state.
#[allow(
    clippy::too_many_arguments,
    reason = "each chunk takes the same set the enclosing pass owns"
)]
async fn refresh_chunk_cancellable(
    source: &Arc<dyn SnapshotSource>,
    slots: &Arc<SlotRegistry>,
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    principals: &[Principal],
    resolutions: &mut Resolutions,
    shutdown: &mut watch::Receiver<bool>,
    ready: &watch::Sender<bool>,
    counters: &SnapshotCounters,
) -> Option<()> {
    let Some(reads) = reserve_reads(clock, config, principals, resolutions, ready, counters) else {
        return Some(());
    };
    let mut fetches = Fetches::start(source, config, reads);
    loop {
        // A source future may hang indefinitely. Keep readiness tied to the
        // actual resolution deadlines even while this sweep is in flight.
        let readiness_check = tokio::time::sleep(resolutions.next_readiness_check(clock.now()));
        tokio::pin!(readiness_check);
        tokio::select! {
            () = fetches.complete() => break,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return None;
                }
            }
            _ = &mut readiness_check => {
                update_ready(ready, resolutions, clock, counters, &config.principals);
            }
        }
    }
    apply_fetches(
        slots,
        clock,
        config,
        principals,
        fetches.results,
        Pass::Inline,
        resolutions,
        counters,
    );
    Some(())
}

/// Turn finished reads into resolutions and one logical map write, and
/// schedule whatever the source did not answer.
#[allow(
    clippy::too_many_arguments,
    reason = "one batch's inputs, owned by the enclosing task"
)]
fn apply_fetches(
    slots: &Arc<SlotRegistry>,
    clock: &Arc<dyn Clock>,
    config: &SnapshotManagerConfig,
    principals: &[Principal],
    results: Vec<Refreshed<Fetched>>,
    pass: Pass,
    resolutions: &mut Resolutions,
    counters: &SnapshotCounters,
) {
    // The principals whose read from this batch still counts, with whatever
    // was pushed for them while it ran.
    let mut overtaken: HashMap<Principal, Overtaking> = principals
        .iter()
        .filter_map(|&principal| {
            let held = match pass {
                Pass::Inline => Some(Overtaking::default()),
                Pass::Beside => resolutions.claim_read(principal),
            };
            held.map(|held| (principal, held))
        })
        .collect();
    let live: Vec<Principal> = principals
        .iter()
        .copied()
        .filter(|principal| overtaken.contains_key(principal))
        .collect();
    let mut updates = Vec::with_capacity(results.len());
    let mut answered = HashSet::with_capacity(results.len());
    let mut completed = HashSet::with_capacity(results.len());
    for read in results {
        let principal = read.principal();
        let update = read.filter_map(|result| {
            // One attempt per principal per pass, counted whatever the outcome:
            // an attempt rate that has gone to zero is itself the signal that the
            // refresh loop has stopped.
            counters.record_attempt();
            if !overtaken.contains_key(&principal) {
                return None;
            }
            // Unwrap the bound before the source's own answer, so every arm below
            // reads exactly as it did when a fetch could only succeed or fail.
            // Left out of `completed` like a refusal, which is what re-arms
            // `next_refetch` and puts this principal behind the backoff rather
            // than into a zero-delay refetch loop against a slow source.
            let Ok(result) = result else {
                counters.record_timeout();
                tracing::warn!(
                    %principal,
                    timeout_ms = config.fetch_timeout.as_millis(),
                    "snapshot fetch abandoned at its bound; principal keeps its \
                     previous resolution and retries with backoff"
                );
                return None;
            };
            if result.is_ok() {
                answered.insert(principal);
                resolutions.answered(principal);
            }
            let present = matches!(result, Ok(SnapshotResolution::Present(_)));
            let update = match result {
                Ok(SnapshotResolution::Present(snapshot)) => {
                    // Delivered before generation acceptance: an unchanged
                    // generation is the ordinary answer, and the ledger moves
                    // without one. Only an ordered observation can be applied
                    // outside a publication — see `BudgetView::supersedes`.
                    if let Some(view) = snapshot.budget
                        && view.consumed.is_some()
                        && !slots.slot(snapshot.account_id).observe_budget(view)
                    {
                        counters.record_refused_observation();
                        tracing::debug!(
                            %principal,
                            account = %snapshot.account_id,
                            "budget observation older than the one held; keeping the newer one"
                        );
                    }
                    if !resolutions.accepts_positive(
                        principal,
                        snapshot.generation,
                        UpdateOrigin::Refresh,
                        counters,
                    ) {
                        // Keep refusals/no-ops out of completed: it rearms a
                        // negative's retry backoff, never its validity deadline.
                        return None;
                    }
                    completed.insert(principal);
                    let slot = slots.slot(snapshot.account_id);
                    resolutions.insert(
                        principal,
                        Resolution::Present {
                            deadline: snapshot.valid_until,
                            generation: snapshot.generation,
                        },
                    );
                    Some(PublishableSnapshotUpdate::Present {
                        principal,
                        snapshot,
                        lease: slot,
                    })
                }
                Ok(SnapshotResolution::Revoked {
                    generation: incoming,
                }) => {
                    let now = clock.now();
                    let (watermark, accepted) = resolutions.revocation(
                        principal,
                        incoming,
                        UpdateOrigin::Refresh,
                        counters,
                    );
                    if !accepted {
                        // Refused answers still drive the bounded retry schedule.
                        return None;
                    }
                    let until = negative_deadline(now, config, NegativeKind::Revoked);
                    completed.insert(principal);
                    resolutions.insert(
                        principal,
                        Resolution::Negative {
                            deadline: until,
                            next_refetch: until,
                            watermark,
                        },
                    );
                    Some(PublishableSnapshotUpdate::Revoked {
                        principal,
                        until,
                        generation: incoming,
                    })
                }
                Ok(SnapshotResolution::Unknown) => {
                    completed.insert(principal);
                    let now = clock.now();
                    // The watermark passes through untouched. The source said
                    // nothing about any generation, so there is nothing here to
                    // raise or re-tag -- and re-tagging it as a revocation is what
                    // stranded the principal at its own generation (GL-53).
                    let (watermark, _) = accept_unknown(resolutions.watermark_of(principal));
                    let until = negative_deadline(now, config, NegativeKind::Unknown);
                    resolutions.insert(
                        principal,
                        Resolution::Negative {
                            deadline: until,
                            next_refetch: until,
                            watermark,
                        },
                    );
                    Some(PublishableSnapshotUpdate::Unknown { principal, until })
                }
                // Withdrawn like an absence, and unlike one it names a
                // generation: whatever is older is refused from here on. The
                // map is told the principal is unknown, which denies and
                // asserts nothing about the generation being dead.
                Ok(SnapshotResolution::Unreadable { generation }) => {
                    let now = clock.now();
                    let (watermark, accepted) = resolutions.unreadable(
                        principal,
                        generation,
                        UpdateOrigin::Refresh,
                        counters,
                    );
                    if !accepted {
                        return None;
                    }
                    let until = negative_deadline(now, config, NegativeKind::Unreadable);
                    completed.insert(principal);
                    resolutions.insert(
                        principal,
                        Resolution::Negative {
                            deadline: until,
                            next_refetch: until,
                            watermark,
                        },
                    );
                    Some(PublishableSnapshotUpdate::Unknown { principal, until })
                }
                // The principal keeps whatever resolution it already had and
                // stays pending for the next sweep. Without this event a source
                // that is down looks exactly like one with nothing to say.
                Err(error) => {
                    counters.record_failure();
                    tracing::warn!(
                        %principal,
                        %error,
                        "snapshot fetch failed; principal keeps its previous resolution"
                    );
                    None
                }
            }?;
            let held = overtaken.remove(&principal)?;
            Some(apply_overtaking(
                held,
                present,
                update,
                resolutions,
                slots,
                clock,
                config,
                principal,
                counters,
            ))
        });
        if let Some(update) = update {
            updates.push(update);
        }
    }
    // A timeout, a source error and a dead task all leave the principal
    // unanswered, and each is retried on its own schedule.
    for &principal in &live {
        if !answered.contains(&principal) {
            resolutions.fetch_failed(principal);
            // A push arrived during the read that failed: try again at once.
            if overtaken
                .get(&principal)
                .is_some_and(|held| !held.0.is_empty())
            {
                resolutions.hurry(principal);
            }
        }
    }
    if !updates.is_empty() {
        for principal in
            resolutions.publish(Publications::Refreshed(updates), clock.now(), counters)
        {
            completed.remove(&principal);
        }
    }
    if pass == Pass::Beside {
        // A negative whose recheck did not settle it waits out the backoff,
        // which moves its next attempt and never its validity deadline.
        let retry_at = after_std(clock.now(), config.retry_backoff);
        for principal in live {
            if !completed.contains(&principal) {
                resolutions.back_off(principal, retry_at);
            }
        }
    }
}

/// Re-enumerate the tracked set.
///
/// A source that cannot enumerate (`Ok(None)`) leaves the set alone — that is
/// the configured-set behaviour, not an empty catalogue. A source that *fails*
/// also leaves it alone, but counts as a refresh failure, because an instance
/// quietly narrowing to nothing on a transient error would deny every request
/// while reporting itself perfectly healthy (GL-48).
/// Returns `None` when shutdown was observed while the source was
/// enumerating, which the caller must treat as "stop", exactly as it treats
/// the same answer from [`refresh_all_cancellable`].
///
/// Racing it matters because no snapshot-source call carries a wall-clock
/// timeout — the manager bounds them by cancellation instead — so this was
/// the one loop-body await a hung source could park indefinitely. Same defect
/// as issue GL-78 in the lease manager, found in this crate's other background
/// loop while fixing that one.
async fn discover(
    source: &Arc<dyn SnapshotSource>,
    resolutions: &mut Resolutions,
    counters: &SnapshotCounters,
    config: &SnapshotManagerConfig,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<()> {
    // Bounded as well as raced. The shutdown race means a wedged enumeration
    // cannot hold shutdown open, but nothing else escaped it: during ordinary
    // operation the loop stayed parked here, stopped sweeping, and never
    // recovered — the same shape GL-103 fixed for fetches, on the one source
    // call it did not cover (GL-59).
    //
    // Both awaits carry the bound. The second is the spurious-wake path: a
    // watch change that is not a shutdown falls through to a fresh call, and
    // leaving that one bare would have kept the trap open for exactly the
    // wake-up that is not shutting anything down.
    let enumerate = || tokio::time::timeout(config.enumeration_timeout, source.principals());
    let enumerated = tokio::select! {
        enumerated = enumerate() => enumerated,
        changed = shutdown.changed() => {
            if changed.is_err() || *shutdown.borrow() {
                tracing::debug!("shutdown observed during principal enumeration");
                return None;
            }
            enumerate().await
        }
    };
    let Ok(enumerated) = enumerated else {
        // Counted as a discovery failure, because the consequence is the same
        // one GL-48 names: the tracked set is frozen, everything already known
        // keeps being refreshed, and nothing new is ever discovered. The event
        // says which of the two it was.
        counters.record_discovery_failure();
        tracing::warn!(
            timeout_ms = config.enumeration_timeout.as_millis(),
            "principal enumeration abandoned at its bound; keeping the current set"
        );
        return Some(());
    };
    match enumerated {
        Ok(Some(discovered)) => resolutions.retain(discovered.into_iter().collect()),
        // Cannot enumerate: keep the configured set. Deliberately not the same
        // as an empty catalogue, which would mean "forget everyone".
        Ok(None) => resolutions.catalogue_unsupported(),
        Err(error) => {
            counters.record_discovery_failure();
            tracing::warn!(%error, "principal enumeration failed; keeping the current set");
        }
    }
    Some(())
}

// The task entry point: every argument is a handle the loop must own for its
// lifetime, and they are already assembled once by `spawn`.
#[allow(
    clippy::too_many_arguments,
    reason = "task entry point: every argument is a handle the loop owns for its lifetime, assembled once by spawn"
)]
async fn run(
    source: Arc<dyn SnapshotSource>,
    map: Arc<dyn SnapshotMap>,
    slots: Arc<SlotRegistry>,
    clock: Arc<dyn Clock>,
    config: SnapshotManagerConfig,
    mut shutdown: watch::Receiver<bool>,
    readiness: crate::task_health::TaskHealth,
    counters: Arc<SnapshotCounters>,
) {
    let ready = readiness.sender();
    let mut updates = source.subscribe();
    let mut resolutions = Resolutions::publishing(
        config.principals.initial().iter().copied(),
        Arc::clone(&map),
        Arc::clone(&slots),
    )
    .paced(config.retry_backoff, config.refresh_interval);

    // Discover before the initial load, so a stateless instance starts from
    // the real set rather than its (usually empty) seed. Enumeration failure
    // is not fatal: every refresh enumerates again, and the seed keeps the
    // instance serving whatever it was told about meanwhile.
    if config.principals.discovers()
        && discover(&source, &mut resolutions, &counters, &config, &mut shutdown)
            .await
            .is_none()
    {
        return;
    }

    // Initial load: one pass over everything tracked. The map denies (fail
    // closed) for whatever it leaves unresolved, which is retried beside the
    // loop below. Waiting here for every principal would hold refresh and push
    // handling back from all of them on account of one (GH-106).
    let initial = resolutions.all_tracked();
    if refresh_all_cancellable(
        &source,
        &slots,
        &clock,
        &config,
        &initial,
        &mut resolutions,
        &mut shutdown,
        ready,
        &counters,
    )
    .await
    .is_none()
    {
        return;
    }
    update_ready(
        ready,
        &mut resolutions,
        &clock,
        &counters,
        &config.principals,
    );

    let mut tick = tokio::time::interval(config.refresh_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.reset(); // the initial load already counts as a refresh
    let mut updates_closed = false;
    // Retries and negative rechecks, one batch at a time, polled by the loop
    // so that a slow one holds up nothing else.
    let mut beside: Option<Beside> = None;
    loop {
        if *shutdown.borrow() {
            return;
        }
        // Started here rather than when the timer fires, which a stream of
        // pushes arriving faster than it could hold off indefinitely.
        if beside.is_none() {
            beside = start_beside(&source, &clock, &config, &mut resolutions, ready, &counters);
        }
        // While a batch is running nothing more can start, so only a lapsing
        // resolution is worth waking for.
        let control_wakeup = tokio::time::sleep(if beside.is_some() {
            resolutions.next_readiness_check(clock.now())
        } else {
            resolutions.next_control_wakeup(clock.now())
        });
        tokio::pin!(control_wakeup);
        tokio::select! {
            push = updates.recv(), if !updates_closed => match push {
                Ok(push) => {
                    // Under discovery every push is ours: a push for a
                    // principal we have not enumerated yet *is* the discovery,
                    // and dropping it was how a newly provisioned customer
                    // stayed invisible until a restart (GL-48).
                    if config.principals.discovers() {
                        resolutions.track(push.principal);
                    }
                    if resolutions.is_tracked(push.principal) {
                        if resolutions.needs_refresh(push.principal) {
                            // Never read here: a source that does not answer
                            // for one principal would hold the loop, and with
                            // it every other principal's pushes (GL-10).
                            if resolutions.is_beside(push.principal) {
                                resolutions.overtake(push.principal, push.resolution, &counters);
                            } else {
                                resolutions.read_beside(push.principal);
                                update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
                            }
                            continue;
                        }

                        let now = clock.now();
                        let Some(update) = apply_push(
                            &mut resolutions, &slots, now, &config, push.principal,
                            push.resolution, &counters,
                        ) else {
                            continue;
                        };
                        resolutions.publish(Publications::Push(vec![update]), now, &counters);
                        update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
                    }
                }
                // Lagged: missed pushes — refetch everything rather than
                // guess what was dropped. Not `due_for_sweep`:
                // a dropped reinstatement leaves a stale Negative behind, and
                // that is the one thing a filtered sweep would never revisit.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let dropped = resolutions.recover_from_lag();
                    if refresh_all_cancellable(
                        &source, &slots, &clock, &config, &dropped,
                        &mut resolutions, &mut shutdown,
                        ready,
                        &counters,
                    ).await.is_none() {
                        return;
                    }
                    update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
                }
                // Push stream gone (e.g. HTTP transport): periodic refresh
                // remains the freshness path.
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    updates_closed = true;
                }
            },
            _ = tick.tick() => {
                // Re-enumerate first: the sweep should cover principals added
                // since the last one, and stop covering any the source has
                // dropped. Over HTTP this is the only propagation path there
                // is, because `subscribe` is a closed channel.
                if config.principals.discovers()
                    && discover(&source, &mut resolutions, &counters, &config, &mut shutdown)
                        .await
                        .is_none()
                {
                    return;
                }
                if refresh_all_cancellable(
                    &source, &slots, &clock, &config, &resolutions.due_for_sweep(),
                    &mut resolutions, &mut shutdown,
                    ready,
                    &counters,
                ).await.is_none() {
                    return;
                }
                update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
            }
            () = async {
                match beside.as_mut() {
                    Some(batch) => batch.fetches.complete().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some(batch) = beside.take() {
                    apply_fetches(
                        &slots, &clock, &config, &batch.principals, batch.fetches.results,
                        Pass::Beside, &mut resolutions, &counters,
                    );
                    update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
                }
            }
            _ = &mut control_wakeup => {
                // A lapsed resolution changes readiness; work that came due
                // starts at the top of the loop.
                update_ready(ready, &mut resolutions, &clock, &counters, &config.principals);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn t(seconds: i64) -> jiff::Timestamp {
        jiff::Timestamp::from_second(seconds).unwrap()
    }

    /// Publishing and observing is control-plane work, and it must not spend
    /// a request-serving thread's affinity to do it (GL-124).
    ///
    /// `Locality` is handed out on a thread's *first* access from one
    /// process-global counter that never recycles, and every number it hands
    /// out pushes the live request-serving threads one step closer to sharing
    /// a shard. `apply` used to observe its own publication through
    /// `SnapshotMap::get`, which resolves `Locality::current()` — so a control
    /// plane on a thread that serves no requests charged the request path for
    /// its own bookkeeping.
    ///
    /// Asserted against the call the map receives rather than against the
    /// counter. The counter is process-global and every other test in this
    /// binary spends from it concurrently, so a before/after delta is a race;
    /// which affinity the observation *asks for* is a fact about this code.
    #[test]
    fn observing_a_publication_does_not_consume_an_affinity() {
        use std::sync::Mutex;
        use tollgate_admission::{
            AdmissionCounters, ArcSwapSnapshotMap, LeaseSlot, MapEntry, PublicationError,
        };
        use tollgate_core::{
            AccountId, AccountSnapshot, AccountStatus, CostTable, CostUnits, Generation,
            LocalSharding, PermissionBits, PublishableSnapshot, ResolvedLimits,
        };

        /// Records how each read asked, so the distinction this test is about
        /// is visible: `None` is a `get`, which resolves — and therefore may
        /// assign — the calling thread's affinity.
        struct RecordingMap {
            inner: ArcSwapSnapshotMap,
            reads: Mutex<Vec<Option<Locality>>>,
        }

        impl SnapshotMap for RecordingMap {
            fn get(&self, principal: &Principal) -> Option<MapEntry> {
                self.reads
                    .lock()
                    .expect("recording map poisoned")
                    .push(None);
                self.inner.get(principal)
            }
            fn get_at(&self, principal: &Principal, locality: Locality) -> Option<MapEntry> {
                self.reads
                    .lock()
                    .expect("recording map poisoned")
                    .push(Some(locality));
                self.inner.get_at(principal, locality)
            }
            fn counters(&self) -> &Arc<AdmissionCounters> {
                self.inner.counters()
            }
            fn install(
                &self,
                principal: Principal,
                snapshot: Arc<AccountSnapshot>,
                lease: Arc<LeaseSlot>,
            ) -> Result<(), PublicationError> {
                self.inner.install(principal, snapshot, lease)
            }
            fn install_revoked(
                &self,
                principal: Principal,
                until: jiff::Timestamp,
                generation: Generation,
            ) -> Result<(), PublicationError> {
                self.inner.install_revoked(principal, until, generation)
            }
            fn install_unknown(
                &self,
                principal: Principal,
                until: jiff::Timestamp,
            ) -> Result<(), PublicationError> {
                self.inner.install_unknown(principal, until)
            }
            fn remove(&self, principal: &Principal) {
                self.inner.remove(principal);
            }
        }

        let map = Arc::new(RecordingMap {
            inner: ArcSwapSnapshotMap::new(),
            reads: Mutex::new(Vec::new()),
        });
        let (slots, _changes) = SlotRegistry::observed(LocalSharding::SINGLE);
        assert!(
            slots.observes(),
            "an observing registry is what reaches the read under test"
        );
        let publication = Publication {
            map: Arc::clone(&map) as Arc<dyn SnapshotMap>,
            slots,
            support: FleetRateSupport::LockFree,
        };
        let principal = Principal(7);
        let snapshot = PublishableSnapshot::try_new(Arc::new(
            AccountSnapshot::builder(
                AccountId(1),
                Generation(1),
                AccountStatus::Active,
                t(3_600),
                PermissionBits::bit(0),
                ResolvedLimits::new(16),
                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
            )
            .build(),
        ))
        .expect("test snapshot limits are valid");

        publication
            .apply(
                Publications::Push(vec![PublishableSnapshotUpdate::Present {
                    principal,
                    snapshot,
                    lease: LeaseSlot::for_account(AccountId(1)),
                }]),
                t(0),
            )
            .expect("the fixture publishes a well-formed snapshot");

        let reads = map.reads.lock().expect("recording map poisoned").clone();
        assert_eq!(
            reads,
            vec![Some(Locality::OBSERVER)],
            "the publication must observe itself at the observer affinity, never \
             through a read that resolves the calling thread's"
        );
        assert!(
            map.get_at(&principal, Locality::OBSERVER).is_some(),
            "and the publication still landed"
        );
    }

    #[test]
    fn history_reclamation_bounds_resolution_and_deadline_indexes() {
        use std::num::NonZeroUsize;
        use tollgate_admission::ArcSwapSnapshotMap;
        use tollgate_core::LocalSharding;
        let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
            LocalSharding::SINGLE,
            7,
            NonZeroUsize::new(7).unwrap(),
        ));
        let mut resolutions =
            Resolutions::publishing((0..1000).map(Principal), map.clone(), SlotRegistry::new());
        let counters = SnapshotCounters::new();
        for principal in (0..1000).map(Principal) {
            let read = resolutions
                .prepare_refreshes(&[principal], &counters)
                .unwrap()
                .reads
                .pop()
                .unwrap();
            resolutions.insert(
                principal,
                Resolution::Negative {
                    deadline: t(10),
                    next_refetch: t(10),
                    watermark: None,
                },
            );
            assert!(
                resolutions
                    .publish(
                        Publications::Refreshed(vec![read.read(|| {
                            PublishableSnapshotUpdate::Unknown {
                                principal,
                                until: t(10),
                            }
                        })]),
                        t(0),
                        &counters
                    )
                    .is_empty()
            );
            let retained = ((principal.0 + 1) as usize).min(7);
            assert_eq!(resolutions.by_principal.len(), retained);
            assert_eq!(resolutions.negative.len(), retained);
            assert_eq!(resolutions.refetch.len(), retained);
            assert!(resolutions.present.is_empty());
            assert_eq!(map.history_stats().unwrap().retained, retained);
        }
        assert_eq!(resolutions.unresolved(t(0)), 993);
        assert_eq!(counters.snapshot().history_evictions, 993);
        assert_eq!(counters.snapshot().publication_failures, 0);
    }

    /// Reclaiming history removes a principal from the map before any source is
    /// asked about it, so a registry that funds accounts from membership learns
    /// at the same moment that the account has no member left.
    #[test]
    fn a_reclaimed_principal_leaves_the_observed_membership() {
        use std::num::NonZeroUsize;
        use tollgate_admission::ArcSwapSnapshotMap;
        use tollgate_core::{
            AccountId, AccountSnapshot, AccountStatus, CostTable, CostUnits, LocalSharding,
            PermissionBits, PublishableSnapshot, ResolvedLimits,
        };
        let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
            LocalSharding::SINGLE,
            1,
            NonZeroUsize::new(1).unwrap(),
        ));
        let (slots, mut changed) = SlotRegistry::observed(LocalSharding::SINGLE);
        let mut resolutions =
            Resolutions::publishing([Principal(1), Principal(2)], map.clone(), slots.clone());
        let counters = SnapshotCounters::new();
        let read = resolutions
            .prepare_refreshes(&[Principal(1)], &counters)
            .unwrap()
            .reads
            .pop()
            .unwrap();
        let snapshot = PublishableSnapshot::try_new(Arc::new(
            AccountSnapshot::builder(
                AccountId(1),
                Generation(1),
                AccountStatus::Active,
                t(3_600),
                PermissionBits::bit(0),
                ResolvedLimits::new(16),
                Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
            )
            .build(),
        ))
        .unwrap();
        resolutions.insert(
            Principal(1),
            Resolution::Present {
                deadline: t(3_600),
                generation: Generation(1),
            },
        );
        assert!(
            resolutions
                .publish(
                    Publications::Refreshed(vec![read.read(|| {
                        PublishableSnapshotUpdate::Present {
                            principal: Principal(1),
                            snapshot,
                            lease: slots.slot(AccountId(1)),
                        }
                    })]),
                    t(0),
                    &counters
                )
                .is_empty()
        );
        assert_eq!(slots.bindings().len(), 1);
        changed.borrow_and_update();
        slots.drain_changes(t(0));

        resolutions
            .prepare_refreshes(&[Principal(2)], &counters)
            .unwrap();

        assert!(map.get(&Principal(1)).is_none());
        assert!(slots.bindings().is_empty());
        assert!(changed.has_changed().unwrap(), "the supervisor is woken");
        let retired = slots.drain_changes(t(0));
        assert_eq!(retired.len(), 1);
        assert!(!retired[0].eligible(t(0)));
        assert_eq!(resolutions.unresolved(t(0)), 2);
        assert_eq!(counters.snapshot().history_evictions, 1);
    }

    /// One account this host cannot enforce costs nobody else a refresh: it
    /// alone is refused and retried, and what was read beside it is served.
    #[test]
    fn a_snapshot_this_host_cannot_enforce_is_refused_alone() {
        use tollgate_admission::ArcSwapSnapshotMap;
        use tollgate_core::{
            AccountId, AccountSnapshot, AccountStatus, CostTable, CostUnits, LimitScope,
            LocalSharding, PermissionBits, PublishableSnapshot, ResolvedLimits,
        };
        let (served, refused) = (Principal(1), Principal(2));
        let map = Arc::new(ArcSwapSnapshotMap::new());
        let (slots, _changed) = SlotRegistry::observed(LocalSharding::SINGLE);
        let mut resolutions =
            Resolutions::publishing([served, refused], map.clone(), slots.clone());
        resolutions.publication.as_mut().unwrap().support = FleetRateSupport::Unavailable;
        let counters = SnapshotCounters::new();
        let present = |principal: Principal, generation: u64| {
            let limits = if principal == refused {
                ResolvedLimits::new(16)
                    .with_weighted_rate(100, 100)
                    .with_limit_scope(LimitScope::Fleet)
            } else {
                ResolvedLimits::new(16)
            };
            PublishableSnapshotUpdate::Present {
                principal,
                snapshot: PublishableSnapshot::try_new(Arc::new(
                    AccountSnapshot::builder(
                        AccountId(principal.0),
                        Generation(generation),
                        AccountStatus::Active,
                        t(3_600),
                        PermissionBits::bit(0),
                        limits,
                        Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
                    )
                    .build(),
                ))
                .unwrap(),
                lease: slots.slot(AccountId(principal.0)),
            }
        };
        let resolve = |resolutions: &mut Resolutions, generation| {
            for principal in [served, refused] {
                resolutions.insert(
                    principal,
                    Resolution::Present {
                        deadline: t(3_600),
                        generation: Generation(generation),
                    },
                );
            }
        };
        let reads = resolutions
            .prepare_refreshes(&[served, refused], &counters)
            .unwrap()
            .reads;
        resolve(&mut resolutions, 1);
        let updates = reads
            .into_iter()
            .map(|read| {
                let principal = read.principal();
                read.read(|| present(principal, 1))
            })
            .collect();
        assert_eq!(
            resolutions.publish(Publications::Refreshed(updates), t(0), &counters),
            [refused]
        );
        assert!(map.get(&served).is_some());
        assert!(map.get(&refused).is_none());
        assert_eq!(resolutions.unresolved(t(0)), 1);
        assert_eq!(counters.snapshot().publication_failures, 1);

        // A push is judged the same way.
        resolve(&mut resolutions, 2);
        let pushed = vec![present(refused, 2), present(served, 2)];
        assert_eq!(
            resolutions.publish(Publications::Push(pushed), t(0), &counters),
            [refused]
        );
        assert_eq!(resolutions.unresolved(t(0)), 1);
        assert_eq!(counters.snapshot().publication_failures, 2);
    }

    #[test]
    fn a_superseded_publication_cannot_claim_a_resolved_deadline() {
        use std::num::NonZeroUsize;
        use tollgate_admission::ArcSwapSnapshotMap;
        use tollgate_core::LocalSharding;
        let map = Arc::new(ArcSwapSnapshotMap::with_capacities(
            LocalSharding::SINGLE,
            1,
            NonZeroUsize::new(1).unwrap(),
        ));
        let mut resolutions = Resolutions::publishing(
            [Principal(1), Principal(2)],
            map.clone(),
            SlotRegistry::new(),
        );
        let counters = SnapshotCounters::new();
        let stale = resolutions
            .prepare_refreshes(&[Principal(1)], &counters)
            .unwrap()
            .reads
            .pop()
            .unwrap();
        // Another control-plane reservation overtakes this source response.
        resolutions
            .prepare_refreshes(&[Principal(2)], &counters)
            .unwrap();
        resolutions.insert(
            Principal(1),
            Resolution::Negative {
                deadline: t(10),
                next_refetch: t(10),
                watermark: None,
            },
        );
        assert!(
            !resolutions
                .publish(
                    Publications::Refreshed(vec![stale.read(|| {
                        PublishableSnapshotUpdate::Unknown {
                            principal: Principal(1),
                            until: t(10),
                        }
                    })]),
                    t(0),
                    &counters
                )
                .is_empty()
        );
        assert_eq!(resolutions.unresolved(t(0)), 2);
        assert!(resolutions.by_principal.is_empty());
        assert!(resolutions.negative.is_empty());
        assert!(resolutions.refetch.is_empty());
        assert_eq!(counters.snapshot().publication_failures, 1);
        assert_eq!(counters.snapshot().refresh_failures, 0);
        assert!(map.get(&Principal(1)).is_none());
    }

    #[test]
    fn control_wakeup_tracks_future_positive_deadline_once() {
        let principal = Principal(1);
        let mut resolutions = Resolutions::new([Principal(1)]);
        resolutions.insert(
            principal,
            Resolution::Present {
                deadline: t(15),
                generation: Generation(1),
            },
        );
        assert_eq!(
            resolutions.next_control_wakeup(t(10)),
            std::time::Duration::from_secs(5)
        );

        resolutions.insert(
            principal,
            Resolution::Present {
                deadline: t(10),
                generation: Generation(1),
            },
        );
        assert_eq!(
            resolutions.next_control_wakeup(t(10)),
            std::time::Duration::from_secs(3_600)
        );
    }

    #[test]
    fn control_wakeup_tracks_negative_refetch_deadline() {
        let principal = Principal(1);
        let mut resolutions = Resolutions::new([Principal(1)]);
        resolutions.insert(
            principal,
            Resolution::Negative {
                deadline: t(15),
                next_refetch: t(15),
                watermark: None,
            },
        );
        assert_eq!(
            resolutions.next_control_wakeup(t(10)),
            std::time::Duration::from_secs(5)
        );
        assert_eq!(
            resolutions.next_control_wakeup(t(15)),
            std::time::Duration::ZERO
        );
    }

    // ---- GL-22: the indexed set must answer what the scans answered --------

    /// The pre-GL-22 implementations, kept verbatim as the reference the
    /// indexed set is checked against. If these and `Resolutions` ever
    /// disagree, the refactor changed behaviour — which is the one thing it
    /// must not do.
    mod naive {
        use super::*;

        pub(super) fn unresolved(
            principals: &[Principal],
            resolutions: &HashMap<Principal, Resolution>,
            now: jiff::Timestamp,
        ) -> usize {
            principals
                .iter()
                .filter(|principal| {
                    !resolutions
                        .get(principal)
                        .is_some_and(|resolution| now < resolution.deadline())
                })
                .count()
        }

        pub(super) fn next_readiness_check(
            resolutions: &HashMap<Principal, Resolution>,
            now: jiff::Timestamp,
        ) -> std::time::Duration {
            #[allow(
                clippy::disallowed_methods,
                reason = "reduces deadlines to a minimum; a minimum does not depend on the order it is taken in"
            )]
            resolutions
                .values()
                .map(|resolution| resolution.deadline())
                .filter(|deadline| *deadline > now)
                .map(|deadline| deadline.duration_since(now).as_nanos())
                .min()
                .and_then(|nanos| u64::try_from(nanos).ok())
                .map(std::time::Duration::from_nanos)
                .unwrap_or_else(|| std::time::Duration::from_secs(3_600))
        }

        pub(super) fn next_control_wakeup(
            resolutions: &HashMap<Principal, Resolution>,
            now: jiff::Timestamp,
        ) -> std::time::Duration {
            #[allow(
                clippy::disallowed_methods,
                reason = "reduces deadlines to a minimum; a minimum does not depend on the order it is taken in"
            )]
            resolutions
                .values()
                .filter_map(|resolution| match resolution {
                    Resolution::Present { deadline, .. } if *deadline > now => Some(*deadline),
                    Resolution::Present { .. } => None,
                    Resolution::Negative { next_refetch, .. } => Some(*next_refetch),
                })
                .map(|deadline| {
                    if deadline <= now {
                        std::time::Duration::ZERO
                    } else {
                        let nanos = deadline.duration_since(now).as_nanos();
                        u64::try_from(nanos)
                            .map(std::time::Duration::from_nanos)
                            .unwrap_or(std::time::Duration::MAX)
                    }
                })
                .min()
                .unwrap_or_else(|| std::time::Duration::from_secs(3_600))
        }

        pub(super) fn due_for_refetch(
            resolutions: &HashMap<Principal, Resolution>,
            now: jiff::Timestamp,
            limit: usize,
        ) -> Vec<Principal> {
            #[allow(
                clippy::disallowed_methods,
                reason = "sorted below before the limit is applied, so which principals a bounded refetch takes is decided by deadline"
            )]
            let mut due: Vec<_> = resolutions
                .iter()
                .filter_map(|(principal, resolution)| match resolution {
                    Resolution::Negative {
                        next_refetch,
                        deadline,
                        ..
                    } if *next_refetch <= now => Some((*next_refetch, *deadline, *principal)),
                    _ => None,
                })
                .collect();
            // The index is keyed on (next_refetch, principal), so the naive
            // reference has to take the earliest by that same order before
            // truncating — otherwise the two disagree on *which* are dropped.
            due.sort_unstable_by_key(|(next_refetch, _, principal)| (*next_refetch, *principal));
            due.into_iter()
                .take(limit)
                .map(|(_, _, principal)| principal)
                .collect()
        }
    }

    /// One step of the manager's life, as the property test drives it.
    #[derive(Debug, Clone, Copy)]
    enum Step {
        Present { principal: u8, deadline: i64 },
        Negative { principal: u8, deadline: i64 },
        BackOff { principal: u8, retry_in: i64 },
        Advance { seconds: i64 },
    }

    const TRACKED: usize = 6;

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (0..TRACKED as u8, 0i64..400).prop_map(|(principal, deadline)| Step::Present {
                principal,
                deadline
            }),
            (0..TRACKED as u8, 0i64..400).prop_map(|(principal, deadline)| Step::Negative {
                principal,
                deadline
            }),
            (0..TRACKED as u8, 0i64..200).prop_map(|(principal, retry_in)| Step::BackOff {
                principal,
                retry_in
            }),
            (0i64..50).prop_map(|seconds| Step::Advance { seconds }),
        ]
    }

    proptest! {
        /// Every question the indexed set answers must match the scan it
        /// replaced, after any sequence of resolutions, backoffs and clock
        /// advances (GL-22). Time only moves forward, as it does in the
        /// manager.
        #[test]
        fn indexed_resolutions_answer_exactly_what_scanning_answered(
            steps in proptest::collection::vec(step(), 1..60),
        ) {
            let principals: Vec<Principal> =
                (0..TRACKED as u128).map(Principal).collect();
            let mut indexed = Resolutions::new(principals.iter().copied());
            let mut reference: HashMap<Principal, Resolution> = HashMap::new();
            let mut now = t(0);

            for step in steps {
                match step {
                    Step::Present { principal, deadline } => {
                        let principal = Principal(u128::from(principal));
                        let resolution = Resolution::Present {
                            deadline: t(deadline),
                            generation: Generation(1),
                        };
                        indexed.insert(principal, resolution);
                        reference.insert(principal, resolution);
                    }
                    Step::Negative { principal, deadline } => {
                        let principal = Principal(u128::from(principal));
                        let resolution = Resolution::Negative {
                            deadline: t(deadline),
                            next_refetch: t(deadline),
                            watermark: None,
                        };
                        indexed.insert(principal, resolution);
                        reference.insert(principal, resolution);
                    }
                    Step::BackOff { principal, retry_in } => {
                        let principal = Principal(u128::from(principal));
                        let retry_at = t(now.as_second() + retry_in);
                        indexed.back_off(principal, retry_at);
                        if let Some(Resolution::Negative { next_refetch, .. }) =
                            reference.get_mut(&principal)
                        {
                            *next_refetch = retry_at;
                        }
                    }
                    Step::Advance { seconds } => {
                        now = t(now.as_second() + seconds);
                    }
                }

                prop_assert_eq!(
                    indexed.unresolved(now),
                    naive::unresolved(&principals, &reference, now),
                    "unresolved disagreed at {:?}", now
                );
                prop_assert_eq!(
                    indexed.next_readiness_check(now),
                    naive::next_readiness_check(&reference, now),
                    "next_readiness_check disagreed at {:?}", now
                );
                prop_assert_eq!(
                    indexed.next_control_wakeup(now),
                    naive::next_control_wakeup(&reference, now),
                    "next_control_wakeup disagreed at {:?}", now
                );
                for limit in [1usize, 3, usize::MAX] {
                    let mut due = indexed.due_for_refetch(now, limit);
                    let mut expected = naive::due_for_refetch(&reference, now, limit);
                    due.sort_unstable();
                    expected.sort_unstable();
                    prop_assert_eq!(
                        due,
                        expected,
                        "due_for_refetch disagreed at {:?} under limit {}", now, limit
                    );
                }
            }
        }
    }

    /// A resolution inserted already expired counts as unresolved at once —
    /// it never enters the live index, so nothing has to expire it later.
    #[test]
    fn a_resolution_inserted_expired_is_never_live() {
        let mut resolutions = Resolutions::new([Principal(0)]);
        resolutions.insert(
            Principal(0),
            Resolution::Present {
                deadline: t(5),
                generation: Generation(1),
            },
        );
        assert_eq!(resolutions.unresolved(t(10)), 1);
        // And asking again does not double-count or underflow.
        assert_eq!(resolutions.unresolved(t(10)), 1);
        assert_eq!(resolutions.unresolved(t(20)), 1);
    }

    /// Re-resolving a principal replaces its index entry rather than adding
    /// one: the live count is per principal, not per insert.
    #[test]
    fn re_resolving_a_principal_does_not_double_count_it() {
        let mut resolutions = Resolutions::new([Principal(0), Principal(1)]);
        for deadline in [t(50), t(60), t(60), t(70)] {
            resolutions.insert(
                Principal(0),
                Resolution::Present {
                    deadline,
                    generation: Generation(1),
                },
            );
        }
        assert_eq!(
            resolutions.unresolved(t(10)),
            1,
            "one principal resolved, one still outstanding"
        );
        assert_eq!(resolutions.next_readiness_check(t(10)), secs(60));
    }

    /// A negative superseded by a positive must leave neither a stale
    /// deadline nor a stale refetch behind.
    #[test]
    fn a_positive_replacing_a_negative_clears_both_of_its_indexes() {
        let mut resolutions = Resolutions::new([Principal(0)]);
        resolutions.insert(
            Principal(0),
            Resolution::Negative {
                deadline: t(30),
                next_refetch: t(30),
                watermark: None,
            },
        );
        resolutions.insert(
            Principal(0),
            Resolution::Present {
                deadline: t(90),
                generation: Generation(2),
            },
        );

        assert_eq!(resolutions.unresolved(t(40)), 0, "the positive is live");
        assert!(
            resolutions.due_for_refetch(t(40), usize::MAX).is_empty(),
            "the superseded negative must not still ask to be refetched"
        );
        assert_eq!(resolutions.next_control_wakeup(t(40)), secs(50));
    }

    /// A whole due population is handed back in bounded waves, earliest
    /// deadline first.
    ///
    /// Tombstones resolved in one initial load share a deadline and come due
    /// together. The caller awaits the batch inline, so an uncapped set would
    /// hold the select loop — and with it the `tick` arm that carries
    /// revocation within `refresh_interval` — for the entire catalogue. The
    /// remainder must stay due rather than be dropped, and the order must be
    /// by deadline so a large population cannot starve its own tail (GL-52).
    #[test]
    fn a_due_population_is_refetched_in_bounded_waves() {
        let principals: Vec<Principal> = (0..5).map(Principal).collect();
        let mut resolutions = Resolutions::new(principals.iter().copied());
        for (offset, principal) in principals.iter().enumerate() {
            resolutions.insert(
                *principal,
                Resolution::Negative {
                    deadline: t(10 + offset as i64),
                    next_refetch: t(10 + offset as i64),
                    watermark: Some(Watermark::Revoked(Generation(9))),
                },
            );
        }

        assert_eq!(
            resolutions.due_for_refetch(t(100), 2),
            vec![Principal(0), Principal(1)],
            "one wave, and the earliest deadlines lead it"
        );
        assert_eq!(
            resolutions.due_for_refetch(t(100), usize::MAX).len(),
            5,
            "capping a wave must not retire the rest: they are still due"
        );
    }

    /// Lag recovery must not filter by local resolutions, because lag is
    /// exactly the state in which they cannot be trusted.
    ///
    /// A dropped push is most likely a reinstatement — Negative → Present —
    /// so the principals the recovery path exists to repair are precisely the
    /// ones `due_for_sweep` leaves out. The two sets must stay distinct: if
    /// `all_tracked` ever starts filtering, a lagged broadcast strands a
    /// reinstated principal until its tombstone TTL, with nothing else on the
    /// HTTP topology to notice (GL-52).
    #[test]
    fn lag_recovery_covers_the_negatives_a_sweep_skips() {
        let mut resolutions = Resolutions::new([Principal(0), Principal(1)]);
        resolutions.insert(
            Principal(0),
            Resolution::Present {
                deadline: t(90),
                generation: Generation(2),
            },
        );
        resolutions.insert(
            Principal(1),
            Resolution::Negative {
                deadline: t(3_600),
                next_refetch: t(3_600),
                watermark: Some(Watermark::Revoked(Generation(9))),
            },
        );

        assert_eq!(
            resolutions.due_for_sweep(),
            vec![Principal(0)],
            "a routine sweep leaves the tombstone to its own schedule"
        );
        assert_eq!(
            resolutions.all_tracked(),
            vec![Principal(0), Principal(1)],
            "lag recovery refetches everything, tombstones included"
        );
    }

    fn positive(deadline: i64) -> Resolution {
        Resolution::Present {
            deadline: t(deadline),
            generation: Generation(1),
        }
    }

    fn negative(deadline: i64) -> Resolution {
        Resolution::Negative {
            deadline: t(deadline),
            next_refetch: t(deadline),
            watermark: None,
        }
    }

    fn paced(principals: u128) -> Resolutions {
        Resolutions::new((0..principals).map(Principal)).paced(secs(5), secs(60))
    }

    /// An unanswered read leaves the sweep for a schedule of its own: soon for
    /// a principal with nothing, at the refresh cadence for one holding a
    /// snapshot, and not at all for a negative, which `refetch` schedules.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_read_is_scheduled_by_what_the_principal_holds() {
        let mut resolutions = paced(3);
        resolutions.insert(Principal(1), positive(1_000));
        resolutions.insert(Principal(2), negative(1_000));
        for principal in (0..4).map(Principal) {
            resolutions.fetch_failed(principal);
        }

        let now = Instant::now();
        assert_eq!(
            resolutions.retries,
            HashMap::from([
                (Principal(0), now + secs(5)),
                (Principal(1), now + secs(60))
            ]),
            "neither the negative nor the untracked principal is scheduled"
        );
        assert!(resolutions.due_for_sweep().is_empty());
        assert_eq!(resolutions.next_control_wakeup(t(0)), secs(5));
        assert!(resolutions.due_beside(t(0), 8).is_empty());

        tokio::time::advance(secs(5)).await;
        assert_eq!(resolutions.next_control_wakeup(t(0)), secs(0));
        assert_eq!(resolutions.due_beside(t(0), 8), vec![Principal(0)]);

        resolutions.answered(Principal(0));
        assert_eq!(resolutions.due_for_sweep(), vec![Principal(0)]);
        assert_eq!(resolutions.next_control_wakeup(t(0)), secs(55));
        assert_eq!(resolutions.retry_queue.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_delay_beyond_the_timers_range_is_never_immediately_due() {
        let mut resolutions = Resolutions::new([Principal(0)])
            .paced(std::time::Duration::MAX, std::time::Duration::MAX);
        resolutions.fetch_failed(Principal(0));
        assert!(resolutions.due_beside(t(0), 8).is_empty());
        assert_eq!(resolutions.next_control_wakeup(t(0)), IDLE_WAKEUP);
    }

    /// A batch holds the longest overdue of both schedules, up to its bound.
    #[tokio::test(start_paused = true)]
    async fn a_batch_beside_the_loop_takes_the_longest_overdue_first() {
        let mut resolutions = paced(4);
        resolutions.fetch_failed(Principal(3));
        tokio::time::advance(secs(25)).await;
        resolutions.fetch_failed(Principal(2));
        tokio::time::advance(secs(5)).await;
        // Retries 25 and 0 seconds overdue; negatives 10 and 30.
        resolutions.insert(Principal(0), negative(90));
        resolutions.insert(Principal(1), negative(70));

        assert_eq!(
            resolutions.due_beside(t(100), 8),
            vec![Principal(1), Principal(3), Principal(0), Principal(2)]
        );
        assert_eq!(
            resolutions.due_beside(t(100), 2),
            vec![Principal(1), Principal(3)]
        );
    }

    /// A read beside the loop counts once, and not at all once something at
    /// least as new has been recorded or announced.
    #[tokio::test(start_paused = true)]
    async fn an_overtaken_read_no_longer_counts() {
        let mut resolutions = paced(4);
        resolutions.fetch_failed(Principal(3));
        resolutions.begin_reads(&[Principal(0), Principal(1), Principal(2), Principal(3)]);
        assert!(resolutions.due_for_sweep().is_empty());

        assert!(resolutions.claim_read(Principal(0)).is_some());
        assert!(resolutions.claim_read(Principal(0)).is_none(), "once");

        resolutions.insert(Principal(1), positive(1_000));
        assert!(resolutions.claim_read(Principal(1)).is_none());
    }

    /// A push for a principal being read is held for that read; for one only
    /// waiting, it brings the retry forward; otherwise it leaves no trace.
    #[tokio::test(start_paused = true)]
    async fn a_push_is_held_for_a_read_in_flight_and_otherwise_hurries_a_retry() {
        let counters = SnapshotCounters::new();
        let mut resolutions = paced(3);
        resolutions.fetch_failed(Principal(0));
        resolutions.fetch_failed(Principal(1));
        resolutions.begin_reads(&[Principal(0)]);

        for principal in (0..3).map(Principal) {
            resolutions.overtake(principal, SnapshotResolution::Unknown, &counters);
        }
        assert_eq!(resolutions.due_beside(t(0), 8), vec![Principal(1)]);
        assert!(!resolutions.retries.contains_key(&Principal(2)));
        let held = resolutions.claim_read(Principal(0)).expect("still counts");
        assert!(matches!(held.0.as_slice(), [SnapshotResolution::Unknown]));
    }

    /// Lag recovery refetches inline what the loop may wait for, brings every
    /// retry forward, and distrusts reads already in flight.
    #[tokio::test(start_paused = true)]
    async fn lag_recovery_expedites_retries_and_discards_reads_in_flight() {
        let mut resolutions = paced(3);
        resolutions.insert(Principal(0), negative(1_000));
        resolutions.fetch_failed(Principal(2));
        resolutions.begin_reads(&[Principal(0)]);

        assert_eq!(
            resolutions.recover_from_lag(),
            vec![Principal(0), Principal(1)]
        );
        assert!(resolutions.claim_read(Principal(0)).is_none());
        assert_eq!(resolutions.due_beside(t(0), 8), vec![Principal(2)]);
    }

    /// A principal that leaves the catalogue, or becomes negative, owes no
    /// retry.
    #[tokio::test(start_paused = true)]
    async fn untracked_and_negative_principals_owe_no_retry() {
        let mut resolutions = paced(3);
        for principal in (0..3).map(Principal) {
            resolutions.fetch_failed(principal);
        }
        resolutions.begin_reads(&[Principal(0)]);
        resolutions.insert(Principal(1), negative(1_000));
        resolutions.retain(HashSet::from([Principal(1), Principal(2)]));

        assert!(resolutions.claim_read(Principal(0)).is_none());
        assert_eq!(
            resolutions
                .retry_queue
                .iter()
                .map(|&(_, principal)| principal)
                .collect::<Vec<_>>(),
            vec![Principal(2)]
        );
        assert_eq!(resolutions.retries.len(), 1);
    }

    fn published(generation: u64) -> SnapshotResolution {
        use tollgate_core::{
            AccountId, AccountSnapshot, AccountStatus, CostTable, CostUnits, PermissionBits,
            PublishableSnapshot, ResolvedLimits,
        };
        SnapshotResolution::Present(
            PublishableSnapshot::try_new(Arc::new(
                AccountSnapshot::builder(
                    AccountId(1),
                    Generation(generation),
                    AccountStatus::Active,
                    t(3_600),
                    PermissionBits::bit(0),
                    ResolvedLimits::new(16),
                    Arc::new(CostTable::builder(CostUnits(1), CostUnits(1)).build()),
                )
                .build(),
            ))
            .expect("test snapshot limits are valid"),
        )
    }

    fn any_resolution() -> impl Strategy<Value = SnapshotResolution> {
        (0u8..4, 0u64..4).prop_map(|(kind, generation)| match kind {
            0 => published(generation),
            1 => SnapshotResolution::Revoked {
                generation: Generation(generation),
            },
            2 => SnapshotResolution::Unreadable {
                generation: Generation(generation),
            },
            _ => SnapshotResolution::Unknown,
        })
    }

    /// What a principal holds after applying `pushes` to `first`.
    fn replay(
        first: &SnapshotResolution,
        pushes: &[SnapshotResolution],
    ) -> (bool, Option<Watermark>) {
        let config = SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![Principal(0)]),
            refresh_interval: secs(1),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(60),
            retry_backoff: secs(1),
            max_concurrent_fetches: 1,
            fetch_timeout: secs(1),
            enumeration_timeout: secs(1),
        };
        let slots = SlotRegistry::new();
        let counters = SnapshotCounters::new();
        let mut resolutions = Resolutions::new([Principal(0)]);
        for resolution in std::iter::once(first).chain(pushes) {
            apply_push(
                &mut resolutions,
                &slots,
                t(0),
                &config,
                Principal(0),
                resolution.clone(),
                &counters,
            );
        }
        let held = resolutions.by_principal.get(&Principal(0));
        (
            matches!(held, Some(Resolution::Present { .. })),
            resolutions.watermark_of(Principal(0)),
        )
    }

    proptest! {
        /// Holding pushes in the reduced form loses nothing: applied to any
        /// answer, it leaves what applying every one of them would.
        #[test]
        fn held_pushes_have_the_effect_of_every_push(
            first in any_resolution(),
            pushes in proptest::collection::vec(any_resolution(), 0..12),
        ) {
            let mut held = Overtaking::default();
            for push in &pushes {
                held.hold(push.clone());
                prop_assert!(held.0.len() <= 2, "bounded whatever arrives");
            }
            prop_assert_eq!(replay(&first, &held.0), replay(&first, &pushes));
        }
    }

    /// What compaction drops is reported as it would have been had it been
    /// applied: an ordered-out push as a refusal, an unreadable one counted.
    #[test]
    fn a_dropped_held_push_is_still_reported() {
        let counters = SnapshotCounters::new();
        let mut resolutions = paced(1);
        resolutions.begin_reads(&[Principal(0)]);
        let revoked = |generation| SnapshotResolution::Revoked {
            generation: Generation(generation),
        };
        let unreadable = |generation| SnapshotResolution::Unreadable {
            generation: Generation(generation),
        };
        let counts = |counters: &SnapshotCounters| {
            let stats = counters.snapshot();
            (stats.refused_updates, stats.unreadable_snapshots)
        };
        let mut push = |resolution| resolutions.overtake(Principal(0), resolution, &counters);

        push(published(5));
        push(published(5));
        assert_eq!(counts(&counters), (0, 0), "a duplicate is no refusal");
        push(published(4));
        assert_eq!(counts(&counters), (1, 0));
        push(unreadable(3));
        assert_eq!(counts(&counters), (2, 1));
        push(unreadable(6));
        push(revoked(7));
        assert_eq!(counts(&counters), (2, 2), "replaced, so not refused");
        push(published(7));
        assert_eq!(counts(&counters), (3, 2));
    }

    /// The generation watermark outlives the resolution that carried it, or a
    /// replayed older generation could resurrect a revoked principal
    /// (INVARIANTS.md GL-15).
    #[test]
    fn an_expired_resolution_keeps_its_generation() {
        let mut resolutions = Resolutions::new([Principal(0)]);
        resolutions.insert(
            Principal(0),
            Resolution::Negative {
                deadline: t(30),
                next_refetch: t(30),
                watermark: Some(Watermark::Revoked(Generation(7))),
            },
        );
        assert_eq!(resolutions.unresolved(t(100)), 1, "expired");
        assert_eq!(
            resolutions.watermark_of(Principal(0)),
            Some(Watermark::Revoked(Generation(7))),
            "the watermark must survive the expiry, provenance included"
        );
    }

    fn secs(seconds: u64) -> std::time::Duration {
        std::time::Duration::from_secs(seconds)
    }

    #[test]
    fn deadline_helpers_are_exact_in_the_supported_domain() {
        let config = SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![Principal(1)]),
            refresh_interval: std::time::Duration::from_secs(60),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_secs(2),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        };
        // An absent row: the short TTL, so a signup in flight — or a source
        // still coming up — is picked up soon. A published tombstone: the long
        // one, because coming back means an operator reinstated the account
        // (GL-52).
        assert_eq!(
            negative_deadline(t(10), &config, NegativeKind::Unknown),
            t(40)
        );
        assert_eq!(
            negative_deadline(t(10), &config, NegativeKind::Revoked),
            t(3_610)
        );
        assert_eq!(after_std(t(10), config.retry_backoff), t(12));
    }
}

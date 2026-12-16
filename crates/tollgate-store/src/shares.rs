//! Dividing a fleet-scoped account's limits between the instances serving it
//! (#208).
//!
//! An account whose limits carry [`LimitScope::Fleet`] is bounded across the
//! fleet, and no instance consults another on the request path. The bound is
//! kept the way spend is: the allocator divides the limit and each instance
//! enforces its part with local state. This module owns the division.
//!
//! # The protocol
//!
//! An instance — a *holder*, named by a [`HolderId`] it drew at start — claims
//! for every fleet-scoped account it is serving, in one batched call per
//! interval. A claim says what the holder is enforcing now and how much demand
//! it saw. The answer is the share it may enforce from here on.
//!
//! * **The sum is the allocator's.** In every dimension the shares granted to
//!   an account's live holders never sum past the limit. A grant grows only
//!   out of what nobody holds.
//! * **Shrink before grow.** Moving share from one holder to another takes two
//!   steps that cannot be reordered: the over-holder is told a smaller share,
//!   and what it gave up becomes grantable only when it *attests*, in its next
//!   claim, that it enforces no more than that. Nothing is taken from a holder
//!   on a timer while it is alive, so no clock is trusted on this path.
//! * **Pending is said out loud.** When a claimant's fair part exceeds what can
//!   be granted yet, the answer says so. A holder told more is pending, or one
//!   that has never been answered, enforces the account's whole published
//!   limit locally until the next answer: the limit is the least a fleet
//!   serves, and it is exceeded only while shares are moving.
//! * **The dead are waited out, but not deferred to.** A holder that stops
//!   claiming keeps its share reserved until `expires_at + reclaim_grace`, the
//!   timing leases already use. Once its grant has lapsed it takes no part in
//!   the division, so the survivors' fair parts grow to cover the limit and
//!   they are told the rest is pending rather than left on what they had.
//!
//! Sizing is [`settle_claim`], one pure function both backends call, so the
//! arithmetic cannot differ between them.

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};

use tollgate_core::{AccountId, AccountLimits, HolderId, LimitScope, LimitShare, RateShare};

use crate::traits::StoreError;

/// The most accounts one [`ShareAllocator::claim_shares`] call may carry.
///
/// A holder claims for every fleet-scoped account it is serving, each
/// interval; one serving more than this splits the claim across calls. The cap
/// bounds one allocator transaction, not what an instance may serve.
pub const MAX_SHARE_CLAIMS: usize = 1024;

/// Exact rate demand in 256ths of a unit per second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct RateDemand {
    /// Request-count refill ticks per second.
    pub requests: u64,
    /// Cost-weighted refill ticks per second.
    pub weighted: u64,
}

/// How much of each limit a holder needs, in the limit's own units.
///
/// The allocator gives each holder what it needs where the limit can, and
/// an equal level where it cannot, so a holder that needs little is never
/// short because another needs a lot. What is left once every need is met is
/// spread in proportion to need, as headroom. A holder therefore reports what
/// its traffic is using, not a weight: requests a second, cost units a
/// second, and slots. Zero means the holder wants nothing and gives up what
/// it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct ShareDemand {
    /// Presence opts into fractional grants. Whole rates below remain
    /// available to older allocators during a rolling upgrade.
    #[cfg_attr(
        feature = "wire",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub rates_256: Option<RateDemand>,
    /// Requests a second the holder needs of the request-count bucket.
    #[cfg_attr(feature = "wire", serde(default))]
    pub requests: u64,
    /// Cost units a second the holder needs of the weighted bucket.
    #[cfg_attr(feature = "wire", serde(default))]
    pub weighted: u64,
    /// The largest single quote the holder's weighted share must be able to
    /// admit, or zero for none. A share is sized to hold it, so a heavy quote
    /// is throttled rather than refused as unpriceable.
    #[cfg_attr(feature = "wire", serde(default))]
    pub weighted_needed: u64,
    /// In-flight slots the holder needs: what it has open at once, plus what
    /// it refused for want of a slot.
    #[cfg_attr(feature = "wire", serde(default))]
    pub concurrency: u64,
}

impl ShareDemand {
    /// The largest need a backend records. No limit is this large, so a need
    /// past it is this: every backend stores the same number, whatever its
    /// integer width.
    pub const MAX_WEIGHT: u64 = i64::MAX as u64;

    /// This demand with every weight within [`Self::MAX_WEIGHT`].
    #[must_use]
    pub fn bounded(self) -> Self {
        ShareDemand {
            rates_256: self.rates_256.map(|rates| RateDemand {
                requests: rates.requests.min(Self::MAX_WEIGHT),
                weighted: rates.weighted.min(Self::MAX_WEIGHT),
            }),
            requests: self.requests.min(Self::MAX_WEIGHT),
            weighted: self.weighted.min(Self::MAX_WEIGHT),
            weighted_needed: self.weighted_needed.min(Self::MAX_WEIGHT),
            concurrency: self.concurrency.min(Self::MAX_WEIGHT),
        }
    }
}

/// One holder's claim on one account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct ShareClaim {
    /// The account claimed for.
    pub account: AccountId,
    /// Where this claim stands among its holder's for the account: each one
    /// a holder sends carries a number greater than the one before. A claim
    /// numbered at or below the holder's record was overtaken on its way, or
    /// is the same claim delivered again, and changes nothing; see
    /// [`overtaken`].
    pub sequence: u64,
    /// The share the holder enforces as it sends this. It is an attestation:
    /// what it gives up relative to its last grant becomes grantable to
    /// others, so it must never understate what the holder still admits.
    pub enforcing: LimitShare,
    /// What the holder wants.
    pub demand: ShareDemand,
}

/// Which dimensions of a grant are short of the claimant's fair part because
/// another holder has yet to give its share up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct SharePending {
    /// More of the request-count bucket is coming.
    #[cfg_attr(feature = "wire", serde(default))]
    pub requests: bool,
    /// More of the weighted bucket is coming.
    #[cfg_attr(feature = "wire", serde(default))]
    pub weighted: bool,
    /// More of the in-flight ceiling is coming.
    #[cfg_attr(feature = "wire", serde(default))]
    pub concurrency: bool,
}

impl SharePending {
    /// Whether any dimension is pending.
    #[must_use]
    pub const fn any(self) -> bool {
        self.requests || self.weighted || self.concurrency
    }
}

/// The allocator's answer for a fleet-scoped account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct ShareGrant {
    /// The account limits revision the share was cut from.
    pub limits_revision: u32,
    /// The share the holder may enforce from now on. It never exceeds what
    /// the allocator has reserved for the holder, and may be smaller than the
    /// share the holder attested: then the holder shrinks to it and says so in
    /// its next claim.
    pub share: LimitShare,
    /// The dimensions in which more is coming.
    pub pending: SharePending,
    /// When the grant lapses unless claimed again. The allocator keeps the
    /// share reserved for the policy's reclaim grace past this.
    pub expires_at: Timestamp,
}

/// What the allocator says about one claimed account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "wire", serde(rename_all = "snake_case"))]
pub enum ShareAnswer {
    /// The account is fleet-scoped and this is the holder's share.
    Granted(ShareGrant),
    /// The account's limits are not fleet-scoped, or there is no such account:
    /// nothing is divided and the holder enforces what its snapshot says.
    Unshared,
}

/// One claim's answer, naming its account so a holder never pairs an answer
/// with the wrong claim by position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct ShareOutcome {
    /// The account the answer is for.
    pub account: AccountId,
    /// The answer.
    pub answer: ShareAnswer,
}

/// Why a share claim was refused whole. Nothing changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShareError {
    /// A share must have one strictly positive lifetime.
    InvalidTtl,
    /// The call carried more than [`MAX_SHARE_CLAIMS`] accounts.
    TooManyClaims {
        /// How many it carried.
        claims: usize,
    },
    /// The call named one account twice, which has no single answer.
    DuplicateAccount(AccountId),
    /// A backend failure unrelated to domain rules; see [`StoreError`].
    Storage(StoreError),
}

impl std::fmt::Display for ShareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ShareError::InvalidTtl => f.write_str("share ttl must be positive"),
            ShareError::TooManyClaims { claims } => write!(
                f,
                "{claims} share claims in one call exceed the limit of {MAX_SHARE_CLAIMS}"
            ),
            ShareError::DuplicateAccount(account) => {
                write!(f, "account {account} is claimed twice in one call")
            }
            ShareError::Storage(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ShareError {}

impl From<StoreError> for ShareError {
    fn from(error: StoreError) -> Self {
        ShareError::Storage(error)
    }
}

/// Check a claim batch's shape before any account is touched.
///
/// # Errors
///
/// [`ShareError::TooManyClaims`] and [`ShareError::DuplicateAccount`].
pub fn validate_claims(claims: &[ShareClaim]) -> Result<(), ShareError> {
    if claims.len() > MAX_SHARE_CLAIMS {
        return Err(ShareError::TooManyClaims {
            claims: claims.len(),
        });
    }
    let mut seen = std::collections::HashSet::with_capacity(claims.len());
    for claim in claims {
        if !seen.insert(claim.account) {
            return Err(ShareError::DuplicateAccount(claim.account));
        }
    }
    Ok(())
}

/// Division of fleet-scoped limits between live holders.
#[async_trait]
pub trait ShareAllocator: Send + Sync {
    /// Claim `holder`'s share of each account in `claims`, atomically per
    /// account, and answer every claim in order.
    ///
    /// The lifetime follows the backend's grant policy and is clamped to its
    /// `max_ttl`, as a lease's is.
    ///
    /// # Errors
    ///
    /// [`ShareError::InvalidTtl`] for a lifetime that is not positive,
    /// [`ShareError::TooManyClaims`] and [`ShareError::DuplicateAccount`] for
    /// a malformed batch, and [`ShareError::Storage`] when the backend fails.
    /// An error changes nothing.
    async fn claim_shares(
        &self,
        holder: HolderId,
        claims: &[ShareClaim],
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Vec<ShareOutcome>, ShareError>;

    /// Give up everything `holder` holds, on every account. A holder calls
    /// this once it has stopped admitting; what it held is grantable at once.
    ///
    /// # Errors
    ///
    /// [`ShareError::Storage`] when the backend fails.
    async fn release_shares(&self, holder: HolderId) -> Result<(), ShareError>;
}

/// One live holder's standing on an account, as the allocator records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldShare {
    /// The holder.
    pub holder: HolderId,
    /// The limits revision `granted` was cut from.
    pub limits_revision: u32,
    /// The number of the claim that wrote this record.
    pub sequence: u64,
    /// What is reserved for the holder: the most it may be enforcing.
    pub granted: LimitShare,
    /// The demand it last reported.
    pub demand: ShareDemand,
}

impl HeldShare {
    /// This record as the division should see it at `now`: one whose grant
    /// lapsed at `expires_at` still holds what is reserved for it, and wants
    /// nothing. Both backends pass every other holder through this.
    #[must_use]
    pub fn as_of(mut self, expires_at: Timestamp, now: Timestamp) -> Self {
        if expires_at <= now {
            self.demand = ShareDemand::default();
        }
        self
    }
}

/// A late or repeated claim must never apply an old attestation. Replay
/// the saved answer verbatim. The reservation can exceed the share during
/// shrink, and pending depends on the division at settlement time.
#[must_use]
pub fn overtaken(own: &HeldShare, claim: &ShareClaim) -> bool {
    claim.sequence.min(MAX_SEQUENCE) <= own.sequence
}

/// The highest number a claim is recorded under. Every backend keeps it, so
/// it is the most any of them can: a signed 64-bit column. A higher number
/// is recorded as this one.
pub const MAX_SEQUENCE: u64 = i64::MAX as u64;

/// The result of settling one claim: the claimant's new record and its answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettledClaim {
    /// The claimant's record after the claim.
    pub held: HeldShare,
    /// The share the claimant may enforce; never more than `held.granted`.
    pub share: LimitShare,
    /// The dimensions in which more is coming.
    pub pending: SharePending,
}

/// One party to the division of one scalar limit.
#[derive(Debug, Clone, Copy)]
struct Party {
    holder: HolderId,
    /// What the party holds now; the incumbent wins a tie.
    granted: u64,
    /// Its weight. Zero takes no part.
    demand: u64,
    /// The least it can use. A part below this is no part.
    least: u64,
}

/// Common seating priority for slots, whole rates and fractional rates.
fn priority(parties: &[Party]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..parties.len())
        .filter(|&index| parties[index].demand > 0 && parties[index].least > 0)
        .collect();
    order.sort_by(|&a, &b| {
        let (a, b) = (&parties[a], &parties[b]);
        b.demand
            .cmp(&a.demand)
            .then(b.granted.cmp(&a.granted))
            .then(a.holder.cmp(&b.holder))
    });

    order
}

/// Each party's fair part of `limit`, in the order given.
///
/// Parties with demand are seated neediest first — an incumbent before a
/// newcomer of equal need, then by holder — while the limit can still give
/// each its least. The seated each take their least. What remains is divided
/// max-min: every seated party is given what it needs beyond its least where
/// the remainder allows, and those that need more than an equal part of
/// what is left are given that equal part. If every need is met, the rest is
/// spread in proportion to need, as headroom. So the parts of the seated sum
/// to exactly `limit`, a lone party takes all of it, nobody is handed a part
/// too small to use, and no party is short of its need while another holds
/// more than its own.
fn fair_parts(limit: u64, parties: &[Party]) -> Vec<u64> {
    let order = priority(parties);
    let mut seated = Vec::with_capacity(order.len());
    let mut rest = limit;
    for index in order {
        let least = parties[index].least;
        if least <= rest {
            rest -= least;
            seated.push(index);
        }
    }

    divide(limit, parties, &seated)
}

/// Divide a scalar once all of the seated minima are known to fit.
fn divide(limit: u64, parties: &[Party], seated: &[usize]) -> Vec<u64> {
    // Max-min: the highest level at which giving every seated party the
    // level, but no less than its least and no more than its need, stays
    // within the limit. A party that needs less than the level takes its
    // need and leaves more for the rest; the parties that need more all stand
    // at the level, so none is short while another holds more than it needs.
    let need = |index: usize| parties[index].demand.max(parties[index].least);
    let at = |level: u64, index: usize| level.clamp(parties[index].least, need(index));
    let used = |level: u64| -> u128 {
        seated
            .iter()
            .map(|&index| u128::from(at(level, index)))
            .sum()
    };
    // The seated leasts fit the limit, so level zero does. What a level uses
    // never falls as the level rises, so the highest that fits is built one
    // bit at a time from the highest bit of the limit, at most 64 steps.
    let mut level = 0u64;
    for bit in (0..u64::BITS - limit.leading_zeros()).rev() {
        // The bit is not yet set, so this cannot overflow.
        let higher = level + (1 << bit);
        if used(higher) <= u128::from(limit) {
            level = higher;
        }
    }
    let mut parts = vec![0u64; parties.len()];
    for &index in seated {
        parts[index] = at(level, index);
    }
    // The level is whole, so it can leave units over: fewer than there are
    // parties standing at it. They go to those parties, first seated first,
    // so they stay with the incumbent instead of changing hands every round.
    let mut rest = limit - used(level) as u64;
    let standing: Vec<usize> = seated
        .iter()
        .copied()
        .filter(|&index| at(level.saturating_add(1), index) != parts[index])
        .collect();
    let left = usize::try_from(rest).unwrap_or(usize::MAX);
    for &index in standing.iter().take(left) {
        parts[index] += 1;
        rest -= 1;
    }

    // Every need is met and some of the limit is still left. Headroom
    // follows need; what that division leaves over is handed out one unit at
    // a time in seating order.
    let weight: u128 = seated
        .iter()
        .map(|&index| u128::from(parties[index].demand))
        .sum();
    if weight == 0 {
        return parts;
    }
    let mut handed = 0u64;
    for &index in seated {
        // Floor of a proportion of `rest`: at most `rest`, so it fits.
        let extra = (u128::from(rest) * u128::from(parties[index].demand) / weight) as u64;
        parts[index] += extra;
        handed += extra;
    }
    let left = usize::try_from(rest - handed).unwrap_or(usize::MAX);
    for &index in seated.iter().cycle().take(left) {
        parts[index] += 1;
    }
    parts
}

/// The claimant's fair part, given everyone else's standing.
fn fair_part(limit: u64, own: Party, others: impl Iterator<Item = Party>) -> u64 {
    let mut parties = vec![own];
    parties.extend(others);
    fair_parts(limit, &parties)[0]
}

/// Reserve a whole quote and one refill tick per seat, in the same
/// priority order as for slots. Requiring a proportional rate for that
/// first quote would still strand refill on lightly loaded holders.
fn fractional_target(rate: u64, burst: u64, parties: &mut [Party]) -> RateShare {
    let mut seats = priority(parties);
    let mut spare = burst;
    let mut remaining = rate;
    let minimum = parties[0].least;
    seats.retain(|&index| {
        let party = &mut parties[index];
        if party.least > spare || remaining == 0 {
            return false;
        }
        spare -= party.least;
        remaining -= 1;
        party.least = 1;
        true
    });
    if !seats.contains(&0) {
        return RateShare::ZERO;
    }
    let parts = divide(rate, parties, &seats);
    // Distribute spare burst in proportion to the resulting rates. Assign
    // the fewer-than-one-per-seat leftovers in the same stable order.
    let extra = |i: usize| (u128::from(spare) * u128::from(parts[i]) / u128::from(rate)) as u64;
    let left = spare - seats.iter().map(|&i| extra(i)).sum::<u64>();
    let bonus = seats.iter().take(left as usize).any(|&i| i == 0);
    RateShare::from_ticks(parts[0], minimum + extra(0) + u64::from(bonus))
}

/// Rate and burst can move in opposite directions. Each coordinate grows
/// only into unreserved space and stays reserved through a requested shrink.
fn settle_fractional(
    limit: (u64, u64),
    holder: HolderId,
    own: RateShare,
    demand: u64,
    needed: u64,
    others: &[(HolderId, RateShare, u64, u64)],
) -> (RateShare, RateShare, bool) {
    let (rate, burst) = limit;
    let rate = rate.saturating_mul(RateShare::SCALE);
    let party = |holder, share: RateShare, demand, needed: u64| Party {
        holder,
        granted: share.ticks(),
        demand,
        least: needed.max(1),
    };
    let mut parties = Vec::with_capacity(others.len() + 1);
    parties.push(party(holder, own, demand, needed));
    let mut room = (rate, burst);
    let covers =
        |share: RateShare, wanted, quote| share.ticks() >= wanted && share.burst() >= quote;
    let mut short = false;
    for &(id, share, wanted, quote) in others {
        parties.push(party(id, share, wanted, quote));
        room.0 = room.0.saturating_sub(share.ticks());
        room.1 = room.1.saturating_sub(share.burst());
        short |= wanted > 0 && !covers(share, wanted, quote);
    }
    let target = fractional_target(rate, burst, &mut parties);
    if target.is_zero() {
        return (own, target, demand > 0 && needed <= burst);
    }
    // Keep unused headroom in place if nobody needs it. A holder
    // can still take any free part up to its target.
    let mut grant = RateShare::from_ticks(
        target.ticks().min(room.0.max(own.ticks())),
        target.burst().min(room.1.max(own.burst())),
    );
    if !short && covers(own, demand, needed) {
        grant = RateShare::from_ticks(
            grant.ticks().max(own.ticks().min(room.0)),
            grant.burst().max(own.burst().min(room.1)),
        );
    }
    let reserved = RateShare::from_ticks(
        own.ticks().max(grant.ticks()),
        own.burst().max(grant.burst()),
    );
    let pending = !covers(grant, target.ticks().min(demand), needed);
    (reserved, grant, pending)
}

/// Settle one rate bucket. `own` is what the claimant attests it holds.
fn settle_rate(
    limit: Option<(u64, u64)>,
    holder: HolderId,
    own: RateShare,
    demand: u64,
    needed: u64,
    others: &[(HolderId, RateShare, u64, u64)],
) -> (RateShare, RateShare, bool) {
    let Some((limit_rate, limit_burst)) = limit else {
        return (RateShare::ZERO, RateShare::ZERO, false);
    };
    // A holder whose heaviest quote the whole bucket cannot hold has no usable
    // part; publication refuses such a schedule, so this is a stale report.
    let least = |needed: u64| RateShare::least_rate(needed, limit_rate, limit_burst).unwrap_or(0);
    let target = fair_part(
        limit_rate,
        Party {
            holder,
            granted: own.rate(),
            demand,
            least: least(needed),
        },
        others.iter().map(|&(holder, share, demand, needed)| Party {
            holder,
            granted: share.rate(),
            demand,
            least: least(needed),
        }),
    );

    // A share that covers its holder's need is left where it is unless
    // another holder is short. Headroom is spread by need, so without this
    // every wobble in one holder's report would shift every holder's share,
    // and a share would be given up to nobody who needed it.
    let wanted = |demand: u64, needed: u64| demand.max(least(needed));
    let met = demand > 0 && own.rate() >= wanted(demand, needed);
    let another_is_short = others
        .iter()
        .any(|&(_, share, demand, needed)| demand > 0 && share.rate() < wanted(demand, needed));
    if target <= own.rate() {
        // Told to shrink, or to stay. The reservation stands until the
        // claimant attests the smaller share.
        let share = if target == own.rate() || (met && !another_is_short) {
            own
        } else {
            RateShare::of(target, limit_rate, limit_burst).min(own)
        };
        // A holder that needs a part the bucket could give it, and has no
        // seat, is waiting for one. The limit is the least an account is
        // served, so it is told so, and serves against the published limit
        // meanwhile, rather than refuse work while the seated holder may be
        // using less than it holds. A holder no part of the bucket could
        // serve is waiting for nothing.
        return (own, share, target == 0 && demand > 0 && least(needed) > 0);
    }

    let held_rate: u64 = others
        .iter()
        .fold(own.rate(), |sum, other| sum.saturating_add(other.1.rate()));
    let held_burst: u64 = others.iter().fold(own.burst(), |sum, other| {
        sum.saturating_add(other.1.burst())
    });
    let free_rate = limit_rate.saturating_sub(held_rate);
    let free_burst = limit_burst.saturating_sub(held_burst);

    let mut grown = RateShare::of(
        own.rate() + (target - own.rate()).min(free_rate),
        limit_rate,
        limit_burst,
    );
    let burst_room = own.burst().saturating_add(free_burst);
    if grown.burst() > burst_room {
        // Others hold capacity cut from an older, larger bucket. Grow only as
        // far as the capacity actually free.
        let rate = (u128::from(burst_room) * u128::from(limit_rate) / u128::from(limit_burst))
            .min(u128::from(grown.rate())) as u64;
        grown = RateShare::of(rate, limit_rate, limit_burst);
    }
    // More is coming only to a holder still short of what it needs: one
    // whose need is covered and whose headroom is held elsewhere waits for
    // nothing.
    if grown.rate() <= own.rate() {
        return (own, own, !met);
    }
    let short = grown.rate() < wanted(demand, needed);
    (grown, grown, grown.rate() < target && short)
}

/// Settle the in-flight ceiling. `own` is what the claimant attests it holds.
fn settle_concurrency(
    limit: Option<u32>,
    holder: HolderId,
    own: u32,
    demand: u64,
    others: &[(HolderId, u32, u64)],
) -> (u32, u32, bool) {
    let Some(limit) = limit else {
        return (0, 0, false);
    };
    let target = fair_part(
        u64::from(limit),
        Party {
            holder,
            granted: u64::from(own),
            demand,
            least: 1,
        },
        others.iter().map(|&(holder, granted, demand)| Party {
            holder,
            granted: u64::from(granted),
            demand,
            least: 1,
        }),
    );
    // A part of a `u32` limit.
    let target = u32::try_from(target).unwrap_or(limit);
    // A reduction can leave every holder individually below the new
    // ceiling while their combined occupancy exceeds it. Only retain
    // surplus when the whole fleet fits. Distinguish exactly full (Some(0))
    // from overcommitted (None), even at the maximum u32 ceiling.
    let free = others
        .iter()
        .try_fold(own, |sum, other| sum.checked_add(other.1))
        .and_then(|held| limit.checked_sub(held));
    let met = demand > 0 && u64::from(own) >= demand;
    let another_is_short = others
        .iter()
        .any(|&(_, granted, demand)| u64::from(granted) < demand);
    if target <= own {
        let share = if free.is_some() && met && !another_is_short {
            own
        } else {
            target
        };
        // As for a rate: wanting a slot and having no seat is waiting.
        return (own, share, target == 0 && demand > 0);
    }
    let grown = own + (target - own).min(free.unwrap_or_default());
    (grown, grown, grown < target && u64::from(grown) < demand)
}

/// What the claimant still holds after its attestation: no more than was
/// reserved, and no more than it says it enforces.
fn attested_rate(
    reserved: RateShare,
    enforcing: RateShare,
    limit: Option<(u64, u64)>,
) -> RateShare {
    if enforcing.rate() >= reserved.rate() {
        return reserved;
    }
    let Some((limit_rate, limit_burst)) = limit else {
        return RateShare::ZERO;
    };
    let lowered = RateShare::of(enforcing.rate(), limit_rate, limit_burst);
    // Freeing less than was given up is safe; freeing capacity the holder
    // might still be using is not. A report that does not fit the bucket it
    // was cut from frees nothing.
    if lowered.burst() <= reserved.burst() && enforcing.burst() <= lowered.burst() {
        lowered
    } else {
        reserved
    }
}

/// Settle one claim against an account's limits and its other live holders.
///
/// `own` is the claimant's record, if it has a live one, and `others` are the
/// account's other live holders, at whatever limits revision each was last
/// answered. Only the claimant's record changes.
///
/// A claimant affirming old rates is told to surrender them. Once it
/// has done so, occupied slots remain reserved while the new rates settle.
/// Occupancy cannot delay a transition on a rate-only account.
#[must_use]
pub fn settle_claim(
    limits: AccountLimits,
    limits_revision: u32,
    holder: HolderId,
    own: Option<&HeldShare>,
    others: &[HeldShare],
    claim: &ShareClaim,
) -> SettledClaim {
    debug_assert_eq!(limits.scope(), LimitScope::Fleet);
    let claim = &ShareClaim {
        sequence: claim.sequence.min(MAX_SEQUENCE),
        demand: claim.demand.bounded(),
        ..*claim
    };
    let rate = limits.rate();
    let requests_limit = rate.request_rate().map(|limit| {
        (
            u64::from(limit.requests_per_second().get()),
            u64::from(limit.burst_requests().get()),
        )
    });
    let weighted_limit = rate
        .weighted_rate()
        .map(|limit| (limit.units_per_second(), limit.burst_units()));
    let concurrency_limit = limits
        .max_concurrent_requests()
        .map(std::num::NonZeroU32::get);

    if let Some(own) = own.filter(|own| own.limits_revision != limits_revision) {
        // Rates from the old revision must be surrendered before
        // repartition. Occupied slots can drain independently.
        if !claim.enforcing.requests.is_zero() || !claim.enforcing.weighted.is_zero() {
            return SettledClaim {
                held: HeldShare {
                    sequence: claim.sequence,
                    demand: claim.demand,
                    ..*own
                },
                share: LimitShare::ZERO,
                pending: SharePending {
                    requests: requests_limit.is_some(),
                    weighted: weighted_limit.is_some(),
                    concurrency: concurrency_limit.is_some(),
                },
            };
        }
    }
    let reserved = own
        .filter(|own| own.limits_revision == limits_revision)
        .map_or(LimitShare::ZERO, |own| own.granted);

    // A whole-rate peer can only enforce a whole-rate answer. While
    // upgrading, use whole targets for everyone and round outstanding
    // reservations up. An old holder never receives a fractional grant.
    let fractional = claim.demand.rates_256.is_some()
        && others.iter().all(|peer| {
            matches!(
                peer.demand,
                ShareDemand {
                    rates_256: Some(_),
                    ..
                } | ShareDemand {
                    requests: 0,
                    weighted: 0,
                    ..
                }
            )
        });
    let rates = |d: ShareDemand| {
        let whole = RateDemand {
            requests: d.requests,
            weighted: d.weighted,
        };
        if fractional {
            d.rates_256.unwrap_or(whole)
        } else {
            whole
        }
    };
    let demand = rates(claim.demand);
    let settle = |limit, reserved: RateShare, enforcing: RateShare, demand, needed, peers: &[_]| {
        let Some(bucket) = limit else {
            return (RateShare::ZERO, RateShare::ZERO, false);
        };
        if fractional {
            return settle_fractional(
                bucket,
                holder,
                reserved.min(enforcing),
                demand,
                needed,
                peers,
            );
        }
        let own = if claim.demand.rates_256.is_some() {
            // A returning legacy peer can force a transition back to whole
            // targets. Surrender any non-proportional grant before recutting.
            let held = reserved.min(enforcing);
            let (r, b) = bucket;
            if held != RateShare::of(held.rate(), r, b) {
                return (held, RateShare::ZERO, demand > 0);
            }
            held
        } else {
            attested_rate(reserved, enforcing, limit)
        };
        settle_rate(limit, holder, own, demand, needed, peers)
    };
    // Occupancy remains reserved across revisions, even when rates
    // have already been relinquished. settle_concurrency limits the
    // new answer to the new ceiling while the excess drains.
    let own_concurrency = own.map_or(0, |held| {
        held.granted.concurrency.min(claim.enforcing.concurrency)
    });

    let other_requests: Vec<_> = others
        .iter()
        .map(|other| {
            (
                other.holder,
                other.granted.requests,
                rates(other.demand).requests,
                0,
            )
        })
        .collect();
    let other_weighted: Vec<_> = others
        .iter()
        .map(|other| {
            (
                other.holder,
                other.granted.weighted,
                rates(other.demand).weighted,
                other.demand.weighted_needed,
            )
        })
        .collect();
    let other_concurrency: Vec<_> = others
        .iter()
        .map(|other| {
            (
                other.holder,
                other.granted.concurrency,
                other.demand.concurrency,
            )
        })
        .collect();

    let (requests, requests_share, requests_pending) = settle(
        requests_limit,
        reserved.requests,
        claim.enforcing.requests,
        demand.requests,
        0,
        &other_requests,
    );
    let (weighted, weighted_share, weighted_pending) = settle(
        weighted_limit,
        reserved.weighted,
        claim.enforcing.weighted,
        demand.weighted,
        claim.demand.weighted_needed,
        &other_weighted,
    );
    let (concurrency, concurrency_share, concurrency_pending) = settle_concurrency(
        concurrency_limit,
        holder,
        own_concurrency,
        claim.demand.concurrency,
        &other_concurrency,
    );

    SettledClaim {
        held: HeldShare {
            holder,
            limits_revision,
            sequence: claim.sequence,
            granted: LimitShare {
                requests,
                weighted,
                concurrency,
            },
            demand: claim.demand,
        },
        share: LimitShare {
            requests: requests_share,
            weighted: weighted_share,
            concurrency: concurrency_share,
        },
        pending: SharePending {
            requests: requests_pending,
            weighted: weighted_pending,
            concurrency: concurrency_pending,
        },
    }
}

/// The memory backend's share table.
///
/// Records are private to this module and change only through
/// [`Shares::claim`] and [`Shares::release`], so no call site can grant a
/// share without the sum being checked by [`settle_claim`].
#[derive(Default)]
pub(crate) struct Shares {
    /// Ordered, so pruning and release visit accounts in one order every run.
    accounts: std::collections::BTreeMap<AccountId, Vec<(HeldShare, ShareGrant)>>,
}

impl Shares {
    /// Settle `claim` for `holder` at `now` and record the result. The dead
    /// were dropped by [`Shares::prune`] first.
    pub(crate) fn claim(
        &mut self,
        limits: AccountLimits,
        limits_revision: u32,
        holder: HolderId,
        claim: &ShareClaim,
        expires_at: Timestamp,
        now: Timestamp,
    ) -> ShareGrant {
        let records = self.accounts.entry(claim.account).or_default();
        let own = records.iter().position(|(held, _)| held.holder == holder);
        if let Some(index) = own.filter(|&i| overtaken(&records[i].0, claim)) {
            return records[index].1;
        }
        let own = own.map(|index| records.swap_remove(index).0);
        let others: Vec<HeldShare> = records
            .iter()
            .map(|(held, answer)| held.as_of(answer.expires_at, now))
            .collect();
        let settled = settle_claim(
            limits,
            limits_revision,
            holder,
            own.as_ref(),
            &others,
            claim,
        );
        let answer = ShareGrant {
            limits_revision,
            share: settled.share,
            pending: settled.pending,
            expires_at,
        };
        records.push((settled.held, answer));
        answer
    }

    /// Drop `holder`'s record on `account`, if any: the account stopped being
    /// fleet-scoped, or went away.
    pub(crate) fn forget(&mut self, account: AccountId, holder: HolderId) {
        if let Some(records) = self.accounts.get_mut(&account) {
            records.retain(|(held, _)| held.holder != holder);
            if records.is_empty() {
                self.accounts.remove(&account);
            }
        }
    }

    /// Drop every record whose reclaim grace has run out, on every account,
    /// so holders that came and went leave nothing behind.
    pub(crate) fn prune(&mut self, cutoff: Option<Timestamp>) {
        let Some(cutoff) = cutoff else { return };
        self.accounts.retain(|_, records| {
            records.retain(|(_, answer)| answer.expires_at > cutoff);
            !records.is_empty()
        });
    }

    /// Drop everything `holder` holds.
    pub(crate) fn release(&mut self, holder: HolderId) {
        self.accounts.retain(|_, records| {
            records.retain(|(held, _)| held.holder != holder);
            !records.is_empty()
        });
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use proptest::prelude::*;
    use tollgate_core::ResolvedLimits;

    use super::*;

    fn nz(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).expect("a positive test limit")
    }

    /// Request bucket `rate`/`burst`, weighted bucket ten times that, and an
    /// in-flight ceiling.
    fn fleet_limits(rate: u32, burst: u32, concurrency: u32) -> AccountLimits {
        ResolvedLimits::new(1)
            .with_request_rate(nz(rate), nz(burst))
            .with_weighted_rate(u64::from(rate) * 10, u64::from(burst) * 10)
            .with_concurrency(nz(concurrency), None)
            .expect("an account ceiling alone is valid")
            .with_limit_scope(LimitScope::Fleet)
            .account_limits()
    }

    fn hungry() -> ShareDemand {
        ShareDemand {
            rates_256: None,
            requests: 1,
            weighted: 1,
            weighted_needed: 0,
            concurrency: 1,
        }
    }

    #[test]
    fn a_grant_is_pending_when_any_dimension_is() {
        assert!(!SharePending::default().any());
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
            assert!(pending.any(), "{pending:?}");
        }
    }

    /// A holder whose heaviest quote the whole weighted bucket cannot hold
    /// has no usable part of it: it is given none, rather than a part that
    /// refuses every request it has, and it keeps its part of the rest.
    #[test]
    fn a_holder_the_bucket_cannot_serve_takes_no_part_of_it() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        let answer = fleet.claim(
            1,
            ShareDemand {
                weighted_needed: 1501,
                ..hungry()
            },
        );
        assert_eq!(answer.share.weighted, RateShare::ZERO);
        assert!(!answer.pending.weighted);
        assert_eq!(answer.share.requests, RateShare::of(50, 50, 150));
        assert_eq!(answer.share.concurrency, 10);
    }

    /// Two holders each hold a fifth of the limit and the rest is free. One
    /// that claims grows to its fair half, not into everything free.
    #[test]
    fn a_holder_grows_to_its_fair_part_and_no_further() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        let fifth = LimitShare {
            requests: RateShare::of(10, 50, 150),
            weighted: RateShare::of(100, 500, 1500),
            concurrency: 2,
        };
        for holder in [1, 2] {
            fleet.records.push(HeldShare {
                sequence: 0,
                holder: HolderId(holder),
                limits_revision: 1,
                granted: fifth,
                demand: hungry(),
            });
            fleet.enforcing.insert(HolderId(holder), fifth);
        }
        let answer = fleet.claim(1, hungry());
        assert_eq!(
            answer.share,
            LimitShare {
                requests: RateShare::of(25, 50, 150),
                weighted: RateShare::of(250, 500, 1500),
                concurrency: 5,
            }
        );
        assert!(!answer.pending.any());
        fleet.assert_bounded();
    }

    /// Another holder's record carries more capacity than its rate would be
    /// cut today. The claimant grows only into the capacity that is free, so
    /// capacity never sums past the bucket, and is told more is coming.
    #[test]
    fn a_share_grows_only_into_the_capacity_that_is_free() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        fleet.records.push(HeldShare {
            sequence: 0,
            holder: HolderId(2),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::recorded(10, 140),
                ..LimitShare::ZERO
            },
            demand: ShareDemand::default(),
        });
        // It needs the whole limit, and only ten units of capacity are free.
        let answer = fleet.claim(
            1,
            ShareDemand {
                rates_256: None,
                requests: 50,
                weighted: 500,
                weighted_needed: 0,
                concurrency: 10,
            },
        );
        // Ten units of capacity are free: three requests a second carry nine.
        assert_eq!(answer.share.requests, RateShare::recorded(3, 9));
        assert!(answer.pending.requests);
        fleet.assert_bounded();
    }

    /// Free capacity that is exactly what the free rate carries is enough:
    /// the claimant takes all of the free rate.
    #[test]
    fn a_share_takes_all_the_free_rate_its_capacity_is_free_for() {
        let mut fleet = Fleet::new(fleet_limits(150, 50, 10));
        fleet.records.push(HeldShare {
            sequence: 0,
            holder: HolderId(2),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::recorded(125, 42),
                ..LimitShare::ZERO
            },
            demand: ShareDemand::default(),
        });
        let answer = fleet.claim(1, hungry());
        // Twenty-five a second carry eight, and eight are free.
        assert_eq!(answer.share.requests, RateShare::recorded(25, 8));
        fleet.assert_bounded();
    }

    /// Releasing one holder leaves every other holder's reservation in
    /// place, on that account and on others.
    #[test]
    fn a_release_drops_only_the_releasing_holders_records() {
        let limits = fleet_limits(50, 150, 10);
        let now = Timestamp::UNIX_EPOCH;
        let expires_at = now + jiff::SignedDuration::from_secs(10);
        let claim = |account: u128| ShareClaim {
            account: AccountId(account),
            sequence: 0,
            enforcing: LimitShare::ZERO,
            demand: hungry(),
        };
        let mut shares = Shares::default();
        let whole = shares.claim(limits, 1, HolderId(1), &claim(7), expires_at, now);
        assert_eq!(whole.share.concurrency, 10);
        shares.claim(limits, 1, HolderId(2), &claim(7), expires_at, now);
        shares.claim(limits, 1, HolderId(2), &claim(8), expires_at, now);

        shares.release(HolderId(2));

        // The first holder still holds all of account 7: a newcomer waits.
        let waiting = shares.claim(limits, 1, HolderId(3), &claim(7), expires_at, now);
        assert_eq!(waiting.share, LimitShare::ZERO);
        assert!(waiting.pending.any());
        // Account 8 was held only by the holder that left: it is free.
        let free = shares.claim(limits, 1, HolderId(3), &claim(8), expires_at, now);
        assert_eq!(free.share.concurrency, 10);
        assert!(!free.pending.any());
    }

    /// A fleet of honest holders against one account: each enforces exactly
    /// what it was last answered and attests exactly that.
    struct Fleet {
        limits: AccountLimits,
        revision: u32,
        records: Vec<HeldShare>,
        enforcing: std::collections::BTreeMap<HolderId, LimitShare>,
        pending: std::collections::BTreeMap<HolderId, SharePending>,
    }

    impl Fleet {
        fn new(limits: AccountLimits) -> Self {
            Fleet {
                limits,
                revision: 1,
                records: Vec::new(),
                enforcing: std::collections::BTreeMap::new(),
                pending: std::collections::BTreeMap::new(),
            }
        }

        fn claim(&mut self, holder: u128, demand: ShareDemand) -> SettledClaim {
            let holder = HolderId(holder);
            let own = self
                .records
                .iter()
                .position(|held| held.holder == holder)
                .map(|index| self.records.swap_remove(index));
            let claim = ShareClaim {
                account: AccountId(7),
                sequence: 0,
                enforcing: self.enforcing.get(&holder).copied().unwrap_or_default(),
                demand,
            };
            let settled = settle_claim(
                self.limits,
                self.revision,
                holder,
                own.as_ref(),
                &self.records,
                &claim,
            );
            self.records.push(settled.held);
            self.enforcing.insert(holder, settled.share);
            self.pending.insert(holder, settled.pending);
            settled
        }

        /// The holder died and its grant has lapsed: its reservation stands,
        /// and it no longer takes part in the division.
        fn lapse(&mut self, holder: u128) {
            let holder = HolderId(holder);
            let past = Timestamp::UNIX_EPOCH;
            for held in &mut self.records {
                if held.holder == holder {
                    *held = held.as_of(past, past);
                }
            }
            self.enforcing.remove(&holder);
            self.pending.remove(&holder);
        }

        /// The dead holder's reclaim grace ran out: its record is dropped.
        fn expire(&mut self, holder: u128) {
            let holder = HolderId(holder);
            self.records.retain(|held| held.holder != holder);
            self.enforcing.remove(&holder);
            self.pending.remove(&holder);
        }

        fn reserved(&self) -> (u64, u64, u64, u64, u64) {
            self.records.iter().fold((0, 0, 0, 0, 0), |sum, held| {
                (
                    sum.0 + held.granted.requests.ticks(),
                    sum.1 + held.granted.requests.burst(),
                    sum.2 + held.granted.weighted.ticks(),
                    sum.3 + held.granted.weighted.burst(),
                    sum.4 + u64::from(held.granted.concurrency),
                )
            })
        }

        fn enforced(&self) -> (u64, u64, u64, u64, u64) {
            self.enforcing.values().fold((0, 0, 0, 0, 0), |sum, share| {
                (
                    sum.0 + share.requests.ticks(),
                    sum.1 + share.requests.burst(),
                    sum.2 + share.weighted.ticks(),
                    sum.3 + share.weighted.burst(),
                    sum.4 + u64::from(share.concurrency),
                )
            })
        }

        fn limit(&self) -> (u64, u64, u64, u64, u64) {
            let rate = self.limits.rate();
            let requests = rate.request_rate().expect("the fixture limits requests");
            let weighted = rate.weighted_rate().expect("the fixture limits cost");
            (
                u64::from(requests.requests_per_second().get()) * RateShare::SCALE,
                u64::from(requests.burst_requests().get()),
                weighted.units_per_second() * RateShare::SCALE,
                weighted.burst_units(),
                u64::from(
                    self.limits
                        .max_concurrent_requests()
                        .expect("the fixture limits concurrency")
                        .get(),
                ),
            )
        }

        /// The allocator's side of the contract: reservations never sum past
        /// the limit, and nobody enforces more than is reserved for it.
        fn assert_bounded(&self) {
            let (reserved, limit) = (self.reserved(), self.limit());
            assert!(
                reserved.0 <= limit.0,
                "request rate {reserved:?} > {limit:?}"
            );
            assert!(
                reserved.1 <= limit.1,
                "request burst {reserved:?} > {limit:?}"
            );
            assert!(
                reserved.2 <= limit.2,
                "weighted rate {reserved:?} > {limit:?}"
            );
            assert!(
                reserved.3 <= limit.3,
                "weighted burst {reserved:?} > {limit:?}"
            );
            assert!(
                reserved.4 <= limit.4,
                "concurrency {reserved:?} > {limit:?}"
            );
            for held in &self.records {
                let Some(&share) = self.enforcing.get(&held.holder) else {
                    continue;
                };
                assert!(share.requests.ticks() <= held.granted.requests.ticks());
                assert!(share.requests.burst() <= held.granted.requests.burst());
                assert!(share.weighted.ticks() <= held.granted.weighted.ticks());
                assert!(share.weighted.burst() <= held.granted.weighted.burst());
                assert!(share.concurrency <= held.granted.concurrency);
            }
        }
    }

    #[test]
    fn a_lone_holder_is_granted_the_whole_limit_at_once() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        let settled = fleet.claim(1, hungry());
        assert_eq!(settled.share.requests, RateShare::of(50, 50, 150));
        assert_eq!(settled.share.weighted, RateShare::of(500, 500, 1500));
        assert_eq!(settled.share.concurrency, 10);
        assert!(!settled.pending.any());
        assert_eq!(fleet.enforced(), fleet.limit());
    }

    #[test]
    fn share_moves_only_after_its_holder_attests_the_smaller_share() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        fleet.claim(1, hungry());

        // A second holder arrives. Everything is held, so it is granted
        // nothing yet and told more is coming.
        let arrival = fleet.claim(2, hungry());
        assert!(arrival.share.is_zero());
        assert!(arrival.pending.requests && arrival.pending.weighted);
        assert!(arrival.pending.concurrency);
        fleet.assert_bounded();

        // Asking again changes nothing: the first holder has not let go.
        assert!(fleet.claim(2, hungry()).share.is_zero());

        // The first holder is told to shrink, and its reservation stands
        // until it says it has.
        let shrink = fleet.claim(1, hungry());
        assert_eq!(shrink.share.concurrency, 5);
        assert_eq!(shrink.held.granted.concurrency, 10);
        assert!(fleet.claim(2, hungry()).share.is_zero());

        // Its next claim attests the smaller share, and only then is the
        // difference granted.
        fleet.claim(1, hungry());
        let granted = fleet.claim(2, hungry());
        assert_eq!(granted.share.concurrency, 5);
        assert_eq!(granted.share.requests.rate(), 25);
        assert!(!granted.pending.any());
        assert_eq!(fleet.enforced(), fleet.limit());
        fleet.assert_bounded();
    }

    #[test]
    fn a_limit_smaller_than_the_fleet_stays_with_its_holder() {
        // One slot, two instances: the incumbent keeps it while it wants it.
        let mut fleet = Fleet::new(fleet_limits(5, 10, 1));
        assert_eq!(fleet.claim(1, hungry()).share.concurrency, 1);
        let second = fleet.claim(2, hungry());
        assert_eq!(second.share.concurrency, 0);
        // It wants the slot and has no seat: it is told it is waiting, and
        // serves against the published ceiling rather than refuse. It goes
        // on waiting for as long as the incumbent wants the slot.
        assert!(second.pending.concurrency);
        assert_eq!(fleet.claim(1, hungry()).share.concurrency, 1);
        let still = fleet.claim(2, hungry());
        assert_eq!(still.share.concurrency, 0);
        assert!(still.pending.concurrency);
        // One that wants nothing is waiting for nothing.
        assert!(!fleet.claim(3, ShareDemand::default()).pending.any());

        // The incumbent goes idle and gives the slot up; the other takes it.
        let idle = ShareDemand::default();
        assert_eq!(fleet.claim(1, idle).share.concurrency, 0);
        assert!(fleet.claim(2, hungry()).pending.concurrency);
        fleet.claim(1, idle);
        assert_eq!(fleet.claim(2, hungry()).share.concurrency, 1);
        fleet.assert_bounded();
    }

    #[test]
    fn share_follows_demand_and_a_dead_holders_share_returns_at_expiry() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        let heavy = ShareDemand {
            rates_256: None,
            requests: 90,
            weighted: 900,
            weighted_needed: 0,
            concurrency: 9,
        };
        let light = ShareDemand {
            rates_256: None,
            requests: 10,
            weighted: 100,
            weighted_needed: 0,
            concurrency: 1,
        };
        for _ in 0..3 {
            fleet.claim(1, heavy);
            fleet.claim(2, light);
        }
        // The light holder is given all it needs; the heavy one, which needs
        // more than is left, takes the rest.
        assert_eq!(fleet.enforcing[&HolderId(1)].requests.rate(), 40);
        assert_eq!(fleet.enforcing[&HolderId(2)].requests.rate(), 10);
        assert_eq!(fleet.enforcing[&HolderId(1)].concurrency, 9);
        assert_eq!(fleet.enforced(), fleet.limit());

        // The heavy holder dies. While the survivor needs no more than it
        // holds, it waits for nothing.
        fleet.lapse(1);
        let content = fleet.claim(2, light);
        assert_eq!(content.share.concurrency, 1);
        assert!(!content.pending.any());
        // The dead holder's traffic reaches the survivor. Its part is now
        // the whole limit, which is still reserved: it is told the rest is
        // coming. When the grace runs out it holds everything.
        let waiting = fleet.claim(2, heavy);
        assert_eq!(waiting.share.concurrency, 1);
        assert!(waiting.pending.requests && waiting.pending.concurrency);
        fleet.assert_bounded();
        fleet.expire(1);
        let alone = fleet.claim(2, heavy);
        assert_eq!(alone.share.concurrency, 10);
        assert!(!alone.pending.any());
        assert_eq!(fleet.enforced(), fleet.limit());
    }

    #[test]
    fn a_share_is_sized_to_hold_the_heaviest_quote_its_holder_needs() {
        // Weighted bucket 50/s with capacity 100, split between two holders.
        let mut fleet = Fleet::new(fleet_limits(5, 10, 2));
        let needs = |needed| ShareDemand {
            weighted_needed: needed,
            ..hungry()
        };
        for _ in 0..3 {
            fleet.claim(1, needs(80));
            fleet.claim(2, needs(0));
        }
        let heavy = fleet.enforcing[&HolderId(1)].weighted;
        assert!(heavy.burst() >= 80, "the heavy quote fits: {heavy:?}");
        assert!(!fleet.enforcing[&HolderId(2)].weighted.is_zero());
        fleet.assert_bounded();
    }

    #[test]
    fn a_holder_of_an_older_revision_gives_it_up_before_it_is_divided_again() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        fleet.claim(1, hungry());

        // The account is downgraded.
        fleet.limits = fleet_limits(20, 60, 4);
        fleet.revision = 2;

        let stale = fleet.claim(1, hungry());
        assert!(stale.share.is_zero());
        assert!(stale.pending.requests && stale.pending.concurrency);
        // Its old reservation still stands, so a newcomer is granted nothing
        // out of limits the old share already overfills.
        assert!(fleet.claim(2, hungry()).share.is_zero());

        let fresh = fleet.claim(1, hungry());
        assert_eq!(fresh.held.limits_revision, 2);
        fleet.claim(2, hungry());
        fleet.claim(1, hungry());
        fleet.claim(2, hungry());
        assert_eq!(fleet.enforced(), fleet.limit());
        fleet.assert_bounded();
    }

    /// A weighted bucket seats only the holders whose heaviest quote it can
    /// hold together. One that needs a part and has no seat is told it is
    /// waiting; one that needs nothing of the bucket is not.
    #[test]
    fn a_holder_with_no_seat_for_its_quote_is_told_it_is_waiting() {
        // Weighted bucket 50/s with capacity 100: a quote of 80 fits once.
        let mut fleet = Fleet::new(fleet_limits(5, 10, 2));
        let needs = |needed| ShareDemand {
            weighted_needed: needed,
            ..hungry()
        };
        for _ in 0..3 {
            fleet.claim(1, needs(80));
            fleet.claim(2, needs(80));
        }
        let seated = fleet.claim(1, needs(80));
        assert!(seated.share.weighted.burst() >= 80, "{seated:?}");
        assert!(!seated.pending.weighted);
        let waiting = fleet.claim(2, needs(80));
        assert!(waiting.share.weighted.is_zero(), "{waiting:?}");
        assert!(waiting.pending.weighted);
        let idle = fleet.claim(
            3,
            ShareDemand {
                weighted: 0,
                ..needs(80)
            },
        );
        assert!(idle.share.weighted.is_zero());
        assert!(!idle.pending.weighted);
        fleet.assert_bounded();
    }

    /// A record carries the number of the claim that wrote it, whichever way
    /// the claim was settled, and never one a backend could not keep.
    #[test]
    fn a_record_carries_the_number_of_the_claim_that_wrote_it() {
        let limits = fleet_limits(50, 150, 10);
        let own = HeldShare {
            sequence: 3,
            holder: HolderId(1),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::of(20, 50, 150),
                weighted: RateShare::ZERO,
                concurrency: 4,
            },
            demand: hungry(),
        };
        let claim = |sequence| ShareClaim {
            account: AccountId(7),
            sequence,
            enforcing: own.granted,
            demand: hungry(),
        };
        // Settled against the limits its share was cut from.
        let settled = settle_claim(limits, 1, HolderId(1), Some(&own), &[], &claim(9));
        assert_eq!(settled.held.sequence, 9);
        // Still enforcing a share cut from older limits: told to give it up.
        let stale = settle_claim(limits, 2, HolderId(1), Some(&own), &[], &claim(9));
        assert!(stale.share.is_zero());
        assert_eq!(stale.held.sequence, 9);
        let last = settle_claim(limits, 1, HolderId(1), Some(&own), &[], &claim(u64::MAX));
        assert_eq!(last.held.sequence, MAX_SEQUENCE);

        // Which is what tells a later claim from an earlier one or the same.
        assert!(overtaken(&own, &claim(2)));
        assert!(overtaken(&own, &claim(3)));
        assert!(!overtaken(&own, &claim(4)));
        // At the last number a backend keeps, a higher one is the same one.
        let last = HeldShare {
            sequence: MAX_SEQUENCE,
            ..own
        };
        assert!(overtaken(&last, &claim(u64::MAX)));
    }

    #[test]
    fn an_attestation_never_frees_more_than_was_reserved() {
        let limits = fleet_limits(50, 150, 10);
        let own = HeldShare {
            sequence: 0,
            holder: HolderId(1),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::of(20, 50, 150),
                weighted: RateShare::ZERO,
                concurrency: 4,
            },
            demand: hungry(),
        };
        // The holder claims to enforce far more than it was granted.
        let claim = ShareClaim {
            account: AccountId(7),
            sequence: 0,
            enforcing: LimitShare {
                requests: RateShare::of(50, 50, 150),
                weighted: RateShare::of(500, 500, 1500),
                concurrency: 10,
            },
            demand: ShareDemand::default(),
        };
        let other = HeldShare {
            sequence: 0,
            holder: HolderId(2),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::of(30, 50, 150),
                weighted: RateShare::of(500, 500, 1500),
                concurrency: 6,
            },
            demand: hungry(),
        };
        let settled = settle_claim(limits, 1, HolderId(1), Some(&own), &[other], &claim);
        assert_eq!(settled.held.granted, own.granted);
    }

    /// An attestation that does not fit the bucket the reservation was cut
    /// from frees nothing: neither one whose rate would carry more capacity
    /// than was reserved, nor one that still enforces more capacity than its
    /// rate carries.
    #[test]
    fn an_attestation_that_does_not_fit_its_bucket_frees_nothing() {
        let limit = Some((50, 150));
        let reserved = RateShare::of(20, 50, 150);
        assert_eq!(
            attested_rate(reserved, RateShare::of(10, 50, 150), limit),
            RateShare::of(10, 50, 150)
        );
        // Ten a second carries thirty; the holder still enforces sixty.
        assert_eq!(
            attested_rate(reserved, RateShare::recorded(10, 60), limit),
            reserved
        );
        // The reservation holds less capacity than the lower rate would.
        let shallow = RateShare::recorded(20, 5);
        assert_eq!(
            attested_rate(shallow, RateShare::recorded(10, 1), limit),
            shallow
        );
    }

    /// The record keeps the demand the holder last reported, within the
    /// bound a backend can store, including while it still holds a share cut
    /// from older limits.
    #[test]
    fn a_holders_record_carries_its_latest_demand_bounded() {
        let mut fleet = Fleet::new(fleet_limits(50, 150, 10));
        let greedy = ShareDemand {
            rates_256: None,
            requests: u64::MAX,
            weighted: u64::MAX,
            weighted_needed: 0,
            concurrency: u64::MAX,
        };
        let answer = fleet.claim(1, greedy);
        assert_eq!(answer.held.demand, greedy.bounded());
        assert_eq!(answer.held.demand.requests, ShareDemand::MAX_WEIGHT);

        fleet.revision = 2;
        let stale = fleet.claim(1, ShareDemand::default());
        assert!(stale.share.is_zero());
        assert_eq!(stale.held.demand, ShareDemand::default());
    }

    /// A weighted bucket with no rate or no capacity admits nothing whoever
    /// holds it: no part of it is granted and none is said to be coming.
    #[test]
    fn a_bucket_that_admits_nothing_is_never_shared() {
        for (rate, burst) in [(0, 1500), (500, 0), (0, 0)] {
            let limits = ResolvedLimits::new(1)
                .with_request_rate(nz(50), nz(150))
                .with_weighted_rate(rate, burst)
                .with_limit_scope(LimitScope::Fleet)
                .account_limits();
            let claim = ShareClaim {
                account: AccountId(7),
                sequence: 0,
                enforcing: LimitShare::ZERO,
                demand: hungry(),
            };
            let settled = settle_claim(limits, 1, HolderId(1), None, &[], &claim);
            assert_eq!(settled.share.weighted, RateShare::ZERO, "{rate}/{burst}");
            assert!(!settled.pending.weighted, "{rate}/{burst}");
            assert_eq!(settled.share.requests, RateShare::of(50, 50, 150));
        }
    }

    #[test]
    fn a_malformed_batch_is_refused_whole() {
        let claim = |account| ShareClaim {
            account: AccountId(account),
            sequence: 0,
            enforcing: LimitShare::ZERO,
            demand: hungry(),
        };
        assert_eq!(
            validate_claims(&[claim(1), claim(2), claim(1)]),
            Err(ShareError::DuplicateAccount(AccountId(1)))
        );
        let many: Vec<_> = (0..=MAX_SHARE_CLAIMS as u128).map(claim).collect();
        assert_eq!(
            validate_claims(&many),
            Err(ShareError::TooManyClaims {
                claims: MAX_SHARE_CLAIMS + 1
            })
        );
        assert_eq!(validate_claims(&many[1..]), Ok(()));
    }

    fn demand() -> impl Strategy<Value = ShareDemand> {
        (0u64..200, 0u64..2000, 0u64..40, 0u64..12).prop_map(
            |(requests, weighted, weighted_needed, concurrency)| ShareDemand {
                rates_256: None,
                requests,
                weighted,
                weighted_needed,
                concurrency,
            },
        )
    }

    #[test]
    fn fractional_seating_requires_both_a_tick_and_a_whole_quote() {
        // An oversized quote is skipped. A one-tick budget seats only the
        // highest remaining demand, even when there is capacity for both.
        let parties = [party(1, 0, 1, 2), party(2, 0, 3, 2), party(3, 0, 4, 9)];
        assert_eq!(
            fractional_target(1, 8, &mut parties.clone()),
            RateShare::ZERO
        );
        assert_eq!(
            fractional_target(2, 8, &mut parties.clone()),
            RateShare::from_ticks(1, 4)
        );
        // One spare capacity unit goes to the greater demand.
        assert_eq!(
            fractional_target(2, 7, &mut parties.clone()),
            RateShare::from_ticks(1, 3)
        );
        let mut swapped = parties;
        swapped.swap(0, 1);
        assert_eq!(
            fractional_target(2, 7, &mut swapped),
            RateShare::from_ticks(1, 4)
        );
        for (want, quote, pending) in [(0, 1, false), (1, 9, false), (1, 8, true)] {
            let (_, grant, waiting) = settle_fractional(
                (1, 8),
                HolderId(1),
                RateShare::ZERO,
                want,
                quote,
                &[(HolderId(2), RateShare::ZERO, 3, 8)],
            );
            assert!(grant.is_zero());
            assert_eq!(waiting, pending);
        }
    }

    #[test]
    fn fractional_headroom_waits_for_real_need_and_attestation() {
        let own = RateShare::from_ticks(192, 6);
        let other = RateShare::from_ticks(64, 2);
        let claim = |wanted, quote| {
            settle_fractional(
                (1, 8),
                HolderId(1),
                own,
                32,
                1,
                &[
                    (HolderId(2), other, wanted, quote),
                    (HolderId(3), RateShare::ZERO, 0, 7),
                ],
            )
        };
        // Equal need, both covered. The idle peer's old quote does not count.
        assert_eq!(claim(32, 2), (own, own, false));
        for (wanted, quote) in [(65, 2), (32, 3)] {
            let (held, grant, pending) = claim(wanted, quote);
            assert_eq!(held, own);
            assert!(grant.ticks() < own.ticks());
            assert!(grant.burst() < own.burst());
            assert!(!pending);
        }
        // Free refill alone cannot make a heavy quote usable.
        let (_, grant, pending) = settle_fractional(
            (1, 8),
            HolderId(2),
            other,
            64,
            3,
            &[(HolderId(1), RateShare::from_ticks(100, 6), 32, 1)],
        );
        assert!(grant.ticks() >= 64 && grant.burst() == 2 && pending);
    }

    #[test]
    fn a_legacy_join_waits_for_the_fractional_reservations() {
        for idle in [true, false] {
            let mut fleet = Fleet::new(fleet_limits(5, 10, 10));
            let modern = ShareDemand {
                rates_256: Some(RateDemand {
                    requests: 128,
                    weighted: 0,
                }),
                requests: 1,
                ..ShareDemand::default()
            };
            for _ in 0..3 {
                for holder in 1..=2 {
                    fleet.claim(holder, modern);
                }
            }
            assert_eq!(fleet.enforcing[&HolderId(1)].requests.ticks(), 640);
            let arrival = fleet.claim(3, hungry());
            assert!(arrival.pending.requests && arrival.share.requests.is_zero());
            let demand = if idle {
                ShareDemand {
                    requests: 0,
                    rates_256: Some(RateDemand::default()),
                    ..modern
                }
            } else {
                modern
            };
            let shrink = fleet.claim(1, demand);
            assert!(shrink.share.requests.is_zero());
            assert_eq!(shrink.pending.requests, !idle);
            assert_eq!(shrink.held.granted.requests.ticks(), 640);
            assert!(fleet.claim(3, hungry()).share.requests.is_zero());
            for _ in 0..4 {
                fleet.claim(1, demand);
                fleet.claim(2, modern);
                let legacy = fleet.claim(3, hungry());
                assert_eq!(legacy.share.requests.ticks() % 256, 0);
                fleet.assert_bounded();
            }
            assert_eq!(fleet.enforced().0, 5 * 256);
            assert!(!fleet.enforcing[&HolderId(3)].requests.is_zero());
            fleet.expire(3);
            for _ in 0..4 {
                fleet.claim(1, modern);
                fleet.claim(2, modern);
                fleet.assert_bounded();
            }
            assert_eq!(fleet.enforced().0, 5 * 256);
        }
    }

    fn with_fractional_rates(mut demand: ShareDemand) -> ShareDemand {
        demand.rates_256 = Some(RateDemand {
            requests: demand.requests * 17,
            weighted: demand.weighted * 29,
        });
        demand
    }

    fn party(holder: u128, granted: u64, demand: u64, least: u64) -> Party {
        Party {
            holder: HolderId(holder),
            granted,
            demand,
            least,
        }
    }

    #[test]
    fn a_need_is_met_before_headroom_and_the_short_share_equally() {
        // Everyone's need fits: each has it, and the rest follows need.
        assert_eq!(
            fair_parts(100, &[party(1, 0, 30, 1), party(2, 0, 10, 1)]),
            vec![75, 25]
        );
        // The small need is met whole; the two that need more than is left
        // share the rest equally.
        assert_eq!(
            fair_parts(
                100,
                &[party(1, 0, 500, 1), party(2, 0, 10, 1), party(3, 0, 90, 1)]
            ),
            vec![45, 10, 45]
        );
        // An uneven division leaves its odd unit with the incumbent.
        assert_eq!(
            fair_parts(3, &[party(1, 1, 4, 1), party(2, 2, 4, 1)]),
            vec![1, 2]
        );
        assert_eq!(
            fair_parts(3, &[party(1, 2, 4, 1), party(2, 1, 4, 1)]),
            vec![2, 1]
        );
    }

    #[test]
    fn a_party_with_no_need_takes_no_part() {
        assert_eq!(
            fair_parts(100, &[party(1, 40, 30, 1), party(2, 60, 0, 1)]),
            vec![100, 0]
        );
        assert_eq!(fair_parts(100, &[party(1, 40, 0, 1)]), vec![0]);
    }

    /// A share that covers its holder's need is left where it is while no
    /// other holder is short, however the headroom would otherwise be
    /// spread; it is given up when another holder is short, and when its
    /// own holder needs nothing.
    #[test]
    fn a_share_that_covers_its_need_is_left_alone_unless_another_is_short() {
        let limits = fleet_limits(50, 150, 10);
        let holding =
            |holder: u128, rate: u64, slots: u32, need: u64, slots_needed: u64| HeldShare {
                sequence: 0,
                holder: HolderId(holder),
                limits_revision: 1,
                granted: LimitShare {
                    requests: RateShare::of(rate, 50, 150),
                    weighted: RateShare::ZERO,
                    concurrency: slots,
                },
                demand: ShareDemand {
                    rates_256: None,
                    requests: need,
                    weighted: 0,
                    weighted_needed: 0,
                    concurrency: slots_needed,
                },
            };
        let claim = |held: &HeldShare, need: u64, slots_needed: u64| ShareClaim {
            account: AccountId(7),
            sequence: 0,
            enforcing: held.granted,
            demand: ShareDemand {
                rates_256: None,
                requests: need,
                weighted: 0,
                weighted_needed: 0,
                concurrency: slots_needed,
            },
        };
        // The claimant holds thirty a second and six slots and needs ten and
        // two. Spread by need its part would be smaller.
        let own = holding(1, 30, 6, 10, 2);
        let settle = |others: &[HeldShare], need: u64, slots_needed: u64| {
            settle_claim(
                limits,
                1,
                HolderId(1),
                Some(&own),
                others,
                &claim(&own, need, slots_needed),
            )
        };

        // The other holds exactly what it needs: nobody is short, and the
        // claimant's share stands, with nothing pending.
        let content = holding(2, 20, 4, 20, 4);
        let idle = holding(3, 0, 0, 0, 0);
        for others in [vec![content], vec![content, idle]] {
            let left = settle(&others, 10, 2);
            assert_eq!(left.share, own.granted);
            assert_eq!(left.held.granted, own.granted);
            assert!(!left.pending.any());
        }

        // The other needs more than it holds: the claimant gives way, in
        // each dimension the other is short in.
        let short_of_rate = holding(2, 20, 4, 30, 4);
        let gave = settle(&[short_of_rate], 10, 2);
        assert!(gave.share.requests.rate() < 30, "{gave:?}");
        assert_eq!(gave.share.concurrency, 6);
        let short_of_slots = holding(2, 20, 4, 20, 7);
        let gave = settle(&[short_of_slots], 10, 2);
        assert_eq!(gave.share.requests.rate(), 30);
        assert!(gave.share.concurrency < 6, "{gave:?}");
        // What it gives is told, and stays reserved until it attests it.
        assert_eq!(gave.held.granted, own.granted);

        // The claimant needs nothing: it gives everything up, short or not.
        let gone = settle(&[content], 0, 0);
        assert_eq!(gone.share.requests, RateShare::ZERO);
        assert_eq!(gone.share.concurrency, 0);
    }

    /// More is coming only to a holder still short of what it needs. One
    /// that has grown to exactly its need, with its headroom held elsewhere,
    /// waits for nothing.
    #[test]
    fn a_holder_given_exactly_its_need_waits_for_nothing() {
        let limits = fleet_limits(50, 150, 10);
        // The other holds forty a second and eight slots, more than the
        // thirty and six it needs; ten and two are free.
        let other = HeldShare {
            sequence: 0,
            holder: HolderId(2),
            limits_revision: 1,
            granted: LimitShare {
                requests: RateShare::of(40, 50, 150),
                weighted: RateShare::ZERO,
                concurrency: 8,
            },
            demand: ShareDemand {
                rates_256: None,
                requests: 30,
                weighted: 0,
                weighted_needed: 0,
                concurrency: 6,
            },
        };
        let needing = |requests: u64, concurrency: u64| ShareClaim {
            account: AccountId(7),
            sequence: 0,
            enforcing: LimitShare::ZERO,
            demand: ShareDemand {
                rates_256: None,
                requests,
                weighted: 0,
                weighted_needed: 0,
                concurrency,
            },
        };
        // It needs exactly what is free: its part with headroom would be
        // more, and it is not told to wait for that.
        let exact = settle_claim(limits, 1, HolderId(1), None, &[other], &needing(10, 2));
        assert_eq!(exact.share.requests.rate(), 10);
        assert_eq!(exact.share.concurrency, 2);
        assert!(!exact.pending.any());
        // It needs one more than is free: it is told the rest is coming.
        let short = settle_claim(limits, 1, HolderId(1), None, &[other], &needing(11, 3));
        assert_eq!(short.share.requests.rate(), 10);
        assert_eq!(short.share.concurrency, 2);
        assert!(short.pending.requests && short.pending.concurrency);

        // Two holders that each need eight slots of ten. The claimant is
        // granted its equal part out of what is free, and though that is
        // less than it needs, nothing more is coming: the limit is short.
        let contender = HeldShare {
            sequence: 0,
            granted: LimitShare {
                concurrency: 5,
                ..LimitShare::ZERO
            },
            demand: ShareDemand {
                concurrency: 8,
                ..ShareDemand::default()
            },
            ..other
        };
        let equal = settle_claim(limits, 1, HolderId(1), None, &[contender], &needing(0, 8));
        assert_eq!(equal.share.concurrency, 5);
        assert!(!equal.pending.concurrency);
    }

    /// A party whose least is more than an equal part takes its least first,
    /// so a small need beside it is given what is left and no more.
    #[test]
    fn a_large_least_is_honoured_before_a_small_need_is_met() {
        assert_eq!(
            fair_parts(10, &[party(1, 0, 5, 1), party(2, 0, 9, 9)]),
            vec![1, 9]
        );
        assert_eq!(
            fair_parts(10, &[party(1, 0, 9, 9), party(2, 0, 5, 1)]),
            vec![9, 1]
        );
        // The limit cannot seat both leasts: the needier is seated alone.
        assert_eq!(
            fair_parts(10, &[party(1, 0, 5, 2), party(2, 0, 9, 9)]),
            vec![0, 10]
        );
    }

    proptest! {
        /// The parts of one limit sum to exactly it whenever anyone is
        /// seated, and nobody is handed a part too small to use.
        #[test]
        fn fair_parts_sum_to_the_limit_and_respect_every_least(
            limit in 1u64..10_000,
            parties in proptest::collection::vec((0u64..1000, 0u64..1000, 1u64..50), 1..8),
        ) {
            let parties: Vec<Party> = parties
                .into_iter()
                .enumerate()
                .map(|(index, (granted, demand, least))| Party {
                    holder: HolderId(index as u128),
                    granted,
                    demand,
                    least,
                })
                .collect();
            let parts = fair_parts(limit, &parties);
            let total: u64 = parts.iter().sum();
            prop_assert!(total <= limit);
            for (party, &part) in parties.iter().zip(&parts) {
                prop_assert!(part == 0 || part >= party.least);
                prop_assert!(party.demand > 0 || part == 0);
            }
            if parts.iter().any(|&part| part > 0) {
                prop_assert_eq!(total, limit);
            }
            if parties.iter().any(|party| party.demand > 0 && party.least <= limit) {
                prop_assert_eq!(total, limit);
            }
        }

        /// The division is max-min. When the limit covers every seated
        /// party's need, each is given at least its need. When it does not,
        /// nobody is given more than it needs, and a party left short of its
        /// need holds at least as much as every other party, to within the
        /// unit an uneven division leaves over, unless that other holds only
        /// its own need or its own least.
        #[test]
        fn nobody_is_short_while_another_holds_more_than_it_needs(
            limit in 1u64..10_000,
            parties in proptest::collection::vec((0u64..1000, 1u64..4000, 1u64..3000), 1..8),
        ) {
            let parties: Vec<Party> = parties
                .into_iter()
                .enumerate()
                .map(|(index, (granted, demand, least))| Party {
                    holder: HolderId(index as u128),
                    granted,
                    demand,
                    least,
                })
                .collect();
            let parts = fair_parts(limit, &parties);
            prop_assert!(parts.iter().sum::<u64>() <= limit);
            let seated: Vec<usize> = (0..parties.len()).filter(|&index| parts[index] > 0).collect();
            let wanted: u64 = seated
                .iter()
                .map(|&index| parties[index].demand.max(parties[index].least))
                .sum();
            for &index in &seated {
                let need = parties[index].demand.max(parties[index].least);
                if wanted <= limit {
                    prop_assert!(parts[index] >= need, "{parts:?} of {limit} for {parties:?}");
                    continue;
                }
                prop_assert!(parts[index] <= need, "{parts:?} of {limit} for {parties:?}");
                if parts[index] < need {
                    for &other in &seated {
                        let fair = parts[other] <= parts[index] + 1
                            || parts[other] <= parties[other].least;
                        prop_assert!(fair, "{parts:?} of {limit} for {parties:?}");
                    }
                }
            }
        }

        /// Whatever holders claim, in whatever order, with whatever demand,
        /// and whenever some of them die: reservations never sum past the
        /// limit and nobody enforces more than is reserved for it.
        #[test]
        fn reservations_never_sum_past_the_limit(
            rate in 1u32..200,
            burst in 1u32..400,
            concurrency in 1u32..16,
            steps in proptest::collection::vec((0u128..4, demand(), 0u8..6), 1..60),
            fractional in 0u8..=15,
        ) {
            let mut fleet = Fleet::new(fleet_limits(rate, burst, concurrency));
            for (holder, demand, fate) in steps {
                let demand = if fractional & (1 << holder) != 0 { with_fractional_rates(demand) } else { demand };
                match fate {
                    0 => fleet.lapse(holder),
                    1 => fleet.expire(holder),
                    _ => {
                        fleet.claim(holder, demand);
                    }
                }
                fleet.assert_bounded();
            }
        }

        /// Under steady demand the fleet settles: within three rounds nothing
        /// is pending and what the holders enforce stops changing.
        #[test]
        fn steady_demand_settles_within_three_rounds(
            rate in 1u32..200,
            burst in 1u32..400,
            concurrency in 1u32..16,
            mut demands in proptest::collection::vec(demand(), 1..5),
            fractional in any::<bool>(),
        ) {
            let mut fleet = Fleet::new(fleet_limits(rate, burst, concurrency));
            if fractional { demands.iter_mut().for_each(|d| *d = with_fractional_rates(*d)); }
            for _ in 0..3 {
                for (holder, demand) in demands.iter().enumerate() {
                    fleet.claim(holder as u128, *demand);
                }
            }
            let settled = fleet.enforcing.clone();
            for (holder, demand) in demands.iter().enumerate() {
                let answer = fleet.claim(holder as u128, *demand);
                // Only a holder with no seat is still waiting: one that
                // needs a part and holds none of it.
                prop_assert!(
                    !answer.pending.requests
                        || (answer.share.requests.is_zero() && demand.requests > 0),
                    "{answer:?}"
                );
                prop_assert!(
                    !answer.pending.weighted
                        || (answer.share.weighted.is_zero() && demand.weighted > 0),
                    "{answer:?}"
                );
                prop_assert!(
                    !answer.pending.concurrency
                        || (answer.share.concurrency == 0 && demand.concurrency > 0),
                    "{answer:?}"
                );
            }
            prop_assert_eq!(&fleet.enforcing, &settled);
            fleet.assert_bounded();

            // In agreement, every dimension someone wants is handed out
            // whole: the limit is what the fleet serves.
            let (enforced, limit) = (fleet.enforced(), fleet.limit());
            if demands.iter().any(|demand| demand.concurrency > 0) {
                prop_assert_eq!(enforced.4, limit.4);
            }
            if demands.iter().any(|demand| demand.requests > 0) {
                prop_assert_eq!(enforced.0, limit.0);
            }
        }
    }
}

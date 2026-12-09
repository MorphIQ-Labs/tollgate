//! Billing-cycle periods (#186): allowance periods an external billing system
//! starts one at a time, each with its own end.
//!
//! A calendar schedule crosses its boundary on the roller's clock. A
//! subscription renews on the customer's own date, and an upgrade starts a new
//! cycle mid-month, so a [`Period::BillingCycle`](tollgate_core::Period::BillingCycle)
//! account's periods are started by [`AdminStore::start_billing_period`]
//! instead. Starts group into cycles, a cycle funds at most its highest
//! authorized allowance, and renewals' ends advance at least 27 days each
//! time ([`plan_start`]). The start that opens a cycle has the ledger effect
//! of a boundary crossing: the unspent allowance expires, top-ups persist, and
//! the schedule's allowance is deposited. An upgrade that resets the billing
//! date opens a cycle too, as a billing system charges a full new period
//! (#194); any other start while the cycle is open deposits only an increase
//! over the cycle's allowance.
//!
//! [`AdminStore::start_billing_period`]: crate::AdminStore::start_billing_period

use jiff::{SignedDuration, Timestamp};
use tollgate_core::CostUnits;

use crate::StoreError;

/// The longest a billing period may run, from its start to its `ends_at`.
///
/// Long enough for any monthly cycle and its payment retries, and short
/// enough that a subscription that stops renewing stops funding its account
/// within weeks: the roller expires a period's allowance at its end whether or
/// not a successor starts.
pub const MAX_BILLING_PERIOD: SignedDuration = SignedDuration::from_hours(45 * 24);

/// The least a new billing cycle's end must advance past the previous cycle's
/// end: a calendar month at its shortest, less a day, so a billing system that
/// anchors periods at local midnight still renews across a daylight-saving
/// change, which shortens a 28-day February period by an hour in UTC.
///
/// It is what bounds funding over time. A renewal funds at most one
/// allowance, and is funded before its end, so with ends at least this far
/// apart a caller cannot refill an account by opening short cycles: however
/// late a renewal is processed, a window of length W holds at most
/// (W + 45 days) / 27 days + 1 funded renewals. Between them, only an upgrade
/// that resets the billing date opens a cycle, and only to a strictly higher
/// allowance than the open cycle's, so the caller's ceiling ends that run. Two can be funded close together once, when a renewal
/// processed late ends just after the cycle before it; the next must then end
/// 27 days later still. It is measured between ends, not from the processing
/// time, so a renewal of a 28-day February period, or one paid late after
/// retries, still starts. It also tells a renewal from an amendment: a start
/// while a cycle is open that ends this far past the cycle's end, and does not
/// raise its allowance, is the next cycle arriving early, and is refused
/// rather than taken as an amendment. One that raises it is an upgrade that
/// resets the billing date, and opens a new cycle however late it comes.
pub const MIN_BILLING_PERIOD: SignedDuration = SignedDuration::from_hours(27 * 24);

/// The longest [`BillingPeriodId`], in bytes.
pub const MAX_BILLING_PERIOD_ID_LEN: usize = 128;

/// The most starts one billing cycle records, the one that opened it
/// included (#186). Every start is kept for the account's lifetime, because
/// its id is the idempotency key, so this is what bounds that record. A cycle
/// an upgrade that resets the billing date opens carries the count of the
/// cycle it replaces (#194), so the bound is per renewal interval: a renewal
/// and the resets after it. Every start of an interval falls after the
/// previous interval's last end and before its own, and each renewal ends at
/// least [`MIN_BILLING_PERIOD`] after the end before it, so a window of length
/// W meets at most W / 27 days + 2 intervals, each recording at most this many
/// starts. The bound is per cycle, not per
/// 27 days: one cycle's last starts and the next one's first can fall on the
/// same day, and a short first cycle can be followed at once by a second.
///
/// A legitimate cycle records its opening and one start per plan change the
/// customer makes in it. Sixty-four admits a plan change every half day of a
/// 31-day month; a billing system sending more is looping, and an operator can
/// still deposit for its customer. A start past it is
/// [`BillingPeriodError::CycleFull`], retryable once the cycle has ended.
pub const MAX_STARTS_PER_CYCLE: u32 = 64;

/// The caller's identifier for one billing period, such as an invoice id.
///
/// It is the idempotency key of a start: a period an account has already
/// started never starts again, so a retried or reordered event cannot fund the
/// account twice. One to [`MAX_BILLING_PERIOD_ID_LEN`] visible ASCII bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "wire", derive(serde::Serialize))]
#[cfg_attr(feature = "wire", serde(transparent))]
pub struct BillingPeriodId(String);

impl BillingPeriodId {
    /// Validate `id`.
    ///
    /// # Errors
    /// Refuses an empty id, one longer than [`MAX_BILLING_PERIOD_ID_LEN`]
    /// bytes, or one with a byte that is not visible ASCII.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidBillingPeriodId> {
        let id = id.into();
        if id.is_empty()
            || id.len() > MAX_BILLING_PERIOD_ID_LEN
            || !id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(InvalidBillingPeriodId);
        }
        Ok(Self(id))
    }

    /// The identifier as the caller gave it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(feature = "wire")]
impl<'de> serde::Deserialize<'de> for BillingPeriodId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let id = String::deserialize(deserializer)?;
        Self::new(id).map_err(serde::de::Error::custom)
    }
}

/// A [`BillingPeriodId`] that is empty, too long, or not visible ASCII.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidBillingPeriodId;

impl std::fmt::Display for InvalidBillingPeriodId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a billing period id is 1 to {MAX_BILLING_PERIOD_ID_LEN} visible ASCII bytes"
        )
    }
}

impl std::error::Error for InvalidBillingPeriodId {}

/// A request to start one billing period.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BillingPeriodStart {
    /// The caller's identifier, and the start's idempotency key.
    pub period_id: BillingPeriodId,
    /// When the period's allowance expires if no successor has started. After
    /// the start and at most [`MAX_BILLING_PERIOD`] after it.
    pub ends_at: Timestamp,
    /// The largest allowance this caller may deposit, or `None` for no limit.
    /// A provisioner passes its identity's budget ceiling, which the store
    /// compares with the schedule's allowance under the same lock as the
    /// deposit, so a concurrent schedule change cannot slip past it.
    pub allowance_ceiling: Option<CostUnits>,
}

/// One accepted billing-period start, as the store recorded it.
///
/// Every start belongs to a cycle (#186). A start that opens a cycle begins
/// it, as does an upgrade that resets the billing date; any other start while
/// the cycle is open amends it, so it shares the cycle's `started_at`, unless
/// its end re-anchors the cycle at the start's own time ([`plan_start`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct BillingPeriod {
    /// The caller's identifier.
    pub period_id: BillingPeriodId,
    /// The cycle's start: for the start that opened it, the call's `now`, or
    /// one microsecond after the previous period's start if that is later, so
    /// every cycle starts strictly after the period it replaces; for one that
    /// re-anchored it, that start's `now`.
    pub started_at: Timestamp,
    /// The cycle's end after this start: when its allowance expires if no new
    /// cycle starts.
    pub ends_at: Timestamp,
    /// The cycle's allowance after this start: the highest allowance
    /// authorized in it, and so the most it has funded.
    pub allowance: CostUnits,
}

/// The cycle an account's start history leaves current (#186): the latest
/// cycle start, its latest end and its highest authorized allowance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BillingCycle {
    /// When the cycle began, or was last re-anchored ([`plan_start`]).
    pub started_at: Timestamp,
    /// When it ends, unless amended later.
    pub ends_at: Timestamp,
    /// The most it has funded.
    pub allowance: CostUnits,
    /// How many starts the cycle has recorded, the one that opened it
    /// included; at most [`MAX_STARTS_PER_CYCLE`].
    pub starts: u32,
    /// Whether an operator's start opened or amended the cycle. While such a
    /// cycle is open, a provisioner may not leave it, since leaving expires
    /// what the operator funded (#186).
    pub operator_funded: bool,
}

impl BillingCycle {
    /// Whether the cycle is open: before its end by the caller's clock, and
    /// not already passed by the ledger's period start, which a rollover that
    /// closed it moves to its end. The caller's `now` is read before the
    /// account lock, so the ledger decides too.
    #[must_use]
    pub fn open_at(&self, now: Timestamp, period_start: Timestamp) -> bool {
        now < self.ends_at && period_start < self.ends_at
    }

    /// Whether a provisioner leaving this cycle at `now` would expire what an
    /// operator funded (#186): an operator's start opened or amended it, and
    /// it is still open.
    #[must_use]
    pub fn holds_against_leaving(&self, now: Timestamp, period_start: Timestamp) -> bool {
        self.operator_funded && self.open_at(now, period_start)
    }

    /// The cycle after `plan` is applied to `self`, the account's current
    /// cycle, for a start whose schedule allowance is `allowance` and whose
    /// end is `ends_at`, by an operator when `by_operator`.
    #[must_use]
    pub fn after(
        current: Option<BillingCycle>,
        plan: StartPlan,
        allowance: CostUnits,
        ends_at: Timestamp,
        by_operator: bool,
    ) -> BillingCycle {
        match (plan, current) {
            (
                StartPlan::Amend {
                    started_at,
                    allowance,
                    ..
                },
                Some(cycle),
            ) => BillingCycle {
                started_at,
                ends_at,
                allowance,
                starts: cycle.starts.saturating_add(1),
                operator_funded: cycle.operator_funded || by_operator,
            },
            (StartPlan::NewCycle { started_at, starts }, _) => BillingCycle {
                started_at,
                ends_at,
                allowance,
                starts,
                operator_funded: by_operator,
            },
            (StartPlan::Amend { started_at, .. }, None) => BillingCycle {
                started_at,
                ends_at,
                allowance,
                starts: 1,
                operator_funded: by_operator,
            },
        }
    }
}

/// What an accepted start does to the ledger (#186).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartPlan {
    /// Open a new cycle at `started_at`: expire the unspent allowance and
    /// deposit the schedule's allowance in its place.
    NewCycle {
        /// The new cycle's start.
        started_at: Timestamp,
        /// The starts the new cycle has recorded, this one included: one
        /// after a renewal, and one more than the open cycle's for an upgrade
        /// that resets the billing date, so resets do not restart the count
        /// [`MAX_STARTS_PER_CYCLE`] bounds.
        starts: u32,
    },
    /// Amend the open cycle: deposit `deposit`, the increase of the
    /// schedule's allowance over the cycle's, and record the new end and
    /// allowance. The ledger's period start does not move.
    Amend {
        /// The cycle's start: unchanged, or `now` when the end re-anchors it.
        started_at: Timestamp,
        /// Units to deposit, zero when the schedule is not above the cycle.
        deposit: CostUnits,
        /// The cycle's allowance afterwards.
        allowance: CostUnits,
    },
}

/// Decide a start that is not a repeat, on a billing-cycle account whose
/// schedule allowance is `allowance` (#186). Both backends call this under
/// the account's lock, with the history's current cycle and the ledger's
/// period start.
///
/// While a cycle is open (`now` before its end, and the rollover has not
/// closed it), every start belongs to it: one ending earlier is a late event
/// for an earlier cycle and is refused; one ending [`MIN_BILLING_PERIOD`] or
/// more past the cycle's end without raising its allowance is the next cycle
/// arriving early, refused while the cycle is open; and one past the cycle's
/// [`MAX_STARTS_PER_CYCLE`] is refused until it ends.
///
/// An upgrade, a start whose allowance is above the cycle's, is never refused
/// for its timing. One that resets the billing date, ending later than the
/// cycle, opens a new cycle at `now` with the full allowance, as a billing
/// system charges a full new period (#194). Its end must be within
/// [`MAX_BILLING_PERIOD`] of its start but is not spaced from the open
/// cycle's, and its start count carries over. One that keeps the date amends.
///
/// Any other start amends the cycle: it funds only the increase over the
/// cycle's allowance and keeps or extends the end. An end more than
/// [`MAX_BILLING_PERIOD`] after the cycle began re-anchors it: the cycle
/// starts again at `now`, as a billing-date change on the same plan does, and
/// only an end more than [`MAX_BILLING_PERIOD`] after `now` is refused.
/// Re-anchoring moves neither the ledger's period start nor the allowance, so
/// leases continue. So an amendment never refunds a cycle, and moving an end
/// later never brings the next full allowance sooner; only a strictly higher
/// allowance does, which the caller's ceiling bounds.
///
/// Once the cycle has ended, a start ending no later than it is a late event
/// and is refused, and any other opens a new cycle with the full allowance,
/// ending within [`MAX_BILLING_PERIOD`] of its start and at least
/// [`MIN_BILLING_PERIOD`] after the previous cycle's end.
///
/// # Errors
/// [`BillingPeriodError::Superseded`], [`BillingPeriodError::CycleOpen`],
/// [`BillingPeriodError::CycleFull`] or [`BillingPeriodError::EndOutOfRange`];
/// a start past the representable range is a storage error.
pub fn plan_start(
    cycle: Option<BillingCycle>,
    allowance: CostUnits,
    ends_at: Timestamp,
    now: Timestamp,
    period_start: Timestamp,
) -> Result<StartPlan, BillingPeriodError> {
    let open = cycle.filter(|cycle| cycle.open_at(now, period_start));
    if let Some(cycle) = open {
        if ends_at < cycle.ends_at {
            return Err(BillingPeriodError::Superseded {
                open_until: cycle.ends_at,
            });
        }
        // The next cycle arriving early: retrying after the end succeeds. An
        // upgrade is never taken for it: a raised allowance is a plan change,
        // however late in the cycle it comes, and amends like any other.
        let next = cycle.ends_at.checked_add(MIN_BILLING_PERIOD).ok();
        let upgrade = allowance > cycle.allowance;
        if !upgrade && next.is_none_or(|next| ends_at >= next) {
            return Err(BillingPeriodError::CycleOpen {
                open_until: cycle.ends_at,
            });
        }
        if cycle.starts >= MAX_STARTS_PER_CYCLE {
            return Err(BillingPeriodError::CycleFull {
                open_until: cycle.ends_at,
            });
        }
        // An upgrade that resets the billing date: the billing system charges
        // a full new period now and credits the unused old one, so the start
        // opens a new cycle with the full allowance, as a renewal does. It is
        // not spaced from the open cycle's end, since an upgrade is never
        // refused; its start count carries over, so a looping integration
        // still meets the cycle's limit. One that keeps the date amends.
        if upgrade && ends_at > cycle.ends_at {
            let started_at = next_period_start(now, period_start)?;
            check_period_end(None, started_at, ends_at)?;
            return Ok(StartPlan::NewCycle {
                started_at,
                starts: cycle.starts.saturating_add(1),
            });
        }
        // An end past the cycle's bound re-anchors it: a plan change that
        // resets the customer's billing date starts the cycle again now,
        // funding only the increase, as any amendment does. Only an end more
        // than the bound from now is refused, and a retry nearer it succeeds.
        let reach = |started_at: Timestamp| {
            started_at
                .checked_add(MAX_BILLING_PERIOD)
                .is_ok_and(|latest| ends_at <= latest)
        };
        let started_at = if reach(cycle.started_at) {
            cycle.started_at
        } else {
            let anchor = whole_micros(now)?;
            if !reach(anchor) {
                return Err(BillingPeriodError::EndOutOfRange { started_at: anchor });
            }
            anchor
        };
        return Ok(StartPlan::Amend {
            started_at,
            deposit: allowance
                .checked_sub(cycle.allowance)
                .unwrap_or(CostUnits::ZERO),
            allowance: allowance.max(cycle.allowance),
        });
    }
    // A late event for a cycle that has ended, or for an earlier one.
    if let Some(cycle) = cycle.filter(|cycle| ends_at <= cycle.ends_at) {
        return Err(BillingPeriodError::Superseded {
            open_until: cycle.ends_at,
        });
    }
    let started_at = next_period_start(now, period_start)?;
    check_period_end(cycle.map(|cycle| cycle.ends_at), started_at, ends_at)?;
    Ok(StartPlan::NewCycle {
        started_at,
        starts: 1,
    })
}

/// What a start did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "wire", serde(tag = "outcome", rename_all = "snake_case"))]
pub enum BillingPeriodOutcome {
    /// A new period began: `expired` units of the previous allowance expired
    /// and `period.allowance` was deposited.
    Started {
        /// The period now in force.
        period: BillingPeriod,
        /// Unspent allowance the previous period lost.
        expired: CostUnits,
    },
    /// The start amended the open cycle (#186): `deposited` units, the
    /// increase of the schedule's allowance over the cycle's, were added, and
    /// the cycle kept or extended its end. Nothing expired.
    Amended {
        /// The cycle after the amendment.
        period: BillingPeriod,
        /// Units deposited, zero when the schedule was not above the cycle.
        deposited: CostUnits,
    },
    /// This account already started a period with this id and the same end.
    /// Nothing moved, whether or not that period is still the current one.
    AlreadyStarted {
        /// The period as it was first started.
        period: BillingPeriod,
    },
}

/// Why a billing period did not start. Nothing moved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BillingPeriodError {
    /// No such account.
    UnknownAccount,
    /// A provisioner's start on an account an operator created (#39).
    NotProvisioned,
    /// A provisioner's start on an account outside its scope (#187).
    NotOwned,
    /// The account's schedule is not a billing cycle. Its periods follow a
    /// calendar, or it has no allowance at all.
    NotBillingCycle,
    /// This account already started a period with this id and a different
    /// end. The id is not reusable.
    Conflict {
        /// The period as it was first started.
        existing: BillingPeriod,
    },
    /// The account's latest cycle ends at or after this start's end, and the
    /// start is not an amendment of it: a late event for that cycle or an
    /// earlier one. A cycle's end never moves earlier, so a late event can
    /// never replace a newer cycle.
    Superseded {
        /// When the latest cycle ends.
        open_until: Timestamp,
    },
    /// The next cycle arrived while this one is open: its end is
    /// [`MIN_BILLING_PERIOD`] or more past the open cycle's, and it does not
    /// raise the cycle's allowance, which would make it an upgrade. A retry succeeds
    /// once the open cycle has ended and `ends_at` is within
    /// [`MAX_BILLING_PERIOD`] of the retry.
    CycleOpen {
        /// When the open cycle ends.
        open_until: Timestamp,
    },
    /// The open cycle has recorded [`MAX_STARTS_PER_CYCLE`] starts. A retry
    /// succeeds once it has ended.
    CycleFull {
        /// When the open cycle ends.
        open_until: Timestamp,
    },
    /// A new cycle's `ends_at` is not after its start, more than
    /// [`MAX_BILLING_PERIOD`] after it, or less than [`MIN_BILLING_PERIOD`]
    /// after the previous cycle's end; or an amendment's is more than
    /// [`MAX_BILLING_PERIOD`] after both the open cycle's start and `now`.
    /// An end too far from the start can succeed later, once that end is
    /// near enough; no other retry does.
    EndOutOfRange {
        /// The start the period would have had.
        started_at: Timestamp,
    },
    /// The schedule's allowance is above the caller's ceiling.
    AboveCeiling {
        /// The schedule's allowance.
        allowance: CostUnits,
        /// The caller's ceiling.
        ceiling: CostUnits,
    },
    /// The deposit would leave the backend's unit domain.
    UnitsOutOfRange,
    /// A backend failure unrelated to domain rules.
    Storage(StoreError),
}

impl std::fmt::Display for BillingPeriodError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BillingPeriodError::UnknownAccount => f.write_str("no such account"),
            BillingPeriodError::NotProvisioned => {
                f.write_str("account was not created by a provisioner")
            }
            BillingPeriodError::NotOwned => {
                f.write_str("account was created by another provisioner identity")
            }
            BillingPeriodError::NotBillingCycle => {
                f.write_str("the account's budget schedule is not a billing cycle")
            }
            BillingPeriodError::Conflict { .. } => f.write_str(
                "the account already started a billing period with this id and a different end",
            ),
            BillingPeriodError::Superseded { open_until } => write!(
                f,
                "the account's billing cycle ending at {open_until} supersedes this start"
            ),
            BillingPeriodError::CycleOpen { open_until } => write!(
                f,
                "the billing cycle open until {open_until} has not ended; start the next one after it ends"
            ),
            BillingPeriodError::CycleFull { open_until } => write!(
                f,
                "the billing cycle open until {open_until} has recorded {MAX_STARTS_PER_CYCLE} starts; start the next one after it ends"
            ),
            BillingPeriodError::EndOutOfRange { .. } => write!(
                f,
                "a billing cycle must end after its start and within {} days of it, and a new one at least {} days after the previous cycle's end",
                MAX_BILLING_PERIOD.as_hours() / 24,
                MIN_BILLING_PERIOD.as_hours() / 24
            ),
            BillingPeriodError::AboveCeiling { .. } => {
                f.write_str("the schedule's allowance is above the caller's budget ceiling")
            }
            BillingPeriodError::UnitsOutOfRange => {
                f.write_str("the allowance would leave the backend's unit domain")
            }
            BillingPeriodError::Storage(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for BillingPeriodError {}

impl From<StoreError> for BillingPeriodError {
    fn from(error: StoreError) -> Self {
        BillingPeriodError::Storage(error)
    }
}

/// The start a new period takes: `now` at microsecond precision, or one
/// microsecond after `previous` if that is later.
///
/// Strictly after `previous` because the ledger decides whether a lease's
/// allowance lapsed by comparing period starts: a lease taken in the replaced
/// period must compare as older than the new one. Microseconds because that is
/// the precision a persistent backend stores.
///
/// # Errors
/// Refuses a start past the representable range, which only a corrupt ledger
/// can reach.
pub fn next_period_start(now: Timestamp, previous: Timestamp) -> Result<Timestamp, StoreError> {
    let now = whole_micros(now)?;
    let successor = previous
        .checked_add(SignedDuration::from_micros(1))
        .map_err(|_| StoreError("billing period start overflow".into()))?;
    Ok(now.max(successor))
}

/// Where the period opened by leaving a billing cycle starts (#186): one
/// microsecond after the ledger's period start, so a lease that period funded
/// lapses. Leaving deposits nothing. A calendar target's allowance arrives
/// through the rollover at the first calendar boundary after this: on its next
/// pass if `previous` lies in an earlier calendar period, and otherwise at the
/// next boundary. `previous` is the ledger's period start: for example the
/// open cycle's start, a closed cycle's end, or a calendar boundary the
/// rollover crossed after an earlier exit. The
/// rollover deposits only when it crosses into a later period, and nothing moves
/// the period start backwards, so a calendar period is funded at most once
/// however often an account enters and leaves a cycle.
///
/// # Errors
/// A start past the representable range, which only a corrupt ledger reaches.
pub fn period_after_leaving(previous: Timestamp) -> Result<Timestamp, StoreError> {
    previous
        .checked_add(SignedDuration::from_micros(1))
        .map_err(|_| StoreError("billing period start overflow".into()))
}

/// `at` truncated to whole microseconds, the precision every backend stores
/// billing instants at, so two backends compare a repeated `ends_at` alike.
///
/// # Errors
/// Refuses an instant whose truncation is not representable, which only the
/// extremes of the range reach.
pub fn whole_micros(at: Timestamp) -> Result<Timestamp, StoreError> {
    crate::clock::timestamp_from_micros(at.as_microsecond())
        .map_err(|error| StoreError(format!("billing period instant: {error}")))
}

/// Check a new cycle's end against its start and the previous cycle's end.
///
/// # Errors
/// [`BillingPeriodError::EndOutOfRange`] unless `started_at < ends_at <=
/// started_at + MAX_BILLING_PERIOD` and, after a previous cycle,
/// `previous_end + MIN_BILLING_PERIOD <= ends_at`.
pub fn check_period_end(
    previous_end: Option<Timestamp>,
    started_at: Timestamp,
    ends_at: Timestamp,
) -> Result<(), BillingPeriodError> {
    let latest = started_at.checked_add(MAX_BILLING_PERIOD).ok();
    let spaced = previous_end.is_none_or(|previous| {
        previous
            .checked_add(MIN_BILLING_PERIOD)
            .is_ok_and(|earliest| ends_at >= earliest)
    });
    if ends_at <= started_at || latest.is_none_or(|latest| ends_at > latest) || !spaced {
        return Err(BillingPeriodError::EndOutOfRange { started_at });
    }
    Ok(())
}

/// When the allowance of an account entering a billing cycle expires if no
/// start comes first (#186): the open cycle's end, if the account re-enters a
/// cycle it left, so the end it reports is the one its starts are judged
/// against; otherwise the end of the calendar period it carries in, if any. A
/// cycle is open as [`plan_start`] judges it: before its end by the caller's
/// clock, and not already passed by the ledger's period start, which the
/// caller read before the account lock.
pub fn end_on_entry(
    cycle: Option<BillingCycle>,
    carried_end: Option<Timestamp>,
    now: Timestamp,
    period_start: Timestamp,
) -> Option<Timestamp> {
    cycle
        .filter(|cycle| cycle.open_at(now, period_start))
        .map(|cycle| cycle.ends_at)
        .or(carried_end)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    #[test]
    fn a_period_id_is_one_to_128_visible_ascii_bytes() {
        assert!(BillingPeriodId::new("in_1QX").is_ok());
        assert!(BillingPeriodId::new("x".repeat(MAX_BILLING_PERIOD_ID_LEN)).is_ok());
        for bad in [
            String::new(),
            "x".repeat(MAX_BILLING_PERIOD_ID_LEN + 1),
            "in 1".into(),
            "in_é".into(),
            "in\n".into(),
        ] {
            assert_eq!(BillingPeriodId::new(bad), Err(InvalidBillingPeriodId));
        }
    }

    #[test]
    fn a_period_starts_now_or_strictly_after_the_one_it_replaces() {
        let now = at("2026-12-06T10:00:00.123456789Z");
        assert_eq!(
            next_period_start(now, at("2026-11-06T00:00:00Z")).unwrap(),
            at("2026-12-06T10:00:00.123456Z"),
            "truncated to the stored precision"
        );
        let later = at("2026-12-07T00:00:00Z");
        assert_eq!(
            next_period_start(now, later).unwrap(),
            at("2026-12-07T00:00:00.000001Z"),
            "a clock behind the ledger still moves the period forward"
        );
    }

    #[test]
    fn a_new_cycle_ends_within_its_bound_and_spaced_from_the_last() {
        let start = at("2026-12-06T00:00:00Z");
        let previous = Some(at("2026-12-05T00:00:00Z"));
        assert!(check_period_end(None, start, at("2026-12-06T00:00:00.000001Z")).is_ok());
        assert!(check_period_end(previous, start, at("2027-01-01T00:00:00Z")).is_ok());
        assert!(check_period_end(previous, start, at("2027-01-20T00:00:00Z")).is_ok());
        for bad in [
            "2026-12-06T00:00:00Z",
            "2026-12-05T00:00:00Z",
            "2026-12-31T23:59:59.999999Z",
            "2027-01-20T00:00:00.000001Z",
        ] {
            assert_eq!(
                check_period_end(previous, start, at(bad)),
                Err(BillingPeriodError::EndOutOfRange { started_at: start }),
                "{bad}"
            );
        }
    }

    /// Without an upgrade, an open cycle reaches exactly 45 days from its
    /// start; an end past that re-anchors it at the start's own time and
    /// deposits nothing.
    #[test]
    fn an_open_cycle_extends_to_its_bound_then_re_anchors() {
        let cycle = BillingCycle {
            started_at: at("2026-12-06T00:00:00Z"),
            ends_at: at("2027-01-06T00:00:00Z"),
            allowance: CostUnits(500),
            starts: 1,
            operator_funded: false,
        };
        let now = at("2026-12-20T00:00:00Z");
        let bound = at("2027-01-20T00:00:00Z");
        assert_eq!(
            plan_start(Some(cycle), CostUnits(500), bound, now, cycle.started_at),
            Ok(StartPlan::Amend {
                started_at: cycle.started_at,
                deposit: CostUnits::ZERO,
                allowance: CostUnits(500),
            })
        );
        assert_eq!(
            plan_start(
                Some(cycle),
                CostUnits(500),
                bound.checked_add(SignedDuration::from_micros(1)).unwrap(),
                now,
                cycle.started_at
            ),
            Ok(StartPlan::Amend {
                started_at: now,
                deposit: CostUnits::ZERO,
                allowance: CostUnits(500),
            }),
            "an end past the cycle's bound re-anchors it at now"
        );
        assert_eq!(
            plan_start(
                Some(cycle),
                CostUnits(300),
                cycle.ends_at,
                now,
                cycle.started_at
            ),
            Ok(StartPlan::Amend {
                started_at: cycle.started_at,
                deposit: CostUnits::ZERO,
                allowance: CostUnits(500),
            }),
            "a lower allowance deposits nothing and keeps the cycle's"
        );
    }

    /// An upgrade that keeps the billing date amends the open cycle and funds
    /// the increase. One that resets it opens a new cycle now with the full
    /// allowance, however late in the cycle and however close to the open
    /// cycle's end its own end falls, and carries the start count over. An
    /// equal or lower allowance with the same far end is still the next cycle
    /// arriving early, and the reset's end is bounded from its own start.
    #[test]
    fn an_upgrade_that_resets_the_billing_date_opens_a_new_cycle() {
        let cycle = BillingCycle {
            started_at: at("2026-11-20T00:00:00Z"),
            ends_at: at("2026-12-20T00:00:00Z"),
            allowance: CostUnits(500),
            starts: 3,
            operator_funded: true,
        };
        let now = at("2026-12-18T00:00:00Z");
        let reset = at("2027-01-17T00:00:00Z");
        let reset_plan = StartPlan::NewCycle {
            started_at: now,
            starts: 4,
        };
        let opens = Ok(reset_plan);
        assert_eq!(
            plan_start(
                Some(cycle),
                CostUnits(1000),
                cycle.ends_at,
                now,
                cycle.started_at
            ),
            Ok(StartPlan::Amend {
                started_at: cycle.started_at,
                deposit: CostUnits(500),
                allowance: CostUnits(1000),
            }),
            "the billing date kept: amend with the increase"
        );
        assert_eq!(
            plan_start(Some(cycle), CostUnits(1000), reset, now, cycle.started_at),
            opens
        );
        let just_after = cycle
            .ends_at
            .checked_add(SignedDuration::from_micros(1))
            .unwrap();
        assert_eq!(
            plan_start(
                Some(cycle),
                CostUnits(501),
                just_after,
                now,
                cycle.started_at
            ),
            opens,
            "any increase with any later end is a reset"
        );
        for allowance in [500, 300] {
            assert_eq!(
                plan_start(
                    Some(cycle),
                    CostUnits(allowance),
                    reset,
                    now,
                    cycle.started_at
                ),
                Err(BillingPeriodError::CycleOpen {
                    open_until: cycle.ends_at
                }),
                "{allowance}: no increase, so the next cycle arriving early"
            );
        }
        let far = now
            .checked_add(MAX_BILLING_PERIOD)
            .unwrap()
            .checked_add(SignedDuration::from_micros(1))
            .unwrap();
        assert_eq!(
            plan_start(Some(cycle), CostUnits(1000), far, now, cycle.started_at),
            Err(BillingPeriodError::EndOutOfRange { started_at: now }),
            "a reset's end is bounded from its start"
        );
        let behind = at("2026-12-01T00:00:00Z");
        assert_eq!(
            plan_start(Some(cycle), CostUnits(1000), reset, behind, now),
            Ok(StartPlan::NewCycle {
                started_at: now.checked_add(SignedDuration::from_micros(1)).unwrap(),
                starts: 4,
            }),
            "a reset starts strictly after the period it replaces"
        );
        let full = BillingCycle {
            starts: MAX_STARTS_PER_CYCLE,
            ..cycle
        };
        assert_eq!(
            plan_start(Some(full), CostUnits(1000), reset, now, cycle.started_at),
            Err(BillingPeriodError::CycleFull {
                open_until: cycle.ends_at
            }),
            "resets count toward the start limit"
        );
        assert_eq!(
            BillingCycle::after(Some(cycle), reset_plan, CostUnits(1000), reset, false),
            BillingCycle {
                started_at: now,
                ends_at: reset,
                allowance: CostUnits(1000),
                starts: 4,
                operator_funded: false,
            },
            "the new cycle is the provisioner's, its count carried over"
        );
    }

    /// Re-entering reports an open cycle's end, and a cycle whose end is now
    /// is no longer open: the carried calendar end, if any, applies.
    #[test]
    fn entering_reports_only_an_open_cycles_end() {
        let cycle = BillingCycle {
            started_at: at("2026-12-06T00:00:00Z"),
            ends_at: at("2027-01-06T00:00:00Z"),
            allowance: CostUnits(500),
            starts: 1,
            operator_funded: false,
        };
        let carried = Some(at("2027-01-01T00:00:00Z"));
        let before = at("2027-01-05T23:59:59Z");
        assert_eq!(
            end_on_entry(Some(cycle), carried, before, cycle.started_at),
            Some(cycle.ends_at)
        );
        assert_eq!(
            end_on_entry(Some(cycle), carried, cycle.ends_at, cycle.started_at),
            carried
        );
        assert_eq!(
            end_on_entry(Some(cycle), None, cycle.ends_at, cycle.started_at),
            None
        );
        assert_eq!(
            end_on_entry(Some(cycle), carried, before, cycle.ends_at),
            carried,
            "a clock read before the lock does not reopen a cycle the ledger has passed"
        );
        assert_eq!(
            end_on_entry(None, carried, cycle.started_at, cycle.started_at),
            carried
        );
    }

    /// Within an open cycle, the next cycle arriving early is refused until
    /// it ends; an end past the cycle's bound re-anchors it if it is within
    /// the bound of now, and is otherwise out of range; a cycle the
    /// rollover has closed is not open, whatever the caller's clock; and a late
    /// event for an ended cycle is superseded, not an invalid end.
    #[test]
    fn starts_are_refused_with_the_error_a_retry_can_act_on() {
        let cycle = BillingCycle {
            started_at: at("2026-11-20T00:00:00Z"),
            ends_at: at("2026-12-20T00:00:00Z"),
            allowance: CostUnits(500),
            starts: 1,
            operator_funded: false,
        };
        let now = at("2026-12-10T00:00:00Z");
        let plan = |ends: &str, now, period_start| {
            plan_start(Some(cycle), CostUnits(500), at(ends), now, period_start)
        };
        assert_eq!(
            plan("2027-01-17T00:00:00Z", now, cycle.started_at),
            Err(BillingPeriodError::CycleOpen {
                open_until: cycle.ends_at
            }),
            "the next cycle, early"
        );
        assert_eq!(
            plan("2027-01-10T00:00:00Z", now, cycle.started_at),
            Ok(StartPlan::Amend {
                started_at: now,
                deposit: CostUnits::ZERO,
                allowance: CostUnits(500),
            }),
            "past the cycle's bound but within 45 days of now: a re-anchor"
        );
        let early = at("2026-11-21T00:00:00Z");
        assert_eq!(
            plan("2027-01-10T00:00:00Z", early, cycle.started_at),
            Err(BillingPeriodError::EndOutOfRange { started_at: early }),
            "past both bounds; a retry nearer the end re-anchors"
        );
        assert_eq!(
            plan(
                "2026-12-20T00:00:00Z",
                at("2026-12-19T23:59:59Z"),
                cycle.ends_at
            ),
            Err(BillingPeriodError::Superseded {
                open_until: cycle.ends_at
            }),
            "closed by the rollover before the lock"
        );
        assert_eq!(
            plan(
                "2026-12-20T00:00:00Z",
                at("2026-12-22T00:00:00Z"),
                cycle.ends_at
            ),
            Err(BillingPeriodError::Superseded {
                open_until: cycle.ends_at
            }),
            "a late event for the ended cycle"
        );
    }

    /// A cycle records at most `MAX_STARTS_PER_CYCLE` starts; the next is
    /// refused until it ends, and a cycle that has ended opens afresh.
    #[test]
    fn an_open_cycle_records_a_bounded_number_of_starts() {
        let full = BillingCycle {
            started_at: at("2026-11-20T00:00:00Z"),
            ends_at: at("2026-12-20T00:00:00Z"),
            allowance: CostUnits(500),
            starts: MAX_STARTS_PER_CYCLE,
            operator_funded: false,
        };
        let now = at("2026-12-10T00:00:00Z");
        assert_eq!(
            plan_start(
                Some(full),
                CostUnits(500),
                full.ends_at,
                now,
                full.started_at
            ),
            Err(BillingPeriodError::CycleFull {
                open_until: full.ends_at
            })
        );
        let below = BillingCycle {
            starts: MAX_STARTS_PER_CYCLE - 1,
            ..full
        };
        let plan = plan_start(
            Some(below),
            CostUnits(500),
            full.ends_at,
            now,
            full.started_at,
        );
        assert!(matches!(plan, Ok(StartPlan::Amend { .. })));
        let next = BillingCycle::after(
            Some(below),
            plan.unwrap(),
            CostUnits(500),
            full.ends_at,
            false,
        );
        assert_eq!(next.starts, MAX_STARTS_PER_CYCLE);
        let renewal = at("2027-01-20T00:00:00Z");
        let after_end = at("2026-12-21T00:00:00Z");
        let opened = plan_start(
            Some(full),
            CostUnits(500),
            renewal,
            after_end,
            full.started_at,
        );
        assert!(matches!(opened, Ok(StartPlan::NewCycle { .. })));
        let fresh =
            BillingCycle::after(Some(full), opened.unwrap(), CostUnits(500), renewal, false);
        assert_eq!((fresh.starts, fresh.operator_funded), (1, false));
    }

    /// An operator's start marks the cycle it opens or amends, a
    /// provisioner's never clears the mark, and a new cycle starts unmarked.
    /// The mark holds against leaving only while the cycle is open.
    #[test]
    fn an_operator_start_marks_its_cycle_until_it_ends() {
        let now = at("2026-12-10T00:00:00Z");
        let ends = at("2027-01-10T00:00:00Z");
        let opened = BillingCycle::after(
            None,
            StartPlan::NewCycle {
                started_at: now,
                starts: 1,
            },
            CostUnits(500),
            ends,
            true,
        );
        assert!(opened.operator_funded);
        let amend = StartPlan::Amend {
            started_at: now,
            deposit: CostUnits::ZERO,
            allowance: CostUnits(500),
        };
        let amended = BillingCycle::after(Some(opened), amend, CostUnits(500), ends, false);
        assert!(amended.operator_funded && amended.starts == 2);
        let marked = BillingCycle::after(
            Some(BillingCycle {
                operator_funded: false,
                ..opened
            }),
            amend,
            CostUnits(500),
            ends,
            true,
        );
        assert!(marked.operator_funded);
        let renewed = BillingCycle::after(
            Some(amended),
            StartPlan::NewCycle {
                started_at: ends,
                starts: 1,
            },
            CostUnits(500),
            at("2027-02-10T00:00:00Z"),
            false,
        );
        assert!(!renewed.operator_funded);
        assert!(amended.holds_against_leaving(now, now));
        assert!(
            !amended.holds_against_leaving(ends, now),
            "ended by the clock"
        );
        assert!(
            !amended.holds_against_leaving(now, ends),
            "closed by the rollover"
        );
    }
}

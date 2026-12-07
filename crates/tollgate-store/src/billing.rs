//! Billing-cycle periods (#186): allowance periods an external billing system
//! starts one at a time, each with its own end.
//!
//! A calendar schedule crosses its boundary on the roller's clock. A
//! subscription renews on the customer's own date, and an upgrade starts a new
//! cycle mid-month, so a [`Period::BillingCycle`](tollgate_core::Period::BillingCycle)
//! account's periods are started by [`AdminStore::start_billing_period`]
//! instead. Starts group into cycles whose ends advance at least 28 days each
//! time, and a cycle funds at most its highest authorized allowance
//! ([`plan_start`]). The start that opens
//! a cycle has the ledger effect of a boundary crossing: the unspent allowance
//! expires, top-ups persist, and the schedule's allowance is deposited. A start
//! while the cycle is open deposits only an increase over the cycle's
//! allowance.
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
/// end: a calendar month at its shortest.
///
/// It is what bounds funding over time. A cycle funds at most one allowance,
/// and is funded before its end, so with ends at least this far apart a caller
/// cannot refill an account by opening short cycles: however late a renewal is
/// processed, the number of cycles in any window is bounded by the window's
/// length over this. It is measured between ends, not from the processing
/// time, so a renewal of a 28-day February period, or one paid late after
/// retries, still starts. It also tells a renewal from an amendment: a start
/// while a cycle is open that ends this far past the cycle's end is the next
/// cycle arriving early, and is refused rather than taken as an amendment.
pub const MIN_BILLING_PERIOD: SignedDuration = SignedDuration::from_hours(28 * 24);

/// The longest [`BillingPeriodId`], in bytes.
pub const MAX_BILLING_PERIOD_ID_LEN: usize = 128;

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
/// it; a start while the cycle is open amends it, so it shares the cycle's
/// `started_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct BillingPeriod {
    /// The caller's identifier.
    pub period_id: BillingPeriodId,
    /// The cycle's start: for the start that opened it, the call's `now`, or
    /// one microsecond after the previous period's start if that is later, so
    /// every cycle starts strictly after the period it replaces.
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
    /// When the cycle began.
    pub started_at: Timestamp,
    /// When it ends, unless amended later.
    pub ends_at: Timestamp,
    /// The most it has funded.
    pub allowance: CostUnits,
}

impl BillingCycle {
    /// The current cycle of `periods`, an account's whole start history.
    pub fn of<'a>(periods: impl IntoIterator<Item = &'a BillingPeriod>) -> Option<Self> {
        periods
            .into_iter()
            .fold(None, |cycle: Option<Self>, period| {
                let this = Self {
                    started_at: period.started_at,
                    ends_at: period.ends_at,
                    allowance: period.allowance,
                };
                Some(match cycle {
                    None => this,
                    Some(cycle) if period.started_at > cycle.started_at => this,
                    Some(cycle) if period.started_at < cycle.started_at => cycle,
                    Some(cycle) => Self {
                        started_at: cycle.started_at,
                        ends_at: cycle.ends_at.max(period.ends_at),
                        allowance: cycle.allowance.max(period.allowance),
                    },
                })
            })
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
    },
    /// Amend the open cycle: deposit `deposit`, the increase of the
    /// schedule's allowance over the cycle's, and record the new end and
    /// allowance. The period start does not move.
    Amend {
        /// The cycle's start.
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
/// closed it), every start belongs to it: one ending earlier is a late event for
/// an earlier cycle and is refused; one ending [`MIN_BILLING_PERIOD`] or more
/// past the cycle's end is the next cycle arriving early, refused until the end;
/// one ending more than [`MAX_BILLING_PERIOD`] after the cycle began can never
/// start and is refused for good; and any other funds only the increase over the
/// cycle's allowance and keeps or extends the end. Once the cycle has ended, a
/// start ending no later than it is a late event and is refused. So a cycle funds at most its highest authorized
/// allowance, however many starts it receives, and moving an end later never
/// brings the next full allowance sooner. Once the cycle has ended, a start
/// opens a new one with the full allowance, ending within
/// [`MAX_BILLING_PERIOD`] of its start and at least [`MIN_BILLING_PERIOD`] after
/// the previous cycle's end.
///
/// # Errors
/// [`BillingPeriodError::Superseded`], [`BillingPeriodError::CycleOpen`] or
/// [`BillingPeriodError::EndOutOfRange`]; a start past the representable range
/// is a storage error.
pub fn plan_start(
    cycle: Option<BillingCycle>,
    allowance: CostUnits,
    ends_at: Timestamp,
    now: Timestamp,
    period_start: Timestamp,
) -> Result<StartPlan, BillingPeriodError> {
    // A cycle is open until its end, and not once the rollover has closed it:
    // the caller's `now` is read before the account lock, so the ledger's
    // period start, which a close moves to the cycle's end, decides too.
    let open = cycle.filter(|cycle| now < cycle.ends_at && period_start < cycle.ends_at);
    if let Some(cycle) = open {
        if ends_at < cycle.ends_at {
            return Err(BillingPeriodError::Superseded {
                open_until: cycle.ends_at,
            });
        }
        // The next cycle arriving early: retrying after the end succeeds.
        let next = cycle.ends_at.checked_add(MIN_BILLING_PERIOD).ok();
        if next.is_none_or(|next| ends_at >= next) {
            return Err(BillingPeriodError::CycleOpen {
                open_until: cycle.ends_at,
            });
        }
        // An amendment the cycle cannot reach, which no retry can start.
        let latest = cycle.started_at.checked_add(MAX_BILLING_PERIOD).ok();
        if latest.is_none_or(|latest| ends_at > latest) {
            return Err(BillingPeriodError::EndOutOfRange {
                started_at: cycle.started_at,
            });
        }
        return Ok(StartPlan::Amend {
            started_at: cycle.started_at,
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
    Ok(StartPlan::NewCycle { started_at })
}

/// What leaving a billing cycle does to the allowance (#186).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitPlan {
    /// Expire the unspent allowance and deposit this calendar allowance in its
    /// place: the account has not had one for the calendar period containing
    /// the exit.
    Deposit(CostUnits),
    /// Deposit nothing, and keep at most this much of the unspent allowance,
    /// expiring the rest: the account already had the calendar period's
    /// allowance, so it holds no more than that, and units it keeps were
    /// already funded. Zero for no calendar target.
    KeepAtMost(CostUnits),
}

/// Plan leaving a billing cycle for `target` at `now`. `funded` is how far the
/// account's calendar funding had reached when it last left a calendar
/// schedule ([`calendar_funded_after`]), if it ever did, so a calendar period is
/// funded at most once however often the account enters and leaves.
pub fn plan_exit(
    target: Option<tollgate_core::BudgetSchedule>,
    funded: Option<Timestamp>,
    now: Timestamp,
) -> ExitPlan {
    let Some(calendar) = target else {
        return ExitPlan::KeepAtMost(CostUnits::ZERO);
    };
    match calendar.period.start_of(now) {
        Some(boundary) if funded.is_none_or(|funded| boundary > funded) => {
            ExitPlan::Deposit(calendar.allowance)
        }
        _ => ExitPlan::KeepAtMost(calendar.allowance),
    }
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
    /// [`MIN_BILLING_PERIOD`] or more past the open cycle's. Retry after the
    /// open cycle has ended.
    CycleOpen {
        /// When the open cycle ends.
        open_until: Timestamp,
    },
    /// A new cycle's `ends_at` is not after its start, more than
    /// [`MAX_BILLING_PERIOD`] after it, or less than [`MIN_BILLING_PERIOD`]
    /// after the previous cycle's end; or an amendment's is more than
    /// [`MAX_BILLING_PERIOD`] after the open cycle began. No retry succeeds.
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

/// Where the period opened by leaving a billing cycle for `target` starts
/// (#186): strictly after `previous`, so a lease the billing period funded
/// lapses, and no earlier than `target`'s calendar period containing `now`, so
/// the roller does not cross that period again and deposit twice.
///
/// # Errors
/// As [`next_period_start`].
pub fn period_after_leaving(
    target: Option<tollgate_core::BudgetSchedule>,
    previous: Timestamp,
    now: Timestamp,
) -> Result<Timestamp, StoreError> {
    let floor = target
        .and_then(|calendar| calendar.period.start_of(now))
        .unwrap_or(previous);
    next_period_start(floor, previous)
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
/// against; otherwise the end of the calendar period it carries in, if any.
pub fn end_on_entry(
    cycle: Option<BillingCycle>,
    carried_end: Option<Timestamp>,
    now: Timestamp,
) -> Option<Timestamp> {
    cycle
        .filter(|cycle| now < cycle.ends_at)
        .map(|cycle| cycle.ends_at)
        .or(carried_end)
}

/// The calendar funding an account records after a schedule change from
/// `before` to `after` (#186). While a calendar schedule is in force, its
/// period start is the start of the calendar period it was last funded for:
/// by a crossing, or by the exit that opened it. So when an account leaves a
/// calendar schedule, for no schedule or a billing cycle, it records the later
/// of that and what it recorded before. An exit from a billing cycle funds a
/// calendar period only if that period begins after the recorded instant, so
/// no path through other schedules funds a calendar period twice, and a
/// change that funded nothing, such as leaving a cycle for no schedule,
/// records nothing.
pub fn calendar_funded_after(
    before: Option<tollgate_core::BudgetSchedule>,
    after: Option<tollgate_core::BudgetSchedule>,
    recorded: Option<Timestamp>,
    period_start: Timestamp,
) -> Option<Timestamp> {
    let calendar = |schedule: Option<tollgate_core::BudgetSchedule>| {
        schedule.is_some_and(|s| s.period != tollgate_core::Period::BillingCycle)
    };
    if calendar(before) && !calendar(after) {
        Some(recorded.map_or(period_start, |recorded| recorded.max(period_start)))
    } else {
        recorded
    }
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
        assert!(check_period_end(previous, start, at("2027-01-02T00:00:00Z")).is_ok());
        assert!(check_period_end(previous, start, at("2027-01-20T00:00:00Z")).is_ok());
        for bad in [
            "2026-12-06T00:00:00Z",
            "2026-12-05T00:00:00Z",
            "2027-01-01T23:59:59.999999Z",
            "2027-01-20T00:00:00.000001Z",
        ] {
            assert_eq!(
                check_period_end(previous, start, at(bad)),
                Err(BillingPeriodError::EndOutOfRange { started_at: start }),
                "{bad}"
            );
        }
    }

    fn start(id: &str, started_at: &str, ends_at: &str, allowance: u64) -> BillingPeriod {
        BillingPeriod {
            period_id: BillingPeriodId::new(id).unwrap(),
            started_at: at(started_at),
            ends_at: at(ends_at),
            allowance: CostUnits(allowance),
        }
    }

    /// The current cycle is the latest start's, with its latest end and its
    /// highest allowance, whatever order the history is read in.
    #[test]
    fn the_current_cycle_is_order_free() {
        let history = [
            start("old", "2026-11-06T00:00:00Z", "2026-12-06T00:00:00Z", 900),
            start("dec", "2026-12-06T00:00:00Z", "2027-01-06T00:00:00Z", 500),
            start("up", "2026-12-06T00:00:00Z", "2027-01-06T00:00:00Z", 800),
            start("late", "2026-12-06T00:00:00Z", "2027-01-08T00:00:00Z", 300),
        ];
        let expected = Some(BillingCycle {
            started_at: at("2026-12-06T00:00:00Z"),
            ends_at: at("2027-01-08T00:00:00Z"),
            allowance: CostUnits(800),
        });
        assert_eq!(BillingCycle::of(&history), expected);
        assert_eq!(BillingCycle::of(history.iter().rev()), expected);
        assert_eq!(BillingCycle::of(&[]), None);
    }

    /// An exit funds a calendar period the account has not had, and otherwise
    /// keeps at most that allowance; no calendar target keeps nothing.
    #[test]
    fn an_exit_funds_each_calendar_period_once() {
        let free = tollgate_core::BudgetSchedule::monthly(CostUnits(100));
        let now = at("2026-12-20T00:00:00Z");
        assert_eq!(
            plan_exit(Some(free), None, now),
            ExitPlan::Deposit(CostUnits(100))
        );
        assert_eq!(
            plan_exit(Some(free), Some(at("2026-11-01T00:00:00Z")), now),
            ExitPlan::Deposit(CostUnits(100))
        );
        assert_eq!(
            plan_exit(Some(free), Some(at("2026-12-01T00:00:00Z")), now),
            ExitPlan::KeepAtMost(CostUnits(100))
        );
        assert_eq!(
            plan_exit(None, None, now),
            ExitPlan::KeepAtMost(CostUnits::ZERO)
        );
    }

    /// An open cycle reaches exactly 45 days from its start and no further.
    #[test]
    fn an_open_cycle_extends_to_its_bound_and_no_further() {
        let cycle = BillingCycle {
            started_at: at("2026-12-06T00:00:00Z"),
            ends_at: at("2027-01-06T00:00:00Z"),
            allowance: CostUnits(500),
        };
        let now = at("2026-12-20T00:00:00Z");
        let bound = at("2027-01-20T00:00:00Z");
        assert_eq!(
            plan_start(Some(cycle), CostUnits(700), bound, now, cycle.started_at),
            Ok(StartPlan::Amend {
                started_at: cycle.started_at,
                deposit: CostUnits(200),
                allowance: CostUnits(700),
            })
        );
        assert_eq!(
            plan_start(
                Some(cycle),
                CostUnits(700),
                bound.checked_add(SignedDuration::from_micros(1)).unwrap(),
                now,
                cycle.started_at
            ),
            Err(BillingPeriodError::EndOutOfRange {
                started_at: cycle.started_at
            }),
            "an amendment past the cycle's bound, which no retry reaches"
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

    /// Re-entering reports an open cycle's end, and a cycle whose end is now
    /// is no longer open: the carried calendar end, if any, applies.
    #[test]
    fn entering_reports_only_an_open_cycles_end() {
        let cycle = BillingCycle {
            started_at: at("2026-12-06T00:00:00Z"),
            ends_at: at("2027-01-06T00:00:00Z"),
            allowance: CostUnits(500),
        };
        let carried = Some(at("2027-01-01T00:00:00Z"));
        assert_eq!(
            end_on_entry(Some(cycle), carried, at("2027-01-05T23:59:59Z")),
            Some(cycle.ends_at)
        );
        assert_eq!(end_on_entry(Some(cycle), carried, cycle.ends_at), carried);
        assert_eq!(end_on_entry(Some(cycle), None, cycle.ends_at), None);
        assert_eq!(end_on_entry(None, carried, cycle.started_at), carried);
    }

    /// Within an open cycle, only the next cycle arriving early is retryable;
    /// an amendment past the cycle's bound is refused for good; a cycle the
    /// rollover has closed is not open, whatever the caller's clock; and a late
    /// event for an ended cycle is superseded, not an invalid end.
    #[test]
    fn starts_are_refused_with_the_error_a_retry_can_act_on() {
        let cycle = BillingCycle {
            started_at: at("2026-11-20T00:00:00Z"),
            ends_at: at("2026-12-20T00:00:00Z"),
            allowance: CostUnits(500),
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
            Err(BillingPeriodError::EndOutOfRange {
                started_at: cycle.started_at
            }),
            "past the cycle's bound, which no retry reaches"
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
}

//! Billing-cycle periods (#186): allowance periods an external billing system
//! starts one at a time, each with its own end.
//!
//! A calendar schedule crosses its boundary on the roller's clock. A
//! subscription renews on the customer's own date, and an upgrade starts a new
//! cycle mid-month, so a [`Period::BillingCycle`](tollgate_core::Period::BillingCycle)
//! account's periods are started by [`AdminStore::start_billing_period`]
//! instead. A start has the ledger effect of a boundary crossing: the unspent
//! allowance expires, top-ups persist, and the schedule's allowance is
//! deposited. A start therefore replaces the allowance rather than adding to
//! it, which is what bounds what one account can hold.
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

/// One started billing period, as the store recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub struct BillingPeriod {
    /// The caller's identifier.
    pub period_id: BillingPeriodId,
    /// The ledger's period start: the call's `now`, or one microsecond after
    /// the previous period's start if that is later, so every period starts
    /// strictly after the one it replaces.
    pub started_at: Timestamp,
    /// When the period's allowance expires if no successor starts.
    pub ends_at: Timestamp,
    /// The allowance deposited: the schedule's allowance at the start.
    pub allowance: CostUnits,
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
    /// A period ending later than this one is already open. Periods are
    /// ordered by their end, so a late event for an earlier cycle can never
    /// replace a newer one; a mid-cycle change keeps or extends the end.
    Superseded {
        /// When the open period ends.
        open_until: Timestamp,
    },
    /// `ends_at` is not after the period's start, or is more than
    /// [`MAX_BILLING_PERIOD`] after it.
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
            BillingPeriodError::Superseded { open_until } => {
                write!(f, "a billing period ending at {open_until} is already open")
            }
            BillingPeriodError::EndOutOfRange { .. } => write!(
                f,
                "a billing period must end after its start and within {} days of it",
                MAX_BILLING_PERIOD.as_hours() / 24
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

/// Refuse a new period that ends before the open one (#186).
///
/// `open_until` is the end of the billing period in force, if one was started
/// and is still current: not a calendar allowance carried into the cycle, and
/// not a period the rollover has closed.
///
/// # Errors
/// [`BillingPeriodError::Superseded`] when `open_until` is later than
/// `ends_at`. An equal end is a mid-cycle change and starts.
pub fn check_not_superseded(
    open_until: Option<Timestamp>,
    ends_at: Timestamp,
) -> Result<(), BillingPeriodError> {
    match open_until {
        Some(open_until) if ends_at < open_until => {
            Err(BillingPeriodError::Superseded { open_until })
        }
        _ => Ok(()),
    }
}

/// Check a new period's end against its start.
///
/// # Errors
/// [`BillingPeriodError::EndOutOfRange`] unless `started_at < ends_at <=
/// started_at + MAX_BILLING_PERIOD`.
pub fn check_period_end(
    started_at: Timestamp,
    ends_at: Timestamp,
) -> Result<(), BillingPeriodError> {
    let latest = started_at.checked_add(MAX_BILLING_PERIOD).ok();
    if ends_at <= started_at || latest.is_none_or(|latest| ends_at > latest) {
        return Err(BillingPeriodError::EndOutOfRange { started_at });
    }
    Ok(())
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
    fn a_period_ends_after_it_starts_and_within_the_bound() {
        let start = at("2026-12-06T00:00:00Z");
        assert!(check_period_end(start, at("2026-12-06T00:00:00.000001Z")).is_ok());
        assert!(check_period_end(start, at("2027-01-20T00:00:00Z")).is_ok());
        for bad in [
            "2026-12-06T00:00:00Z",
            "2026-12-05T00:00:00Z",
            "2027-01-20T00:00:00.000001Z",
        ] {
            assert_eq!(
                check_period_end(start, at(bad)),
                Err(BillingPeriodError::EndOutOfRange { started_at: start }),
                "{bad}"
            );
        }
    }
}

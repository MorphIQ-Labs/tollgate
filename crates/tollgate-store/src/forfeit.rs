//! Returning the units an expiry reclaim forfeited (INVARIANTS.md 49).
//!
//! A holder that dies without releasing leaves the unreported remainder of its
//! lease as settlement loss: no unit can be proven unspent. An operator who
//! accepts responsibility returns that remainder, once per lease, by the rule a
//! release applies to unspent units.

use jiff::Timestamp;
use tollgate_core::{AccountId, CostUnits, LeaseId};

use crate::StoreError;

/// How many leases one restore call settles at most. A sweep reports whether
/// more remain, so a caller repeats it instead of one call holding locks for
/// an unbounded time.
pub const DEFAULT_RESTORE_BATCH_LIMIT: usize = 100;

/// Which forfeited leases a restore names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForfeitScope {
    /// One lease of the account.
    Lease(LeaseId),
    /// Every lease of the account that an expiry reclaim settled and whose
    /// `expires_at` is before this instant, oldest first. The instant is the
    /// operator's grace for late usage to arrive: usage that comes after a
    /// restore is refused, because the units are no longer the lease's.
    ExpiredBefore(Timestamp),
}

/// Where the restored units of one lease went. The three add up to the units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RestoredAmounts {
    /// Returned to the top-up balance.
    pub to_topup: CostUnits,
    /// Returned to the current period's allowance.
    pub to_allowance: CostUnits,
    /// Allowance of a period that has closed: not returned, expired at once.
    pub expired: CostUnits,
}

impl RestoredAmounts {
    /// The one rule both backends apply, which is the rule a release applies to
    /// its unspent units: the top-up half the lease drew comes first, and the
    /// rest is allowance, which expires when the period that funded it has
    /// closed (`lapsed`).
    #[must_use]
    pub fn split(from_topup: CostUnits, units: CostUnits, lapsed: bool) -> Self {
        let to_topup = from_topup.min(units);
        let allowance = CostUnits(units.0 - to_topup.0);
        if lapsed {
            RestoredAmounts {
                to_topup,
                to_allowance: CostUnits::ZERO,
                expired: allowance,
            }
        } else {
            RestoredAmounts {
                to_topup,
                to_allowance: allowance,
                expired: CostUnits::ZERO,
            }
        }
    }
}

/// The durable record of one restoration: the audit trail, written in the
/// transaction that moves the units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRestoration {
    /// The reclaimed lease.
    pub lease_id: LeaseId,
    /// Its account.
    pub account_id: AccountId,
    /// The forfeited remainder returned: what the lease was granted, less what
    /// was recorded against it.
    pub units: CostUnits,
    /// Where they went.
    pub amounts: RestoredAmounts,
    /// The operator who restored them.
    pub actor: String,
    /// Why.
    pub reason: String,
    /// When, as the caller's clock stated it.
    pub restored_at: Timestamp,
}

/// One lease's restoration and whether this call made it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredLease {
    /// The lease's one restoration: this call's, or the earlier one.
    pub restoration: LeaseRestoration,
    /// `false` when the lease was already restored, in which case nothing moved
    /// and `restoration` is the original, with its own actor, reason and
    /// instant.
    pub applied: bool,
}

/// What a restore call did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreOutcome {
    /// The leases restored, oldest expiry first. A sweep lists only those it
    /// restored.
    pub leases: Vec<RestoredLease>,
    /// Whether the sweep stopped at its limit with more leases to restore.
    pub more: bool,
}

/// Why units could not be restored. Checked in the order listed; every refusal
/// changes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreError {
    /// No such account.
    UnknownAccount,
    /// No such lease.
    UnknownLease,
    /// The lease belongs to another account.
    OtherAccount,
    /// An expiry reclaim has not settled the lease. A released lease's
    /// remainder is what its holder declared spent, and an active lease's
    /// holder can still release it.
    NotReclaimed,
    /// The lease has nothing left to restore: its usage was all recorded.
    NothingForfeited,
    /// A backend failure unrelated to domain rules; see [`StoreError`].
    Storage(StoreError),
}

impl std::fmt::Display for RestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RestoreError::UnknownAccount => f.write_str("unknown account"),
            RestoreError::UnknownLease => f.write_str("unknown lease"),
            RestoreError::OtherAccount => f.write_str("this account has no such lease"),
            RestoreError::NotReclaimed => {
                f.write_str("the lease was not settled by an expiry reclaim")
            }
            RestoreError::NothingForfeited => f.write_str("the lease has no forfeited units left"),
            RestoreError::Storage(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for RestoreError {}

impl From<StoreError> for RestoreError {
    fn from(error: StoreError) -> Self {
        RestoreError::Storage(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_refusal_says_what_it_is() {
        let said: Vec<String> = [
            RestoreError::UnknownAccount,
            RestoreError::UnknownLease,
            RestoreError::OtherAccount,
            RestoreError::NotReclaimed,
            RestoreError::NothingForfeited,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        let distinct: std::collections::BTreeSet<_> = said.iter().collect();
        assert_eq!(distinct.len(), said.len(), "{said:?}");
        assert!(said.iter().all(|text| !text.is_empty()));
        let storage = RestoreError::from(StoreError("disk on fire".into()));
        assert!(storage.to_string().contains("disk on fire"), "{storage}");
        assert_eq!(
            storage,
            RestoreError::Storage(StoreError("disk on fire".into()))
        );
    }

    #[test]
    fn the_split_returns_top_up_first_and_expires_a_closed_periods_allowance() {
        let split =
            |top, units, lapsed| RestoredAmounts::split(CostUnits(top), CostUnits(units), lapsed);
        assert_eq!(
            split(100, 130, false),
            RestoredAmounts {
                to_topup: CostUnits(100),
                to_allowance: CostUnits(30),
                expired: CostUnits::ZERO
            }
        );
        assert_eq!(
            split(100, 130, true),
            RestoredAmounts {
                to_topup: CostUnits(100),
                to_allowance: CostUnits::ZERO,
                expired: CostUnits(30)
            }
        );
        assert_eq!(split(100, 20, true).to_topup, CostUnits(20));
        assert_eq!(split(0, 20, false).to_allowance, CostUnits(20));
    }
}

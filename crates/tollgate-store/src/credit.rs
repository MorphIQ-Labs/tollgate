//! The compensating credit: its vocabulary, and the one rule both backends use
//! to split a leased charge between the buckets that funded it
//! (INVARIANTS.md 44).

use jiff::Timestamp;
use tollgate_core::{AccountId, CostUnits, FailureCode, KeyId, LeaseId, PolicyRevision, RequestId};

use crate::{CreditAuthority, StoreError};

/// The longest actor name a credit records, in bytes.
pub const MAX_CREDIT_ACTOR_BYTES: usize = 128;
/// The longest reason a credit records, in bytes.
pub const MAX_CREDIT_REASON_BYTES: usize = 512;

/// The name recorded for an instance whose caller supplied none.
const UNNAMED_REPORTER: &str = "unnamed instance";

/// The instance submitting usage: the actor of any credit its ingest applies
/// (INVARIANTS.md 48). A server supplies the identity it authenticated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reporter(String);

impl Reporter {
    /// The instance named `name`.
    ///
    /// # Errors
    ///
    /// A [`CreditTextError`] when `name` is blank, contains a control
    /// character, or exceeds [`MAX_CREDIT_ACTOR_BYTES`].
    pub fn new(name: impl Into<String>) -> Result<Self, CreditTextError> {
        audit_text(name.into(), MAX_CREDIT_ACTOR_BYTES).map(Reporter)
    }

    /// The reporter of a direct ingest call that states no name.
    #[must_use]
    pub fn unnamed() -> Self {
        Reporter(UNNAMED_REPORTER.to_owned())
    }

    /// The recorded name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// A credit's audit text that cannot be recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreditTextError {
    /// Empty, or nothing but whitespace.
    Blank,
    /// Longer than the field's limit, in bytes.
    TooLong {
        /// The field's limit.
        max: usize,
    },
    /// Contains a control character, which would forge or break a log line.
    ControlCharacter,
}

impl std::fmt::Display for CreditTextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CreditTextError::Blank => f.write_str("must not be blank"),
            CreditTextError::TooLong { max } => write!(f, "must be at most {max} bytes"),
            CreditTextError::ControlCharacter => f.write_str("must not contain control characters"),
        }
    }
}

impl std::error::Error for CreditTextError {}

fn audit_text(text: String, max: usize) -> Result<String, CreditTextError> {
    if text.trim().is_empty() {
        Err(CreditTextError::Blank)
    } else if text.len() > max {
        Err(CreditTextError::TooLong { max })
    } else if text.chars().any(char::is_control) {
        Err(CreditTextError::ControlCharacter)
    } else {
        Ok(text)
    }
}

/// Why a charge is being credited, and by whom: the part of a credit its caller
/// supplies. Everything else is derived from the recorded charge.
///
/// A credit is funding. An operator issues one for any recorded charge; the one
/// other issuer is the instance reporting a failed charge, whose note only a
/// [`Reporter`] and the event's [`FailureCode`] can build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreditNote {
    authority: CreditAuthority,
    actor: String,
    reason: String,
}

impl CreditNote {
    /// A credit issued by the operator named `actor`, for `reason`.
    ///
    /// # Errors
    ///
    /// A [`CreditTextError`] when either text is blank, contains a control
    /// character, or exceeds [`MAX_CREDIT_ACTOR_BYTES`] or
    /// [`MAX_CREDIT_REASON_BYTES`].
    pub fn operator(
        actor: impl Into<String>,
        reason: impl Into<String>,
    ) -> Result<Self, CreditTextError> {
        Ok(CreditNote {
            authority: CreditAuthority::Operator,
            actor: audit_text(actor.into(), MAX_CREDIT_ACTOR_BYTES)?,
            reason: audit_text(reason.into(), MAX_CREDIT_REASON_BYTES)?,
        })
    }

    /// The credit an ingest applies to a charge `reporter` declared failed.
    #[must_use]
    pub fn reported_failure(reporter: &Reporter, code: FailureCode) -> Self {
        CreditNote {
            authority: CreditAuthority::Instance,
            actor: reporter.name().to_owned(),
            reason: format!("reported failure code {}", code.0),
        }
    }

    /// The authority a credit is recorded under.
    #[must_use]
    pub const fn authority(&self) -> CreditAuthority {
        self.authority
    }

    /// Who issued the credit.
    #[must_use]
    pub fn actor(&self) -> &str {
        &self.actor
    }

    /// Why.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Where a credited charge's units went. The four always add up to the charge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CreditAmounts {
    /// Returned to the top-up balance.
    pub to_topup: CostUnits,
    /// Returned to the current period's allowance.
    pub to_allowance: CostUnits,
    /// Allowance of a period that has closed: restored as funding and expired
    /// at once, as settling the lease would.
    pub expired: CostUnits,
    /// Overage no longer owed. Nothing becomes spendable.
    pub forgiven: CostUnits,
}

/// The durable record of one credit: the audit trail, written in the same
/// transaction as the ledger movement it describes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageCredit {
    /// The credited event.
    pub request_id: RequestId,
    /// The account that was charged and credited.
    pub account_id: AccountId,
    /// The event's recorded units.
    pub units: CostUnits,
    /// Where they went.
    pub amounts: CreditAmounts,
    /// The authority that issued the credit.
    pub authority: CreditAuthority,
    /// Who issued it.
    pub actor: String,
    /// Why.
    pub reason: String,
    /// When, as the caller's clock stated it.
    pub credited_at: Timestamp,
}

/// What a credit call did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreditOutcome {
    /// The event's one credit: this call's, or the earlier one.
    pub credit: UsageCredit,
    /// `true` if this call applied it; `false` if the event was already
    /// credited, in which case nothing moved and `credit` is the original,
    /// with its own actor, reason and instant.
    pub applied: bool,
}

/// One committed charge as the ledger recorded it, with its credit if it has
/// one. The charge is never changed by a credit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedCharge {
    /// The event's idempotency key.
    pub request_id: RequestId,
    /// The account billed.
    pub account_id: AccountId,
    /// The units charged.
    pub units: CostUnits,
    /// When the charge committed, at microsecond precision.
    pub occurred_at: Timestamp,
    /// The lease that funded it, or `None` for overage.
    pub lease_id: Option<LeaseId>,
    /// The policy that priced it.
    pub policy_revision: PolicyRevision,
    /// The credential it names, if it named one.
    pub key_id: Option<KeyId>,
    /// The failure its holder declared when reporting it, whether or not that
    /// applied a credit.
    pub failure: Option<FailureCode>,
    /// The compensating credit against this charge, if any.
    pub credit: Option<UsageCredit>,
}

/// Why a charge could not be read or credited. Checked in the order the
/// variants are listed; every refusal changes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreditError {
    /// No such account.
    UnknownAccount,
    /// No event with this request ID has been recorded. Usage is ingested
    /// after the work runs, so retry; the store cannot tell an event that has
    /// not arrived from one that never will.
    NotRecorded,
    /// The recorded event belongs to another account.
    OtherAccount,
    /// The restored units do not fit the account's funding total. Nothing
    /// changes; the unchanged request cannot succeed.
    FundingOverflow,
    /// A backend failure unrelated to domain rules; see [`StoreError`].
    Storage(StoreError),
}

impl std::fmt::Display for CreditError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CreditError::UnknownAccount => f.write_str("unknown account"),
            CreditError::NotRecorded => f.write_str("no usage is recorded for this request"),
            CreditError::OtherAccount => f.write_str("this account has no such usage"),
            CreditError::FundingOverflow => f.write_str("credit exceeds account funding capacity"),
            CreditError::Storage(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for CreditError {}

impl From<StoreError> for CreditError {
    fn from(error: StoreError) -> Self {
        CreditError::Storage(error)
    }
}

/// A lease's accounting as far as a credit reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseCredits {
    /// Usage recorded against the lease.
    pub used: CostUnits,
    /// The part of its grant drawn from the periodic allowance.
    pub from_allowance: CostUnits,
    /// Units of its usage already credited.
    pub restored: CostUnits,
    /// The part of those that went to the top-up bucket.
    pub restored_topup: CostUnits,
}

/// How one credit of a leased charge divides between the two buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreditSplit {
    /// Returned to the top-up bucket.
    pub topup: CostUnits,
    /// Returned to the allowance, or expired if its period has closed.
    pub allowance: CostUnits,
}

impl LeaseCredits {
    /// Split a credit of `units`: the top-up bucket first, and neither bucket
    /// more than recorded usage proves was drawn from it.
    ///
    /// A lease spends its allowance first, so `used - from_allowance`, when
    /// positive, is proven top-up spend. Backends call this so that one rule
    /// decides both.
    ///
    /// # Errors
    ///
    /// A [`StoreError`] when the counters contradict each other: more credited
    /// than used, or more returned to the top-up than usage proves. That is
    /// ledger corruption, never a caller's mistake, since each credited unit is
    /// a unit of one recorded event.
    pub fn split(&self, units: CostUnits) -> Result<CreditSplit, StoreError> {
        let corrupt = || {
            StoreError(format!(
                "lease credit counters contradict its usage: used {}, from allowance {}, \
                 restored {}, restored to top-up {}, crediting {units}",
                self.used, self.from_allowance, self.restored, self.restored_topup
            ))
        };
        let credited = self.restored.checked_add(units).ok_or_else(corrupt)?;
        if credited > self.used || self.restored_topup > self.restored {
            return Err(corrupt());
        }
        let proven_topup = self
            .used
            .checked_sub(self.from_allowance)
            .unwrap_or(CostUnits::ZERO);
        let headroom = proven_topup
            .checked_sub(self.restored_topup)
            .ok_or_else(corrupt)?;
        let topup = units.min(headroom);
        let allowance = units.checked_sub(topup).ok_or_else(corrupt)?;
        Ok(CreditSplit { topup, allowance })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn lease(used: u64, from_allowance: u64, restored: u64, restored_topup: u64) -> LeaseCredits {
        LeaseCredits {
            used: CostUnits(used),
            from_allowance: CostUnits(from_allowance),
            restored: CostUnits(restored),
            restored_topup: CostUnits(restored_topup),
        }
    }

    fn split(lease: LeaseCredits, units: u64) -> (u64, u64) {
        let split = lease.split(CostUnits(units)).expect("consistent counters");
        (split.topup.get(), split.allowance.get())
    }

    #[test]
    fn a_credit_returns_proven_top_up_spend_first() {
        // 60 of a 100-unit grant came from the allowance; 90 were used, so 30
        // are proven top-up spend.
        assert_eq!(split(lease(90, 60, 0, 0), 20), (20, 0));
        assert_eq!(split(lease(90, 60, 0, 0), 30), (30, 0));
        assert_eq!(split(lease(90, 60, 0, 0), 45), (30, 15));
        assert_eq!(split(lease(90, 60, 30, 30), 45), (0, 45));
        assert_eq!(split(lease(90, 60, 20, 20), 45), (10, 35));
        // Usage still inside the allowance proves no top-up spend at all.
        assert_eq!(split(lease(40, 60, 0, 0), 40), (0, 40));
    }

    #[test]
    fn contradictory_lease_counters_are_refused() {
        for (state, units) in [
            (lease(10, 0, 0, 0), 11),
            (lease(10, 0, 5, 5), 6),
            (lease(10, 0, 3, 4), 1),
            (lease(10, 8, 5, 3), 1),
            (lease(u64::MAX, 0, u64::MAX, 0), 1),
        ] {
            assert!(state.split(CostUnits(units)).is_err(), "{state:?} {units}");
        }
    }

    #[test]
    fn audit_text_is_bounded_in_bytes_and_printable() {
        let note = CreditNote::operator("ops", "r".repeat(MAX_CREDIT_REASON_BYTES)).unwrap();
        assert_eq!(note.actor(), "ops");
        assert_eq!(note.reason().len(), MAX_CREDIT_REASON_BYTES);
        assert_eq!(note.authority(), CreditAuthority::Operator);
        assert!(CreditNote::operator("a".repeat(MAX_CREDIT_ACTOR_BYTES), "r").is_ok());
        for (actor, reason, error) in [
            ("", "r", CreditTextError::Blank),
            ("ops", " \u{a0} ", CreditTextError::Blank),
            ("ops", "line\nforged", CreditTextError::ControlCharacter),
            ("o\u{7f}", "r", CreditTextError::ControlCharacter),
        ] {
            assert_eq!(CreditNote::operator(actor, reason), Err(error));
        }
        assert_eq!(
            CreditNote::operator("ops", "é".repeat(MAX_CREDIT_REASON_BYTES / 2 + 1)),
            Err(CreditTextError::TooLong {
                max: MAX_CREDIT_REASON_BYTES
            })
        );
        assert_eq!(
            CreditNote::operator("a".repeat(MAX_CREDIT_ACTOR_BYTES + 1), "r"),
            Err(CreditTextError::TooLong {
                max: MAX_CREDIT_ACTOR_BYTES
            })
        );
    }

    proptest! {
        /// Any recorded charges, credited in any order with usage arriving
        /// between them, keep both buckets within proven spend and account for
        /// every credited unit.
        #[test]
        fn any_credit_order_stays_within_proven_spend(
            from_allowance in 0_u64..200,
            steps in proptest::collection::vec((1_u64..50, any::<bool>()), 1..40),
        ) {
            let mut state = lease(0, from_allowance, 0, 0);
            let mut uncredited: Vec<u64> = Vec::new();
            for (units, credit) in steps {
                match uncredited.pop().filter(|_| credit) {
                    Some(charge) => {
                        let split = state.split(CostUnits(charge)).unwrap();
                        prop_assert_eq!(split.topup.get() + split.allowance.get(), charge);
                        state.restored = state.restored.checked_add(CostUnits(charge)).unwrap();
                        state.restored_topup =
                            state.restored_topup.checked_add(split.topup).unwrap();
                    }
                    None => {
                        uncredited.push(units);
                        state.used = state.used.checked_add(CostUnits(units)).unwrap();
                    }
                }
                let proven = state.used.get().saturating_sub(from_allowance);
                prop_assert!(state.restored_topup.get() <= proven);
                let allowance = state.restored.get() - state.restored_topup.get();
                prop_assert!(allowance <= state.used.get().min(from_allowance));
            }
        }
    }
}

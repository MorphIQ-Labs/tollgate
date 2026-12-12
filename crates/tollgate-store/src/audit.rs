//! Evidence returned by administrative mutations, captured at their serialization
//! point. The HTTP boundary supplies identity and time; a second store read must
//! never be substituted for the state this operation actually replaced.

use tollgate_core::{AccountStatus, CapacityClass, CostUnits, Generation};

/// Which kind of control-plane authority wrote an account-owned fact (#39).
///
/// The store records it rather than the name of the caller: the name is an
/// audit concern the HTTP boundary logs, while the *kind* decides what a later
/// caller may do. An account a provisioner created is the only kind a
/// provisioner may administer, and a status an operator set is one a
/// provisioner may never undo.
///
/// Rows written before the distinction existed are [`AdminAuthority::Operator`]:
/// the conservative reading, because it grants a provisioner nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum AdminAuthority {
    /// Full administrative authority: an operator, or a direct store caller.
    Operator,
    /// Self-service provisioning authority, scoped to the accounts it created.
    Provisioner,
}

impl AdminAuthority {
    /// The one spelling used in storage and on the wire.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            AdminAuthority::Operator => "Operator",
            AdminAuthority::Provisioner => "Provisioner",
        }
    }
}

/// The provisioner identity that created an account (#187): the control-plane
/// identity's audit name, which is also the key that confines a provisioner to
/// the accounts it created.
///
/// One to 128 ASCII bytes, each alphanumeric or one of `@ . _ : / -` — the
/// rule a control-plane identity name already follows. Stable for as long as
/// its accounts exist: renaming an identity in the security manifest leaves
/// the accounts it created with the old name, out of the renamed identity's
/// reach.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "wire", derive(serde::Serialize))]
#[cfg_attr(feature = "wire", serde(transparent))]
pub struct ProvisionerIdentity(String);

impl ProvisionerIdentity {
    /// Validate `name`.
    ///
    /// # Errors
    /// Refuses a name that is empty, longer than 128 bytes, or contains a
    /// byte outside the identity alphabet.
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidProvisionerIdentity> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"@._:/-".contains(&b))
        {
            return Err(InvalidProvisionerIdentity);
        }
        Ok(Self(name))
    }

    /// The identity's name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(feature = "wire")]
impl<'de> serde::Deserialize<'de> for ProvisionerIdentity {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::new(name).map_err(serde::de::Error::custom)
    }
}

/// What one provisioner identity may administer (#187): its own name, which
/// the accounts it creates record, whether the security manifest makes it the
/// owner of accounts with no recorded creator, and the capacity classes it may
/// set (#186).
///
/// Every provisioner store operation takes one and checks it inside its own
/// serialization point, so an account another identity created is out of
/// reach whichever caller asks, not only through handlers that remember to
/// check first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionerScope {
    identity: ProvisionerIdentity,
    owns_unattributed: bool,
    capacity_classes: Vec<CapacityClass>,
}

impl ProvisionerScope {
    /// The scope of `identity`, owning unattributed accounts if
    /// `owns_unattributed` says so, and granted `BestEffort` alone, as a
    /// manifest entry that lists no classes is.
    #[must_use]
    pub fn new(identity: ProvisionerIdentity, owns_unattributed: bool) -> Self {
        Self {
            identity,
            owns_unattributed,
            capacity_classes: vec![CapacityClass::BestEffort],
        }
    }

    /// The same scope, granted exactly `classes` (#186).
    #[must_use]
    pub fn granting_capacity_classes(
        mut self,
        classes: impl IntoIterator<Item = CapacityClass>,
    ) -> Self {
        self.capacity_classes = classes.into_iter().collect();
        self
    }

    /// Whether it may set `class` on an account it reaches (#186).
    #[must_use]
    pub fn grants(&self, class: CapacityClass) -> bool {
        self.capacity_classes.contains(&class)
    }

    /// Whether it may administer a provisioner's account recorded as created
    /// by `created_by`: one it created, or, with no recorded creator, one the
    /// manifest makes it the owner of. Provenance, that a provisioner created
    /// the account at all, is checked separately.
    #[must_use]
    pub fn reaches(&self, created_by: Option<&ProvisionerIdentity>) -> bool {
        match created_by {
            Some(creator) => *creator == self.identity,
            None => self.owns_unattributed,
        }
    }
}

/// A [`ProvisionerIdentity`] outside the identity alphabet or length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidProvisionerIdentity;

impl std::fmt::Display for InvalidProvisionerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a provisioner identity is 1 to 128 ASCII identifier characters")
    }
}

impl std::error::Error for InvalidProvisionerIdentity {}

/// Who a credit was issued by (INVARIANTS.md 44, 48).
///
/// Separate from [`AdminAuthority`] because an instance has no administrative
/// authority: it can credit only a charge it is reporting as failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum CreditAuthority {
    /// An operator, or a direct store caller, naming a recorded charge.
    Operator,
    /// The instance that reported the charge, in the ingest that recorded it.
    Instance,
}

impl CreditAuthority {
    /// The one spelling used in storage and on the wire.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            CreditAuthority::Operator => "Operator",
            CreditAuthority::Instance => "Instance",
        }
    }
}

/// The fields one administrative operation owns, as an [`AdminReceipt`]
/// records them before and after (INVARIANTS.md 33).
///
/// Each variant is one operation's slice of state, not the whole account. With
/// the `wire` feature it serializes with a snake_case `kind` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "wire", serde(tag = "kind", rename_all = "snake_case"))]
pub enum AdminState {
    /// No record existed: the `before` of an account or credential creation or of
    /// a first snapshot publication, and both states of a snapshot removal that
    /// found nothing.
    Absent,
    /// A newly created account, as its [`AccountConfig`](crate::AccountConfig) set it.
    AccountCreated {
        /// Opening balance, deposited as a top-up that does not expire at a period boundary.
        initial_balance: CostUnits,
        /// Administrative status at creation.
        status: AccountStatus,
        /// Execution-capacity class at creation.
        capacity_class: CapacityClass,
        /// Which authority created the account; immutable afterwards.
        origin: AdminAuthority,
    },
    /// An account's funding counters around a deposit.
    Funding {
        /// The top-up part of the spendable balance: manually deposited units, which
        /// survive period boundaries. Excludes any periodic allowance.
        topup: CostUnits,
        /// Every unit ever deposited, the monotonic [`Conservation::deposited`](crate::Conservation::deposited) term.
        deposited: CostUnits,
    },
    /// An account's two credit counters around a compensating credit
    /// (INVARIANTS.md 44). Equal when the event was already credited. The
    /// credit's own record, with its amounts and reason, is the operation's
    /// result and is durable in the store.
    Credits {
        /// [`Conservation::restored`](crate::Conservation::restored).
        restored: CostUnits,
        /// [`AccountView::overage_forgiven`](crate::AccountView::overage_forgiven).
        overage_forgiven: CostUnits,
    },
    /// The settlement loss an account holds around a restore of forfeited
    /// units (INVARIANTS.md 49). Equal when nothing was restored. The records,
    /// with their amounts and reason, are the operation's result and are
    /// durable in the store.
    Forfeit {
        /// [`Conservation::settlement_loss`](crate::Conservation::settlement_loss).
        settlement_loss: CostUnits,
    },
    /// An account's administrative status around a status change.
    Status {
        /// The status the ledger holds.
        status: AccountStatus,
        /// Which authority set that status.
        set_by: AdminAuthority,
    },
    /// An account's execution-capacity class around a class change.
    CapacityClass {
        /// The class the ledger holds.
        capacity_class: CapacityClass,
        /// Whether an operator has set the class, which holds it against a
        /// provisioner (#186).
        held: bool,
    },
    /// An account's limits and their revision around a change of them.
    AccountLimits {
        /// The limits the account holds, or `None` before any were set.
        limits: Option<tollgate_core::AccountLimits>,
        /// Their revision; zero before any were set.
        revision: u32,
        /// Whether an operator explicitly set the limits.
        #[cfg_attr(feature = "wire", serde(default))]
        held: bool,
    },
    /// A publication's identity, not a duplicate of its entire policy graph.
    /// The principal is the audit target and generations are immutable.
    Snapshot {
        /// The generation of the stored snapshot or tombstone.
        generation: Generation,
        /// Whether the record is a revocation tombstone rather than a live snapshot.
        revoked: bool,
    },
    /// Durable credential identity and retirement state, without digest material.
    /// Expiry is independent of revocation; `revoked: false` does not imply live.
    Credential {
        /// The account that owns the credential.
        account_id: tollgate_core::AccountId,
        /// The credential's non-secret identifier.
        key_id: tollgate_core::KeyId,
        /// Whether the credential has been retired.
        revoked: bool,
    },
    /// An account's periodic allowance, whole. The schedule is three coupled
    /// values — allowance, period, rollover — and the row's own CHECK treats
    /// them as all-or-nothing, so auditing one without the others would record
    /// a state the ledger cannot hold. `None` is "no schedule", which is a
    /// different fact from an allowance of zero (GL-121).
    Budget {
        /// The schedule in force, or `None` when the account has none.
        schedule: Option<tollgate_core::BudgetSchedule>,
        /// Whether an operator has set the schedule, which holds it against a
        /// provisioner (#186).
        held: bool,
    },
    /// An account's period and allowance around a billing-period start
    /// (#186). Equal when the period had already started. The period's own
    /// record, with its id, is the operation's result and is durable.
    Period {
        /// The first instant of the period in force.
        period_start: jiff::Timestamp,
        /// When a billing period's allowance expires, or `None` when no
        /// billing period is open.
        period_end: Option<jiff::Timestamp>,
        /// Unspent allowance: the part of the balance a period start expires.
        allowance: CostUnits,
        /// [`Conservation::deposited`](crate::Conservation::deposited).
        deposited: CostUnits,
        /// [`Conservation::expired`](crate::Conservation::expired).
        expired: CostUnits,
    },
    /// A schedule change that also moves the account's period (#186):
    /// entering a billing cycle sets when the allowance expires, and leaving
    /// one expires the allowance and starts a new period; neither deposits.
    /// The fields are [`Budget`](Self::Budget)'s and
    /// [`Period`](Self::Period)'s, so the receipt records the funding the
    /// change caused. A change that moves no period field reports `Budget`.
    BudgetPeriod {
        /// The schedule in force, or `None` when the account has none.
        schedule: Option<tollgate_core::BudgetSchedule>,
        /// Whether an operator has set the schedule (#186), as in
        /// [`Budget`](Self::Budget).
        held: bool,
        /// The first instant of the period in force.
        period_start: jiff::Timestamp,
        /// When the allowance expires without a new billing period, or
        /// `None`.
        period_end: Option<jiff::Timestamp>,
        /// Unspent allowance.
        allowance: CostUnits,
        /// [`Conservation::deposited`](crate::Conservation::deposited).
        deposited: CostUnits,
        /// [`Conservation::expired`](crate::Conservation::expired).
        expired: CostUnits,
    },
}

/// A successful operation and the exact before/after states of the fields it
/// owns. An idempotent no-op returns equal states; a failed operation returns no
/// receipt and must never be logged as a confirmed mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminReceipt<T> {
    /// The operation's own result.
    pub outcome: T,
    /// The owned fields as the operation found them.
    pub before: AdminState,
    /// The owned fields as the operation left them; equal to `before` for an idempotent no-op.
    pub after: AdminState,
}

impl<T> AdminReceipt<T> {
    /// Assemble a receipt. `before` and `after` must be captured under the same
    /// lock or transaction as the write they describe.
    pub fn new(outcome: T, before: AdminState, after: AdminState) -> Self {
        Self {
            outcome,
            before,
            after,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The creator name a store records is a control-plane identity name:
    /// 1 to 128 bytes of ASCII alphanumerics and `@ . _ : / -` (#187). The
    /// PostgreSQL CHECK in migration 0030 states the same rule.
    #[test]
    fn a_provisioner_identity_is_a_control_identity_name() {
        for name in ["signup", "signup-service", "a@b.c:d/e_f", &"x".repeat(128)] {
            assert_eq!(ProvisionerIdentity::new(name).unwrap().as_str(), name);
        }
        for name in [
            String::new(),
            "x".repeat(129),
            "sign up".into(),
            "signé".into(),
            "a\nb".into(),
        ] {
            assert_eq!(
                ProvisionerIdentity::new(name),
                Err(InvalidProvisionerIdentity)
            );
        }
    }
}

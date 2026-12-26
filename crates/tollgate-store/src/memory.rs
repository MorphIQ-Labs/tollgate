//! The in-memory reference backend.
//!
//! A single mutex over plain maps: writes happen at control-plane frequency,
//! so contention is irrelevant, and the simplicity makes the settlement rules
//! auditable. A real backend (Postgres) must reproduce exactly these rules —
//! the shared correctness suite in `tests/` runs against both.
//!
//! [`MemoryStore::conservation`] returns the per-account ledger checked by
//! [`Conservation::holds`], including overage funding and expired allowances.
//! Usage recorded against a still-active lease lives *inside* that lease's
//! grant (the grant was debited whole at acquire), so it only stands alone in
//! the equation once the lease settles. A settlement loss is billing a
//! released/expired lease could not account for (usage that never arrived
//! before settlement).
//!
//! # This backend never forgets
//!
//! Nothing here is ever deleted, and two of the maps therefore grow with what
//! the process has *done* rather than with what it currently holds:
//!
//! - `usage` is the idempotency index and keeps one event per request served,
//!   for the life of the process. It is the unbounded term, and bounding it
//!   needs a dedup-window retention decision rather than a deletion — see the
//!   deferred list in `docs/DESIGN.md`.
//! - `leases` keeps settled records, so it grows with lease rotations. They
//!   are retained because a straggling usage event must still be matched to
//!   its lease capability and checked against settlement capacity (see
//!   [`UsageSink::ingest`]).
//! - `snapshots` keeps revoked principals as tombstones, deliberately: that is
//!   INVARIANTS.md GL-15's anti-resurrection watermark, and the population is
//!   bounded by the number of principals rather than by traffic.
//!
//! The *sweep* cost does not follow that growth. Active leases are indexed
//! in the private `leases` module, so reclaim and [`MemoryStore::conservation`] walk
//! the live population, not the historical one (GL-23). Memory still does grow,
//! so this backend suits development and demos but not soak or load testing;
//! [`MemoryStore::stored_records`] reports the numbers, and the server logs
//! them once per sweep.

use crate::{
    AccountKeyPage, AccountView, ActiveKeys, AdminAuthority, AdminReceipt, AdminState,
    BillingPeriod, BillingPeriodError, BillingPeriodId, BillingPeriodOutcome, BillingPeriodStart,
    CreditAmounts, CreditError, CreditNote, CreditOutcome, LeaseCredits, ProvisionerIdentity,
    ProvisionerScope, RecordedCharge, UsageCredit,
};

use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};
use tokio::sync::broadcast;

use tollgate_core::{
    AccountId, AccountLimits, AccountStatus, BudgetSchedule, BudgetView, CapacityClass, CostUnits,
    FencingToken, Generation, KeyId, LeaseGrant, LeaseId, Period, Principal, PublishableSnapshot,
    RequestId, UsageEvent, UsageSource,
};

use crate::leases::{LeaseRecord, Leases, Settled};
pub use crate::traits::{AccountConfig, Conservation, SetLimitsError, StatusChange};
use crate::traits::{
    AdminStore, AllocateError, Allocation, BudgetError, CreateAccountError, GrantPolicy,
    GrantPolicyError, IngestError, IngestReport, KeyDirectory, KeyError, KeyRecord,
    KeySnapshotError, KeySummary, LeaseAllocator, PUSH_CHANNEL_CAPACITY, PublishSnapshotError,
    ReclaimBatch, ReclaimError, ReclaimedLease, Revocation, RolledAccount, RolloverBatch,
    RolloverError, SetStatusError, SnapshotPush, SnapshotResolution, SnapshotSource, StoreError,
    StoreHealth, UsageSink, pushes_exceed_capacity,
};
use crate::{
    ForfeitScope, IngestOutcome, LeaseRestoration, ReportedFailures, Reporter, RestoreError,
    RestoreOutcome, RestoredAmounts, RestoredLease,
};

/// An account's balance, split by what expires and what does not (GL-97).
///
/// One number could not carry this. At a period boundary the allowance's
/// remainder is expired and manual credits are kept, and a single balance can
/// only either expire the credits with it or resurrect allowance units that
/// were already spent — there is no arithmetic on one counter that separates
/// "unspent allowance" from "unspent top-up" after the fact.
///
/// Spend order is allowance first. A credit bought or granted out of band
/// should outlive the monthly allowance sitting beside it, so the units with
/// an expiry date are the ones consumed first.
#[derive(Debug, Clone, Copy, Default)]
struct Balance {
    /// Unspent units from the current period's allowance. Expired whole at
    /// the next boundary under `Rollover::None`.
    allowance: CostUnits,
    /// Unspent units from manual deposits. Never expired by a rollover.
    topup: CostUnits,
}

impl Balance {
    /// What the account can spend, and what every reader outside this module
    /// means by "balance".
    fn total(self) -> CostUnits {
        self.allowance
            .checked_add(self.topup)
            .expect("a balance that was funded in halves fits the sum it came from")
    }

    /// Take `units`, allowance first, reporting the split so the lease can
    /// give each half back to the bucket it came from.
    ///
    /// Returning the split rather than crediting allowance-first on release is
    /// what stops a top-up being silently expired: a lease funded entirely
    /// from credits, released after a boundary, would otherwise return its
    /// units to the allowance bucket and have them expired at the next one.
    fn take(&mut self, units: CostUnits) -> Option<Drawn> {
        let from_allowance = self.allowance.min(units);
        let from_topup = units.checked_sub(from_allowance)?;
        self.allowance = self.allowance.checked_sub(from_allowance)?;
        self.topup = self.topup.checked_sub(from_topup)?;
        Some(Drawn {
            from_allowance,
            from_topup,
        })
    }
}

/// Which buckets a grant drew from, carried by the lease so settlement can
/// return each half to where it came from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Drawn {
    pub(crate) from_allowance: CostUnits,
    pub(crate) from_topup: CostUnits,
}

mod funding {
    use tollgate_core::CostUnits;

    /// The three funding terms of an account, whose sum always fits
    /// [`CostUnits`] (INVARIANTS.md "Ledger roles").
    ///
    /// The fields are private to this module, so every writer of a funding
    /// term obtains the new value from a method here, and each refuses a total
    /// that does not fit. Bounding each counter alone is not enough: both can
    /// fit while their sum does not (#110).
    #[derive(Debug, Clone, Copy)]
    pub(super) struct Funding {
        deposited: CostUnits,
        /// Unfunded units billed under elastic enforcement: the second funding
        /// term of the conservation equation. Monotonic, like `deposited` and
        /// `usage_recorded`; only a deposit settles it, and settling it does
        /// not reduce it.
        overage_recorded: CostUnits,
        /// Units compensating credits returned to the account: the third
        /// funding term (#98). Monotonic.
        restored: CostUnits,
    }

    impl Funding {
        pub(super) fn opening(deposited: CostUnits) -> Self {
            Funding {
                deposited,
                overage_recorded: CostUnits::ZERO,
                restored: CostUnits::ZERO,
            }
        }

        /// These terms after `units` more money in, or `None` if the counter
        /// or the total would not fit.
        pub(super) fn deposit(self, units: CostUnits) -> Option<Self> {
            Self::bounded(Funding {
                deposited: self.deposited.checked_add(units)?,
                ..self
            })
        }

        /// These terms after `units` more overage, or `None` if the counter
        /// or the total would not fit.
        pub(super) fn overage(self, units: CostUnits) -> Option<Self> {
            Self::bounded(Funding {
                overage_recorded: self.overage_recorded.checked_add(units)?,
                ..self
            })
        }

        /// These terms after `units` more returned by a credit, or `None` if
        /// the counter or the total would not fit.
        pub(super) fn restore(self, units: CostUnits) -> Option<Self> {
            Self::bounded(Funding {
                restored: self.restored.checked_add(units)?,
                ..self
            })
        }

        fn bounded(next: Funding) -> Option<Self> {
            next.deposited
                .checked_add(next.overage_recorded)?
                .checked_add(next.restored)?;
            Some(next)
        }

        pub(super) fn deposited(self) -> CostUnits {
            self.deposited
        }

        pub(super) fn overage_recorded(self) -> CostUnits {
            self.overage_recorded
        }

        pub(super) fn restored(self) -> CostUnits {
            self.restored
        }

        /// Everything the account was ever funded with.
        pub(super) fn total(self) -> CostUnits {
            self.deposited
                .checked_add(self.overage_recorded)
                .and_then(|funded| funded.checked_add(self.restored))
                .expect("every constructor bounds the funding total")
        }
    }
}

use funding::Funding;

/// One account a rollover can cross, planned under the guard it is applied
/// under.
struct DueAccount {
    /// The page order `PostgresStore` sweeps in: calendar crossings first
    /// (`false`), oldest period start first, then billing-period closures
    /// (`true`, #186), earliest end first; the account id breaks ties.
    order: (bool, Timestamp, AccountId),
    boundary: Timestamp,
    allowance: CostUnits,
    /// The funding terms once the allowance is deposited.
    funding: Funding,
    /// A billing period ending (#186): it closes the period, so nothing is
    /// due again until a caller starts the next one.
    closes_billing_period: bool,
}

#[derive(Debug)]
struct AccountRecord {
    balance: Balance,
    funding: Funding,
    /// The account's periodic allowance, if it has one. `None` keeps the
    /// manual-deposit behaviour the ledger has always had, and a rollover pass
    /// skips the account entirely — which is why this is an `Option` rather
    /// than a schedule with a zero allowance, a very different thing.
    schedule: Option<BudgetSchedule>,
    /// The first instant of the period this account is currently in, and the
    /// marker rollover is idempotent against: a boundary is crossed exactly
    /// once because the update that crosses it is conditional on this value
    /// still being the old one.
    period_start: Timestamp,
    /// Mirrors `tollgate_accounts.billing_period_end_us`: when an open billing
    /// period's allowance expires (#186). `None` under a calendar schedule and
    /// for a billing cycle with no open period.
    billing_period_end: Option<Timestamp>,
    /// Mirrors `tollgate_billing_periods`: every billing period this account
    /// has started, by id, so a start is never repeated (#186).
    billing_periods: HashMap<BillingPeriodId, BillingPeriod>,
    /// Mirrors `tollgate_accounts.billing_cycle_*`: the account's current
    /// cycle, its start, latest end and highest allowance, kept with each
    /// start so deciding the next one reads no history (#186).
    billing_cycle: Option<crate::BillingCycle>,
    /// Units funded but never spendable again, because the period that funded
    /// them closed. Monotonic.
    expired: CostUnits,
    /// Mirrors `tollgate_accounts.status`. An [`AccountStatus`] rather than a
    /// bool so `Closed` is representable and terminality can be checked here
    /// instead of inferred from snapshots (GL-51).
    status: AccountStatus,
    /// Mirrors `tollgate_accounts.capacity_class`. The account-owned fact a
    /// snapshot's `capacity_class` is a copy of, and the reason a publish
    /// carrying a different one is refused: two writers for one fact is the
    /// divergence GL-51 abolished for status (GL-99).
    capacity_class: CapacityClass,
    /// Mirrors `tollgate_accounts.account_limits` and `limits_revision`:
    /// `None` and zero until a publication or explicit limits write sets them.
    limits: Option<AccountLimits>,
    limits_revision: u32,
    /// Mirrors `tollgate_accounts.origin`: which authority created the
    /// account. Written once, never changed (#39).
    origin: AdminAuthority,
    /// Mirrors `tollgate_accounts.created_by`: the provisioner identity that
    /// created the account, if one did. Written once, never changed (#187).
    created_by: Option<ProvisionerIdentity>,
    /// Mirrors `tollgate_accounts.status_set_by`: which authority wrote
    /// `status` last, the fact an operator hold is read from (#39).
    status_set_by: AdminAuthority,
    /// Mirrors `tollgate_accounts.capacity_class_held`: whether an operator
    /// has set the class, which holds it against a provisioner (#186). Set by
    /// every operator class write, never cleared.
    capacity_class_held: bool,
    /// Whether an operator explicitly set the account's limits (#205).
    limits_held: bool,
    /// Mirrors `tollgate_accounts.budget_held`, for the schedule (#186).
    budget_held: bool,
    /// Mirrors `tollgate_accounts.key_policy_held`: whether an operator has
    /// written any of the account's credential policies, which holds every
    /// one against a provisioner (#186).
    key_policy_held: bool,
    next_fence: u64,
    /// Usage accepted into the billing ledger.
    usage_recorded: CostUnits,
    /// Billing lost at settlement: usage that had not arrived when a lease
    /// was released/reclaimed. Bounded by construction; reconciliation
    /// watches it.
    settlement_loss: CostUnits,
    /// Overage a compensating credit forgave (#98). Outside the funding
    /// equation; never more than the recorded overage.
    overage_forgiven: CostUnits,
}

impl AccountRecord {
    /// What this account could still spend, for a snapshot's budget view
    /// (GL-97).
    ///
    /// Balance *plus* the unspent remainder of every active lease, because
    /// units out on lease are still the account's — an instance holding a
    /// 500-unit lease has not lost those units, and a figure that excluded
    /// them would tell a customer their quota had halved the moment a lease
    /// was taken.
    ///
    /// Derived from the account row alone, with no walk over the leases. The
    /// conservation equation is what makes that possible: `balance + active
    /// grants` is `funded - consumed`, so what an account can still spend is
    /// everything it was funded with minus everything it has consumed or lost.
    /// A lease scan would be O(the account's leases) at every publication and
    /// would answer the same number.
    ///
    /// The `expect`s are the split `PostgresStore::conservation` documents:
    /// here the counters are maintained by one process under one lock, so an
    /// underflow is unrepresentable rather than corruption a caller could
    /// have caused. The PostgreSQL backend reads a database it does not
    /// exclusively own and reports the same condition as an error.
    fn budget_view(&self) -> BudgetView {
        let funded = self.funding.total();
        let consumed = self
            .usage_recorded
            .checked_add(self.settlement_loss)
            .and_then(|spent| spent.checked_add(self.expired))
            .expect("consumption cannot exceed the funding it came from");
        BudgetView {
            balance: funded
                .checked_sub(consumed)
                .expect("conservation keeps consumption within funding"),
            consumed: Some(consumed),
            // The period the account is *in*, which is what it can spend
            // against. An account whose schedule was set but whose first
            // rollover has not run yet is still in its previous period, and
            // says so, until the next sweep tick moves it.
            period_end: self.period_end(),
        }
    }

    /// When the period in force ends: computed for a calendar schedule, and
    /// stored for a billing cycle (#186).
    fn period_end(&self) -> Option<Timestamp> {
        let schedule = self.schedule?;
        match schedule.period {
            Period::BillingCycle => self.billing_period_end,
            period => period.end_after(self.period_start),
        }
    }

    /// The schedule and period fields a schedule change that moves the period
    /// owns, for its receipt (#186).
    fn budget_period_state(&self) -> AdminState {
        AdminState::BudgetPeriod {
            schedule: self.schedule,
            held: self.budget_held,
            period_start: self.period_start,
            period_end: self.billing_period_end,
            allowance: self.balance.allowance,
            deposited: self.funding.deposited(),
            expired: self.expired,
        }
    }

    /// The fields a billing-period start owns, for its receipt (#186).
    fn period_state(&self) -> AdminState {
        AdminState::Period {
            period_start: self.period_start,
            period_end: self.billing_period_end,
            allowance: self.balance.allowance,
            deposited: self.funding.deposited(),
            expired: self.expired,
        }
    }

    /// Close the period in force now: expire its unspent allowance, deposit
    /// `allowance` in its place, and begin the next period at `started_at`,
    /// which the caller has made later than the current start. Planned before
    /// anything is written, so a refusal moves nothing.
    fn replace_allowance(
        &mut self,
        allowance: CostUnits,
        started_at: Timestamp,
    ) -> Option<CostUnits> {
        let expired_now = self.balance.allowance;
        let expired = self.expired.checked_add(expired_now)?;
        let funding = self.funding.deposit(allowance)?;
        self.expired = expired;
        self.funding = funding;
        self.balance.allowance = allowance;
        self.period_start = started_at;
        Some(expired_now)
    }
}

/// Whether the period that funded a lease had already closed by the time the
/// lease settles.
///
/// Both settlement and consolidation use this decision so the credited bucket
/// and the replacement grant's floor agree about which units are spendable.
fn allowance_lapsed(record: &AccountRecord, period_start: Timestamp) -> bool {
    period_start < record.period_start
}

/// Return a settled lease's unspent units to the account — expiring the
/// allowance half, if the period that funded it has closed (GL-97).
///
/// This is the whole of the "drain then expire" decision. An active lease at a
/// period boundary keeps serving to its own TTL, so there is no admission gap
/// and no clock read on the request path; the boundary shows up here instead,
/// when the lease finally settles. Unspent units funded by an allowance that
/// no longer exists cannot go back to a balance — that would resurrect an
/// expired allowance, and the account would carry units its schedule says it
/// should not have.
///
/// The split is charged in the order the account spends, allowance first, so
/// the top-up half is what survives a partly-spent lease. Only that half is
/// unconditional: a top-up never expires, boundary or not, which is what makes
/// "manual credits persist across rollover" true even for a lease that
/// straddles one.
///
/// Usage is untouched either way, which is what makes a straggler across the
/// boundary bill against the period the lease was granted in.
fn credit_settlement(
    record: &mut AccountRecord,
    funding: Drawn,
    period_start: Timestamp,
    unspent: CostUnits,
) {
    let to_topup = funding.from_topup.min(unspent);
    let to_allowance = unspent
        .checked_sub(to_topup)
        .expect("the top-up half never exceeds the grant it was drawn from");
    record.balance.topup = record
        .balance
        .topup
        .checked_add(to_topup)
        .expect("settlement credit overflow");
    // The only thing the boundary decides.
    let bucket = if allowance_lapsed(record, period_start) {
        &mut record.expired
    } else {
        &mut record.balance.allowance
    };
    *bucket = bucket
        .checked_add(to_allowance)
        .expect("settlement credit overflow");
}

/// A principal's stored snapshot state.
///
/// An enum rather than `{ generation, snapshot: Option<_> }` so the generation
/// is stored exactly once (GL-54). The struct held it twice whenever a snapshot
/// was present — once in the field and once inside the snapshot — with nothing
/// but caller discipline keeping them equal, the same shape PostgreSQL had
/// between its column and its JSONB.
///
/// The field could not simply be deleted: revoking sets the snapshot aside, and
/// its generation is then the only surviving watermark, without which
/// INVARIANTS.md GL-15's anti-resurrection rule would be unimplementable here. So
/// each state carries the generation in exactly one place instead.
///
/// Variants named for the [`SnapshotResolution`] they map onto, since
/// `SnapshotSource::snapshot` is the only place a reader meets them.
///
/// Note this makes memory's inability to un-revoke structural, where a
/// PostgreSQL tombstone keeps its JSON and could in principle be resurrected.
/// Identical behaviour today; if un-revoking is ever added, this is the backend
/// that changes shape.
#[derive(Debug)]
enum SnapshotRecord {
    /// Live: the generation is the snapshot's own.
    Present(PublishableSnapshot),
    /// Revoked: the snapshot is gone and the watermark is all that remains.
    Revoked(Generation),
}

impl SnapshotRecord {
    /// The record's generation, wherever this state keeps it.
    fn generation(&self) -> Generation {
        match self {
            SnapshotRecord::Present(snapshot) => snapshot.generation,
            SnapshotRecord::Revoked(generation) => *generation,
        }
    }
}

#[derive(Default)]
struct Inner {
    accounts: HashMap<AccountId, AccountRecord>,
    leases: Leases,
    /// Fleet-scoped limit shares, by account and holder (#208).
    shares: crate::shares::Shares,
    snapshots: HashMap<Principal, SnapshotRecord>,
    usage: HashMap<tollgate_core::RequestId, UsageEvent>,
    /// One compensating credit per credited event, never replaced (#98).
    credits: HashMap<tollgate_core::RequestId, UsageCredit>,
    /// One restoration per forfeited lease, never replaced (#141).
    restorations: HashMap<LeaseId, LeaseRestoration>,
    credential_activity: HashMap<KeyId, Timestamp>,
    /// Credential records, live and retired alike. A revocation sets
    /// `revoked_at` rather than removing the row: the tombstone is what makes
    /// "already retired" distinguishable from "never existed", and a removed
    /// row would let a replayed issuance resurrect the credential.
    keys: HashMap<KeyId, StoredKey>,
    /// Ordered unrevoked ids avoid scanning retired history on every page.
    unrevoked_keys: std::collections::BTreeSet<KeyId>,
    /// Retained through retirement, like the durable principal UNIQUE index.
    /// Every stored credential under its principal, revoked ones included.
    /// Issuance keeps a principal to one credential; only damage makes two.
    key_principals: BTreeSet<(Principal, KeyId)>,
    credential_revision: u64,
    next_lease_id: u128,
}

/// A credential as this backend holds it: the durable record plus its
/// retirement, which is the one mutable field.
#[derive(Debug, Clone)]
struct StoredKey {
    record: KeyRecord,
    revoked_at: Option<Timestamp>,
}

/// What the in-memory ledger is currently holding.
///
/// This backend never forgets, so the first two numbers climb with traffic for
/// the life of the process while the third returns to the live population.
/// Reported so "grows without bound" is a number an operator can watch rather
/// than a claim in a doc comment (GL-23).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredRecords {
    /// Credentials with recorded attributable commitments, including retired keys.
    pub credential_activity: usize,
    /// Usage events retained for idempotency: one per request served, kept
    /// forever. This is the term that grows without bound.
    pub usage_events: usize,
    /// Lease records, active and settled together — grows with rotations.
    pub leases: usize,
    /// Of those, the ones still active: the only records the reclaim sweep and
    /// [`MemoryStore::conservation`] examine. Steady-state, unlike the two
    /// above, which is what makes the sweep's cost independent of them.
    pub active_leases: usize,
}

/// The event `request_id` names, if `account` may be told about it. The order
/// of these refusals is the contract's.
fn charge_of(
    inner: &Inner,
    account: AccountId,
    request_id: RequestId,
) -> Result<UsageEvent, CreditError> {
    if !inner.accounts.contains_key(&account) {
        return Err(CreditError::UnknownAccount);
    }
    let event = inner
        .usage
        .get(&request_id)
        .ok_or(CreditError::NotRecorded)?;
    if event.account_id != account {
        return Err(CreditError::OtherAccount);
    }
    Ok(*event)
}

/// A credit decided before anything moves. See [`ReleasePlan`].
struct CreditPlan {
    amounts: CreditAmounts,
    funding: Funding,
    topup: CostUnits,
    allowance: CostUnits,
    expired: CostUnits,
    overage_forgiven: CostUnits,
    /// The lease and its two credit counters afterwards, for a leased charge.
    lease: Option<(LeaseId, CostUnits, CostUnits)>,
}

fn plan_credit(inner: &Inner, event: &UsageEvent) -> Result<CreditPlan, CreditError> {
    let record = inner
        .accounts
        .get(&event.account_id)
        .expect("the account was found under this same guard");
    let units = event.units;
    let unrepresentable = |what: &str| {
        CreditError::Storage(StoreError(format!(
            "{what} overflow for account {}",
            event.account_id
        )))
    };
    let mut plan = CreditPlan {
        amounts: CreditAmounts::default(),
        funding: record.funding,
        topup: record.balance.topup,
        allowance: record.balance.allowance,
        expired: record.expired,
        overage_forgiven: record.overage_forgiven,
        lease: None,
    };
    let UsageSource::Leased { lease_id, .. } = event.source else {
        plan.amounts.forgiven = units;
        plan.overage_forgiven = plan
            .overage_forgiven
            .checked_add(units)
            .ok_or_else(|| unrepresentable("forgiven overage"))?;
        return Ok(plan);
    };
    let lease = inner
        .leases
        .get(lease_id)
        .expect("an accepted leased event names a retained lease");
    let split = LeaseCredits {
        used: lease.used,
        from_allowance: lease.funding.from_allowance,
        restored: lease.restored,
        restored_topup: lease.restored_topup,
    }
    .split(units)?;
    plan.funding = record
        .funding
        .restore(units)
        .ok_or(CreditError::FundingOverflow)?;
    plan.amounts.to_topup = split.topup;
    plan.topup = plan
        .topup
        .checked_add(split.topup)
        .ok_or_else(|| unrepresentable("top-up balance"))?;
    // The same boundary rule settlement applies: a closed period's allowance
    // is not resurrected.
    let bucket = if allowance_lapsed(record, lease.period_start) {
        plan.amounts.expired = split.allowance;
        &mut plan.expired
    } else {
        plan.amounts.to_allowance = split.allowance;
        &mut plan.allowance
    };
    *bucket = bucket
        .checked_add(split.allowance)
        .ok_or_else(|| unrepresentable("allowance"))?;
    // `split` established `restored + units <= used`, and the top-up share is
    // part of `units`.
    let restored = lease
        .restored
        .checked_add(units)
        .ok_or_else(|| unrepresentable("lease credits"))?;
    let restored_topup = lease
        .restored_topup
        .checked_add(split.topup)
        .ok_or_else(|| unrepresentable("lease credits"))?;
    plan.lease = Some((lease_id, restored, restored_topup));
    Ok(plan)
}

/// Move what `plan` decided and keep its audit record. Cannot fail: every
/// value was computed by [`plan_credit`] under the same guard.
fn apply_credit(
    inner: &mut Inner,
    event: &UsageEvent,
    plan: CreditPlan,
    note: &CreditNote,
    now: Timestamp,
) -> UsageCredit {
    if let Some((lease_id, restored, restored_topup)) = plan.lease {
        let lease = inner
            .leases
            .get_mut(lease_id)
            .expect("planned against a lease that exists");
        lease.restored = restored;
        lease.restored_topup = restored_topup;
    }
    let record = inner
        .accounts
        .get_mut(&event.account_id)
        .expect("planned against an account that exists");
    record.funding = plan.funding;
    record.balance.topup = plan.topup;
    record.balance.allowance = plan.allowance;
    record.expired = plan.expired;
    record.overage_forgiven = plan.overage_forgiven;
    let credit = UsageCredit {
        request_id: event.request_id,
        account_id: event.account_id,
        units: event.units,
        amounts: plan.amounts,
        authority: note.authority(),
        actor: note.actor().to_owned(),
        reason: note.reason().to_owned(),
        credited_at: now,
    };
    inner.credits.insert(event.request_id, credit.clone());
    credit
}

/// Credit, in event order, each newly recorded charge that declared a failure
/// (INVARIANTS.md 48). Called after the batch's usage is applied, under the same
/// guard. A charge whose lease an expiry reclaim forfeited stays standing, as
/// does one whose credit cannot be applied: billing never waits on a credit.
fn credit_reported_failures(
    inner: &mut Inner,
    accepted: &[UsageEvent],
    reporter: &Reporter,
    now: Timestamp,
) -> ReportedFailures {
    let mut failures = ReportedFailures::default();
    for event in accepted {
        let Some(code) = event.failure else {
            continue;
        };
        let forfeited = event.source.lease_id().is_some_and(|lease_id| {
            inner
                .leases
                .get(lease_id)
                .expect("an accepted leased event names a retained lease")
                .is_forfeited()
        });
        let plan = if forfeited {
            None
        } else {
            plan_credit(inner, event).ok()
        };
        match plan {
            Some(plan) => {
                let note = CreditNote::reported_failure(reporter, code);
                apply_credit(inner, event, plan, &note, now);
                failures.record_credit(event.units);
            }
            None => {
                tracing::warn!(
                    account = %event.account_id,
                    request_id = %event.request_id,
                    units = event.units.0,
                    code = code.0,
                    forfeited,
                    "a reported failure was recorded without a credit"
                );
                failures.declined += 1;
            }
        }
    }
    failures
}

fn forfeit_audit(record: &AccountRecord) -> AdminState {
    AdminState::Forfeit {
        settlement_loss: record.settlement_loss,
    }
}

/// One forfeited lease's restoration, decided before anything moves.
struct RestorePlan {
    lease_id: LeaseId,
    units: CostUnits,
    amounts: RestoredAmounts,
}

/// Decide the restoration of `lease_id`'s forfeited remainder, or `None` when
/// nothing is left to restore.
fn plan_restoration(
    inner: &Inner,
    account: AccountId,
    lease_id: LeaseId,
) -> Result<Option<RestorePlan>, RestoreError> {
    let lease = inner.leases.get(lease_id).expect("named by the caller");
    let units = lease.unaccounted().ok_or_else(|| {
        RestoreError::Storage(StoreError(format!(
            "lease accounting exceeds grant for {:#034x}",
            lease_id.0
        )))
    })?;
    if units.is_zero() {
        return Ok(None);
    }
    let record = &inner.accounts[&account];
    let lapsed = allowance_lapsed(record, lease.period_start);
    Ok(Some(RestorePlan {
        lease_id,
        units,
        amounts: RestoredAmounts::split(lease.funding.from_topup, units, lapsed),
    }))
}

/// Move the units of `plans`, which together fit the account's settlement
/// loss, and write each lease's record. Cannot fail: [`restore_all`] checked
/// every sum under the guard this runs under.
fn apply_restorations(
    inner: &mut Inner,
    account: AccountId,
    plans: &[RestorePlan],
    note: &CreditNote,
    now: Timestamp,
) -> Vec<LeaseRestoration> {
    let mut restorations = Vec::with_capacity(plans.len());
    for plan in plans {
        let lease = inner.leases.get(plan.lease_id).expect("planned");
        let record = inner.accounts.get_mut(&account).expect("planned");
        record.settlement_loss = record
            .settlement_loss
            .checked_sub(plan.units)
            .expect("the loss was checked to hold these units");
        record.balance.topup = record
            .balance
            .topup
            .checked_add(plan.amounts.to_topup)
            .expect("restored units fit the funding total");
        record.balance.allowance = record
            .balance
            .allowance
            .checked_add(plan.amounts.to_allowance)
            .expect("restored units fit the funding total");
        record.expired = record
            .expired
            .checked_add(plan.amounts.expired)
            .expect("restored units fit the funding total");
        let restoration = LeaseRestoration {
            lease_id: plan.lease_id,
            account_id: lease.account_id,
            units: plan.units,
            amounts: plan.amounts,
            actor: note.actor().to_owned(),
            reason: note.reason().to_owned(),
            restored_at: now,
        };
        assert!(
            inner.leases.restore_forfeit(plan.lease_id, plan.units),
            "planned against a forfeited lease"
        );
        inner
            .restorations
            .insert(plan.lease_id, restoration.clone());
        restorations.push(restoration);
    }
    restorations
}

/// Plan every lease of `leases`, check that the account's loss holds their
/// sum, then apply them: all or none.
fn restore_all(
    inner: &mut Inner,
    account: AccountId,
    leases: &[LeaseId],
    note: &CreditNote,
    now: Timestamp,
) -> Result<Vec<LeaseRestoration>, RestoreError> {
    let mut plans = Vec::with_capacity(leases.len());
    let mut total = CostUnits::ZERO;
    for lease_id in leases {
        if let Some(plan) = plan_restoration(inner, account, *lease_id)? {
            total = total.checked_add(plan.units).ok_or_else(|| {
                RestoreError::Storage(StoreError("restored units overflow".into()))
            })?;
            plans.push(plan);
        }
    }
    if inner.accounts[&account].settlement_loss < total {
        return Err(RestoreError::Storage(StoreError(format!(
            "settlement loss of account {account} is short of its forfeited leases"
        ))));
    }
    Ok(apply_restorations(inner, account, &plans, note, now))
}

fn credits_audit(record: &AccountRecord) -> AdminState {
    AdminState::Credits {
        restored: record.funding.restored(),
        overage_forgiven: record.overage_forgiven,
    }
}

/// The in-memory reference backend: every store trait behind one mutex.
///
/// It implements [`LeaseAllocator`], [`SnapshotSource`], [`UsageSink`],
/// [`AdminStore`], [`KeyDirectory`], [`KeySource`](crate::KeySource) and
/// [`StoreHealth`] with the settlement rules every backend must reproduce. It
/// never deletes a record, so it suits development, tests and demos but not
/// long-running load; see the [module documentation](crate::memory).
pub struct MemoryStore {
    inner: Mutex<Inner>,
    policy: GrantPolicy,
    push: broadcast::Sender<SnapshotPush>,
}

impl MemoryStore {
    fn publish_key_snapshot_with_generation(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
        allocate_generation: bool,
        scope: Option<&ProvisionerScope>,
    ) -> Result<crate::AdminReceipt<()>, KeySnapshotError> {
        let author = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        // One guard across resolution, the retirement check, the hold and
        // publication, so neither a revocation nor an operator's write can
        // land between them.
        let (principal, published, before, after) = {
            let mut inner = self.lock();
            let stored = account_key(&inner, account, key)?;
            if stored.revoked_at.is_some() {
                return Err(KeySnapshotError::Retired { key_id: key });
            }
            let principal = stored.record.principal;
            if snapshot.key_id != Some(key) {
                return Err(PublishSnapshotError::CredentialMismatch { key_id: key }.into());
            }
            if let Some(scope) = scope {
                provisioner_reaches(&inner, account, scope)?;
            }
            let before = snapshot_audit(inner.snapshots.get(&principal));
            let Authored::Written(published) =
                publish_locked_as(&mut inner, principal, snapshot, author, allocate_generation)?
            else {
                return Err(KeySnapshotError::OperatorHold);
            };
            let after = snapshot_audit(inner.snapshots.get(&principal));
            (principal, published, before, after)
        };
        if let Some(snapshot) = published {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(AdminReceipt::new((), before, after))
    }

    /// Revocation for either caller: unbound for an operator, or bound to an
    /// account and checked against a provisioner's scope under the same guard
    /// as the write (#39, #187).
    fn revoke_key_as(
        &self,
        key_id: KeyId,
        now: Timestamp,
        provisioner: Option<(AccountId, &ProvisionerScope)>,
    ) -> Result<crate::AdminReceipt<Revocation>, KeyError> {
        let mut inner = self.lock();
        let Some(stored) = inner.keys.get(&key_id) else {
            return Err(KeyError::UnknownKey);
        };
        let account_id = stored.record.account_id;
        if let Some((account, scope)) = provisioner {
            // Another account's key discloses nothing, as revocation by path
            // answers for it.
            if account != account_id {
                return Err(KeyError::UnknownKey);
            }
            let record = inner
                .accounts
                .get(&account)
                .ok_or(KeyError::UnknownAccount)?;
            if record.origin != AdminAuthority::Provisioner {
                return Err(KeyError::NotProvisioned);
            }
            if !scope.reaches(record.created_by.as_ref()) {
                return Err(KeyError::NotOwned);
            }
        }
        let stored = inner
            .keys
            .get(&key_id)
            .expect("found under this same guard");
        let before = AdminState::Credential {
            account_id,
            key_id,
            revoked: stored.revoked_at.is_some(),
        };
        if stored.revoked_at.is_some() {
            return Ok(crate::AdminReceipt::new(
                Revocation::AlreadyRetired,
                before,
                before,
            ));
        }
        let revision = next_credential_revision(inner.credential_revision)?;
        inner
            .keys
            .get_mut(&key_id)
            .expect("key exists under the same guard")
            .revoked_at = Some(now);
        inner.unrevoked_keys.remove(&key_id);
        inner.credential_revision = revision;
        Ok(crate::AdminReceipt::new(
            Revocation::Retired,
            before,
            AdminState::Credential {
                account_id,
                key_id,
                revoked: true,
            },
        ))
    }

    /// Withdraw a credential's snapshot for either authority, the hold read
    /// under the same guard as the write (#186).
    fn remove_key_snapshot_as(
        &self,
        account: AccountId,
        key: KeyId,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        let (principal, receipt) = {
            let mut inner = self.lock();
            let principal = account_key(&inner, account, key)?.record.principal;
            let live = matches!(
                inner.snapshots.get(&principal),
                Some(SnapshotRecord::Present(_))
            );
            match scope {
                // A held account's live policy is the operator's to withdraw;
                // withdrawing a withdrawn one again is a no-op whoever asks.
                Some(scope) => {
                    provisioner_reaches(&inner, account, scope)?;
                    if live
                        && inner
                            .accounts
                            .get(&account)
                            .is_some_and(|a| a.key_policy_held)
                    {
                        return Err(KeySnapshotError::OperatorHold);
                    }
                }
                // An operator's withdrawal of a policy that exists, again
                // included, holds the account's credential policies; one of a
                // policy that never existed records nothing (#186).
                None => {
                    if inner.snapshots.contains_key(&principal)
                        && let Some(record) = inner.accounts.get_mut(&account)
                    {
                        record.key_policy_held = true;
                    }
                }
            }
            (principal, remove_locked(&mut inner, principal))
        };
        self.announce_removal(principal, &receipt);
        Ok(receipt)
    }

    /// Create an empty store that sizes grants with `policy`.
    ///
    /// # Errors
    ///
    /// [`GrantPolicyError`] when `policy` fails [`GrantPolicy::validate`].
    pub fn new(policy: GrantPolicy) -> Result<Arc<Self>, GrantPolicyError> {
        policy.validate()?;
        let (push, _) = broadcast::channel(PUSH_CHANNEL_CAPACITY);
        Ok(Arc::new(MemoryStore {
            inner: Mutex::new(Inner::default()),
            policy,
            push,
        }))
    }

    /// The expiry a grant issued now would carry, clamping the request to the
    /// policy's `max_ttl`.
    ///
    /// Every fallible value is computed before the ledger moves: an overflow
    /// must not debit a balance without creating a lease, nor settle a lease
    /// without replacing it.
    fn grant_expiry(
        &self,
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Timestamp, AllocateError> {
        if ttl <= SignedDuration::ZERO {
            return Err(AllocateError::InvalidTtl);
        }
        let ttl = ttl.min(self.policy.max_ttl);
        now.checked_add(ttl)
            .map_err(|e| AllocateError::Storage(StoreError(format!("ttl overflow: {e}"))))
    }

    /// Erase an account's recorded creator, as an account a provisioner
    /// created before creators were recorded has none (#187). No API writes
    /// such a record now; tests of ownership plant one.
    ///
    /// # Panics
    ///
    /// When no account is stored under `account`.
    #[cfg(feature = "test-support")]
    pub fn forget_account_creator(&self, account: AccountId) {
        self.lock()
            .accounts
            .get_mut(&account)
            .expect("the account to forget the creator of is stored")
            .created_by = None;
    }

    /// Rewrite a stored credential's principal, as damage to a durable row
    /// would. No API stores such a record; tests of the readers plant one.
    ///
    /// # Panics
    ///
    /// When no credential is stored under `key_id`.
    #[cfg(feature = "test-support")]
    pub fn damage_credential_principal(&self, key_id: KeyId, principal: Principal) {
        let mut inner = self.lock();
        let stored = inner
            .keys
            .get_mut(&key_id)
            .expect("the credential to damage is stored");
        let previous = std::mem::replace(&mut stored.record.principal, principal);
        inner.key_principals.remove(&(previous, key_id));
        inner.key_principals.insert((principal, key_id));
        inner.credential_revision += 1;
    }

    /// Overwrite a stored credential's digest and principal with those of
    /// `from`, as a copied row would: both then state one principal, and each
    /// record is self-consistent. No API stores that; this plants it for tests
    /// of the readers.
    ///
    /// # Panics
    ///
    /// When either credential is not stored.
    #[cfg(feature = "test-support")]
    pub fn copy_credential_identity(&self, key_id: KeyId, from: KeyId) {
        let (principal, digest) = {
            let inner = self.lock();
            let source = &inner.keys[&from].record;
            (source.principal, source.digest)
        };
        self.damage_credential_principal(key_id, principal);
        self.lock()
            .keys
            .get_mut(&key_id)
            .expect("the credential to damage is stored")
            .record
            .digest = digest;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // Lock poisoning would mean a panic while holding the ledger; the
        // reference backend treats that as unrecoverable.
        self.inner.lock().expect("memory store lock poisoned")
    }

    // ---- admin / control-plane surface -------------------------------

    /// Test/bootstrap convenience: create a fresh account, panicking on a
    /// duplicate. Production paths use [`AdminStore::create_account`].
    pub fn create_account(&self, config: AccountConfig) {
        self.try_create_account(config)
            .expect("account already exists");
    }

    /// Create an account. Never destructive: an existing account (with its
    /// balance, ledger totals, fencing sequence, and leases) is left
    /// untouched and the caller told (review finding GL-7).
    pub fn try_create_account(&self, config: AccountConfig) -> Result<(), CreateAccountError> {
        self.create_account_audited(config, AdminAuthority::Operator, None)
            .map(|receipt| receipt.outcome)
    }

    fn create_account_audited(
        &self,
        config: AccountConfig,
        origin: AdminAuthority,
        created_by: Option<ProvisionerIdentity>,
    ) -> Result<AdminReceipt<()>, CreateAccountError> {
        let mut inner = self.lock();
        if inner.accounts.contains_key(&config.account_id) {
            return Err(CreateAccountError::AlreadyExists);
        }
        inner.accounts.insert(
            config.account_id,
            AccountRecord {
                // The opening balance is a top-up, not an allowance: it was
                // deposited by whoever created the account, and nothing has
                // scheduled it to expire. A schedule set later starts its
                // first period at the next rollover.
                balance: Balance {
                    allowance: CostUnits::ZERO,
                    topup: config.initial_balance,
                },
                funding: Funding::opening(config.initial_balance),
                schedule: None,
                period_start: Timestamp::UNIX_EPOCH,
                billing_period_end: None,
                billing_periods: HashMap::new(),
                billing_cycle: None,
                expired: CostUnits::ZERO,
                status: config.status,
                capacity_class: config.capacity_class,
                limits: None,
                limits_revision: 0,
                origin,
                created_by,
                status_set_by: origin,
                capacity_class_held: false,
                limits_held: false,
                budget_held: false,
                key_policy_held: false,
                next_fence: 1,
                usage_recorded: CostUnits::ZERO,
                settlement_loss: CostUnits::ZERO,
                overage_forgiven: CostUnits::ZERO,
            },
        );
        Ok(AdminReceipt::new(
            (),
            AdminState::Absent,
            AdminState::AccountCreated {
                initial_balance: config.initial_balance,
                status: config.status,
                capacity_class: config.capacity_class,
                origin,
            },
        ))
    }

    /// The one budget-schedule write, for either authority (#186). The hold is
    /// read under the same guard as the write, so a racing operator change is
    /// ordered, never lost.
    fn set_budget_as(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, BudgetError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        let mut inner = self.lock();
        let record = inner
            .accounts
            .get_mut(&account)
            .ok_or(BudgetError::UnknownAccount)?;
        if authority == AdminAuthority::Provisioner && record.origin != AdminAuthority::Provisioner
        {
            return Err(BudgetError::NotProvisioned);
        }
        if scope.is_some_and(|scope| !scope.reaches(record.created_by.as_ref())) {
            return Err(BudgetError::NotOwned);
        }
        // A provisioner may repeat a held schedule, which changes nothing,
        // but not change or clear it.
        if authority == AdminAuthority::Provisioner
            && record.budget_held
            && record.schedule != schedule
        {
            return Err(BudgetError::OperatorHold);
        }
        let held = record.budget_held || authority == AdminAuthority::Operator;
        // Read before write, under the one guard, so the receipt reports what
        // this call replaced rather than what a later reader happens to find.
        let billing = |schedule: Option<BudgetSchedule>| {
            schedule.is_some_and(|schedule| schedule.period == Period::BillingCycle)
        };
        // Leaving a cycle expires its allowance, so a provisioner may not
        // leave one an operator funded while it is open (#186).
        if authority == AdminAuthority::Provisioner
            && billing(record.schedule)
            && !billing(schedule)
            && record
                .billing_cycle
                .is_some_and(|cycle| cycle.holds_against_leaving(now, record.period_start))
        {
            return Err(BudgetError::OperatorHold);
        }
        match (billing(record.schedule), billing(schedule)) {
            // Into a billing cycle: the calendar period's end is when its
            // allowance expires if no billing period starts first.
            (false, true) => {
                let before = record.budget_period_state();
                let cycle = record.billing_cycle;
                let carried = record
                    .schedule
                    .and_then(|calendar| calendar.period.end_after(record.period_start));
                record.billing_period_end =
                    crate::billing::end_on_entry(cycle, carried, now, record.period_start);
                record.schedule = schedule;
                record.budget_held = held;
                Ok(AdminReceipt::new((), before, record.budget_period_state()))
            }
            // Out of one: the paid allowance expires now and nothing is
            // deposited; a calendar schedule is funded by the rollover (#186).
            (true, false) => {
                let before = record.budget_period_state();
                let started_at = crate::billing::period_after_leaving(record.period_start)
                    .map_err(BudgetError::Storage)?;
                record
                    .replace_allowance(CostUnits::ZERO, started_at)
                    .ok_or(BudgetError::UnitsOutOfRange)?;
                record.billing_period_end = None;
                record.schedule = schedule;
                record.budget_held = held;
                Ok(AdminReceipt::new((), before, record.budget_period_state()))
            }
            (false, false) | (true, true) => {
                let before = AdminState::Budget {
                    schedule: record.schedule,
                    held: record.budget_held,
                };
                record.schedule = schedule;
                record.budget_held = held;
                Ok(AdminReceipt::new(
                    (),
                    before,
                    AdminState::Budget { schedule, held },
                ))
            }
        }
    }

    /// The one billing-period start, for either authority (#186): a
    /// provisioner's provenance and ownership are read under the same guard
    /// as the start, before the id's history.
    fn start_period_as(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        let mut inner = self.lock();
        let ends_at = crate::billing::whole_micros(start.ends_at)?;
        let record = inner
            .accounts
            .get_mut(&account)
            .ok_or(BillingPeriodError::UnknownAccount)?;
        if let Some(scope) = scope {
            if record.origin != AdminAuthority::Provisioner {
                return Err(BillingPeriodError::NotProvisioned);
            }
            if !scope.reaches(record.created_by.as_ref()) {
                return Err(BillingPeriodError::NotOwned);
            }
        }
        // The id first: a repeat is answered from history whatever has
        // changed since, so a retried event after a cancellation is still a
        // success that moves nothing.
        if let Some(existing) = record.billing_periods.get(&start.period_id) {
            if existing.ends_at != ends_at {
                return Err(BillingPeriodError::Conflict {
                    existing: existing.clone(),
                });
            }
            let state = record.period_state();
            return Ok(AdminReceipt::new(
                BillingPeriodOutcome::AlreadyStarted {
                    period: existing.clone(),
                },
                state,
                state,
            ));
        }
        let schedule = record
            .schedule
            .filter(|schedule| schedule.period == Period::BillingCycle)
            .ok_or(BillingPeriodError::NotBillingCycle)?;
        if let Some(ceiling) = start.allowance_ceiling
            && schedule.allowance > ceiling
        {
            return Err(BillingPeriodError::AboveCeiling {
                allowance: schedule.allowance,
                ceiling,
            });
        }
        // The current cycle decides whether this start opens a cycle or
        // amends the open one (#186).
        let cycle = record.billing_cycle;
        let plan = crate::billing::plan_start(
            cycle,
            schedule.allowance,
            ends_at,
            now,
            record.period_start,
        )?;
        let before = record.period_state();
        let (outcome_of, period) = match plan {
            crate::StartPlan::NewCycle { started_at, .. } => {
                let expired = record
                    .replace_allowance(schedule.allowance, started_at)
                    .ok_or(BillingPeriodError::UnitsOutOfRange)?;
                let period = BillingPeriod {
                    period_id: start.period_id,
                    started_at,
                    ends_at,
                    allowance: schedule.allowance,
                };
                (
                    BillingPeriodOutcome::Started {
                        period: period.clone(),
                        expired,
                    },
                    period,
                )
            }
            crate::StartPlan::Amend {
                started_at,
                deposit,
                allowance,
            } => {
                let funding = record
                    .funding
                    .deposit(deposit)
                    .ok_or(BillingPeriodError::UnitsOutOfRange)?;
                let balance = record
                    .balance
                    .allowance
                    .checked_add(deposit)
                    .ok_or(BillingPeriodError::UnitsOutOfRange)?;
                record.funding = funding;
                record.balance.allowance = balance;
                let period = BillingPeriod {
                    period_id: start.period_id,
                    started_at,
                    ends_at,
                    allowance,
                };
                (
                    BillingPeriodOutcome::Amended {
                        period: period.clone(),
                        deposited: deposit,
                    },
                    period,
                )
            }
        };
        record.billing_period_end = Some(ends_at);
        // A new cycle's start, end and allowance, or the open cycle's start
        // with its new end and highest allowance: the period recorded.
        record.billing_cycle = Some(crate::BillingCycle::after(
            cycle,
            plan,
            period.allowance,
            period.ends_at,
            scope.is_none(),
        ));
        record
            .billing_periods
            .insert(period.period_id.clone(), period);
        let after = record.period_state();
        Ok(AdminReceipt::new(outcome_of, before, after))
    }

    /// Decide the hold under the guard that orders limits and snapshot writes.
    fn set_limits_as(
        &self,
        account: AccountId,
        limits: AccountLimits,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        limits
            .rate()
            .check_enforceable()
            .map_err(SetLimitsError::Unenforceable)?;
        let (republished, before, after) = {
            let mut inner = self.lock();
            let record = inner
                .accounts
                .get(&account)
                .ok_or(SetLimitsError::UnknownAccount)?;
            if let Some(scope) = scope {
                if record.origin != AdminAuthority::Provisioner {
                    return Err(SetLimitsError::NotProvisioned);
                }
                if !scope.reaches(record.created_by.as_ref()) {
                    return Err(SetLimitsError::NotOwned);
                }
            }
            if record.status == AccountStatus::Closed {
                return Err(SetLimitsError::AccountClosed);
            }
            let changed = record.limits != Some(limits);
            // The account-wide limits are stamped into every live snapshot, so
            // an operator's credential policy holds them too (#205).
            if scope.is_some() && (record.limits_held || record.key_policy_held) && changed {
                return Err(SetLimitsError::OperatorHold);
            }
            let before = AdminState::AccountLimits {
                limits: record.limits,
                revision: record.limits_revision,
                held: record.limits_held,
            };
            let held = record.limits_held || scope.is_none();
            if !changed && record.limits_held == held {
                return Ok(AdminReceipt::new(StatusChange::default(), before, before));
            }
            let revision = record
                .limits_revision
                .checked_add(u32::from(changed))
                .ok_or_else(|| StoreError("account limits revision overflow".into()))?;
            // Every snapshot is planned before the ledger or hold moves.
            let planned = if changed {
                plan_relimit(&inner, account, limits, revision)?
            } else {
                Vec::new()
            };
            let record = inner
                .accounts
                .get_mut(&account)
                .expect("the account was found under this same guard");
            record.limits = Some(limits);
            record.limits_revision = revision;
            record.limits_held = held;
            (
                apply_republish(&mut inner, planned),
                before,
                AdminState::AccountLimits {
                    limits: Some(limits),
                    revision,
                    held,
                },
            )
        };
        let change = StatusChange {
            republished: republished.len(),
            unreadable: 0,
        };
        for (principal, snapshot) in republished {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(AdminReceipt::new(change, before, after))
    }

    /// The one capacity-class transition, for either authority (#186).
    /// Structurally identical to [`set_status_as`](Self::set_status_as),
    /// deliberately: one lock across both records, refusals before anything
    /// moves, the whole snapshot plan computed before the ledger is touched,
    /// and the operator hold read under the same guard as the write. What
    /// differs is one field, and that difference lives in `Restamp` rather
    /// than in a second copy of the republication.
    fn set_class_as(
        &self,
        account: AccountId,
        class: CapacityClass,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<StatusChange>, SetStatusError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        // The grant is the identity's, so it is decided before the account
        // is read, a repeat of the current class included (#186).
        if scope.is_some_and(|scope| !scope.grants(class)) {
            return Err(SetStatusError::ClassNotGranted);
        }
        let (republished, before, held) = {
            let mut inner = self.lock();
            let record = inner
                .accounts
                .get(&account)
                .ok_or(SetStatusError::UnknownAccount)?;
            if authority == AdminAuthority::Provisioner
                && record.origin != AdminAuthority::Provisioner
            {
                return Err(SetStatusError::NotProvisioned);
            }
            if scope.is_some_and(|scope| !scope.reaches(record.created_by.as_ref())) {
                return Err(SetStatusError::NotOwned);
            }
            // A closed account is terminal. Reclassifying one is meaningless,
            // and refusing costs nothing that a caller wanted.
            if record.status == AccountStatus::Closed {
                return Err(SetStatusError::AccountClosed);
            }
            // A provisioner may repeat a held class, which changes nothing,
            // but not change it.
            if authority == AdminAuthority::Provisioner
                && record.capacity_class_held
                && record.capacity_class != class
            {
                return Err(SetStatusError::OperatorHold);
            }
            let held = record.capacity_class_held || authority == AdminAuthority::Operator;
            let before = AdminState::CapacityClass {
                capacity_class: record.capacity_class,
                held: record.capacity_class_held,
            };
            let planned = plan_republish(&inner, account, Restamp::CapacityClass(class))?;
            let record = inner
                .accounts
                .get_mut(&account)
                .expect("the account was found under this same guard");
            record.capacity_class = class;
            record.capacity_class_held = held;
            (apply_republish(&mut inner, planned), before, held)
        };
        if pushes_exceed_capacity(republished.len()) {
            tracing::warn!(
                %account,
                principals = republished.len(),
                capacity = PUSH_CHANNEL_CAPACITY,
                "capacity class change emitted more pushes than the channel holds; \
                 subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(AdminReceipt::new(
            StatusChange {
                republished,
                unreadable: 0,
            },
            before,
            AdminState::CapacityClass {
                capacity_class: class,
                held,
            },
        ))
    }

    /// The one status transition, for either authority (#39). Operator
    /// writes and provisioner activations share the lock, the refusal phase
    /// and the republication, so the hold is checked at the same point the
    /// write is made.
    fn set_status_as(
        &self,
        account: AccountId,
        status: AccountStatus,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<StatusChange>, SetStatusError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        // One lock for both records. The inherent `publish_snapshot` takes the
        // lock itself, so it cannot be reused here: the whole point is that no
        // observer sees the ledger moved and the snapshots not.
        let (republished, before, set_by) = {
            let mut inner = self.lock();
            // Phase 1, read-only: every refusal happens before anything moves.
            let record = inner
                .accounts
                .get(&account)
                .ok_or(SetStatusError::UnknownAccount)?;
            if authority == AdminAuthority::Provisioner
                && record.origin != AdminAuthority::Provisioner
            {
                return Err(SetStatusError::NotProvisioned);
            }
            if scope.is_some_and(|scope| !scope.reaches(record.created_by.as_ref())) {
                return Err(SetStatusError::NotOwned);
            }
            if record.status == AccountStatus::Closed && status != AccountStatus::Closed {
                return Err(SetStatusError::AccountClosed);
            }
            if authority == AdminAuthority::Provisioner
                && record.status != status
                && record.status_set_by == AdminAuthority::Operator
            {
                return Err(SetStatusError::OperatorHold);
            }
            // A provisioner repeating an activation changes nothing, not even
            // the author: an operator who reactivated keeps that authorship.
            let set_by = if authority == AdminAuthority::Provisioner && record.status == status {
                record.status_set_by
            } else {
                authority
            };
            // Phase 2, still read-only: plan every snapshot write, so a
            // generation overflow surfaces here rather than after the ledger
            // has already moved. Writing the ledger first and failing here
            // would leave the account suspended with Active snapshots -- the
            // divergence INVARIANTS.md GL-22 forbids, in the very backend that
            // serves as its reference.
            let before = AdminState::Status {
                status: record.status,
                set_by: record.status_set_by,
            };
            let planned = plan_republish(&inner, account, Restamp::Status(status))?;
            // Phase 3: apply. Nothing below this line can fail.
            let record = inner
                .accounts
                .get_mut(&account)
                .expect("the account was found under this same guard");
            record.status = status;
            record.status_set_by = set_by;
            (apply_republish(&mut inner, planned), before, set_by)
        };
        // Outside the guard: `push_to_subscribers` must not run under it, and
        // a subscriber must never observe a push for a transition that is
        // still mid-flight.
        if pushes_exceed_capacity(republished.len()) {
            tracing::warn!(
                %account,
                principals = republished.len(),
                capacity = PUSH_CHANNEL_CAPACITY,
                "status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        let planned_pushes = republished;
        let republished = planned_pushes.len();
        for (principal, snapshot) in planned_pushes {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(AdminReceipt::new(
            StatusChange {
                republished,
                // This backend holds validated snapshots rather than encoded ones,
                // so there is nothing here that can fail to decode.
                unreadable: 0,
            },
            before,
            AdminState::Status { status, set_by },
        ))
    }

    /// Add balance to an existing account (top-up).
    pub fn deposit(&self, account: AccountId, units: CostUnits) -> Result<(), AllocateError> {
        self.deposit_audited(account, units)
            .map(|receipt| receipt.outcome)
    }

    /// [`AdminStore::roll_due_periods`] in one critical section: the whole
    /// page crosses, or none of it.
    fn roll_page(&self, now: Timestamp, limit: NonZeroUsize) -> Result<RolloverBatch, StoreError> {
        let mut inner = self.lock();
        // Choose *which* accounts this bounded batch rolls before rolling any,
        // oldest period first, exactly as `DUE_PERIODS_SQL` does with
        // `ORDER BY period_start_us LIMIT $3`.
        //
        // Iterating `accounts` directly and breaking at `limit` selected by
        // hash order, so with more accounts due than one batch can take, two
        // runs over identical state rolled different accounts — and a different
        // set again from the backend this one is the reference for (GL-100). The
        // drain loop means every due account is rolled eventually, so this was
        // not a ledger defect; it was an unbounded-in-principle wait for any
        // particular account, and a divergence no test could see.
        //
        // The account id breaks ties so the order is total. PostgreSQL leaves
        // equal `period_start_us` rows in an arbitrary order; being stricter
        // than the contract is safe, and being unpredictable is what this
        // avoids.
        //
        // The boundary test and the crossing happen under one lock, which is
        // what makes two passes racing a boundary produce one roll. The
        // reference backend gets that from the mutex; PostgreSQL gets it from
        // a row lock over the same comparison.
        //
        // An account the ledger cannot fund is set apart here, before the
        // limit, so it never takes a place in a batch from one that can cross.
        let mut due: Vec<DueAccount> = Vec::new();
        let mut refused: Vec<(Timestamp, AccountId)> = Vec::new();
        #[allow(
            clippy::disallowed_methods,
            reason = "both lists are sorted below before any limit is applied, so the batch's membership is a function of the stored state"
        )]
        for (account_id, record) in &inner.accounts {
            let Some(schedule) = record.schedule else {
                continue;
            };
            // A billing cycle has no calendar: it is due when its open period
            // has ended, and crossing it deposits nothing (#186). The period
            // closes at its own end, which is after its start.
            let Some(boundary) = schedule.period.start_of(now) else {
                if let Some(end) = record.billing_period_end.filter(|end| *end <= now) {
                    due.push(DueAccount {
                        order: (true, end, *account_id),
                        boundary: end,
                        allowance: CostUnits::ZERO,
                        funding: record.funding,
                        closes_billing_period: true,
                    });
                }
                continue;
            };
            if boundary <= record.period_start {
                continue;
            }
            let order = (false, record.period_start, *account_id);
            // One allowance, not one per missed boundary: an account left
            // unrolled for two months is entitled to what it has now, not to a
            // backlog.
            match record.funding.deposit(schedule.allowance) {
                Some(funding) => due.push(DueAccount {
                    order,
                    boundary,
                    allowance: schedule.allowance,
                    funding,
                    closes_billing_period: false,
                }),
                None => refused.push((record.period_start, *account_id)),
            }
        }
        due.sort_unstable_by_key(|account| account.order);
        due.truncate(limit.get());

        // Planned, validated, then applied, as `ingest` and
        // `reclaim_expired_batch` are, so a call that fails moves no account.
        // `PostgresStore` crosses its page in one statement, so it too moves
        // the whole page or none of it.
        let mut page = Vec::with_capacity(due.len());
        for account in due {
            let (_, _, account_id) = account.order;
            let record = inner
                .accounts
                .get(&account_id)
                .expect("the due set was taken from this map under the same lock");
            let expired = record.balance.allowance;
            // Only deposited allowance expires, and each unit once, so this
            // refuses only a ledger that is already corrupt.
            let total_expired = record
                .expired
                .checked_add(expired)
                .ok_or_else(|| StoreError(format!("expiry overflow for account {account_id}")))?;
            page.push((
                (record.period_start, account_id),
                RolledAccount {
                    account_id,
                    deposited: account.allowance,
                    expired,
                },
                (
                    account_id,
                    account.boundary,
                    account.funding,
                    total_expired,
                    account.closes_billing_period,
                ),
            ));
        }
        // Selected in sweep order, reported oldest period start first, the
        // account id breaking ties: the order `PostgresStore` reports its page
        // in, whatever kinds of crossing it holds (#186).
        page.sort_unstable_by_key(|(key, _, _)| *key);
        let (rolled, planned): (Vec<_>, Vec<_>) = page
            .into_iter()
            .map(|(_, rolled, plan)| (rolled, plan))
            .unzip();
        let mut batch = RolloverBatch::try_new(rolled, limit)?;
        // The batch that ends a drain names the refused, so a drain sees each
        // once.
        if !batch.is_saturated() {
            refused.sort_unstable();
            batch = batch.refusing(refused.into_iter().map(|(_, account)| account).collect());
        }

        for (rolled, (account_id, boundary, funding, total_expired, closes_billing_period)) in
            batch.rolled().iter().zip(planned)
        {
            let record = inner
                .accounts
                .get_mut(&account_id)
                .expect("planned from this map under the same lock");
            record.funding = funding;
            record.expired = total_expired;
            record.balance.allowance = rolled.deposited;
            record.period_start = boundary;
            if closes_billing_period {
                record.billing_period_end = None;
            }
        }
        Ok(batch)
    }

    fn deposit_audited(
        &self,
        account: AccountId,
        units: CostUnits,
    ) -> Result<AdminReceipt<()>, AllocateError> {
        let mut inner = self.lock();
        let record = inner
            .accounts
            .get_mut(&account)
            .ok_or(AllocateError::UnknownAccount)?;
        // Every sum is computed before any lands, the rule `acquire` states
        // and `set_account_status` splits into plan/apply. Assigning as they
        // were computed left the ledger permanently short when a later one
        // overflowed: the top-up balance never exceeds the funding total, so
        // the funding side reaches the ceiling first, and a refused top-up on
        // a fully-spent account still credited `balance` (GL-57).
        // `PostgresStore` moves both columns in one statement, where an
        // overflow aborts it and nothing moves.
        // A manual deposit is a top-up: it survives a period boundary, which
        // is the documented default (GL-97). An allowance only ever arrives
        // through `roll_period`.
        let topup = record
            .balance
            .topup
            .checked_add(units)
            .ok_or(AllocateError::BalanceOverflow)?;
        let funding = record
            .funding
            .deposit(units)
            .ok_or(AllocateError::BalanceOverflow)?;
        let before = AdminState::Funding {
            topup: record.balance.topup,
            deposited: record.funding.deposited(),
        };
        record.balance.topup = topup;
        record.funding = funding;
        Ok(AdminReceipt::new(
            (),
            before,
            AdminState::Funding {
                topup,
                deposited: funding.deposited(),
            },
        ))
    }

    /// Bind (or replace) a principal's compiled snapshot and push it to
    /// subscribers. Generation-monotonic: a replayed or reordered publish
    /// carrying an older (or equal) generation is a no-op — matching the
    /// Postgres backend, which enforces the same rule in its upsert (review
    /// finding GL-5's backend-divergence note).
    pub fn publish_snapshot(
        &self,
        principal: Principal,
        snapshot: PublishableSnapshot,
    ) -> Result<(), PublishSnapshotError> {
        let published = {
            let mut inner = self.lock();
            publish_locked(&mut inner, principal, snapshot, AdminAuthority::Operator)?
                .operators()?
        };
        if let Some(snapshot) = published {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(())
    }

    /// Broadcast a control-plane change. No receivers is not a failure — a
    /// pull via `snapshot()` still observes it — but how many instances the
    /// push actually reached is the difference between "propagated in
    /// milliseconds" and "propagated at the next refresh interval", so it is
    /// reported rather than discarded.
    fn push_to_subscribers(&self, push: SnapshotPush) {
        let principal = push.principal;
        let subscribers = self.push.send(push).unwrap_or(0);
        tracing::debug!(
            %principal,
            subscribers,
            "snapshot pushed to subscribers"
        );
    }

    /// Tombstone a principal's live snapshot at its current generation and push
    /// the revocation to subscribers. A principal with no snapshot, or one already
    /// tombstoned, is left unchanged and nothing is pushed.
    ///
    /// Test/bootstrap convenience beside [`AdminStore::remove_snapshot`], which
    /// also returns the audit receipt.
    pub fn remove_snapshot(&self, principal: Principal) {
        self.remove_snapshot_audited(principal);
    }

    fn remove_snapshot_audited(&self, principal: Principal) -> AdminReceipt<()> {
        let receipt = {
            let mut inner = self.lock();
            hold_withdrawn_policy(&mut inner, principal);
            remove_locked(&mut inner, principal)
        };
        self.announce_removal(principal, &receipt);
        receipt
    }

    /// Push a tombstone only when the removal changed something.
    fn announce_removal(&self, principal: Principal, receipt: &AdminReceipt<()>) {
        if receipt.before != receipt.after
            && let AdminState::Snapshot { generation, .. } = receipt.after
        {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Revoked { generation },
            });
        }
    }

    // ---- reconciliation / test surface -------------------------------

    /// The sums are recomputed from the lease records every time. The index
    /// narrows *which* records are read (GL-23) and is never the source of the
    /// numbers: this function exists to catch ledger bugs, and one that read a
    /// running total maintained by the same writers that might be wrong could
    /// not catch them.
    #[must_use]
    pub fn conservation(&self, account: AccountId) -> Option<Conservation> {
        let inner = self.lock();
        let record = inner.accounts.get(&account)?;
        let mut active_grants = CostUnits::ZERO;
        let mut active_used = CostUnits::ZERO;
        for lease in inner.leases.active_of(account) {
            active_grants = active_grants
                .checked_add(lease.granted)
                .expect("grant sum overflow");
            active_used = active_used
                .checked_add(lease.used)
                .expect("used sum overflow");
        }
        Some(Conservation {
            deposited: record.funding.deposited(),
            overage_recorded: record.funding.overage_recorded(),
            restored: record.funding.restored(),
            balance: record.balance.total(),
            active_lease_grants: active_grants,
            settled_usage: record
                .usage_recorded
                .checked_sub(active_used)
                .expect("active usage never exceeds recorded usage"),
            settlement_loss: record.settlement_loss,
            expired: record.expired,
        })
    }

    /// Every usage unit accepted for `account`: on active and settled leases, and
    /// as overage. Zero for an unknown account.
    #[must_use]
    pub fn usage_recorded(&self, account: AccountId) -> CostUnits {
        self.lock()
            .accounts
            .get(&account)
            .map(|a| a.usage_recorded)
            .unwrap_or(CostUnits::ZERO)
    }

    /// The event this store settled for `request_id`, if it settled one.
    ///
    /// The reference implementation keeps whole events — the idempotency map
    /// is keyed by request and holds the value — so this reads back what was
    /// actually billed rather than a projection of it. `PostgresStore` keeps
    /// only the columns it needs and has no equivalent, which is why a
    /// backend-parity assertion on a stored field reads that backend's column
    /// directly instead.
    ///
    /// Exists for inspection and tests, beside [`usage_recorded`]. It is not
    /// part of `UsageSink`: no request-path code reads settled events back.
    ///
    /// [`usage_recorded`]: MemoryStore::usage_recorded
    #[must_use]
    pub fn settled_event(&self, request_id: tollgate_core::RequestId) -> Option<UsageEvent> {
        self.lock().usage.get(&request_id).copied()
    }

    /// `account`'s spendable balance, allowance plus top-up, excluding units out on
    /// lease. Zero for an unknown account.
    #[must_use]
    pub fn balance(&self, account: AccountId) -> CostUnits {
        self.lock()
            .accounts
            .get(&account)
            .map(|a| a.balance.total())
            .unwrap_or(CostUnits::ZERO)
    }

    /// Lease records examined by the sweep and by `conservation` since this
    /// store was created. The bound GL-23 claims is about work, so only a count
    /// of records actually looked at can witness it.
    #[cfg(test)]
    fn leases_examined(&self) -> usize {
        self.lock().leases.examined()
    }

    /// What this backend is currently holding — see [`StoredRecords`], and the
    /// module docs for why two of the three only ever climb.
    #[must_use]
    pub fn stored_records(&self) -> StoredRecords {
        let inner = self.lock();
        StoredRecords {
            credential_activity: inner.credential_activity.len(),
            usage_events: inner.usage.len(),
            leases: inner.leases.len(),
            active_leases: inner.leases.active_len(),
        }
    }
}

/// The part of a settled lease's `unspent` that returns to *spendable*
/// balance.
///
/// Not always all of it: the allowance half of a lease funded by a period that
/// has since closed expires instead of coming back (GL-97, and
/// [`credit_settlement`], which applies the same rule). A caller sizing a
/// grant against the credit it is about to make must ask this rather than
/// assume `unspent`.
fn spendable_credit(
    record: &AccountRecord,
    funding: Drawn,
    period_start: Timestamp,
    unspent: CostUnits,
) -> CostUnits {
    if allowance_lapsed(record, period_start) {
        funding.from_topup.min(unspent)
    } else {
        unspent
    }
}

/// A validated release, decided before anything moves.
///
/// The reference backend holds one mutex where the SQL backend holds a
/// transaction, so it has nothing to roll back: every way an operation can
/// refuse is established here, and applying is infallible. That is what makes
/// a consolidation all-or-nothing in both backends for the same reason rather
/// than by coincidence.
struct ReleasePlan {
    account_id: AccountId,
    funding: Drawn,
    period_start: Timestamp,
    unspent: CostUnits,
    loss: CostUnits,
}

/// A validated grant, decided before anything moves. See [`ReleasePlan`].
struct GrantPlan {
    granted: CostUnits,
    fencing_token: FencingToken,
    next_fence: u64,
    next_lease_id: u128,
}

fn plan_release(
    inner: &Inner,
    policy: &GrantPolicy,
    lease_id: LeaseId,
    fencing_token: FencingToken,
    unspent: CostUnits,
    now: Timestamp,
) -> Result<ReleasePlan, AllocateError> {
    let lease = inner
        .leases
        .get(lease_id)
        .ok_or(AllocateError::UnknownLease)?;
    if lease.fencing_token != fencing_token {
        return Err(AllocateError::Fenced);
    }
    // A lease that lapsed before the release arrived settles by expiry
    // reclaim instead; the late releaser is told, not silently absorbed.
    // Releases are accepted through the grace window: a holder shutting down
    // slowly may reach here after `expires_at` but before the sweep settles
    // the lease. Only a settled (or grace-exhausted) lease refuses.
    if !lease.is_active()
        || policy
            .reclaim_cutoff(now)
            .is_some_and(|cutoff| lease.expires_at <= cutoff)
    {
        return Err(AllocateError::LeaseNotActive);
    }
    // granted = used + unspent + loss; a claim that doesn't fit is a client
    // accounting bug. The loss is *provisional*: usage events for this lease
    // that were committed but not yet flushed at release time still fit in the
    // gap and convert loss back into billed usage when they arrive (see
    // `ingest`).
    let spent_plus_unspent = lease
        .used
        .checked_add(unspent)
        .ok_or(AllocateError::InvalidRelease)?;
    let loss = lease
        .granted
        .checked_sub(spent_plus_unspent)
        .ok_or(AllocateError::InvalidRelease)?;
    Ok(ReleasePlan {
        account_id: lease.account_id,
        funding: lease.funding,
        period_start: lease.period_start,
        unspent,
        loss,
    })
}

fn apply_release(inner: &mut Inner, lease_id: LeaseId, plan: &ReleasePlan) {
    assert!(
        inner
            .leases
            .settle(lease_id, Settled::Released, plan.unspent),
        "the plan validated this lease as active under this same lock"
    );
    let record = inner
        .accounts
        .get_mut(&plan.account_id)
        .expect("lease account exists");
    credit_settlement(record, plan.funding, plan.period_start, plan.unspent);
    record.settlement_loss = record
        .settlement_loss
        .checked_add(plan.loss)
        .expect("loss overflow");
}

/// Size one grant against `account`'s balance.
///
/// `incoming` is units this same operation is about to credit to this same
/// account — a consolidation's returned tail. It counts twice, and
/// deliberately: as part of the balance the policy sizes against, and as the
/// floor that answer may not fall below, so the exchange can grow a holding or
/// leave it alone but never shrink it (see [`LeaseAllocator::consolidate`]).
/// A plain acquire credits nothing and passes zero, leaving the policy's
/// answer exactly as it was.
fn plan_grant(
    inner: &Inner,
    policy: &GrantPolicy,
    account: AccountId,
    requested: CostUnits,
    incoming: CostUnits,
    needed: CostUnits,
    attest_refusal: bool,
) -> Result<GrantPlan, AllocateError> {
    let next_lease_id = inner
        .next_lease_id
        .checked_add(1)
        .ok_or_else(|| AllocateError::Storage(StoreError("lease id overflow".into())))?;
    let record = inner
        .accounts
        .get(&account)
        .ok_or(AllocateError::UnknownAccount)?;
    if record.status != AccountStatus::Active {
        return Err(AllocateError::AccountInactive);
    }
    let balance = record
        .balance
        .total()
        .checked_add(incoming)
        .ok_or_else(|| AllocateError::Storage(StoreError("account balance overflow".into())))?;
    // The floor and demand are applied to the policy's answer, never to the
    // balance test: an account with nothing left still refuses, and both are
    // capped by the balance `incoming` is part of, so they can only re-select
    // capacity the account demonstrably has.
    let granted = policy
        .consolidation_grant(requested, balance, incoming, needed)
        .ok_or_else(|| {
            // A refused consolidation's settlement never applies. Attest
            // only where that settlement would not itself have removed
            // funding, the same rule the SQL backend needs because its
            // transaction has already applied the settlement it rolls back.
            if requested.is_zero() || !attest_refusal {
                return AllocateError::InsufficientBalance;
            }
            funding_refusal(record.budget_view().shortfall())
        })?;
    let next_fence = record
        .next_fence
        .checked_add(1)
        .ok_or_else(|| AllocateError::Storage(StoreError("fencing token overflow".into())))?;
    Ok(GrantPlan {
        granted,
        fencing_token: FencingToken(record.next_fence),
        next_fence,
        next_lease_id,
    })
}

/// The refusal a ledger with nothing allocatable attests: exhaustion when no
/// funding remains, otherwise how much remains in other leases.
fn funding_refusal(evidence: tollgate_core::BalanceShortfall) -> AllocateError {
    match evidence.exhaustion() {
        Some(exhausted) => AllocateError::BalanceExhausted(exhausted),
        None => AllocateError::BalanceInsufficient(evidence),
    }
}

/// Read after every half of the exchange has applied: the evidence must
/// describe the ledger the grant committed into, settlement loss included.
fn allocation(inner: &Inner, grant: LeaseGrant) -> Allocation {
    let funding = inner
        .accounts
        .get(&grant.account_id)
        .expect("a granted account exists")
        .budget_view()
        .shortfall();
    Allocation {
        grant,
        funding: Some(funding),
    }
}

fn apply_grant(
    inner: &mut Inner,
    account: AccountId,
    plan: GrantPlan,
    expires_at: Timestamp,
) -> LeaseGrant {
    let record = inner
        .accounts
        .get_mut(&account)
        .expect("the plan validated this account under this same lock");
    // Allowance first, and the split travels with the lease so settlement
    // returns each half where it came from (GL-97).
    let drawn = record
        .balance
        .take(plan.granted)
        .expect("grant never exceeds the balance the plan sized it against");
    let period_start = record.period_start;
    record.next_fence = plan.next_fence;

    inner.next_lease_id = plan.next_lease_id;
    let lease_id = LeaseId(plan.next_lease_id);
    inner.leases.open(
        lease_id,
        LeaseRecord::opened(account, plan.fencing_token, plan.granted, expires_at)
            .funded_by(drawn, period_start),
    );
    LeaseGrant {
        lease_id,
        account_id: account,
        fencing_token: plan.fencing_token,
        units: plan.granted,
        expires_at,
    }
}

#[async_trait]
impl crate::shares::ShareAllocator for MemoryStore {
    async fn claim_shares(
        &self,
        holder: tollgate_core::HolderId,
        claims: &[crate::shares::ShareClaim],
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Vec<crate::shares::ShareOutcome>, crate::shares::ShareError> {
        use crate::shares::{ShareAnswer, ShareError, ShareOutcome};

        // Every refusal is decided before any record moves.
        crate::shares::validate_claims(claims)?;
        let expires_at = self.grant_expiry(ttl, now).map_err(|error| match error {
            AllocateError::Storage(error) => ShareError::Storage(error),
            _ => ShareError::InvalidTtl,
        })?;
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.shares.prune(self.policy.reclaim_cutoff(now));
        Ok(claims
            .iter()
            .map(|claim| {
                let fleet = inner
                    .accounts
                    .get(&claim.account)
                    .filter(|record| record.status != AccountStatus::Closed)
                    .and_then(|record| Some((record.limits?, record.limits_revision)))
                    .filter(|(limits, _)| limits.scope() == tollgate_core::LimitScope::Fleet);
                let answer = match fleet {
                    Some((limits, revision)) => ShareAnswer::Granted(
                        inner
                            .shares
                            .claim(limits, revision, holder, claim, expires_at, now),
                    ),
                    None => {
                        inner.shares.forget(claim.account, holder);
                        ShareAnswer::Unshared
                    }
                };
                ShareOutcome {
                    account: claim.account,
                    answer,
                }
            })
            .collect())
    }

    async fn release_shares(
        &self,
        holder: tollgate_core::HolderId,
    ) -> Result<(), crate::shares::ShareError> {
        self.lock().shares.release(holder);
        Ok(())
    }
}

#[async_trait]
impl LeaseAllocator for MemoryStore {
    async fn acquire(
        &self,
        account: AccountId,
        requested: CostUnits,
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Allocation, AllocateError> {
        let expires_at = self.grant_expiry(ttl, now)?;
        let mut inner = self.lock();
        let plan = plan_grant(
            &inner,
            &self.policy,
            account,
            requested,
            CostUnits::ZERO,
            CostUnits::ZERO,
            true,
        )?;
        let grant = apply_grant(&mut inner, account, plan, expires_at);
        Ok(allocation(&inner, grant))
    }

    async fn release(
        &self,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        unspent: CostUnits,
        now: Timestamp,
    ) -> Result<(), AllocateError> {
        let mut inner = self.lock();
        let plan = plan_release(&inner, &self.policy, lease_id, fencing_token, unspent, now)?;
        apply_release(&mut inner, lease_id, &plan);
        Ok(())
    }

    async fn consolidate(
        &self,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        unspent: CostUnits,
        requested: CostUnits,
        needed: CostUnits,
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Allocation, AllocateError> {
        let expires_at = self.grant_expiry(ttl, now)?;
        let mut inner = self.lock();
        // Both halves are planned before either is applied. The reference
        // backend has no rollback, so a grant that refuses after the release
        // had already moved units would settle a lease it cannot replace —
        // which is the one failure this operation exists to prevent, arriving
        // by a different door.
        let release = plan_release(&inner, &self.policy, lease_id, fencing_token, unspent, now)?;
        let account = release.account_id;
        let record = inner
            .accounts
            .get(&account)
            .ok_or(AllocateError::UnknownAccount)?;
        // Not `unspent`: the allowance half of a lease funded by a closed
        // period expires rather than returning, so the grant is sized against
        // what the credit will actually restore (GL-97).
        let restored = spendable_credit(record, release.funding, release.period_start, unspent);
        let preserves_funding = release.loss.is_zero() && restored == unspent;
        let grant = plan_grant(
            &inner,
            &self.policy,
            account,
            requested,
            restored,
            needed,
            preserves_funding,
        )?;

        apply_release(&mut inner, lease_id, &release);
        let grant = apply_grant(&mut inner, account, grant, expires_at);
        Ok(allocation(&inner, grant))
    }

    async fn reclaim_expired_batch(
        &self,
        now: Timestamp,
        limit: NonZeroUsize,
    ) -> Result<ReclaimBatch, ReclaimError> {
        let mut inner = self.lock();
        // Walks the active index, oldest expiry first, and stops at the first
        // lease that is not yet due — so the cost is what is being reclaimed,
        // not what the process has ever leased (GL-23).
        let expired = inner
            .leases
            .reclaimable(self.policy.reclaim_cutoff(now), limit.get());
        // Planned, validated, then applied. `ReclaimBatch::try_new` is the
        // last fallible step, and running it after a loop that had already
        // settled leases and credited balances would return `Err` over a
        // ledger that had moved. Unreachable while `reclaimable` respects the
        // limit, but the structure is the defect, and it is one refactor away
        // from being reachable (GL-57).
        let mut reclaimed = Vec::with_capacity(expired.len());
        // A holder that never released cannot prove any unit unspent: its
        // lease accepted commits until `usable_until`, and whatever it had
        // committed but not flushed died with it. So a sweep settles the lease
        // as a release claiming nothing would: no credit, and the remainder
        // recorded as provisional settlement loss (GL-136). Usage that arrives
        // later still fits in that gap and converts loss into billed usage
        // (see `ingest`), which is how a holder that outlived an outage is
        // billed rather than dropped.
        for &lease_id in &expired {
            let lease = inner.leases.get(lease_id).expect("just listed");
            let forfeited = lease
                .granted
                .checked_sub(lease.used)
                .expect("usage never exceeds grant");
            reclaimed.push(ReclaimedLease {
                lease_id,
                account_id: lease.account_id,
                forfeited,
            });
        }
        let batch =
            ReclaimBatch::try_new(reclaimed, limit).map_err(ReclaimError::nothing_committed)?;

        for entry in batch.reclaimed() {
            assert!(
                inner
                    .leases
                    .settle(entry.lease_id, Settled::Expired, CostUnits::ZERO),
                "reclaimable only yields active leases"
            );
            let record = inner
                .accounts
                .get_mut(&entry.account_id)
                .expect("lease account exists");
            record.settlement_loss = record
                .settlement_loss
                .checked_add(entry.forfeited)
                .expect("loss overflow");
        }
        // One line per sweep rather than one per batch: a drain calls this
        // until a batch comes back unsaturated, and that last call carries the
        // post-sweep numbers.
        if batch.reclaimed().len() < limit.get() {
            let held = StoredRecords {
                credential_activity: inner.credential_activity.len(),
                usage_events: inner.usage.len(),
                leases: inner.leases.len(),
                active_leases: inner.leases.active_len(),
            };
            tracing::debug!(
                credential_activity = held.credential_activity,
                usage_events = held.usage_events,
                leases = held.leases,
                active_leases = held.active_leases,
                "memory store holdings; usage events and settled leases are never reclaimed"
            );
        }
        Ok(batch)
    }
}

/// Insert a snapshot under a guard the caller already holds, returning what
/// to push once the guard is released.
///
/// Splitting the locked work from the push is what lets a caller hold one
/// guard across its own checks and this insert. `push_to_subscribers` must not
/// run under the lock, and a subscriber must never observe a push for a
/// publication that is still mid-flight — so the value to push comes back out
/// instead of being sent from in here.
///
/// Generation-monotonic: a replayed or reordered publish carrying an older or
/// equal generation is a no-op, and returns `None` because there is nothing to
/// announce.
/// A snapshot write's outcome for its author (#186): written (`None` when the
/// generation made it a no-op), or refused because a provisioner asked to
/// replace a record an operator wrote.
enum Authored<T> {
    Written(T),
    Held,
}

impl<T> Authored<T> {
    /// An operator's write is never held. A `Held` here means the hold logic
    /// refused its own caller, which is reported rather than unwrapped.
    fn operators(self) -> Result<T, StoreError> {
        match self {
            Authored::Written(value) => Ok(value),
            Authored::Held => Err(StoreError(
                "an operator's snapshot write was refused by the operator hold".into(),
            )),
        }
    }
}

fn publish_locked(
    inner: &mut Inner,
    principal: Principal,
    snapshot: PublishableSnapshot,
    author: AdminAuthority,
) -> Result<Authored<Option<PublishableSnapshot>>, PublishSnapshotError> {
    publish_locked_as(inner, principal, snapshot, author, false)
}

/// [`publish_locked`], allocating the generation when `allocate_generation`
/// says so: the stored snapshot or tombstone's plus one, else 1. Allocation
/// follows every refusal, the hold and the ledger comparisons included, which
/// is where `PostgresStore` allocates, so the two answer the same refusal
/// first (#186).
fn publish_locked_as(
    inner: &mut Inner,
    principal: Principal,
    snapshot: PublishableSnapshot,
    author: AdminAuthority,
    allocate_generation: bool,
) -> Result<Authored<Option<PublishableSnapshot>>, PublishSnapshotError> {
    if let Some(key_id) = snapshot.key_id
        && !inner.keys.get(&key_id).is_some_and(|stored| {
            stored.record.principal == principal && stored.record.account_id == snapshot.account_id
        })
    {
        return Err(PublishSnapshotError::CredentialMismatch { key_id });
    }
    // Stating no credential, a snapshot must still name the account of the
    // one stating its principal, so a policy's account is always its
    // credential's, the one a provisioner's write is checked against (#186).
    if snapshot.key_id.is_none()
        && let Some(stored) = credentials_of(inner, principal)
            .next()
            .and_then(|key| inner.keys.get(&key))
        && stored.record.account_id != snapshot.account_id
    {
        return Err(PublishSnapshotError::CredentialMismatch {
            key_id: stored.record.key_id,
        });
    }
    // A snapshot published ahead of its account could state anything, and
    // creating the account later would leave it contradicting the ledger.
    let record =
        inner
            .accounts
            .get(&snapshot.account_id)
            .ok_or(PublishSnapshotError::UnknownAccount {
                account_id: snapshot.account_id,
            })?;
    // The hold before the ledger comparisons, where `PostgresStore` reads it:
    // a provisioner writing a held account's credential policy is refused for
    // that, whatever else is wrong with its snapshot (#186).
    if author == AdminAuthority::Provisioner && record.key_policy_held {
        return Ok(Authored::Held);
    }
    if record.status != snapshot.status {
        return Err(PublishSnapshotError::StatusMismatch {
            ledger: record.status,
            submitted: snapshot.status,
        });
    }
    if record.capacity_class != snapshot.capacity_class {
        return Err(PublishSnapshotError::CapacityClassMismatch {
            ledger: record.capacity_class,
            submitted: snapshot.capacity_class,
        });
    }
    let view = record.budget_view();
    let submitted = snapshot.limits.account_limits();
    let revision = match record.limits {
        Some(ledger) if ledger != submitted => {
            return Err(PublishSnapshotError::AccountLimitsMismatch { ledger, submitted });
        }
        Some(_) => record.limits_revision,
        None => 1,
    };
    let snapshot = if allocate_generation {
        let previous = inner
            .snapshots
            .get(&principal)
            .map_or(0, |s| s.generation().0);
        let next = previous
            .checked_add(1)
            .ok_or_else(|| StoreError("snapshot generation overflow".into()))?;
        snapshot.restamped(snapshot.status, Generation(next))
    } else {
        snapshot
    };
    if let Some(existing) = inner.snapshots.get(&principal)
        && existing.generation() >= snapshot.generation
    {
        return Ok(Authored::Written(None));
    }
    // The store stamps the budget view; a publisher cannot supply one (GL-97).
    // Done here rather than at each caller so the two publication entry points
    // cannot drift, and under the same lock as the write so the number
    // published is the ledger as of that write. Overwriting always, because a
    // snapshot arrives here having crossed a wire, where nothing stops a
    // publisher putting a balance in the JSON.
    // The limits are the ones just compared, so stamping their revision
    // cannot make the snapshot unpublishable.
    let snapshot = snapshot
        .relimited(submitted, revision, snapshot.generation)
        .map_err(|e| StoreError(format!("account limits refused their own snapshot: {e}")))?
        .with_budget(Some(view));
    // The first publication written for an account sets its limits.
    if let Some(record) = inner.accounts.get_mut(&snapshot.account_id) {
        record.limits = Some(submitted);
        record.limits_revision = revision;
    }
    // An operator's holds the credential policies of the account behind the
    // principal, if it has a credential (#186).
    if author == AdminAuthority::Operator {
        hold_principal_account(inner, principal);
    }
    inner
        .snapshots
        .insert(principal, SnapshotRecord::Present(snapshot.clone()));
    Ok(Authored::Written(Some(snapshot)))
}

/// Tombstone a live snapshot, keeping its generation as the watermark, and
/// report the predecessor and result under the caller's guard.
fn remove_locked(inner: &mut Inner, principal: Principal) -> AdminReceipt<()> {
    let before = snapshot_audit(inner.snapshots.get(&principal));
    if let Some(SnapshotRecord::Present(snapshot)) = inner.snapshots.get(&principal) {
        let generation = snapshot.generation;
        inner
            .snapshots
            .insert(principal, SnapshotRecord::Revoked(generation));
    }
    AdminReceipt::new((), before, snapshot_audit(inner.snapshots.get(&principal)))
}

/// Whether `scope` may administer `account`'s credentials: a provisioner
/// created the account (#39), and this identity, or the owner of unattributed
/// accounts, is its recorded creator (#187).
fn provisioner_reaches(
    inner: &Inner,
    account: AccountId,
    scope: &ProvisionerScope,
) -> Result<(), KeySnapshotError> {
    let record = inner
        .accounts
        .get(&account)
        .ok_or(KeySnapshotError::UnknownCredential)?;
    if record.origin != AdminAuthority::Provisioner {
        return Err(KeySnapshotError::NotProvisioned);
    }
    if !scope.reaches(record.created_by.as_ref()) {
        return Err(KeySnapshotError::NotOwned);
    }
    Ok(())
}

/// An operator withdrawing `principal`'s policy through the principal route,
/// a withdrawn one again included, holds the credential policies of the
/// account behind the principal, as the key route does (#186), whatever
/// account a policy written before the binding was enforced names.
/// Withdrawing a policy that never existed records nothing.
fn hold_withdrawn_policy(inner: &mut Inner, principal: Principal) {
    if inner.snapshots.contains_key(&principal) {
        hold_principal_account(inner, principal);
    }
}

/// Hold the credential policies of the account whose credential states
/// `principal` (#186). That is the account a provisioner's key-route write is
/// checked against, and it never changes: a credential is never deleted, and
/// no two state one principal. A principal with no credential has no policy a
/// provisioner can write, so nothing is held: the server mints every
/// credential, so none is issued later for a principal an operator chose.
fn hold_principal_account(inner: &mut Inner, principal: Principal) {
    let account = credentials_of(inner, principal)
        .next()
        .and_then(|key| inner.keys.get(&key))
        .map(|stored| stored.record.account_id);
    if let Some(record) = account.and_then(|account| inner.accounts.get_mut(&account)) {
        record.key_policy_held = true;
    }
}

/// Resolve `account`'s credential `key` to its stored record under the
/// caller's guard: the principal never leaves the store (GL-143).
fn account_key(
    inner: &Inner,
    account: AccountId,
    key: KeyId,
) -> Result<&StoredKey, KeySnapshotError> {
    inner
        .keys
        .get(&key)
        .filter(|stored| stored.record.account_id == account)
        .ok_or(KeySnapshotError::UnknownCredential)
}

/// Which account-owned fact a republication is carrying.
///
/// The two operator actions — a status change and a capacity-class change —
/// differ only in the field they compare and set. Everything that makes the
/// republication *safe* is identical: the two-phase overflow check, the
/// tombstone skip, the already-at-target skip, and the deterministic ordering.
/// Writing that twice is how the two would drift, and the half that drifted
/// would be the half nobody was looking at.
#[derive(Debug, Clone, Copy)]
enum Restamp {
    Status(AccountStatus),
    CapacityClass(CapacityClass),
}

impl Restamp {
    /// Whether this snapshot already carries the target, and so must not be
    /// rewritten — that is what makes a repeated call converge.
    fn already_applied(self, snapshot: &tollgate_core::AccountSnapshot) -> bool {
        match self {
            Restamp::Status(status) => snapshot.status == status,
            Restamp::CapacityClass(class) => snapshot.capacity_class == class,
        }
    }

    fn apply(self, snapshot: &PublishableSnapshot, generation: Generation) -> PublishableSnapshot {
        match self {
            Restamp::Status(status) => snapshot.restamped(status, generation),
            Restamp::CapacityClass(class) => snapshot.reclassified(class, generation),
        }
    }
}

/// Plan the re-stamping of every live snapshot of `account`, under a lock the
/// caller already holds. Mutates nothing: the caller applies
/// the plan only once every fallible step has succeeded.
///
/// **Two-phase on purpose.** Every new generation is computed, and every
/// overflow surfaced, *before* a single record is touched. A loop that
/// mutated as it went would leave an account half-republished behind a `u64`
/// overflow — one ledger status, two different snapshot statuses — which is
/// precisely the divergence GL-51 exists to abolish, reintroduced in the
/// backend that serves as the executable reference.
///
/// Tombstones are skipped: `snapshot: None` is a revoked principal, and
/// republishing it would resurrect it (INVARIANTS.md GL-15). Note this backend
/// skips them because the tombstone has *lost* its account attribution, while
/// PostgreSQL skips them by `deleted = FALSE` with the JSON still present —
/// different mechanisms, identical behaviour, which is what the mirrored
/// tests pin.
///
/// Rows already at the target are left alone, so a repeated call converges
/// and bumps no generation.
///
/// Returned sorted by principal so both backends emit pushes in the same
/// order and a mirrored test need not assert on incidental ordering.
fn plan_republish(
    inner: &Inner,
    account: AccountId,
    restamp: Restamp,
) -> Result<Vec<(Principal, PublishableSnapshot)>, SetStatusError> {
    let mut planned = Vec::new();
    for (principal, record) in &inner.snapshots {
        // Revoked principals are skipped: republishing one would resurrect it,
        // which INVARIANTS.md GL-15 forbids.
        let SnapshotRecord::Present(snapshot) = record else {
            continue;
        };
        if snapshot.account_id != account || restamp.already_applied(snapshot) {
            continue;
        }
        let generation = snapshot
            .generation
            .0
            .checked_add(1)
            .map(Generation)
            .ok_or_else(|| {
                SetStatusError::Storage(StoreError("snapshot generation overflow".into()))
            })?;
        // The restamped snapshot carries the new generation; the plan does not
        // carry a second copy of it (GL-54).
        planned.push((*principal, restamp.apply(snapshot, generation)));
    }
    planned.sort_unstable_by_key(|(principal, _)| *principal);
    Ok(planned)
}

/// Plan every live snapshot of `account` carrying `limits` at `revision`,
/// under a lock the caller already holds. Mutates nothing, for the reason
/// [`plan_republish`] does not.
fn plan_relimit(
    inner: &Inner,
    account: AccountId,
    limits: AccountLimits,
    revision: u32,
) -> Result<Vec<(Principal, PublishableSnapshot)>, SetLimitsError> {
    #[allow(
        clippy::disallowed_methods,
        reason = "the plan is sorted below, and the refusal names the lowest principal"
    )]
    let mut live: Vec<_> = inner
        .snapshots
        .iter()
        .filter_map(|(principal, record)| match record {
            SnapshotRecord::Present(snapshot) if snapshot.account_id == account => {
                Some((*principal, snapshot))
            }
            _ => None,
        })
        .collect();
    live.sort_unstable_by_key(|(principal, _)| *principal);
    live.into_iter()
        .map(|(principal, snapshot)| {
            let generation = snapshot
                .generation
                .0
                .checked_add(1)
                .map(Generation)
                .ok_or_else(|| StoreError("snapshot generation overflow".into()))?;
            let relimited = snapshot
                .relimited(limits, revision, generation)
                .map_err(|error| SetLimitsError::Unpublishable { principal, error })?;
            Ok((principal, relimited))
        })
        .collect()
}

/// Apply a plan from [`plan_republish`]. Infallible by construction: every
/// value it writes was computed and checked before the first mutation, which
/// is what keeps the ledger and the snapshots from parting company when a
/// generation is about to overflow.
fn apply_republish(
    inner: &mut Inner,
    planned: Vec<(Principal, PublishableSnapshot)>,
) -> Vec<(Principal, PublishableSnapshot)> {
    let mut pushes = Vec::with_capacity(planned.len());
    for (principal, snapshot) in planned {
        inner
            .snapshots
            .insert(principal, SnapshotRecord::Present(snapshot.clone()));
        pushes.push((principal, snapshot));
    }
    pushes
}

#[async_trait]
impl StoreHealth for MemoryStore {
    async fn ping(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

#[async_trait]
impl AdminStore for MemoryStore {
    async fn create_account(
        &self,
        config: AccountConfig,
    ) -> Result<crate::AdminReceipt<()>, CreateAccountError> {
        self.create_account_audited(config, AdminAuthority::Operator, None)
    }

    async fn create_provisioned_account(
        &self,
        account: AccountId,
        creator: ProvisionerIdentity,
    ) -> Result<crate::AdminReceipt<()>, CreateAccountError> {
        self.create_account_audited(
            AccountConfig {
                account_id: account,
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Suspended,
                capacity_class: CapacityClass::BestEffort,
            },
            AdminAuthority::Provisioner,
            Some(creator),
        )
    }

    async fn deposit(
        &self,
        account: AccountId,
        units: CostUnits,
    ) -> Result<crate::AdminReceipt<()>, AllocateError> {
        self.deposit_audited(account, units)
    }

    async fn set_budget_schedule(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
    ) -> Result<crate::AdminReceipt<()>, BudgetError> {
        self.set_budget_as(account, schedule, now, None)
    }

    async fn set_provisioned_budget_schedule(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<()>, BudgetError> {
        self.set_budget_as(account, schedule, now, Some(scope))
    }

    async fn roll_due_periods(
        &self,
        now: Timestamp,
        limit: NonZeroUsize,
    ) -> Result<RolloverBatch, RolloverError> {
        // One guard, and every write after the last fallible step, so a call
        // that fails has committed nothing.
        self.roll_page(now, limit)
            .map_err(|source| RolloverError::nothing_committed(limit, source))
    }

    async fn start_billing_period(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        self.start_period_as(account, start, now, None)
    }

    async fn start_provisioned_billing_period(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        self.start_period_as(account, start, now, Some(scope))
    }

    async fn set_account_status(
        &self,
        account: AccountId,
        status: AccountStatus,
    ) -> Result<crate::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_status_as(account, status, None)
    }

    async fn activate_provisioned(
        &self,
        account: AccountId,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_status_as(account, AccountStatus::Active, Some(scope))
    }

    async fn set_account_limits(
        &self,
        account: AccountId,
        limits: AccountLimits,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        self.set_limits_as(account, limits, None)
    }

    async fn set_provisioned_account_limits(
        &self,
        account: AccountId,
        limits: AccountLimits,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        self.set_limits_as(account, limits, Some(scope))
    }

    async fn set_capacity_class(
        &self,
        account: AccountId,
        class: CapacityClass,
    ) -> Result<crate::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_class_as(account, class, None)
    }

    async fn set_provisioned_capacity_class(
        &self,
        account: AccountId,
        class: CapacityClass,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_class_as(account, class, Some(scope))
    }

    async fn publish_snapshot(
        &self,
        principal: Principal,
        snapshot: PublishableSnapshot,
    ) -> Result<crate::AdminReceipt<()>, PublishSnapshotError> {
        // One guard for the check and the write. Releasing it between them
        // left a window `set_account_status` could run through entirely: a
        // publish that passed the status check, a suspension that restamped
        // every snapshot then existing, and finally the insert of a principal
        // `plan_republish` never saw — because it did not exist yet. The
        // ledger said suspended, that principal's live snapshot said active,
        // and it kept being admitted until someone repeated the transition.
        // That is GL-51's defect reintroduced in the backend that serves as
        // INVARIANTS.md GL-22's reference. `PostgresStore` holds `FOR SHARE` on
        // the account row across the same pair, which `set_account_status`'s
        // `FOR UPDATE` serialises against.
        let (published, before, after) = {
            let mut inner = self.lock();
            let before = snapshot_audit(inner.snapshots.get(&principal));
            let published =
                publish_locked(&mut inner, principal, snapshot, AdminAuthority::Operator)?
                    .operators()?;
            (
                published,
                before,
                snapshot_audit(inner.snapshots.get(&principal)),
            )
        };
        if let Some(snapshot) = published {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(snapshot),
            });
        }
        Ok(AdminReceipt::new((), before, after))
    }

    async fn credit_usage(
        &self,
        account: AccountId,
        request_id: RequestId,
        note: &CreditNote,
        now: Timestamp,
    ) -> Result<crate::AdminReceipt<CreditOutcome>, CreditError> {
        // One guard over the whole decision and its application: concurrent
        // calls for one event apply exactly one.
        let mut inner = self.lock();
        let event = charge_of(&inner, account, request_id)?;
        let before = credits_audit(&inner.accounts[&account]);
        if let Some(credit) = inner.credits.get(&request_id) {
            let outcome = CreditOutcome {
                credit: credit.clone(),
                applied: false,
            };
            return Ok(AdminReceipt::new(outcome, before, before));
        }
        // Planned first, applied second; nothing below the plan can fail.
        let plan = plan_credit(&inner, &event)?;
        let credit = apply_credit(&mut inner, &event, plan, note, now);
        let after = credits_audit(&inner.accounts[&account]);
        let outcome = CreditOutcome {
            credit,
            applied: true,
        };
        Ok(AdminReceipt::new(outcome, before, after))
    }

    async fn restore_forfeited(
        &self,
        account: AccountId,
        scope: ForfeitScope,
        note: &CreditNote,
        limit: NonZeroUsize,
        now: Timestamp,
    ) -> Result<crate::AdminReceipt<RestoreOutcome>, RestoreError> {
        // One guard over the decision and its application.
        let mut inner = self.lock();
        let before = forfeit_audit(
            inner
                .accounts
                .get(&account)
                .ok_or(RestoreError::UnknownAccount)?,
        );
        let (leases, more) = match scope {
            ForfeitScope::Lease(lease_id) => {
                let lease = inner
                    .leases
                    .get(lease_id)
                    .ok_or(RestoreError::UnknownLease)?;
                if lease.account_id != account {
                    return Err(RestoreError::OtherAccount);
                }
                if let Some(earlier) = inner.restorations.get(&lease_id) {
                    let outcome = RestoreOutcome {
                        leases: vec![RestoredLease {
                            restoration: earlier.clone(),
                            applied: false,
                        }],
                        more: false,
                    };
                    return Ok(AdminReceipt::new(outcome, before, before));
                }
                if !lease.is_forfeited() {
                    return Err(RestoreError::NotReclaimed);
                }
                if lease.unaccounted().is_some_and(CostUnits::is_zero) {
                    return Err(RestoreError::NothingForfeited);
                }
                (vec![lease_id], false)
            }
            ForfeitScope::ExpiredBefore(cutoff) => {
                // Already oldest first: the index is ordered by expiry.
                let mut due: Vec<(Timestamp, LeaseId)> = inner
                    .leases
                    .forfeited_of(account)
                    .filter(|(id, lease)| {
                        lease.expires_at < cutoff
                            && !inner.restorations.contains_key(id)
                            && lease.unaccounted() != Some(CostUnits::ZERO)
                    })
                    .map(|(id, lease)| (lease.expires_at, id))
                    .collect();
                let more = due.len() > limit.get();
                due.truncate(limit.get());
                (due.into_iter().map(|(_, id)| id).collect(), more)
            }
        };
        let restored = restore_all(&mut inner, account, &leases, note, now)?;
        let after = forfeit_audit(&inner.accounts[&account]);
        let outcome = RestoreOutcome {
            leases: restored
                .into_iter()
                .map(|restoration| RestoredLease {
                    restoration,
                    applied: true,
                })
                .collect(),
            more,
        };
        Ok(AdminReceipt::new(outcome, before, after))
    }

    async fn recorded_charge(
        &self,
        account: AccountId,
        request_id: RequestId,
    ) -> Result<RecordedCharge, CreditError> {
        let inner = self.lock();
        let event = charge_of(&inner, account, request_id)?;
        Ok(RecordedCharge {
            request_id,
            account_id: account,
            units: event.units,
            // The precision every backend keeps.
            occurred_at: crate::clock::timestamp_from_micros(event.occurred_at.as_microsecond())
                .expect("truncating a valid Timestamp to microseconds stays representable"),
            lease_id: event.source.lease_id(),
            policy_revision: event.policy_revision,
            key_id: event.key_id,
            failure: event.failure,
            credit: inner.credits.get(&request_id).cloned(),
        })
    }

    async fn account_view(&self, account: AccountId) -> Result<Option<AccountView>, StoreError> {
        // One guard over status, schedule and the funding equation. Reading
        // them separately could straddle a rollover or a status change and
        // describe a state this account was never in.
        let inner = self.lock();
        account_view_locked(&inner, account)
    }

    async fn remove_snapshot(
        &self,
        principal: Principal,
    ) -> Result<crate::AdminReceipt<()>, StoreError> {
        Ok(self.remove_snapshot_audited(principal))
    }
}

#[async_trait]
impl SnapshotSource for MemoryStore {
    async fn snapshot(&self, principal: Principal) -> Result<SnapshotResolution, StoreError> {
        let inner = self.lock();
        Ok(match inner.snapshots.get(&principal) {
            Some(SnapshotRecord::Present(snapshot)) => {
                // The stored authorization, with the ledger as it is now: the
                // view stamped at publication is stale after any spend, and
                // spend publishes nothing (GL-77).
                let view = inner
                    .accounts
                    .get(&snapshot.account_id)
                    .map(AccountRecord::budget_view);
                SnapshotResolution::Present(if snapshot.budget == view {
                    snapshot.clone()
                } else {
                    snapshot.with_budget(view)
                })
            }
            Some(SnapshotRecord::Revoked(generation)) => SnapshotResolution::Revoked {
                generation: *generation,
            },
            None => SnapshotResolution::Unknown,
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<SnapshotPush> {
        self.push.subscribe()
    }

    /// Tombstones included: a revoked principal is one an instance must keep
    /// tracking so it keeps *knowing* about the revocation. Dropping it from
    /// the catalogue would make it indistinguishable from a principal that
    /// never existed, which is the resurrection INVARIANTS.md GL-15 forbids.
    async fn principals(&self) -> Result<Option<Vec<Principal>>, StoreError> {
        // Sorted, because the catalogue is an output and `snapshots` is a
        // `HashMap`: returning its iteration order would make this call's
        // result depend on the hash seed rather than on the stored state, and
        // differ run to run. `PostgresStore` already answers
        // `ORDER BY principal`, so the reference backend was the one diverging
        // (GL-100). The suite's assertion sorted before comparing, which is how
        // it stayed invisible.
        #[allow(
            clippy::disallowed_methods,
            reason = "sorted on the next line before it leaves the function, so the hash order never reaches the caller"
        )]
        let mut principals: Vec<Principal> = self.lock().snapshots.keys().copied().collect();
        principals.sort_unstable_by_key(|principal| principal.0);
        Ok(Some(principals))
    }
}

#[async_trait]
impl UsageSink for MemoryStore {
    async fn ingest(
        &self,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestReport, IngestError> {
        self.record_usage(&Reporter::unnamed(), events, now)
    }

    async fn ingest_from(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        _defer_held: bool,
        now: Timestamp,
    ) -> Result<IngestOutcome, IngestError> {
        // One mutex holds every record, so there is never an account to defer.
        self.record_usage(reporter, events, now)
            .map(IngestOutcome::complete)
    }
}

impl MemoryStore {
    fn record_usage(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestReport, IngestError> {
        let mut inner = self.lock();

        // Planned first, applied second. The overage branch can fail the whole
        // batch on an accounting overflow, and returning from the middle of an
        // applying loop left every earlier event of the batch committed while
        // the caller was told the batch failed (GL-57): `UsageWriter` reads a
        // `StoreError` as an outage and retries, the replay counts the applied
        // events as duplicates, and retry accounting then describes a batch
        // that partially succeeded as a total failure. `PostgresStore` runs
        // the batch in one transaction and rolls it back, so this is the shape
        // that makes the two backends agree (INVARIANTS.md GL-7).
        //
        // The plan carries overlays rather than reading `inner` twice, because
        // events in one batch see each other: two charges against the same
        // lease consume its capacity in order, and a request id repeated
        // inside a batch is a duplicate of the earlier one.
        let mut report = IngestReport::default();
        let mut accepted: Vec<UsageEvent> = Vec::new();
        let mut lease_used: HashMap<LeaseId, CostUnits> = HashMap::new();
        let mut usage_recorded: HashMap<AccountId, CostUnits> = HashMap::new();
        let mut funding: HashMap<AccountId, Funding> = HashMap::new();
        let mut settlement_loss: HashMap<AccountId, CostUnits> = HashMap::new();
        let mut planned: HashSet<tollgate_core::RequestId> = HashSet::new();

        for event in events {
            if inner.usage.contains_key(&event.request_id) || planned.contains(&event.request_id) {
                report.duplicate += 1;
                continue;
            }
            // Overage has no lease, so it has neither a capability to verify
            // nor lease capacity to fit inside. It is recorded against the
            // account directly, moving two columns at once: `usage_recorded`,
            // so it is billed, and `overage_recorded`, so it is funded. Moving
            // only the first would break conservation by exactly these units.
            //
            // Deliberately not conditioned on the account's current
            // enforcement mode. The ledger does not carry the mode the
            // request was admitted under, and an account switched back to
            // `Strict` between admission and flush would otherwise have this
            // charge discarded — fail-open on accounting, to protect a
            // fail-closed decision that was already made correctly. The work
            // happened; it gets billed.
            let UsageSource::Leased {
                lease_id,
                fencing_token,
            } = event.source
            else {
                let Some(record) = inner.accounts.get(&event.account_id) else {
                    report.rejected += 1;
                    continue;
                };
                let recorded = *usage_recorded
                    .get(&event.account_id)
                    .unwrap_or(&record.usage_recorded);
                let funded = *funding.get(&event.account_id).unwrap_or(&record.funding);
                // Both terms must move or neither does, or the equation is
                // left open (INVARIANTS.md GL-11). A counter or funding total
                // that cannot be represented is a limit of the account's
                // monotonic columns rather than a problem with this event, so
                // it is surfaced as a store error and the whole batch fails —
                // and because nothing has been applied yet, the batch fails
                // whole.
                let (Some(next_recorded), Some(next_funded)) = (
                    recorded.checked_add(event.units),
                    funded.overage(event.units),
                ) else {
                    // Refused, not unavailable: a monotonic column that cannot
                    // absorb these units will not absorb them on the next
                    // attempt either, so retrying this batch forever would
                    // wedge the writer behind an arithmetic fact (GL-61).
                    return Err(IngestError::Refused(StoreError(format!(
                        "overage accounting overflow for account {:#034x}: recorded usage {}, \
                         deposited {} and overage {} cannot absorb {}",
                        event.account_id.0,
                        recorded,
                        funded.deposited(),
                        funded.overage_recorded(),
                        event.units
                    ))));
                };
                usage_recorded.insert(event.account_id, next_recorded);
                funding.insert(event.account_id, next_funded);
                planned.insert(event.request_id);
                accepted.push(*event);
                report.accepted += 1;
                continue;
            };
            // Capability check: the (lease, token, account) triple must name
            // a known lease. Then the conservation check: the event must fit in
            // `granted - used - credited`. For an active lease `credited` is
            // zero (plain capacity check). For a settled lease the gap is
            // exactly the provisional settlement loss, so a straggler that
            // was committed before settlement converts loss into billed usage.
            // Expiry reclaim credits nothing (GL-136), so its whole forfeit
            // remains available to stragglers in the same way.
            let Some(lease) = inner.leases.get(lease_id) else {
                report.rejected += 1;
                continue;
            };
            if lease.fencing_token != fencing_token || lease.account_id != event.account_id {
                report.rejected += 1;
                continue;
            }
            let was_settled = !lease.is_active();
            let used = *lease_used.get(&lease_id).unwrap_or(&lease.used);
            // Consumption that cannot fit the grant is corruption: rejecting
            // the event instead would discard its charge for good.
            let committed = used.checked_add(lease.credited()).ok_or_else(|| {
                IngestError::Unavailable(StoreError(format!(
                    "lease accounting overflow for {:#034x}",
                    lease_id.0
                )))
            })?;
            let remaining = lease.granted.checked_sub(committed).ok_or_else(|| {
                IngestError::Unavailable(StoreError(format!(
                    "lease accounting exceeds grant for {:#034x}: granted {}, committed {committed}",
                    lease_id.0, lease.granted
                )))
            })?;
            if event.units > remaining {
                report.rejected += 1;
                continue;
            }
            let account_id = lease.account_id;
            let record = inner
                .accounts
                .get(&account_id)
                .expect("lease account exists");
            let recorded = *usage_recorded
                .get(&account_id)
                .unwrap_or(&record.usage_recorded);
            lease_used.insert(
                lease_id,
                used.checked_add(event.units).expect("fits within grant"),
            );
            usage_recorded.insert(
                account_id,
                recorded.checked_add(event.units).ok_or_else(|| {
                    IngestError::Refused(StoreError(format!(
                        "usage accounting overflow for account {:#034x}: recorded usage {} \
                         cannot absorb {}",
                        account_id.0, recorded, event.units
                    )))
                })?,
            );
            if was_settled {
                // The units move from provisional loss to billed usage.
                let loss = *settlement_loss
                    .get(&account_id)
                    .unwrap_or(&record.settlement_loss);
                // The grant check above admits the event only to the units its
                // lease forfeited, and the loss holds them. A loss that does
                // not is a corrupt ledger, surfaced like a lease that exceeds
                // its grant rather than panicking the writer's thread.
                let remaining = loss.checked_sub(event.units).ok_or_else(|| {
                    IngestError::Unavailable(StoreError(format!(
                        "settlement loss exceeds the account's: account {:#034x} holds {loss}, \
                         a straggler on {:#034x} converts {}",
                        account_id.0, lease_id.0, event.units
                    )))
                })?;
                settlement_loss.insert(account_id, remaining);
            }
            planned.insert(event.request_id);
            accepted.push(*event);
            report.accepted += 1;
        }

        // Attribute only the canonical accepted set. Replays were classified
        // above before their payload was trusted, and may never change history.
        let mut activity = HashMap::<KeyId, Timestamp>::new();
        let mut unattributed = 0;
        for event in &accepted {
            if let Some(key_id) = event.key_id
                && inner
                    .keys
                    .get(&key_id)
                    .is_some_and(|key| key.record.account_id == event.account_id)
            {
                let at = crate::clock::timestamp_from_micros(event.occurred_at.as_microsecond())
                    .expect("truncating a valid Timestamp to microseconds stays representable");
                activity
                    .entry(key_id)
                    .and_modify(|old| *old = (*old).max(at))
                    .or_insert(at);
            } else {
                unattributed += 1;
            }
        }
        report.unattributed = Some(unattributed);

        // Apply. Every value here was computed above, so nothing in this block
        // can fail and leave the ledger half-moved.
        for (lease_id, used) in lease_used {
            inner
                .leases
                .get_mut(lease_id)
                .expect("planned against a lease that exists")
                .used = used;
        }
        for (account_id, value) in usage_recorded {
            inner
                .accounts
                .get_mut(&account_id)
                .expect("planned against an account that exists")
                .usage_recorded = value;
        }
        for (account_id, value) in funding {
            inner
                .accounts
                .get_mut(&account_id)
                .expect("planned against an account that exists")
                .funding = value;
        }
        for (account_id, value) in settlement_loss {
            inner
                .accounts
                .get_mut(&account_id)
                .expect("planned against an account that exists")
                .settlement_loss = value;
        }
        for event in &accepted {
            inner.usage.insert(event.request_id, *event);
        }
        report.failures = credit_reported_failures(&mut inner, &accepted, reporter, now);
        for (key_id, at) in activity {
            inner
                .credential_activity
                .entry(key_id)
                .and_modify(|old| *old = (*old).max(at))
                .or_insert(at);
        }
        Ok(report)
    }
}

fn account_view_locked(
    inner: &Inner,
    account: AccountId,
) -> Result<Option<AccountView>, StoreError> {
    let Some(record) = inner.accounts.get(&account) else {
        return Ok(None);
    };
    let mut active_grants = CostUnits::ZERO;
    let mut active_used = CostUnits::ZERO;
    for lease in inner.leases.active_of(account) {
        active_grants = active_grants
            .checked_add(lease.granted)
            .ok_or_else(|| StoreError(format!("grant sum overflow for account {account}")))?;
        active_used = active_used
            .checked_add(lease.used)
            .ok_or_else(|| StoreError(format!("used sum overflow for account {account}")))?;
    }
    Ok(Some(AccountView {
        billing_period_end: record.billing_period_end,
        account_id: account,
        status: record.status,
        capacity_class: record.capacity_class,
        origin: record.origin,
        created_by: record.created_by.clone(),
        status_set_by: record.status_set_by,
        capacity_class_held: record.capacity_class_held,
        limits_held: record.limits_held,
        budget_held: record.budget_held,
        key_policy_held: record.key_policy_held,
        schedule: record.schedule,
        period_start: record.period_start,
        conservation: Conservation {
            deposited: record.funding.deposited(),
            overage_recorded: record.funding.overage_recorded(),
            restored: record.funding.restored(),
            balance: record.balance.total(),
            active_lease_grants: active_grants,
            settled_usage: record
                .usage_recorded
                .checked_sub(active_used)
                .ok_or_else(|| {
                    StoreError(format!("active usage exceeds recorded for {account}"))
                })?,
            settlement_loss: record.settlement_loss,
            expired: record.expired,
        },
        overage_forgiven: record.overage_forgiven,
    }))
}

#[async_trait]
impl KeyDirectory for MemoryStore {
    async fn account_for_principal(
        &self,
        principal: Principal,
        now: Timestamp,
    ) -> Result<Option<crate::AccountSummary>, StoreError> {
        let inner = self.lock();
        let mut live = credentials_of(&inner, principal)
            .filter(|key| inner.unrevoked_keys.contains(key))
            .map(|key| &inner.keys[&key].record)
            .filter(|record| active_at(record, now));
        let Some(record) = live.next() else {
            return Ok(None);
        };
        if live.next().is_some() {
            return Err(crate::shared_principal_error());
        }
        crate::CredentialRecord::from(record.clone()).validate()?;
        let view = account_view_locked(&inner, record.account_id)?
            .ok_or_else(|| StoreError("credential owner unavailable".into()))?;
        crate::AccountSummary::from_view(view, now)
    }

    async fn credential_activity(
        &self,
        keys: &[KeyId],
    ) -> Result<Vec<crate::CredentialActivity>, StoreError> {
        let inner = self.lock();
        Ok(keys
            .iter()
            .map(|&key_id| crate::CredentialActivity {
                key_id,
                state: if !inner.keys.contains_key(&key_id) {
                    crate::CredentialActivityState::Unknown
                } else if let Some(&last_committed_at) = inner.credential_activity.get(&key_id) {
                    crate::CredentialActivityState::Committed { last_committed_at }
                } else {
                    crate::CredentialActivityState::Unobserved
                },
            })
            .collect())
    }

    async fn insert_key(&self, record: KeyRecord) -> Result<(), KeyError> {
        let mut inner = self.lock();
        insert_key_locked(&mut inner, record).map(|receipt| receipt.outcome)
    }

    async fn revoke_key(&self, key_id: KeyId, now: Timestamp) -> Result<Revocation, KeyError> {
        self.revoke_key_audited(key_id, now)
            .await
            .map(|receipt| receipt.outcome)
    }

    async fn publish_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, false, None)
    }

    async fn publish_key_snapshot_next(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, true, None)
    }

    async fn publish_provisioned_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, true, Some(scope))
    }

    async fn remove_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
    ) -> Result<crate::AdminReceipt<()>, KeySnapshotError> {
        self.remove_key_snapshot_as(account, key, None)
    }

    async fn remove_provisioned_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<()>, KeySnapshotError> {
        self.remove_key_snapshot_as(account, key, Some(scope))
    }

    async fn revoke_key_audited(
        &self,
        key_id: KeyId,
        now: Timestamp,
    ) -> Result<crate::AdminReceipt<Revocation>, KeyError> {
        self.revoke_key_as(key_id, now, None)
    }

    async fn revoke_provisioned_key(
        &self,
        account: AccountId,
        key: KeyId,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<Revocation>, KeyError> {
        self.revoke_key_as(key, now, Some((account, scope)))
    }

    async fn issue_provisioned_key(
        &self,
        record: KeyRecord,
        max_active: NonZeroUsize,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<crate::AdminReceipt<()>, KeyError> {
        self.insert_key_within_as(record, max_active, now, Some(scope))
    }

    async fn active_keys(&self, now: Timestamp) -> Result<ActiveKeys, StoreError> {
        let inner = self.lock();
        let mut active = ActiveKeys::default();
        // Key-id order is deterministic: the projection is rebuilt from this,
        // and a backend whose output order wanders makes two instances' tables
        // differ in a way no test would reproduce.
        for record in inner
            .unrevoked_keys
            .iter()
            .map(|id| &inner.keys[id].record)
            .filter(|record| active_at(record, now))
        {
            active.offer(
                record.key_id,
                if principal_shared(&inner, record, now) {
                    Err(crate::shared_principal_error())
                } else {
                    Ok(record.clone())
                },
            );
        }
        Ok(active)
    }

    async fn account_keys(
        &self,
        account: AccountId,
        after: Option<KeyId>,
        limit: NonZeroUsize,
    ) -> Result<AccountKeyPage, KeyError> {
        crate::validate_key_page_limit(limit)?;
        let inner = self.lock();
        if !inner.accounts.contains_key(&account) {
            return Err(KeyError::UnknownAccount);
        }
        // Revoked credentials are included, so `unrevoked_keys` is not the
        // index to read here; `keys` is a `HashMap`, so the order is imposed
        // rather than inherited. Sorting before truncating is what makes the
        // page a function of the stored state instead of the hash seed — the
        // same rule `principals` follows.
        #[allow(
            clippy::disallowed_methods,
            reason = "sorted below before the page is truncated, so the hash order never reaches the caller"
        )]
        let mut summaries: Vec<KeySummary> = inner
            .keys
            .values()
            .filter(|stored| stored.record.account_id == account)
            .filter(|stored| after.is_none_or(|cursor| stored.record.key_id > cursor))
            .map(|stored| KeySummary {
                key_id: stored.record.key_id,
                not_after: stored.record.not_after,
                revoked_at: stored.revoked_at,
            })
            .collect();
        summaries.sort_unstable_by_key(|summary| summary.key_id);
        // The records are typed, so every one of them reads.
        Ok(AccountKeyPage::from_rows(
            limit,
            summaries
                .into_iter()
                .map(|summary| (summary.key_id, Ok(summary))),
            0,
        ))
    }

    async fn insert_key_within(
        &self,
        record: KeyRecord,
        max_active: NonZeroUsize,
        now: Timestamp,
    ) -> Result<(), KeyError> {
        self.insert_key_within_audited(record, max_active, now)
            .await
            .map(|receipt| receipt.outcome)
    }

    async fn insert_key_within_audited(
        &self,
        record: KeyRecord,
        max_active: NonZeroUsize,
        now: Timestamp,
    ) -> Result<crate::AdminReceipt<()>, KeyError> {
        self.insert_key_within_as(record, max_active, now, None)
    }
}

impl MemoryStore {
    /// Bounded issuance for either caller, a provisioner's scope checked under
    /// the same guard as the count and the write (#39, #187).
    fn insert_key_within_as(
        &self,
        record: KeyRecord,
        max_active: NonZeroUsize,
        now: Timestamp,
        scope: Option<&ProvisionerScope>,
    ) -> Result<crate::AdminReceipt<()>, KeyError> {
        // A record that could never verify is refused before the ledger is
        // asked anything, as `PostgresStore` refuses it (INVARIANTS.md 34).
        require_verifiable(&record)?;
        // One guard across the count and the write. That is the whole point of
        // the method: releasing it between them would let two issuers each see
        // room for one more and both take it.
        let mut inner = self.lock();
        // Identity is decided *before* the bound, and the order is load-bearing.
        // A caller that lost the response resends the same `key_id`; by then
        // its own successful write may have filled the bound, and answering
        // `ActiveKeyLimit` would tell it to retire a credential when what
        // actually happened is that its first call worked. `AlreadyExists` is
        // both the true answer and the one that makes the retry safe (GL-121).
        let Some(account) = inner.accounts.get(&record.account_id) else {
            return Err(KeyError::UnknownAccount);
        };
        if let Some(scope) = scope {
            if account.origin != AdminAuthority::Provisioner {
                return Err(KeyError::NotProvisioned);
            }
            if !scope.reaches(account.created_by.as_ref()) {
                return Err(KeyError::NotOwned);
            }
        }
        if inner.keys.contains_key(&record.key_id)
            || credentials_of(&inner, record.principal).next().is_some()
        {
            return Err(KeyError::AlreadyExists);
        }
        #[allow(
            clippy::disallowed_methods,
            reason = "counts live credentials; a count does not depend on the order they are counted in"
        )]
        let live = inner
            .keys
            .values()
            .filter(|stored| stored.record.account_id == record.account_id)
            .filter(|stored| {
                KeySummary {
                    key_id: stored.record.key_id,
                    not_after: stored.record.not_after,
                    revoked_at: stored.revoked_at,
                }
                .is_live(now)
            })
            .count();
        if live >= max_active.get() {
            return Err(KeyError::ActiveKeyLimit { limit: max_active });
        }
        insert_key_locked(&mut inner, record)
    }
}

/// Whether the record's principal is the one its digest names.
fn require_verifiable(record: &KeyRecord) -> Result<(), KeyError> {
    crate::CredentialRecord::from(record.clone())
        .validate()
        .map_err(|_| KeyError::PrincipalMismatch)
}

/// The credential write both [`KeyDirectory::insert_key`] and
/// [`KeyDirectory::insert_key_within`] perform, with the guard already held.
///
/// Shared rather than copied so the bounded path cannot drift from the
/// unbounded one on what it validates — and taken by `&mut Inner` so it
/// *cannot* acquire a lock, which is what makes the caller's guard span the
/// count and the write.
fn insert_key_locked(
    inner: &mut Inner,
    record: KeyRecord,
) -> Result<crate::AdminReceipt<()>, KeyError> {
    require_verifiable(&record)?;
    if !inner.accounts.contains_key(&record.account_id) {
        return Err(KeyError::UnknownAccount);
    }
    // Never destructive, for the reason `create_account` is not: an
    // overwrite would retire a live credential without saying so, and the
    // digest it replaced is unrecoverable.
    if inner.keys.contains_key(&record.key_id) {
        return Err(KeyError::AlreadyExists);
    }
    // Two credentials cannot share a principal. That value is the identity
    // admission decides with, so a collision would make one account's
    // revocation withdraw another's credential. At 128 bits of HMAC output
    // it means secret reuse or corruption rather than chance, and the
    // stored backend enforces it with a UNIQUE index — this is the
    // reference implementation of the same rule.
    if credentials_of(inner, record.principal).next().is_some() {
        return Err(KeyError::AlreadyExists);
    }
    let revision = next_credential_revision(inner.credential_revision)?;
    inner
        .key_principals
        .insert((record.principal, record.key_id));
    inner.unrevoked_keys.insert(record.key_id);
    let after = AdminState::Credential {
        account_id: record.account_id,
        key_id: record.key_id,
        revoked: false,
    };
    inner.keys.insert(
        record.key_id,
        StoredKey {
            record,
            revoked_at: None,
        },
    );
    inner.credential_revision = revision;
    Ok(crate::AdminReceipt::new((), AdminState::Absent, after))
}

/// Expiry is decided by the store rather than by each reader, so every backend
/// answers "active" the same way and a projection cannot disagree with the
/// ledger about which credentials are live. The full `Timestamp` is compared:
/// truncating either side can change an exclusive expiry boundary or the proof
/// sent to a verifier.
fn active_at(record: &KeyRecord, now: Timestamp) -> bool {
    record.not_after.is_none_or(|not_after| now < not_after)
}

/// The stored credentials stating `principal`.
fn credentials_of(inner: &Inner, principal: Principal) -> impl Iterator<Item = KeyId> {
    inner
        .key_principals
        .range((principal, KeyId(0))..=(principal, KeyId(u128::MAX)))
        .map(|&(_, key_id)| key_id)
}

/// Whether another credential active at `now` states `record`'s principal.
fn principal_shared(inner: &Inner, record: &KeyRecord, now: Timestamp) -> bool {
    credentials_of(inner, record.principal)
        .filter(|&other| other != record.key_id)
        .any(|other| {
            inner.unrevoked_keys.contains(&other) && active_at(&inner.keys[&other].record, now)
        })
}

fn next_credential_revision(revision: u64) -> Result<u64, KeyError> {
    revision
        .checked_add(1)
        .filter(|next| *next <= crate::MAX_KEY_REVISION)
        .ok_or_else(|| KeyError::Storage(StoreError("credential revision exhausted".into())))
}

#[async_trait]
impl crate::KeySource for MemoryStore {
    async fn active_keys_page(
        &self,
        now: Timestamp,
        after: Option<KeyId>,
        limit: NonZeroUsize,
    ) -> Result<crate::KeyPage, StoreError> {
        use std::ops::Bound::{Excluded, Unbounded};
        crate::validate_key_page_limit(limit)?;
        let inner = self.lock();
        let lower = after.map_or(Unbounded, Excluded);
        let mut page = crate::KeyPageBuilder::new(after, limit);
        for record in inner
            .unrevoked_keys
            .range((lower, Unbounded))
            .map(|id| &inner.keys[id].record)
            .filter(|record| active_at(record, now))
        {
            let offered = if principal_shared(&inner, record, now) {
                Err(crate::shared_principal_error())
            } else {
                Ok(record.clone().into())
            };
            if !page.offer(record.key_id, offered) {
                break;
            }
        }
        page.finish(inner.credential_revision, now, 0)
    }
}

fn snapshot_audit(record: Option<&SnapshotRecord>) -> AdminState {
    match record {
        None => AdminState::Absent,
        Some(SnapshotRecord::Present(snapshot)) => AdminState::Snapshot {
            generation: snapshot.generation,
            revoked: false,
        },
        Some(SnapshotRecord::Revoked(generation)) => AdminState::Snapshot {
            generation: *generation,
            revoked: true,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[tokio::test]
    async fn credential_revision_overflow_preserves_records_and_both_indexes() {
        use crate::KeySource;
        let store = store_with(100);
        let record = |id: u128| {
            let mut digest = [0; 32];
            digest[..16].copy_from_slice(&id.to_be_bytes());
            KeyRecord {
                key_id: KeyId(id),
                account_id: ACCOUNT,
                principal: Principal(id),
                digest,
                not_after: None,
            }
        };
        store.insert_key(record(1)).await.unwrap();
        store.inner.lock().unwrap().credential_revision = crate::MAX_KEY_REVISION - 1;
        store.insert_key(record(2)).await.unwrap();
        assert!(matches!(
            store.insert_key(record(3)).await,
            Err(KeyError::Storage(_))
        ));
        assert!(matches!(
            store.revoke_key(KeyId(1), t(100)).await,
            Err(KeyError::Storage(_))
        ));
        let page = store
            .active_keys_page(t(100), None, crate::DEFAULT_KEY_PAGE_LIMIT)
            .await
            .unwrap();
        assert_eq!(page.revision(), crate::MAX_KEY_REVISION);
        assert_eq!(
            page.records().iter().map(|k| k.key_id).collect::<Vec<_>>(),
            vec![KeyId(1), KeyId(2)]
        );
        store.inner.lock().unwrap().credential_revision = 2;
        store.insert_key(record(3)).await.unwrap(); // failure left no duplicate-principal index entry
    }

    const ACCOUNT: AccountId = AccountId(1);
    const TTL: SignedDuration = SignedDuration::from_secs(60);

    fn t(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    /// Grants exactly what is asked for, so a test can open a precise number
    /// of leases without the default policy's halving getting in the way.
    fn exact_grants() -> GrantPolicy {
        GrantPolicy {
            shrink_divisor: 1,
            min_grant: CostUnits(1),
            max_ttl: SignedDuration::from_secs(300),
            reclaim_grace: SignedDuration::ZERO,
        }
    }

    fn store_with(balance: u64) -> Arc<MemoryStore> {
        let store = MemoryStore::new(exact_grants()).expect("policy is valid");
        store.create_account(AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(balance),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        });
        store
    }

    /// Move `account`'s ledger as a compensating credit of `units` to its
    /// top-up bucket would, with no charge behind it, to state a total at the
    /// funding ceiling.
    fn credit_ledger(store: &MemoryStore, units: u64) {
        let mut inner = store.lock();
        let record = inner.accounts.get_mut(&ACCOUNT).expect("the account");
        record.funding = record
            .funding
            .restore(CostUnits(units))
            .expect("the credit fits");
        record.balance.topup = record
            .balance
            .topup
            .checked_add(CostUnits(units))
            .expect("the balance fits");
    }

    fn overage(request: u128, units: u64) -> UsageEvent {
        UsageEvent::new(
            tollgate_core::RequestId(request),
            ACCOUNT,
            UsageSource::Overage,
            CostUnits(units),
            t(1),
            tollgate_core::PolicyRevision::UNSTATED,
            None,
        )
    }

    /// A straggler converts forfeited units from provisional loss to billed
    /// usage, so the loss must hold them. A ledger whose loss does not is
    /// corrupt, and is reported as one rather than taken down with it: the
    /// batch is refused whole, with nothing recorded, as for a lease that
    /// exceeds its grant.
    #[tokio::test]
    async fn a_straggler_the_settlement_loss_cannot_hold_fails_the_batch_whole() {
        let store = store_with(100);
        let lease = store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
            .await
            .expect("funded")
            .grant;
        store.reclaim_expired(t(120)).await.expect("reclaimed");
        store
            .inner
            .lock()
            .unwrap()
            .accounts
            .get_mut(&ACCOUNT)
            .expect("the account")
            .settlement_loss = CostUnits::ZERO;
        let straggler = UsageEvent::new(
            tollgate_core::RequestId(1),
            ACCOUNT,
            UsageSource::Leased {
                lease_id: lease.lease_id,
                fencing_token: lease.fencing_token,
            },
            CostUnits(10),
            t(1),
            tollgate_core::PolicyRevision::UNSTATED,
            None,
        );
        let refused = store.ingest(&[straggler], t(121)).await;
        assert!(
            matches!(refused, Err(IngestError::Unavailable(_))),
            "{refused:?}"
        );
        assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);
    }

    /// #98: restored units are funding on every path that derives one — the
    /// reconciliation view, the operator read, the budget an instance is told
    /// and the evidence a grant carries.
    #[tokio::test]
    async fn restored_units_are_funding_on_every_read() {
        let store = store_with(100);
        let lease = store
            .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
            .await
            .expect("funded")
            .grant;
        let event = UsageEvent::new(
            tollgate_core::RequestId(1),
            ACCOUNT,
            UsageSource::Leased {
                lease_id: lease.lease_id,
                fencing_token: lease.fencing_token,
            },
            CostUnits(100),
            t(1),
            tollgate_core::PolicyRevision::UNSTATED,
            None,
        );
        store.ingest(&[event], t(1)).await.expect("accepted");
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits::ZERO, t(2))
            .await
            .expect("released");
        assert!(matches!(
            store.acquire(ACCOUNT, CostUnits(1), TTL, t(3)).await,
            Err(AllocateError::BalanceExhausted(_))
        ));

        credit_ledger(&store, 30);

        let ledger = store.conservation(ACCOUNT).expect("the account");
        assert_eq!(ledger.restored, CostUnits(30));
        assert_eq!(ledger.settled_usage, CostUnits(100));
        assert!(ledger.holds(), "{ledger:?}");
        let view = AdminStore::account_view(&*store, ACCOUNT)
            .await
            .expect("readable")
            .expect("the account");
        assert_eq!(view.conservation, ledger);
        assert_eq!(view.overage_forgiven, CostUnits::ZERO);
        let budget = store.lock().accounts[&ACCOUNT].budget_view();
        assert_eq!(budget.balance, CostUnits(30));
        assert_eq!(budget.consumed, Some(CostUnits(100)));
        let allocation = store
            .acquire(ACCOUNT, CostUnits(10), TTL, t(4))
            .await
            .expect("the restored units fund a grant");
        assert_eq!(
            allocation.funding.expect("evidence").remaining,
            CostUnits(30)
        );
    }

    /// The operator read reports forgiven overage as the ledger holds it, and
    /// forgiveness takes no part in the funding equation.
    #[tokio::test]
    async fn forgiven_overage_is_reported_outside_the_funding_equation() {
        let store = store_with(100);
        store
            .ingest(&[overage(1, 40)], t(1))
            .await
            .expect("accepted");
        let before = store.conservation(ACCOUNT).expect("the account");
        store
            .lock()
            .accounts
            .get_mut(&ACCOUNT)
            .expect("the account")
            .overage_forgiven = CostUnits(15);

        let view = AdminStore::account_view(&*store, ACCOUNT)
            .await
            .expect("readable")
            .expect("the account");
        assert_eq!(view.overage_forgiven, CostUnits(15));
        assert_eq!(view.conservation, before);
        assert!(view.conservation.holds());
    }

    /// #98 and #110: the restored term counts toward the funding ceiling, so
    /// every writer of the other two refuses what would not fit beside it.
    #[tokio::test]
    async fn restored_units_count_toward_the_funding_ceiling() {
        let store = store_with(u64::MAX - 100);
        credit_ledger(&store, 90);
        AdminStore::set_budget_schedule(
            &*store,
            ACCOUNT,
            Some(BudgetSchedule::monthly(CostUnits(11))),
            jiff::Timestamp::UNIX_EPOCH,
        )
        .await
        .expect("scheduled");
        let before = store.conservation(ACCOUNT).expect("the account");

        assert_eq!(
            store.deposit(ACCOUNT, CostUnits(11)),
            Err(AllocateError::BalanceOverflow)
        );
        assert!(matches!(
            store.ingest(&[overage(1, 11)], t(1)).await,
            Err(IngestError::Refused(_))
        ));
        let batch = store
            .roll_due_periods(t(40 * 86_400), NonZeroUsize::new(8).unwrap())
            .await
            .expect("the account alone is refused");
        assert!(batch.is_empty());
        assert_eq!(batch.refused(), [ACCOUNT]);
        assert_eq!(store.conservation(ACCOUNT).expect("the account"), before);

        // What fits beside the restored units is still accepted, to the unit.
        store.deposit(ACCOUNT, CostUnits(10)).expect("fits exactly");
        assert!(store.conservation(ACCOUNT).expect("the account").holds());
        assert_eq!(
            store.deposit(ACCOUNT, CostUnits(1)),
            Err(AllocateError::BalanceOverflow)
        );
    }

    /// GH-113: a failed call reports exactly the crossings it committed, which
    /// here is none: the pass writes only after its last fallible step. No
    /// operation can produce a ledger whose page fails, so this corrupts one.
    #[tokio::test]
    async fn a_failed_pass_reports_exactly_the_crossings_it_committed() {
        const SECOND: AccountId = AccountId(2);
        let store = store_with(0);
        store.create_account(AccountConfig {
            account_id: SECOND,
            initial_balance: CostUnits::ZERO,
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        });
        for account in [ACCOUNT, SECOND] {
            AdminStore::set_budget_schedule(
                &*store,
                account,
                Some(BudgetSchedule::monthly(CostUnits(500))),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await
            .expect("scheduled");
        }
        let limit = NonZeroUsize::new(8).unwrap();
        let january = t(40 * 86_400);
        store
            .roll_due_periods(january, limit)
            .await
            .expect("funded");
        let expired = |units| {
            let mut inner = store.lock();
            let record = inner.accounts.get_mut(&SECOND).expect("the account");
            std::mem::replace(&mut record.expired, units)
        };
        let sound = expired(CostUnits(u64::MAX));

        let next = t(70 * 86_400);
        let error = store
            .roll_due_periods(next, limit)
            .await
            .expect_err("expiring the second allowance overflows");

        assert!(error.committed.is_empty());
        // Both accounts are still due.
        expired(sound);
        let batch = store.roll_due_periods(next, limit).await.expect("sound");
        assert_eq!(batch.len(), 2);
    }

    /// Mirrors `corrupt_lease_consumption_fails_ingest_without_rejecting` in
    /// the Postgres suite: consumption that cannot fit the grant is corruption,
    /// never a terminal rejection of the work (INVARIANTS.md 11). No operation
    /// produces such a lease, so this corrupts one.
    #[tokio::test]
    async fn corrupt_lease_consumption_fails_ingest_without_rejecting() {
        let store = store_with(1_000);
        let lease = store
            .acquire(ACCOUNT, CostUnits(500), TTL, t(0))
            .await
            .expect("funded")
            .grant;
        // Released with 100 unspent, so the lease holds a nonzero credit.
        store
            .release(lease.lease_id, lease.fencing_token, CostUnits(100), t(1))
            .await
            .expect("active");
        let events = [UsageEvent::new(
            tollgate_core::RequestId(1),
            ACCOUNT,
            UsageSource::Leased {
                lease_id: lease.lease_id,
                fencing_token: lease.fencing_token,
            },
            CostUnits(30),
            t(1),
            tollgate_core::PolicyRevision::UNSTATED,
            None,
        )];
        let set_used = |used| {
            store
                .lock()
                .leases
                .get_mut(lease.lease_id)
                .expect("the lease")
                .used = CostUnits(used);
        };

        for (used, named) in [
            (401, "lease accounting exceeds grant"),
            (u64::MAX, "lease accounting overflow"),
        ] {
            set_used(used);
            let error = store.ingest(&events, t(2)).await.unwrap_err();
            assert!(error.to_string().contains(named), "got: {error}");
            assert!(
                error.is_retryable(),
                "a repaired ledger accepts it: {error}"
            );
            assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);
        }

        // Exactly full is not corrupt: the event is the one that does not fit.
        set_used(400);
        let report = store.ingest(&events, t(3)).await.expect("sound");
        assert_eq!((report.accepted, report.rejected), (0, 1));
        set_used(0);
        let report = store.ingest(&events, t(4)).await.expect("sound");
        assert_eq!((report.accepted, report.rejected), (1, 0));
    }

    /// A ledger whose lease sums cannot be formed or subtracted answers with an
    /// error naming the discrepancy, never a view (INVARIANTS.md 11). No
    /// operation produces one, so this corrupts a sound ledger.
    #[tokio::test]
    async fn an_account_view_over_corrupt_lease_sums_is_an_error() {
        let store = store_with(1_000);
        let mut leases = Vec::new();
        for _ in 0..2 {
            leases.push(
                store
                    .acquire(ACCOUNT, CostUnits(100), TTL, t(0))
                    .await
                    .expect("funded")
                    .grant
                    .lease_id,
            );
        }
        for (granted, used, named) in [
            ([u64::MAX, 1], [0, 0], "grant sum overflow"),
            ([100, 100], [u64::MAX, 1], "used sum overflow"),
            ([100, 100], [1, 0], "active usage exceeds recorded"),
        ] {
            for ((&lease, granted), used) in leases.iter().zip(granted).zip(used) {
                let mut inner = store.lock();
                let record = inner.leases.get_mut(lease).expect("the lease");
                record.granted = CostUnits(granted);
                record.used = CostUnits(used);
            }
            let error = AdminStore::account_view(&*store, ACCOUNT)
                .await
                .expect_err(named);
            assert!(error.0.contains(named), "got: {error}");
        }
    }

    /// Build a store holding `settled` long-settled leases plus one that is
    /// due for reclaim, sweep it, and report how many lease records the sweep
    /// had to look at.
    async fn examined_by_a_sweep_past(settled: usize) -> usize {
        let store = store_with(1_000_000);
        for _ in 0..settled {
            let lease = store
                .acquire(ACCOUNT, CostUnits(1), TTL, t(0))
                .await
                .expect("funded")
                .grant;
            store
                .release(lease.lease_id, lease.fencing_token, lease.units, t(1))
                .await
                .expect("active");
        }
        let due = store
            .acquire(ACCOUNT, CostUnits(1), TTL, t(0))
            .await
            .expect("funded")
            .grant;

        let before = store.leases_examined();
        let batch = store
            .reclaim_expired_batch(t(120), NonZeroUsize::new(64).unwrap())
            .await
            .expect("sweep");
        assert_eq!(batch.len(), 1, "exactly the one expired lease is settled");
        assert_eq!(batch.reclaimed()[0].lease_id, due.lease_id);
        store.leases_examined() - before
    }

    /// GL-23's whole claim: the sweep's cost follows the live population, not
    /// what the process has ever leased. Two settled populations two orders of
    /// magnitude apart must cost the sweep the same, which is a stronger
    /// statement than any absolute constant — and the one that fails if the
    /// index is removed and the filter goes back over the whole table.
    #[tokio::test]
    async fn sweeping_examines_only_live_leases() {
        let few = examined_by_a_sweep_past(10).await;
        let many = examined_by_a_sweep_past(1_000).await;
        assert_eq!(
            few, many,
            "1,000 settled leases cost the sweep {many} record reads against \
             {few} for 10; the sweep is walking history again"
        );
        assert!(
            many <= 4,
            "one live lease should not cost {many} record reads"
        );
    }

    /// The same for the other scan. `conservation` is the ledger checker, so
    /// it stays a recomputation from the lease records — the index only
    /// narrows which records it reads.
    #[tokio::test]
    async fn conservation_examines_only_live_leases() {
        async fn examined_by_conservation_past(settled: usize) -> usize {
            let store = store_with(1_000_000);
            for _ in 0..settled {
                let lease = store
                    .acquire(ACCOUNT, CostUnits(1), TTL, t(0))
                    .await
                    .expect("funded")
                    .grant;
                store
                    .release(lease.lease_id, lease.fencing_token, lease.units, t(1))
                    .await
                    .expect("active");
            }
            let _live = store.acquire(ACCOUNT, CostUnits(5), TTL, t(0)).await;

            let before = store.leases_examined();
            let conservation = store.conservation(ACCOUNT).expect("account exists");
            assert!(
                conservation.holds(),
                "conservation violated: {conservation:?}"
            );
            assert_eq!(conservation.active_lease_grants, CostUnits(5));
            store.leases_examined() - before
        }

        let few = examined_by_conservation_past(10).await;
        let many = examined_by_conservation_past(1_000).await;
        assert_eq!(
            few, many,
            "conservation read {many} records against {few}; it is summing \
             over settled leases again"
        );
    }
}

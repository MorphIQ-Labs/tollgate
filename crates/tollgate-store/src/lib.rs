//! Storage abstraction for tollgate.
//!
//! Narrow traits separate the data plane from lifecycle authority:
//!
//! - [`LeaseAllocator`] — atomically debit an account's balance into fenced,
//!   TTL-bounded leases; settle them by release or expiry reclaim.
//! - [`SnapshotSource`] — fetch compiled account snapshots and subscribe to
//!   pushes.
//! - [`UsageSink`] — idempotent, fencing-checked batch ingest of usage
//!   events.
//! - [`KeySource`] — validated, revisioned pages of active credential digests.
//! - [`KeyDirectory`] — durable credential lifecycle; instances do not need
//!   this mutation authority.
//!
//! Every method takes `now` as an argument: the store, like the core, never
//! reads a clock. That keeps backends deterministic under test and puts the
//! clock decision in exactly one place (the client runtime / server).
//!
//! [`MemoryStore`] is the reference implementation: it exists to prove the
//! traits aren't secretly shaped like any particular database, to make the
//! correctness suite run without infrastructure, and to serve as executable
//! documentation of the settlement rules a real backend must reproduce.

#![deny(missing_docs)]

pub mod audit;
pub mod billing;
pub mod clock;
pub mod credentials;
pub mod credit;
pub mod forfeit;
mod leases;
pub mod memory;
pub mod shares;
pub mod traits;
#[cfg(feature = "wire")]
pub mod wire;

pub use audit::{
    AdminAuthority, AdminReceipt, AdminState, CreditAuthority, InvalidProvisionerIdentity,
    ProvisionerIdentity, ProvisionerScope,
};
pub use billing::{
    BillingCycle, BillingPeriod, BillingPeriodError, BillingPeriodId, BillingPeriodOutcome,
    BillingPeriodStart, InvalidBillingPeriodId, MAX_BILLING_PERIOD, MAX_BILLING_PERIOD_ID_LEN,
    MAX_STARTS_PER_CYCLE, MIN_BILLING_PERIOD, StartPlan,
};
pub use clock::{Clock, ManualClock, SystemClock};
pub use credentials::{
    CredentialRecord, CredentialSet, DEFAULT_KEY_PAGE_LIMIT, KeyPage, KeyPageBuilder, KeySource,
    MAX_KEY_PAGE_LIMIT, MAX_KEY_REVISION, UnreadableCredentials, shared_principal_error,
    validate_key_page_limit,
};
pub use credit::{
    CreditAmounts, CreditError, CreditNote, CreditOutcome, CreditSplit, CreditTextError,
    LeaseCredits, MAX_CREDIT_ACTOR_BYTES, MAX_CREDIT_REASON_BYTES, RecordedCharge, Reporter,
    UsageCredit,
};
pub use forfeit::{
    DEFAULT_RESTORE_BATCH_LIMIT, ForfeitScope, LeaseRestoration, RestoreError, RestoreOutcome,
    RestoredAmounts, RestoredLease,
};
pub use memory::{MemoryStore, StoredRecords};
pub use shares::{
    HeldShare, MAX_SEQUENCE, MAX_SHARE_CLAIMS, RateDemand, SettledClaim, ShareAllocator,
    ShareAnswer, ShareClaim, ShareDemand, ShareError, ShareGrant, ShareOutcome, SharePending,
    overtaken, settle_claim, validate_claims,
};
pub use traits::{
    AccountConfig, AccountKeyPage, AccountSummary, AccountView, ActiveKeys, AdminStore,
    AllocateError, Allocation, BudgetError, Conservation, CreateAccountError, CredentialActivity,
    CredentialActivityState, DEFAULT_RECLAIM_BATCH_LIMIT, DEFAULT_ROLLOVER_BATCH_LIMIT,
    GrantPolicy, GrantPolicyError, IngestError, IngestOutcome, IngestReport, KeyDirectory,
    KeyError, KeyRecord, KeySnapshotError, KeySummary, LeaseAllocator, MAX_INGEST_BATCH,
    PUSH_CHANNEL_CAPACITY, PublishSnapshotError, ReclaimBatch, ReclaimError, ReclaimedLease,
    ReportedFailures, Revocation, RolledAccount, RolloverBatch, RolloverError, SetLimitsError,
    SetStatusError, SnapshotPush, SnapshotResolution, SnapshotSource, StatusChange, StoreError,
    StoreHealth, UsageSink, drain_reclaim_expired, pushes_exceed_capacity,
};

// Compiles and runs the README's examples as doctests without adding them to
// the rendered documentation, so the README cannot drift from the API.
#[doc = include_str!("../README.md")]
#[cfg(doctest)]
pub struct ReadmeDoctests;

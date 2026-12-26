//! The HTTP wire contract between `tollgate-server` and `tollgate-client`'s HTTP
//! transport. One place, versioned by [`API_PREFIX`] on the server.
//!
//! Every 128-bit identifier is exactly 32 lowercase hexadecimal characters,
//! without a `0x` prefix, in both JSON strings and URL path segments. JSON
//! numbers are not portable for these values: common consumers round integers
//! above 2^53. Snapshots travel whole, cost table included — the receiving
//! instance validates them and resolves nothing again.

use std::sync::Arc;

use jiff::SignedDuration;
use serde::{Deserialize, Serialize};

use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostUnits, FencingToken, Generation,
    LeaseId, UsageEvent,
};

/// Current HTTP wire-contract prefix.
///
/// The pre-public V1 contract uses canonical textual identifiers. Keeping the
/// prefix here makes client and server select the same contract without
/// duplicating a magic string.
pub const API_PREFIX: &str = "/v1";

/// The widest a single [`UsageEvent`] serialises to, in bytes.
///
/// Measured, not estimated: every identifier at its full 32-hex width, the
/// policy revision at its full 64-hex width, both 64-bit fields at `u64::MAX`,
/// and an expanded negative year with nine fractional digits — the leased
/// form, which carries a lease id and fencing token the overage form does not.
///
/// ```text
/// {"request_id":"ff…ff","account_id":"ff…ff","source":{"Leased":
///  {"lease_id":"ff…ff","fencing_token":18446744073709551615}},
///  "units":18446744073709551615,"occurred_at":"-009999-01-02T01:59:59.999999999Z",
///  "policy_revision":"ff…ff","key_id":"ff…ff"}
/// ```
///
/// Pinned by `the_widest_usage_event_still_fits_its_declared_size`, so a field
/// added to `UsageEvent` cannot silently push a legitimate batch past the body
/// limit derived from this number.
///
/// GL-94 raised it from 268: the policy revision is fixed-width, so it costs the
/// same 85 bytes on every event whether stated or unstated. That is the price
/// of carrying it on the wire in its canonical spelling, and it is recorded
/// here rather than discovered when a maximal batch starts being refused.
/// GL-105 adds the optional key ID and includes expanded negative years and
/// nine fractional digits in the fixture. #140 adds the optional failure code:
/// measured maximum 426 bytes.
pub const MAX_USAGE_EVENT_BYTES: usize = 426;

/// The body limit `/v1/usage/ingest` is served with, in bytes.
///
/// Derived from the two constants above rather than chosen: a full batch of
/// the widest events is `MAX_INGEST_BATCH * (MAX_USAGE_EVENT_BYTES + 1)` — the
/// `+ 1` being each event's separating comma — plus `{"events":[]}`. That is
/// about 1.67 MiB, and 2 MiB still leaves room to
/// spare, so a legitimate maximal batch is never refused for want of a byte.
/// The headroom is checked by
/// `a_full_batch_of_the_widest_events_fits_the_declared_body_limit`, not
/// assumed: the next field to land here may be the one that exhausts it, and
/// this limit must then rise with it.
///
/// Declared rather than inherited. Without it the endpoint ran on axum's
/// implicit 2 MiB default, which no document stated and which the server
/// reported as malformed JSON when it bit (GL-61).
pub const MAX_INGEST_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Seven maximal u64 counters plus field names and framing. Includes the
/// reported-failure counts and a present attribution count; legacy missing/null values are shorter.
/// Pinned by the maximal acknowledgement serialization witness.
pub const MAX_INGEST_REPORT_BYTES: usize = 249;

/// The largest [`IngestResponse`], in bytes: a report that also defers a
/// full batch's worth of accounts, each 34 bytes and a comma, beside the field
/// name. Pinned by the maximal acknowledgement serialization witness.
pub const MAX_INGEST_RESPONSE_BYTES: usize =
    MAX_INGEST_REPORT_BYTES + 23 + crate::MAX_INGEST_BATCH * 35;

/// The body limit `PUT /v1/admin/snapshots/{principal}` is served with, in
/// bytes.
///
/// A published snapshot carries its whole cost table, so its worst case grows
/// with the number of priced classes rather than with any batch size. Measured
/// against that: full-width weights and per-operation permissions serialize
/// as parallel arrays at about 32 bytes per class. A hundred-thousand-class
/// catalogue is about 3.1 MiB and fits with room for the snapshot envelope. Pinned
/// by `the_snapshot_limit_admits_a_hundred_thousand_class_catalogue`. It is stated for the same
/// reason the ingest limit is — an operator publishing a large catalogue
/// should be refused by a documented number or not at all, never by an
/// undocumented default reported as bad JSON.
pub const MAX_SNAPSHOT_BODY_BYTES: usize = 4 * 1024 * 1024;

/// One complete active credential projection. Digests are fixed 32-byte arrays;
/// HMAC secrets and raw credentials are never part of this response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeysResponse {
    /// The source revision the page was read at.
    pub revision: u64,
    /// The server-clock instant active records were selected at.
    pub as_of: jiff::Timestamp,
    /// Active credentials, in strictly increasing key-id order.
    pub keys: Vec<crate::CredentialRecord>,
    /// Cursor for the next page, or `null` when this page is the last. Required:
    /// an omitted field is refused rather than read as terminal.
    #[serde(deserialize_with = "crate::credentials::required_option")]
    pub next_after: Option<tollgate_core::KeyId>,
    /// Active credentials in this page's range that the source withholds
    /// (they do not decode, or share a principal), in strictly increasing key-id
    /// order.
    /// Omitted when there are none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<tollgate_core::KeyId>,
    /// Withheld credentials whose key id does not decode either, counted on the
    /// first page. Omitted when zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unnamed_unreadable: u64,
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's predicate signature"
)]
fn is_zero(count: &u64) -> bool {
    *count == 0
}

/// Fixed-width identifiers/digest plus the widest timestamp and JSON framing.
/// `wire_limits` measures a maximal record and page against these bounds.
pub const MAX_KEY_RECORD_BYTES: usize = 264;
/// The envelope of a page that withholds nothing is 134 bytes and its first
/// record needs no comma. A page can also name a page limit's worth of withheld
/// ids, 34 bytes and a comma each, beside their field names and the widest
/// count.
pub const MAX_KEYS_BODY_BYTES: usize =
    crate::MAX_KEY_PAGE_LIMIT * (MAX_KEY_RECORD_BYTES + 1 + 35) + 133 + 57;

/// The TTL fields shared by both lease-creating requests.
///
/// Positive whole seconds through `u32::MAX` retain the original
/// `ttl_seconds` spelling. Every other positive duration carries Jiff's exact
/// duration string in `ttl`, with `ttl_seconds: 0`: a legacy server rejects
/// that sentinel instead of silently allocating a differently timed lease.
/// Upgrade servers before enabling these durations on HTTP clients.
///
/// Deserialized fields are untrusted; [`Self::duration`] validates them before
/// a handler invokes its allocator. [`Self::try_from`] refuses nonpositive caller
/// input before an HTTP request is built. Neither operation applies policy's
/// maximum TTL: that remains the allocator's decision.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct LeaseTtl {
    ttl_seconds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ttl: Option<SignedDuration>,
}

impl TryFrom<SignedDuration> for LeaseTtl {
    type Error = crate::AllocateError;

    fn try_from(ttl: SignedDuration) -> Result<Self, Self::Error> {
        if ttl <= SignedDuration::ZERO {
            return Err(crate::AllocateError::InvalidTtl);
        }
        Ok(match (u32::try_from(ttl.as_secs()), ttl.subsec_nanos()) {
            (Ok(ttl_seconds), 0) => Self {
                ttl_seconds,
                ttl: None,
            },
            _ => Self {
                ttl_seconds: 0,
                ttl: Some(ttl),
            },
        })
    }
}

impl LeaseTtl {
    /// The lease lifetime this request declares.
    ///
    /// # Errors
    ///
    /// [`AllocateError::InvalidTtl`](crate::AllocateError::InvalidTtl) when
    /// `ttl_seconds` is nonzero alongside `ttl`, or the declared duration is not
    /// strictly positive.
    pub fn duration(self) -> Result<SignedDuration, crate::AllocateError> {
        let ttl = match (self.ttl_seconds, self.ttl) {
            (0, Some(ttl)) => ttl,
            (seconds, None) => SignedDuration::from_secs(i64::from(seconds)),
            // Two nonzero declarations have no implicit precedence.
            _ => return Err(crate::AllocateError::InvalidTtl),
        };
        if ttl <= SignedDuration::ZERO {
            return Err(crate::AllocateError::InvalidTtl);
        }
        Ok(ttl)
    }
}

/// Body of `POST /v1/leases/acquire`: [`LeaseAllocator::acquire`](crate::LeaseAllocator::acquire)
/// over HTTP.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct AcquireRequest {
    /// The account to debit.
    pub account_id: AccountId,
    /// Units asked for. The grant may be smaller, per the server's [`GrantPolicy`](crate::GrantPolicy).
    pub requested: CostUnits,
    /// Requested lease lifetime, flattened into this object. The server clamps it to its policy's `max_ttl`.
    #[serde(flatten)]
    pub ttl: LeaseTtl,
}

/// A grant with its funding evidence flattened beside it. A client that
/// predates the evidence reads the grant and ignores `funding`; a server that
/// predates it omits `funding`, which reads as no attestation.
pub type AcquireResponse = crate::Allocation;

/// Body of `POST /v1/leases/release`: [`LeaseAllocator::release`](crate::LeaseAllocator::release)
/// over HTTP.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ReleaseRequest {
    /// The lease to release.
    pub lease_id: LeaseId,
    /// The fencing token stored with that lease; any other value is refused as fenced.
    pub fencing_token: FencingToken,
    /// Units the holder did not spend, credited back to the account.
    pub unspent: CostUnits,
}

/// A lease returned and re-granted in one server-side transaction.
///
/// Deliberately not an `AcquireRequest` plus a `ReleaseRequest`: the account
/// is the one the released lease names, so there is no field for a client to
/// disagree with the ledger about (see `LeaseAllocator::consolidate`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ConsolidateRequest {
    /// The lease to return.
    pub lease_id: LeaseId,
    /// The fencing token stored with that lease; any other value is refused as fenced.
    pub fencing_token: FencingToken,
    /// Units the holder did not spend on the returned lease.
    pub unspent: CostUnits,
    /// Units asked for in the replacement grant.
    pub requested: CostUnits,
    /// The largest quote the returned lease refused (GL-131). Omitted when
    /// zero, so a server that predates it sees the request it always did;
    /// absent from an older client, it reads as zero: today's sizing.
    #[serde(default, skip_serializing_if = "no_demand")]
    pub needed: CostUnits,
    /// Replacement lease lifetime, flattened into this object.
    #[serde(flatten)]
    pub ttl: LeaseTtl,
}

/// Response to `POST /v1/leases/consolidate`: the replacement grant and its
/// funding evidence, shaped exactly as [`AcquireResponse`].
pub type ConsolidateResponse = crate::Allocation;

/// Body of `POST /v1/shares/claim`:
/// [`ShareAllocator::claim_shares`](crate::ShareAllocator::claim_shares) over
/// HTTP (#208).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimSharesRequest {
    /// The claiming instance, as it named itself at start.
    pub holder_id: tollgate_core::HolderId,
    /// One claim per fleet-scoped account the instance is serving, at most
    /// [`MAX_SHARE_CLAIMS`](crate::MAX_SHARE_CLAIMS).
    pub claims: Vec<crate::ShareClaim>,
    /// Requested share lifetime, flattened into this object. The server
    /// clamps it to its policy's `max_ttl`.
    #[serde(flatten)]
    pub ttl: LeaseTtl,
}

/// Response to `POST /v1/shares/claim`: one answer per claim, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimSharesResponse {
    /// The answers.
    pub outcomes: Vec<crate::ShareOutcome>,
}

/// Body of `POST /v1/shares/release`:
/// [`ShareAllocator::release_shares`](crate::ShareAllocator::release_shares)
/// over HTTP.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ReleaseSharesRequest {
    /// The instance giving up everything it holds.
    pub holder_id: tollgate_core::HolderId,
}

// Serde passes a reference; `CostUnits::is_zero` takes the value.
#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes the field by reference"
)]
fn no_demand(units: &CostUnits) -> bool {
    units.is_zero()
}

/// The owned form, which the server needs: axum's `Json<T>` extractor requires
/// `DeserializeOwned`, so the receiving side cannot borrow from the body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestRequest {
    /// The usage batch. The route's body limit, [`MAX_INGEST_BODY_BYTES`], admits
    /// [`MAX_INGEST_BATCH`](crate::MAX_INGEST_BATCH) of the widest events.
    pub events: Vec<UsageEvent>,
    /// The sender accepts an [`IngestResponse`] that defers accounts
    /// ([`UsageSink::ingest_deferring`](crate::UsageSink::ingest_deferring)).
    /// A request without the field is never answered with a deferral, so a
    /// client that has not heard of it cannot be. Omitted when `false`. A
    /// server that predates it ignores it and defers nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub defer_held: bool,
}

/// The sending form. `UsageSink::ingest` hands the transport a `&[UsageEvent]`
/// it does not own, and copying that batch into a `Vec` just to reach serde
/// bought nothing — least of all on the one path where it happened repeatedly.
/// A failing sink is retried indefinitely with backoff by design (an outage is
/// a duration, not an event), and every attempt re-copied the same batch (GL-20).
///
/// This produces byte-identical JSON to [`IngestRequest`], which is the whole
/// reason it is safe to have two types; `borrowed_and_owned_ingest_requests_serialize_identically`
/// is what checks that rather than trusting it.
#[derive(Debug, Serialize)]
pub struct IngestRequestRef<'a> {
    /// The usage batch to send.
    pub events: &'a [UsageEvent],
    /// See [`IngestRequest::defer_held`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub defer_held: bool,
}

/// Response to `POST /v1/usage/ingest`: the fields of an
/// [`IngestReport`](crate::IngestReport) and, beside them, the accounts whose
/// events were deferred.
///
/// Opaque, because the report alone does not describe a batch with a deferral:
/// it converts to and from [`IngestOutcome`](crate::IngestOutcome), which hands
/// the report out only with the deferred events.
#[derive(Debug, Serialize, Deserialize)]
pub struct IngestResponse {
    #[serde(flatten)]
    report: crate::IngestReport,
    /// Omitted when nothing was deferred, so a caller that did not ask for
    /// deferral receives the report alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    deferred_accounts: Vec<AccountId>,
}

impl From<crate::IngestOutcome> for IngestResponse {
    fn from(outcome: crate::IngestOutcome) -> Self {
        let (report, deferred) = outcome.into_parts();
        IngestResponse {
            report,
            deferred_accounts: deferred.into_iter().collect(),
        }
    }
}

impl From<IngestResponse> for crate::IngestOutcome {
    fn from(response: IngestResponse) -> Self {
        crate::IngestOutcome::deferring(response.report, response.deferred_accounts)
    }
}

/// Body of `POST /v1/admin/accounts`. The server creates the account with
/// [`CapacityClass::Assured`]; change it afterwards with
/// [`SetCapacityClassRequest`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateAccountRequest {
    /// Identifier for the new account.
    pub account_id: AccountId,
    /// Opening balance, deposited as a top-up.
    pub initial_balance: CostUnits,
    /// Administrative status at creation.
    pub status: AccountStatus,
}

/// Body of `POST /v1/admin/accounts/{account}/deposit`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DepositRequest {
    /// Units to add as a top-up. The server refuses zero.
    pub units: CostUnits,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
/// The one operator action for an account's administrative status (GL-51).
///
/// An [`AccountStatus`] rather than the `active` bool this carried before:
/// the bool named only the ledger flag, while the request now also republishes
/// every live snapshot of the account. Changing what an existing field means
/// would have been the silent-semantics change the repository guidelines
/// forbid, so the field is renamed and an old body fails loudly.
pub struct SetStatusRequest {
    /// The status to set.
    pub status: AccountStatus,
}

/// The one operator action for an account's execution-capacity class (GL-99).
///
/// Its own request type rather than an optional field on
/// [`SetStatusRequest`]: the two are different operator decisions about
/// different axes, and a combined body would make "change the status" and
/// "change the class" indistinguishable from "change the status and leave the
/// class alone" without a nested `Option` nobody would enjoy reading.
///
/// The response is [`SetStatusResponse`], reused deliberately: both actions
/// answer the same question — how many live snapshots did this move, and how
/// many rows could not be pushed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SetCapacityClassRequest {
    /// The class to set.
    pub capacity_class: CapacityClass,
}

/// What a status change did, so an operator learns its blast radius at the
/// moment of the call rather than from a later denial (GL-51).
///
/// `republished: 0` means the account had no live snapshot to change — no
/// credentials, all of them revoked, or the change was a repeat. All three are
/// worth seeing.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SetStatusResponse {
    /// Live snapshots republished with the new value; see [`StatusChange::republished`](crate::StatusChange::republished).
    pub republished: usize,
    /// Rows that changed durably but could not be decoded, so the change does
    /// not reach those principals until a valid snapshot is published for them;
    /// see [`StatusChange::unreadable`](crate::StatusChange::unreadable). Always
    /// zero on an in-memory backend.
    pub unreadable: usize,
}

/// Body of both snapshot-publication routes:
/// `PUT /v1/admin/snapshots/{principal}` and
/// `PUT /v1/admin/accounts/{account}/keys/{key}/snapshot`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishSnapshotRequest {
    /// The complete compiled snapshot, cost table included, which the server
    /// validates before publishing. On the credential-bound route, an unstated
    /// `key_id` is filled in from the path.
    pub snapshot: Arc<AccountSnapshot>,
}

/// The catalogue of principals a control plane knows, revoked ones included
/// (GL-48). An instance serving any customer needs this to learn the set that
/// already exists; pushes only carry what changes after it subscribes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrincipalsResponse {
    /// Every principal the control plane knows, revoked ones included.
    pub principals: Vec<tollgate_core::Principal>,
}

/// The request body exceeds the endpoint's limit.
pub const BATCH_TOO_LARGE: &str = "batch-too-large";
/// The request body is not the JSON the endpoint accepts.
pub const INVALID_JSON: &str = "invalid-json";
/// The sink examined a usage batch and will never record it.
pub const USAGE_REFUSED: &str = "usage-refused";

/// The [`Problem::code`]s by which the control plane judges a usage batch
/// itself, so that replaying it unchanged earns the same answer. A sender
/// discards a batch as refused on these alone; any other answer, including a
/// status with no problem body, is retried (INVARIANTS.md 45).
pub const USAGE_BATCH_REFUSALS: [&str; 3] = [BATCH_TOO_LARGE, INVALID_JSON, USAGE_REFUSED];

/// RFC-7807-shaped error body with a stable machine `code`, mirrored back
/// into domain errors by the HTTP transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Problem {
    /// The HTTP status code of the response.
    pub status: u16,
    /// Stable machine-readable error code, such as `unknown-account`, which the
    /// HTTP transport maps back to a domain error.
    pub code: String,
    /// Human-readable summary. Never carries backend error text (INVARIANTS.md 37).
    pub title: String,
    /// The stored generation of a versioned snapshot answer: a tombstone's on
    /// `revoked-principal`, and on `unknown-principal` that of a live snapshot
    /// which does not decode. An `unknown-principal` without it is an absence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<Generation>,
    /// Authoritative exhaustion, present only on a confirmed allocator refusal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance_exhaustion: Option<tollgate_core::BalanceExhaustion>,
    /// Authoritative remaining funding on an `insufficient-balance` refusal.
    /// The code is unchanged, so a client that ignores this extension reads
    /// the same unattested refusal it always did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance_shortfall: Option<tollgate_core::BalanceShortfall>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use tollgate_core::PolicyRevision;
    use tollgate_core::RequestId;
    use tollgate_core::UsageSource;

    /// GL-131's demand field changes nothing on the wire until it is used: an
    /// older server never sees it at zero, and an older client's request
    /// reads as zero.
    #[test]
    fn consolidation_demand_is_invisible_until_used() {
        let request = |needed| ConsolidateRequest {
            lease_id: LeaseId(1),
            fencing_token: FencingToken(1),
            unspent: CostUnits(30),
            requested: CostUnits(1_000),
            needed: CostUnits(needed),
            ttl: LeaseTtl::try_from(SignedDuration::from_secs(60)).unwrap(),
        };
        let idle = serde_json::to_value(request(0)).unwrap();
        assert!(idle.get("needed").is_none(), "{idle}");
        let old: ConsolidateRequest = serde_json::from_value(idle).unwrap();
        assert_eq!(old.needed, CostUnits::ZERO);
        let demand = serde_json::to_value(request(51)).unwrap();
        assert_eq!(demand["needed"], 51);
        let parsed: ConsolidateRequest = serde_json::from_value(demand).unwrap();
        assert_eq!(parsed.needed, CostUnits(51));
    }

    fn account_response() -> AccountResponse {
        AccountResponse {
            account_id: tollgate_core::AccountId(1),
            as_of: Timestamp::UNIX_EPOCH,
            status: tollgate_core::AccountStatus::Active,
            capacity_class: tollgate_core::CapacityClass::BestEffort,
            origin: crate::AdminAuthority::Operator,
            status_set_by: crate::AdminAuthority::Operator,
            capacity_class_held: false,
            limits_held: false,
            budget_held: false,
            key_policy_held: false,
            created_by: None,
            budget: None,
            period_start: Timestamp::UNIX_EPOCH,
            billing_period_end: None,
            balance: CostUnits(1),
            outstanding_lease_grants: CostUnits(2),
            settled_usage: CostUnits(3),
            expired_allowance: CostUnits(4),
            settlement_loss: CostUnits(5),
            deposited: CostUnits(6),
            overage_recorded: CostUnits(7),
            restored: CostUnits(8),
            overage_forgiven: CostUnits(9),
        }
    }

    /// #98: the two credit fields travel, and a response from a server that
    /// predates them reads as an account no credit has touched.
    #[test]
    fn an_account_response_without_credit_fields_reads_as_zero() {
        let mut wire = serde_json::to_value(account_response()).unwrap();
        assert_eq!(wire["restored"], 8);
        assert_eq!(wire["overage_forgiven"], 9);
        let parsed: AccountResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(parsed.restored, CostUnits(8));
        assert_eq!(parsed.overage_forgiven, CostUnits(9));

        let fields = wire.as_object_mut().unwrap();
        fields.remove("restored");
        fields.remove("overage_forgiven");
        let older: AccountResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(older.restored, CostUnits::ZERO);
        assert_eq!(older.overage_forgiven, CostUnits::ZERO);
    }

    /// #187: the creator travels, a response from a server that predates it
    /// reads as unattributed, and a name outside the identity alphabet is
    /// refused rather than trusted.
    #[test]
    fn an_account_response_without_a_creator_reads_as_unattributed() {
        let mut response = account_response();
        response.created_by = Some(crate::ProvisionerIdentity::new("signup-service").unwrap());
        let mut wire = serde_json::to_value(&response).unwrap();
        assert_eq!(wire["created_by"], "signup-service");
        let parsed: AccountResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(parsed.created_by, response.created_by);

        wire["created_by"] = serde_json::json!("not an identity");
        assert!(serde_json::from_value::<AccountResponse>(wire.clone()).is_err());

        wire.as_object_mut().unwrap().remove("created_by");
        let older: AccountResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(older.created_by, None);
    }

    /// A billing period's end round-trips, and a response from a server
    /// predating it reads as none open (#186).
    #[test]
    fn an_account_response_without_a_billing_period_end_reads_as_none_open() {
        let mut response = account_response();
        let end = Timestamp::from_second(1_800_000_000).unwrap();
        response.billing_period_end = Some(end);
        let mut wire = serde_json::to_value(&response).unwrap();
        let parsed: AccountResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(parsed.billing_period_end, Some(end));
        wire.as_object_mut().unwrap().remove("billing_period_end");
        let older: AccountResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(older.billing_period_end, None);
    }

    /// #186: the three holds travel, and a response from a server that
    /// predates them reads as holding nothing, which is what such a server
    /// enforces.
    #[test]
    fn an_account_response_without_holds_reads_as_unheld() {
        let mut response = account_response();
        response.capacity_class_held = true;
        response.limits_held = true;
        response.budget_held = true;
        response.key_policy_held = true;
        let mut wire = serde_json::to_value(&response).unwrap();
        let fields = [
            "capacity_class_held",
            "limits_held",
            "budget_held",
            "key_policy_held",
        ];
        for field in fields {
            assert_eq!(wire[field], true, "{field}");
        }
        let parsed: AccountResponse = serde_json::from_value(wire.clone()).unwrap();
        assert!(
            parsed.capacity_class_held
                && parsed.limits_held
                && parsed.budget_held
                && parsed.key_policy_held
        );

        let object = wire.as_object_mut().unwrap();
        for field in fields {
            object.remove(field);
        }
        let older: AccountResponse = serde_json::from_value(wire).unwrap();
        assert!(
            !older.capacity_class_held
                && !older.limits_held
                && !older.budget_held
                && !older.key_policy_held
        );
    }

    fn event(seq: u128) -> UsageEvent {
        UsageEvent::new(
            RequestId(seq),
            AccountId(7),
            UsageSource::Leased {
                lease_id: LeaseId(11),
                fencing_token: FencingToken(3),
            },
            CostUnits(64),
            Timestamp::from_second(1_755_600_000).unwrap(),
            PolicyRevision::UNSTATED,
            None,
        )
    }

    /// GL-20 added a second ingest type so the transport could stop copying the
    /// batch, and the entire argument for that being safe is that the two
    /// produce the same bytes. Checked here rather than trusted, because it is
    /// a claim about what leaves the process.
    #[test]
    fn borrowed_and_owned_ingest_requests_serialize_identically() {
        for (count, defer_held) in [(0, false), (1, true), (256, false), (256, true)] {
            let events: Vec<UsageEvent> = (0..count).map(event).collect();
            let borrowed = serde_json::to_string(&IngestRequestRef {
                events: &events,
                defer_held,
            })
            .unwrap();
            let owned = serde_json::to_string(&IngestRequest {
                events: events.clone(),
                defer_held,
            })
            .unwrap();
            assert_eq!(
                borrowed, owned,
                "the two ingest forms disagree at {count} events, so the wire \
                 format depends on which one the caller happened to use"
            );
        }
    }

    /// Deferral is asked for explicitly: a request that does not name it, as
    /// every earlier client sends, reads as not asking.
    #[test]
    fn deferral_is_requested_only_by_naming_it() {
        let silent: IngestRequest = serde_json::from_str(r#"{"events":[]}"#).unwrap();
        assert!(!silent.defer_held);
        let body = serde_json::to_string(&IngestRequestRef {
            events: &[],
            defer_held: true,
        })
        .unwrap();
        assert_eq!(body, r#"{"events":[],"defer_held":true}"#);
        let asked: IngestRequest = serde_json::from_str(&body).unwrap();
        assert!(asked.defer_held);
    }

    /// The client→server path in one fast test: the transport serializes the
    /// borrowed form and the server deserializes the owned one. A field added
    /// to one type and not the other fails here in milliseconds instead of
    /// only in the loopback suite.
    #[test]
    fn a_borrowed_request_deserializes_as_the_owned_one() {
        let events: Vec<UsageEvent> = (0..3).map(event).collect();
        let body = serde_json::to_string(&IngestRequestRef {
            events: &events,
            defer_held: false,
        })
        .unwrap();
        let received: IngestRequest = serde_json::from_str(&body).unwrap();
        assert_eq!(received.events, events);
    }

    /// An empty flush is legitimate — the writer can wake with nothing queued
    /// — and must not become a malformed body or a missing field.
    #[test]
    fn an_empty_batch_stays_an_empty_list() {
        let body = serde_json::to_string(&IngestRequestRef {
            events: &[],
            defer_held: false,
        })
        .unwrap();
        assert_eq!(body, r#"{"events":[]}"#);
        let received: IngestRequest = serde_json::from_str(&body).unwrap();
        assert!(received.events.is_empty());
    }

    #[test]
    fn high_bit_ids_are_portable_text_in_an_untyped_json_consumer() {
        let high = (1u128 << 127) | 0x2a;
        let mut event = event(high);
        event.account_id = AccountId(high + 1);
        event.source = UsageSource::Leased {
            lease_id: LeaseId(high + 2),
            fencing_token: FencingToken(3),
        };
        let events = [event];
        let value = serde_json::to_value(IngestRequestRef {
            events: &events,
            defer_held: false,
        })
        .unwrap();
        let event = &value["events"][0];
        let leased = &event["source"]["Leased"];

        for (field, node, expected) in [
            ("request_id", event, high),
            ("account_id", event, high + 1),
            ("lease_id", leased, high + 2),
        ] {
            let text = node[field]
                .as_str()
                .unwrap_or_else(|| panic!("{field} must be JSON text, got {}", node[field]));
            assert_eq!(text.len(), 32);
            assert_eq!(u128::from_str_radix(text, 16).unwrap(), expected);
        }

        let received: IngestRequest = serde_json::from_value(value).unwrap();
        assert_eq!(received.events, events);
    }
}

/// One account as an operator reads it (GL-121).
///
/// **Authoritative, not an estimate**, and as of the instant it was read: every
/// field comes from one consistent backend snapshot, so the terms agree with
/// each other. It is not a live feed — an admission committed a millisecond
/// later is not in it — so a caller comparing two reads is comparing two
/// instants, which is why `as_of` is part of the answer rather than left to a
/// header.
///
/// **Funding is not billing.** `balance` is what remains *spendable*, and it
/// falls for three different reasons that must not be conflated:
/// units going out on a lease that has not settled
/// (`outstanding_lease_grants`), units actually consumed (`settled_usage`),
/// and a budget period closing on an unspent allowance (`expired_allowance`).
/// Only the second is billed. A surface reporting depletion alone would let a
/// customer read a grant as spend.
///
/// All unit counts are `CostUnits` — whole units, never fractional and never a
/// currency; converting to money is the application's job, with its own
/// prices.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountResponse {
    /// The account read.
    pub account_id: tollgate_core::AccountId,
    /// When this view was read. Every other field is as of this instant.
    pub as_of: jiff::Timestamp,
    /// Administrative status.
    pub status: tollgate_core::AccountStatus,
    /// Execution-capacity class.
    pub capacity_class: tollgate_core::CapacityClass,
    /// Which authority created the account (#39). Defaults to `Operator` when
    /// absent, which is what every account a server predating the field
    /// holds.
    #[serde(default = "operator_authority")]
    pub origin: crate::AdminAuthority,
    /// Which authority set the current `status`. An operator's `Suspended` is
    /// a hold a provisioner cannot lift (#39). Defaults as `origin` does.
    #[serde(default = "operator_authority")]
    pub status_set_by: crate::AdminAuthority,
    /// Whether an operator has set the capacity class, holding it against a
    /// provisioner (#186). `false` when absent, as every account on a server
    /// predating the holds is.
    #[serde(default)]
    pub capacity_class_held: bool,
    /// Whether an operator explicitly set the account's limits (#205).
    #[serde(default)]
    pub limits_held: bool,
    /// Whether an operator has set the budget, holding it (#186). Defaults
    /// as `capacity_class_held` does.
    #[serde(default)]
    pub budget_held: bool,
    /// Whether an operator has written any of the account's credential
    /// policies, holding them all (#186). Defaults as `capacity_class_held`
    /// does.
    #[serde(default)]
    pub key_policy_held: bool,
    /// The provisioner identity that created the account (#187), or `None`
    /// for an operator's account and for a provisioner's account created
    /// before creators were recorded. Absent from a server predating it.
    #[serde(default)]
    pub created_by: Option<crate::ProvisionerIdentity>,
    /// The periodic allowance, or `None` for "no schedule; the balance does
    /// not expire". Not the same as an allowance of zero.
    pub budget: Option<tollgate_core::BudgetSchedule>,
    /// First instant of the period currently in force. Meaningful only
    /// alongside `budget`.
    pub period_start: jiff::Timestamp,
    /// For a `BillingCycle` schedule (#186), when its allowance expires if no
    /// later billing period starts: the open period's `ends_at`, or the end of
    /// the calendar period the account carried into the cycle. `None` for a
    /// calendar schedule and for a billing cycle with no period open, and
    /// absent from a server predating it. A start whose `ends_at` is earlier
    /// than an open billing period's is refused as superseded.
    #[serde(default)]
    pub billing_period_end: Option<jiff::Timestamp>,
    /// Still spendable. **Not** a bill, and not what has been used.
    pub balance: tollgate_core::CostUnits,
    /// Out on leases that have not settled: committed capacity, not yet spend,
    /// and not yet billable.
    pub outstanding_lease_grants: tollgate_core::CostUnits,
    /// Consumed and billable. This is the usage number.
    pub settled_usage: tollgate_core::CostUnits,
    /// Funded but never spendable again, because the period that funded them
    /// closed.
    pub expired_allowance: tollgate_core::CostUnits,
    /// Granted units that settled without being accounted for by usage —
    /// reported rather than absorbed, because silence would make loss look
    /// like unspent capacity.
    pub settlement_loss: tollgate_core::CostUnits,
    /// Everything ever deposited. With `overage_recorded` and `restored`, the
    /// left side of the funding equation whose right side is the five figures
    /// above.
    pub deposited: tollgate_core::CostUnits,
    /// Unfunded units admitted under `Elastic` enforcement; see [`Conservation::overage_recorded`](crate::Conservation::overage_recorded).
    pub overage_recorded: tollgate_core::CostUnits,
    /// Units compensating credits returned to the account; see
    /// [`Conservation::restored`](crate::Conservation::restored). Zero when
    /// absent, which is the only value a server predating the field holds.
    #[serde(default)]
    pub restored: tollgate_core::CostUnits,
    /// Overage no longer owed because a credit forgave it; see
    /// [`AccountView::overage_forgiven`](crate::AccountView::overage_forgiven).
    /// Outside the funding equation. Zero when absent, as `restored` is.
    #[serde(default)]
    pub overage_forgiven: tollgate_core::CostUnits,
}

/// Credit one committed charge back to its account (INVARIANTS.md 44).
///
/// The account and the usage event are named by the path. There is no amount:
/// it is the event's recorded units, and a request naming one is refused rather
/// than ignored.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreditRequest {
    /// Why the charge is being credited, recorded with the credit: not blank, no
    /// control characters, at most
    /// [`MAX_CREDIT_REASON_BYTES`](crate::MAX_CREDIT_REASON_BYTES) bytes.
    pub reason: String,
}

/// Restore the units an expiry reclaim forfeited on one lease (INVARIANTS.md 49).
/// The account and the lease are named by the path. There is no amount: it is
/// what the lease's recorded usage leaves of its grant.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreLeaseRequest {
    /// Why the units are being restored, recorded with the restoration: bounded
    /// as a credit's reason is.
    pub reason: String,
}

/// Restore the units forfeited on every lease of an account that an expiry
/// reclaim settled and whose expiry is before `expired_before`.
///
/// The instant is the operator's grace for late usage to arrive: usage for a
/// restored lease is refused.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreExpiredRequest {
    /// Only leases that expired before this instant are restored.
    pub expired_before: jiff::Timestamp,
    /// Why the units are being restored.
    pub reason: String,
}

/// The durable record of one lease's restoration; see
/// [`LeaseRestoration`](crate::LeaseRestoration). `to_topup`, `to_allowance` and
/// `expired` add up to `units`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRestorationRecord {
    /// The reclaimed lease.
    pub lease_id: tollgate_core::LeaseId,
    /// Its account.
    pub account_id: tollgate_core::AccountId,
    /// The forfeited remainder returned.
    pub units: tollgate_core::CostUnits,
    /// Returned to the top-up balance.
    pub to_topup: tollgate_core::CostUnits,
    /// Returned to the current period's allowance.
    pub to_allowance: tollgate_core::CostUnits,
    /// Allowance of a closed period, expired instead of returned.
    pub expired: tollgate_core::CostUnits,
    /// The name of the identity that restored the units.
    pub actor: String,
    /// Why.
    pub reason: String,
    /// When.
    pub restored_at: jiff::Timestamp,
    /// `true` if this call restored the lease; `false` if it had been, in which
    /// case nothing moved and this is the original record.
    pub applied: bool,
}

/// What a restore call did: the leases it restored, oldest expiry first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreResponse {
    /// The leases restored.
    pub leases: Vec<LeaseRestorationRecord>,
    /// Whether a sweep stopped at its limit: call again for the rest.
    pub more: bool,
}

impl From<crate::RestoreOutcome> for RestoreResponse {
    fn from(outcome: crate::RestoreOutcome) -> Self {
        RestoreResponse {
            leases: outcome
                .leases
                .into_iter()
                .map(|lease| {
                    let restoration = lease.restoration;
                    LeaseRestorationRecord {
                        lease_id: restoration.lease_id,
                        account_id: restoration.account_id,
                        units: restoration.units,
                        to_topup: restoration.amounts.to_topup,
                        to_allowance: restoration.amounts.to_allowance,
                        expired: restoration.amounts.expired,
                        actor: restoration.actor,
                        reason: restoration.reason,
                        restored_at: restoration.restored_at,
                        applied: lease.applied,
                    }
                })
                .collect(),
            more: outcome.more,
        }
    }
}

/// The durable record of one credit; see [`UsageCredit`](crate::UsageCredit).
/// `units` is the event's recorded amount, and `to_topup`, `to_allowance`,
/// `expired` and `forgiven` add up to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditRecord {
    /// The credited event.
    pub request_id: tollgate_core::RequestId,
    /// The account credited.
    pub account_id: tollgate_core::AccountId,
    /// The event's recorded units.
    pub units: tollgate_core::CostUnits,
    /// Returned to the top-up balance.
    pub to_topup: tollgate_core::CostUnits,
    /// Returned to the current period's allowance.
    pub to_allowance: tollgate_core::CostUnits,
    /// Allowance of a closed period, restored and expired at once.
    pub expired: tollgate_core::CostUnits,
    /// Overage no longer owed.
    pub forgiven: tollgate_core::CostUnits,
    /// The authority that issued the credit.
    pub authority: crate::CreditAuthority,
    /// The name of the identity that issued it.
    pub actor: String,
    /// Why.
    pub reason: String,
    /// When.
    pub credited_at: jiff::Timestamp,
}

impl From<crate::UsageCredit> for CreditRecord {
    fn from(credit: crate::UsageCredit) -> Self {
        CreditRecord {
            request_id: credit.request_id,
            account_id: credit.account_id,
            units: credit.units,
            to_topup: credit.amounts.to_topup,
            to_allowance: credit.amounts.to_allowance,
            expired: credit.amounts.expired,
            forgiven: credit.amounts.forgiven,
            authority: credit.authority,
            actor: credit.actor,
            reason: credit.reason,
            credited_at: credit.credited_at,
        }
    }
}

/// What a credit call did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditResponse {
    /// `true` if this call applied the credit; `false` if the event was already
    /// credited, in which case nothing moved and `credit` is the original.
    pub applied: bool,
    /// The event's one credit.
    pub credit: CreditRecord,
}

/// One committed charge and its credit, if it has one; see
/// [`RecordedCharge`](crate::RecordedCharge). The charge is never changed by a
/// credit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageResponse {
    /// The event's idempotency key.
    pub request_id: tollgate_core::RequestId,
    /// The account billed.
    pub account_id: tollgate_core::AccountId,
    /// The units charged.
    pub units: tollgate_core::CostUnits,
    /// When the charge committed, at microsecond precision.
    pub occurred_at: jiff::Timestamp,
    /// The lease that funded it, or `null` for overage.
    pub lease_id: Option<tollgate_core::LeaseId>,
    /// The policy that priced it.
    pub policy_revision: tollgate_core::PolicyRevision,
    /// The credential it names, or `null`.
    pub key_id: Option<tollgate_core::KeyId>,
    /// The failure its holder declared when reporting it, or `null`.
    #[serde(default)]
    pub failure: Option<tollgate_core::FailureCode>,
    /// The compensating credit against this charge, or `null`.
    pub credit: Option<CreditRecord>,
}

impl From<crate::RecordedCharge> for UsageResponse {
    fn from(charge: crate::RecordedCharge) -> Self {
        UsageResponse {
            request_id: charge.request_id,
            account_id: charge.account_id,
            units: charge.units,
            occurred_at: charge.occurred_at,
            lease_id: charge.lease_id,
            policy_revision: charge.policy_revision,
            key_id: charge.key_id,
            failure: charge.failure,
            credit: charge.credit.map(CreditRecord::from),
        }
    }
}

/// Set or clear an account's periodic allowance (GL-121).
///
/// `budget: null` clears the schedule, which is a different request from one
/// with an allowance of zero: the first means "this balance does not expire",
/// the second means "this account is funded nothing each period". The field is
/// required rather than defaulted so neither can be reached by omission.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetBudgetRequest {
    /// The schedule to set, or `null` to clear it. Required: an omitted field is refused.
    #[serde(deserialize_with = "required_budget")]
    pub budget: Option<tollgate_core::BudgetSchedule>,
}

// A custom field deserializer makes omission an error while still accepting
// explicit JSON null. Plain Option deserialization also accepts missing fields.
fn required_budget<'de, D>(
    deserializer: D,
) -> Result<Option<tollgate_core::BudgetSchedule>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::deserialize(deserializer)
}

/// What a budget change committed.
///
/// Both states, because "set to 500" is not the useful answer on its own — an
/// operator needs to know whether that introduced a schedule, replaced a
/// different one, or changed nothing. Equal values mean the call was a no-op.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SetBudgetResponse {
    /// The schedule this call replaced, or `null` when there was none.
    pub previous: Option<tollgate_core::BudgetSchedule>,
    /// The schedule now in force, which is the one requested.
    pub current: Option<tollgate_core::BudgetSchedule>,
}

/// Start one period of a billing-cycle account's allowance (#186).
///
/// The allowance is the account's schedule's, so a plan change sets the
/// schedule first and then starts the period that pays for it. `period_id`
/// is the idempotency key for the account's lifetime: a repeat with the same
/// `ends_at` answers `already_started` and moves nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartBillingPeriodRequest {
    /// The caller's identifier for the period, such as an invoice id.
    pub period_id: crate::BillingPeriodId,
    /// When the period's allowance expires if no later period starts.
    pub ends_at: jiff::Timestamp,
}

/// What a billing-period start did, tagged by `outcome`:
/// - `started`: it opened a cycle; `period` is the new cycle and `expired`
///   the unspent allowance the previous period lost.
/// - `amended`: it amended the open cycle, as every start does while one is
///   open; `period` is the cycle afterwards (its `started_at` is the start's
///   own time when the end re-anchored it) and `deposited` the increase of
///   the schedule's allowance over the cycle's, zero for none.
/// - `already_started`: the id was started before with the same end;
///   `period` is as first recorded, and nothing moved.
pub type StartBillingPeriodResponse = crate::BillingPeriodOutcome;

/// Issue one credential for an account (GL-121).
///
/// The caller chooses `key_id`, and that choice is the retry contract: a
/// request that is lost after the credential is stored can be resent with the
/// same id and will be refused as a duplicate rather than minting a second
/// credential. Choose an unguessable one (a v4 UUID) and keep it until the
/// call is acknowledged.
///
/// `max_active_keys` is the caller's own policy, enforced here atomically
/// against concurrent issuers. It is supplied per request because what counts
/// as a reasonable number of credentials belongs to the application's plan.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IssueKeyRequest {
    /// Caller-chosen identifier for the new credential. Resending it after a lost
    /// response is refused as a duplicate.
    pub key_id: tollgate_core::KeyId,
    /// The most live credentials the account may hold. Issuance is refused when
    /// the account already holds this many; the count and the insert are atomic.
    pub max_active_keys: std::num::NonZeroUsize,
    /// When the credential stops being valid of its own accord. `None` means
    /// it lapses only on revocation.
    #[serde(default)]
    pub not_after: Option<jiff::Timestamp>,
}

/// A newly issued credential — **the only time its secret is ever returned**.
///
/// The secret is not stored anywhere in recoverable form: what persists is an
/// HMAC of it. A caller that loses this response cannot get the secret back by
/// any means, and resending the request answers `409` rather than reissuing.
/// The recovery is to revoke the credential and issue a new one under a new
/// `key_id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IssuedKeyResponse {
    /// The issued credential's identifier.
    pub key_id: tollgate_core::KeyId,
    /// The bearer secret, hex-encoded. Disclosed once.
    pub secret: String,
    /// The credential's expiry, as requested, or `null` for none.
    pub not_after: Option<jiff::Timestamp>,
}

/// One credential in an account listing. Never carries the secret, the
/// verifier digest, or the principal — the principal is the leading 128 bits
/// of the digest, so exposing it would leak half of it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct AccountKeyResponse {
    /// The credential's non-secret identifier.
    pub key_id: tollgate_core::KeyId,
    /// When the credential stops being valid of its own accord, or `null` if never.
    pub not_after: Option<jiff::Timestamp>,
    /// When the credential was revoked, or `null` if it has not been.
    pub revoked_at: Option<jiff::Timestamp>,
    /// Whether this credential can still authenticate as of `as_of` in the
    /// enclosing page. Derived, so a caller need not re-implement the rule.
    pub live: bool,
}

/// One page of an account's credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountKeysResponse {
    /// The server-clock instant each `live` flag is evaluated at.
    pub as_of: jiff::Timestamp,
    /// Credentials in increasing key-id order, revoked and expired ones included.
    pub keys: Vec<AccountKeyResponse>,
    /// Cursor for the next page, or `None` when this page is the last. A page
    /// can list fewer than `limit` credentials, or none, and still continue.
    pub next_after: Option<tollgate_core::KeyId>,
    /// The account's credentials in this page's range whose metadata cannot be
    /// read, in strictly increasing key-id order. Omitted when there are none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<tollgate_core::KeyId>,
    /// The account's credentials whose key id cannot be read either, counted on
    /// the first page. Omitted when zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unnamed_unreadable: u64,
}

/// What a revocation did. `retired: false` means the credential was already
/// revoked — reported rather than treated as an error, because the caller's
/// intent is satisfied either way, but the distinction matters in an audit.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RevokeKeyResponse {
    /// The credential named in the request.
    pub key_id: tollgate_core::KeyId,
    /// `true` if this call retired the credential, `false` if it was already revoked.
    pub retired: bool,
}

fn operator_authority() -> crate::AdminAuthority {
    crate::AdminAuthority::Operator
}

/// One verified principal for a reader-authorized control-plane lookup.
/// No caller-supplied account, clock or policy is accepted.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountReadRequest {
    /// The principal returned by the application's credential verifier.
    pub principal: tollgate_core::Principal,
}

/// A summary has fixed cardinality. Four KiB covers the identifiers, three
/// timestamps, schedule and every counter at maximum width, or a problem.
pub const MAX_ACCOUNT_READ_BYTES: usize = 4096;

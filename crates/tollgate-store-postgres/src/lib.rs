//! PostgreSQL backend.
//!
//! Reproduces `MemoryStore`'s settlement rules exactly — the shared
//! correctness suite (`tests/postgres_suite.rs`, mirroring
//! `tollgate-store/tests/store_suite.rs` by name) is the proof. Concurrency
//! control is row-level: `SELECT ... FOR UPDATE` on the account funds
//! acquire; on the lease it serializes release/ingest/reclaim against each
//! other. Rollover, reclaim and ingest bound how long they wait for a row
//! another session holds (INVARIANTS.md GL-18). Fencing tokens come from the account row's `next_fence` counter,
//! so allocation is strictly monotonic per account across any number of
//! servers sharing the database. Each token remains a capability for its own
//! lease record; the sequence is not an account-wide validity epoch.
//!
//! Representation choices (PoC-pragmatic, documented):
//! - u128 ids as 16-byte `BYTEA` (big-endian);
//! - units as `BIGINT` with checked u64↔i64 conversion in both directions
//!   (a balance beyond i64::MAX is refused, not wrapped; a negative stored
//!   value is refused, not clamped) and schema-level CHECK constraints
//!   keeping every unit column non-negative;
//! - lease and credential expiry as floor `BIGINT` microseconds plus a
//!   `SMALLINT` nanosecond remainder; informational timestamps as `BIGINT`
//!   microseconds since the Unix epoch;
//! - snapshots as storage-local `JSONB`: ids in the legacy u64 range remain
//!   numeric for rollback, larger ids use canonical text, and the public
//!   HTTP/Serde contract always uses text.
//!
//! Snapshot pushes broadcast in-process only; cross-process push
//! (LISTEN/NOTIFY or the server's future SSE) is a documented seam in
//! `docs/DESIGN.md`.

#![deny(missing_docs)]

mod connection;
pub(crate) mod instant;
mod migration;
mod shares;

#[cfg(feature = "test-support")]
pub mod test_support;

use instant::StoredInstant;
use std::collections::BTreeSet;
use std::num::{NonZeroI64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgArguments, PgPoolOptions, PgRow};
use sqlx::query::Query;
use sqlx::{AssertSqlSafe, PgConnection, PgPool, Postgres, Row, Transaction};
use tokio::sync::broadcast;

use tollgate_core::{
    AccountId, AccountLimits, AccountSnapshot, AccountStatus, BudgetSchedule, BudgetView,
    CapacityClass, CostTable, CostUnits, EnforcementMode, FailureCode, FencingToken, Generation,
    KeyId, LeaseGrant, LeaseId, Period, PermissionBits, PolicyRevision, Principal,
    PublishableSnapshot, RequestId, ResolvedLimits, Rollover, UsageEvent,
};
use tollgate_store::{
    AccountConfig, AccountKeyPage, AccountView, ActiveKeys, AdminAuthority, AdminReceipt,
    AdminState, AdminStore, AllocateError, Allocation, BillingPeriod, BillingPeriodError,
    BillingPeriodOutcome, BillingPeriodStart, BudgetError, Conservation, CreateAccountError,
    CreditAmounts, CreditAuthority, CreditError, CreditNote, CreditOutcome, ForfeitScope,
    GrantPolicy, IngestError, IngestOutcome, IngestReport, KeyDirectory, KeyError, KeyRecord,
    KeySnapshotError, KeySummary, LeaseAllocator, LeaseCredits, LeaseRestoration,
    PUSH_CHANNEL_CAPACITY, ProvisionerIdentity, ProvisionerScope, PublishSnapshotError,
    ReclaimBatch, ReclaimError, ReclaimedLease, RecordedCharge, Reporter, RestoreError,
    RestoreOutcome, RestoredAmounts, RestoredLease, Revocation, RolledAccount, RolloverBatch,
    RolloverError, SetLimitsError, SetStatusError, SnapshotPush, SnapshotResolution,
    SnapshotSource, StatusChange, StoreError, StoreHealth, UsageCredit, UsageSink,
    pushes_exceed_capacity, validate_key_page_limit,
};

const STATE_ACTIVE: i16 = 0;
const STATE_RELEASED: i16 = 1;
const STATE_EXPIRED: i16 = 2;

/// One storage-local identifier. Values the previous codec could represent
/// stay numeric for rollback; the rest of the promised u128 domain uses
/// canonical text because serde_json's default number type rejects it.
#[derive(Debug, Clone, Copy)]
struct StoredId(u128);

impl Serialize for StoredId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match u64::try_from(self.0) {
            Ok(value) => serializer.serialize_u64(value),
            Err(_) => serializer.collect_str(&format_args!("{:032x}", self.0)),
        }
    }
}

impl<'de> Deserialize<'de> for StoredId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StoredIdVisitor;

        impl serde::de::Visitor<'_> for StoredIdVisitor {
            type Value = StoredId;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a legacy u64 number or a canonical 128-bit identifier string")
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(StoredId(u128::from(value)))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                value
                    .parse::<AccountId>()
                    .map(|id| StoredId(id.0))
                    .map_err(E::custom)
            }
        }

        deserializer.deserialize_any(StoredIdVisitor)
    }
}

/// A digest column that is not exactly 32 bytes is corruption, never
/// something to pad or truncate into shape: the comparison it feeds decides
/// authentication, and a silently reshaped digest would either refuse a
/// legitimate credential forever or, worse, shorten what is compared.
fn digest_from(bytes: &[u8], key_id: KeyId) -> Result<[u8; 32], StoreError> {
    <[u8; 32]>::try_from(bytes).map_err(|_| {
        StoreError(format!(
            "credential {key_id} has a {}-byte digest in storage, expected 32",
            bytes.len()
        ))
    })
}

#[async_trait]
impl KeyDirectory for PostgresStore {
    async fn account_for_principal(
        &self,
        principal: Principal,
        now: Timestamp,
    ) -> Result<Option<tollgate_store::AccountSummary>, StoreError> {
        // Set isolation and tighten the statement deadline in the BEGIN
        // message. This saves two round trips and preserves any tighter bound.
        let mut tx = self
            .pool
            .begin_with(ACCOUNT_READ_BEGIN)
            .await
            .map_err(storage)?;
        let result = principal_summary_in_tx(&mut tx, principal, now).await;
        finish_transaction(tx, result).await
    }

    async fn credential_activity(
        &self,
        keys: &[KeyId],
    ) -> Result<Vec<tollgate_store::CredentialActivity>, StoreError> {
        use tollgate_store::{CredentialActivity, CredentialActivityState};
        let mut result = Vec::with_capacity(keys.len());
        // Reuse the bulk-work budget, not a total operator-list cap. Each
        // input has one row, including duplicates and missing credentials.
        for chunk in keys.chunks(tollgate_store::MAX_INGEST_BATCH) {
            let ids: Vec<_> = chunk.iter().map(|id| id_bytes(id.0)).collect();
            let rows = sqlx::query(
                // Each lateral lookup is bounded by the credential PK. The
                // explicit one-row bound prevents a bulk join from choosing
                // a catalogue-wide hash scan for a moderately sized directory.
                "SELECT evidence.key_id IS NOT NULL, evidence.last_committed_at_us
                 FROM UNNEST($1::bytea[]) WITH ORDINALITY AS requested(key_id, ordinal)
                 LEFT JOIN LATERAL (
                    SELECT k.key_id, a.last_committed_at_us
                    FROM tollgate_credential_keys k
                    LEFT JOIN tollgate_credential_activity a ON a.key_id = k.key_id
                    WHERE k.key_id = requested.key_id LIMIT 1
                 ) AS evidence ON true
                 ORDER BY requested.ordinal",
            )
            .bind(&ids)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
            if rows.len() != chunk.len() {
                return Err(StoreError("incomplete credential activity read".into()));
            }
            for (&key_id, row) in chunk.iter().zip(rows) {
                let state = if !row.get::<bool, _>(0) {
                    CredentialActivityState::Unknown
                } else if let Some(at) = row.get::<Option<i64>, _>(1) {
                    match micros_ts(at, "credential activity") {
                        Ok(last_committed_at) => {
                            CredentialActivityState::Committed { last_committed_at }
                        }
                        Err(error) => {
                            tracing::error!(%key_id, %error, "stored credential activity cannot be read");
                            CredentialActivityState::Unreadable
                        }
                    }
                } else {
                    CredentialActivityState::Unobserved
                };
                result.push(CredentialActivity { key_id, state });
            }
        }
        Ok(result)
    }

    async fn insert_key(&self, record: KeyRecord) -> Result<(), KeyError> {
        self.insert_credential_as(record, None, None)
            .await
            .map(|receipt| receipt.outcome)
    }

    async fn revoke_key(&self, key_id: KeyId, now: Timestamp) -> Result<Revocation, KeyError> {
        self.revoke_key_audited(key_id, now)
            .await
            .map(|receipt| receipt.outcome)
    }

    async fn revoke_key_audited(
        &self,
        key_id: KeyId,
        now: Timestamp,
    ) -> Result<AdminReceipt<Revocation>, KeyError> {
        self.revoke_key_as(key_id, now, None).await
    }

    async fn publish_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, false, None)
            .await
    }

    async fn publish_key_snapshot_next(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, true, None)
            .await
    }

    async fn remove_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.remove_key_snapshot_as(account, key, None).await
    }

    async fn publish_provisioned_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.publish_key_snapshot_with_generation(account, key, snapshot, true, Some(scope))
            .await
    }

    async fn remove_provisioned_key_snapshot(
        &self,
        account: AccountId,
        key: KeyId,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        self.remove_key_snapshot_as(account, key, Some(scope)).await
    }

    async fn issue_provisioned_key(
        &self,
        record: KeyRecord,
        max_active: NonZeroUsize,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<()>, KeyError> {
        self.insert_credential_as(record, Some((max_active, now)), Some(scope))
            .await
    }

    async fn revoke_provisioned_key(
        &self,
        account: AccountId,
        key: KeyId,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<Revocation>, KeyError> {
        self.revoke_key_as(key, now, Some((account, scope))).await
    }

    async fn active_keys(&self, now: Timestamp) -> Result<ActiveKeys, StoreError> {
        let cutoff = StoredInstant::from(now);
        // Expiry is applied here, beside revocation, so this backend answers
        // "active" exactly as `MemoryStore` does and a projection built from
        // either sees the same live set. Ordering is explicit for the same
        // reason: two instances must not build tables that differ by row
        // order alone.
        // The window counts the rows the filter selected, so a principal is
        // shared exactly when two active credentials state it.
        let rows = sqlx::query(
            "SELECT key_id, account_id, principal, digest, not_after_floor_us, not_after_submicro_ns, not_after_is_lower_bound,
                    count(*) OVER (PARTITION BY principal) > 1
             FROM tollgate_credential_keys
             WHERE revoked_at_us IS NULL
               AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
                    OR (not_after_floor_us, not_after_submicro_ns) > ($1, $2))
             ORDER BY key_id",
        )
        .bind(cutoff.micros)
        .bind(cutoff.submicro_nanos)
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;

        let mut active = ActiveKeys::default();
        let mut unnamed = 0_u64;
        for row in rows {
            let Ok(key_id) = stored_key_id(&row) else {
                unnamed += 1;
                continue;
            };
            let record = if row.get::<bool, _>(7) {
                Err(tollgate_store::shared_principal_error())
            } else {
                credential_from_row(&row)
            };
            active.offer(key_id, record);
        }
        report_unnamed_credentials(unnamed);
        active.unreadable.unnamed = unnamed;
        Ok(active)
    }

    async fn account_keys(
        &self,
        account: AccountId,
        after: Option<KeyId>,
        limit: NonZeroUsize,
    ) -> Result<AccountKeyPage, KeyError> {
        validate_key_page_limit(limit)?;
        // The account anchors the result in one statement snapshot: no rows
        // means no account, while a NULL key marks an existing, empty page.
        // LATERAL keeps the bounded credential scan on the account/key index;
        // separate cursor shapes preserve an indexable range in prepared plans.
        // Rows whose id is not sixteen bytes cannot be named or used as a
        // cursor, so they are kept out of the page and counted on the first.
        let sql = if after.is_some() {
            "SELECT page.*, 0::BIGINT FROM tollgate_accounts AS account
             LEFT JOIN LATERAL (
                 SELECT key_id, not_after_floor_us, not_after_submicro_ns,
                        not_after_is_lower_bound, revoked_at_us
                 FROM tollgate_credential_keys
                 WHERE account_id = account.account_id AND key_id > $3
                   AND octet_length(key_id) = 16
                 ORDER BY key_id LIMIT $2
             ) AS page ON TRUE
             WHERE account.account_id = $1 ORDER BY page.key_id"
        } else {
            "SELECT page.*, (
                 SELECT count(*) FROM tollgate_credential_keys
                 WHERE account_id = account.account_id AND octet_length(key_id) <> 16
             ) FROM tollgate_accounts AS account
             LEFT JOIN LATERAL (
                 SELECT key_id, not_after_floor_us, not_after_submicro_ns,
                        not_after_is_lower_bound, revoked_at_us
                 FROM tollgate_credential_keys
                 WHERE account_id = account.account_id
                   AND octet_length(key_id) = 16
                 ORDER BY key_id LIMIT $2
             ) AS page ON TRUE
             WHERE account.account_id = $1 ORDER BY page.key_id"
        };
        let mut query = sqlx::query(sql)
            .bind(id_bytes(account.0))
            .bind(i64::try_from(limit.get()).unwrap_or(i64::MAX));
        if let Some(cursor) = after {
            query = query.bind(id_bytes(cursor.0));
        }
        let rows = query.fetch_all(&self.pool).await.map_err(storage)?;
        let Some(first) = rows.first() else {
            return Err(KeyError::UnknownAccount);
        };
        let unnamed = u64::try_from(first.get::<i64, _>(5))
            .map_err(|_| StoreError("credential row count is negative".into()))?;
        report_unnamed_credentials(unnamed);
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            // The account's own row, with no credential in range.
            if row.get::<Option<&[u8]>, _>(0).is_none() {
                continue;
            }
            let key_id = stored_key_id(&row)?;
            entries.push((key_id, summary_from_row(&row, key_id)));
        }
        Ok(AccountKeyPage::from_rows(limit, entries, unnamed))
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
    ) -> Result<AdminReceipt<()>, KeyError> {
        self.insert_credential_as(record, Some((max_active, now)), None)
            .await
    }
}

impl PostgresStore {
    /// Revocation for either caller: unbound for an operator, or bound to an
    /// account and checked against a provisioner's scope inside the same
    /// transaction as the write (#39, #187).
    async fn revoke_key_as(
        &self,
        key_id: KeyId,
        now: Timestamp,
        provisioner: Option<(AccountId, &ProvisionerScope)>,
    ) -> Result<AdminReceipt<Revocation>, KeyError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // The row lock captures the actual predecessor, including a prior
            // retirement committed while this call waited. No account lock is
            // acquired after the credential lock.
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT account_id, revoked_at_us IS NOT NULL
                 FROM tollgate_credential_keys WHERE key_id = $1 FOR UPDATE",
                )
                .bind(id_bytes(key_id.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?
            .ok_or(KeyError::UnknownKey)?;
            let account_bytes: Vec<u8> = column(&row, 0)?;
            let account_id = AccountId(stored_id(&account_bytes, "credential account identifier")?);
            if let Some((account, scope)) = provisioner {
                // Another account's key discloses nothing, as revocation by
                // path answers for it.
                if account != account_id {
                    return Err(KeyError::UnknownKey);
                }
                // `origin` and `created_by` never change, so reading them
                // without a lock keeps the credential-first order.
                match provisioner_reach(&mut tx, account, scope).await? {
                    Reach::Reached => {}
                    Reach::UnknownAccount => return Err(KeyError::UnknownAccount),
                    Reach::NotProvisioned => return Err(KeyError::NotProvisioned),
                    Reach::NotOwned => return Err(KeyError::NotOwned),
                }
            }
            let revoked: bool = row.get(1);
            let before = AdminState::Credential {
                account_id,
                key_id,
                revoked,
            };
            let outcome = if revoked {
                Revocation::AlreadyRetired
            } else {
                sqlx::query(
                    "UPDATE tollgate_credential_keys SET revoked_at_us = $2 WHERE key_id = $1",
                )
                .bind(id_bytes(key_id.0))
                .bind(ts_micros(now))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
                Revocation::Retired
            };
            Ok(AdminReceipt::new(
                outcome,
                before,
                AdminState::Credential {
                    account_id,
                    key_id,
                    revoked: true,
                },
            ))
        }
        .await;
        finish_transaction(tx, result).await
    }

    async fn publish_key_snapshot_with_generation(
        &self,
        account: AccountId,
        key: KeyId,
        snapshot: PublishableSnapshot,
        allocate_generation: bool,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        let author = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        let generation = if allocate_generation {
            None
        } else {
            Some(submitted_generation(snapshot.generation)?)
        };
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            let (principal, revoked) =
                lock_account_key(&mut tx, account, key, self.waits.row).await?;
            if revoked {
                return Err(KeySnapshotError::Retired { key_id: key });
            }
            if snapshot.key_id != Some(key) {
                return Err(PublishSnapshotError::CredentialMismatch { key_id: key }.into());
            }
            if let Some(scope) = scope {
                require_provisioned(&mut tx, account, scope).await?;
            }
            // The hold is read under the snapshot row's lock, after the
            // account row's and before the ledger comparisons, so a racing
            // operator publication or withdrawal is ordered, never
            // overwritten, and is reported before any other refusal (#186).
            match publish_in_tx(
                &mut tx,
                principal,
                generation,
                snapshot,
                author,
                self.waits.row,
            )
            .await?
            {
                Authored::Written(published) => Ok((principal, published)),
                Authored::Held => Err(KeySnapshotError::OperatorHold),
            }
        }
        .await;
        let (principal, (written, published, before, after)) =
            finish_transaction(tx, result).await?;
        if written {
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(published),
            });
        }
        Ok(AdminReceipt::new((), before, after))
    }

    /// Withdraw a credential's snapshot for either authority, the hold read
    /// under the snapshot row's lock (#186).
    async fn remove_key_snapshot_as(
        &self,
        account: AccountId,
        key: KeyId,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, KeySnapshotError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // Credential, then account, then snapshot row: the order
            // publication takes them in.
            let (principal, _revoked) =
                lock_account_key(&mut tx, account, key, self.waits.row).await?;
            match scope {
                // A held account's live policy is the operator's to withdraw;
                // withdrawing a withdrawn one again is a no-op whoever asks.
                Some(scope) => {
                    require_provisioned(&mut tx, account, scope).await?;
                    let held = lock_row(
                        &mut tx,
                        sqlx::query(
                            "SELECT key_policy_held FROM tollgate_accounts
                             WHERE account_id = $1 FOR SHARE",
                        )
                        .bind(id_bytes(account.0)),
                        self.waits.row,
                    )
                    .await
                    .map_err(storage)?
                    .is_some_and(|row| row.get::<bool, _>(0));
                    if held
                        && let AdminState::Snapshot { revoked: false, .. } =
                            snapshot_audit_row(&mut tx, principal, self.waits.row).await?
                    {
                        return Err(KeySnapshotError::OperatorHold);
                    }
                }
                // The account row is taken before the removal looks at the
                // policy, so no publication can commit between what the
                // operator withdrew and what it holds.
                None => lock_account_exclusively(&mut tx, account, self.waits.row).await?,
            }
            let receipt = remove_in_tx(&mut tx, principal, self.waits.row).await?;
            // An operator's withdrawal of a policy that exists, again
            // included, holds the account's credential policies; one of a
            // policy that never existed records nothing (#186).
            if scope.is_none() && receipt.before != AdminState::Absent {
                hold_key_policy(&mut tx, account, self.waits.row).await?;
            }
            Ok::<_, KeySnapshotError>((principal, receipt))
        }
        .await;
        let (principal, receipt) = finish_transaction(tx, result).await?;
        self.announce_removal(principal, &receipt);
        Ok(receipt)
    }

    /// Account creation for either authority (#39). `origin` is written once
    /// here, as both the creator and the author of the opening status, and so
    /// is the creating provisioner identity, if any (#187).
    async fn create_account_as(
        &self,
        config: AccountConfig,
        origin: AdminAuthority,
        created_by: Option<ProvisionerIdentity>,
    ) -> Result<tollgate_store::AdminReceipt<()>, CreateAccountError> {
        let mut tx = self
            .begin_write()
            .await
            .map_err(|e| CreateAccountError::Storage(storage(e)))?;
        let inserted = sqlx::query(
            "INSERT INTO tollgate_accounts
             (account_id, balance, deposited, status, capacity_class, next_fence,
              usage_recorded, settlement_loss, overage_recorded, origin, status_set_by,
              created_by)
             VALUES ($1, $2, $2, $3, $4, 1, 0, 0, 0, $5, $5, $6)
             ON CONFLICT (account_id) DO NOTHING",
        )
        .bind(id_bytes(config.account_id.0))
        .bind(
            i64::try_from(config.initial_balance.get())
                .map_err(|_| CreateAccountError::UnitsOutOfRange)?,
        )
        .bind(config.status.as_str())
        .bind(config.capacity_class.as_str())
        .bind(origin.as_str())
        .bind(created_by.as_ref().map(ProvisionerIdentity::as_str))
        .execute(&mut *tx)
        .await
        .map_err(|e| CreateAccountError::Storage(storage(e)))?;
        if inserted.rows_affected() == 0 {
            return Err(CreateAccountError::AlreadyExists);
        }
        // A release that accepted a snapshot ahead of its account may have
        // left one here. The new ledger row decides its status and class, in
        // the transaction that creates the row.
        let mut pushes = Vec::new();
        for (path, value) in [
            ("{status}", config.status.as_str()),
            ("{capacity_class}", config.capacity_class.as_str()),
        ] {
            let restamped = republish_patched_snapshots(&mut tx, config.account_id, path, value)
                .await
                .map_err(CreateAccountError::Storage)?;
            pushes.extend(restamped.pushes);
        }
        match adopt_account_limits(&mut tx, config.account_id).await {
            Ok(restamped) => pushes.extend(restamped.into_iter().flat_map(|r| r.pushes)),
            // Planned before anything is written, so the account is created
            // without limits and the next publication sets them.
            Err(error @ SetLimitsError::Unpublishable { .. }) => tracing::error!(
                account = %config.account_id,
                %error,
                "stored snapshots do not fit one set of account limits"
            ),
            Err(SetLimitsError::Storage(error)) => {
                return Err(CreateAccountError::Storage(error));
            }
            Err(error) => {
                return Err(CreateAccountError::Storage(StoreError(error.to_string())));
            }
        }
        tx.commit()
            .await
            .map_err(|e| CreateAccountError::Storage(storage(e)))?;
        for push in pushes {
            self.push_to_subscribers(push);
        }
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

    /// The one budget-schedule write, for either authority (#186): the hold
    /// is read under the account row's `FOR UPDATE` lock, as for status.
    async fn set_budget_as(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, BudgetError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        // No deposit here, leaving a billing cycle included (#186). Were
        // setting a schedule also a funding operation, an operator correcting
        // a mistyped allowance would fund the account twice, and there would
        // be no way to describe next month's budget without paying it today.
        // The first allowance arrives at the first `roll_period` after this
        // lands.
        //
        // All three columns are written together, NULL together, which is what
        // the row's all-or-nothing CHECK enforces: half a schedule satisfies
        // neither branch of the rollover.
        let allowance_column = schedule
            .map(|s| i64::try_from(s.allowance.get()))
            .transpose()
            .map_err(|_| BudgetError::UnitsOutOfRange)?;
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // A self-join's `previous` alias retains its statement snapshot
            // after waiting for a writer. Lock first so the receipt observes
            // the committed predecessor, then update under that same lock.
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT budget_allowance, budget_period, budget_rollover, period_start_us,
                            billing_cycle_start_us, billing_cycle_end_us, billing_cycle_allowance,
                            billing_cycle_starts, billing_cycle_operator_funded,
                            origin, budget_held, created_by
                     FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
                )
                .bind(id_bytes(account.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?
            .ok_or(BudgetError::UnknownAccount)?;
            let before = decode_schedule(row.get(0), row.get(1), row.get(2))?;
            let period_start_us: i64 = row.get(3);
            let origin = decode_authority(row.get::<String, _>(9))?;
            let before_held: bool = row.get(10);
            if authority == AdminAuthority::Provisioner && origin != AdminAuthority::Provisioner {
                return Err(BudgetError::NotProvisioned);
            }
            if let Some(scope) = scope
                && !scope.reaches(decode_creator(row.get(11))?.as_ref())
            {
                return Err(BudgetError::NotOwned);
            }
            // Read under the same row lock as the write, so a racing operator
            // change is ordered, never lost (#186).
            if authority == AdminAuthority::Provisioner && before_held && before != schedule {
                return Err(BudgetError::OperatorHold);
            }
            let held = before_held || authority == AdminAuthority::Operator;
            let billing =
                |s: Option<BudgetSchedule>| s.is_some_and(|s| s.period == Period::BillingCycle);
            let cycle = decode_cycle(&row, 4)?;
            // Leaving a cycle expires its allowance, so a provisioner may not
            // leave one an operator funded while it is open (#186).
            let period_start = micros_ts(period_start_us, "period_start_us")?;
            if authority == AdminAuthority::Provisioner
                && billing(before)
                && !billing(schedule)
                && cycle.is_some_and(|cycle| cycle.holds_against_leaving(now, period_start))
            {
                return Err(BudgetError::OperatorHold);
            }
            // The receipt of a change that moves the period records the
            // period with the schedule (#186); columns are period start,
            // billing end, allowance, deposited, expired.
            let budget_period = |schedule: Option<BudgetSchedule>,
                                 held: bool,
                                 row: &PgRow|
             -> Result<AdminState, StoreError> {
                Ok(AdminState::BudgetPeriod {
                    schedule,
                    held,
                    period_start: micros_ts(row.get(0), "period_start_us")?,
                    period_end: row
                        .get::<Option<i64>, _>(1)
                        .map(|micros| micros_ts(micros, "billing_period_end_us"))
                        .transpose()?,
                    allowance: to_units(row.get(2), "allowance_balance")?,
                    deposited: to_units(row.get(3), "deposited")?,
                    expired: to_units(row.get(4), "expired")?,
                })
            };
            let period_sql = "SELECT period_start_us, billing_period_end_us, allowance_balance,
                                     deposited, expired
                              FROM tollgate_accounts WHERE account_id = $1";
            let moves_period = billing(before) != billing(schedule);
            let before_state = if moves_period {
                let current = sqlx::query(period_sql)
                    .bind(id_bytes(account.0))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
                budget_period(before, before_held, &current)?
            } else {
                AdminState::Budget {
                    schedule: before,
                    held: before_held,
                }
            };
            let statement = match (billing(before), billing(schedule)) {
                // Into a billing cycle: the calendar period's end is when its
                // allowance expires if no billing period starts first.
                (false, true) => {
                    let carried =
                        before.and_then(|calendar| calendar.period.end_after(period_start));
                    let end =
                        tollgate_store::billing::end_on_entry(cycle, carried, now, period_start);
                    sqlx::query(
                        "UPDATE tollgate_accounts
                         SET budget_allowance = $2, budget_period = $3, budget_rollover = $4,
                             budget_held = $5, billing_period_end_us = $6
                         WHERE account_id = $1",
                    )
                    .bind(id_bytes(account.0))
                    .bind(allowance_column)
                    .bind(schedule.map(|s| s.period.as_str()))
                    .bind(schedule.map(|s| s.rollover.as_str()))
                    .bind(held)
                    .bind(end.map(ts_micros))
                }
                // Out of one: the paid allowance expires now and nothing is
                // deposited. The next period begins strictly later so its
                // leases lapse; a calendar schedule is funded by the rollover
                // (#186).
                (true, false) => {
                    let next_start =
                        ts_micros(tollgate_store::billing::period_after_leaving(period_start)?);
                    sqlx::query(
                        "UPDATE tollgate_accounts
                         SET budget_allowance = $2, budget_period = $3, budget_rollover = $4,
                             budget_held = $5,
                             expired = expired + allowance_balance,
                             balance = balance - allowance_balance,
                             allowance_balance = 0,
                             period_start_us = $6,
                             billing_period_end_us = NULL
                         WHERE account_id = $1",
                    )
                    .bind(id_bytes(account.0))
                    .bind(allowance_column)
                    .bind(schedule.map(|s| s.period.as_str()))
                    .bind(schedule.map(|s| s.rollover.as_str()))
                    .bind(held)
                    .bind(next_start)
                }
                (false, false) | (true, true) => sqlx::query(
                    "UPDATE tollgate_accounts
                     SET budget_allowance = $2, budget_period = $3, budget_rollover = $4,
                         budget_held = $5
                     WHERE account_id = $1",
                )
                .bind(id_bytes(account.0))
                .bind(allowance_column)
                .bind(schedule.map(|s| s.period.as_str()))
                .bind(schedule.map(|s| s.rollover.as_str()))
                .bind(held),
            };
            statement.execute(&mut *tx).await.map_err(storage)?;
            let after_state = if moves_period {
                let current = sqlx::query(period_sql)
                    .bind(id_bytes(account.0))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
                budget_period(schedule, held, &current)?
            } else {
                AdminState::Budget { schedule, held }
            };
            Ok(AdminReceipt::new((), before_state, after_state))
        }
        .await;
        finish_transaction(tx, result).await
    }

    /// The one billing-period start, for either authority (#186): a
    /// provisioner's provenance and ownership are read under the account row
    /// lock that serializes every start, before the id's history.
    async fn start_period_as(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        let ends_at = tollgate_store::billing::whole_micros(start.ends_at)?;
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // The account row's lock serializes every start on the account, so
            // the history read below sees any racing start of the same id that
            // committed first, and the id, schedule, ceiling and deposit are
            // judged against one state.
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT budget_allowance, budget_period, budget_rollover, period_start_us,
                            billing_period_end_us, allowance_balance, deposited, expired,
                            billing_cycle_start_us, billing_cycle_end_us, billing_cycle_allowance,
                            billing_cycle_starts, billing_cycle_operator_funded, origin,
                            created_by
                     FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
                )
                .bind(id_bytes(account.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?
            .ok_or(BillingPeriodError::UnknownAccount)?;
            // A provisioner's provenance and ownership, under the same lock
            // and before the id's history (#187).
            if let Some(scope) = scope {
                if decode_authority(row.get::<String, _>(13))? != AdminAuthority::Provisioner {
                    return Err(BillingPeriodError::NotProvisioned);
                }
                if !scope.reaches(decode_creator(row.get(14))?.as_ref()) {
                    return Err(BillingPeriodError::NotOwned);
                }
            }
            let state = |row: &PgRow| -> Result<AdminState, StoreError> {
                Ok(AdminState::Period {
                    period_start: micros_ts(row.get(0), "period_start_us")?,
                    period_end: row
                        .get::<Option<i64>, _>(1)
                        .map(|micros| micros_ts(micros, "billing_period_end_us"))
                        .transpose()?,
                    allowance: to_units(row.get(2), "allowance_balance")?,
                    deposited: to_units(row.get(3), "deposited")?,
                    expired: to_units(row.get(4), "expired")?,
                })
            };
            let state_sql = "SELECT period_start_us, billing_period_end_us, allowance_balance,
                                    deposited, expired
                             FROM tollgate_accounts WHERE account_id = $1";
            let history = sqlx::query(
                "SELECT started_at_us, ends_at_us, allowance FROM tollgate_billing_periods
                 WHERE account_id = $1 AND period_id = $2",
            )
            .bind(id_bytes(account.0))
            .bind(start.period_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            if let Some(existing) = history {
                let existing = BillingPeriod {
                    period_id: start.period_id.clone(),
                    started_at: micros_ts(existing.get(0), "started_at_us")?,
                    ends_at: micros_ts(existing.get(1), "ends_at_us")?,
                    allowance: to_units(existing.get(2), "billing period allowance")?,
                };
                if existing.ends_at != ends_at {
                    return Err(BillingPeriodError::Conflict { existing });
                }
                let current = sqlx::query(state_sql)
                    .bind(id_bytes(account.0))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
                let current = state(&current)?;
                return Ok(AdminReceipt::new(
                    BillingPeriodOutcome::AlreadyStarted { period: existing },
                    current,
                    current,
                ));
            }
            let schedule = decode_schedule(row.get(0), row.get(1), row.get(2))?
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
            // The account's current cycle decides whether this start opens a
            // cycle or amends the open one (#186), read under the row lock
            // that serializes every start on the account.
            let cycle = decode_cycle(&row, 8)?;
            let plan = tollgate_store::billing::plan_start(
                cycle,
                schedule.allowance,
                ends_at,
                now,
                micros_ts(row.get(3), "period_start_us")?,
            )?;
            let deposited: i64 = row.get(6);
            let before = sqlx::query(state_sql)
                .bind(id_bytes(account.0))
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
            let before = state(&before)?;
            let units = |units: CostUnits| {
                i64::try_from(units.get())
                    .ok()
                    .filter(|units| deposited.checked_add(*units).is_some())
                    .ok_or(BillingPeriodError::UnitsOutOfRange)
            };
            let (after, outcome, period) = match plan {
                tollgate_store::StartPlan::NewCycle { started_at, .. } => {
                    let allowance = units(schedule.allowance)?;
                    let expired = to_units(row.get(5), "allowance_balance")?;
                    let after = sqlx::query(
                        "UPDATE tollgate_accounts
                         SET deposited = deposited + $2,
                             expired = expired + allowance_balance,
                             balance = balance - allowance_balance + $2,
                             allowance_balance = $2,
                             period_start_us = $3,
                             billing_period_end_us = $4
                         WHERE account_id = $1
                         RETURNING period_start_us, billing_period_end_us, allowance_balance,
                                   deposited, expired",
                    )
                    .bind(id_bytes(account.0))
                    .bind(allowance)
                    .bind(ts_micros(started_at))
                    .bind(ts_micros(ends_at))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
                    let period = BillingPeriod {
                        period_id: start.period_id.clone(),
                        started_at,
                        ends_at,
                        allowance: schedule.allowance,
                    };
                    let outcome = BillingPeriodOutcome::Started {
                        period: period.clone(),
                        expired,
                    };
                    (after, outcome, period)
                }
                tollgate_store::StartPlan::Amend {
                    started_at,
                    deposit,
                    allowance,
                } => {
                    let units = units(deposit)?;
                    let after = sqlx::query(
                        "UPDATE tollgate_accounts
                         SET deposited = deposited + $2,
                             balance = balance + $2,
                             allowance_balance = allowance_balance + $2,
                             billing_period_end_us = $3
                         WHERE account_id = $1
                         RETURNING period_start_us, billing_period_end_us, allowance_balance,
                                   deposited, expired",
                    )
                    .bind(id_bytes(account.0))
                    .bind(units)
                    .bind(ts_micros(ends_at))
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
                    let period = BillingPeriod {
                        period_id: start.period_id.clone(),
                        started_at,
                        ends_at,
                        allowance,
                    };
                    let outcome = BillingPeriodOutcome::Amended {
                        period: period.clone(),
                        deposited: deposit,
                    };
                    (after, outcome, period)
                }
            };
            let after = state(&after)?;
            let cycle_allowance = i64::try_from(period.allowance.get())
                .map_err(|_| BillingPeriodError::UnitsOutOfRange)?;
            sqlx::query(
                "INSERT INTO tollgate_billing_periods
                     (account_id, period_id, started_at_us, ends_at_us, allowance)
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(id_bytes(account.0))
            .bind(period.period_id.as_str())
            .bind(ts_micros(period.started_at))
            .bind(ts_micros(period.ends_at))
            .bind(cycle_allowance)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            // A new cycle's start, end and allowance, or the open cycle's
            // start with its new end and highest allowance: the period
            // recorded, with the cycle's start count and whether an operator
            // funded it.
            let next = tollgate_store::BillingCycle::after(
                cycle,
                plan,
                period.allowance,
                period.ends_at,
                scope.is_none(),
            );
            sqlx::query(
                "UPDATE tollgate_accounts
                 SET billing_cycle_start_us = $2, billing_cycle_end_us = $3,
                     billing_cycle_allowance = $4, billing_cycle_starts = $5,
                     billing_cycle_operator_funded = $6
                 WHERE account_id = $1",
            )
            .bind(id_bytes(account.0))
            .bind(ts_micros(next.started_at))
            .bind(ts_micros(next.ends_at))
            .bind(cycle_allowance)
            .bind(i32::try_from(next.starts).map_err(|_| BillingPeriodError::UnitsOutOfRange)?)
            .bind(next.operator_funded)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            Ok(AdminReceipt::new(outcome, before, after))
        }
        .await;
        finish_transaction(tx, result).await
    }

    /// Limits and the hold are ordered by the account row, together with the
    /// snapshots that carry the limits.
    async fn set_limits_as(
        &self,
        account: AccountId,
        limits: AccountLimits,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        limits
            .rate()
            .check_enforceable()
            .map_err(SetLimitsError::Unenforceable)?;
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT status, account_limits, limits_revision, origin, created_by, limits_held,
                            key_policy_held
                     FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
                )
                .bind(id_bytes(account.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?
            .ok_or(SetLimitsError::UnknownAccount)?;
            if let Some(scope) = scope {
                if decode_authority(row.get::<String, _>(3))? != AdminAuthority::Provisioner {
                    return Err(SetLimitsError::NotProvisioned);
                }
                if !scope.reaches(decode_creator(row.get(4))?.as_ref()) {
                    return Err(SetLimitsError::NotOwned);
                }
            }
            if decode_status(row.get::<String, _>(0))? == AccountStatus::Closed {
                return Err(SetLimitsError::AccountClosed);
            }
            let current = row
                .get::<Option<serde_json::Value>, _>(1)
                .map(decode_account_limits)
                .transpose()?;
            let current_revision = decode_limits_revision(row.get::<i64, _>(2))?;
            let before_held: bool = row.get(5);
            let policy_held: bool = row.get(6);
            let changed = current != Some(limits);
            // The account-wide limits are stamped into every live snapshot, so
            // an operator's credential policy holds them too (#205).
            if scope.is_some() && (before_held || policy_held) && changed {
                return Err(SetLimitsError::OperatorHold);
            }
            let before = AdminState::AccountLimits {
                limits: current,
                revision: current_revision,
                held: before_held,
            };
            let held = before_held || scope.is_none();
            if !changed && before_held == held {
                return Ok((before, before, None));
            }
            let revision = current_revision
                .checked_add(u32::from(changed))
                .ok_or_else(|| StoreError("account limits revision overflow".into()))?;
            let planned = if changed {
                let (live, unreadable) = live_snapshots(&mut tx, account).await?;
                Some((plan_relimit(live, limits, revision)?, unreadable))
            } else {
                None
            };
            store_account_limits(&mut tx, account, limits, revision, held).await?;
            let restamped = match planned {
                Some((planned, unreadable)) => {
                    Some(apply_relimit(&mut tx, planned, unreadable).await?)
                }
                None => None,
            };
            let after = AdminState::AccountLimits {
                limits: Some(limits),
                revision,
                held,
            };
            Ok((before, after, restamped))
        }
        .await;
        let (before, after, restamped) = finish_transaction(tx, result).await?;
        let mut change = StatusChange::default();
        if let Some(restamped) = restamped {
            change.republished = restamped.republished;
            change.unreadable = restamped.unreadable;
            if pushes_exceed_capacity(restamped.pushes.len()) {
                tracing::warn!(
                    %account,
                    principals = restamped.pushes.len(),
                    capacity = PUSH_CHANNEL_CAPACITY,
                    "account limits change emitted more pushes than the channel holds; \
                     subscribers will resync"
                );
            }
            for push in restamped.pushes {
                self.push_to_subscribers(push);
            }
        }
        Ok(AdminReceipt::new(change, before, after))
    }

    /// The one capacity-class transition, for either authority (#186). The
    /// hold and the write share the account row's `FOR UPDATE` lock, as they
    /// do for status, so an operator change racing a provisioner's is ordered,
    /// never lost.
    async fn set_class_as(
        &self,
        account: AccountId,
        class: CapacityClass,
        scope: Option<&ProvisionerScope>,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        // The grant is the identity's, so it is decided before the account
        // is read, a repeat of the current class included (#186).
        if scope.is_some_and(|scope| !scope.grants(class)) {
            return Err(SetStatusError::ClassNotGranted);
        }
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // `FOR UPDATE` for the reason `set_status_as` takes it: the
            // account row's lock is the serialization point, so two concurrent
            // class changes cannot interleave their snapshot updates and leave
            // the ledger saying one thing while some snapshots say another.
            // It also serialises against a concurrent status change, which is
            // what keeps the two account-owned facts from racing each other's
            // republications.
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT status, capacity_class, origin, capacity_class_held, created_by
                 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
                )
                .bind(id_bytes(account.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?
            .ok_or(SetStatusError::UnknownAccount)?;

            let before = decode_capacity_class(row.get::<String, _>(1))?;
            let origin = decode_authority(row.get::<String, _>(2))?;
            let before_held: bool = row.get(3);
            if authority == AdminAuthority::Provisioner && origin != AdminAuthority::Provisioner {
                return Err(SetStatusError::NotProvisioned);
            }
            if let Some(scope) = scope
                && !scope.reaches(decode_creator(row.get(4))?.as_ref())
            {
                return Err(SetStatusError::NotOwned);
            }
            // Closed is terminal, so reclassifying is meaningless. Unlike a
            // status change there is no "already at the target" escape: every
            // class is equally meaningless on a closed account. Rolling back
            // here is what makes the refusal change nothing.
            if decode_status(row.get::<String, _>(0))? == AccountStatus::Closed {
                return Err(SetStatusError::AccountClosed);
            }
            // A provisioner may repeat a held class, which changes nothing,
            // but not change it. Read under the same row lock as the write.
            if authority == AdminAuthority::Provisioner && before_held && before != class {
                return Err(SetStatusError::OperatorHold);
            }
            let held = before_held || authority == AdminAuthority::Operator;

            sqlx::query(
                "UPDATE tollgate_accounts SET capacity_class = $2, capacity_class_held = $3
                 WHERE account_id = $1",
            )
            .bind(id_bytes(account.0))
            .bind(class.as_str())
            .bind(held)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;

            let restamped =
                republish_patched_snapshots(&mut tx, account, "{capacity_class}", class.as_str())
                    .await?;
            Ok(((before, before_held, held), restamped))
        }
        .await;

        let (
            (before, before_held, held),
            Restamped {
                pushes,
                republished,
                unreadable,
            },
        ) = finish_transaction(tx, result).await?;
        if pushes_exceed_capacity(pushes.len()) {
            tracing::warn!(
                %account,
                principals = pushes.len(),
                capacity = PUSH_CHANNEL_CAPACITY,
                "capacity class change emitted more pushes than the channel holds; \
                 subscribers will resync"
            );
        }
        for push in pushes {
            self.push_to_subscribers(push);
        }
        Ok(AdminReceipt::new(
            StatusChange {
                // Rows that changed durably, readable or not — the same
                // accounting `set_status_as` reports.
                republished,
                unreadable,
            },
            AdminState::CapacityClass {
                capacity_class: before,
                held: before_held,
            },
            AdminState::CapacityClass {
                capacity_class: class,
                held,
            },
        ))
    }

    /// The one status transition, for either authority (#39). The hold and the
    /// write share the account row's `FOR UPDATE` lock, so an operator
    /// suspension racing a provisioner activation is ordered, never lost.
    async fn set_status_as(
        &self,
        account: AccountId,
        status: AccountStatus,
        scope: Option<&ProvisionerScope>,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        let authority = scope.map_or(AdminAuthority::Operator, |_| AdminAuthority::Provisioner);
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // The account row first, and its lock is the serialization point:
            // two concurrent status changes cannot interleave their snapshot
            // updates, so "ledger says Active, snapshots say Suspended" is
            // unrepresentable rather than merely unlikely.
            let row = lock_row(&mut tx, sqlx::query(
                "SELECT status, origin, status_set_by, created_by
                 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
            )
            .bind(id_bytes(account.0)), self.waits.row).await
            .map_err(storage)?
            .ok_or(SetStatusError::UnknownAccount)?;

            let before = decode_status(row.get::<String, _>(0))?;
            let origin = decode_authority(row.get::<String, _>(1))?;
            let before_set_by = decode_authority(row.get::<String, _>(2))?;
            if authority == AdminAuthority::Provisioner && origin != AdminAuthority::Provisioner {
                return Err(SetStatusError::NotProvisioned);
            }
            if let Some(scope) = scope
                && !scope.reaches(decode_creator(row.get(3))?.as_ref())
            {
                return Err(SetStatusError::NotOwned);
            }
            if before == AccountStatus::Closed && status != AccountStatus::Closed {
                // Terminal, and the refusal changes nothing: no ledger write,
                // no generation bump. Rolling back here is what makes that so.
                return Err(SetStatusError::AccountClosed);
            }
            if authority == AdminAuthority::Provisioner
                && before != status
                && before_set_by == AdminAuthority::Operator
            {
                return Err(SetStatusError::OperatorHold);
            }
            // A provisioner repeating an activation changes nothing, not even
            // the author: an operator who reactivated keeps that authorship.
            let set_by = if authority == AdminAuthority::Provisioner && before == status {
                before_set_by
            } else {
                authority
            };

            sqlx::query(
                "UPDATE tollgate_accounts SET status = $2, status_set_by = $3 WHERE account_id = $1",
            )
                .bind(id_bytes(account.0))
                .bind(status.as_str())
                .bind(set_by.as_str())
                .execute(&mut *tx)
                .await
                .map_err(storage)?;

            let restamped =
                republish_patched_snapshots(&mut tx, account, "{status}", status.as_str()).await?;
            Ok(((before, before_set_by, set_by), restamped))
        }
        .await;

        let (
            (before, before_set_by, set_by),
            Restamped {
                pushes,
                republished,
                unreadable,
            },
        ) = finish_transaction(tx, result).await?;
        // Publish only after commit, as with snapshot publication itself.
        if pushes_exceed_capacity(pushes.len()) {
            tracing::warn!(
                %account,
                principals = pushes.len(),
                capacity = PUSH_CHANNEL_CAPACITY,
                "status change emitted more pushes than the channel holds; subscribers will resync"
            );
        }
        for push in pushes {
            self.push_to_subscribers(push);
        }
        Ok(AdminReceipt::new(
            StatusChange {
                // Every row that changed durably, `unreadable` of them pushed as
                // unreadable or, with no nameable principal, not at all. The
                // caller is told both numbers.
                republished,
                unreadable,
            },
            AdminState::Status {
                status: before,
                set_by: before_set_by,
            },
            AdminState::Status { status, set_by },
        ))
    }

    /// Both issuance APIs enter the same account-first transaction. The lock
    /// covers the optional bound check, unique-index insertion, foreign-key
    /// check and revision trigger through commit. Acquiring it after inserting
    /// would invert the bounded issuer's order and permit a deadlock.
    async fn insert_credential_as(
        &self,
        record: KeyRecord,
        bound: Option<(NonZeroUsize, Timestamp)>,
        scope: Option<&ProvisionerScope>,
    ) -> Result<AdminReceipt<()>, KeyError> {
        tollgate_store::CredentialRecord::from(record.clone())
            .validate()
            .map_err(|_| KeyError::PrincipalMismatch)?;
        let mut tx = self
            .begin_write()
            .await
            .map_err(|e| KeyError::Storage(storage(e)))?;
        // Take the account row first. Counting and inserting without it is the
        // race this method exists to prevent: under READ COMMITTED neither
        // transaction sees the other's uncommitted credential, so both count
        // `max_active - 1`, both insert, and the account ends up over the
        // bound with no error raised anywhere. This is the same row
        // `set_account_status` and `acquire` serialise on, so an issuance in
        // flight also orders against a suspension.
        let account = lock_row(
            &mut tx,
            sqlx::query(ACCOUNT_LOCK_SQL).bind(id_bytes(record.account_id.0)),
            self.waits.row,
        )
        .await
        .map_err(|e| KeyError::Storage(storage(e)))?;
        if account.is_none() {
            return Err(KeyError::UnknownAccount);
        }
        // A provisioner's scope, checked under the same account lock as the
        // bound and the write (#39, #187).
        if let Some(scope) = scope {
            match provisioner_reach(&mut tx, record.account_id, scope).await? {
                Reach::Reached => {}
                Reach::UnknownAccount => return Err(KeyError::UnknownAccount),
                Reach::NotProvisioned => return Err(KeyError::NotProvisioned),
                Reach::NotOwned => return Err(KeyError::NotOwned),
            }
        }

        if let Some((max_active, now)) = bound {
            // Identity before the bound, and the order is load-bearing. A caller
            // that lost the response resends the same `key_id`; by then its own
            // successful write may have filled the bound, and answering
            // `ActiveKeyLimit` would tell it to retire a credential when in fact
            // its first call worked. `AlreadyExists` is both true and what makes
            // the retry safe (GL-121).
            let existing: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM tollgate_credential_keys WHERE key_id = $1 OR principal = $2",
            )
            .bind(id_bytes(record.key_id.0))
            .bind(id_bytes(record.principal.0))
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| KeyError::Storage(storage(e)))?;
            if existing.is_some() {
                return Err(KeyError::AlreadyExists);
            }

            let cutoff = StoredInstant::from(now);
            let live: i64 = sqlx::query_scalar(LIVE_KEY_COUNT_SQL)
                .bind(id_bytes(record.account_id.0))
                .bind(cutoff.micros)
                .bind(cutoff.submicro_nanos)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| KeyError::Storage(storage(e)))?;
            if u128::from(live.max(0).unsigned_abs())
                >= u128::try_from(max_active.get()).unwrap_or(u128::MAX)
            {
                return Err(KeyError::ActiveKeyLimit { limit: max_active });
            }
        }

        let expiry = record.not_after.map(StoredInstant::from);
        let result = sqlx::query(
            "INSERT INTO tollgate_credential_keys
             (key_id, account_id, principal, digest, not_after_floor_us,
              not_after_submicro_ns, not_after_is_lower_bound, revoked_at_us)
             VALUES ($1, $2, $3, $4, $5, $6, FALSE, NULL)
             ON CONFLICT (key_id) DO NOTHING",
        )
        .bind(id_bytes(record.key_id.0))
        .bind(id_bytes(record.account_id.0))
        .bind(id_bytes(record.principal.0))
        .bind(record.digest.to_vec())
        .bind(expiry.map(|expiry| expiry.micros))
        .bind(expiry.map(|expiry| expiry.submicro_nanos))
        .execute(&mut *tx)
        .await;
        let outcome = match result {
            Ok(done) if done.rows_affected() == 0 => Err(KeyError::AlreadyExists),
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                Err(KeyError::AlreadyExists)
            }
            // No arm for the foreign key, deliberately. The account row was
            // taken `FOR UPDATE` above and its absence already answered
            // `UnknownAccount`; nothing in this crate deletes an account, so a
            // violation here cannot mean "no such account". It would mean the
            // row vanished under a held lock, and reporting that as a caller
            // error would absorb storage corruption as a routine refusal --
            // the caller would retire a credential over a broken database.
            // `Storage` is the truthful answer, and the mutation gate is what
            // noticed the old arm could not be reached to be tested.
            Err(e) => Err(KeyError::Storage(storage(e))),
        };
        outcome?;
        tx.commit()
            .await
            .map_err(|e| KeyError::Storage(storage(e)))?;
        Ok(AdminReceipt::new(
            (),
            AdminState::Absent,
            AdminState::Credential {
                account_id: record.account_id,
                key_id: record.key_id,
                revoked: false,
            },
        ))
    }
}

/// The credential id every credential selection returns first.
fn stored_key_id(row: &sqlx::postgres::PgRow) -> Result<KeyId, StoreError> {
    stored_id(&column::<Vec<u8>>(row, 0)?, "credential identifier").map(KeyId)
}

/// One column of a stored credential. A value the schema forbids, a NULL in
/// particular, is an unreadable row rather than a panic that would take every
/// other row's read with it.
fn column<'r, T>(row: &'r sqlx::postgres::PgRow, index: usize) -> Result<T, StoreError>
where
    T: sqlx::Decode<'r, Postgres> + sqlx::Type<Postgres>,
{
    row.try_get(index).map_err(storage)
}

fn report_unnamed_credentials(unnamed: u64) {
    if let Some(rows) = std::num::NonZeroU64::new(unnamed) {
        tracing::error!(
            rows = rows.get(),
            "stored credentials have identifiers that are not 16 bytes; they are withheld"
        );
    }
}

fn summary_from_row(row: &sqlx::postgres::PgRow, key_id: KeyId) -> Result<KeySummary, StoreError> {
    let not_after = match (column(row, 1)?, column(row, 2)?) {
        (None, None) if !column::<bool>(row, 3)? => None,
        (Some(micros), Some(submicro_nanos)) => Some(
            StoredInstant {
                micros,
                submicro_nanos,
            }
            .timestamp()?,
        ),
        _ => return Err(StoreError("incomplete stored credential expiry".into())),
    };
    Ok(KeySummary {
        key_id,
        not_after,
        revoked_at: column::<Option<i64>>(row, 4)?
            .map(|micros| {
                StoredInstant {
                    micros,
                    submicro_nanos: 0,
                }
                .timestamp()
            })
            .transpose()?,
    })
}

fn credential_from_row(row: &sqlx::postgres::PgRow) -> Result<KeyRecord, StoreError> {
    let id = |index| stored_id(&column::<Vec<u8>>(row, index)?, "credential identifier");
    let key_id = stored_key_id(row)?;
    let not_after = match (column(row, 4)?, column(row, 5)?) {
        (None, None) if !column::<bool>(row, 6)? => None,
        (Some(micros), Some(submicro_nanos)) => Some(
            StoredInstant {
                micros,
                submicro_nanos,
            }
            .timestamp()?,
        ),
        _ => return Err(StoreError("incomplete stored credential expiry".into())),
    };
    Ok(KeyRecord {
        key_id,
        account_id: AccountId(id(1)?),
        principal: Principal(id(2)?),
        digest: digest_from(column::<Vec<u8>>(row, 3)?.as_slice(), key_id)?,
        not_after,
    })
}

/// One page of the feed in key-id order, each row marked when another active
/// credential states its principal, on this page or any other. The page is
/// joined to the principals it shares, so the check is one index probe per row,
/// and one scan of the table if the unique constraint that forbids sharing has
/// been removed.
macro_rules! credential_page_sql {
    ($from_cursor:literal) => {
        concat!(
            "WITH page AS MATERIALIZED (
                 SELECT key_id, account_id, principal, digest, not_after_floor_us,
                        not_after_submicro_ns, not_after_is_lower_bound
                 FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
                 AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
                      OR (not_after_floor_us, not_after_submicro_ns) > ($1, $2))
                 AND key_id ",
            $from_cursor,
            " $3
                 AND octet_length(key_id) = 16 ORDER BY key_id LIMIT $4
             ), shared AS (
                 SELECT principal FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
                 AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
                      OR (not_after_floor_us, not_after_submicro_ns) > ($1, $2))
                 AND principal IN (SELECT principal FROM page)
                 GROUP BY principal HAVING count(*) > 1
             )
             SELECT page.*, shared.principal IS NOT NULL
             FROM page LEFT JOIN shared ON shared.principal = page.principal
             ORDER BY page.key_id"
        )
    };
}

#[async_trait]
impl tollgate_store::KeySource for PostgresStore {
    async fn active_keys_page(
        &self,
        now: Timestamp,
        after: Option<KeyId>,
        limit: NonZeroUsize,
    ) -> Result<tollgate_store::KeyPage, StoreError> {
        validate_key_page_limit(limit)?;
        let cutoff = StoredInstant::from(now);
        // One short snapshot per page, never a transaction held across HTTP
        // requests. Revision and records therefore cannot describe two commits.
        let mut tx = self.pool.begin().await.map_err(storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        let revision: i64 =
            sqlx::query_scalar("SELECT revision FROM tollgate_credential_revision WHERE singleton")
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
        let revision = u64::try_from(revision)
            .map_err(|_| StoreError("credential revision is negative".into()))?;
        // Rows whose id is not sixteen bytes cannot be named or used as a
        // cursor, so they are counted instead, once per drain.
        let unnamed: i64 = if after.is_none() {
            sqlx::query_scalar(
                "SELECT count(*) FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
                 AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
                      OR (not_after_floor_us, not_after_submicro_ns) > ($1, $2))
                 AND octet_length(key_id) <> 16",
            )
            .bind(cutoff.micros)
            .bind(cutoff.submicro_nanos)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?
        } else {
            0
        };
        let unnamed = u64::try_from(unnamed)
            .map_err(|_| StoreError("credential row count is negative".into()))?;
        report_unnamed_credentials(unnamed);
        let mut page = tollgate_store::KeyPageBuilder::new(after, limit);
        let mut cursor = after;
        // Lookahead of one past the limit. Only a page withholding rows reads a
        // second time, and the builder refuses a row after at most twice that.
        'read: loop {
            // Separate SQL shapes preserve an indexable range in prepared plans.
            let sql = if cursor.is_some() {
                credential_page_sql!(">")
            } else {
                credential_page_sql!(">=")
            };
            let rows = sqlx::query(sql)
                .bind(cutoff.micros)
                .bind(cutoff.submicro_nanos)
                .bind(id_bytes(cursor.unwrap_or(KeyId(0)).0))
                .bind((limit.get() + 1) as i64)
                .fetch_all(&mut *tx)
                .await
                .map_err(storage)?;
            let exhausted = rows.len() <= limit.get();
            for row in rows {
                let key_id = stored_key_id(&row)?;
                let record = if row.get::<bool, _>(7) {
                    Err(tollgate_store::shared_principal_error())
                } else {
                    credential_from_row(&row).map(tollgate_store::CredentialRecord::from)
                };
                cursor = Some(key_id);
                if !page.offer(key_id, record) {
                    break 'read;
                }
            }
            if exhausted {
                break;
            }
        }
        tx.commit().await.map_err(storage)?;
        page.finish(revision, now, unnamed)
    }
}

#[cfg(test)]
mod stored_id_tests {
    use super::StoredId;

    #[test]
    fn malformed_storage_id_explains_both_accepted_representations() {
        let error = serde_json::from_value::<StoredId>(serde_json::Value::Bool(true)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("a legacy u64 number or a canonical 128-bit identifier string"),
            "unexpected diagnostic: {error}"
        );
    }
}

/// PostgreSQL's snapshot JSON predates the portable HTTP identifier contract.
/// Keep this boundary explicit so existing rows remain readable and ordinary
/// legacy-range writes remain rollback-safe while high-bit ids finally work.
///
/// **Two facts in this table follow opposite rules, deliberately.** The
/// generation is *not* here — it lives only in the `generation` column, because
/// that column is what the `ON CONFLICT ... WHERE` monotonicity guard compares
/// and what a tombstone reports after its snapshot is gone (GL-54). `account_id`
/// *is* here and must stay: its column is `GENERATED ALWAYS AS` a function of
/// this JSON (migration 0006), so deleting it here would silently NULL that
/// column, unmatch the partial index, and make an account-wide status change
/// republish nothing.
///
/// Both rules say "one writer per fact". They differ on which copy survives
/// because the generation needs a BIGINT comparison the JSON cannot give.
#[derive(Serialize)]
struct StoredSnapshotRef<'a> {
    account_id: StoredId,
    key_id: Option<StoredId>,
    status: &'a AccountStatus,
    /// The account-owned execution-capacity class (GL-99). Rides the JSONB
    /// document; omitting it here would drop it on every publish.
    capacity_class: &'a CapacityClass,
    enforcement_mode: &'a EnforcementMode,
    valid_until: &'a Timestamp,
    permissions: &'a PermissionBits,
    limits: &'a ResolvedLimits,
    cost_table: &'a Arc<CostTable>,
    /// Stored so a *pulled* snapshot carries what a pushed one does. Without
    /// it an instance that refreshed instead of receiving a push would report
    /// no budget at all, and the two would disagree about the same account.
    budget: Option<&'a BudgetView>,
    /// The consuming application's policy identity (GL-94). Rides the JSONB
    /// column, so it needs no schema change of its own — but it does need to
    /// be here: this DTO is the whole of what storage writes, and a field
    /// omitted from it is dropped on every publish without a word.
    policy_revision: &'a PolicyRevision,
    /// The revision of the account's limits that `limits` carries.
    limits_revision: u32,
}

impl<'a> From<&'a AccountSnapshot> for StoredSnapshotRef<'a> {
    fn from(snapshot: &'a AccountSnapshot) -> Self {
        StoredSnapshotRef {
            account_id: StoredId(snapshot.account_id.0),
            key_id: snapshot.key_id.map(|id| StoredId(id.0)),
            status: &snapshot.status,
            capacity_class: &snapshot.capacity_class,
            enforcement_mode: &snapshot.enforcement_mode,
            valid_until: &snapshot.valid_until,
            permissions: &snapshot.permissions,
            limits: &snapshot.limits,
            cost_table: &snapshot.cost_table,
            budget: snapshot.budget.as_ref(),
            policy_revision: &snapshot.policy_revision,
            limits_revision: snapshot.limits_revision,
        }
    }
}

/// Rows written before GL-54 still carry a `generation` key. Serde ignores
/// unknown fields, so those rows decode unchanged and the vestigial key is
/// simply not read — which is why this needed no backfill.
#[derive(Deserialize)]
struct StoredSnapshot {
    account_id: StoredId,
    key_id: Option<StoredId>,
    status: AccountStatus,
    /// Absent from every row written before GL-99, and `default` for the reason
    /// the fields below are: a required field would make every pre-existing
    /// row fail to decode and deny every principal until the whole catalogue
    /// was republished. `Assured` is the safe default — the availability every
    /// account already has.
    #[serde(default)]
    capacity_class: CapacityClass,
    /// Absent from every row written before elastic mode existed, and those
    /// rows are the overwhelming majority the first time this ships.
    ///
    /// `default` rather than a required field, because the alternative is not
    /// a loud failure but a silent outage: a required field makes every
    /// pre-existing row fail to decode, `SnapshotSource::snapshot` returns a
    /// store error for each, and the request path denies every principal until
    /// someone republishes the whole catalogue. Defaulting to
    /// [`EnforcementMode::Strict`] is also the safe direction — an
    /// undecided account enforces, it does not extend credit.
    #[serde(default)]
    enforcement_mode: EnforcementMode,
    valid_until: Timestamp,
    permissions: PermissionBits,
    limits: ResolvedLimits,
    cost_table: Arc<CostTable>,
    /// Absent from every row written before periodic budgets, and `default`
    /// for the reason `enforcement_mode` is: a required field would make every
    /// pre-existing row fail to decode and deny every principal until the
    /// whole catalogue was republished. `None` is "the control plane said
    /// nothing", which readers report as such rather than as a zero balance.
    #[serde(default)]
    budget: Option<BudgetView>,
    /// Absent from every row written before GL-94, and `default` for the reason
    /// the two fields above are. The unstated revision is a value rather than
    /// an absence, so a pre-existing row decodes to "this account's publisher
    /// stated no policy identity" — which is true, and is what a consumer
    /// reading it back should be told.
    #[serde(default)]
    policy_revision: PolicyRevision,
    /// Zero for every row written before accounts owned their limits, which
    /// admission orders below any stamped one.
    #[serde(default)]
    limits_revision: u32,
}

impl StoredSnapshot {
    /// Rebuild the snapshot around a generation the JSON no longer carries.
    ///
    /// Deliberately not a `From` impl: the generation has to come from the
    /// row's column, and a conversion that could be written without it would
    /// be a conversion someone writes without it.
    fn into_snapshot(self, generation: Generation) -> AccountSnapshot {
        let builder = AccountSnapshot::builder(
            AccountId(self.account_id.0),
            generation,
            self.status,
            self.valid_until,
            self.permissions,
            self.limits,
            self.cost_table,
        )
        .enforcement_mode(self.enforcement_mode)
        .capacity_class(self.capacity_class)
        .policy_revision(self.policy_revision);
        match self.key_id {
            Some(key_id) => builder.key_id(tollgate_core::KeyId(key_id.0)).build(),
            None => builder.build(),
        }
    }
}

/// The reconciliation query's active-lease sum, named because two callers must
/// agree on it: `conservation` runs it, and `explain_active_lease_sum` asks the
/// planner what it does with it. A test that copied the text would keep
/// reporting an index scan after the real predicate had drifted away from
/// migration 0005's index (GL-12).
///
/// `state = 0` is spelled out rather than bound, so the predicate is a literal
/// the partial index can match.
///
/// Deliberately still its own statement. Folding it into the account read as a
/// lateral subquery would make the reconciliation read atomic without a
/// transaction, but it also destabilises the plan: measured over twelve runs
/// of `the_account_filter_is_answered_by_an_index_not_by_discarding_rows`, the
/// correlated form kept the index 4 times in 5 and the uncorrelated form 10
/// times in 12, against 12 in 12 for this shape. Atomicity is bought with a
/// transaction instead (GL-56), which leaves this predicate — and the plan GL-12
/// pinned — untouched.
const ACTIVE_LEASE_SUM_SQL: &str =
    "SELECT COALESCE(SUM(granted), 0)::BIGINT, COALESCE(SUM(used), 0)::BIGINT
     FROM tollgate_leases WHERE account_id = $1 AND state = 0";

/// Takes the account row before an issuance counts against its bound.
///
/// Hoisted so the test that demonstrates the race can drive the *same*
/// statements this method does, rather than a copy that could drift from them
/// — the convention [`RECLAIM_DUE_LEASES`] established.
pub(crate) const ACCOUNT_LOCK_SQL: &str =
    "SELECT 1 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE";

/// Credentials that can still authenticate at the given instant: not revoked,
/// and not past `not_after`. The predicate the bound counts with.
pub(crate) const LIVE_KEY_COUNT_SQL: &str = "SELECT count(*) FROM tollgate_credential_keys
     WHERE account_id = $1
       AND revoked_at_us IS NULL
       AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
            OR (not_after_floor_us, not_after_submicro_ns) > ($2, $3))";

/// A bounded selection as written, and again without the rows a report could not
/// name: excluded by the selection, they cannot fill its `LIMIT` and hold back
/// the rows behind them. [`nameable_rows`] runs the second only when the first
/// met such a row.
struct NameableSelection {
    all: &'static str,
    nameable: &'static str,
}

/// Both texts of one selection, differing only by the length predicates between
/// `$head`'s filter and `$tail`'s ordering.
macro_rules! due_selection {
    ($head:literal, $tail:literal) => {
        NameableSelection {
            all: concat!($head, $tail),
            nameable: concat!(
                $head,
                "
       AND octet_length(lease_id) = 16 AND octet_length(account_id) = 16",
                $tail
            ),
        }
    };
}

/// The expiry sweep's selection, named for the same reason as the sum above:
/// `reclaim_expired_batch` runs it and `explain_reclaim_due_leases` asks the
/// planner what it does with it. A test that copied the text would keep
/// reporting an index-ordered walk after the real `ORDER BY` had drifted away
/// from `tollgate_leases_expiry` — which is exactly the drift GL-65 found.
///
/// The `ORDER BY` is the index's own column order, and that is the whole
/// point. It was `(account_id, lease_id)`, which no index answers, so the
/// `LIMIT` could not stop an index walk: every batch read and sorted the
/// entire remaining backlog to return 256 rows, making a drain quadratic in
/// the backlog it exists to clear (GL-65). Ordering by the expiry pair makes
/// the `LIMIT` a range stop, and settles oldest-due-first like the reference
/// backend does.
///
/// The join takes each lease's account row in the same statement, so that a
/// lease behind a held account is passed over before the `LIMIT` counts it.
///
/// The length predicates are not in the text a healthy sweep runs: the planner
/// estimates them as selective enough to give up the ordered index walk.
const RECLAIM_DUE_LEASES: NameableSelection = due_selection!(
    "SELECT lease.lease_id, lease.account_id, lease.granted, lease.used
     FROM tollgate_leases AS lease
     JOIN tollgate_accounts AS account USING (account_id)
     WHERE lease.state = 0
       AND (lease.expires_at_floor_us, lease.expires_at_submicro_ns) <= ($1, $2)",
    "
     ORDER BY lease.expires_at_floor_us, lease.expires_at_submicro_ns
     LIMIT $3 FOR UPDATE SKIP LOCKED"
);

/// The leases still due, oldest first, for the accounts to queue for: what the
/// page above left because something held a row.
const OVERDUE_LEASES: NameableSelection = due_selection!(
    "SELECT lease_id, account_id FROM tollgate_leases
     WHERE state = 0 AND (expires_at_floor_us, expires_at_submicro_ns) <= ($1, $2)",
    "
     ORDER BY expires_at_floor_us, expires_at_submicro_ns
     LIMIT $3"
);

/// One account's due leases, selected once its row is already locked. Skipping
/// locked leases means this never waits while the account row is held.
const ACCOUNT_DUE_LEASES: NameableSelection = due_selection!(
    "SELECT lease_id, account_id, granted, used
     FROM tollgate_leases
     WHERE state = 0 AND (expires_at_floor_us, expires_at_submicro_ns) <= ($1, $2)
       AND account_id = $4",
    "
     ORDER BY expires_at_floor_us, expires_at_submicro_ns
     LIMIT $3 FOR UPDATE SKIP LOCKED"
);

/// The leases a batch names, in the one order every ingest locks them in.
macro_rules! ingest_leases {
    ($lock:literal) => {
        concat!(
            "SELECT lease_id, account_id, fencing_token, granted, used, credited, state,
                    from_allowance, restored, restored_topup, period_start_us
                 FROM tollgate_leases
                 WHERE lease_id = ANY($1)
                 ORDER BY account_id, lease_id FOR UPDATE",
            $lock
        )
    };
}

const INGEST_LEASES_SQL: &str = ingest_leases!("");
const INGEST_FREE_LEASES_SQL: &str = ingest_leases!(" SKIP LOCKED");

/// Which of the given accounts another session holds. Free rows are locked only
/// for the length of this statement.
const HELD_ACCOUNTS_SQL: &str = "WITH free AS MATERIALIZED (
     SELECT account_id FROM tollgate_accounts
     WHERE account_id = ANY($1) FOR UPDATE SKIP LOCKED
 )
 SELECT account_id FROM tollgate_accounts
 WHERE account_id = ANY($1) AND account_id NOT IN (SELECT account_id FROM free)
 ORDER BY account_id";

/// Which of the given leases exist, with the account each belongs to. A plain
/// read: it names the leases a skipping selection left out because another
/// session holds them.
const LEASE_ACCOUNTS_SQL: &str =
    "SELECT lease_id, account_id FROM tollgate_leases WHERE lease_id = ANY($1)";

/// The accounts among `$1` whose rows exist and could not be locked now. The
/// free ones stay locked until the transaction ends.
const LOCK_FREE_ACCOUNTS_SQL: &str = "WITH free AS MATERIALIZED (
     SELECT account_id FROM tollgate_accounts
     WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE SKIP LOCKED
 )
 SELECT account_id FROM tollgate_accounts
 WHERE account_id = ANY($1) AND account_id NOT IN (SELECT account_id FROM free)";

/// The accounts, among the `(key_id, account_id)` pairs `($1, $2)`, whose
/// activity insert would wait: the credential row it references or the activity
/// row it updates cannot be locked now. The free rows stay locked, in the modes
/// the insert itself takes, until the transaction ends.
const LOCK_FREE_CREDENTIALS_SQL: &str = "WITH wanted AS (
     SELECT DISTINCT key_id, account_id
     FROM UNNEST($1::bytea[], $2::bytea[]) AS batch(key_id, account_id)
     WHERE key_id IS NOT NULL
 ), keys AS MATERIALIZED (
     SELECT key.key_id FROM tollgate_credential_keys AS key
     JOIN wanted USING (key_id, account_id)
     FOR KEY SHARE OF key SKIP LOCKED
 ), activity AS MATERIALIZED (
     SELECT activity.key_id FROM tollgate_credential_activity AS activity
     JOIN keys USING (key_id)
     FOR NO KEY UPDATE OF activity SKIP LOCKED
 )
 SELECT DISTINCT wanted.account_id FROM wanted
 JOIN tollgate_credential_keys AS key USING (key_id, account_id)
 WHERE wanted.key_id NOT IN (SELECT key_id FROM keys)
    OR (wanted.key_id NOT IN (SELECT key_id FROM activity)
        AND EXISTS (SELECT 1 FROM tollgate_credential_activity AS existing
                    WHERE existing.key_id = wanted.key_id))";

/// The rule both [`TIGHTEN_TIMEOUT_SQL`] and [`bounded_begin_sql`] apply:
/// `$setting` and `$millis` are how the statement spells its two values.
macro_rules! tighten_timeout_sql {
    ($setting:literal, $millis:literal) => {
        concat!(
            "SELECT set_config(",
            $setting,
            ", LEAST(
     NULLIF(EXTRACT(EPOCH FROM current_setting(",
            $setting,
            ")::interval) * 1000, 0),
     ",
            $millis,
            ")::bigint::text, true)"
        )
    };
}

/// Set a timeout for the rest of the transaction to `$2` milliseconds, or keep
/// the one already in force when that is shorter. `$1` names the setting; zero,
/// which PostgreSQL reads as disabled, counts as longer than any bound.
const TIGHTEN_TIMEOUT_SQL: &str = tighten_timeout_sql!("$1", "$2");

const ACCOUNT_READ_BEGIN: &str = concat!(
    "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; ",
    tighten_timeout_sql!("'statement_timeout'", "5000")
);

/// Put the statement timeout back to what the session started with.
const RESTORE_STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout TO DEFAULT";

/// Whether the lifetime `deposited` column can take another allowance, on a row
/// whose schedule is set.
///
/// Asked in the rollover's own selections, because one statement crosses many
/// accounts: an arithmetic error from one of them would fail every other
/// account's crossing, on every pass. A selection that locks re-applies it to
/// the row version it locks, so a deposit that lands first is seen. The funding
/// total needs no check of its own: each funding column is a nonnegative
/// `BIGINT` and the schema keeps `overage_recorded + restored` within recorded
/// usage, so the three terms total at most `u64::MAX - 1`.
macro_rules! allowance_fits {
    () => {
        "deposited <= 9223372036854775807 - budget_allowance"
    };
}

/// Cross the boundary for the due accounts that `$selection` picks and locks.
/// `$period` and `$boundary` are how the statement spells its two values:
/// bound parameters, or format placeholders for a statement that cannot bind.
macro_rules! cross_periods {
    ($period:literal, $boundary:literal, $selection:literal) => {
        concat!(
            "WITH due AS (
         SELECT account_id, allowance_balance AS prior, budget_allowance AS allowance,
                period_start_us AS crossed_from
         FROM tollgate_accounts
         WHERE budget_allowance IS NOT NULL
           AND budget_period = ",
            $period,
            " AND period_start_us < ",
            $boundary,
            "
           AND ",
            allowance_fits!(),
            "
         ",
            $selection,
            "
     )
     UPDATE tollgate_accounts AS account SET
         deposited = account.deposited + due.allowance,
         expired = account.expired + due.prior,
         balance = account.balance - due.prior + due.allowance,
         allowance_balance = due.allowance,
         period_start_us = ",
            $boundary,
            "
     FROM due
     WHERE account.account_id = due.account_id
     RETURNING due.account_id, due.allowance, due.prior, due.crossed_from"
        )
    };
}

/// A crossing's result row, with the boundary it crossed from.
///
/// `None` for a row whose account identifier does not decode: the crossing is
/// already part of its statement and cannot be named, which is no reason to fail
/// the call for the accounts crossed beside it. It is logged instead.
fn rolled_account(row: &sqlx::postgres::PgRow) -> Result<Option<(i64, RolledAccount)>, StoreError> {
    let deposited = to_units(row.get::<i64, _>(1), "budget allowance")?;
    let expired = to_units(row.get::<i64, _>(2), "expiring allowance")?;
    match stored_id(&row.get::<Vec<u8>, _>(0), "account identifier") {
        Ok(account) => Ok(Some((
            row.get::<i64, _>(3),
            RolledAccount {
                account_id: AccountId(account),
                deposited,
                expired,
            },
        ))),
        Err(error) => {
            tracing::error!(
                %error,
                deposited = deposited.get(),
                expired = expired.get(),
                "an account crossed its budget boundary but cannot be named in the report"
            );
            Ok(None)
        }
    }
}

/// What one rollover call has committed so far, and how many accounts it left.
#[derive(Default)]
struct Crossings {
    /// Each committed crossing, with the boundary it crossed from.
    rolled: Vec<(i64, RolledAccount)>,
    deferred: usize,
}

impl Crossings {
    /// Record the result rows of a crossing statement that has committed.
    /// Every row that decodes is kept even when another does not, because the
    /// statement crossed them all. A row that cannot be named is logged by
    /// [`rolled_account`] and left out.
    fn record(&mut self, rows: &[PgRow]) -> Result<(), StoreError> {
        let mut outcome = Ok(());
        for row in rows {
            match rolled_account(row) {
                Ok(crossing) => self.rolled.extend(crossing),
                Err(error) => outcome = Err(error),
            }
        }
        outcome
    }

    /// The report of a call limited to `limit`.
    fn into_batch(mut self, limit: NonZeroUsize) -> RolloverBatch {
        // Oldest period start crossed from first, account id breaking ties,
        // for calendar crossings and billing closes alike (#186), which is the
        // order `MemoryStore` reports and therefore the one this backend owes. The
        // rows arrive unordered from `RETURNING` and, across more than one
        // period kind, in per-period groups; sorting the assembled page is
        // what makes the report a function of the stored state rather than of
        // the planner. Bounded by `limit`, not by how many accounts are due.
        self.rolled
            .sort_unstable_by_key(|(crossed_from, account)| (*crossed_from, account.account_id.0));
        let rolled = self.rolled.into_iter().map(|(_, account)| account);
        RolloverBatch::try_new(rolled.collect(), limit)
            .expect("the page's LIMIT and each queued crossing's room bound the batch")
            .deferring(self.deferred)
    }
}

/// The rollover sweep's selection, hoisted and fixed for the same reason
/// (GL-65's sibling) — but it needed two changes, not one.
///
/// `ORDER BY account_id` sorted every due account to return one bounded page,
/// and served the lowest ids rather than the most overdue boundaries.
/// `budget_period = $1` is an equality, so within that prefix of
/// `tollgate_accounts_due_rollover (budget_period, period_start_us)` the scan
/// is already ordered by `period_start_us`: ordering by it is index-native and
/// crosses the oldest boundary first.
///
/// That alone changed nothing, because the index is *partial* on
/// `budget_allowance IS NOT NULL` and this query never said so — the planner
/// cannot apply a partial index it cannot prove applies, so the sweep had
/// never once used the index added for it. Restating the predicate is free and
/// selects exactly the same rows: `tollgate_accounts_budget_all_or_nothing` already
/// requires the allowance, period and rollover columns to be all null or all
/// non-null, and `budget_period = $1` has ruled out all-null. Measured on 400
/// accounts with five due: seq scan and sort at cost 25.02, versus an index
/// scan with no sort at 5.92.
/// The crossed-from boundary is returned so the caller can order the batch.
///
/// `RETURNING` has no defined row order: PostgreSQL emits rows in whatever
/// order the update's join produced, which is physical order, not the boundary
/// order the CTE selected by. Ordering it *here* would mean a trailing
/// `ORDER BY` and a `Sort` node, which is the cost
/// `the_rollover_sweep_reaches_its_index_instead_of_sorting_the_due_set`
/// forbids (GL-65) — so the page is ordered in Rust instead, where it is bounded
/// by the batch limit rather than by how many accounts are due.
const DUE_PERIODS_SQL: &str = cross_periods!(
    "$1",
    "$2",
    "ORDER BY period_start_us LIMIT $3 FOR UPDATE SKIP LOCKED"
);

macro_rules! overdue_accounts {
    ($filter:literal) => {
        concat!(
            "SELECT account_id FROM tollgate_accounts
     WHERE budget_allowance IS NOT NULL
       AND budget_period = $1 AND period_start_us < $2
       AND ",
            allowance_fits!(),
            $filter,
            "
     ORDER BY period_start_us LIMIT $3"
        )
    };
}

/// Accounts still behind their boundary, oldest first: what the page above left
/// because something held the row.
const OVERDUE_ACCOUNTS: NameableSelection = NameableSelection {
    all: overdue_accounts!(""),
    nameable: overdue_accounts!(" AND octet_length(account_id) = 16"),
};

macro_rules! refused_crossings {
    ($filter:literal) => {
        concat!(
            "SELECT period_start_us, account_id FROM tollgate_accounts
     WHERE budget_allowance IS NOT NULL
       AND budget_period = $1 AND period_start_us < $2
       AND NOT (",
            allowance_fits!(),
            ")",
            $filter,
            "
     ORDER BY period_start_us, account_id LIMIT $3"
        )
    };
}

/// Due accounts whose allowance the ledger cannot absorb, in the order the
/// batch reports them, with the boundary each is still behind.
const REFUSED_CROSSINGS: NameableSelection = NameableSelection {
    all: refused_crossings!(""),
    nameable: refused_crossings!(" AND octet_length(account_id) = 16"),
};

/// Close the ended billing periods (#186) that `$selection` picks and locks:
/// expire each one's allowance, deposit nothing, and begin the account's next
/// period at the end, so a lease the period funded lapses. The result rows have
/// [`cross_periods!`]'s shape, with nothing deposited.
///
/// `$now` is the instant a period must have ended by. The predicate restates
/// `billing_period_end_us IS NOT NULL` so the planner can use the partial index
/// `tollgate_accounts_billing_period_due` (0033).
macro_rules! close_billing_periods {
    ($period:literal, $now:literal, $selection:literal) => {
        concat!(
            "WITH due AS (
         SELECT account_id, allowance_balance AS prior, period_start_us AS crossed_from,
                billing_period_end_us AS ended
         FROM tollgate_accounts
         WHERE billing_period_end_us IS NOT NULL
           AND budget_period = ",
            $period,
            " AND billing_period_end_us <= ",
            $now,
            "
         ",
            $selection,
            "
     )
     UPDATE tollgate_accounts AS account SET
         expired = account.expired + due.prior,
         balance = account.balance - due.prior,
         allowance_balance = 0,
         period_start_us = due.ended,
         billing_period_end_us = NULL
     FROM due
     WHERE account.account_id = due.account_id
     RETURNING due.account_id, 0::BIGINT, due.prior, due.crossed_from"
        )
    };
}

/// [`DUE_PERIODS_SQL`] for billing-cycle periods: oldest end first, which the
/// partial index answers without a sort.
const ENDED_BILLING_PERIODS_SQL: &str = close_billing_periods!(
    "$1",
    "$2",
    "ORDER BY billing_period_end_us, account_id LIMIT $3 FOR UPDATE SKIP LOCKED"
);

macro_rules! overdue_billing_periods {
    ($filter:literal) => {
        concat!(
            "SELECT account_id FROM tollgate_accounts
     WHERE billing_period_end_us IS NOT NULL
       AND budget_period = $1 AND billing_period_end_us <= $2",
            $filter,
            "
     ORDER BY billing_period_end_us, account_id LIMIT $3"
        )
    };
}

/// [`OVERDUE_ACCOUNTS`] for billing-cycle periods.
const OVERDUE_BILLING_PERIODS: NameableSelection = NameableSelection {
    all: overdue_billing_periods!(""),
    nameable: overdue_billing_periods!(" AND octet_length(account_id) = 16"),
};

/// How one period kind is swept: its page, its held-row selection, and its
/// unfundable-row selection, if it deposits anything that could not fit, all
/// binding `$1` period, `$2` instant and `$3` limit. A calendar period's
/// instant is its boundary; a billing cycle's is `now`, which its periods must
/// have ended by.
struct Sweep {
    page: &'static str,
    overdue: &'static NameableSelection,
    refused: Option<&'static NameableSelection>,
    instant: Timestamp,
}

impl Sweep {
    fn of(period: Period, now: Timestamp) -> Self {
        match period.start_of(now) {
            Some(boundary) => Sweep {
                page: DUE_PERIODS_SQL,
                overdue: &OVERDUE_ACCOUNTS,
                refused: Some(&REFUSED_CROSSINGS),
                instant: boundary,
            },
            None => Sweep {
                page: ENDED_BILLING_PERIODS_SQL,
                overdue: &OVERDUE_BILLING_PERIODS,
                refused: None,
                instant: now,
            },
        }
    }
}

/// The account's current billing cycle from five consecutive columns of
/// `row`, from `at` (#186): `billing_cycle_start_us`, `billing_cycle_end_us`,
/// `billing_cycle_allowance`, `billing_cycle_starts` and
/// `billing_cycle_operator_funded`, in that order. Every query it decodes
/// selects them together. The cycle is absent while the start is NULL, before
/// the account's first start.
fn decode_cycle(
    row: &PgRow,
    at: usize,
) -> Result<Option<tollgate_store::BillingCycle>, StoreError> {
    let Some(started) = row.get::<Option<i64>, _>(at) else {
        return Ok(None);
    };
    let starts = u32::try_from(row.get::<i32, _>(at + 3))
        .map_err(|_| StoreError("stored billing_cycle_starts is negative".into()))?;
    Ok(Some(tollgate_store::BillingCycle {
        started_at: micros_ts(started, "billing_cycle_start_us")?,
        ends_at: micros_ts(row.get(at + 1), "billing_cycle_end_us")?,
        allowance: to_units(row.get(at + 2), "billing_cycle_allowance")?,
        starts,
        operator_funded: row.get(at + 4),
    }))
}

/// The longest the store waits for a row another session holds: each wait a
/// write makes, one row-locking selection's waits together, one queued rollover
/// crossing, and one queued reclaim's account lock (INVARIANTS.md GL-18).
const HELD_ROW_WAIT: Duration = Duration::from_secs(2);

/// The longest the probe that names an ingest's held accounts waits for a lock.
/// It skips held rows, so this is spent only on a table another session holds,
/// and it follows a call that has already waited its bound.
const PROBE_WAIT: Duration = Duration::from_millis(100);

/// The longest one `roll_due_periods` or `reclaim_expired_batch` call spends
/// queueing for held accounts, however many are held. Below
/// [`PeriodRollerConfig`]'s default call timeout, and more than one row's wait
/// so that a held account does not take it all.
///
/// [`PeriodRollerConfig`]: https://docs.rs/tollgate-client/latest/tollgate_client/struct.PeriodRollerConfig.html
const QUEUE_BUDGET: Duration = Duration::from_secs(3);

/// How long a store's calls wait for held rows. Every store has
/// [`HeldRowWaits::STANDARD`]; only `test_support` sets another, so that a test
/// which releases a row mid-wait does not race the bound.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HeldRowWaits {
    /// [`HELD_ROW_WAIT`].
    pub(crate) row: Duration,
    /// [`QUEUE_BUDGET`].
    pub(crate) queue: Duration,
}

impl HeldRowWaits {
    const STANDARD: Self = HeldRowWaits {
        row: HELD_ROW_WAIT,
        queue: QUEUE_BUDGET,
    };

    /// How long the next queued row may be waited for: whole milliseconds, and
    /// `None` once the call's budget is spent, because PostgreSQL reads zero as
    /// no timeout at all.
    fn queued(self, deadline: Instant) -> Option<u128> {
        let wait = self
            .row
            .min(deadline.saturating_duration_since(Instant::now()))
            .as_millis();
        (wait > 0).then_some(wait)
    }
}

/// Bound `setting` for the rest of the transaction by [`TIGHTEN_TIMEOUT_SQL`]'s
/// rule.
async fn tighten_timeout(
    tx: &mut Transaction<'_, Postgres>,
    setting: &'static str,
    millis: u128,
) -> Result<(), sqlx::Error> {
    let millis = i64::try_from(millis).unwrap_or(i64::MAX);
    sqlx::query(TIGHTEN_TIMEOUT_SQL)
        .bind(setting)
        .bind(millis)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// The `BEGIN` of a transaction that writes: no wait it makes for a lock
/// outlasts `millis`, or a shorter `lock_timeout` the session carries. Both
/// statements travel in the one message that opens the transaction, so the
/// bound costs no round trip and ends with the transaction. Only a number is
/// written in, which is what justifies the [`AssertSqlSafe`] at the one call.
fn bounded_begin_sql(millis: u128) -> String {
    format!(
        concat!(
            "BEGIN; ",
            tighten_timeout_sql!("'lock_timeout'", "{millis}")
        ),
        millis = millis,
    )
}

/// [`lock_rows_bounded`] for a statement that locks at most one row.
async fn lock_row(
    tx: &mut Transaction<'_, Postgres>,
    selection: Query<'_, Postgres, PgArguments>,
    wait: Duration,
) -> Result<Option<PgRow>, sqlx::Error> {
    Ok(lock_rows_bounded(tx, selection, wait)
        .await?
        .into_iter()
        .next())
}

/// Run a row-locking selection under a statement timeout of at most `wait`,
/// which bounds all of its waiting together: `lock_timeout`
/// restarts each time a waiter follows an updated row to its next version.
async fn lock_rows_bounded(
    tx: &mut Transaction<'_, Postgres>,
    selection: Query<'_, Postgres, PgArguments>,
    wait: Duration,
) -> Result<Vec<PgRow>, sqlx::Error> {
    tighten_timeout(tx, "statement_timeout", wait.as_millis()).await?;
    let rows = selection.fetch_all(&mut **tx).await?;
    sqlx::query(RESTORE_STATEMENT_TIMEOUT_SQL)
        .execute(&mut **tx)
        .await?;
    Ok(rows)
}

/// One held account's crossing, queued behind whatever holds its row for at most
/// `timeout_ms`.
///
/// The bound is the database's own `statement_timeout`, which covers every wait
/// the statement makes; `lock_timeout` restarts each time a waiter follows an
/// updated row to its next version. Both statements travel in one query
/// message, so PostgreSQL runs them in one implicit transaction: the setting is
/// local to it, nothing is left on the pooled connection, and there is no
/// client-side `BEGIN` for a cancelled call to abandon. Such a message cannot
/// bind parameters, so the values are written in; each is a number, hex, or one
/// of [`Period`]'s fixed names. The parameter types admit nothing else, which is
/// what justifies the [`AssertSqlSafe`] at the one call.
///
/// Autocommitted, it holds no other row lock while it waits and cannot be part
/// of a deadlock. The boundary test is re-applied to the row it eventually
/// locks, so a pass that lost the race changes nothing.
///
/// For a billing cycle `boundary_us` is the sweep's `now`, which a period must
/// have ended by (#186).
fn queued_crossing_sql(
    period: Period,
    boundary_us: i64,
    account: u128,
    timeout_ms: u128,
) -> String {
    match period {
        Period::BillingCycle => format!(
            concat!(
                tighten_timeout_sql!("'statement_timeout'", "{timeout_ms}"),
                "; ",
                close_billing_periods!(
                    "'{period}'",
                    "{boundary_us}",
                    "AND account_id = decode('{account:032x}', 'hex') FOR UPDATE"
                )
            ),
            timeout_ms = timeout_ms,
            period = period.as_str(),
            boundary_us = boundary_us,
            account = account,
        ),
        _ => format!(
            concat!(
                tighten_timeout_sql!("'statement_timeout'", "{timeout_ms}"),
                "; ",
                cross_periods!(
                    "'{period}'",
                    "{boundary_us}",
                    "AND account_id = decode('{account:032x}', 'hex') FOR UPDATE"
                )
            ),
            timeout_ms = timeout_ms,
            period = period.as_str(),
            boundary_us = boundary_us,
            account = account,
        ),
    }
}

/// Whether the database gave up on a statement for time: `query_canceled`
/// (which `statement_timeout` raises) or `lock_not_available` (a shorter
/// `lock_timeout` the operator configured). Either way nothing was changed.
fn gave_up_waiting(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code == "57014" || code == "55P03")
}

/// [`storage`], remembering in `gave_up` whether the error is a wait the
/// database ended.
fn noting_waits(gave_up: &mut bool) -> impl FnOnce(sqlx::Error) -> StoreError {
    |error| {
        *gave_up |= gave_up_waiting(&error);
        storage(error)
    }
}

fn id_bytes(id: u128) -> Vec<u8> {
    id.to_be_bytes().to_vec()
}

/// Decode one stored identifier. No identifier column but a credential's
/// principal carries a length constraint, so any other width is corruption a
/// caller cannot rule out: reported, never padded, truncated or panicked on
/// (INVARIANTS.md 19).
fn stored_id(bytes: &[u8], what: &str) -> Result<u128, StoreError> {
    <[u8; 16]>::try_from(bytes)
        .map(u128::from_be_bytes)
        .map_err(|_| StoreError(format!("{what} is not 16 bytes")))
}

fn to_i64(units: CostUnits, what: &str) -> Result<i64, StoreError> {
    i64::try_from(units.get()).map_err(|_| StoreError(format!("{what} exceeds i64 range")))
}

/// A caller's snapshot generation in storage form. One that does not fit is
/// refused for good: it is the request that is wrong, not the backend.
fn submitted_generation(generation: Generation) -> Result<i64, PublishSnapshotError> {
    i64::try_from(generation.0).map_err(|_| PublishSnapshotError::GenerationOutOfRange {
        submitted: generation,
    })
}

/// Persisted capabilities are minted from counters seeded at one. Invalid
/// storage must not become a caller mismatch or mint a zero capability.
fn stored_fence(value: i64) -> Result<FencingToken, StoreError> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .map(FencingToken)
        .ok_or_else(|| StoreError(format!("stored fencing token is not positive: {value}")))
}

/// A negative unit column is ledger corruption, never a value to normalise:
/// clamping it to zero would let the conservation equation pass over exactly
/// the discrepancy it exists to expose.
fn to_units(value: i64, what: &str) -> Result<CostUnits, StoreError> {
    u64::try_from(value)
        .map(CostUnits)
        .map_err(|_| StoreError(format!("{what} is negative in storage: {value}")))
}

fn ts_micros(ts: Timestamp) -> i64 {
    ts.as_microsecond()
}

/// The inverse of [`ts_micros`]. A stored value outside the representable
/// range is corruption to report, never an instant to clamp to.
fn micros_ts(value: i64, what: &str) -> Result<Timestamp, StoreError> {
    tollgate_store::clock::timestamp_from_micros(value).map_err(|e| {
        StoreError(format!(
            "{what} is not a representable instant: {value} ({e})"
        ))
    })
}

fn storage(e: sqlx::Error) -> StoreError {
    StoreError(format!("postgres: {e}"))
}

fn alloc_storage(e: sqlx::Error) -> AllocateError {
    AllocateError::Storage(storage(e))
}

/// Finish a transaction before making its result observable.
///
/// `sqlx::Transaction` only queues a rollback when it is dropped. A caller can
/// therefore start a competing transaction after this future returns but
/// before PostgreSQL has released the first transaction's row locks. That is
/// especially visible to reclaim's `SKIP LOCKED` query, which may otherwise
/// miss a lease owned by an operation that has already reported failure.
///
/// Generic over the error type rather than duplicated per error: this crate
/// now finishes transactions that fail with `StoreError`, `AllocateError` and
/// `SetStatusError`, and three copies of the rollback-and-report logic would
/// be three places for it to drift.
async fn finish_transaction<T, E>(
    tx: Transaction<'_, Postgres>,
    result: Result<T, E>,
) -> Result<T, E>
where
    E: From<StoreError> + std::fmt::Display,
{
    match result {
        Ok(value) => {
            tx.commit().await.map_err(|e| E::from(storage(e)))?;
            Ok(value)
        }
        Err(error) => {
            if let Err(rollback_error) = tx.rollback().await {
                return Err(E::from(StoreError(format!(
                    "operation failed ({error}); transaction rollback failed ({})",
                    storage(rollback_error)
                ))));
            }
            Err(error)
        }
    }
}

/// Fixture reset is available only in the opt-in `test_support` module,
/// never as a method on a normal store handle.
///
/// ```compile_fail,E0599
/// # use tollgate_store_postgres::PostgresStore;
/// fn reset(store: &PostgresStore) {
///     let _ = store.truncate_all();
/// }
/// ```
///
/// Query-plan inspection, which refreshes database statistics, is likewise
/// absent from the operational handle:
///
/// ```compile_fail,E0599
/// # use tollgate_store_postgres::PostgresStore;
/// # use tollgate_core::AccountId;
/// fn explain(store: &PostgresStore) {
///     let _ = store.explain_active_lease_sum(AccountId(1));
/// }
/// ```
///
/// The same holds for the two sweep plans (GL-65):
///
/// ```compile_fail,E0599
/// # use tollgate_store_postgres::PostgresStore;
/// fn explain_sweep(store: &PostgresStore) {
///     let _ = store.explain_reclaim_due_leases(jiff::Timestamp::UNIX_EPOCH, 256);
/// }
/// ```
///
/// ```compile_fail,E0599
/// # use tollgate_store_postgres::PostgresStore;
/// fn explain_rollover(store: &PostgresStore) {
///     let _ = store.explain_due_periods("daily", 0, 256);
/// }
/// ```
pub struct PostgresStore {
    pool: PgPool,
    policy: GrantPolicy,
    push: broadcast::Sender<SnapshotPush>,
    /// Which held account the next rollover pass queues for first.
    rollover_turn: AtomicUsize,
    /// Which held account the next reclaim call queues for first.
    reclaim_turn: AtomicUsize,
    waits: HeldRowWaits,
}

/// Connection-pool bounds. Callers that hold background tasks open against
/// this store rely on `acquire_timeout`: when every connection is checked out
/// by a stalled query, it is the only thing that turns "wait forever" into an
/// error the caller can report (INVARIANTS.md GL-18).
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// The most connections the pool opens at once. Must be positive;
    /// defaults to 16.
    pub max_connections: u32,
    /// How long a caller may wait for a free connection before the call
    /// fails. Must be positive.
    pub acquire_timeout: std::time::Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        PoolConfig {
            max_connections: 16,
            acquire_timeout: std::time::Duration::from_secs(5),
        }
    }
}

impl PoolConfig {
    /// Rejects a zero `max_connections` or a zero `acquire_timeout`.
    ///
    /// [`PostgresStore::connect_with`] calls this before it opens any
    /// connection, so an unsafe bound never reaches the database
    /// (INVARIANTS.md 16).
    pub fn validate(&self) -> Result<(), StoreError> {
        if self.max_connections == 0 {
            return Err(StoreError("max_connections must be positive".into()));
        }
        if self.acquire_timeout.is_zero() {
            return Err(StoreError("acquire_timeout must be positive".into()));
        }
        Ok(())
    }
}

impl PostgresStore {
    /// Open a transaction that writes. Every write goes through here, so that
    /// none waits for a row another session holds for longer than
    /// `HELD_ROW_WAIT` (INVARIANTS.md GL-18). A transaction that only reads
    /// takes no row lock and begins plainly.
    async fn begin_write(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        let begin = bounded_begin_sql(self.waits.row.as_millis());
        self.pool.begin_with(AssertSqlSafe(begin)).await
    }

    /// Connect with default pool bounds and run pending migrations.
    pub async fn connect(url: &str, policy: GrantPolicy) -> Result<Arc<Self>, StoreError> {
        Self::connect_with(url, policy, PoolConfig::default()).await
    }

    /// Connect and run pending migrations (versioned under ./migrations,
    /// tracked by sqlx's _sqlx_migrations table — review finding GL-11).
    ///
    /// Instances starting together against one database take turns: one
    /// migrates while the others wait without holding a snapshot, so an index
    /// built concurrently never deadlocks against them (INVARIANTS.md 42).
    /// The wait ends with the session's `lock_timeout` or `statement_timeout`
    /// when one is set, and is otherwise unbounded.
    ///
    /// TLS follows the URL's `sslmode` and `sslrootcert`, or `PGSSLMODE` and
    /// `PGSSLROOTCERT`, over rustls. The default, `prefer`, neither requires
    /// TLS nor authenticates the server. A non-loopback database whose mode is
    /// not `verify-full` is connected to as configured, and reported with a
    /// warning (INVARIANTS.md 43).
    ///
    /// No write waits for a row another session holds for more than two
    /// seconds, or a shorter `lock_timeout` or `statement_timeout` the session
    /// carries; one that gives up changes nothing and fails with a
    /// [`StoreError`] to retry.
    ///
    /// Note the limits of what these bounds can promise: `acquire_timeout`
    /// covers waiting for a connection, including establishing one, but a read,
    /// or work that is not waiting for a lock, is bounded only by a server-side
    /// `statement_timeout`. Callers must still bound their own calls
    /// (INVARIANTS.md GL-18).
    pub async fn connect_with(
        url: &str,
        policy: GrantPolicy,
        pool_config: PoolConfig,
    ) -> Result<Arc<Self>, StoreError> {
        policy
            .validate()
            .map_err(|e| StoreError(format!("invalid grant policy: {e}")))?;
        pool_config.validate()?;
        let options = connection::options(url)?;
        let pool = PgPoolOptions::new()
            .max_connections(pool_config.max_connections)
            .acquire_timeout(pool_config.acquire_timeout)
            .connect_with(options.clone())
            .await
            .map_err(|error| connection::connect_error(error, &options))?;
        migration::run(&pool).await?;
        let (push, _) = broadcast::channel(PUSH_CHANNEL_CAPACITY);
        let store = Arc::new(PostgresStore {
            pool,
            policy,
            push,
            rollover_turn: AtomicUsize::new(0),
            reclaim_turn: AtomicUsize::new(0),
            waits: HeldRowWaits::STANDARD,
        });
        store.adopt_unset_account_limits().await?;
        Ok(store)
    }

    /// Adopt limits for every account that has live snapshots and holds none:
    /// the state migration 0025 leaves. An account that cannot be adopted now
    /// is reported and left for the next start, or for an operator.
    async fn adopt_unset_account_limits(&self) -> Result<(), StoreError> {
        let accounts: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT account_id FROM tollgate_accounts AS account
              WHERE account_limits IS NULL AND EXISTS (
                    SELECT 1 FROM tollgate_snapshots AS stored
                     WHERE stored.account_id = account.account_id AND stored.deleted = FALSE)
              ORDER BY account_id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(storage)?;
        for account in accounts {
            let adopted = match stored_id(&account, "account identifier") {
                Ok(account) => self.adopt_one(AccountId(account)).await,
                Err(error) => Err(error.into()),
            };
            if let Err(error) = adopted {
                tracing::error!(%error, "account limits could not be adopted");
            }
        }
        Ok(())
    }

    async fn adopt_one(&self, account: AccountId) -> Result<(), SetLimitsError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "SELECT 1 FROM tollgate_accounts
                      WHERE account_id = $1 AND account_limits IS NULL FOR UPDATE",
                )
                .bind(id_bytes(account.0)),
                self.waits.row,
            )
            .await
            .map_err(storage)?;
            // Another instance starting beside this one may have done it.
            if row.is_none() {
                return Ok(None);
            }
            adopt_account_limits(&mut tx, account).await
        }
        .await;
        // No subscriber exists yet: instances learn of it by their next pull.
        finish_transaction(tx, result).await.map(|_| ())
    }

    /// Broadcast a control-plane change to in-process subscribers. No
    /// receivers is not a failure — a pull still observes the change — but
    /// how many instances the push reached is the difference between
    /// propagating in milliseconds and propagating at the next refresh, so
    /// it is reported rather than discarded.
    fn push_to_subscribers(&self, push: SnapshotPush) {
        let principal = push.principal;
        let subscribers = self.push.send(push).unwrap_or(0);
        tracing::debug!(
            %principal,
            subscribers,
            "snapshot pushed to subscribers"
        );
    }

    /// Push a tombstone only when a committed removal changed something.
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

    // ---- reconciliation / test surface (mirrors MemoryStore) ---------

    /// The account's unspent balance, read in one statement outside any
    /// transaction. An unknown account reads as zero, as in `MemoryStore`.
    ///
    /// A negative stored value is reported as a [`StoreError`], never
    /// clamped (INVARIANTS.md 11). For figures that must agree with each
    /// other, use [`conservation`](Self::conservation), which reads them
    /// from one snapshot.
    pub async fn balance(&self, account: AccountId) -> Result<CostUnits, StoreError> {
        let row = sqlx::query("SELECT balance FROM tollgate_accounts WHERE account_id = $1")
            .bind(id_bytes(account.0))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.map(|r| to_units(r.get::<i64, _>(0), "account balance"))
            .transpose()
            .map(|units| units.unwrap_or(CostUnits::ZERO))
    }

    /// Total usage accepted into the account's billing ledger, including
    /// overage usage, read in one statement outside any transaction. An
    /// unknown account reads as zero, as in `MemoryStore`.
    ///
    /// A negative stored value is reported as a [`StoreError`], never
    /// clamped (INVARIANTS.md 11).
    pub async fn usage_recorded(&self, account: AccountId) -> Result<CostUnits, StoreError> {
        let row = sqlx::query("SELECT usage_recorded FROM tollgate_accounts WHERE account_id = $1")
            .bind(id_bytes(account.0))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.map(|r| to_units(r.get::<i64, _>(0), "account usage_recorded"))
            .transpose()
            .map(|units| units.unwrap_or(CostUnits::ZERO))
    }

    /// The terms of the account's ledger equation, for reconciliation
    /// against the ledger contract in `INVARIANTS.md`. `None` when the account
    /// does not exist.
    ///
    /// The account totals and the sums over its active leases are read in one
    /// `REPEATABLE READ, READ ONLY` transaction, so both come from the same
    /// snapshot and a concurrent commit cannot land between them. The
    /// transaction writes nothing.
    ///
    /// Stored state that cannot be a valid ledger is reported as a
    /// [`StoreError`], never clamped or panicked on: a negative unit column
    /// (INVARIANTS.md 11), or active-lease usage exceeding recorded usage.
    /// Whether the returned terms balance is for the caller to check with
    /// [`Conservation::holds`](tollgate_store::Conservation::holds).
    pub async fn conservation(
        &self,
        account: AccountId,
    ) -> Result<Option<Conservation>, StoreError> {
        // One snapshot for both halves. The account's stored totals and the
        // sums over its live leases move together — `ingest` raises
        // `usage_recorded` and the lease's `used` in one transaction — so
        // reading them on two pooled connections let a commit land between
        // them: reconciliation then paired a pre-write total with a post-write
        // sum and reported corruption on a correct ledger, or underflowed the
        // subtraction outright (GL-56).
        //
        // `READ COMMITTED` is not enough, because it takes a fresh snapshot
        // per statement; `REPEATABLE READ` takes one at the first read and
        // holds it for the rest of the transaction. Read-only, so it cannot
        // hit the serialization failures that make `SERIALIZABLE` a retry
        // contract rather than a snapshot.
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let result = async {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            let account_row = sqlx::query(
                "SELECT deposited, balance, usage_recorded, settlement_loss, overage_recorded,
                        expired, restored
                 FROM tollgate_accounts WHERE account_id = $1",
            )
            .bind(id_bytes(account.0))
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            let lease_row = sqlx::query(ACTIVE_LEASE_SUM_SQL)
                .bind(id_bytes(account.0))
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
            Ok::<_, StoreError>((account_row, lease_row))
        }
        .await;
        let (account_row, lease_row) = finish_transaction(tx, result).await?;

        let Some(row) = account_row else {
            return Ok(None);
        };
        let active_grants = to_units(lease_row.get::<i64, _>(0), "active lease grants")?;
        let active_used = to_units(lease_row.get::<i64, _>(1), "active lease usage")?;
        let recorded = to_units(row.get::<i64, _>(2), "usage_recorded")?;
        Ok(Some(Conservation {
            deposited: to_units(row.get::<i64, _>(0), "deposited")?,
            overage_recorded: to_units(row.get::<i64, _>(4), "overage_recorded")?,
            restored: to_units(row.get::<i64, _>(6), "restored")?,
            balance: to_units(row.get::<i64, _>(1), "balance")?,
            active_lease_grants: active_grants,
            // Surfaced, never panicked on. These are two stored columns read
            // from a database this process does not exclusively own, so
            // `recorded < active_used` is corruption to report — the same
            // class as a negative unit column (INVARIANTS.md GL-11) — not an
            // internal invariant a caller could not violate. `MemoryStore`
            // keeps its `expect` because there the counters are maintained by
            // one process under one lock and the state is unrepresentable.
            settled_usage: recorded.checked_sub(active_used).ok_or_else(|| {
                StoreError(format!(
                    "active lease usage {} exceeds recorded usage {} for account {account}",
                    active_used.get(),
                    recorded.get()
                ))
            })?,
            settlement_loss: to_units(row.get::<i64, _>(3), "settlement_loss")?,
            expired: to_units(row.get::<i64, _>(5), "expired")?,
        }))
    }
}

/// One locked lease row, named so its accounting fields cannot be confused at
/// the call site and tooling does not manufacture a Cartesian product of
/// arbitrary replacements for an anonymous seven-field tuple.
struct LockedLeaseRow {
    account_id: Vec<u8>,
    fencing_token: i64,
    granted: i64,
    used: i64,
    credited: i64,
    expires_at: StoredInstant,
    state: i16,
    /// The half of `granted` drawn from the account's periodic allowance, and
    /// the period that funded it. Settlement needs both: the split says which
    /// bucket each unspent unit belongs to, the period says whether the
    /// allowance half still exists (GL-97).
    from_allowance: i64,
    period_start_us: i64,
}

/// Settlement evidence from the account update inside the current transaction.
/// Consolidation uses the credit that survived the period boundary as its floor.
struct ReleasedCredit {
    account: AccountId,
    restored: CostUnits,
    preserves_funding: bool,
}

/// Lock one lease row for a settlement transition.
async fn lock_lease(
    tx: &mut Transaction<'_, Postgres>,
    lease_id: LeaseId,
    wait: Duration,
) -> Result<Option<LockedLeaseRow>, sqlx::Error> {
    let row = lock_row(
        tx,
        sqlx::query(
            "SELECT account_id, fencing_token, granted, used, credited, expires_at_floor_us, state,
                from_allowance, period_start_us, expires_at_submicro_ns
         FROM tollgate_leases WHERE lease_id = $1 FOR UPDATE",
        )
        .bind(id_bytes(lease_id.0)),
        wait,
    )
    .await?;
    Ok(row.map(|row| LockedLeaseRow {
        account_id: row.get(0),
        fencing_token: row.get(1),
        granted: row.get(2),
        used: row.get(3),
        credited: row.get(4),
        expires_at: StoredInstant {
            micros: row.get(5),
            submicro_nanos: row.get(9),
        },
        state: row.get(6),
        from_allowance: row.get(7),
        period_start_us: row.get(8),
    }))
}

/// What a consolidation's release half hands the grant half of the same
/// transaction. A plain acquire returns nothing: [`Exchange::ACQUIRE`].
struct Exchange {
    /// The credit this transaction restored to the account, which the grant
    /// policy's shrink cap may not size the result below (see
    /// [`LeaseAllocator::consolidate`]).
    floor: CostUnits,
    /// The largest quote the returned lease refused, which the grant may grow
    /// to when the restored balance funds it (GL-131).
    needed: CostUnits,
    /// Whether the settlement left total funding unchanged, so a refusal may
    /// attest the ledger it reads (GL-130).
    preserves_funding: bool,
}

impl Exchange {
    const ACQUIRE: Exchange = Exchange {
        floor: CostUnits::ZERO,
        needed: CostUnits::ZERO,
        preserves_funding: true,
    };
}

impl PostgresStore {
    /// One grant, inside a caller-owned transaction.
    async fn acquire_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        account: AccountId,
        requested: CostUnits,
        expires_at: Timestamp,
        exchange: Exchange,
    ) -> Result<Allocation, AllocateError> {
        let Exchange {
            floor,
            needed,
            preserves_funding: settlement_preserves_funding,
        } = exchange;
        let row = lock_row(
            tx,
            sqlx::query(
                "SELECT balance, status, next_fence, allowance_balance, period_start_us
             FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
            )
            .bind(id_bytes(account.0)),
            self.waits.row,
        )
        .await
        .map_err(alloc_storage)?
        .ok_or(AllocateError::UnknownAccount)?;

        // Suspended and Closed both refuse, under one deny reason: no
        // client acts on the distinction, and splitting it would widen
        // `AllocateError`'s per-reason tally for nothing (GL-51).
        if decode_status(row.get::<String, _>(1)).map_err(AllocateError::Storage)?
            != AccountStatus::Active
        {
            return Err(AllocateError::AccountInactive);
        }
        let balance =
            to_units(row.get::<i64, _>(0), "account balance").map_err(AllocateError::Storage)?;
        // The floor and demand are applied to the policy's answer, not to
        // the balance test: the units the caller returned rejoined `balance`
        // earlier in this same transaction, and both are capped by it, so
        // they can only re-select capacity the account demonstrably has, and
        // an account with nothing left still refuses.
        let granted = match self
            .policy
            .consolidation_grant(requested, balance, floor, needed)
        {
            Some(granted) => granted,
            None => {
                // A refused consolidation rolls its settlement back. Only
                // attest when that settlement did not remove funding itself.
                if settlement_preserves_funding && !requested.is_zero() {
                    let budget = sqlx::query(BUDGET_VIEW_SQL)
                        .bind(id_bytes(account.0))
                        .fetch_one(&mut **tx)
                        .await
                        .map_err(alloc_storage)?;
                    let evidence = budget_view(&budget)
                        .map_err(AllocateError::Storage)?
                        .shortfall();
                    return Err(match evidence.exhaustion() {
                        Some(exhausted) => AllocateError::BalanceExhausted(exhausted),
                        None => AllocateError::BalanceInsufficient(evidence),
                    });
                }
                return Err(AllocateError::InsufficientBalance);
            }
        };
        // Allowance first: the units with an expiry date are spent
        // before the manual credits sitting beside them, and the lease
        // remembers the split so settlement can return each half to where
        // it came from (GL-97).
        let granted_i = to_i64(granted, "grant").map_err(AllocateError::Storage)?;
        let allowance_balance = row.get::<i64, _>(3);
        let from_allowance = granted_i.min(allowance_balance);
        let period_start_us = row.get::<i64, _>(4);
        let fence = row.get::<i64, _>(2);
        let fence_token = stored_fence(fence).map_err(AllocateError::Storage)?;

        let lease_id = LeaseId(uuid::Uuid::new_v4().as_u128());

        // The grant commits with this transaction, and a consolidation's
        // settlement has already applied inside it, so the row this returns is
        // the ledger the grant lands in: loss and expiry included.
        let budget = sqlx::query(GRANT_DEBIT_SQL)
            .bind(id_bytes(account.0))
            .bind(granted_i)
            .bind(from_allowance)
            .fetch_one(&mut **tx)
            .await
            .map_err(alloc_storage)?;
        let funding = budget_view(&budget)
            .map_err(AllocateError::Storage)?
            .shortfall();
        sqlx::query(
            "INSERT INTO tollgate_leases
             (lease_id, account_id, fencing_token, granted, used, credited, expires_at_floor_us,
              state, from_allowance, period_start_us, expires_at_submicro_ns, expiry_is_upper_bound)
             VALUES ($1, $2, $3, $4, 0, 0, $5, 0, $6, $7, $8, FALSE)",
        )
        .bind(id_bytes(lease_id.0))
        .bind(id_bytes(account.0))
        .bind(fence)
        .bind(granted_i)
        .bind(StoredInstant::from(expires_at).micros)
        .bind(from_allowance)
        .bind(period_start_us)
        .bind(StoredInstant::from(expires_at).submicro_nanos)
        .execute(&mut **tx)
        .await
        .map_err(alloc_storage)?;

        Ok(Allocation {
            grant: LeaseGrant {
                lease_id,
                account_id: account,
                fencing_token: fence_token,
                units: granted,
                expires_at,
            },
            funding: Some(funding),
        })
    }

    /// One release, returning its account and the credit the account update
    /// actually restored, inside the caller-owned transaction.
    async fn release_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        unspent: CostUnits,
        now: Timestamp,
    ) -> Result<ReleasedCredit, AllocateError> {
        let LockedLeaseRow {
            account_id,
            fencing_token: fence,
            granted,
            used,
            credited: _credited,
            expires_at,
            state,
            from_allowance,
            period_start_us,
        } = lock_lease(tx, lease_id, self.waits.row)
            .await
            .map_err(alloc_storage)?
            .ok_or(AllocateError::UnknownLease)?;

        if stored_fence(fence).map_err(AllocateError::Storage)? != fencing_token {
            return Err(AllocateError::Fenced);
        }
        // Releases are accepted through the grace window (see GrantPolicy::
        // reclaim_grace) — only a settled or grace-exhausted lease refuses.
        let expires_at = expires_at.timestamp().map_err(AllocateError::Storage)?;
        if state != STATE_ACTIVE
            || self
                .policy
                .reclaim_cutoff(now)
                .is_some_and(|cutoff| expires_at <= cutoff)
        {
            return Err(AllocateError::LeaseNotActive);
        }
        // Decoded before the byte form is consumed by the credit below, and
        // returned so a consolidation draws its replacement grant from the
        // account this lease named rather than one a caller supplied.
        let account = AccountId(
            stored_id(&account_id, "lease account identifier").map_err(AllocateError::Storage)?,
        );
        // No lease holds units outside `BIGINT`, so a larger claim is the
        // over-claim it would be at any other size.
        let unspent_i = i64::try_from(unspent.get()).map_err(|_| AllocateError::InvalidRelease)?;
        let loss = granted
            .checked_sub(
                used.checked_add(unspent_i)
                    .ok_or(AllocateError::InvalidRelease)?,
            )
            .filter(|l| *l >= 0)
            .ok_or(AllocateError::InvalidRelease)?;

        sqlx::query("UPDATE tollgate_leases SET state = $2, credited = $3 WHERE lease_id = $1")
            .bind(id_bytes(lease_id.0))
            .bind(STATE_RELEASED)
            .bind(unspent_i)
            .execute(&mut **tx)
            .await
            .map_err(alloc_storage)?;
        // The lease's usage is charged in the order the account spends,
        // allowance first, so the top-up half is what survives a partly
        // spent lease. Crediting the allowance half back first would close
        // the equation just as well while moving durable credits into the
        // bucket that expires at the next boundary (GL-97).
        let from_topup = granted
            .checked_sub(from_allowance)
            .filter(|t| *t >= 0)
            .ok_or_else(|| {
                AllocateError::Storage(StoreError(format!(
                    "lease allowance funding {from_allowance} exceeds its grant {granted}"
                )))
            })?;
        let to_topup = from_topup.min(unspent_i);
        let to_allowance = unspent_i - to_topup;

        // One statement, and the `CASE` is the whole boundary rule: if the
        // account has moved on to a later period, the allowance half is
        // expired instead of returned. Deciding it in SQL against the
        // row's own `period_start_us` keeps the read and the write in one
        // atomic step, so a rollover committing between them cannot make
        // this credit an allowance the account no longer has.
        let credit = sqlx::query(
            "UPDATE tollgate_accounts SET
                 balance = balance + $2
                     + CASE WHEN period_start_us > $5 THEN 0 ELSE $3 END,
                 allowance_balance = allowance_balance
                     + CASE WHEN period_start_us > $5 THEN 0 ELSE $3 END,
                 expired = expired + CASE WHEN period_start_us > $5 THEN $3 ELSE 0 END,
                 settlement_loss = settlement_loss + $4
             WHERE account_id = $1
             RETURNING $2 + CASE WHEN period_start_us > $5 THEN 0 ELSE $3 END",
        )
        .bind(account_id)
        .bind(to_topup)
        .bind(to_allowance)
        .bind(loss)
        .bind(period_start_us);
        let restored: i64 = lock_row(tx, credit, self.waits.row)
            .await
            .and_then(|row| row.ok_or(sqlx::Error::RowNotFound)?.try_get(0))
            .map_err(alloc_storage)?;
        Ok(ReleasedCredit {
            account,
            preserves_funding: loss == 0 && restored == unspent_i,
            restored: to_units(restored, "restored release credit")
                .map_err(AllocateError::Storage)?,
        })
    }

    /// The expiry a grant issued now would carry, clamping to the policy's
    /// `max_ttl`. Fallible before any transaction opens, so a bad TTL never
    /// settles a lease it cannot replace.
    fn grant_expiry(
        &self,
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Timestamp, AllocateError> {
        if ttl <= SignedDuration::ZERO {
            return Err(AllocateError::InvalidTtl);
        }
        now.checked_add(ttl.min(self.policy.max_ttl))
            .map_err(|e| AllocateError::Storage(StoreError(format!("ttl overflow: {e}"))))
    }
}

#[async_trait]
impl LeaseAllocator for PostgresStore {
    async fn acquire(
        &self,
        account: AccountId,
        requested: CostUnits,
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Allocation, AllocateError> {
        let expires_at = self.grant_expiry(ttl, now)?;
        let mut tx = self.begin_write().await.map_err(alloc_storage)?;
        let result = self
            .acquire_in_tx(&mut tx, account, requested, expires_at, Exchange::ACQUIRE)
            .await;
        finish_transaction(tx, result).await
    }

    async fn release(
        &self,
        lease_id: LeaseId,
        fencing_token: FencingToken,
        unspent: CostUnits,
        now: Timestamp,
    ) -> Result<(), AllocateError> {
        let mut tx = self.begin_write().await.map_err(alloc_storage)?;
        let result = self
            .release_in_tx(&mut tx, lease_id, fencing_token, unspent, now)
            .await
            .map(|_| ());
        finish_transaction(tx, result).await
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
        let mut tx = self.begin_write().await.map_err(alloc_storage)?;
        // One transaction for both halves is the whole point. Lease row first
        // and account row second, which is the order `release` already takes,
        // so a consolidation cannot invert the lock order against a concurrent
        // release of a sibling lease on the same account.
        //
        // The new grant is drawn from the account the released lease named,
        // never one the caller supplied, so the two halves cannot disagree
        // about whose balance moved.
        let result = async {
            let released = self
                .release_in_tx(&mut tx, lease_id, fencing_token, unspent, now)
                .await?;
            self.acquire_in_tx(
                &mut tx,
                released.account,
                requested,
                expires_at,
                Exchange {
                    floor: released.restored,
                    needed,
                    preserves_funding: released.preserves_funding,
                },
            )
            .await
        }
        .await;
        finish_transaction(tx, result).await
    }

    async fn reclaim_expired_batch(
        &self,
        now: Timestamp,
        limit: NonZeroUsize,
    ) -> Result<ReclaimBatch, ReclaimError> {
        let Some(cutoff) = self.policy.reclaim_cutoff(now) else {
            return ReclaimBatch::try_new(Vec::new(), limit)
                .map_err(ReclaimError::nothing_committed);
        };
        let cutoff = StoredInstant::from(cutoff);
        let queue_deadline = Instant::now() + self.waits.queue;
        // The first transaction: a failure in it leaves this call nothing
        // confirmed to report.
        let mut reclaimed = self
            .reclaim_page(cutoff, limit)
            .await
            .map_err(ReclaimError::nothing_committed)?;
        let mut held = Vec::new();
        let queued = self
            .reclaim_queued(cutoff, limit, queue_deadline, &mut reclaimed, &mut held)
            .await;
        // The transactions that committed stand whatever failed after them, so
        // both outcomes carry the same record (GH-113).
        let batch = ReclaimBatch::try_new(reclaimed, limit)
            .expect("the page's LIMIT and each queued account's room bound the batch")
            .deferring(held);
        match queued {
            Ok(()) => Ok(batch),
            Err(source) => Err(ReclaimError {
                committed: batch,
                source,
            }),
        }
    }
}

/// Run `selection` and return only rows whose `identifiers` columns can all be
/// named. A selection that met one that cannot logs `unnameable_message` with
/// the count and is taken again without any, so they are neither acted on nor
/// counted against its `LIMIT`. `bind` supplies the parameters, which both
/// texts share.
async fn nameable_rows<F>(
    connection: &mut PgConnection,
    selection: &NameableSelection,
    identifiers: &[usize],
    unnameable_message: &'static str,
    bind: F,
) -> Result<Vec<PgRow>, StoreError>
where
    F: Fn(&'static str) -> Query<'static, Postgres, PgArguments>,
{
    let rows = bind(selection.all)
        .fetch_all(&mut *connection)
        .await
        .map_err(storage)?;
    let unnameable = rows
        .iter()
        .filter(|row| {
            identifiers.iter().any(|&column| {
                stored_id(&row.get::<Vec<u8>, _>(column), "stored identifier").is_err()
            })
        })
        .count();
    if unnameable == 0 {
        return Ok(rows);
    }
    tracing::error!(rows = unnameable, "{unnameable_message}");
    bind(selection.nameable)
        .fetch_all(connection)
        .await
        .map_err(storage)
}

/// [`nameable_rows`] over a selection whose first two columns are a lease's
/// identifier and its account's.
async fn due_leases<F>(
    connection: &mut PgConnection,
    selection: &NameableSelection,
    bind: F,
) -> Result<Vec<PgRow>, StoreError>
where
    F: Fn(&'static str) -> Query<'static, Postgres, PgArguments>,
{
    nameable_rows(
        connection,
        selection,
        &[0, 1],
        "expired leases have identifiers that are not 16 bytes; they are not reclaimed",
        bind,
    )
    .await
}

/// Settle the expired leases `rows` selected, in the transaction that holds
/// each of those lease rows and their account rows.
///
/// A holder that never released cannot prove any unit unspent, so nothing is
/// credited: each remainder becomes provisional settlement loss, which later
/// usage for the lease converts into billed usage (GL-136). `credited` stays
/// zero so that usage fits.
async fn settle_expired(
    tx: &mut Transaction<'_, Postgres>,
    rows: Vec<PgRow>,
) -> Result<Vec<ReclaimedLease>, StoreError> {
    let mut reclaimed = Vec::with_capacity(rows.len());
    let mut lease_ids = Vec::with_capacity(rows.len());
    let mut forfeits: std::collections::BTreeMap<Vec<u8>, i64> = std::collections::BTreeMap::new();
    for row in rows {
        let lease_bytes: Vec<u8> = row.get(0);
        let account_bytes: Vec<u8> = row.get(1);
        let granted = row.get::<i64, _>(2);
        let used = row.get::<i64, _>(3);
        // Validate the whole batch before either set-wise UPDATE: a negative
        // remainder is corruption, and recording it would shrink the
        // account's loss rather than account for a lease.
        let forfeited = granted.checked_sub(used).ok_or_else(|| {
            StoreError(format!(
                "reclaim remainder overflow: granted {granted}, used {used}"
            ))
        })?;
        let forfeited_units = to_units(forfeited, "reclaim remainder")?;
        let total = forfeits.entry(account_bytes.clone()).or_default();
        *total = total
            .checked_add(forfeited)
            .ok_or_else(|| StoreError("reclaim loss sum overflow".into()))?;
        lease_ids.push(lease_bytes.clone());
        reclaimed.push(ReclaimedLease {
            lease_id: LeaseId(stored_id(&lease_bytes, "lease identifier")?),
            account_id: AccountId(stored_id(&account_bytes, "lease account identifier")?),
            forfeited: forfeited_units,
        });
    }

    if reclaimed.is_empty() {
        return Ok(reclaimed);
    }

    let (account_ids, account_forfeits): (Vec<_>, Vec<_>) = forfeits.into_iter().unzip();
    let expected_lease_rows = u64::try_from(lease_ids.len())
        .map_err(|_| StoreError("reclaim lease row count exceeds u64 range".into()))?;
    let expected_account_rows = u64::try_from(account_ids.len())
        .map_err(|_| StoreError("reclaim account row count exceeds u64 range".into()))?;

    let updated_leases = sqlx::query(
        "UPDATE tollgate_leases
         SET state = $2, credited = 0
         WHERE lease_id = ANY($1) AND state = $3",
    )
    .bind(&lease_ids)
    .bind(STATE_EXPIRED)
    .bind(STATE_ACTIVE)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    if updated_leases.rows_affected() != expected_lease_rows {
        return Err(StoreError(format!(
            "reclaim updated {} of {} locked lease rows",
            updated_leases.rows_affected(),
            lease_ids.len()
        )));
    }

    let updated_accounts = sqlx::query(
        "UPDATE tollgate_accounts AS account
         SET settlement_loss = account.settlement_loss + delta.forfeited
         FROM UNNEST($1::bytea[], $2::bigint[]) AS delta(account_id, forfeited)
         WHERE account.account_id = delta.account_id",
    )
    .bind(&account_ids)
    .bind(&account_forfeits)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    if updated_accounts.rows_affected() != expected_account_rows {
        return Err(StoreError(format!(
            "reclaim updated {} of {} locked account rows",
            updated_accounts.rows_affected(),
            account_ids.len()
        )));
    }

    Ok(reclaimed)
}

impl PostgresStore {
    /// Cross up to `limit` due accounts, adding each committed crossing to
    /// `crossings`, then name the accounts that cannot be funded. A batch that
    /// fills its limit names none.
    async fn cross_due_periods(
        &self,
        now: Timestamp,
        limit: NonZeroUsize,
        crossings: &mut Crossings,
    ) -> Result<Vec<AccountId>, StoreError> {
        let limit_i = i64::try_from(limit.get())
            .map_err(|_| StoreError(format!("rollover batch limit exceeds i64 range: {limit}")))?;
        let queue_deadline = Instant::now() + self.waits.queue;
        // One statement per period kind, because the boundary is a property of
        // the period: a weekly schedule and a monthly one are due at different
        // instants, and a single comparison could only be right for one of
        // them. The exhaustive match in `every_period_is_swept` is what makes
        // a new variant a compile error here rather than a silently unswept
        // schedule.
        'periods: for period in Period::ALL {
            let sweep = Sweep::of(*period, now);
            let boundary_us = ts_micros(sweep.instant);
            loop {
                let room = limit.get() - crossings.rolled.len();
                if room == 0 {
                    break 'periods;
                }
                // One statement, so the selection and the crossing cannot be
                // separated: once it commits, `period_start_us < boundary` is
                // false for every row it took, so a boundary is crossed exactly
                // once however many passes race it. The page skips locked rows
                // so that one of them does not hold up the rest.
                //
                // The prior `allowance_balance` is read in the CTE because the
                // UPDATE cannot return it: PostgreSQL's RETURNING sees the new
                // row only, and `expired` has to be reported as the delta it
                // is.
                let room_i = i64::try_from(room)
                    .map_err(|_| StoreError("rollover batch row count exceeds i64 range".into()))?;
                // Skipping locked rows does not skip a locked table, so the
                // page runs under the write bound like every other lock.
                let mut tx = self.begin_write().await.map_err(storage)?;
                let page = sqlx::query(sweep.page)
                    .bind(period.as_str())
                    .bind(boundary_us)
                    .bind(room_i)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage);
                let rows = finish_transaction(tx, page).await?;
                crossings.record(&rows)?;
                // A short page took every due row that was free. A full one is
                // followed by another: a row it crossed but could not name took
                // no place in the batch, and is no longer due.
                if rows.len() < room {
                    break;
                }
            }

            // A skipped row may be held by ordinary traffic rather than by
            // another pass: every acquire locks its account, and instances
            // asking for an exhausted account's next lease keep its row held
            // almost continuously. Skipping it again on every tick would
            // withhold the allowance from exactly the account waiting for it,
            // so what is left is crossed one row at a time, queueing for each
            // within this call's budget.
            let mut connection = self.pool.acquire().await.map_err(storage)?;
            let rows = nameable_rows(
                &mut connection,
                sweep.overdue,
                &[0],
                "accounts due to cross their budget boundary are held and cannot be named",
                |sql| {
                    sqlx::query(sql)
                        .bind(period.as_str())
                        .bind(boundary_us)
                        .bind(limit_i)
                },
            )
            .await?;
            // The queue below takes connections of its own.
            drop(connection);
            if rows.is_empty() {
                continue;
            }
            let mut overdue: Vec<Vec<u8>> = rows.iter().map(|row| row.get(0)).collect();
            // Each pass starts one further along, so that a row held for good
            // cannot always be the one the budget is spent on.
            let turn = self.rollover_turn.fetch_add(1, Ordering::Relaxed) % overdue.len();
            overdue.rotate_left(turn);
            for account in overdue {
                if crossings.rolled.len() == limit.get() {
                    break;
                }
                let account = stored_id(&account, "account identifier")?;
                let Some(wait) = self.waits.queued(queue_deadline) else {
                    crossings.deferred += 1;
                    continue;
                };
                let statement = queued_crossing_sql(*period, boundary_us, account, wait);
                // Every result is read, so success is reported only after the
                // implicit transaction has committed.
                // Safe to send as text: see `queued_crossing_sql`.
                match sqlx::raw_sql(AssertSqlSafe(statement))
                    .fetch_all(&self.pool)
                    .await
                {
                    // The first row is the timeout's. No other: another pass
                    // crossed the account while this one waited.
                    Ok(rows) => crossings.record(rows.get(1..).unwrap_or_default())?,
                    Err(error) if gave_up_waiting(&error) => crossings.deferred += 1,
                    Err(error) => return Err(storage(error)),
                }
            }
        }
        // The batch that ends a drain names the refused, so a drain sees each
        // once.
        if crossings.rolled.len() == limit.get() {
            return Ok(Vec::new());
        }
        // Read after the crossings, so an account that became unfundable while
        // this call waited for its row is named by this batch. One past the
        // limit from each period is enough to tell that the list was cut.
        let mut refused = Vec::new();
        for period in Period::ALL {
            let sweep = Sweep::of(*period, now);
            // A period that deposits nothing cannot be refused for it.
            let Some(refused_selection) = sweep.refused else {
                continue;
            };
            let mut connection = self.pool.acquire().await.map_err(storage)?;
            // Refused rows stay at the head of the due index, so unnameable
            // ones are excluded rather than left to take the places of others.
            let rows = nameable_rows(
                &mut connection,
                refused_selection,
                &[1],
                "accounts with an unfundable allowance cannot be named in the report",
                |sql| {
                    sqlx::query(sql)
                        .bind(period.as_str())
                        .bind(ts_micros(sweep.instant))
                        .bind(limit_i.saturating_add(1))
                },
            )
            .await?;
            for row in &rows {
                let account = stored_id(&row.get::<Vec<u8>, _>(1), "account identifier")?;
                refused.push((row.get::<i64, _>(0), account));
            }
        }
        refused.sort_unstable();
        Ok(refused
            .into_iter()
            .map(|(_, account)| AccountId(account))
            .collect())
    }

    /// Settle, in one transaction, the due leases whose lease and account rows
    /// are both free.
    async fn reclaim_page(
        &self,
        cutoff: StoredInstant,
        limit: NonZeroUsize,
    ) -> Result<Vec<ReclaimedLease>, StoreError> {
        let limit_i = i64::try_from(limit.get())
            .map_err(|_| StoreError(format!("reclaim batch limit exceeds i64 range: {limit}")))?;
        // Reclaim only once the grace window past expiry has fully lapsed:
        // expires_at + grace <= now  iff  expires_at <= now - grace.
        // Both tuple components preserve the exact timestamp ordering.
        // The page takes only leases whose own row and account row are both
        // free, so it never waits and a held account does not fill it. SKIP
        // LOCKED also lets concurrent sweepers cooperate, and the limit keeps
        // both the locks and the transaction's row work bounded.
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            let rows = due_leases(&mut tx, &RECLAIM_DUE_LEASES, |sql| {
                sqlx::query(sql)
                    .bind(cutoff.micros)
                    .bind(cutoff.submicro_nanos)
                    .bind(limit_i)
            })
            .await?;
            settle_expired(&mut tx, rows).await
        }
        .await;
        finish_transaction(tx, result).await
    }

    /// Queue for the accounts whose due leases a partial page left, one
    /// transaction per account, adding what settles to `reclaimed` and the
    /// accounts that could not be locked in time to `held`.
    async fn reclaim_queued(
        &self,
        cutoff: StoredInstant,
        limit: NonZeroUsize,
        queue_deadline: Instant,
        reclaimed: &mut Vec<ReclaimedLease>,
        held: &mut Vec<AccountId>,
    ) -> Result<(), StoreError> {
        // A full batch has no room for the queue; its caller runs another.
        if reclaimed.len() == limit.get() {
            return Ok(());
        }
        let limit_i = i64::try_from(limit.get())
            .map_err(|_| StoreError(format!("reclaim batch limit exceeds i64 range: {limit}")))?;
        let mut connection = self.pool.acquire().await.map_err(storage)?;
        let rows = due_leases(&mut connection, &OVERDUE_LEASES, |sql| {
            sqlx::query(sql)
                .bind(cutoff.micros)
                .bind(cutoff.submicro_nanos)
                .bind(limit_i)
        })
        .await?;
        // The queue below takes connections of its own.
        drop(connection);
        // Each account once, oldest due lease first.
        let mut seen = std::collections::BTreeSet::new();
        let mut overdue: Vec<Vec<u8>> = rows.iter().map(|row| row.get(1)).collect();
        overdue.retain(|account| seen.insert(account.clone()));
        if overdue.is_empty() {
            return Ok(());
        }
        // Each call starts one further along, so that a row held for good
        // cannot always be the one the budget is spent on.
        let turn = self.reclaim_turn.fetch_add(1, Ordering::Relaxed) % overdue.len();
        overdue.rotate_left(turn);
        for account in overdue {
            let room = limit.get() - reclaimed.len();
            if room == 0 {
                break;
            }
            let account_id = AccountId(stored_id(&account, "lease account identifier")?);
            let Some(wait) = self.waits.queued(queue_deadline) else {
                held.push(account_id);
                continue;
            };
            match self.reclaim_account(cutoff, &account, room, wait).await? {
                Some(settled) => reclaimed.extend(settled),
                None => held.push(account_id),
            }
        }
        Ok(())
    }

    /// Wait up to `wait_ms` for one account's row, then settle up to `room` of
    /// its due leases. `None` when the row stayed held, with nothing changed.
    ///
    /// The account row is the only one waited for, and nothing is held during
    /// the wait: the leases are selected afterwards, skipping any that are
    /// locked. So this takes the two in the opposite order from release and
    /// ingest and still cannot be part of a deadlock.
    async fn reclaim_account(
        &self,
        cutoff: StoredInstant,
        account: &[u8],
        room: usize,
        wait_ms: u128,
    ) -> Result<Option<Vec<ReclaimedLease>>, StoreError> {
        let room = i64::try_from(room)
            .map_err(|_| StoreError("reclaim batch room exceeds i64 range".into()))?;
        let mut tx = self.begin_write().await.map_err(storage)?;
        let locked = async {
            tighten_timeout(&mut tx, "statement_timeout", wait_ms).await?;
            sqlx::query(ACCOUNT_LOCK_SQL)
                .bind(account)
                .fetch_one(&mut *tx)
                .await?;
            sqlx::query(RESTORE_STATEMENT_TIMEOUT_SQL)
                .execute(&mut *tx)
                .await
        }
        .await;
        match locked {
            Ok(_) => {}
            Err(error) if gave_up_waiting(&error) => {
                tx.rollback().await.map_err(storage)?;
                return Ok(None);
            }
            Err(error) => return finish_transaction(tx, Err(storage(error))).await,
        }
        let result = async {
            let account = account.to_vec();
            let rows = due_leases(&mut tx, &ACCOUNT_DUE_LEASES, |sql| {
                sqlx::query(sql)
                    .bind(cutoff.micros)
                    .bind(cutoff.submicro_nanos)
                    .bind(room)
                    .bind(account.clone())
            })
            .await?;
            settle_expired(&mut tx, rows).await
        }
        .await;
        finish_transaction(tx, result).await.map(Some)
    }

    /// What ingest reports when a wait ran out: which of the batch's accounts
    /// are held at this moment. The probe skips locked rows and waits at most
    /// `PROBE_WAIT` for a locked table; its failure only costs the names.
    async fn gave_up_ingest(&self, error: IngestError, accounts: &[Vec<u8>]) -> IngestError {
        let probe = async {
            // Only a number is written in, as for `begin_write`.
            let begin = bounded_begin_sql(PROBE_WAIT.as_millis());
            let mut tx = self.pool.begin_with(AssertSqlSafe(begin)).await?;
            let rows = sqlx::query_scalar::<_, Vec<u8>>(HELD_ACCOUNTS_SQL)
                .bind(accounts)
                .fetch_all(&mut *tx)
                .await?;
            tx.rollback().await?;
            Ok::<_, sqlx::Error>(rows)
        };
        let held = probe.await.map(|rows| {
            rows.iter()
                .map(|account| match stored_id(account, "account identifier") {
                    Ok(account) => AccountId(account).to_string(),
                    Err(error) => error.to_string(),
                })
                .collect::<Vec<_>>()
                .join(", ")
        });
        let held = match held {
            Ok(held) if held.is_empty() => "none of its account rows is held now".to_owned(),
            Ok(held) => format!("held accounts: {held}"),
            Err(probe) => format!("held accounts unknown: {probe}"),
        };
        tracing::warn!(
            operation = "ingest",
            %held,
            "ingest gave up waiting for a row another session holds; nothing was recorded"
        );
        IngestError::Unavailable(StoreError(format!(
            "ingest gave up waiting for a row another session holds, and recorded nothing \
             ({held}): {error}"
        )))
    }
}

/// What an ingest transaction does with a row another session holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldRows {
    /// Wait for it, within the held-row bound.
    Wait,
    /// Take only free rows, and leave the events of a held account unrecorded.
    Skip,
}

/// Why an ingest transaction changed nothing.
struct IngestFailure {
    error: IngestError,
    /// The database ended one of the transaction's waits.
    gave_up: bool,
}

impl PostgresStore {
    /// One ingest transaction over `events`: the report of what it recorded,
    /// and the accounts whose events it left out because a row of theirs was
    /// held, which is none under [`HeldRows::Wait`].
    async fn record_batch(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        held_rows: HeldRows,
        now: Timestamp,
    ) -> Result<(IngestReport, BTreeSet<AccountId>), IngestFailure> {
        // One transaction per *batch* (review finding GL-8): leases are locked
        // in a single sorted ANY() query (sorted to keep concurrent batches
        // deadlock-free), duplicates are detected with one lookup, events are
        // classified in memory against the locked rows, and the accepted set
        // lands via one bulk insert plus set-wise per-lease/per-account
        // updates. Classification in application code preserves the partial
        // acceptance contract without savepoints.
        let mut report = IngestReport {
            unattributed: Some(0),
            ..IngestReport::default()
        };
        let mut held: BTreeSet<AccountId> = BTreeSet::new();
        if events.is_empty() {
            return Ok((report, held));
        }

        // Encode each ID and timestamp exactly once before opening the
        // transaction. The prepared values are reused by the lock, dedup,
        // classification, insert, and aggregate-update phases. Units are
        // checked once later, after duplicate and capability classification, to
        // preserve the partial-acceptance ordering.
        struct PreparedEvent<'a> {
            event: &'a UsageEvent,
            request_id: Vec<u8>,
            account_id: Vec<u8>,
            key_id: Option<Vec<u8>>,
            /// `None` for overage, which names no lease. Every phase below
            /// keys off this rather than re-matching on the source, so a lease
            /// id can never be conjured for an event that has none.
            lease_id: Option<Vec<u8>>,
            occurred_at_us: i64,
        }
        let mut prepared: Vec<PreparedEvent<'_>> = events
            .iter()
            .map(|event| {
                Ok(PreparedEvent {
                    event,
                    request_id: id_bytes(event.request_id.0),
                    account_id: id_bytes(event.account_id.0),
                    key_id: event.key_id.map(|id| id_bytes(id.0)),
                    lease_id: event.source.lease_id().map(|id| id_bytes(id.0)),
                    occurred_at_us: ts_micros(event.occurred_at),
                })
            })
            .collect::<Result<_, StoreError>>()
            .map_err(IngestFailure::from)?;

        let mut tx = self
            .begin_write()
            .await
            .map_err(|error| IngestFailure::from(storage(error)))?;
        // Set when the database ends one of this transaction's waits.
        let mut gave_up = false;
        // Logged only once the transaction that recorded them has committed.
        let mut declined: Vec<(UsageEvent, FailureCode, bool)> = Vec::new();
        let result: Result<_, IngestError> = async {
            // Lock every referenced lease in one global account/lease order.
            // A cycle needs two waiters that each hold a row: release touches
            // a single lease, and reclaim never waits for a row while holding
            // one -- its page skips locked rows (GL-65) and its queue takes
            // an account while holding nothing, then skips locked leases.
            // Concurrent ingests are therefore what this order is for, with
            // the lease-then-account phase order below shared with release.
            let lease_ids: Vec<Vec<u8>> = prepared
                .iter()
                .filter_map(|event| event.lease_id.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            struct LeaseRow {
                account_id: Vec<u8>,
                fence: i64,
                granted: i64,
                used: i64,
                used_delta: Option<NonZeroI64>,
                credited: i64,
                settled: bool,
                /// An expiry reclaim settled it, forfeiting what its holder
                /// had not reported: no reported failure credits it.
                forfeited: bool,
                /// A reported failure in this batch credited one of its charges.
                credited_now: bool,
                /// What a credit of this lease's charges splits against.
                from_allowance: i64,
                restored: i64,
                restored_topup: i64,
                period_start_us: i64,
            }
            // A skipping selection leaves a held lease out, so below it reads
            // as unknown: its account's events are removed first, and what is
            // left naming it claims another account and is a mismatch anyway.
            let selection = sqlx::query(match held_rows {
                HeldRows::Wait => INGEST_LEASES_SQL,
                HeldRows::Skip => INGEST_FREE_LEASES_SQL,
            })
            .bind(&lease_ids);
            let rows = lock_rows_bounded(&mut tx, selection, self.waits.row)
                .await
                .map_err(noting_waits(&mut gave_up))?;
            let mut leases: std::collections::BTreeMap<Vec<u8>, LeaseRow> =
                std::collections::BTreeMap::new();
            for row in rows {
                let lease_id: Vec<u8> = row.get(0);
                let fence: i64 = row.get(2);
                let granted: i64 = row.get(3);
                let used: i64 = row.get(4);
                let credited: i64 = row.get(5);
                leases.insert(
                    lease_id,
                    LeaseRow {
                        account_id: row.get(1),
                        fence,
                        granted,
                        used,
                        used_delta: None,
                        credited,
                        settled: row.get::<i16, _>(6) != STATE_ACTIVE,
                        forfeited: row.get::<i16, _>(6) == STATE_EXPIRED,
                        credited_now: false,
                        from_allowance: row.get(7),
                        restored: row.get(8),
                        restored_topup: row.get(9),
                        period_start_us: row.get(10),
                    },
                );
            }

            if held_rows == HeldRows::Skip {
                let mut accounts: BTreeSet<Vec<u8>> = BTreeSet::new();
                // The leases the selection left out that exist are held.
                let missing: Vec<&Vec<u8>> = lease_ids
                    .iter()
                    .filter(|id| !leases.contains_key(*id))
                    .collect();
                if !missing.is_empty() {
                    let owners: std::collections::BTreeMap<Vec<u8>, Vec<u8>> =
                        sqlx::query(LEASE_ACCOUNTS_SQL)
                            .bind(&missing)
                            .fetch_all(&mut *tx)
                            .await
                            .map_err(storage)?
                            .into_iter()
                            .map(|row| (row.get(0), row.get(1)))
                            .collect();
                    accounts.extend(
                        prepared
                            .iter()
                            .filter(|event| {
                                event.lease_id.as_ref().and_then(|id| owners.get(id))
                                    == Some(&event.account_id)
                            })
                            .map(|event| event.account_id.clone()),
                    );
                }
                let named: Vec<&Vec<u8>> = prepared.iter().map(|event| &event.account_id).collect();
                let rows = sqlx::query(LOCK_FREE_ACCOUNTS_SQL)
                    .bind(&named)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(noting_waits(&mut gave_up))?;
                accounts.extend(rows.iter().map(|row| row.get::<Vec<u8>, _>(0)));
                if prepared.iter().any(|event| event.key_id.is_some()) {
                    let keys: Vec<&Option<Vec<u8>>> =
                        prepared.iter().map(|event| &event.key_id).collect();
                    let rows = sqlx::query(LOCK_FREE_CREDENTIALS_SQL)
                        .bind(&keys)
                        .bind(&named)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(noting_waits(&mut gave_up))?;
                    accounts.extend(rows.iter().map(|row| row.get::<Vec<u8>, _>(0)));
                }
                // A deferred event takes no further part: it is not looked up,
                // classified or written, and its request id stays unclaimed.
                prepared.retain(|event| {
                    let defer = accounts.contains(&event.account_id);
                    if defer {
                        held.insert(event.event.account_id);
                    }
                    !defer
                });
            }

            // Existing request ids in one lookup.
            let request_ids: Vec<Vec<u8>> = prepared
                .iter()
                .map(|event| event.request_id.clone())
                .collect();
            let mut seen: std::collections::HashSet<Vec<u8>> = sqlx::query(
                "SELECT request_id FROM tollgate_usage_events WHERE request_id = ANY($1)",
            )
            .bind(&request_ids)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?
            .into_iter()
            .map(|row| row.get::<Vec<u8>, _>(0))
            .collect();

            // Which accounts referenced by *overage* events actually exist.
            //
            // A leased event proves its account exists by resolving a lease
            // row, whose `account_id` is a foreign key. An overage event has
            // no such proof, and the memory backend rejects one naming an
            // unknown account -- so this backend must too, or the two
            // classify the same batch differently.
            //
            // Read without `FOR UPDATE`, deliberately. The accounts these
            // events touch are locked in account order further down, after
            // the leases, and taking that lock here instead would invert the
            // lease-then-account order every writing transaction agrees on.
            // A row that vanished between this probe and that lock would fail
            // the lock's own count check and roll the batch back, which is the
            // fail-closed outcome; nothing in this store deletes accounts.
            let overage_account_ids: Vec<Vec<u8>> = prepared
                .iter()
                .filter(|event| event.lease_id.is_none())
                .map(|event| event.account_id.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            let known_overage_accounts: std::collections::HashSet<Vec<u8>> =
                if overage_account_ids.is_empty() {
                    std::collections::HashSet::new()
                } else {
                    sqlx::query(
                        "SELECT account_id FROM tollgate_accounts WHERE account_id = ANY($1)",
                    )
                    .bind(&overage_account_ids)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage)?
                    .into_iter()
                    .map(|row| row.get::<Vec<u8>, _>(0))
                    .collect()
                };

            // Classify in memory against the locked rows (identical rules to
            // MemoryStore: capability triple, then the conservation fit that
            // also converts a released lease's provisional loss into billed usage).
            struct Accepted {
                event_index: usize,
                settled: bool,
                /// The lease's stored fence, already validated positive;
                /// acceptance required the event's token to equal it, so this
                /// is the event's fence in storage form with no reconversion.
                /// `None` for overage, whose row carries no capability.
                fence: Option<i64>,
                /// True when these units were extended as unfunded credit, so
                /// they fund the ledger as well as bill it.
                overage: bool,
                /// Checked once during classification and reused by every
                /// aggregate and insert array.
                units: i64,
            }
            let mut accepted: Vec<Accepted> = Vec::with_capacity(prepared.len());
            for (event_index, event) in prepared.iter().enumerate() {
                if seen.contains(event.request_id.as_slice()) {
                    report.duplicate += 1;
                    continue;
                }
                let Some(lease_key) = event.lease_id.as_deref() else {
                    // Overage: no capability to verify and no lease capacity
                    // to fit inside, so the only question is whether the
                    // account exists. It is accepted regardless of the
                    // account's current enforcement mode -- the ledger does
                    // not record which mode a request was admitted under, and
                    // discarding a charge because the account was switched
                    // back to `Strict` after the work ran would be fail-open
                    // on accounting.
                    if !known_overage_accounts.contains(event.account_id.as_slice()) {
                        report.rejected += 1;
                        continue;
                    }
                    let Ok(units) = i64::try_from(event.event.units.get()) else {
                        // Caller data outside this backend's storage domain
                        // rejects this event, not the valid neighboring work.
                        report.rejected += 1;
                        continue;
                    };
                    seen.insert(event.request_id.clone());
                    accepted.push(Accepted {
                        event_index,
                        // Overage belongs to no lease, so there is no
                        // provisional settlement loss for it to convert and
                        // it is settled the moment it is recorded.
                        settled: false,
                        fence: None,
                        overage: true,
                        units,
                    });
                    report.accepted += 1;
                    continue;
                };
                let Some(lease) = leases.get_mut(lease_key) else {
                    report.rejected += 1;
                    continue;
                };
                if Some(stored_fence(lease.fence)?) != event.event.source.fencing_token()
                    || lease.account_id.as_slice() != event.account_id.as_slice()
                {
                    report.rejected += 1;
                    continue;
                }
                to_units(lease.granted, "lease granted")?;
                to_units(lease.used, "lease used")?;
                to_units(lease.credited, "lease credited")?;
                let Ok(units) = i64::try_from(event.event.units.get()) else {
                    report.rejected += 1;
                    continue;
                };
                let lease_number = stored_id(lease_key, "lease identifier")?;
                let committed = lease
                    .used
                    .checked_add(lease.used_delta.map_or(0, NonZeroI64::get))
                    .and_then(|used| used.checked_add(lease.credited))
                    .ok_or_else(|| {
                        StoreError(format!(
                            "lease accounting overflow for {:#034x}",
                            lease_number
                        ))
                    })?;
                // A negative remainder is corruption: rejecting the event
                // instead would discard its charge for good.
                let remaining = lease
                    .granted
                    .checked_sub(committed)
                    .filter(|remaining| *remaining >= 0)
                    .ok_or_else(|| {
                        StoreError(format!(
                            "lease accounting exceeds grant for {:#034x}: granted {}, committed {committed}",
                            lease_number, lease.granted
                        ))
                    })?;
                if units > remaining {
                    report.rejected += 1;
                    continue;
                }
                let used_delta = lease
                    .used_delta
                    .map_or(0, NonZeroI64::get)
                    .checked_add(units)
                    .ok_or_else(|| {
                        StoreError(format!(
                            "lease usage delta overflow for {:#034x}",
                            lease_number
                        ))
                    })?;
                lease.used_delta = NonZeroI64::new(used_delta);
                seen.insert(event.request_id.clone());
                accepted.push(Accepted {
                    event_index,
                    settled: lease.settled,
                    fence: Some(lease.fence),
                    overage: false,
                    units,
                });
                report.accepted += 1;
            }

            if accepted.is_empty() {
                return Ok(report);
            }

            #[derive(Default)]
            struct AccountDelta {
                usage: i64,
                loss: i64,
                /// Units that fund themselves: overage bills and funds in the
                /// same transaction, so the equation closes by construction
                /// rather than by a later reconciliation step.
                overage: i64,
            }

            // Bulk insert the accepted events.
            let (
                mut rid,
                mut acct,
                mut lease,
                mut fence,
                mut units,
                mut at,
                mut revision,
                mut keys,
                mut failures,
            ) = (
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
                Vec::with_capacity(accepted.len()),
            );
            let mut account_deltas: std::collections::BTreeMap<Vec<u8>, AccountDelta> =
                std::collections::BTreeMap::new();
            for accepted_event in &accepted {
                let event = &prepared[accepted_event.event_index];
                rid.push(event.request_id.clone());
                acct.push(event.account_id.clone());
                keys.push(event.key_id.clone());
                lease.push(event.lease_id.clone());
                fence.push(accepted_event.fence);
                units.push(accepted_event.units);
                at.push(event.occurred_at_us);
                // Carried verbatim: 32 bytes in, 32 bytes out, and the
                // schema's length CHECK says so. Unlike the identifiers
                // above this needs no width conversion — the Rust type is
                // already the stored representation.
                revision.push(event.event.policy_revision.as_bytes().to_vec());
                failures.push(event.event.failure.map(|code| i32::from(code.0)));
                if accepted_event.overage {
                    debug_assert!(
                        event.lease_id.is_none() && accepted_event.fence.is_none(),
                        "an overage row must carry neither half of a capability"
                    );
                }

                let entry = account_deltas.entry(event.account_id.clone()).or_default();
                entry.usage = entry.usage.checked_add(accepted_event.units).ok_or_else(|| {
                    IngestError::Refused(StoreError(format!(
                        "usage delta overflow for account {:#034x}",
                        event.event.account_id.0
                    )))
                })?;
                if accepted_event.settled {
                    entry.loss = entry.loss.checked_add(accepted_event.units).ok_or_else(|| {
                        IngestError::Refused(StoreError(format!(
                            "settlement loss delta overflow for account {:#034x}",
                            event.event.account_id.0
                        )))
                    })?;
                }
                if accepted_event.overage {
                    entry.overage =
                        entry.overage.checked_add(accepted_event.units).ok_or_else(|| {
                            IngestError::Refused(StoreError(format!(
                                "overage delta overflow for account {:#034x}",
                                event.event.account_id.0
                            )))
                        })?;
                }
            }
            let inserted = sqlx::query(
                "INSERT INTO tollgate_usage_events
                 (request_id, account_id, lease_id, fencing_token, units, occurred_at_us, policy_revision, key_id, failure_code)
                 SELECT * FROM UNNEST($1::bytea[], $2::bytea[], $3::bytea[], $4::bigint[], $5::bigint[], $6::bigint[], $7::bytea[], $8::bytea[], $9::integer[])",
            )
            .bind(&rid)
            .bind(&acct)
            .bind(&lease)
            .bind(&fence)
            .bind(&units)
            .bind(&at)
            .bind(&revision)
            .bind(&keys)
            .bind(&failures)
            .execute(&mut *tx)
            .await
            .map_err(noting_waits(&mut gave_up))?;
            let expected_event_rows = u64::try_from(accepted.len())
                .map_err(|_| StoreError("accepted event count exceeds u64 range".into()))?;
            if inserted.rows_affected() != expected_event_rows {
                return Err(IngestError::Unavailable(StoreError(format!(
                    "ingest inserted {} of {} accepted usage rows",
                    inserted.rows_affected(),
                    accepted.len()
                ))));
            }

            // Every lease row was already locked by the sorted SELECT above,
            // so one set-wise statement can apply the grouped usage deltas
            // without adding a round trip per distinct lease.
            let (lease_update_ids, lease_used_deltas): (Vec<Vec<u8>>, Vec<i64>) = leases
                .iter()
                .filter_map(|(lease_id, row)| {
                    row.used_delta
                        .map(|used_delta| (lease_id.clone(), used_delta.get()))
                })
                .unzip();
            if !lease_update_ids.is_empty() {
                let updated_leases = sqlx::query(
                    "UPDATE tollgate_leases AS lease
                     SET used = lease.used + delta.used
                     FROM UNNEST($1::bytea[], $2::bigint[]) AS delta(lease_id, used)
                     WHERE lease.lease_id = delta.lease_id",
                )
                .bind(&lease_update_ids)
                .bind(&lease_used_deltas)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
                let expected_lease_rows = u64::try_from(lease_update_ids.len())
                    .map_err(|_| StoreError("ingest lease row count exceeds u64 range".into()))?;
                if updated_leases.rows_affected() != expected_lease_rows {
                    return Err(IngestError::Unavailable(StoreError(format!(
                        "ingest updated {} of {} locked lease rows",
                        updated_leases.rows_affected(),
                        lease_update_ids.len()
                    ))));
                }
            }

            let mut account_ids = Vec::with_capacity(account_deltas.len());
            let mut account_usage_deltas = Vec::with_capacity(account_deltas.len());
            let mut account_loss_deltas = Vec::with_capacity(account_deltas.len());
            let mut account_overage_deltas = Vec::with_capacity(account_deltas.len());
            for (account_id, delta) in &account_deltas {
                account_ids.push(account_id.clone());
                account_usage_deltas.push(delta.usage);
                account_loss_deltas.push(delta.loss);
                account_overage_deltas.push(delta.overage);
            }

            // A set-wise UPDATE does not promise row-lock order. Lock every
            // affected account explicitly in byte order first. BTreeMap made
            // account_ids sorted, preserving ingest's lease-then-account
            // order and preventing concurrent multi-account batches from
            // forming a deadlock cycle.
            let selection = sqlx::query(
                "SELECT account_id, usage_recorded, settlement_loss, overage_recorded,
                        period_start_us
                 FROM tollgate_accounts
                 WHERE account_id = ANY($1)
                 ORDER BY account_id FOR UPDATE",
            )
            .bind(&account_ids);
            let locked_accounts = lock_rows_bounded(&mut tx, selection, self.waits.row)
                .await
                .map_err(noting_waits(&mut gave_up))?;
            if locked_accounts.len() != account_ids.len() {
                return Err(IngestError::Unavailable(StoreError(format!(
                    "ingest locked {} of {} referenced account rows",
                    locked_accounts.len(),
                    account_ids.len()
                ))));
            }

            let mut periods: std::collections::BTreeMap<Vec<u8>, i64> =
                std::collections::BTreeMap::new();

            // Validate every account before the set-wise mutation. The
            // per-lease fit check bounds each straggler by the provisional
            // loss its own release recorded, so a short account loss means
            // ledger corruption and the entire transaction must roll back.
            for row in locked_accounts {
                let account_id: Vec<u8> = row.get(0);
                let usage_recorded: i64 = row.get(1);
                let settlement_loss: i64 = row.get(2);
                let overage_recorded: i64 = row.get(3);
                to_units(usage_recorded, "account usage_recorded")?;
                to_units(settlement_loss, "account settlement_loss")?;
                to_units(overage_recorded, "account overage_recorded")?;
                periods.insert(account_id.clone(), row.get(4));
                let account_number = stored_id(&account_id, "account identifier")?;
                let delta = account_deltas.get(&account_id).ok_or_else(|| {
                    StoreError(format!(
                        "ingest locked unexpected account {:#034x}",
                        account_number
                    ))
                })?;
                usage_recorded.checked_add(delta.usage).ok_or_else(|| {
                    IngestError::Refused(StoreError(format!(
                        "usage_recorded overflow for account {:#034x}",
                        account_number
                    )))
                })?;
                // The funding half of the same units. Both terms must be
                // representable or neither may move, or the batch would bill
                // overage it did not fund and leave the equation open.
                overage_recorded.checked_add(delta.overage).ok_or_else(|| {
                    IngestError::Refused(StoreError(format!(
                        "overage_recorded overflow for account {:#034x}",
                        account_number
                    )))
                })?;
                if settlement_loss < delta.loss {
                    return Err(IngestError::Unavailable(StoreError(format!(
                        "settlement_loss underflow for account {:#034x}: settled straggler \
                         usage {} exceeds recorded loss",
                        account_number,
                        delta.loss
                    ))));
                }
            }

            let updated_accounts = sqlx::query(
                "UPDATE tollgate_accounts AS account
                 SET usage_recorded = account.usage_recorded + delta.usage,
                     settlement_loss = account.settlement_loss - delta.loss,
                     overage_recorded = account.overage_recorded + delta.overage
                 FROM UNNEST($1::bytea[], $2::bigint[], $3::bigint[], $4::bigint[])
                      AS delta(account_id, usage, loss, overage)
                 WHERE account.account_id = delta.account_id
                   AND account.settlement_loss >= delta.loss",
            )
            .bind(&account_ids)
            .bind(&account_usage_deltas)
            .bind(&account_loss_deltas)
            .bind(&account_overage_deltas)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            let expected_account_rows = u64::try_from(account_ids.len())
                .map_err(|_| StoreError("ingest account row count exceeds u64 range".into()))?;
            if updated_accounts.rows_affected() != expected_account_rows {
                return Err(IngestError::Unavailable(StoreError(format!(
                    "ingest updated {} of {} locked account rows",
                    updated_accounts.rows_affected(),
                    account_ids.len()
                ))));
            }

            // After the usage updates: a credit is bounded by the usage its
            // lease and account have recorded, this batch's included.
            if failures.iter().any(Option::is_some) {
                let mut credits = ReportedCredits::default();
                for accepted_event in &accepted {
                    let event = &prepared[accepted_event.event_index];
                    let Some(code) = event.event.failure else {
                        continue;
                    };
                    let lease = match event.lease_id.as_deref() {
                        Some(key) => Some(
                            leases
                                .get_mut(key)
                                .ok_or_else(|| StoreError("an accepted lease vanished".into()))?,
                        ),
                        None => None,
                    };
                    let amounts = match &lease {
                        Some(lease) if lease.forfeited => None,
                        Some(lease) => {
                            let account_period =
                                periods.get(&event.account_id).ok_or_else(|| {
                                    StoreError("an accepted account was not locked".into())
                                })?;
                            let used = lease
                                .used
                                .checked_add(lease.used_delta.map_or(0, NonZeroI64::get))
                                .ok_or_else(|| StoreError("lease usage overflow".into()))?;
                            LeaseColumns {
                                used,
                                from_allowance: lease.from_allowance,
                                restored: lease.restored,
                                restored_topup: lease.restored_topup,
                            }
                            .credit(
                                event.event.units,
                                *account_period > lease.period_start_us,
                            )
                            .ok()
                        }
                        None => Some(CreditAmounts {
                            forgiven: event.event.units,
                            ..CreditAmounts::default()
                        }),
                    };
                    let Some(amounts) = amounts else {
                        let forfeited = lease.is_some_and(|lease| lease.forfeited);
                        declined.push((*event.event, code, forfeited));
                        report.failures.declined += 1;
                        continue;
                    };
                    // A leased charge restores its whole amount.
                    if let Some(lease) = lease {
                        lease.restored = lease
                            .restored
                            .checked_add(accepted_event.units)
                            .ok_or_else(|| StoreError("lease credits overflow".into()))?;
                        lease.restored_topup = lease
                            .restored_topup
                            .checked_add(to_i64(amounts.to_topup, "credit amount")?)
                            .ok_or_else(|| StoreError("lease credits overflow".into()))?;
                        lease.credited_now = true;
                    }
                    credits.push(
                        event.request_id.clone(),
                        event.account_id.clone(),
                        accepted_event.units,
                        amounts,
                        &CreditNote::reported_failure(reporter, code),
                    )?;
                    report.failures.record_credit(event.event.units);
                }
                let changed: Vec<(&Vec<u8>, &LeaseRow)> =
                    leases.iter().filter(|(_, row)| row.credited_now).collect();
                if !changed.is_empty() {
                    let ids: Vec<Vec<u8>> = changed.iter().map(|(id, _)| (*id).clone()).collect();
                    let restored: Vec<i64> = changed.iter().map(|(_, row)| row.restored).collect();
                    let topup: Vec<i64> =
                        changed.iter().map(|(_, row)| row.restored_topup).collect();
                    let updated = sqlx::query(
                        "UPDATE tollgate_leases AS lease
                         SET restored = credit.restored, restored_topup = credit.restored_topup
                         FROM UNNEST($1::bytea[], $2::bigint[], $3::bigint[])
                              AS credit(lease_id, restored, restored_topup)
                         WHERE lease.lease_id = credit.lease_id",
                    )
                    .bind(&ids)
                    .bind(&restored)
                    .bind(&topup)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
                    if updated.rows_affected() != ids.len() as u64 {
                        return Err(IngestError::Unavailable(StoreError(
                            "ingest could not credit every locked lease".into(),
                        )));
                    }
                }
                credits.write(&mut tx, now).await?;
            }

            // Legacy/unscoped batches cannot name activity. Their complete
            // attribution result is already known, so avoid an empty database
            // round trip while the ledger transaction still commits normally.
            if keys.iter().all(Option::is_none) {
                report.unattributed = Some(expected_event_rows);
                return Ok(report);
            }

            // Only newly accepted rows supply evidence. Count events before
            // grouping: two events for one key are both attributable, even
            // if neither advances an already-newer maximum. Sort writes to
            // share one activity-lock order across concurrent transactions.
            let attributed: i64 = sqlx::query_scalar(
                "WITH matched AS MATERIALIZED (
                    SELECT k.key_id, b.occurred_at_us
                    FROM UNNEST($1::bytea[], $2::bytea[], $3::bigint[])
                        AS b(key_id, account_id, occurred_at_us)
                    JOIN LATERAL (
                        SELECT key_id FROM tollgate_credential_keys
                        WHERE key_id = b.key_id AND account_id = b.account_id LIMIT 1
                    ) k ON true
                 ), updated AS (
                    INSERT INTO tollgate_credential_activity AS activity (key_id, last_committed_at_us)
                    SELECT key_id, MAX(occurred_at_us) FROM matched GROUP BY key_id ORDER BY key_id
                    ON CONFLICT (key_id) DO UPDATE
                    SET last_committed_at_us = EXCLUDED.last_committed_at_us
                    WHERE activity.last_committed_at_us < EXCLUDED.last_committed_at_us
                    RETURNING key_id
                 ) SELECT COUNT(*) FROM matched"
            ).bind(&keys).bind(&acct).bind(&at).fetch_one(&mut *tx).await
                .map_err(noting_waits(&mut gave_up))?;
            report.unattributed = Some(expected_event_rows.checked_sub(
                u64::try_from(attributed).map_err(|_| StoreError("negative attribution count".into()))?
            ).ok_or_else(|| StoreError("attribution count exceeds accepted events".into()))?);

            Ok(report)
        }
        .await;
        // Monotonic accounting overflow is a permanent batch refusal. Database
        // and stored-corruption errors remain retryable, and rollback must
        // complete before either outcome becomes observable.
        match finish_transaction(tx, result).await {
            Ok(report) => {
                for (event, code, forfeited) in declined {
                    tracing::warn!(
                        account = %event.account_id,
                        request_id = %event.request_id,
                        units = event.units.0,
                        code = code.0,
                        forfeited,
                        "a reported failure was recorded without a credit"
                    );
                }
                Ok((report, held))
            }
            Err(error) => Err(IngestFailure { error, gave_up }),
        }
    }

    /// Record the whole batch, or nothing.
    async fn record_all(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestReport, IngestError> {
        match self
            .record_batch(reporter, events, HeldRows::Wait, now)
            .await
        {
            Ok((report, _)) => Ok(report),
            Err(failure) => Err(self.ingest_error(failure, events).await),
        }
    }

    /// Record the batch, deferring the accounts whose rows stay held.
    async fn record_free(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestOutcome, IngestError> {
        match self
            .record_batch(reporter, events, HeldRows::Wait, now)
            .await
        {
            Ok((report, _)) => return Ok(IngestOutcome::complete(report)),
            Err(failure) if !failure.gave_up => return Err(failure.error),
            Err(_) => {}
        }
        match self
            .record_batch(reporter, events, HeldRows::Skip, now)
            .await
        {
            Ok((report, held)) => {
                if !held.is_empty() {
                    let held_accounts = held.len();
                    let account_ids = held
                        .iter()
                        .map(AccountId::to_string)
                        .collect::<Vec<_>>()
                        .join(", ");
                    tracing::warn!(
                        operation = "ingest",
                        held_accounts,
                        %account_ids,
                        "ingest deferred the events of accounts whose rows another session holds"
                    );
                }
                Ok(IngestOutcome::deferring(report, held))
            }
            Err(failure) => Err(self.ingest_error(failure, events).await),
        }
    }

    /// The error a caller sees for `failure`, naming the held accounts when it
    /// was a wait that ran out.
    async fn ingest_error(&self, failure: IngestFailure, events: &[UsageEvent]) -> IngestError {
        if !failure.gave_up {
            return failure.error;
        }
        let accounts: Vec<Vec<u8>> = events
            .iter()
            .map(|event| id_bytes(event.account_id.0))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        self.gave_up_ingest(failure.error, &accounts).await
    }
}

impl From<StoreError> for IngestFailure {
    fn from(error: StoreError) -> Self {
        IngestFailure {
            error: error.into(),
            gave_up: false,
        }
    }
}

#[async_trait]
impl UsageSink for PostgresStore {
    async fn ingest(
        &self,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestReport, IngestError> {
        self.record_all(&Reporter::unnamed(), events, now).await
    }

    /// Waits first, exactly as [`ingest`](UsageSink::ingest) does, so ordinary
    /// contention defers nothing. A batch whose wait runs out is recorded a
    /// second time without the accounts whose rows are held at that moment.
    async fn ingest_deferring(
        &self,
        events: &[UsageEvent],
        now: Timestamp,
    ) -> Result<IngestOutcome, IngestError> {
        self.record_free(&Reporter::unnamed(), events, now).await
    }

    async fn ingest_from(
        &self,
        reporter: &Reporter,
        events: &[UsageEvent],
        defer_held: bool,
        now: Timestamp,
    ) -> Result<IngestOutcome, IngestError> {
        if defer_held {
            self.record_free(reporter, events, now).await
        } else {
            self.record_all(reporter, events, now)
                .await
                .map(IngestOutcome::complete)
        }
    }
}

/// Decode a stored status column into the enum, refusing anything the
/// vocabulary does not contain.
///
/// Never defaults to `Active`. A value the `CHECK` constraint should have made
/// impossible means the row was written outside this code, and admitting it as
/// "active" would turn corruption into service (the rule INVARIANTS.md GL-11
/// applies to the ledger's numbers, applied to its status).
fn decode_status(stored: String) -> Result<AccountStatus, StoreError> {
    match stored.as_str() {
        s if s == AccountStatus::Active.as_str() => Ok(AccountStatus::Active),
        s if s == AccountStatus::Suspended.as_str() => Ok(AccountStatus::Suspended),
        s if s == AccountStatus::Closed.as_str() => Ok(AccountStatus::Closed),
        other => Err(StoreError(format!("unrecognized account status {other:?}"))),
    }
}

/// The ledger's execution-capacity class, or a refusal for a spelling the
/// vocabulary does not contain (GL-99).
///
/// Never defaults to `Assured`, for the reason [`decode_status`] never defaults
/// to `Active`. A value the `CHECK` constraint should have made impossible
/// means the row was written outside this code, and admitting it as `Assured`
/// would turn corruption into unconditional capacity — the permissive answer,
/// arrived at by accident.
fn decode_capacity_class(stored: String) -> Result<CapacityClass, StoreError> {
    match stored.as_str() {
        s if s == CapacityClass::Assured.as_str() => Ok(CapacityClass::Assured),
        s if s == CapacityClass::BestEffort.as_str() => Ok(CapacityClass::BestEffort),
        other => Err(StoreError(format!("unrecognized capacity class {other:?}"))),
    }
}

/// The authority that created an account or set its status (#39), or a
/// refusal for a spelling the vocabulary does not contain.
///
/// Never defaults to `Provisioner`, and never to `Operator` either: an unknown
/// value is a row written outside this code, and reading it as either would
/// decide who may administer the account by accident.
fn decode_authority(stored: String) -> Result<AdminAuthority, StoreError> {
    match stored.as_str() {
        s if s == AdminAuthority::Operator.as_str() => Ok(AdminAuthority::Operator),
        s if s == AdminAuthority::Provisioner.as_str() => Ok(AdminAuthority::Provisioner),
        other => Err(StoreError(format!(
            "unrecognized admin authority {other:?}"
        ))),
    }
}

/// Who a stored credit was issued by, refusing a spelling outside the
/// vocabulary.
fn decode_credit_authority(stored: String) -> Result<CreditAuthority, StoreError> {
    match stored.as_str() {
        s if s == CreditAuthority::Operator.as_str() => Ok(CreditAuthority::Operator),
        s if s == CreditAuthority::Instance.as_str() => Ok(CreditAuthority::Instance),
        other => Err(StoreError(format!(
            "unrecognized credit authority {other:?}"
        ))),
    }
}

/// Rebuild an account's schedule from its three stored columns.
///
/// `None` is "no schedule", and it is only reachable when all three are NULL:
/// the row's all-or-nothing CHECK makes half a schedule unstorable, so a
/// half-populated row read here is corruption to report rather than a shape to
/// interpret. Unknown names are refused for the same reason `decode_status`
/// refuses them — a period this binary cannot evaluate must not be presented
/// as if it were monthly.
fn decode_schedule(
    allowance: Option<i64>,
    period: Option<String>,
    rollover: Option<String>,
) -> Result<Option<BudgetSchedule>, StoreError> {
    let populated = [allowance.is_some(), period.is_some(), rollover.is_some()];
    let (Some(allowance), Some(period), Some(rollover)) = (allowance, period, rollover) else {
        if populated.iter().any(|present| *present) {
            return Err(StoreError(
                "stored budget schedule is partially populated".into(),
            ));
        }
        return Ok(None);
    };
    let period = match period.as_str() {
        s if s == Period::UtcCalendarMonth.as_str() => Period::UtcCalendarMonth,
        s if s == Period::BillingCycle.as_str() => Period::BillingCycle,
        other => return Err(StoreError(format!("unrecognized budget period {other:?}"))),
    };
    let rollover = match rollover.as_str() {
        s if s == Rollover::None.as_str() => Rollover::None,
        other => {
            return Err(StoreError(format!(
                "unrecognized budget rollover {other:?}"
            )));
        }
    };
    Ok(Some(BudgetSchedule {
        allowance: to_units(allowance, "budget allowance")?,
        period,
        rollover,
    }))
}

/// A recorded charge beside its credit. The event's columns are aliased where
/// the credit's share a name; the credit's are all `NULL` when there is none.
const CHARGE_SQL: &str = "SELECT e.account_id AS event_account, e.units AS event_units,
            e.lease_id, e.occurred_at_us, e.policy_revision, e.key_id, e.failure_code,
            c.account_id, c.units, c.to_topup, c.to_allowance, c.expired, c.forgiven,
            c.authority, c.actor, c.reason, c.credited_at_floor_us, c.credited_at_submicro_ns
     FROM tollgate_usage_events e
     LEFT JOIN tollgate_usage_credits c USING (request_id)
     WHERE e.request_id = $1";

/// Decode the credit columns of a [`CHARGE_SQL`] row, or of the credit table.
fn decode_credit(
    request_id: RequestId,
    row: &sqlx::postgres::PgRow,
) -> Result<UsageCredit, StoreError> {
    let units = |column: &'static str| to_units(row.get::<i64, _>(column), column);
    Ok(UsageCredit {
        request_id,
        account_id: AccountId(stored_id(
            &row.get::<Vec<u8>, _>("account_id"),
            "stored credit account",
        )?),
        units: units("units")?,
        amounts: CreditAmounts {
            to_topup: units("to_topup")?,
            to_allowance: units("to_allowance")?,
            expired: units("expired")?,
            forgiven: units("forgiven")?,
        },
        authority: decode_credit_authority(row.get("authority"))?,
        actor: row.get("actor"),
        reason: row.get("reason"),
        credited_at: StoredInstant {
            micros: row.get("credited_at_floor_us"),
            submicro_nanos: row.get("credited_at_submicro_ns"),
        }
        .timestamp()?,
    })
}

/// The lease counters a credit of a leased charge splits against, in storage
/// form.
struct LeaseColumns {
    used: i64,
    from_allowance: i64,
    restored: i64,
    restored_topup: i64,
}

impl LeaseColumns {
    /// Where `units` of this lease's charges go: [`LeaseCredits::split`], then
    /// the boundary rule settlement applies. `lapsed` is whether the account's
    /// period has moved past the one that funded the lease.
    fn credit(&self, units: CostUnits, lapsed: bool) -> Result<CreditAmounts, StoreError> {
        let split = LeaseCredits {
            used: to_units(self.used, "lease used")?,
            from_allowance: to_units(self.from_allowance, "lease from_allowance")?,
            restored: to_units(self.restored, "lease restored")?,
            restored_topup: to_units(self.restored_topup, "lease restored_topup")?,
        }
        .split(units)?;
        let mut amounts = CreditAmounts {
            to_topup: split.topup,
            ..CreditAmounts::default()
        };
        if lapsed {
            amounts.expired = split.allowance;
        } else {
            amounts.to_allowance = split.allowance;
        }
        Ok(amounts)
    }
}

/// The credits one ingest batch applies, gathered into the columns of two
/// set-wise statements so a batch of failures costs no more round trips than
/// one.
#[derive(Default)]
struct ReportedCredits {
    request_ids: Vec<Vec<u8>>,
    account_ids: Vec<Vec<u8>>,
    units: Vec<i64>,
    to_topup: Vec<i64>,
    to_allowance: Vec<i64>,
    expired: Vec<i64>,
    forgiven: Vec<i64>,
    actors: Vec<String>,
    reasons: Vec<String>,
}

impl ReportedCredits {
    fn push(
        &mut self,
        request_id: Vec<u8>,
        account_id: Vec<u8>,
        units: i64,
        amounts: CreditAmounts,
        note: &CreditNote,
    ) -> Result<(), StoreError> {
        let amount = |units: CostUnits| to_i64(units, "credit amount");
        self.to_topup.push(amount(amounts.to_topup)?);
        self.to_allowance.push(amount(amounts.to_allowance)?);
        self.expired.push(amount(amounts.expired)?);
        self.forgiven.push(amount(amounts.forgiven)?);
        self.request_ids.push(request_id);
        self.account_ids.push(account_id);
        self.units.push(units);
        self.actors.push(note.actor().to_owned());
        self.reasons.push(note.reason().to_owned());
        Ok(())
    }

    /// Insert the audit records and move each account by their sums. The
    /// caller holds every account row.
    async fn write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        now: Timestamp,
    ) -> Result<(), StoreError> {
        if self.request_ids.is_empty() {
            return Ok(());
        }
        let at = StoredInstant::from(now);
        sqlx::query(
            "INSERT INTO tollgate_usage_credits
             (request_id, account_id, units, to_topup, to_allowance, expired, forgiven,
              authority, actor, reason, credited_at_floor_us, credited_at_submicro_ns)
             SELECT request_id, account_id, units, to_topup, to_allowance, expired, forgiven,
                    $8, actor, reason, $11, $12
             FROM UNNEST($1::bytea[], $2::bytea[], $3::bigint[], $4::bigint[], $5::bigint[],
                         $6::bigint[], $7::bigint[], $9::text[], $10::text[])
                  AS credit(request_id, account_id, units, to_topup, to_allowance, expired,
                            forgiven, actor, reason)",
        )
        .bind(&self.request_ids)
        .bind(&self.account_ids)
        .bind(&self.units)
        .bind(&self.to_topup)
        .bind(&self.to_allowance)
        .bind(&self.expired)
        .bind(&self.forgiven)
        .bind(CreditAuthority::Instance.as_str())
        .bind(&self.actors)
        .bind(&self.reasons)
        .bind(at.micros)
        .bind(at.submicro_nanos)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        // The restored units are a leased charge's whole amount, and zero for
        // overage, which is forgiven instead. Summed in `numeric` and stored
        // back into columns that refuse what they cannot hold.
        sqlx::query(
            "UPDATE tollgate_accounts AS account SET
                 balance = account.balance + total.to_topup + total.to_allowance,
                 allowance_balance = account.allowance_balance + total.to_allowance,
                 expired = account.expired + total.expired,
                 restored = account.restored + total.restored,
                 overage_forgiven = account.overage_forgiven + total.forgiven
             FROM (
                 SELECT account_id,
                        SUM(to_topup)::bigint AS to_topup,
                        SUM(to_allowance)::bigint AS to_allowance,
                        SUM(expired)::bigint AS expired,
                        SUM(units - forgiven)::bigint AS restored,
                        SUM(forgiven)::bigint AS forgiven
                 FROM UNNEST($1::bytea[], $2::bigint[], $3::bigint[], $4::bigint[],
                             $5::bigint[], $6::bigint[])
                      AS credit(account_id, units, to_topup, to_allowance, expired, forgiven)
                 GROUP BY account_id
             ) AS total
             WHERE account.account_id = total.account_id",
        )
        .bind(&self.account_ids)
        .bind(&self.units)
        .bind(&self.to_topup)
        .bind(&self.to_allowance)
        .bind(&self.expired)
        .bind(&self.forgiven)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        Ok(())
    }
}

/// One lease restoration's columns, decoded.
fn decode_restoration(
    lease_id: LeaseId,
    row: &sqlx::postgres::PgRow,
) -> Result<LeaseRestoration, StoreError> {
    let units = |column: &'static str| to_units(row.get::<i64, _>(column), column);
    Ok(LeaseRestoration {
        lease_id,
        account_id: AccountId(stored_id(
            &row.get::<Vec<u8>, _>("account_id"),
            "stored restoration account",
        )?),
        units: units("units")?,
        amounts: RestoredAmounts {
            to_topup: units("to_topup")?,
            to_allowance: units("to_allowance")?,
            expired: units("expired")?,
        },
        actor: row.get("actor"),
        reason: row.get("reason"),
        restored_at: StoredInstant {
            micros: row.get("restored_at_floor_us"),
            submicro_nanos: row.get("restored_at_submicro_ns"),
        }
        .timestamp()?,
    })
}

/// A forfeited lease the restore selected, with the counters its remainder and
/// its split come from.
struct ForfeitedLease {
    lease_id: LeaseId,
    lease_bytes: Vec<u8>,
    granted: i64,
    remainder: i64,
    from_allowance: i64,
    period_start_us: i64,
}

impl ForfeitedLease {
    fn decode(row: &sqlx::postgres::PgRow) -> Result<Self, StoreError> {
        let lease_bytes: Vec<u8> = row.get("lease_id");
        let (granted, used, credited): (i64, i64, i64) =
            (row.get("granted"), row.get("used"), row.get("credited"));
        let remainder = granted
            .checked_sub(used)
            .and_then(|rest| rest.checked_sub(credited))
            .filter(|rest| *rest >= 0)
            .ok_or_else(|| {
                StoreError(format!(
                    "lease accounting exceeds grant: granted {granted}, used {used}, \
                     credited {credited}"
                ))
            })?;
        Ok(ForfeitedLease {
            lease_id: LeaseId(stored_id(&lease_bytes, "lease identifier")?),
            lease_bytes,
            granted,
            remainder,
            from_allowance: row.get("from_allowance"),
            period_start_us: row.get("period_start_us"),
        })
    }
}

const FORFEITED_COLUMNS: &str =
    "lease_id, account_id, granted, used, credited, state, from_allowance, period_start_us";

/// Restore forfeited units inside a caller-owned transaction (#141).
///
/// Locks the leases and then the account, the order release and ingest take.
/// The account lock serializes restores of one account, and the lease's primary
/// key in the restoration table is the backstop for at most one per lease.
async fn restore_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    scope: ForfeitScope,
    note: &CreditNote,
    limit: NonZeroUsize,
    now: Timestamp,
    wait: Duration,
) -> Result<AdminReceipt<RestoreOutcome>, RestoreError> {
    let known = sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1")
        .bind(id_bytes(account.0))
        .fetch_optional(&mut **tx)
        .await
        .map_err(storage)?;
    if known.is_none() {
        return Err(RestoreError::UnknownAccount);
    }
    let mut more = false;
    let rows = match scope {
        ForfeitScope::Lease(lease_id) => {
            let sql = format!(
                "SELECT {FORFEITED_COLUMNS} FROM tollgate_leases WHERE lease_id = $1 FOR UPDATE"
            );
            let row = lock_row(
                tx,
                sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id_bytes(lease_id.0)),
                wait,
            )
            .await
            .map_err(storage)?
            .ok_or(RestoreError::UnknownLease)?;
            if row.get::<Vec<u8>, _>("account_id") != id_bytes(account.0) {
                return Err(RestoreError::OtherAccount);
            }
            vec![row]
        }
        ForfeitScope::ExpiredBefore(cutoff) => {
            let at = StoredInstant::from(cutoff);
            let fetch = i64::try_from(limit.get())
                .ok()
                .and_then(|limit| limit.checked_add(1))
                .ok_or_else(|| StoreError("restore limit exceeds i64 range".into()))?;
            let sql = format!(
                "SELECT {FORFEITED_COLUMNS} FROM tollgate_leases AS lease
                 WHERE account_id = $1 AND state = $2
                   AND (expires_at_floor_us, expires_at_submicro_ns) < ($3, $4)
                   AND granted > used + credited
                   AND NOT EXISTS (SELECT 1 FROM tollgate_lease_restorations AS done
                                   WHERE done.lease_id = lease.lease_id)
                 ORDER BY expires_at_floor_us, expires_at_submicro_ns, lease_id
                 LIMIT $5 FOR UPDATE OF lease"
            );
            let mut rows = lock_rows_bounded(
                tx,
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(id_bytes(account.0))
                    .bind(STATE_EXPIRED)
                    .bind(at.micros)
                    .bind(at.submicro_nanos)
                    .bind(fetch),
                wait,
            )
            .await
            .map_err(storage)?;
            more = rows.len() > limit.get();
            rows.truncate(limit.get());
            rows
        }
    };
    let ledger = lock_row(
        tx,
        sqlx::query(
            "SELECT settlement_loss, period_start_us FROM tollgate_accounts
             WHERE account_id = $1 FOR UPDATE",
        )
        .bind(id_bytes(account.0)),
        wait,
    )
    .await
    .map_err(storage)?
    .ok_or_else(|| StoreError("a known account has no row to lock".into()))?;
    let loss = |row: &sqlx::postgres::PgRow| -> Result<CostUnits, StoreError> {
        to_units(row.get("settlement_loss"), "settlement_loss")
    };
    let before = AdminState::Forfeit {
        settlement_loss: loss(&ledger)?,
    };
    let account_period: i64 = ledger.get("period_start_us");

    let mut plans: Vec<(ForfeitedLease, CostUnits, RestoredAmounts)> = Vec::new();
    let mut total: i64 = 0;
    for row in &rows {
        let lease = ForfeitedLease::decode(row)?;
        if let ForfeitScope::Lease(lease_id) = scope {
            let earlier = sqlx::query(
                "SELECT account_id, units, to_topup, to_allowance, expired, actor, reason,
                        restored_at_floor_us, restored_at_submicro_ns
                 FROM tollgate_lease_restorations WHERE lease_id = $1",
            )
            .bind(id_bytes(lease_id.0))
            .fetch_optional(&mut **tx)
            .await
            .map_err(storage)?;
            if let Some(earlier) = earlier {
                let outcome = RestoreOutcome {
                    leases: vec![RestoredLease {
                        restoration: decode_restoration(lease_id, &earlier)?,
                        applied: false,
                    }],
                    more: false,
                };
                return Ok(AdminReceipt::new(outcome, before, before));
            }
            if row.get::<i16, _>("state") != STATE_EXPIRED {
                return Err(RestoreError::NotReclaimed);
            }
            if lease.remainder == 0 {
                return Err(RestoreError::NothingForfeited);
            }
        }
        let units = to_units(lease.remainder, "forfeited remainder")?;
        let from_topup = lease
            .granted
            .checked_sub(lease.from_allowance)
            .filter(|from_topup| *from_topup >= 0)
            .ok_or_else(|| {
                StoreError(format!(
                    "lease allowance funding {} exceeds its grant {}",
                    lease.from_allowance, lease.granted
                ))
            })?;
        let amounts = RestoredAmounts::split(
            to_units(from_topup, "lease top-up funding")?,
            units,
            account_period > lease.period_start_us,
        );
        total = total
            .checked_add(lease.remainder)
            .ok_or_else(|| StoreError("restored units overflow".into()))?;
        plans.push((lease, units, amounts));
    }

    let shown = |restored: &[LeaseRestoration]| RestoreOutcome {
        leases: restored
            .iter()
            .cloned()
            .map(|restoration| RestoredLease {
                restoration,
                applied: true,
            })
            .collect(),
        more,
    };
    if plans.is_empty() {
        return Ok(AdminReceipt::new(shown(&[]), before, before));
    }
    if to_i64(loss(&ledger)?, "settlement_loss")? < total {
        return Err(RestoreError::Storage(StoreError(format!(
            "settlement loss of account {account} is short of its forfeited leases"
        ))));
    }

    let mut restorations = Vec::with_capacity(plans.len());
    let (mut ids, mut units, mut topups, mut allowances, mut expireds) =
        (vec![], vec![], vec![], vec![], vec![]);
    for (lease, forfeited, amounts) in &plans {
        ids.push(lease.lease_bytes.clone());
        units.push(to_i64(*forfeited, "restored units")?);
        topups.push(to_i64(amounts.to_topup, "restored units")?);
        allowances.push(to_i64(amounts.to_allowance, "restored units")?);
        expireds.push(to_i64(amounts.expired, "restored units")?);
        restorations.push(LeaseRestoration {
            lease_id: lease.lease_id,
            account_id: account,
            units: *forfeited,
            amounts: *amounts,
            actor: note.actor().to_owned(),
            reason: note.reason().to_owned(),
            restored_at: now,
        });
    }
    let (topup, allowance, expired) = (
        topups.iter().sum::<i64>(),
        allowances.iter().sum::<i64>(),
        expireds.iter().sum::<i64>(),
    );
    let at = StoredInstant::from(now);
    let accounted = sqlx::query(
        "UPDATE tollgate_leases AS lease SET credited = lease.credited + restored.units
         FROM UNNEST($1::bytea[], $2::bigint[]) AS restored(lease_id, units)
         WHERE lease.lease_id = restored.lease_id",
    )
    .bind(&ids)
    .bind(&units)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    if accounted.rows_affected() != ids.len() as u64 {
        return Err(RestoreError::Storage(StoreError(
            "restore could not account for every locked lease".into(),
        )));
    }
    sqlx::query(
        "INSERT INTO tollgate_lease_restorations
         (lease_id, account_id, units, to_topup, to_allowance, expired, actor, reason,
          restored_at_floor_us, restored_at_submicro_ns)
         SELECT lease_id, $6, units, to_topup, to_allowance, expired, $7, $8, $9, $10
         FROM UNNEST($1::bytea[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[])
              AS restored(lease_id, units, to_topup, to_allowance, expired)",
    )
    .bind(&ids)
    .bind(&units)
    .bind(&topups)
    .bind(&allowances)
    .bind(&expireds)
    .bind(id_bytes(account.0))
    .bind(note.actor())
    .bind(note.reason())
    .bind(at.micros)
    .bind(at.submicro_nanos)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    let updated = sqlx::query(
        "UPDATE tollgate_accounts SET
             balance = balance + $2 + $3,
             allowance_balance = allowance_balance + $3,
             expired = expired + $4,
             settlement_loss = settlement_loss - $5
         WHERE account_id = $1
         RETURNING settlement_loss",
    )
    .bind(id_bytes(account.0))
    .bind(topup)
    .bind(allowance)
    .bind(expired)
    .bind(total)
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    let after = AdminState::Forfeit {
        settlement_loss: loss(&updated)?,
    };
    Ok(AdminReceipt::new(shown(&restorations), before, after))
}

/// One compensating credit, inside a caller-owned transaction (#98).
///
/// Locks the lease row and then the account row, the order `release` and
/// `ingest` take. The account lock is what serializes credits of one account's
/// events, so the check for an existing credit made under it sees any that
/// committed first; the table's primary key is the backstop.
async fn credit_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    request_id: RequestId,
    note: &CreditNote,
    now: Timestamp,
    wait: Duration,
) -> Result<AdminReceipt<CreditOutcome>, CreditError> {
    let known = sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1")
        .bind(id_bytes(account.0))
        .fetch_optional(&mut **tx)
        .await
        .map_err(storage)?;
    if known.is_none() {
        return Err(CreditError::UnknownAccount);
    }
    // Usage events are immutable and never deleted, so no lock is needed.
    let event = sqlx::query(
        "SELECT account_id, units, lease_id FROM tollgate_usage_events WHERE request_id = $1",
    )
    .bind(id_bytes(request_id.0))
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?
    .ok_or(CreditError::NotRecorded)?;
    let charged = stored_id(
        &event.get::<Vec<u8>, _>("account_id"),
        "stored usage account",
    )?;
    if AccountId(charged) != account {
        return Err(CreditError::OtherAccount);
    }
    let units = to_units(event.get("units"), "usage units")?;
    let lease_id: Option<Vec<u8>> = event.get("lease_id");
    let lease = match &lease_id {
        Some(lease_id) => Some(
            lock_row(
                tx,
                sqlx::query(
                    "SELECT used, from_allowance, restored, restored_topup, period_start_us
                     FROM tollgate_leases WHERE lease_id = $1 FOR UPDATE",
                )
                .bind(lease_id),
                wait,
            )
            .await
            .map_err(storage)?
            .ok_or_else(|| StoreError("a recorded charge names a missing lease".into()))?,
        ),
        None => None,
    };
    let ledger = lock_row(
        tx,
        sqlx::query(
            "SELECT period_start_us, restored, overage_forgiven
             FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE",
        )
        .bind(id_bytes(account.0)),
        wait,
    )
    .await
    .map_err(storage)?
    // Accounts are never deleted, and this one was found above.
    .ok_or_else(|| StoreError("a known account has no row to lock".into()))?;
    let state = |row: &sqlx::postgres::PgRow| -> Result<AdminState, StoreError> {
        Ok(AdminState::Credits {
            restored: to_units(row.get("restored"), "restored")?,
            overage_forgiven: to_units(row.get("overage_forgiven"), "overage_forgiven")?,
        })
    };
    let before = state(&ledger)?;
    let earlier = sqlx::query(
        "SELECT account_id, units, to_topup, to_allowance, expired, forgiven, authority,
                actor, reason, credited_at_floor_us, credited_at_submicro_ns
         FROM tollgate_usage_credits WHERE request_id = $1",
    )
    .bind(id_bytes(request_id.0))
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?;
    if let Some(row) = earlier {
        let outcome = CreditOutcome {
            credit: decode_credit(request_id, &row)?,
            applied: false,
        };
        return Ok(AdminReceipt::new(outcome, before, before));
    }

    let mut amounts = CreditAmounts::default();
    match &lease {
        None => amounts.forgiven = units,
        Some(row) => {
            // Against the account row this transaction holds.
            amounts = LeaseColumns {
                used: row.get("used"),
                from_allowance: row.get("from_allowance"),
                restored: row.get("restored"),
                restored_topup: row.get("restored_topup"),
            }
            .credit(
                units,
                ledger.get::<i64, _>("period_start_us") > row.get::<i64, _>("period_start_us"),
            )?;
        }
    }
    let amount = |units: CostUnits| to_i64(units, "credit amount");
    let to_topup = amount(amounts.to_topup)?;
    let to_allowance = amount(amounts.to_allowance)?;
    let expired = amount(amounts.expired)?;
    let forgiven = amount(amounts.forgiven)?;
    let units_i = amount(units)?;
    let at = StoredInstant::from(now);
    sqlx::query(
        "INSERT INTO tollgate_usage_credits
         (request_id, account_id, units, to_topup, to_allowance, expired, forgiven,
          authority, actor, reason, credited_at_floor_us, credited_at_submicro_ns)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
    )
    .bind(id_bytes(request_id.0))
    .bind(id_bytes(account.0))
    .bind(units_i)
    .bind(to_topup)
    .bind(to_allowance)
    .bind(expired)
    .bind(forgiven)
    .bind(note.authority().as_str())
    .bind(note.actor())
    .bind(note.reason())
    .bind(at.micros)
    .bind(at.submicro_nanos)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    // The restored units are the leased charge's whole amount, and zero for
    // overage, which is forgiven instead.
    let restored = units_i - forgiven;
    if let Some(lease_id) = &lease_id {
        sqlx::query(
            "UPDATE tollgate_leases
             SET restored = restored + $2, restored_topup = restored_topup + $3
             WHERE lease_id = $1",
        )
        .bind(lease_id)
        .bind(restored)
        .bind(to_topup)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    }
    let updated = sqlx::query(
        "UPDATE tollgate_accounts SET
             balance = balance + $2 + $3,
             allowance_balance = allowance_balance + $3,
             expired = expired + $4,
             restored = restored + $5,
             overage_forgiven = overage_forgiven + $6
         WHERE account_id = $1
         RETURNING restored, overage_forgiven",
    )
    .bind(id_bytes(account.0))
    .bind(to_topup)
    .bind(to_allowance)
    .bind(expired)
    .bind(restored)
    .bind(forgiven)
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    let outcome = CreditOutcome {
        credit: UsageCredit {
            request_id,
            account_id: account,
            units,
            amounts,
            authority: note.authority(),
            actor: note.actor().to_owned(),
            reason: note.reason().to_owned(),
            credited_at: now,
        },
        applied: true,
    };
    Ok(AdminReceipt::new(outcome, before, state(&updated)?))
}

/// The ledger row [`budget_view`] decodes, for allocator evidence read inside
/// the grant's own transaction.
const BUDGET_VIEW_SQL: &str = "SELECT account_id, deposited, overage_recorded, usage_recorded,
            settlement_loss, expired, budget_allowance, budget_period,
            budget_rollover, period_start_us, restored, billing_period_end_us
     FROM tollgate_accounts WHERE account_id = $1";

/// A principal's stored snapshot joined to its account's ledger row, the
/// latter under [`BUDGET_VIEW_SQL`]'s column names and all `NULL` when the
/// ledger does not hold the account.
const SNAPSHOT_READ_SQL: &str =
    "SELECT a.account_id, a.deposited, a.overage_recorded, a.usage_recorded,
            a.settlement_loss, a.expired, a.budget_allowance, a.budget_period,
            a.budget_rollover, a.period_start_us, a.restored, a.billing_period_end_us,
            s.generation, s.snapshot, s.deleted
     FROM tollgate_snapshots s
     LEFT JOIN tollgate_accounts a ON a.account_id = s.account_id
     WHERE s.principal = $1";

/// Debit a grant and return the committed-to-be row [`budget_view`] decodes,
/// under the same column names as [`BUDGET_VIEW_SQL`].
const GRANT_DEBIT_SQL: &str = "UPDATE tollgate_accounts
     SET balance = balance - $2,
         allowance_balance = allowance_balance - $3,
         next_fence = next_fence + 1
     WHERE account_id = $1
     RETURNING account_id, deposited, overage_recorded, usage_recorded,
               settlement_loss, expired, budget_allowance, budget_period,
               budget_rollover, period_start_us, restored, billing_period_end_us";

/// What the account could still spend, for a snapshot's budget view (GL-97).
///
/// Balance *plus* the unspent remainder of every active lease, because units
/// out on lease are still the account's. Derived from the account row alone:
/// the conservation equation makes `balance + active grants` equal to what the
/// account was funded with minus what it consumed, so no join over
/// `tollgate_leases` is needed at every publication to answer the same
/// number.
///
/// Reads columns by name, so every query that feeds it names the same ones.
/// Corruption is reported rather than saturated: unlike
/// `MemoryStore`, this backend does not exclusively own the ledger it reads,
/// so an underflow here is the same class of event as a negative unit column
/// (INVARIANTS.md GL-11) — see the note in `PostgresStore::conservation`.
fn budget_view(row: &sqlx::postgres::PgRow) -> Result<BudgetView, StoreError> {
    let units = |column: &'static str| to_units(row.get::<i64, _>(column), column);
    let deposited = units("deposited")?;
    let overage = units("overage_recorded")?;
    let restored = units("restored")?;
    let usage = units("usage_recorded")?;
    let loss = units("settlement_loss")?;
    let expired = units("expired")?;
    let schedule = decode_schedule(
        row.get("budget_allowance"),
        row.get("budget_period"),
        row.get("budget_rollover"),
    )?;
    let period_start = micros_ts(row.get::<i64, _>("period_start_us"), "period_start_us")?;

    let funded = deposited
        .checked_add(overage)
        .and_then(|funded| funded.checked_add(restored))
        .ok_or_else(|| StoreError("account funding total overflows".into()))?;
    let consumed = usage
        .checked_add(loss)
        .and_then(|spent| spent.checked_add(expired))
        .ok_or_else(|| StoreError("account consumption total overflows".into()))?;
    Ok(BudgetView {
        consumed: Some(consumed),
        balance: funded.checked_sub(consumed).ok_or_else(|| {
            StoreError(format!(
                "consumption {} exceeds funding {}",
                consumed.get(),
                funded.get()
            ))
        })?,
        // The period the account is *in*, which is what it can spend against.
        // An account whose schedule was set but whose first rollover has not
        // run yet is still in its previous period, and says so, until the next
        // sweep tick moves it. A billing cycle's end is stored (#186).
        period_end: match schedule {
            Some(schedule) if schedule.period == Period::BillingCycle => row
                .get::<Option<i64>, _>("billing_period_end_us")
                .map(|micros| micros_ts(micros, "billing_period_end_us"))
                .transpose()?,
            Some(schedule) => schedule.period.end_after(period_start),
            None => None,
        },
    })
}

/// Decode one stored snapshot row into the publication proof.
///
/// Shared by `SnapshotSource::snapshot` and the status republish so the latter
/// reads back what it wrote through exactly the reader's path -- a row this
/// refuses is one the request path would refuse too, and finding that out at
/// write time is the point.
///
/// Since GL-54 that is literally true of the generation as well: both callers
/// resolve it from the row's `generation` column, so a live read and a republish
/// agree. Before, the JSON carried a second copy that only the live path
/// consulted.
fn decode_publishable(
    principal: Principal,
    generation: Generation,
    value: serde_json::Value,
) -> Result<PublishableSnapshot, StoreError> {
    let snapshot: StoredSnapshot =
        serde_json::from_value(value).map_err(|e| StoreError(format!("snapshot decode: {e}")))?;
    // Carried across the rebuild rather than through the builder: the builder
    // has no setter for a budget on purpose, so that a publisher cannot supply
    // one. Re-attaching what this store itself wrote is the store writing it
    // again, which is the same rule and not an exception to it.
    let budget = snapshot.budget;
    let limits_revision = snapshot.limits_revision;
    let mut snapshot = snapshot.into_snapshot(generation);
    snapshot.limits_revision = limits_revision;
    // Read as stored: a snapshot published before the rate ceiling keeps
    // serving at the rate it was always enforced at, and is reported (#197).
    let publishable =
        PublishableSnapshot::try_from_stored(Arc::new(snapshot)).map_err(|error| {
            StoreError(format!(
                "invalid stored snapshot for principal {:#034x}: {error}",
                principal.0
            ))
        })?;
    if let Err(error) = publishable.limits.account_rate_policy().check_enforceable() {
        tracing::warn!(
            principal = format_args!("{:#034x}", principal.0),
            generation = publishable.generation.0,
            %error,
            "stored snapshot's rate is enforced at the ceiling; republish it within the ceiling"
        );
    }
    Ok(match budget {
        Some(budget) => publishable.with_budget(Some(budget)),
        None => publishable,
    })
}

/// Read a stored generation column.
///
/// Takes the raw `i64` and converts here, so every caller shares one refusal.
/// It stays an error rather than an unreadable answer: such an answer is
/// ordered by this number, and a corrupt one gives no order.
///
/// A negative value is corruption to surface, never to clamp (INVARIANTS GL-11).
/// Migration 0007's CHECK is what keeps it from being written in the first
/// place; this is the read-side backstop.
fn generation_from(column: i64) -> Result<Generation, StoreError> {
    u64::try_from(column)
        .map(Generation)
        .map_err(|_| StoreError("stored snapshot generation is negative".into()))
}

#[async_trait]
impl SnapshotSource for PostgresStore {
    async fn snapshot(&self, principal: Principal) -> Result<SnapshotResolution, StoreError> {
        // One statement, so one round trip and one MVCC snapshot: the stored
        // authorization together with the ledger as it is now (GL-77). The
        // view stamped at publication is stale after any spend, and spend
        // publishes nothing. The ledger columns are `BUDGET_VIEW_SQL`'s.
        let row = sqlx::query(SNAPSHOT_READ_SQL)
            .bind(id_bytes(principal.0))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        let Some(row) = row else {
            return Ok(SnapshotResolution::Unknown);
        };
        // Both branches resolve the generation from the same column (GL-54).
        let generation = row.get::<i64, _>("generation");
        let generation = generation_from(generation)?;
        if row.get::<bool, _>("deleted") {
            return Ok(SnapshotResolution::Revoked { generation });
        }
        let snapshot = match decode_publishable(principal, generation, row.get("snapshot")) {
            Ok(snapshot) => snapshot,
            // The row is there and live, so this is an answer rather than a
            // failure to answer: an error would leave instances serving
            // whatever they held before the row stopped decoding (GH-102).
            Err(error) => {
                tracing::error!(
                    %principal,
                    generation = generation.0,
                    %error,
                    "stored snapshot does not decode; instances withdraw the principal"
                );
                return Ok(SnapshotResolution::Unreadable { generation });
            }
        };
        let view = match row.get::<Option<Vec<u8>>, _>("account_id") {
            None => None,
            // An unreadable ledger row costs the observation, never the
            // authorization: failing the read would let a reporting value
            // decide admission once the held snapshot expired.
            Some(_) => budget_view(&row)
                .inspect_err(|error| {
                    tracing::error!(
                        %principal,
                        %error,
                        "ledger row unreadable; snapshot served without a budget view"
                    );
                })
                .ok(),
        };
        Ok(SnapshotResolution::Present(if snapshot.budget == view {
            snapshot
        } else {
            snapshot.with_budget(view)
        }))
    }

    fn subscribe(&self) -> broadcast::Receiver<SnapshotPush> {
        self.push.subscribe()
    }

    /// Tombstones included, for the reason `MemoryStore::principals` gives:
    /// forgetting a revoked principal is how one gets resurrected.
    ///
    /// A primary-key scan, so no new index — the table holds one row per
    /// principal, not per request, and `ORDER BY` makes the result stable so
    /// a caller diffing two enumerations sees real changes rather than
    /// storage order.
    async fn principals(&self) -> Result<Option<Vec<Principal>>, StoreError> {
        let rows = sqlx::query("SELECT principal FROM tollgate_snapshots ORDER BY principal")
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        let mut principals = Vec::with_capacity(rows.len());
        let mut unnameable = 0_usize;
        for row in &rows {
            // A row of another width names no principal anyone can ask for, so
            // leaving it out withdraws nothing; failing here would stop
            // discovery of every other principal.
            match stored_id(&row.get::<Vec<u8>, _>(0), "snapshot principal") {
                Ok(principal) => principals.push(Principal(principal)),
                Err(_) => unnameable += 1,
            }
        }
        if unnameable > 0 {
            tracing::error!(
                rows = unnameable,
                "stored snapshot principals are not 16 bytes; they are left out of the enumeration"
            );
        }
        Ok(Some(principals))
    }
}

#[async_trait]
impl StoreHealth for PostgresStore {
    async fn ping(&self) -> Result<(), StoreError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(storage)?;
        Ok(())
    }
}

fn decode_account_limits(value: serde_json::Value) -> Result<AccountLimits, StoreError> {
    serde_json::from_value(value)
        .map_err(|e| StoreError(format!("stored account limits do not decode: {e}")))
}

fn decode_limits_revision(value: i64) -> Result<u32, StoreError> {
    u32::try_from(value).map_err(|_| StoreError(format!("limits revision {value} is out of range")))
}

async fn store_account_limits(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    limits: AccountLimits,
    revision: u32,
    hold: bool,
) -> Result<(), StoreError> {
    let value = serde_json::to_value(limits)
        .map_err(|e| StoreError(format!("account limits encode: {e}")))?;
    sqlx::query(
        "UPDATE tollgate_accounts
            SET account_limits = $2, limits_revision = $3, limits_held = limits_held OR $4
         WHERE account_id = $1",
    )
    .bind(id_bytes(account.0))
    .bind(value)
    .bind(i64::from(revision))
    .bind(hold)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    Ok(())
}

/// A live snapshot row of one account, locked, with what it decodes to.
struct LiveSnapshot {
    principal: Principal,
    snapshot: PublishableSnapshot,
}

/// Every live snapshot of `account` that decodes, newest generation first, and
/// how many do not. The caller holds the account row, which every writer of
/// these rows takes first.
async fn live_snapshots(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
) -> Result<(Vec<LiveSnapshot>, usize), StoreError> {
    let rows = sqlx::query(
        "SELECT principal, generation, snapshot FROM tollgate_snapshots
          WHERE account_id = $1 AND deleted = FALSE
          ORDER BY generation DESC, principal
            FOR UPDATE",
    )
    .bind(id_bytes(account.0))
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;
    let mut live = Vec::with_capacity(rows.len());
    let mut unreadable = 0;
    for row in rows {
        let decoded = stored_id(&row.get::<Vec<u8>, _>(0), "snapshot principal")
            .map(Principal)
            .and_then(|principal| {
                let generation = generation_from(row.get::<i64, _>(1))?;
                let snapshot = decode_publishable(principal, generation, row.get("snapshot"))?;
                Ok(LiveSnapshot {
                    principal,
                    snapshot,
                })
            });
        match decoded {
            Ok(snapshot) => live.push(snapshot),
            Err(error) => {
                unreadable += 1;
                tracing::warn!(%account, %error, "a live snapshot cannot carry account limits");
            }
        }
    }
    Ok((live, unreadable))
}

/// `live` carrying `limits` at `revision`, each at its next generation. Writes
/// nothing, so one that cannot carry them stops the change before any moves.
fn plan_relimit(
    live: Vec<LiveSnapshot>,
    limits: AccountLimits,
    revision: u32,
) -> Result<Vec<LiveSnapshot>, SetLimitsError> {
    live.into_iter()
        .map(|row| {
            let generation = row
                .snapshot
                .generation
                .0
                .checked_add(1)
                .map(Generation)
                .ok_or_else(|| StoreError("snapshot generation overflow".into()))?;
            let snapshot = row
                .snapshot
                .relimited(limits, revision, generation)
                .map_err(|error| SetLimitsError::Unpublishable {
                    principal: row.principal,
                    error,
                })?;
            Ok(LiveSnapshot {
                principal: row.principal,
                snapshot,
            })
        })
        .collect()
}

/// Write a plan, patching only the keys it changes so that a field a newer
/// binary wrote beside them survives.
async fn apply_relimit(
    tx: &mut Transaction<'_, Postgres>,
    planned: Vec<LiveSnapshot>,
    unreadable: usize,
) -> Result<Restamped, StoreError> {
    let republished = planned.len();
    let mut pushes = Vec::with_capacity(republished);
    for row in planned {
        let generation = i64::try_from(row.snapshot.generation.0)
            .map_err(|_| StoreError("snapshot generation overflow".into()))?;
        let limits = serde_json::to_value(row.snapshot.limits)
            .map_err(|e| StoreError(format!("snapshot limits encode: {e}")))?;
        sqlx::query(
            "UPDATE tollgate_snapshots
                SET generation = $2,
                    snapshot = jsonb_set(
                        jsonb_set(snapshot, '{limits}', $3),
                        '{limits_revision}', to_jsonb($4::bigint))
              WHERE principal = $1",
        )
        .bind(id_bytes(row.principal.0))
        .bind(generation)
        .bind(limits)
        .bind(i64::from(row.snapshot.limits_revision))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        pushes.push(SnapshotPush {
            principal: row.principal,
            resolution: SnapshotResolution::Present(row.snapshot),
        });
    }
    pushes.sort_unstable_by_key(|push| push.principal);
    Ok(Restamped {
        pushes,
        republished,
        unreadable,
    })
}

/// Give an account that holds no limits the ones its newest live snapshot
/// states, and restamp the rest to match. For rows published before accounts
/// owned their limits. The caller holds the account row. `None` when there is
/// no snapshot to take them from.
async fn adopt_account_limits(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
) -> Result<Option<Restamped>, SetLimitsError> {
    let (live, unreadable) = live_snapshots(tx, account).await?;
    let Some(newest) = live.first() else {
        return Ok(None);
    };
    let limits = newest.snapshot.limits.account_limits();
    let differing: Vec<String> = live
        .iter()
        .filter(|row| row.snapshot.limits.account_limits() != limits)
        .map(|row| row.principal.to_string())
        .collect();
    let chosen = newest.principal;
    let planned = plan_relimit(live, limits, 1)?;
    store_account_limits(tx, account, limits, 1, false).await?;
    let restamped = apply_relimit(tx, planned, unreadable).await?;
    if !differing.is_empty() {
        tracing::warn!(
            %account,
            from_principal = %chosen,
            differing = %differing.join(", "),
            "the account's snapshots disagreed on its limits; adopted the newest one's"
        );
    }
    Ok(Some(restamped))
}

/// What a restamp changed.
struct Restamped {
    /// The push owed to each principal that can be named, in principal order.
    pushes: Vec<SnapshotPush>,
    /// Rows that changed durably.
    republished: usize,
    /// Those of them that do not decode, including any with no nameable
    /// principal.
    unreadable: usize,
}

/// Re-stamp every live snapshot of `account`, patching one JSON key, and
/// report what changed.
///
/// Shared by the two account-owned facts that republish — status (GL-51) and
/// execution-capacity class (GL-99). They differ in their precondition and their
/// ledger column; everything below is identical, and it is the part where the
/// subtlety lives, so it is written once.
///
/// `jsonb_set` rather than read-modify-write in Rust, for three reasons any
/// one of which decides it:
///
/// 1. RMW reintroduces GL-51's own bug. A concurrent `publish_snapshot` landing
///    between the read and the write makes `generation + 1` no longer greater
///    than stored, and the monotonic guard then *silently drops the change*
///    for that principal.
/// 2. RMW loses fields. `StoredSnapshot` has no `flatten`, so decoding and
///    re-serialising a row written by a newer binary discards what this one
///    does not know about.
/// 3. RMW fails whole on one bad row. A safety operation must not be blockable
///    by one unrelated corrupt credential.
///
/// Only the named key is patched. The generation lives in the column alone
/// (GL-54), and `RETURNING generation` carries the new value out to the push.
///
/// `deleted = FALSE` leaves tombstones alone: republishing one would resurrect
/// a revoked principal (INVARIANTS.md GL-15), and revocation stays its own
/// per-credential mechanism. `IS DISTINCT FROM` makes a repeat converge,
/// bumping nothing — and note that a document predating the key has SQL NULL
/// there, so the first change of a newly added fact rewrites every row once.
async fn republish_patched_snapshots(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account: AccountId,
    json_path: &'static str,
    value: &str,
) -> Result<Restamped, StoreError> {
    let rows = sqlx::query(
        "UPDATE tollgate_snapshots
            SET generation = generation + 1,
                snapshot   = jsonb_set(snapshot, $3::text[], to_jsonb($2::text))
          WHERE account_id = $1
            AND deleted = FALSE
            AND snapshot #>> $3::text[] IS DISTINCT FROM $2::text
        RETURNING principal, generation, snapshot",
    )
    .bind(id_bytes(account.0))
    .bind(value)
    .bind(json_path)
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;

    let republished = rows.len();
    let mut pushes = Vec::with_capacity(rows.len());
    let mut unreadable = 0usize;
    for row in rows {
        // There is nobody to push an unnameable row to, and it must not block
        // the change to the account's other snapshots.
        let principal = match stored_id(&row.get::<Vec<u8>, _>(0), "snapshot principal") {
            Ok(principal) => Principal(principal),
            Err(error) => {
                unreadable += 1;
                tracing::warn!(%account, %error, "restamped snapshot names no principal");
                continue;
            }
        };
        // A negative generation cannot arise here: the CHECK of migration 0007
        // refuses the update that would write one.
        let generation = generation_from(row.get::<i64, _>(1))?;
        let resolution =
            match decode_publishable(principal, generation, row.get::<serde_json::Value, _>(2)) {
                Ok(snapshot) => SnapshotResolution::Present(snapshot),
                // Not fatal: this row was already unreadable before the change
                // touched it, and refusing to suspend or reclassify an account
                // because one of its credentials is corrupt is the worse outcome.
                // Counted and logged, never silent (INVARIANTS.md GL-19), and
                // pushed as unreadable so that instances stop serving what they
                // held before the change (GH-102).
                Err(error) => {
                    unreadable += 1;
                    tracing::warn!(
                        %principal,
                        generation = generation.0,
                        %error,
                        "restamped snapshot does not decode; instances withdraw the principal"
                    );
                    SnapshotResolution::Unreadable { generation }
                }
            };
        pushes.push(SnapshotPush {
            principal,
            resolution,
        });
    }
    // Ordered, so both backends emit the same sequence and a mirrored test
    // need not assert on incidental ordering.
    pushes.sort_unstable_by_key(|push| push.principal);
    Ok(Restamped {
        pushes,
        republished,
        unreadable,
    })
}

// Shared projection for both account reads. Keep credential columns first in
// the joined query for credential_from_row, and decode account columns by name.
macro_rules! account_columns {
    () => {
        "deposited, balance, usage_recorded, settlement_loss, overage_recorded,
         expired, status, capacity_class, budget_allowance, budget_period,
         budget_rollover, period_start_us, origin, status_set_by, restored,
         overage_forgiven, created_by, capacity_class_held, budget_held,
         key_policy_held, billing_period_end_us, limits_held"
    };
}

// Keep the separately indexed active-lease sum in the same snapshot (GL-56).
async fn account_view_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    row: &PgRow,
) -> Result<AccountView, StoreError> {
    let lease_row = sqlx::query(ACTIVE_LEASE_SUM_SQL)
        .bind(id_bytes(account.0))
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    let active_grants = to_units(lease_row.get::<i64, _>(0), "active lease grants")?;
    let active_used = to_units(lease_row.get::<i64, _>(1), "active lease usage")?;
    let recorded = to_units(
        row.try_get::<i64, _>("usage_recorded").map_err(storage)?,
        "usage_recorded",
    )?;
    Ok(AccountView {
        account_id: account,
        status: decode_status(row.try_get::<String, _>("status").map_err(storage)?)?,
        capacity_class: decode_capacity_class(
            row.try_get::<String, _>("capacity_class")
                .map_err(storage)?,
        )?,
        origin: decode_authority(row.try_get::<String, _>("origin").map_err(storage)?)?,
        created_by: decode_creator(row.try_get("created_by").map_err(storage)?)?,
        status_set_by: decode_authority(
            row.try_get::<String, _>("status_set_by").map_err(storage)?,
        )?,
        capacity_class_held: row.try_get("capacity_class_held").map_err(storage)?,
        budget_held: row.try_get("budget_held").map_err(storage)?,
        key_policy_held: row.try_get("key_policy_held").map_err(storage)?,
        limits_held: row.try_get("limits_held").map_err(storage)?,
        schedule: decode_schedule(
            row.try_get::<Option<i64>, _>("budget_allowance")
                .map_err(storage)?,
            row.try_get::<Option<String>, _>("budget_period")
                .map_err(storage)?,
            row.try_get::<Option<String>, _>("budget_rollover")
                .map_err(storage)?,
        )?,
        period_start: StoredInstant {
            micros: row.try_get::<i64, _>("period_start_us").map_err(storage)?,
            submicro_nanos: 0,
        }
        .timestamp()?,
        billing_period_end: row
            .try_get::<Option<i64>, _>("billing_period_end_us")
            .map_err(storage)?
            .map(|micros| micros_ts(micros, "billing_period_end_us"))
            .transpose()?,
        conservation: Conservation {
            deposited: to_units(
                row.try_get::<i64, _>("deposited").map_err(storage)?,
                "deposited",
            )?,
            overage_recorded: to_units(
                row.try_get::<i64, _>("overage_recorded").map_err(storage)?,
                "overage_recorded",
            )?,
            restored: to_units(
                row.try_get::<i64, _>("restored").map_err(storage)?,
                "restored",
            )?,
            balance: to_units(
                row.try_get::<i64, _>("balance").map_err(storage)?,
                "balance",
            )?,
            active_lease_grants: active_grants,
            // Surfaced rather than panicked on, as `conservation` does:
            // two stored columns from a database this process does not
            // exclusively own, so this is corruption to report.
            settled_usage: recorded.checked_sub(active_used).ok_or_else(|| {
                StoreError(format!(
                    "active lease usage {} exceeds recorded usage {} for account {account}",
                    active_used.get(),
                    recorded.get()
                ))
            })?,
            settlement_loss: to_units(
                row.try_get::<i64, _>("settlement_loss").map_err(storage)?,
                "settlement_loss",
            )?,
            expired: to_units(
                row.try_get::<i64, _>("expired").map_err(storage)?,
                "expired",
            )?,
        },
        overage_forgiven: to_units(
            row.try_get::<i64, _>("overage_forgiven").map_err(storage)?,
            "overage_forgiven",
        )?,
    })
}

async fn principal_summary_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
    now: Timestamp,
) -> Result<Option<tollgate_store::AccountSummary>, StoreError> {
    let cutoff = StoredInstant::from(now);
    // The principal index is unique. Still withhold shared live identities if
    // that constraint is damaged. Incomplete expiry evidence must reach the decoder.
    let rows = sqlx::query(concat!(
        "SELECT key_id, account_id, principal, digest, not_after_floor_us,
                not_after_submicro_ns, not_after_is_lower_bound, ",
        account_columns!(),
        " FROM tollgate_credential_keys LEFT JOIN tollgate_accounts USING (account_id)
         WHERE principal = $1 AND revoked_at_us IS NULL
           AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
                OR (not_after_floor_us, not_after_submicro_ns) > ($2, $3))
         LIMIT 2"
    ))
    .bind(id_bytes(principal.0))
    .bind(cutoff.micros)
    .bind(cutoff.submicro_nanos)
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;
    let row = match rows.as_slice() {
        [] => return Ok(None),
        [row] => row,
        _ => return Err(tollgate_store::shared_principal_error()),
    };
    let record = credential_from_row(row)?;
    let account = record.account_id;
    tollgate_store::CredentialRecord::from(record).validate()?;
    let view = account_view_in_tx(tx, account, row).await?;
    tollgate_store::AccountSummary::from_view(view, now)
}

#[async_trait]
impl AdminStore for PostgresStore {
    async fn create_account(
        &self,
        config: AccountConfig,
    ) -> Result<tollgate_store::AdminReceipt<()>, CreateAccountError> {
        self.create_account_as(config, AdminAuthority::Operator, None)
            .await
    }

    async fn create_provisioned_account(
        &self,
        account: AccountId,
        creator: ProvisionerIdentity,
    ) -> Result<tollgate_store::AdminReceipt<()>, CreateAccountError> {
        self.create_account_as(
            AccountConfig {
                account_id: account,
                initial_balance: CostUnits::ZERO,
                status: AccountStatus::Suspended,
                capacity_class: CapacityClass::BestEffort,
            },
            AdminAuthority::Provisioner,
            Some(creator),
        )
        .await
    }

    async fn deposit(
        &self,
        account: AccountId,
        units: CostUnits,
    ) -> Result<AdminReceipt<()>, AllocateError> {
        let units = i64::try_from(units.get()).map_err(|_| AllocateError::BalanceOverflow)?;
        let mut tx = self.begin_write().await.map_err(alloc_storage)?;
        let result = async {
            let row = lock_row(
                &mut tx,
                sqlx::query(
                    "UPDATE tollgate_accounts
             SET balance = balance + $2, deposited = deposited + $2
             WHERE account_id = $1
             RETURNING balance - $2 AS old_topup, deposited - $2 AS old_deposited,
                       balance AS new_topup, deposited AS new_deposited",
                )
                .bind(id_bytes(account.0))
                .bind(units),
                self.waits.row,
            )
            .await
            .map_err(|error| {
                // Only this deposit's arithmetic refusal is permanent. Connection,
                // constraint and other database failures retain Storage semantics.
                // The single UPDATE rolls back both counters on numeric overflow.
                if error
                    .as_database_error()
                    .and_then(|db| db.code())
                    .as_deref()
                    == Some("22003")
                {
                    AllocateError::BalanceOverflow
                } else {
                    alloc_storage(error)
                }
            })?
            .ok_or(AllocateError::UnknownAccount)?;
            let state = |topup: &str, deposited: &str| -> Result<AdminState, StoreError> {
                Ok(AdminState::Funding {
                    topup: to_units(row.get(topup), "audit topup")?,
                    deposited: to_units(row.get(deposited), "audit deposited")?,
                })
            };
            Ok::<_, AllocateError>(AdminReceipt::new(
                (),
                state("old_topup", "old_deposited")?,
                state("new_topup", "new_deposited")?,
            ))
        }
        .await;
        finish_transaction(tx, result).await
    }

    async fn set_budget_schedule(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
    ) -> Result<AdminReceipt<()>, BudgetError> {
        self.set_budget_as(account, schedule, now, None).await
    }

    async fn set_provisioned_budget_schedule(
        &self,
        account: AccountId,
        schedule: Option<BudgetSchedule>,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<()>, BudgetError> {
        self.set_budget_as(account, schedule, now, Some(scope))
            .await
    }

    async fn start_billing_period(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        self.start_period_as(account, start, now, None).await
    }

    async fn start_provisioned_billing_period(
        &self,
        account: AccountId,
        start: BillingPeriodStart,
        now: Timestamp,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<BillingPeriodOutcome>, BillingPeriodError> {
        self.start_period_as(account, start, now, Some(scope)).await
    }

    async fn credit_usage(
        &self,
        account: AccountId,
        request_id: RequestId,
        note: &CreditNote,
        now: Timestamp,
    ) -> Result<AdminReceipt<CreditOutcome>, CreditError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = credit_in_tx(&mut tx, account, request_id, note, now, self.waits.row).await;
        finish_transaction(tx, result).await
    }

    async fn restore_forfeited(
        &self,
        account: AccountId,
        scope: ForfeitScope,
        note: &CreditNote,
        limit: NonZeroUsize,
        now: Timestamp,
    ) -> Result<AdminReceipt<RestoreOutcome>, RestoreError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = restore_in_tx(&mut tx, account, scope, note, limit, now, self.waits.row).await;
        finish_transaction(tx, result).await
    }

    async fn recorded_charge(
        &self,
        account: AccountId,
        request_id: RequestId,
    ) -> Result<RecordedCharge, CreditError> {
        let known = sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1")
            .bind(id_bytes(account.0))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        if known.is_none() {
            return Err(CreditError::UnknownAccount);
        }
        // One statement, so the charge and its credit come from one snapshot.
        let row = sqlx::query(CHARGE_SQL)
            .bind(id_bytes(request_id.0))
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?
            .ok_or(CreditError::NotRecorded)?;
        let charged = stored_id(
            &row.get::<Vec<u8>, _>("event_account"),
            "stored usage account",
        )?;
        if AccountId(charged) != account {
            return Err(CreditError::OtherAccount);
        }
        let revision: Vec<u8> = row.get("policy_revision");
        let credit = match row.get::<Option<Vec<u8>>, _>("account_id") {
            Some(_) => Some(decode_credit(request_id, &row)?),
            None => None,
        };
        Ok(RecordedCharge {
            request_id,
            account_id: account,
            units: to_units(row.get("event_units"), "usage units")?,
            occurred_at: micros_ts(row.get("occurred_at_us"), "occurred_at_us")?,
            lease_id: row
                .get::<Option<Vec<u8>>, _>("lease_id")
                .map(|id| stored_id(&id, "stored usage lease").map(LeaseId))
                .transpose()?,
            policy_revision: PolicyRevision(
                revision
                    .try_into()
                    .map_err(|_| StoreError("stored policy revision is not 32 bytes".into()))?,
            ),
            key_id: row
                .get::<Option<Vec<u8>>, _>("key_id")
                .map(|id| stored_id(&id, "stored usage key").map(KeyId))
                .transpose()?,
            failure: row
                .get::<Option<i32>, _>("failure_code")
                .map(|code| {
                    u16::try_from(code)
                        .map(FailureCode)
                        .map_err(|_| StoreError("stored failure code is out of range".into()))
                })
                .transpose()?,
            credit,
        })
    }

    async fn account_view(&self, account: AccountId) -> Result<Option<AccountView>, StoreError> {
        // One `REPEATABLE READ, READ ONLY` snapshot over the account row and
        // its live leases, for the reason `conservation` takes one (GL-56): the
        // stored totals and the sums over active leases move together in a
        // single `ingest` transaction, so reading them under separate
        // snapshots can pair a pre-write total with a post-write sum and
        // report corruption on a correct ledger. Status and schedule join that
        // same snapshot here, so a view cannot straddle a suspension or a
        // rollover and describe a state the account was never in.
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let result = async {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            let row = sqlx::query(concat!(
                "SELECT ",
                account_columns!(),
                " FROM tollgate_accounts WHERE account_id = $1"
            ))
            .bind(id_bytes(account.0))
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            match row {
                Some(row) => account_view_in_tx(&mut tx, account, &row).await.map(Some),
                None => Ok(None),
            }
        }
        .await;
        finish_transaction(tx, result).await
    }

    async fn roll_due_periods(
        &self,
        now: Timestamp,
        limit: NonZeroUsize,
    ) -> Result<RolloverBatch, RolloverError> {
        // Every step that can fail runs inside `cross_due_periods`, which
        // records each crossing as soon as it has committed, so both outcomes
        // below carry the same record (GH-113).
        let mut crossings = Crossings::default();
        let outcome = self.cross_due_periods(now, limit, &mut crossings).await;
        let batch = crossings.into_batch(limit);
        match outcome {
            Ok(refused) => Ok(batch.refusing(refused)),
            Err(source) => Err(RolloverError {
                committed: batch,
                source,
            }),
        }
    }

    async fn set_account_status(
        &self,
        account: AccountId,
        status: AccountStatus,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_status_as(account, status, None).await
    }

    async fn activate_provisioned(
        &self,
        account: AccountId,
        scope: &ProvisionerScope,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_status_as(account, AccountStatus::Active, Some(scope))
            .await
    }

    async fn set_account_limits(
        &self,
        account: AccountId,
        limits: AccountLimits,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        self.set_limits_as(account, limits, None).await
    }

    async fn set_provisioned_account_limits(
        &self,
        account: AccountId,
        limits: AccountLimits,
        scope: &ProvisionerScope,
    ) -> Result<AdminReceipt<StatusChange>, SetLimitsError> {
        self.set_limits_as(account, limits, Some(scope)).await
    }

    async fn set_capacity_class(
        &self,
        account: AccountId,
        class: CapacityClass,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_class_as(account, class, None).await
    }

    async fn set_provisioned_capacity_class(
        &self,
        account: AccountId,
        class: CapacityClass,
        scope: &ProvisionerScope,
    ) -> Result<tollgate_store::AdminReceipt<StatusChange>, SetStatusError> {
        self.set_class_as(account, class, Some(scope)).await
    }

    async fn publish_snapshot(
        &self,
        principal: Principal,
        snapshot: PublishableSnapshot,
    ) -> Result<tollgate_store::AdminReceipt<()>, PublishSnapshotError> {
        let generation = submitted_generation(snapshot.generation)?;

        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = publish_in_tx(
            &mut tx,
            principal,
            Some(generation),
            snapshot,
            AdminAuthority::Operator,
            self.waits.row,
        )
        .await
        .and_then(|outcome| outcome.operators().map_err(PublishSnapshotError::from));

        let (written, published, before, after) = finish_transaction(tx, result).await?;
        if written {
            // The stamped snapshot, not the submitted one: a subscriber must
            // receive exactly what was stored, or a pushed instance and a
            // pulling one would disagree about the account's balance.
            self.push_to_subscribers(SnapshotPush {
                principal,
                resolution: SnapshotResolution::Present(published),
            });
        }
        Ok(AdminReceipt::new((), before, after))
    }

    async fn remove_snapshot(&self, principal: Principal) -> Result<AdminReceipt<()>, StoreError> {
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = async {
            // Withdrawing a policy that exists, a withdrawn one again
            // included, holds the credential policies of the account behind
            // the principal, as the key route does (#186), whatever account
            // a policy written before the binding was enforced names. That
            // account never changes, so it is read before the account row is
            // locked, the account row before the snapshot row, the order every
            // writer takes the two in. A credential an embedder inserts for
            // this principal meanwhile goes unheld; over HTTP the server mints
            // every credential, so none is (docs/DESIGN.md, GH-186).
            let holder = principal_holder(&mut tx, principal).await?;
            if let Some((account, _)) = holder {
                lock_account_exclusively(&mut tx, account, self.waits.row).await?;
            }
            let receipt = remove_in_tx(&mut tx, principal, self.waits.row).await?;
            if receipt.before != AdminState::Absent
                && let Some((account, false)) = holder
            {
                hold_key_policy(&mut tx, account, self.waits.row).await?;
            }
            Ok::<_, StoreError>(receipt)
        }
        .await;
        let receipt = finish_transaction(tx, result).await?;
        self.announce_removal(principal, &receipt);
        Ok(receipt)
    }
}

/// Resolve `account`'s credential `key` to its principal and retirement,
/// holding the credential row `FOR SHARE` until the transaction ends (GL-143).
///
/// `FOR SHARE` conflicts with `revoke_key_audited`'s `FOR UPDATE`, so a
/// key-bound publication and a revocation serialize: the publish either sees
/// the retirement and is refused, or commits first.
///
/// **Lock order: credential, then account, then snapshot.** A cycle needs a
/// path that holds an account lock and then waits on a credential row lock.
/// None does:
/// - `revoke_key_audited` locks only the credential row, never an account.
/// - `insert_credential` takes the account `FOR UPDATE`, then inserts a *new*
///   credential row; it never locks an existing one.
/// - `ingest` locks accounts `FOR UPDATE`, then reads credentials with a plain
///   `SELECT` and writes activity rows whose foreign key takes only
///   `FOR KEY SHARE`, which `FOR SHARE` does not block.
/// - Every other account-locking path — `set_account_status`,
///   `set_capacity_class`, `set_budget_schedule`, `deposit`, rollover,
///   reclaim and lease acquisition — touches account, lease, usage and
///   snapshot rows only; `tollgate_credential_keys` appears in none of them.
///
/// After the credential row, this path takes the account and snapshot rows in
/// the same order `publish_snapshot` and `set_account_status` do.
async fn lock_account_key(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    key: KeyId,
    wait: Duration,
) -> Result<(Principal, bool), KeySnapshotError> {
    let row = lock_row(
        tx,
        sqlx::query(
            "SELECT principal, revoked_at_us IS NOT NULL
         FROM tollgate_credential_keys WHERE key_id = $1 AND account_id = $2 FOR SHARE",
        )
        .bind(id_bytes(key.0))
        .bind(id_bytes(account.0)),
        wait,
    )
    .await
    .map_err(storage)?
    .ok_or(KeySnapshotError::UnknownCredential)?;
    let principal: Vec<u8> = column(&row, 0)?;
    let principal = stored_id(&principal, "credential principal")?;
    Ok((Principal(principal), row.get(1)))
}

/// A publication's checks and write inside the caller's transaction: the
/// stated credential binding (GL-35), the ledger status and capacity-class
/// guards (GL-51, GL-99), the budget stamp (GL-97), and the generation-ordered
/// write. Returns whether a row was written, the stamped snapshot to push
/// after commit, and the audited predecessor and successor. `None` requests
/// generation allocation under the snapshot write lock; `Some` retains the
/// operator's generation-ordered publication contract.
async fn publish_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
    generation: Option<i64>,
    snapshot: PublishableSnapshot,
    author: AdminAuthority,
    wait: Duration,
) -> Result<Authored<(bool, PublishableSnapshot, AdminState, AdminState)>, PublishSnapshotError> {
    // The credential stating the principal, if any (GL-35, #186). A snapshot
    // stating a `key_id` must name that credential and its account; one
    // stating none must still name its account, so a policy's account is
    // always its credential's, the one a provisioner's write is checked
    // against. A credential never changes account and is never deleted.
    let credential: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
        "SELECT key_id, account_id FROM tollgate_credential_keys WHERE principal = $1",
    )
    .bind(id_bytes(principal.0))
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?;
    let credential = credential
        .map(|(key, account)| -> Result<_, StoreError> {
            Ok((
                KeyId(stored_id(&key, "credential identifier")?),
                AccountId(stored_id(&account, "credential account")?),
            ))
        })
        .transpose()?;
    match (snapshot.key_id, credential) {
        (Some(stated), Some((key, account))) if stated == key && account == snapshot.account_id => {
        }
        (Some(key_id), _) => return Err(PublishSnapshotError::CredentialMismatch { key_id }),
        (None, Some((key_id, account))) if account != snapshot.account_id => {
            return Err(PublishSnapshotError::CredentialMismatch { key_id });
        }
        (None, _) => {}
    }
    // The ledger decides an account's status; a publish may carry it
    // but not change it, or the two records `set_account_status`
    // unified could be pulled apart again one principal at a time
    // (GL-51). FOR SHARE, not FOR UPDATE: this only has to hold the
    // status still, and a status change takes FOR UPDATE on the same
    // row, so the two serialize without publishes blocking each other.
    //
    // The budget columns ride along on the read that was already being
    // taken, under the same lock, so the view stamped below is the
    // ledger as of this publication rather than a second read that
    // could straddle a lease or a rollover (GL-97).
    // Setting the account's first limits writes its row, so a publication
    // that may do so takes the row exclusively from the start. Limits are
    // never unset, so a row seen holding them still does under the shared lock.
    // An operator's publication of a credential's policy that writes holds
    // the account's credential policies (#186), which also writes the row; the
    // flag is never cleared, so a row seen holding them still does under the
    // shared lock. A principal with no credential has no policy a provisioner
    // can write, so it holds nothing.
    let holds = author == AdminAuthority::Operator && credential.is_some();
    let unlocked: Option<(bool, bool)> = sqlx::query_as(
        "SELECT account_limits IS NULL, key_policy_held FROM tollgate_accounts
         WHERE account_id = $1",
    )
    .bind(id_bytes(snapshot.account_id.0))
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?;
    let writes_row = unlocked.is_some_and(|(unset, held)| unset || (holds && !held));
    let selection = if writes_row {
        publication_ledger_sql!("FOR UPDATE")
    } else {
        publication_ledger_sql!("FOR SHARE")
    };
    let ledger = lock_row(
        tx,
        sqlx::query(selection).bind(id_bytes(snapshot.account_id.0)),
        wait,
    )
    .await
    .map_err(storage)?;

    // A snapshot published ahead of its account could state anything, and
    // creating the account later would leave it contradicting the ledger.
    let row = ledger.ok_or(PublishSnapshotError::UnknownAccount {
        account_id: snapshot.account_id,
    })?;
    // The hold before the ledger comparisons, where `MemoryStore` reads it, so
    // a provisioner writing a held account's credential policy is refused for
    // that whatever else is wrong with its snapshot (#186). It is read under
    // the account row's lock, which an operator setting it takes exclusively.
    let policy_held: bool = row.get(14);
    if author == AdminAuthority::Provisioner && policy_held {
        return Ok(Authored::Held);
    }
    let ledger = decode_status(row.get::<String, _>(0))?;
    if ledger != snapshot.status {
        return Err(PublishSnapshotError::StatusMismatch {
            ledger,
            submitted: snapshot.status,
        });
    }
    // The capacity class is the same kind of fact and gets the same guard
    // (GL-99): the ledger owns it, a publish may carry it, and only
    // `set_capacity_class` may change it.
    let ledger_class = decode_capacity_class(row.get::<String, _>(10))?;
    if ledger_class != snapshot.capacity_class {
        return Err(PublishSnapshotError::CapacityClassMismatch {
            ledger: ledger_class,
            submitted: snapshot.capacity_class,
        });
    }
    // Overwriting always is what makes the store the budget view's only
    // writer: a snapshot arrives here having crossed a wire, where nothing
    // stops a publisher putting a balance in the JSON.
    let view = Some(budget_view(&row)?);
    let submitted = snapshot.limits.account_limits();
    let held = row
        .get::<Option<serde_json::Value>, _>(12)
        .map(decode_account_limits)
        .transpose()?;
    let revision = match held {
        Some(ledger) if ledger != submitted => {
            return Err(PublishSnapshotError::AccountLimitsMismatch { ledger, submitted });
        }
        Some(_) => decode_limits_revision(row.get::<i64, _>(13))?,
        None => 1,
    };
    // The limits are the ones just compared, so stamping their revision cannot
    // make the snapshot unpublishable.
    let snapshot = snapshot
        .relimited(submitted, revision, snapshot.generation)
        .map_err(|e| StoreError(format!("account limits refused their own snapshot: {e}")))?;
    let account = snapshot.account_id;
    let published = snapshot.with_budget(view);
    let value = serde_json::to_value(StoredSnapshotRef::from(published.as_snapshot()))
        .map_err(|e| StoreError(format!("snapshot encode: {e}")))?;

    let (written, before, after) =
        write_snapshot_audited(tx, principal, generation, value, wait).await?;
    if written && holds && !policy_held {
        hold_key_policy(tx, account, wait).await?;
    }
    // The first publication written for an account sets its limits.
    if written && held.is_none() {
        store_account_limits(tx, account, submitted, revision, false).await?;
    }
    let published = if generation.is_none() {
        let AdminState::Snapshot { generation, .. } = after else {
            return Err(StoreError("published snapshot has no generation".into()).into());
        };
        published.restamped(published.status, generation)
    } else {
        published
    };
    Ok(Authored::Written((written, published, before, after)))
}

/// A publication's outcome for its author (#186): written, or refused
/// because a provisioner asked to write a held account's credential policy.
/// Found under the account row's lock, so the caller maps `Held` to its own
/// refusal rather than a separate read racing an operator's write.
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

/// Take `account`'s row exclusively, with the bounded wait every write uses,
/// so that no publication for it can commit until this transaction ends.
async fn lock_account_exclusively(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    wait: Duration,
) -> Result<(), StoreError> {
    lock_row(
        tx,
        sqlx::query("SELECT 1 FROM tollgate_accounts WHERE account_id = $1 FOR UPDATE")
            .bind(id_bytes(account.0)),
        wait,
    )
    .await
    .map_err(storage)?;
    Ok(())
}

/// The account of the credential that states `principal`, and whether its
/// credential policies are held (#186); `None` if no credential does. A
/// credential is never deleted and no two state one principal, so the account
/// never changes once there is one.
async fn principal_holder(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
) -> Result<Option<(AccountId, bool)>, StoreError> {
    let row: Option<(Vec<u8>, bool)> = sqlx::query_as(
        "SELECT k.account_id, a.key_policy_held
         FROM tollgate_credential_keys AS k
         JOIN tollgate_accounts AS a USING (account_id)
         WHERE k.principal = $1",
    )
    .bind(id_bytes(principal.0))
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?;
    row.map(|(account, held)| Ok((AccountId(stored_id(&account, "credential account")?), held)))
        .transpose()
}

/// Hold `account`'s credential policies (#186): an operator wrote one. Never
/// cleared, so setting it again is harmless. The row is taken with the
/// bounded wait every write uses before it is updated, so a held row refuses
/// the write rather than parking it.
async fn hold_key_policy(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    wait: Duration,
) -> Result<(), StoreError> {
    lock_account_exclusively(tx, account, wait).await?;
    sqlx::query("UPDATE tollgate_accounts SET key_policy_held = TRUE WHERE account_id = $1")
        .bind(id_bytes(account.0))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

/// A provisioner may write only a credential of an account a provisioner
/// created (#39) and its scope reaches (#187).
async fn require_provisioned(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    scope: &ProvisionerScope,
) -> Result<(), KeySnapshotError> {
    match provisioner_reach(tx, account, scope).await? {
        Reach::Reached => Ok(()),
        Reach::UnknownAccount => Err(KeySnapshotError::UnknownCredential),
        Reach::NotProvisioned => Err(KeySnapshotError::NotProvisioned),
        Reach::NotOwned => Err(KeySnapshotError::NotOwned),
    }
}

/// Whether `scope` may administer `account`, read without a lock: `origin`
/// and `created_by` are written once at creation and never change, so no
/// write can make the answer stale (#39, #187).
enum Reach {
    Reached,
    UnknownAccount,
    NotProvisioned,
    NotOwned,
}

async fn provisioner_reach(
    tx: &mut Transaction<'_, Postgres>,
    account: AccountId,
    scope: &ProvisionerScope,
) -> Result<Reach, StoreError> {
    let Some(row) =
        sqlx::query("SELECT origin, created_by FROM tollgate_accounts WHERE account_id = $1")
            .bind(id_bytes(account.0))
            .fetch_optional(&mut **tx)
            .await
            .map_err(storage)?
    else {
        return Ok(Reach::UnknownAccount);
    };
    if decode_authority(row.get::<String, _>(0))? != AdminAuthority::Provisioner {
        return Ok(Reach::NotProvisioned);
    }
    if !scope.reaches(decode_creator(row.get(1))?.as_ref()) {
        return Ok(Reach::NotOwned);
    }
    Ok(Reach::Reached)
}

/// A stored creator, refused rather than trusted when outside the identity
/// alphabet (#187).
fn decode_creator(stored: Option<String>) -> Result<Option<ProvisionerIdentity>, StoreError> {
    stored
        .map(|name| {
            ProvisionerIdentity::new(name)
                .map_err(|error| StoreError(format!("stored account creator: {error}")))
        })
        .transpose()
}

/// The account row a publication is judged against, under the given row lock.
macro_rules! publication_ledger_sql {
    ($lock:literal) => {
        concat!(
            "SELECT status, deposited, overage_recorded, usage_recorded, settlement_loss,
                    expired, budget_allowance, budget_period, budget_rollover, period_start_us,
                    capacity_class, restored, account_limits, limits_revision, key_policy_held,
                    billing_period_end_us
             FROM tollgate_accounts WHERE account_id = $1 ",
            $lock
        )
    };
}
use publication_ledger_sql;

/// Tombstone a live snapshot inside the caller's transaction, keeping its
/// generation as the watermark.
async fn remove_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
    wait: Duration,
) -> Result<AdminReceipt<()>, StoreError> {
    let before = snapshot_audit_row(tx, principal, wait).await?;
    let after = match before {
        AdminState::Snapshot {
            generation,
            revoked: false,
        } => {
            sqlx::query("UPDATE tollgate_snapshots SET deleted = TRUE WHERE principal = $1")
                .bind(id_bytes(principal.0))
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
            AdminState::Snapshot {
                generation,
                revoked: true,
            }
        }
        state => state,
    };
    Ok(AdminReceipt::new((), before, after))
}

/// Holding the snapshot row while both observing and replacing it makes the
/// receipt exact even when another server publishes or revokes concurrently.
async fn snapshot_audit_row(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
    wait: Duration,
) -> Result<AdminState, StoreError> {
    let row = lock_row(
        tx,
        sqlx::query(
            "SELECT generation, deleted FROM tollgate_snapshots WHERE principal = $1 FOR UPDATE",
        )
        .bind(id_bytes(principal.0)),
        wait,
    )
    .await
    .map_err(storage)?;
    row.map(|row| {
        Ok(AdminState::Snapshot {
            generation: generation_from(row.get(0))?,
            revoked: row.get(1),
        })
    })
    .unwrap_or(Ok(AdminState::Absent))
}

async fn write_snapshot_audited(
    tx: &mut Transaction<'_, Postgres>,
    principal: Principal,
    generation: Option<i64>,
    value: serde_json::Value,
    wait: Duration,
) -> Result<(bool, AdminState, AdminState), StoreError> {
    let mut before = snapshot_audit_row(tx, principal, wait).await?;
    if before == AdminState::Absent {
        let initial = generation.unwrap_or(1);
        let after = AdminState::Snapshot {
            generation: generation_from(initial)?,
            revoked: false,
        };
        let inserted = sqlx::query(
            "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
            VALUES ($1, $2, $3, FALSE) ON CONFLICT (principal) DO NOTHING",
        )
        .bind(id_bytes(principal.0))
        .bind(initial)
        .bind(&value)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        if inserted.rows_affected() == 1 {
            return Ok((true, before, after));
        }
        // Another creator won the unique constraint. READ COMMITTED sees its
        // row here; lock and observe that actual predecessor before replacing.
        before = snapshot_audit_row(tx, principal, wait).await?;
    }
    let AdminState::Snapshot {
        generation: previous,
        ..
    } = before
    else {
        return Err(StoreError("snapshot disappeared during publication".into()));
    };
    // Recompute after an insert conflict as well: the locked predecessor,
    // including a tombstone, is the only authority for the next generation.
    let generation = match generation {
        Some(stated) => stated,
        None => i64::try_from(previous.0)
            .ok()
            .and_then(|previous| previous.checked_add(1))
            .ok_or_else(|| StoreError("snapshot generation overflow".into()))?,
    };
    let after = AdminState::Snapshot {
        generation: generation_from(generation)?,
        revoked: false,
    };
    if previous >= generation_from(generation)? {
        return Ok((false, before, before));
    }
    sqlx::query("UPDATE tollgate_snapshots SET generation = $2, snapshot = $3, deleted = FALSE WHERE principal = $1")
        .bind(id_bytes(principal.0)).bind(generation).bind(value)
        .execute(&mut **tx).await.map_err(storage)?;
    Ok((true, before, after))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A credit's authority is never guessed: an unknown spelling, or one only
    /// an account can carry, is refused.
    #[test]
    fn stored_credit_authorities_reject_unknown_vocabulary() {
        for authority in [CreditAuthority::Operator, CreditAuthority::Instance] {
            assert_eq!(
                decode_credit_authority(authority.as_str().into()).unwrap(),
                authority
            );
        }
        for stored in ["Provisioner", "instance", "operator", ""] {
            assert!(
                decode_credit_authority(stored.into()).is_err(),
                "{stored:?}"
            );
        }
    }

    #[test]
    fn stored_authorities_reject_unknown_vocabulary() {
        assert_eq!(
            decode_authority("Operator".into()).unwrap(),
            AdminAuthority::Operator
        );
        assert_eq!(
            decode_authority("Provisioner".into()).unwrap(),
            AdminAuthority::Provisioner
        );
        for invalid in [
            "",
            "operator",
            "provisioner",
            "Administrator",
            "Provisioner ",
        ] {
            assert!(decode_authority(invalid.into()).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn stored_fences_use_the_exact_positive_bigint_domain() {
        for invalid in [i64::MIN, -1, 0] {
            assert!(stored_fence(invalid).is_err());
        }
        for valid in [1, 2, i64::MAX] {
            assert_eq!(stored_fence(valid).unwrap(), FencingToken(valid as u64));
        }
    }

    #[test]
    fn a_queued_wait_is_capped_and_ends_with_the_budget() {
        let waits = HeldRowWaits::STANDARD;
        assert_eq!(waits.queued(Instant::now()), None);
        assert_eq!(
            waits.queued(Instant::now() + Duration::from_secs(3_600)),
            Some(2_000)
        );
        assert_eq!(waits.queue, Duration::from_secs(3));
    }

    /// A readiness probe is evidence that PostgreSQL answered, not merely that
    /// a store object exists (INVARIANTS.md GL-19).
    #[tokio::test]
    async fn ping_surfaces_a_closed_pool() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/tollgate")
            .unwrap();
        pool.close().await;
        let (push, _) = broadcast::channel(1);
        let store = PostgresStore {
            pool,
            policy: GrantPolicy::default(),
            push,
            rollover_turn: AtomicUsize::new(0),
            reclaim_turn: AtomicUsize::new(0),
            waits: HeldRowWaits::STANDARD,
        };

        assert!(store.ping().await.is_err());
        assert!(matches!(
            AdminStore::deposit(&store, AccountId(1), CostUnits(1)).await,
            Err(AllocateError::Storage(_))
        ));
    }
}

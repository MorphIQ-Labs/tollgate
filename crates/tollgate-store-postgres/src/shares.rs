//! Fleet-scoped limit shares over PostgreSQL (#208).
//!
//! The division itself is `tollgate_store::settle_claim`, the function the
//! memory backend calls: this module only loads what it reads and records
//! what it returns. A claim batch is one transaction of a fixed number of
//! statements, whatever the number of accounts in it.
//!
//! Claims on one account are serialised by a transaction advisory lock, not
//! the account row. Two holders arriving together must not both be granted
//! what is free, and row locks on the share table cannot stop that because
//! the second holder's row does not exist yet. The account row would, and
//! would also put every claim behind every lease allocation for the account.

use std::collections::HashMap;

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};
use sqlx::Row;

use tollgate_core::{
    AccountId, AccountLimits, AccountStatus, HolderId, LimitScope, LimitShare, RateShare,
};
use tollgate_store::{
    AllocateError, HeldShare, RateDemand, ShareAllocator, ShareAnswer, ShareClaim, ShareDemand,
    ShareError, ShareGrant, ShareOutcome, StoreError, overtaken, settle_claim, validate_claims,
};

use super::instant::StoredInstant;
use super::{
    PostgresStore, decode_account_limits, decode_limits_revision, decode_status,
    finish_transaction, id_bytes, storage, stored_id,
};

/// The advisory lock class for share claims: the first half of the two-key
/// form, so these locks cannot collide with a single-key lock such as the
/// migrator's.
const SHARE_LOCK_CLASS: i32 = 0x746c_6773; // "tlgs"

/// The second half: the account's low bits. Two accounts that collide merely
/// take turns.
fn share_lock_key(account: AccountId) -> i32 {
    account.0 as u32 as i32
}

fn amount(value: u64, what: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError(format!("{what} exceeds i64 range")))
}

fn stored_amount(value: i64, what: &str) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError(format!("{what} is negative in storage: {value}")))
}

fn stored_ceiling(value: i64) -> Result<u32, StoreError> {
    u32::try_from(value)
        .map_err(|_| StoreError(format!("stored concurrency share is out of range: {value}")))
}

/// One share row, decoded.
fn decode_share(
    row: &sqlx::postgres::PgRow,
) -> Result<(AccountId, HeldShare, Timestamp), StoreError> {
    let account = AccountId(stored_id(row.get::<&[u8], _>(0), "share account_id")?);
    let mut held = HeldShare {
        holder: HolderId(stored_id(row.get::<&[u8], _>(1), "share holder_id")?),
        limits_revision: decode_limits_revision(row.get(2))?,
        sequence: stored_amount(row.get(14), "claim_sequence")?,
        granted: LimitShare {
            requests: RateShare::recorded(
                stored_amount(row.get(3), "request_rate")?,
                stored_amount(row.get(4), "request_burst")?,
            ),
            weighted: RateShare::recorded(
                stored_amount(row.get(5), "weighted_rate")?,
                stored_amount(row.get(6), "weighted_burst")?,
            ),
            concurrency: stored_ceiling(row.get(7))?,
        },
        demand: ShareDemand {
            rates_256: None,
            requests: stored_amount(row.get(8), "demand_requests")?,
            weighted: stored_amount(row.get(9), "demand_weighted")?,
            weighted_needed: stored_amount(row.get(10), "demand_weighted_needed")?,
            concurrency: stored_amount(row.get(11), "demand_concurrency")?,
        },
    };
    if row.get::<Option<i64>, _>(16) == Some(row.get(14)) {
        let exact = |index: usize, whole: RateShare| -> Result<RateShare, StoreError> {
            let ticks = stored_amount(row.try_get(index).map_err(storage)?, "share ticks")?;
            let share = RateShare::from_ticks(ticks, whole.burst());
            if share.rate() != whole.rate() {
                return Err(StoreError("share ticks disagree with rate ceiling".into()));
            }
            Ok(share)
        };
        held.granted.requests = exact(17, held.granted.requests)?;
        held.granted.weighted = exact(18, held.granted.weighted)?;
        held.demand.rates_256 = Some(RateDemand {
            requests: stored_amount(row.try_get(19).map_err(storage)?, "request demand ticks")?,
            weighted: stored_amount(row.try_get(20).map_err(storage)?, "weighted demand ticks")?,
        });
    }
    let expires_at = StoredInstant {
        micros: row.get(12),
        submicro_nanos: row.get(13),
    }
    .timestamp()?;
    Ok((account, held, expires_at))
}

impl PostgresStore {
    async fn claim_shares_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
        holder: HolderId,
        claims: &[ShareClaim],
        expires_at: Timestamp,
        now: Timestamp,
    ) -> Result<Vec<ShareOutcome>, ShareError> {
        let accounts: Vec<Vec<u8>> = claims
            .iter()
            .map(|claim| id_bytes(claim.account.0))
            .collect();

        // Lock every claimed account, in key order so two batches sharing
        // accounts cannot wait on each other in a cycle.
        let mut keys: Vec<i32> = claims
            .iter()
            .map(|claim| share_lock_key(claim.account))
            .collect();
        keys.sort_unstable();
        keys.dedup();
        sqlx::query(
            "SELECT pg_advisory_xact_lock($1, key)
             FROM (SELECT key FROM UNNEST($2::integer[]) AS wanted(key) ORDER BY key) AS ordered",
        )
        .bind(SHARE_LOCK_CLASS)
        .bind(&keys)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;

        // The dead leave, on every account: holders that came and went must
        // leave nothing behind. A row is dead once its exact expiry is at or
        // before the cutoff; comparing whole microseconds drops no row early.
        if let Some(cutoff) = self.policy.reclaim_cutoff(now) {
            sqlx::query("DELETE FROM tollgate_limit_shares WHERE expires_at_us < $1")
                .bind(StoredInstant::from(cutoff).micros)
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
        }

        let mut limits: HashMap<AccountId, (AccountLimits, u32)> = HashMap::new();
        for row in sqlx::query(
            "SELECT account_id, status, account_limits, limits_revision
             FROM tollgate_accounts WHERE account_id = ANY($1::bytea[])",
        )
        .bind(&accounts)
        .fetch_all(&mut **tx)
        .await
        .map_err(storage)?
        {
            let account = AccountId(stored_id(row.get::<&[u8], _>(0), "account_id")?);
            if decode_status(row.get::<String, _>(1))? == AccountStatus::Closed {
                continue;
            }
            let Some(stated) = row
                .get::<Option<serde_json::Value>, _>(2)
                .map(decode_account_limits)
                .transpose()?
            else {
                continue;
            };
            if stated.scope() == LimitScope::Fleet {
                limits.insert(account, (stated, decode_limits_revision(row.get(3))?));
            }
        }

        // The common case is a batch at one fresh sequence. Avoid
        // transferring or decoding any JSON on that path.
        let first_sequence = claims.iter().map(|claim| claim.sequence).min().unwrap_or(0);
        let mut answers = HashMap::new();
        let mut held: HashMap<AccountId, Vec<(HeldShare, Timestamp)>> = HashMap::new();
        for row in sqlx::query(
            "SELECT account_id, holder_id, limits_revision, request_rate, request_burst,
                    weighted_rate, weighted_burst, concurrency, demand_requests,
                    demand_weighted, demand_weighted_needed, demand_concurrency,
                    expires_at_us, expires_at_submicro_ns, claim_sequence,
                    CASE WHEN holder_id = $2 AND answer_sequence = claim_sequence
                              AND claim_sequence >= $3 THEN answer END,
                    rate_sequence, request_ticks, weighted_ticks,
                    demand_request_ticks, demand_weighted_ticks
             FROM tollgate_limit_shares WHERE account_id = ANY($1::bytea[])",
        )
        .bind(&accounts)
        .bind(id_bytes(holder.0))
        .bind(i64::try_from(first_sequence).unwrap_or(i64::MAX))
        .fetch_all(&mut **tx)
        .await
        .map_err(storage)?
        {
            let (account, share, expires_at) = decode_share(&row)?;
            if let Some(answer) = row
                .try_get::<Option<sqlx::types::Json<ShareGrant>>, _>(15)
                .map_err(storage)?
            {
                answers.insert(account, answer.0);
            }
            held.entry(account).or_default().push((share, expires_at));
        }
        let cutoff = self.policy.reclaim_cutoff(now);

        let mut outcomes = Vec::with_capacity(claims.len());
        let mut forgotten = Vec::new();
        let mut recorded: Vec<HeldShare> = Vec::new();
        let mut recorded_accounts = Vec::new();
        let mut recorded_answers = Vec::new();
        for claim in claims {
            let Some(&(stated, revision)) = limits.get(&claim.account) else {
                forgotten.push(id_bytes(claim.account.0));
                outcomes.push(ShareOutcome {
                    account: claim.account,
                    answer: ShareAnswer::Unshared,
                });
                continue;
            };
            let records = held.remove(&claim.account).unwrap_or_default();
            let mut own = None;
            let mut others = Vec::with_capacity(records.len());
            for (share, share_expires_at) in records {
                // The sweep above compares whole microseconds; the exact
                // comparison here is the one the reference backend makes.
                if cutoff.is_some_and(|cutoff| share_expires_at <= cutoff) {
                    continue;
                }
                if share.holder == holder {
                    own = Some((share, share_expires_at));
                } else {
                    others.push(share.as_of(share_expires_at, now));
                }
            }
            if let Some((_, expiry)) = own.filter(|(record, _)| overtaken(record, claim)) {
                let standing = answers
                    .remove(&claim.account)
                    .filter(|answer| answer.expires_at == expiry)
                    .ok_or_else(|| {
                        StoreError(
                            "share answer unavailable for replay, send a fresh sequence".into(),
                        )
                    })?;
                outcomes.push(ShareOutcome {
                    account: claim.account,
                    answer: ShareAnswer::Granted(standing),
                });
                continue;
            }
            let own = own.map(|(own, _)| own);
            let settled = settle_claim(stated, revision, holder, own.as_ref(), &others, claim);
            recorded.push(settled.held);
            recorded_accounts.push(id_bytes(claim.account.0));
            let grant = ShareGrant {
                limits_revision: revision,
                share: settled.share,
                pending: settled.pending,
                expires_at,
            };
            recorded_answers.push(sqlx::types::Json(grant));
            outcomes.push(ShareOutcome {
                account: claim.account,
                answer: ShareAnswer::Granted(grant),
            });
        }

        if !forgotten.is_empty() {
            sqlx::query(
                "DELETE FROM tollgate_limit_shares
                 WHERE holder_id = $1 AND account_id = ANY($2::bytea[])",
            )
            .bind(id_bytes(holder.0))
            .bind(&forgotten)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        }
        if !recorded.is_empty() {
            let column = |read: fn(&HeldShare) -> u64, what: &'static str| {
                recorded
                    .iter()
                    .map(|share| amount(read(share), what))
                    .collect::<Result<Vec<i64>, StoreError>>()
            };
            let stored = StoredInstant::from(expires_at);
            sqlx::query(
                "INSERT INTO tollgate_limit_shares
                     (account_id, holder_id, limits_revision, request_rate, request_burst,
                      weighted_rate, weighted_burst, concurrency, demand_requests,
                      demand_weighted, demand_weighted_needed, demand_concurrency,
                      expires_at_us, expires_at_submicro_ns, claim_sequence, answer_sequence, answer,
                      rate_sequence, request_ticks, weighted_ticks, demand_request_ticks, demand_weighted_ticks)
                 SELECT account_id, $1, limits_revision, request_rate, request_burst,
                        weighted_rate, weighted_burst, concurrency, demand_requests,
                        demand_weighted, demand_weighted_needed, demand_concurrency, $2, $3,
                        claim_sequence, claim_sequence, answer,
                        CASE WHEN fractional THEN claim_sequence END, request_ticks, weighted_ticks,
                        demand_request_ticks, demand_weighted_ticks
                 FROM UNNEST($4::bytea[], $5::bigint[], $6::bigint[], $7::bigint[], $8::bigint[],
                             $9::bigint[], $10::bigint[], $11::bigint[], $12::bigint[],
                             $13::bigint[], $14::bigint[], $15::bigint[], $16::jsonb[],
                             $17::bool[], $18::bigint[], $19::bigint[], $20::bigint[], $21::bigint[])
                      AS claimed(account_id, limits_revision, request_rate, request_burst,
                                 weighted_rate, weighted_burst, concurrency, demand_requests,
                                 demand_weighted, demand_weighted_needed, demand_concurrency,
                                 claim_sequence, answer, fractional, request_ticks, weighted_ticks,
                                 demand_request_ticks, demand_weighted_ticks)
                 ON CONFLICT (account_id, holder_id) DO UPDATE SET
                     limits_revision = EXCLUDED.limits_revision,
                     request_rate = EXCLUDED.request_rate,
                     request_burst = EXCLUDED.request_burst,
                     weighted_rate = EXCLUDED.weighted_rate,
                     weighted_burst = EXCLUDED.weighted_burst,
                     concurrency = EXCLUDED.concurrency,
                     demand_requests = EXCLUDED.demand_requests,
                     demand_weighted = EXCLUDED.demand_weighted,
                     demand_weighted_needed = EXCLUDED.demand_weighted_needed,
                     demand_concurrency = EXCLUDED.demand_concurrency,
                     expires_at_us = EXCLUDED.expires_at_us,
                     expires_at_submicro_ns = EXCLUDED.expires_at_submicro_ns,
                     claim_sequence = EXCLUDED.claim_sequence,
                     answer_sequence = EXCLUDED.answer_sequence, answer = EXCLUDED.answer,
                     rate_sequence = EXCLUDED.rate_sequence,
                     request_ticks = EXCLUDED.request_ticks, weighted_ticks = EXCLUDED.weighted_ticks,
                     demand_request_ticks = EXCLUDED.demand_request_ticks,
                     demand_weighted_ticks = EXCLUDED.demand_weighted_ticks",
            )
            .bind(id_bytes(holder.0))
            .bind(stored.micros)
            .bind(stored.submicro_nanos)
            .bind(&recorded_accounts)
            .bind(column(
                |share| u64::from(share.limits_revision),
                "limits_revision",
            )?)
            .bind(column(
                |share| share.granted.requests.rate(),
                "request_rate",
            )?)
            .bind(column(
                |share| share.granted.requests.burst(),
                "request_burst",
            )?)
            .bind(column(
                |share| share.granted.weighted.rate(),
                "weighted_rate",
            )?)
            .bind(column(
                |share| share.granted.weighted.burst(),
                "weighted_burst",
            )?)
            .bind(column(
                |share| u64::from(share.granted.concurrency),
                "concurrency",
            )?)
            .bind(column(|share| share.demand.requests, "demand_requests")?)
            .bind(column(|share| share.demand.weighted, "demand_weighted")?)
            .bind(column(
                |share| share.demand.weighted_needed,
                "demand_weighted_needed",
            )?)
            .bind(column(
                |share| share.demand.concurrency,
                "demand_concurrency",
            )?)
            .bind(column(|share| share.sequence, "claim_sequence")?)
            .bind(&recorded_answers)
            .bind(recorded.iter().map(|s| s.demand.rates_256.is_some()).collect::<Vec<_>>())
            .bind(column(|s| s.granted.requests.ticks(), "request_ticks")?)
            .bind(column(|s| s.granted.weighted.ticks(), "weighted_ticks")?)
            .bind(column(|s| s.demand.rates_256.unwrap_or_default().requests, "demand_request_ticks")?)
            .bind(column(|s| s.demand.rates_256.unwrap_or_default().weighted, "demand_weighted_ticks")?)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        }
        Ok(outcomes)
    }
}

#[async_trait]
impl ShareAllocator for PostgresStore {
    async fn claim_shares(
        &self,
        holder: HolderId,
        claims: &[ShareClaim],
        ttl: SignedDuration,
        now: Timestamp,
    ) -> Result<Vec<ShareOutcome>, ShareError> {
        validate_claims(claims)?;
        let expires_at = self.grant_expiry(ttl, now).map_err(|error| match error {
            AllocateError::Storage(error) => ShareError::Storage(error),
            _ => ShareError::InvalidTtl,
        })?;
        let mut tx = self.begin_write().await.map_err(storage)?;
        let result = self
            .claim_shares_in_tx(&mut tx, holder, claims, expires_at, now)
            .await;
        finish_transaction(tx, result).await
    }

    async fn release_shares(&self, holder: HolderId) -> Result<(), ShareError> {
        sqlx::query("DELETE FROM tollgate_limit_shares WHERE holder_id = $1")
            .bind(id_bytes(holder.0))
            .execute(&self.pool)
            .await
            .map_err(storage)?;
        Ok(())
    }
}

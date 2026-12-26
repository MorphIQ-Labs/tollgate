//! Opt-in PostgreSQL fixture operations (`test-support` feature).
//!
//! These helpers mutate a database: reset destroys ledger data, and plan
//! inspection runs ANALYZE. Use only an isolated disposable test database.
//! Normal consumers do not enable this feature; in-repository integration
//! tests opt in through dev-dependencies.

use sqlx::{AssertSqlSafe, Row};
use tollgate_core::AccountId;
use tollgate_store::StoreError;

use crate::{
    ACTIVE_LEASE_SUM_SQL, DUE_PERIODS_SQL, PostgresStore, RECLAIM_DUE_LEASES, id_bytes,
    instant::StoredInstant, storage,
};

/// Return a whole grant while holding the fixture's lock on the lease table.
/// This lets a concurrent account read straddle a real settlement transaction.
pub async fn release_unspent_in_tx(
    store: &PostgresStore,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    grant: &tollgate_core::LeaseGrant,
    now: jiff::Timestamp,
) -> Result<(), tollgate_store::AllocateError> {
    store
        .release_in_tx(tx, grant.lease_id, grant.fencing_token, grant.units, now)
        .await
        .map(|_| ())
}

/// The plan PostgreSQL chooses for the active-lease sum inside
/// [`PostgresStore::conservation`] — the query migration 0005's partial index
/// exists to serve (GL-12).
///
/// Whether an index is *used* is a claim only the planner can settle, and
/// this explains the same query string `conservation` runs rather than one
/// a test wrote: a hand-copied query would keep reporting an index scan
/// long after the real predicate had drifted away from the index.
///
/// Statistics are refreshed first. `TRUNCATE` resets `reltuples` to zero
/// and autoanalyze runs on its own schedule, so a plan chosen immediately
/// after a load would describe an empty table rather than a real one.
pub async fn explain_active_lease_sum(
    store: &PostgresStore,
    account: AccountId,
) -> Result<String, StoreError> {
    sqlx::raw_sql("ANALYZE tollgate_leases")
        .execute(&store.pool)
        .await
        .map_err(storage)?;
    let rows = sqlx::query(explain(ACTIVE_LEASE_SUM_SQL))
        .bind(id_bytes(account.0))
        .fetch_all(&store.pool)
        .await
        .map_err(storage)?;
    Ok(rows
        .iter()
        .map(|row| row.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// The plan PostgreSQL chooses for the expiry sweep's selection inside
/// `reclaim_expired_batch` (GL-65).
///
/// The property worth pinning is not "an index is used" — the predicate always
/// matched `tollgate_leases_expiry`. It is that the `LIMIT` can *stop* the
/// walk: under an `ORDER BY` the index cannot answer, the planner reads every
/// expired row and sorts it before taking a page, so each bounded batch costs
/// the whole backlog. A `Sort` node above the scan is that defect, which is
/// why the caller asserts on its absence.
///
/// Statistics are refreshed first, for the reason
/// [`explain_active_lease_sum`] gives.
pub async fn explain_reclaim_due_leases(
    store: &PostgresStore,
    cutoff: jiff::Timestamp,
    limit: i64,
) -> Result<String, StoreError> {
    let cutoff = StoredInstant::from(cutoff);
    sqlx::raw_sql("ANALYZE tollgate_leases")
        .execute(&store.pool)
        .await
        .map_err(storage)?;
    let rows = sqlx::query(explain(RECLAIM_DUE_LEASES.all))
        .bind(cutoff.micros)
        .bind(cutoff.submicro_nanos)
        .bind(limit)
        .fetch_all(&store.pool)
        .await
        .map_err(storage)?;
    Ok(plan_text(&rows))
}

/// The plan PostgreSQL chooses for the rollover sweep's selection inside
/// `roll_due_periods` — GL-65's sibling, and the same property: the bounded page
/// must be an index-range stop rather than a sort of every account whose
/// boundary has passed.
pub async fn explain_due_periods(
    store: &PostgresStore,
    period: &str,
    boundary_us: i64,
    limit: i64,
) -> Result<String, StoreError> {
    sqlx::raw_sql("ANALYZE tollgate_accounts")
        .execute(&store.pool)
        .await
        .map_err(storage)?;
    let rows = sqlx::query(explain(DUE_PERIODS_SQL))
        .bind(period)
        .bind(boundary_us)
        .bind(limit)
        .fetch_all(&store.pool)
        .await
        .map_err(storage)?;
    Ok(plan_text(&rows))
}

/// `EXPLAIN` over one of this crate's own statements. Taking `&'static str`
/// keeps run-time text out of the one dynamic statement here.
fn explain(statement: &'static str) -> AssertSqlSafe<String> {
    AssertSqlSafe(format!("EXPLAIN {statement}"))
}

fn plan_text(rows: &[sqlx::postgres::PgRow]) -> String {
    rows.iter()
        .map(|row| row.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Delete all account, lease, snapshot, credential and usage rows, including
/// dependent rows removed by CASCADE. Preserve the schema and migration history,
/// restoring what [`allow_shared_principals`] and
/// [`damage_credential_listing`] removed.
///
/// Destructive: use only on an isolated disposable test database. Never call
/// against a production store or a database another test process is using.
pub async fn truncate_all(store: &PostgresStore) -> Result<(), StoreError> {
    sqlx::raw_sql(
        "TRUNCATE tollgate_credential_keys, tollgate_usage_credits, tollgate_usage_events, \
         tollgate_leases, tollgate_snapshots, tollgate_accounts CASCADE",
    )
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    sqlx::raw_sql(
        "ALTER TABLE tollgate_credential_keys
             ALTER COLUMN not_after_is_lower_bound SET NOT NULL;
         DO $$ BEGIN
             IF NOT EXISTS (SELECT 1 FROM pg_constraint
                 WHERE conrelid = 'tollgate_credential_keys'::regclass
                   AND conname = 'tollgate_credential_keys_principal_key') THEN
                 ALTER TABLE tollgate_credential_keys
                     ADD CONSTRAINT tollgate_credential_keys_principal_key UNIQUE (principal);
             END IF;
         END $$",
    )
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    Ok(())
}

/// Make every wait for a held row last far longer than a test takes to act on
/// it, so that releasing the row mid-wait does not race the bound. Call it on a
/// store that nothing else holds yet.
///
/// # Panics
///
/// If the handle has been cloned.
pub fn wait_patiently(store: &mut std::sync::Arc<PostgresStore>) {
    let store = std::sync::Arc::get_mut(store).expect("a store not yet shared");
    store.waits = crate::HeldRowWaits {
        row: std::time::Duration::from_secs(60),
        queue: std::time::Duration::from_secs(90),
    };
}

/// Leave a call no time to queue for a held row, so that only what its
/// set-wise statements take is done. Call it on a store that nothing else holds
/// yet.
///
/// # Panics
///
/// If the handle has been cloned.
pub fn queue_nothing(store: &mut std::sync::Arc<PostgresStore>) {
    let store = std::sync::Arc::get_mut(store).expect("a store not yet shared");
    store.waits.queue = std::time::Duration::ZERO;
}

/// The statement that bounds a background pass's waits: it sets the timeout
/// named by `$1` to `$2` milliseconds for the transaction, unless a shorter one
/// is already in force. Exposed so a test drives the store's own statement.
pub const TIGHTEN_TIMEOUT: &str = crate::TIGHTEN_TIMEOUT_SQL;

/// The statements [`KeyDirectory::insert_key_within`] serialises with, exposed
/// so a test can demonstrate the race the lock prevents by driving the same
/// SQL rather than a copy of it (GL-121).
///
/// [`KeyDirectory::insert_key_within`]: tollgate_store::KeyDirectory::insert_key_within
pub mod issuance_sql {
    /// Takes the account row; the statement whose absence is the race.
    pub const ACCOUNT_LOCK: &str = crate::ACCOUNT_LOCK_SQL;
    /// Counts the credentials that can still authenticate.
    pub const LIVE_KEY_COUNT: &str = crate::LIVE_KEY_COUNT_SQL;
}

/// The store's pool, for a test that must hold two transactions open at once.
#[must_use]
pub fn pool(store: &PostgresStore) -> sqlx::PgPool {
    store.pool.clone()
}

/// Let two credentials state one principal, which only a database that has lost
/// its unique constraint allows. [`truncate_all`] restores it.
pub async fn allow_shared_principals(store: &PostgresStore) -> Result<(), StoreError> {
    sqlx::query(
        "ALTER TABLE tollgate_credential_keys
         DROP CONSTRAINT IF EXISTS tollgate_credential_keys_principal_key",
    )
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    Ok(())
}

/// Overwrite a stored credential's digest and principal with those of `from`,
/// as a copied row would. Needs [`allow_shared_principals`].
pub async fn copy_credential_identity(
    store: &PostgresStore,
    key: tollgate_core::KeyId,
    from: tollgate_core::KeyId,
) -> Result<(), StoreError> {
    let changed = sqlx::query(
        "UPDATE tollgate_credential_keys AS target
         SET principal = source.principal, digest = source.digest
         FROM tollgate_credential_keys AS source
         WHERE target.key_id = $1 AND source.key_id = $2",
    )
    .bind(id_bytes(key.0))
    .bind(id_bytes(from.0))
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError("no credential to damage".into()));
    }
    Ok(())
}

/// Leave a credential's metadata unreadable, with a NULL only a database that
/// has lost the column's constraint holds. [`truncate_all`] restores it.
pub async fn damage_credential_listing(
    store: &PostgresStore,
    key: tollgate_core::KeyId,
) -> Result<(), StoreError> {
    sqlx::query(
        "ALTER TABLE tollgate_credential_keys
         ALTER COLUMN not_after_is_lower_bound DROP NOT NULL",
    )
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    let changed = sqlx::query(
        "UPDATE tollgate_credential_keys SET not_after_is_lower_bound = NULL WHERE key_id = $1",
    )
    .bind(id_bytes(key.0))
    .execute(&store.pool)
    .await
    .map_err(storage)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError("no credential to damage".into()));
    }
    Ok(())
}

/// Rewrite a stored credential's principal, as damage to its row would. No API
/// stores such a record; tests of the readers plant one.
pub async fn damage_credential_principal(
    store: &PostgresStore,
    key: tollgate_core::KeyId,
    principal: tollgate_core::Principal,
) -> Result<(), StoreError> {
    let changed =
        sqlx::query("UPDATE tollgate_credential_keys SET principal = $2 WHERE key_id = $1")
            .bind(id_bytes(key.0))
            .bind(id_bytes(principal.0))
            .execute(&store.pool)
            .await
            .map_err(storage)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError("no credential to damage".into()));
    }
    Ok(())
}

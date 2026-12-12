//! Migrations 0031 and 0034: which existing provisioned accounts they hold.
use std::borrow::Cow;

use sqlx::{Connection, PgConnection, migrate::Migrator};
use tollgate_core::{AccountId, CapacityClass};
use tollgate_store::{AdminStore, GrantPolicy, SetStatusError};
use tollgate_store_postgres::PostgresStore;

// Old migrations build indexes concurrently: their database-wide advisory
// lock and snapshot waits require serialization even for separate schemas.
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn catalogue(through: i64) -> Migrator {
    let mut migrations = sqlx::migrate!("./migrations");
    migrations.migrations = Cow::Owned(
        migrations
            .iter()
            .filter(|m| m.version <= through)
            .cloned()
            .collect(),
    );
    migrations
}

async fn insert(connection: &mut PgConnection, account: AccountId, origin: &str, class: &str) {
    // The column list a binary predating 0031 writes.
    sqlx::query(
        "INSERT INTO tollgate_accounts
         (account_id, balance, deposited, status, capacity_class, next_fence,
          usage_recorded, settlement_loss, overage_recorded, origin, status_set_by)
         VALUES ($1, 0, 0, 'Active', $3, 1, 0, 0, 0, $2, $2)",
    )
    .bind(account.0.to_be_bytes().to_vec())
    .bind(origin)
    .bind(class)
    .execute(connection)
    .await
    .unwrap();
}

async fn credential(connection: &mut PgConnection, principal: u128, account: AccountId) {
    let mut digest = [0xc1; 32];
    digest[..16].copy_from_slice(&principal.to_be_bytes());
    sqlx::query(
        "INSERT INTO tollgate_credential_keys
         (key_id, account_id, principal, digest, not_after_is_lower_bound)
         VALUES ($1, $2, $1, $3, FALSE)",
    )
    .bind(principal.to_be_bytes().to_vec())
    .bind(account.0.to_be_bytes().to_vec())
    .bind(digest.to_vec())
    .execute(connection)
    .await
    .unwrap();
}

/// A stored policy for `principal`, stating its credential as `key_id` if
/// `bound`, as the credential's routes always do.
async fn snapshot(
    connection: &mut PgConnection,
    principal: u128,
    account: AccountId,
    mode: &str,
    bound: bool,
) {
    // The document's mode as the store writes it, not as this test spells it.
    let mode = match mode {
        "Elastic" => serde_json::to_value(tollgate_core::EnforcementMode::Elastic {
            overage_cap: tollgate_core::CostUnits(5),
        }),
        _ => serde_json::to_value(tollgate_core::EnforcementMode::Strict),
    }
    .unwrap();
    let key_id = bound.then_some(principal);
    let document =
        serde_json::json!({"account_id": account.0, "key_id": key_id, "enforcement_mode": mode});
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 1, $2, FALSE)",
    )
    .bind(principal.to_be_bytes().to_vec())
    .bind(document)
    .execute(connection)
    .await
    .unwrap();
}

/// Existing rows: nothing is held but what only an operator can have set, a
/// provisioner's account at `Assured` (a provisioner could set only
/// `BestEffort` before #186) and one with a credential whose policy is
/// `Elastic`, names another account or states no `key_id` (a provisioner
/// publishes only `Strict`, for its credential's account, through its route).
/// A policy with no credential holds nothing:
/// no provisioner writes through it. Rows a server predating the migration
/// inserts afterwards are held by nothing, which is what such a server
/// enforces.
#[tokio::test]
async fn existing_holds_are_attributed_and_older_writers_hold_nothing() {
    let _guard = DB_LOCK.lock().await;
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return;
    };
    let mut connection = PgConnection::connect(&url)
        .await
        .expect("connect to test database");
    let schema = format!("tollgate_operator_holds_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    catalogue(30).run(&mut connection).await.unwrap();

    let operators = AccountId(1);
    let promoted = AccountId(2);
    let provisioned = AccountId(3);
    let elastic = AccountId(4);
    let strict = AccountId(5);
    let renamed = AccountId(7);
    let uncredentialed = AccountId(8);
    let unbound = AccountId(9);
    insert(&mut connection, operators, "Operator", "Assured").await;
    insert(&mut connection, promoted, "Provisioner", "Assured").await;
    insert(&mut connection, provisioned, "Provisioner", "BestEffort").await;
    insert(&mut connection, elastic, "Provisioner", "BestEffort").await;
    insert(&mut connection, strict, "Provisioner", "BestEffort").await;
    insert(&mut connection, renamed, "Provisioner", "BestEffort").await;
    insert(&mut connection, uncredentialed, "Provisioner", "BestEffort").await;
    insert(&mut connection, unbound, "Provisioner", "BestEffort").await;
    credential(&mut connection, 104, elastic).await;
    snapshot(&mut connection, 104, elastic, "Elastic", true).await;
    credential(&mut connection, 105, strict).await;
    snapshot(&mut connection, 105, strict, "Strict", true).await;
    // `renamed`'s credential, its policy published under `strict`.
    credential(&mut connection, 107, renamed).await;
    snapshot(&mut connection, 107, strict, "Strict", true).await;
    snapshot(&mut connection, 108, uncredentialed, "Elastic", false).await;
    // `unbound`'s credential, its `Strict` policy published by principal.
    credential(&mut connection, 109, unbound).await;
    snapshot(&mut connection, 109, unbound, "Strict", false).await;
    catalogue(31).run(&mut connection).await.unwrap();
    let later = AccountId(6);
    insert(&mut connection, later, "Provisioner", "Assured").await;

    for (account, class, budget, policy) in [
        (operators, false, false, false),
        (promoted, true, false, false),
        (provisioned, false, false, false),
        (elastic, false, false, true),
        (strict, false, false, false),
        (renamed, false, false, true),
        (uncredentialed, false, false, false),
        (unbound, false, false, true),
        (later, false, false, false),
    ] {
        let held: (bool, bool, bool) = sqlx::query_as(
            "SELECT capacity_class_held, budget_held, key_policy_held
             FROM tollgate_accounts WHERE account_id = $1",
        )
        .bind(account.0.to_be_bytes().to_vec())
        .fetch_one(&mut connection)
        .await
        .unwrap();
        assert_eq!(held, (class, budget, policy), "{account}");
    }

    let separator = if url.contains('?') { '&' } else { '?' };
    let schema_url = format!("{url}{separator}options=-csearch_path%3D{schema}");
    let store = PostgresStore::connect(&schema_url, GrantPolicy::default())
        .await
        .unwrap();
    // The rows have no recorded creator, so the scope owns unattributed
    // accounts (#187).
    let scope = tollgate_store::ProvisionerScope::new(
        tollgate_store::ProvisionerIdentity::new("signup-service").unwrap(),
        true,
    );
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            promoted,
            CapacityClass::BestEffort,
            &scope
        )
        .await
        .unwrap_err(),
        SetStatusError::OperatorHold,
        "a promotion only an operator could have made holds"
    );
    AdminStore::set_provisioned_capacity_class(&*store, later, CapacityClass::BestEffort, &scope)
        .await
        .expect("an account an older binary created is held by nothing");

    drop(store);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

#[tokio::test]
async fn limits_backfill_holds_only_provable_operator_changes() {
    let _guard = DB_LOCK.lock().await;
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return;
    };
    let mut connection = PgConnection::connect(&url)
        .await
        .expect("connect to test database");
    let schema = format!("tollgate_limits_hold_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    catalogue(33).run(&mut connection).await.unwrap();

    let limits = tollgate_core::ResolvedLimits::new(1)
        .with_weighted_rate(10, 20)
        .account_limits();
    let rows = [
        // No limits yet: nothing to hold.
        (AccountId(1), "Provisioner", 0, false),
        // Limits at revision one and no snapshot ever stored: no publication
        // or adoption can have set them, so an operator did.
        (AccountId(2), "Provisioner", 1, true),
        // Above revision one only an operator could have changed them.
        (AccountId(3), "Provisioner", 2, true),
        (AccountId(4), "Operator", 2, false),
        // Revision one with a stored snapshot: indistinguishable from a
        // provisioner's first bind, so unheld (documented in the migration).
        (AccountId(5), "Provisioner", 1, false),
    ];
    for (account, origin, revision, _) in rows {
        insert(&mut connection, account, origin, "BestEffort").await;
        let value = (revision > 0).then(|| serde_json::to_value(limits).unwrap());
        sqlx::query(
            "UPDATE tollgate_accounts SET account_limits = $2, limits_revision = $3
             WHERE account_id = $1",
        )
        .bind(account.0.to_be_bytes().to_vec())
        .bind(value)
        .bind(i64::from(revision))
        .execute(&mut connection)
        .await
        .unwrap();
    }

    let document = serde_json::json!({"account_id": AccountId(5).0, "key_id": 5});
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 1, $2, FALSE)",
    )
    .bind(5_u128.to_be_bytes().to_vec())
    .bind(document)
    .execute(&mut connection)
    .await
    .unwrap();

    catalogue(34).run(&mut connection).await.unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let schema_url = format!("{url}{separator}options=-csearch_path%3D{schema}");
    let store = PostgresStore::connect(&schema_url, GrantPolicy::default())
        .await
        .unwrap();
    let scope = tollgate_store::ProvisionerScope::new(
        tollgate_store::ProvisionerIdentity::new("signup-service").unwrap(),
        true,
    );
    for (account, origin, _, held) in rows {
        let view = AdminStore::account_view(&*store, account)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.limits_held, held, "{account}");
        if origin == "Provisioner" {
            let result = AdminStore::set_provisioned_account_limits(
                &*store,
                account,
                tollgate_core::ResolvedLimits::new(1).account_limits(),
                &scope,
            )
            .await;
            if held {
                assert_eq!(
                    result.unwrap_err(),
                    tollgate_store::SetLimitsError::OperatorHold
                );
            } else {
                result.unwrap();
            }
        }
    }
    drop(store);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

//! Migrations 0031 and 0032 (#186): which authority set each existing
//! account's capacity class and budget schedule, and wrote each existing
//! snapshot; the rules for rows a binary predating the columns inserts; and
//! that a row stating its author, as a data-only restore replays it, keeps it.
use std::borrow::Cow;

use sqlx::{Connection, PgConnection, migrate::Migrator};
use tollgate_core::{AccountId, CapacityClass};
use tollgate_store::{AdminAuthority, AdminStore, GrantPolicy, SetStatusError};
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

/// Existing rows: an operator's account and a provisioner's `Assured` one,
/// which only an operator could have promoted before #186, are the
/// operator's; a provisioner's `BestEffort` one, the class it was created
/// with, is the provisioner's. After the migration, a row inserted without the
/// column, as a server predating it writes, records its creator as the class
/// author, so a rolling upgrade never pins a provisioner's new account.
#[tokio::test]
async fn existing_classes_are_attributed_and_older_writers_record_their_creator() {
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
    let schema = format!("tollgate_class_authority_{}", uuid::Uuid::new_v4().simple());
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
    insert(&mut connection, operators, "Operator", "BestEffort").await;
    insert(&mut connection, promoted, "Provisioner", "Assured").await;
    insert(&mut connection, provisioned, "Provisioner", "BestEffort").await;
    catalogue(31).run(&mut connection).await.unwrap();
    let older_writer = AccountId(4);
    insert(&mut connection, older_writer, "Provisioner", "BestEffort").await;
    let older_operator = AccountId(5);
    insert(&mut connection, older_operator, "Operator", "Assured").await;

    let separator = if url.contains('?') { '&' } else { '?' };
    let schema_url = format!("{url}{separator}options=-csearch_path%3D{schema}");
    let store = PostgresStore::connect(&schema_url, GrantPolicy::default())
        .await
        .unwrap();
    for (account, expected) in [
        (operators, AdminAuthority::Operator),
        (promoted, AdminAuthority::Operator),
        (provisioned, AdminAuthority::Provisioner),
        (older_writer, AdminAuthority::Provisioner),
        (older_operator, AdminAuthority::Operator),
    ] {
        let view = AdminStore::account_view(&*store, account)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.capacity_class_set_by, expected, "{account}");
    }
    assert_eq!(
        AdminStore::set_provisioned_capacity_class(
            &*store,
            promoted,
            CapacityClass::BestEffort,
            &signup_scope()
        )
        .await
        .unwrap_err(),
        SetStatusError::OperatorHold,
        "a promotion only an operator could have made holds"
    );
    AdminStore::set_provisioned_capacity_class(
        &*store,
        older_writer,
        CapacityClass::Assured,
        &signup_scope(),
    )
    .await
    .expect("an account an older binary created stays its provisioner's to classify");

    drop(store);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

async fn schema(url: &str) -> (PgConnection, String, String) {
    let mut connection = PgConnection::connect(url)
        .await
        .expect("connect to test database");
    let schema = format!("tollgate_operator_holds_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let schema_url = format!("{url}{separator}options=-csearch_path%3D{schema}");
    (connection, schema, schema_url)
}

async fn credential(connection: &mut PgConnection, key: u128, account: AccountId) {
    let principal = (key + 100).to_be_bytes();
    let mut digest = [0x32; 32];
    digest[..16].copy_from_slice(&principal);
    sqlx::query(
        "INSERT INTO tollgate_credential_keys
         (key_id, account_id, principal, digest, not_after_is_lower_bound)
         VALUES ($1, $2, $3, $4, FALSE)",
    )
    .bind(key.to_be_bytes().to_vec())
    .bind(account.0.to_be_bytes().to_vec())
    .bind(principal.to_vec())
    .bind(digest.to_vec())
    .execute(connection)
    .await
    .unwrap();
}

async fn snapshot_row(connection: &mut PgConnection, key: u128) {
    // The column list a binary predating 0032 writes.
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
         VALUES ($1, 1, '{}'::jsonb, FALSE)",
    )
    .bind((key + 100).to_be_bytes().to_vec())
    .execute(connection)
    .await
    .unwrap();
}

async fn author(connection: &mut PgConnection, sql: &str, id: Vec<u8>) -> String {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .bind(id)
        .fetch_one(connection)
        .await
        .unwrap()
}

/// Existing rows: an operator's account's schedule, and a snapshot of any
/// principal that is not a provisioner's account's credential, are the
/// operator's; a provisioner's account's schedule and its credentials'
/// snapshots are the provisioner's. After the migration, rows a server
/// predating it inserts take the same readings, so a rolling upgrade neither
/// pins a provisioner's account or policy to operators nor hands it an
/// operator's.
#[tokio::test]
async fn existing_budgets_and_snapshots_are_attributed_and_older_writers_take_the_same_reading() {
    let _guard = DB_LOCK.lock().await;
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return;
    };
    let (mut connection, schema, _) = schema(&url).await;
    catalogue(31).run(&mut connection).await.unwrap();
    let operators = AccountId(1);
    let provisioned = AccountId(2);
    insert(&mut connection, operators, "Operator", "Assured").await;
    insert(&mut connection, provisioned, "Provisioner", "BestEffort").await;
    credential(&mut connection, 1, operators).await;
    credential(&mut connection, 2, provisioned).await;
    snapshot_row(&mut connection, 1).await;
    snapshot_row(&mut connection, 2).await;
    // A principal no credential names, as an operator's principal route writes.
    snapshot_row(&mut connection, 9).await;
    catalogue(32).run(&mut connection).await.unwrap();
    let later_operators = AccountId(3);
    let later_provisioned = AccountId(4);
    insert(&mut connection, later_operators, "Operator", "Assured").await;
    insert(
        &mut connection,
        later_provisioned,
        "Provisioner",
        "BestEffort",
    )
    .await;
    credential(&mut connection, 3, later_operators).await;
    credential(&mut connection, 4, later_provisioned).await;
    snapshot_row(&mut connection, 3).await;
    snapshot_row(&mut connection, 4).await;
    snapshot_row(&mut connection, 10).await;

    let budget = "SELECT budget_set_by FROM tollgate_accounts WHERE account_id = $1";
    let published = "SELECT published_by FROM tollgate_snapshots WHERE principal = $1";
    for (account, expected) in [
        (operators, "Operator"),
        (provisioned, "Provisioner"),
        (later_operators, "Operator"),
        (later_provisioned, "Provisioner"),
    ] {
        assert_eq!(
            author(&mut connection, budget, account.0.to_be_bytes().to_vec()).await,
            expected,
            "budget of {account}"
        );
    }
    for (key, expected) in [
        (1_u128, "Operator"),
        (2, "Provisioner"),
        (9, "Operator"),
        (3, "Operator"),
        (4, "Provisioner"),
        (10, "Operator"),
    ] {
        assert_eq!(
            author(
                &mut connection,
                published,
                (key + 100).to_be_bytes().to_vec()
            )
            .await,
            expected,
            "snapshot of key {key}"
        );
    }
    // A current binary states the author, which the trigger keeps.
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted, published_by)
         VALUES ($1, 1, '{}'::jsonb, FALSE, 'Operator')",
    )
    .bind(204_u128.to_be_bytes().to_vec())
    .execute(&mut connection)
    .await
    .unwrap();
    assert_eq!(
        author(&mut connection, published, 204_u128.to_be_bytes().to_vec()).await,
        "Operator"
    );

    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

/// The scope these scenarios act with. The rows they insert are written as
/// a binary predating creators writes them, with no recorded creator, so the
/// scope owns unattributed accounts (#187).
fn signup_scope() -> tollgate_store::ProvisionerScope {
    tollgate_store::ProvisionerScope::new(
        tollgate_store::ProvisionerIdentity::new("signup-service").unwrap(),
        true,
    )
}

/// An `Elastic` key policy is an operator's (#186): a provisioner can publish
/// only `Strict` policy, so 0032 gives every existing `Elastic` snapshot of a
/// provisioner's credential to the operator, and a server predating the
/// author column that inserts one records the operator. `Strict` snapshots of
/// the same credentials are the provisioner's.
#[tokio::test]
async fn elastic_snapshots_are_attributed_to_the_operator() {
    let _guard = DB_LOCK.lock().await;
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return;
    };
    // The document's mode as the store writes it, not as this test spells it.
    let elastic = serde_json::json!({
        "enforcement_mode": serde_json::to_value(tollgate_core::EnforcementMode::Elastic {
            overage_cap: tollgate_core::CostUnits(5),
        })
        .unwrap()
    });
    let strict = serde_json::json!({
        "enforcement_mode": serde_json::to_value(tollgate_core::EnforcementMode::Strict).unwrap()
    });
    let (mut connection, schema, _) = schema(&url).await;
    catalogue(31).run(&mut connection).await.unwrap();
    let provisioned = AccountId(2);
    insert(&mut connection, provisioned, "Provisioner", "BestEffort").await;
    for key in [1_u128, 2, 3, 4] {
        credential(&mut connection, key, provisioned).await;
    }
    let row = |key: u128, document: &serde_json::Value| {
        sqlx::query(
            "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted)
             VALUES ($1, 1, $2, FALSE)",
        )
        .bind((key + 100).to_be_bytes().to_vec())
        .bind(document.clone())
    };
    row(1, &elastic).execute(&mut connection).await.unwrap();
    row(2, &strict).execute(&mut connection).await.unwrap();
    catalogue(32).run(&mut connection).await.unwrap();
    row(3, &elastic).execute(&mut connection).await.unwrap();
    row(4, &strict).execute(&mut connection).await.unwrap();

    let published = "SELECT published_by FROM tollgate_snapshots WHERE principal = $1";
    for (key, expected) in [
        (1_u128, "Operator"),
        (2, "Provisioner"),
        (3, "Operator"),
        (4, "Provisioner"),
    ] {
        assert_eq!(
            author(
                &mut connection,
                published,
                (key + 100).to_be_bytes().to_vec()
            )
            .await,
            expected,
            "snapshot of key {key}"
        );
    }

    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

/// A row that states its authors keeps them (#186). A data-only restore
/// replays every row with the authors it was dumped with; triggers that
/// overwrote them would turn each operator hold on a provisioned account into
/// the provisioner's. Only an omitted author is filled.
#[tokio::test]
async fn a_restored_row_keeps_the_authors_it_states() {
    let _guard = DB_LOCK.lock().await;
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return;
    };
    let (mut connection, schema, _) = schema(&url).await;
    catalogue(32).run(&mut connection).await.unwrap();
    let held = AccountId(5);
    sqlx::query(
        "INSERT INTO tollgate_accounts
         (account_id, balance, deposited, status, capacity_class, next_fence,
          usage_recorded, settlement_loss, overage_recorded, origin, status_set_by,
          capacity_class_set_by, budget_set_by)
         VALUES ($1, 0, 0, 'Active', 'BestEffort', 1, 0, 0, 0,
                 'Provisioner', 'Operator', 'Operator', 'Operator')",
    )
    .bind(held.0.to_be_bytes().to_vec())
    .execute(&mut connection)
    .await
    .unwrap();
    credential(&mut connection, 5, held).await;
    sqlx::query(
        "INSERT INTO tollgate_snapshots (principal, generation, snapshot, deleted, published_by)
         VALUES ($1, 1, '{}'::jsonb, TRUE, 'Operator')",
    )
    .bind(105_u128.to_be_bytes().to_vec())
    .execute(&mut connection)
    .await
    .unwrap();
    let id = held.0.to_be_bytes().to_vec();
    for column in ["capacity_class_set_by", "budget_set_by"] {
        assert_eq!(
            author(
                &mut connection,
                &format!("SELECT {column} FROM tollgate_accounts WHERE account_id = $1"),
                id.clone(),
            )
            .await,
            "Operator",
            "{column}"
        );
    }
    assert_eq!(
        author(
            &mut connection,
            "SELECT published_by FROM tollgate_snapshots WHERE principal = $1",
            105_u128.to_be_bytes().to_vec(),
        )
        .await,
        "Operator"
    );

    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
}

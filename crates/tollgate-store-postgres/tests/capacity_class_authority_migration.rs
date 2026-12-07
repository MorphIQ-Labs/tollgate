//! Migration 0031 (#186): which authority set each existing account's
//! capacity class, and the creator rule for rows a binary predating the column
//! inserts.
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
        AdminStore::set_provisioned_capacity_class(&*store, promoted, CapacityClass::BestEffort)
            .await
            .unwrap_err(),
        SetStatusError::OperatorHold,
        "a promotion only an operator could have made holds"
    );
    AdminStore::set_provisioned_capacity_class(&*store, older_writer, CapacityClass::Assured)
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

//! Upgrade/recovery against isolated schemas, never the shared scenario tables.
use std::borrow::Cow;

use sqlx::{Connection, PgConnection, migrate::Migrator};

// SQLx's advisory lock and CREATE INDEX CONCURRENTLY's snapshot waits are
// database-wide even though the fixture tables live in distinct schemas.
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type StoredUsage = (Vec<u8>, Option<Vec<u8>>, Option<i64>, i64);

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

async fn legacy_fixture() -> Option<(PgConnection, String)> {
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return None;
    };
    let mut connection = PgConnection::connect(&url)
        .await
        .expect("connect to test database");
    let schema = format!("tollgate_usage_upgrade_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    catalogue(14).run(&mut connection).await.unwrap();
    sqlx::query("INSERT INTO tollgate_accounts (account_id, balance, deposited, status, next_fence, usage_recorded, settlement_loss) VALUES ($1, 90, 100, 'Active', 2, 5, 0)")
        .bind(vec![1u8; 16]).execute(&mut connection).await.unwrap();
    sqlx::query("INSERT INTO tollgate_leases (lease_id, account_id, fencing_token, granted, used, credited, expires_at_us, state) VALUES ($1, $1, 1, 10, 5, 0, 60000000, 0)")
        .bind(vec![1u8; 16]).execute(&mut connection).await.unwrap();
    sqlx::query("INSERT INTO tollgate_usage_events (request_id, account_id, lease_id, fencing_token, units, occurred_at_us) VALUES ($1, $1, $1, 1, 5, 0), ($2, $1, NULL, NULL, 0, 0)")
        .bind(vec![1u8; 16]).bind(vec![2u8; 16]).execute(&mut connection).await.unwrap();
    Some((connection, schema))
}

async fn cleanup(mut connection: PgConnection, schema: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET search_path TO public; DROP SCHEMA {schema} CASCADE"
    )))
    .execute(&mut connection)
    .await
    .unwrap();
    // A failed SQLx startup may retain its advisory lock until disconnection.
    connection.close().await.unwrap();
}

#[tokio::test]
async fn usage_guard_upgrade_preserves_legacy_rows_and_refuses_an_old_catalogue() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut connection, schema)) = legacy_fixture().await else {
        return;
    };
    let before: Vec<StoredUsage> = sqlx::query_as(
        "SELECT request_id, lease_id, fencing_token, units FROM tollgate_usage_events ORDER BY request_id"
    ).fetch_all(&mut connection).await.unwrap();
    sqlx::migrate!("./migrations")
        .run(&mut connection)
        .await
        .unwrap();
    let after: Vec<StoredUsage> = sqlx::query_as(
        "SELECT request_id, lease_id, fencing_token, units FROM tollgate_usage_events ORDER BY request_id"
    ).fetch_all(&mut connection).await.unwrap();
    assert_eq!(before, after);
    let validated: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_constraint WHERE connamespace = current_schema()::regnamespace AND convalidated AND conname IN ('tollgate_usage_events_units_nonneg', 'tollgate_usage_events_fencing_token_positive', 'tollgate_accounts_next_fence_positive', 'tollgate_leases_fencing_token_positive')"
    ).fetch_one(&mut connection).await.unwrap();
    assert_eq!(validated, 4);
    // The old INSERT shape continues to accept zero-unit overage without the
    // newer optional attribution fields after the guards are installed.
    sqlx::query("INSERT INTO tollgate_usage_events (request_id, account_id, lease_id, fencing_token, units, occurred_at_us) VALUES ($1, $2, NULL, NULL, 0, 0)")
        .bind(vec![3u8; 16]).bind(vec![1u8; 16]).execute(&mut connection).await.unwrap();
    let old_startup = catalogue(14).run(&mut connection).await;
    assert!(matches!(
        old_startup,
        Err(sqlx::migrate::MigrateError::VersionMissing(15))
    ));
    cleanup(connection, &schema).await;
}

#[tokio::test]
async fn invalid_history_blocks_validation_but_leaves_write_guards_and_can_be_repaired() {
    let _guard = DB_LOCK.lock().await;
    for (table, column, invalid, repaired, predicate) in [
        (
            "tollgate_usage_events",
            "units",
            -1_i64,
            5_i64,
            "lease_id IS NOT NULL",
        ),
        (
            "tollgate_usage_events",
            "fencing_token",
            -1,
            1,
            "lease_id IS NOT NULL",
        ),
        (
            "tollgate_usage_events",
            "fencing_token",
            0,
            1,
            "lease_id IS NOT NULL",
        ),
        ("tollgate_accounts", "next_fence", 0, 2, "TRUE"),
        ("tollgate_leases", "fencing_token", 0, 1, "TRUE"),
    ] {
        let Some((mut connection, schema)) = legacy_fixture().await else {
            return;
        };
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET {column} = $1 WHERE {predicate}"
        )))
        .bind(invalid)
        .execute(&mut connection)
        .await
        .unwrap();
        let error = sqlx::migrate!("./migrations")
            .run(&mut connection)
            .await
            .unwrap_err();
        let suffix = if column == "units" {
            "nonneg"
        } else {
            "positive"
        };
        assert!(
            error
                .to_string()
                .contains(&format!("{table}_{column}_{suffix}")),
            "{error}"
        );
        let applied: i64 = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
            .fetch_one(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            applied, 15,
            "validation failure preserves the installed guards"
        );
        let old_value: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {column} FROM {table} WHERE {predicate}"
        )))
        .fetch_one(&mut connection)
        .await
        .unwrap();
        assert_eq!(
            old_value, invalid,
            "migration must not rewrite corrupt history"
        );
        let refused =
            sqlx::query("UPDATE tollgate_usage_events SET units = -2 WHERE lease_id IS NULL")
                .execute(&mut connection)
                .await
                .unwrap_err();
        assert_eq!(
            refused.as_database_error().unwrap().constraint(),
            Some("tollgate_usage_events_units_nonneg")
        );
        // Fixture-only repair to the known original value. Operators must use
        // authoritative evidence; blindly normalizing history is not recovery.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET {column} = $1 WHERE {predicate}"
        )))
        .bind(repaired)
        .execute(&mut connection)
        .await
        .unwrap();
        sqlx::migrate!("./migrations")
            .run(&mut connection)
            .await
            .unwrap();
        let applied: i64 = sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations")
            .fetch_one(&mut connection)
            .await
            .unwrap();
        // Head, derived rather than written down. The point of this assertion
        // is that repair lets the catalogue reach the latest migration, not
        // which number that happens to be — and a literal here fails on every
        // migration added afterwards, for a reason unrelated to what the test
        // is about (GL-121 was the one that tripped it).
        let head = sqlx::migrate!("./migrations")
            .migrations
            .iter()
            .map(|migration| migration.version)
            .max()
            .expect("the migrator carries migrations");
        assert_eq!(applied, head, "repair leaves the catalogue at head");
        cleanup(connection, &schema).await;
    }
}

/// #98: migrations 0021-0024 add the credit counters at zero beside a populated
/// ledger, change no existing figure, leave every new guard validated, and are
/// refused by a binary whose catalogue ends before them.
#[tokio::test]
async fn credit_schema_upgrade_preserves_the_ledger_and_refuses_an_old_catalogue() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut connection, schema)) = legacy_fixture().await else {
        return;
    };
    catalogue(20).run(&mut connection).await.unwrap();
    const LEDGER: &str = "SELECT balance, deposited, usage_recorded, settlement_loss,
            overage_recorded, expired FROM tollgate_accounts";
    type Ledger = (i64, i64, i64, i64, i64, i64);
    let before: Ledger = sqlx::query_as(LEDGER)
        .fetch_one(&mut connection)
        .await
        .unwrap();

    sqlx::migrate!("./migrations")
        .run(&mut connection)
        .await
        .unwrap();

    let after: Ledger = sqlx::query_as(LEDGER)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(before, after);
    let counters: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT a.restored, a.overage_forgiven, l.restored, l.restored_topup,
                (SELECT COUNT(*) FROM tollgate_usage_credits)
         FROM tollgate_accounts a JOIN tollgate_leases l USING (account_id)",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    assert_eq!(counters, (0, 0, 0, 0, 0));
    let unvalidated: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_constraint
         WHERE connamespace = current_schema()::regnamespace AND NOT convalidated",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    assert_eq!(unvalidated, 0);
    // A release already running writes the shapes it always has.
    sqlx::query("UPDATE tollgate_leases SET used = used + 1")
        .execute(&mut connection)
        .await
        .unwrap();
    assert!(matches!(
        catalogue(20).run(&mut connection).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(21))
    ));
    cleanup(connection, &schema).await;
}

/// The statement and the guard that must refuse it.
async fn refuses(connection: &mut PgConnection, statement: &'static str, constraint: &str) {
    let error = sqlx::query(statement)
        .execute(connection)
        .await
        .expect_err(statement);
    assert_eq!(
        error.as_database_error().unwrap().constraint(),
        Some(constraint),
        "{statement}: {error}"
    );
}

/// #98: the schema refuses every ledger state no credit may produce. The
/// fixture's lease drew 10 units, 6 from the allowance, and recorded 8 as
/// used: 2 are proven spent from the top-up and 6 from the allowance.
#[tokio::test]
async fn credit_schema_refuses_what_no_credit_may_record() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut connection, schema)) = legacy_fixture().await else {
        return;
    };
    sqlx::migrate!("./migrations")
        .run(&mut connection)
        .await
        .unwrap();
    sqlx::raw_sql(
        "UPDATE tollgate_leases SET from_allowance = 6, used = 8;
         UPDATE tollgate_accounts SET usage_recorded = 12, overage_recorded = 4",
    )
    .execute(&mut connection)
    .await
    .unwrap();

    for (statement, constraint) in [
        (
            "UPDATE tollgate_leases SET restored = 3, restored_topup = 3",
            "tollgate_leases_restored_topup_within_proven_spend",
        ),
        (
            "UPDATE tollgate_leases SET restored = 7",
            "tollgate_leases_restored_allowance_within_spend",
        ),
        (
            "UPDATE tollgate_leases SET restored = 1, restored_topup = 2",
            "tollgate_leases_restored_allowance_within_spend",
        ),
        (
            "UPDATE tollgate_accounts SET overage_forgiven = 5",
            "tollgate_accounts_forgiven_within_overage",
        ),
        (
            "UPDATE tollgate_accounts SET restored = 9",
            "tollgate_accounts_restored_within_leased_usage",
        ),
    ] {
        refuses(&mut connection, statement, constraint).await;
    }
    // The most each bound admits.
    sqlx::raw_sql(
        "UPDATE tollgate_leases SET restored = 8, restored_topup = 2;
         UPDATE tollgate_accounts SET overage_forgiven = 4, restored = 8",
    )
    .execute(&mut connection)
    .await
    .unwrap();
    const CREDIT: &str = "INSERT INTO tollgate_usage_credits
        (request_id, account_id, units, to_topup, to_allowance, expired, forgiven,
         authority, actor, reason, credited_at_floor_us, credited_at_submicro_ns)
        VALUES (decode(repeat('01', 16), 'hex'), decode(repeat('01', 16), 'hex'),
                5, 2, 2, 1, 0, 'Operator', 'ops', 'failed after commit', 0, 0)";
    for (find, replace, constraint) in [
        (
            "5, 2, 2, 1, 0",
            "5, 2, 2, 0, 0",
            "tollgate_usage_credits_amounts_add_up",
        ),
        (
            "5, 2, 2, 1, 0",
            "5, 6, -1, 0, 0",
            "tollgate_usage_credits_amounts_nonneg",
        ),
        (
            "5, 2, 2, 1, 0",
            "5, 2, 0, 0, 3",
            "tollgate_usage_credits_one_funding_source",
        ),
        (
            "'Operator'",
            "'Admin'",
            "tollgate_usage_credits_authority_known",
        ),
        ("'ops'", "''", "tollgate_usage_credits_actor_bounded"),
        (
            "'ops'",
            "repeat('a', 129)",
            "tollgate_usage_credits_actor_bounded",
        ),
        (
            "'failed after commit'",
            "''",
            "tollgate_usage_credits_reason_bounded",
        ),
        (
            "'failed after commit'",
            "repeat('a', 513)",
            "tollgate_usage_credits_reason_bounded",
        ),
        ("0, 0)", "0, 1000)", "tollgate_usage_credits_instant_domain"),
        (
            "VALUES (decode(repeat('01', 16)",
            "VALUES (decode(repeat('09', 16)",
            "tollgate_usage_credits_request_id_fkey",
        ),
    ] {
        let statement = CREDIT.replacen(find, replace, 1);
        assert_ne!(statement, CREDIT, "{find}");
        let error = sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut connection)
            .await
            .expect_err(replace);
        assert_eq!(
            error.as_database_error().unwrap().constraint(),
            Some(constraint),
            "{replace}: {error}"
        );
    }
    sqlx::query(CREDIT).execute(&mut connection).await.unwrap();
    // At most one credit per event, whatever the writer does.
    refuses(&mut connection, CREDIT, "tollgate_usage_credits_pkey").await;
    cleanup(connection, &schema).await;
}

/// #140: the upgrade leaves history as it was, both added guards are validated,
/// a release already running keeps writing, and an older one refuses a cold
/// start against the newer catalogue.
#[tokio::test]
async fn reported_failure_upgrade_preserves_history_and_bounds_what_it_adds() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut connection, schema)) = legacy_fixture().await else {
        return;
    };
    catalogue(25).run(&mut connection).await.unwrap();
    let before: Vec<StoredUsage> = sqlx::query_as(
        "SELECT request_id, lease_id, fencing_token, units FROM tollgate_usage_events ORDER BY request_id"
    ).fetch_all(&mut connection).await.unwrap();
    sqlx::migrate!("./migrations")
        .run(&mut connection)
        .await
        .unwrap();
    let after: Vec<StoredUsage> = sqlx::query_as(
        "SELECT request_id, lease_id, fencing_token, units FROM tollgate_usage_events ORDER BY request_id"
    ).fetch_all(&mut connection).await.unwrap();
    assert_eq!(before, after);
    let validated: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_constraint WHERE connamespace = current_schema()::regnamespace AND convalidated AND conname IN ('tollgate_usage_events_failure_code_domain', 'tollgate_usage_credits_authority_known')"
    ).fetch_one(&mut connection).await.unwrap();
    assert_eq!(validated, 2);
    for statement in [
        "UPDATE tollgate_usage_events SET failure_code = -1",
        "UPDATE tollgate_usage_events SET failure_code = 65536",
    ] {
        refuses(
            &mut connection,
            statement,
            "tollgate_usage_events_failure_code_domain",
        )
        .await;
    }
    sqlx::query("UPDATE tollgate_usage_events SET failure_code = 65535")
        .execute(&mut connection)
        .await
        .unwrap();
    // The insert a release already running makes, naming no failure.
    sqlx::query("INSERT INTO tollgate_usage_events (request_id, account_id, lease_id, fencing_token, units, occurred_at_us) VALUES ($1, $2, NULL, NULL, 0, 0)")
        .bind(vec![3u8; 16]).bind(vec![1u8; 16]).execute(&mut connection).await.unwrap();
    assert!(matches!(
        catalogue(25).run(&mut connection).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(26))
    ));
    cleanup(connection, &schema).await;
}

/// #141: the schema refuses every restoration no operator may record, keeps
/// one per lease, and an older release refuses a cold start against it.
#[tokio::test]
async fn lease_restoration_schema_refuses_what_no_restoration_may_record() {
    let _guard = DB_LOCK.lock().await;
    let Some((mut connection, schema)) = legacy_fixture().await else {
        return;
    };
    catalogue(27).run(&mut connection).await.unwrap();
    sqlx::migrate!("./migrations")
        .run(&mut connection)
        .await
        .unwrap();
    const RESTORATION: &str = "INSERT INTO tollgate_lease_restorations
        (lease_id, account_id, units, to_topup, to_allowance, expired, actor, reason,
         restored_at_floor_us, restored_at_submicro_ns)
        VALUES (decode(repeat('01', 16), 'hex'), decode(repeat('01', 16), 'hex'),
                5, 2, 2, 1, 'ops', 'the holder died', 0, 0)";
    for (find, replace, constraint) in [
        (
            "5, 2, 2, 1,",
            "5, 2, 2, 0,",
            "tollgate_lease_restorations_amounts_add_up",
        ),
        (
            "5, 2, 2, 1,",
            "5, 6, -1, 0,",
            "tollgate_lease_restorations_amounts_nonneg",
        ),
        (
            "5, 2, 2, 1,",
            "0, 0, 0, 0,",
            "tollgate_lease_restorations_amounts_nonneg",
        ),
        ("'ops'", "''", "tollgate_lease_restorations_actor_bounded"),
        (
            "'ops'",
            "repeat('a', 129)",
            "tollgate_lease_restorations_actor_bounded",
        ),
        (
            "'the holder died'",
            "''",
            "tollgate_lease_restorations_reason_bounded",
        ),
        (
            "'the holder died'",
            "repeat('a', 513)",
            "tollgate_lease_restorations_reason_bounded",
        ),
        (
            "0, 0)",
            "0, 1000)",
            "tollgate_lease_restorations_instant_domain",
        ),
        (
            "VALUES (decode(repeat('01', 16)",
            "VALUES (decode(repeat('09', 16)",
            "tollgate_lease_restorations_lease_id_fkey",
        ),
    ] {
        let statement = RESTORATION.replacen(find, replace, 1);
        assert_ne!(statement, RESTORATION, "{find}");
        let error = sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut connection)
            .await
            .expect_err(replace);
        assert_eq!(
            error.as_database_error().unwrap().constraint(),
            Some(constraint),
            "{replace}: {error}"
        );
    }
    sqlx::query(RESTORATION)
        .execute(&mut connection)
        .await
        .unwrap();
    // At most one restoration per lease, whatever the writer does.
    refuses(
        &mut connection,
        RESTORATION,
        "tollgate_lease_restorations_pkey",
    )
    .await;
    let valid: bool = sqlx::query_scalar(
        "SELECT indisvalid FROM pg_index
         WHERE indexrelid = 'tollgate_leases_account_forfeited'::regclass",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    assert!(valid);
    assert!(matches!(
        catalogue(27).run(&mut connection).await,
        Err(sqlx::migrate::MigrateError::VersionMissing(28))
    ));
    cleanup(connection, &schema).await;
}

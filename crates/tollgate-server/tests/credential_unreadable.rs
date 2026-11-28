//! A credential row that cannot be projected crosses HTTP as a withheld id, and
//! delays nothing else (INVARIANTS.md 34).
mod common;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use jiff::Timestamp;
use serde_json::{Value, json};
use tollgate_auth::{CredentialVerifier, HmacRegistry, MintedKey};
use tollgate_client::{KeyManager, KeyManagerConfig};
use tollgate_core::{AccountId, AccountStatus, CapacityClass, CostUnits, KeyId, Principal};
use tollgate_server::{Backend, ServerState, router, serve};
use tollgate_store::wire::{API_PREFIX, AccountKeysResponse};
use tollgate_store::{
    AccountConfig, AccountKeyPage, AdminStore, GrantPolicy, KeyDirectory, KeyPage, KeyRecord,
    KeySource, ManualClock, MemoryStore, StoreError,
};

#[path = "../../tollgate-store/tests/support/credential_unreadable.rs"]
mod credential_unreadable;

#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;

const SECRET: &[u8] = b"fixture-unreadable-credential-secret-107";
const ACCOUNT: AccountId = AccountId(107);

fn t(second: i64) -> Timestamp {
    Timestamp::from_second(second).unwrap()
}

async fn account(store: &impl AdminStore) {
    AdminStore::create_account(
        store,
        AccountConfig {
            account_id: ACCOUNT,
            initial_balance: CostUnits(100),
            status: AccountStatus::Active,
            capacity_class: CapacityClass::Assured,
        },
    )
    .await
    .unwrap();
}

fn record(key: &MintedKey) -> KeyRecord {
    KeyRecord {
        key_id: key.key_id,
        account_id: ACCOUNT,
        principal: key.principal,
        digest: key.digest,
        not_after: None,
    }
}

/// The shared scenario read over HTTP, then one instance's key manager running
/// against the same server.
async fn over_http<S: Backend + KeyDirectory>(
    store: Arc<S>,
    damage: impl AsyncFn(KeyId, Principal),
) {
    account(&*store).await;
    let clock = Arc::new(ManualClock::new(t(100)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = common::http(format!("http://{}", listener.local_addr().unwrap()));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: store.clone(),
            clock: clock.clone(),
        },
        Duration::from_secs(60),
        async {
            stopped.await.unwrap_or_default();
        },
    ));
    credential_unreadable::unreadable_credentials_are_withheld(
        &*store,
        &*http,
        ACCOUNT,
        t(100),
        &damage,
    )
    .await;

    let issuer = HmacRegistry::new(SECRET);
    let mint = |id| issuer.mint(KeyId(id)).unwrap();
    let (retired, broken, kept) = (mint(20), mint(21), mint(22));
    store.insert_key(record(&retired)).await.unwrap();
    store.insert_key(record(&kept)).await.unwrap();
    let manager = KeyManager::spawn(
        http.clone(),
        SECRET,
        clock.clone(),
        KeyManagerConfig {
            refresh_interval: Duration::from_millis(20),
            fetch_timeout: Duration::from_secs(5),
            pass_timeout: Duration::from_secs(10),
            max_age: Duration::from_secs(60),
            page_limit: NonZeroUsize::new(1).unwrap(),
            ..KeyManagerConfig::default()
        },
    )
    .unwrap();
    let monitor = manager.monitor();
    let verifier = manager.verifier();
    let until = async |condition: &dyn Fn() -> bool| {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the running manager must converge");
    };
    until(&|| verifier.verify(&retired.secret).is_some()).await;

    store.insert_key(record(&broken)).await.unwrap();
    damage(broken.key_id, Principal(broken.principal.0 ^ 1)).await;
    store.revoke_key(KeyId(20), t(100)).await.unwrap();
    until(&|| verifier.verify(&retired.secret).is_none()).await;
    until(&|| monitor.report(t(100)).stats.unreadable_credentials > 0).await;
    assert!(verifier.verify(&kept.secret).is_some());
    assert!(verifier.verify(&broken.secret).is_none());
    assert!(monitor.report(t(100)).ready);

    // An instance that predates the withheld ids validates a page by its
    // records alone. A full page stays valid to it.
    let page = http
        .active_keys_page(t(100), None, NonZeroUsize::new(1).unwrap())
        .await
        .unwrap();
    assert!(page.next_after().is_some());
    assert!(
        KeyPage::try_new(
            page.revision(),
            page.as_of(),
            None,
            NonZeroUsize::new(1).unwrap(),
            page.records().to_vec(),
            page.next_after(),
        )
        .is_ok()
    );

    assert!(!manager.shutdown().await.task_failed);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

/// The shared scenario read over HTTP, then two instances' key managers
/// running against the same server while one stored credential takes another's
/// identity: every instance stops verifying that principal, everything else
/// keeps arriving, and retiring one of the pair restores the other.
async fn duplicates_over_http<S: Backend + KeyDirectory>(
    store: Arc<S>,
    copy: impl AsyncFn(KeyId, KeyId),
    damage: impl AsyncFn(KeyId, Principal),
) {
    account(&*store).await;
    let clock = Arc::new(ManualClock::new(t(100)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let http = common::http(url.clone());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: store.clone(),
            clock: clock.clone(),
        },
        Duration::from_secs(60),
        async {
            stopped.await.unwrap_or_default();
        },
    ));

    credential_unreadable::shared_principals_are_withheld(
        &*store,
        &*http,
        ACCOUNT,
        t(100),
        &copy,
        &damage,
    )
    .await;

    let issuer = HmacRegistry::new(SECRET);
    let mint = |id| issuer.mint(KeyId(id)).unwrap();
    let (original, copied, retired, issued) = (mint(31), mint(32), mint(33), mint(34));
    for key in [&original, &copied, &retired] {
        store.insert_key(record(key)).await.unwrap();
    }
    // Pages of one record, so the pair always falls on different pages.
    let instances: Vec<_> = [common::http(url.clone()), common::http(url)]
        .into_iter()
        .map(|source| {
            KeyManager::spawn(
                source,
                SECRET,
                clock.clone(),
                KeyManagerConfig {
                    refresh_interval: Duration::from_millis(20),
                    fetch_timeout: Duration::from_secs(5),
                    pass_timeout: Duration::from_secs(10),
                    max_age: Duration::from_secs(60),
                    page_limit: NonZeroUsize::new(1).unwrap(),
                    ..KeyManagerConfig::default()
                },
            )
            .unwrap()
        })
        .collect();
    let every_instance = async |secret: &[u8], verifies: bool| {
        tokio::time::timeout(Duration::from_secs(10), async {
            while instances
                .iter()
                .any(|i| i.verifier().verify(secret).is_some() != verifies)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the running managers must converge");
    };
    for key in [&original, &copied, &retired] {
        every_instance(&key.secret, true).await;
    }

    copy(copied.key_id, original.key_id).await;
    every_instance(&original.secret, false).await;
    every_instance(&copied.secret, false).await;
    store.revoke_key(retired.key_id, t(100)).await.unwrap();
    store.insert_key(record(&issued)).await.unwrap();
    every_instance(&retired.secret, false).await;
    every_instance(&issued.secret, true).await;
    for instance in &instances {
        let report = instance.monitor().report(t(100));
        assert!(report.ready);
        assert!(report.stats.unreadable_credentials >= 2);
        assert!(instance.verifier().verify(&original.secret).is_none());
    }

    store.revoke_key(copied.key_id, t(100)).await.unwrap();
    every_instance(&original.secret, true).await;
    for instance in instances {
        assert!(!instance.shutdown().await.task_failed);
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

/// One operator request to the account's credential routes.
async fn operator(router: &axum::Router, method: &str, path: &str) -> (StatusCode, Value) {
    let path = format!("{API_PREFIX}/admin/accounts/{ACCOUNT}/keys{path}");
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", common::OPERATOR),
        )
        .body(Body::empty())
        .unwrap();
    common::send(router, request).await
}

/// An account whose second credential, of three, has an unreadable row: the
/// listing names it, pages past it, and the revocation route retires it by id.
/// `unnamed` is how many of the account's rows the store reports without an id.
async fn listing_over_http<S: Backend + KeyDirectory>(store: Arc<S>, unnamed: u64) {
    let router = router(ServerState {
        security: common::security(),
        issuer: None,
        store,
        clock: Arc::new(ManualClock::new(t(100))),
    });
    let listed = |page: &Value| {
        let keys = page["keys"].as_array().unwrap();
        keys.iter()
            .map(|key| key["key_id"].clone())
            .collect::<Vec<_>>()
    };

    // A page of nothing readable still continues, and says why it is empty.
    let (status, page) = operator(&router, "GET", &format!("?after={}&limit=1", KeyId(1))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(listed(&page).is_empty());
    assert_eq!(page["unreadable"], json!([KeyId(2)]));
    assert_eq!(page["next_after"], json!(KeyId(2)));
    assert!(page.get("unnamed_unreadable").is_none());

    let (status, first) = operator(&router, "GET", "?limit=2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed(&first), vec![json!(KeyId(1))]);
    assert_eq!(first["unreadable"], json!([KeyId(2)]));
    assert_eq!(first["next_after"], json!(KeyId(2)));
    assert_eq!(first["unnamed_unreadable"].as_u64().unwrap_or(0), unnamed);
    let (status, last) = operator(&router, "GET", &format!("?after={}&limit=2", KeyId(2))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed(&last), vec![json!(KeyId(3))]);
    assert!(last.get("unreadable").is_none());
    assert_eq!(last["next_after"], Value::Null);

    // A client that predates the fields reads the page, and one that has them
    // reads a server that sends neither.
    let page: AccountKeysResponse = serde_json::from_value(first.clone()).unwrap();
    assert_eq!(page.unreadable, vec![KeyId(2)]);
    let mut older = first;
    older.as_object_mut().unwrap().remove("unreadable");
    older.as_object_mut().unwrap().remove("unnamed_unreadable");
    let page: AccountKeysResponse = serde_json::from_value(older).unwrap();
    assert!(page.unreadable.is_empty());
    assert_eq!(page.unnamed_unreadable, 0);

    let (status, revoked) = operator(&router, "DELETE", &format!("/{}", KeyId(2))).await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    assert_eq!(revoked["retired"], true);
    // An absent id still is nobody's credential, beside a withheld one.
    let (status, _) = operator(&router, "DELETE", &format!("/{}", KeyId(0))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

async fn three_credentials(store: &(impl AdminStore + KeyDirectory)) {
    account(store).await;
    let issuer = HmacRegistry::new(SECRET);
    for id in 1..=3 {
        store
            .insert_key(record(&issuer.mint(KeyId(id)).unwrap()))
            .await
            .unwrap();
    }
}

/// `MemoryStore` holds typed records, so the unreadable row is put into its
/// answer: the page it would give with the second credential damaged.
#[tokio::test]
async fn memory_listing_names_what_it_cannot_read_over_http() {
    let inner = MemoryStore::new(GrantPolicy::default()).unwrap();
    three_credentials(&*inner).await;
    let store = delegating::DelegatingStore::wrapping(inner).on_account_keys(
        |inner, account, after, limit| async move {
            let page = inner.account_keys(account, after, limit).await?;
            let unnamed = if after.is_none() { 2 } else { 0 };
            let rows = page.keys.into_iter().map(|key| {
                let row = if key.key_id == KeyId(2) {
                    Err(StoreError("damaged".into()))
                } else {
                    Ok(key)
                };
                (key.key_id, row)
            });
            Ok(AccountKeyPage::from_rows(limit, rows, unnamed))
        },
    );
    listing_over_http(Arc::new(store), 2).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_listing_names_what_it_cannot_read_over_http() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = postgres().await else {
        return;
    };
    three_credentials(&*store).await;
    tollgate_store_postgres::test_support::damage_credential_listing(&store, KeyId(2))
        .await
        .unwrap();
    listing_over_http(store.clone(), 0).await;
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
}

#[tokio::test]
async fn memory_shared_principals_cross_http_and_leave_every_instance() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    duplicates_over_http(
        store.clone(),
        async |key, from| store.copy_credential_identity(key, from),
        async |key, principal| store.damage_credential_principal(key, principal),
    )
    .await;
}

/// The PostgreSQL tests here truncate one shared database.
#[cfg(feature = "postgres")]
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_shared_principals_cross_http_and_leave_every_instance() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = postgres().await else {
        return;
    };
    duplicates_over_http(
        store.clone(),
        async |key, from| {
            tollgate_store_postgres::test_support::allow_shared_principals(&store)
                .await
                .unwrap();
            tollgate_store_postgres::test_support::copy_credential_identity(&store, key, from)
                .await
                .unwrap();
        },
        async |key, principal| {
            tollgate_store_postgres::test_support::damage_credential_principal(
                &store, key, principal,
            )
            .await
            .unwrap();
        },
    )
    .await;
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
}

#[cfg(feature = "postgres")]
async fn postgres() -> Option<Arc<tollgate_store_postgres::PostgresStore>> {
    let Ok(url) = std::env::var("TOLLGATE_PG_URL") else {
        assert!(
            std::env::var_os("TOLLGATE_REQUIRE_PG").is_none(),
            "PostgreSQL is required"
        );
        eprintln!("SKIPPED: TOLLGATE_PG_URL not set");
        return None;
    };
    let store = tollgate_store_postgres::PostgresStore::connect(&url, GrantPolicy::default())
        .await
        .unwrap();
    tollgate_store_postgres::test_support::truncate_all(&store)
        .await
        .unwrap();
    Some(store)
}

#[tokio::test]
async fn memory_unreadable_credentials_cross_http_without_stalling_the_projection() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    over_http(store.clone(), async |key, principal| {
        store.damage_credential_principal(key, principal);
    })
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_unreadable_credentials_cross_http_without_stalling_the_projection() {
    let _guard = DB_LOCK.lock().await;
    let Some(store) = postgres().await else {
        return;
    };
    over_http(store.clone(), async |key, principal| {
        tollgate_store_postgres::test_support::damage_credential_principal(&store, key, principal)
            .await
            .unwrap();
    })
    .await;
}

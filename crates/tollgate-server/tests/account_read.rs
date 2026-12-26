//! Account summaries across the reader-only HTTP boundary.
mod common;
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
};
use http_body_util::BodyExt;
use jiff::Timestamp;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tollgate_client::{AccountReadError, BearerToken, HttpStore, HttpStoreConfig, StaticBearer};
use tollgate_core::{AccountId, AccountStatus, CapacityClass, CostUnits, KeyId, Principal};
use tollgate_server::{ServerState, router};
use tollgate_store::{
    AccountConfig, AdminStore, GrantPolicy, KeyDirectory, KeyRecord, ManualClock, MemoryStore,
};
use tower::ServiceExt;

const PRINCIPAL: Principal = Principal(17);

fn request(body: Value) -> Request<Body> {
    Request::post("/v1/account-read")
        .header(header::AUTHORIZATION, format!("Bearer {}", common::READER))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn start(app: Router) -> (String, Arc<HttpStore>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let reader = HttpStore::with_config(
        &url,
        HttpStoreConfig {
            bearer: Some(StaticBearer::new(BearerToken::new(common::READER).unwrap())),
            ..Default::default()
        },
    )
    .unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, reader, task)
}

#[tokio::test]
async fn principal_account_reads_cross_http_without_authority_or_secret_fields() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    let account = AccountId(u128::MAX);
    store.create_account(AccountConfig {
        account_id: account,
        initial_balance: CostUnits(u64::MAX),
        status: AccountStatus::Suspended,
        capacity_class: CapacityClass::BestEffort,
    });
    let secret = b"fixture-account-reader-projection-secret";
    let key_id = KeyId(2);
    let key = tollgate_auth::HmacRegistry::new(secret)
        .mint(key_id)
        .unwrap();
    let principal = key.principal;
    store
        .insert_key(KeyRecord {
            account_id: account,
            principal,
            digest: key.digest,
            key_id,
            not_after: None,
        })
        .await
        .unwrap();
    let now = Timestamp::new(100, 99).unwrap();
    let app = router(ServerState {
        store: store.clone(),
        clock: Arc::new(ManualClock::new(now)),
        security: common::security(),
        issuer: None,
    });
    let before = store.account_view(account).await.unwrap();
    let response = app
        .clone()
        .oneshot(request(json!({"principal": principal})))
        .await
        .unwrap();
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.len() <= tollgate_store::wire::MAX_ACCOUNT_READ_BYTES);
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        json,
        json!({
            "account_id": account, "status": "Suspended", "as_of": now,
            "schedule": null, "period_start": before.as_ref().unwrap().period_start,
            "billing_period_end": null, "overage_forgiven": 0,
            "conservation": {
                "balance": u64::MAX, "deposited": u64::MAX, "active_lease_grants": 0,
                "settled_usage": 0, "settlement_loss": 0, "expired": 0,
                "overage_recorded": 0, "restored": 0
            }
        })
    );
    for extra in [
        json!({"principal": principal, "account_id": AccountId(3)}),
        json!({"principal": principal, "now": now}),
    ] {
        let refusal = app.clone().oneshot(request(extra)).await.unwrap();
        assert!(refusal.status().is_client_error());
        assert_eq!(refusal.headers()[header::CACHE_CONTROL], "no-store");
    }
    let (url, reader, task) = start(app).await;
    let instance = common::http(url);
    let manager = tollgate_client::KeyManager::spawn(
        instance.clone(),
        secret,
        Arc::new(ManualClock::new(now)),
        tollgate_client::KeyManagerConfig::default(),
    )
    .unwrap();
    let mut monitor = manager.monitor();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !monitor.report(now).ready {
            monitor.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let (verified, owner) = manager.verifier().verify_account(&key.secret, now).unwrap();
    assert_eq!((verified, owner), (principal, account));
    assert_eq!(
        instance.account_for_principal(verified).await,
        Err(AccountReadError::Unauthorized)
    );
    assert_eq!(
        reader.account_for_principal(verified).await.unwrap(),
        store.account_for_principal(principal, now).await.unwrap()
    );
    assert_eq!(store.account_view(account).await.unwrap(), before);
    store.revoke_key(key_id, now).await.unwrap();
    assert_eq!(reader.account_for_principal(verified).await.unwrap(), None);
    manager.shutdown().await;
    task.abort();
}

#[tokio::test]
async fn an_unsupported_directory_read_is_unavailable_across_http() {
    let store = delegating::rejecting("a failed read cannot fall back to another lookup")
        .on_principal_read(|_, _| async { Err(tollgate_store::StoreError("unsupported".into())) });
    let app = router(ServerState {
        store: Arc::new(store),
        clock: Arc::new(ManualClock::new(Timestamp::UNIX_EPOCH)),
        security: common::security(),
        issuer: None,
    });
    let response = app
        .clone()
        .oneshot(request(json!({"principal": PRINCIPAL})))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(problem_code(response).await, "storage");
    let (_, reader, task) = start(app).await;
    assert_eq!(
        reader.account_for_principal(PRINCIPAL).await,
        Err(AccountReadError::Unavailable)
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn account_read_backpressure_deadline_and_cancellation_release_slots() {
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let signal = started.clone();
    let store =
        delegating::DelegatingStore::wrapping(MemoryStore::new(GrantPolicy::default()).unwrap())
            .on_principal_read(move |_, (p, _)| {
                let signal = signal.clone();
                async move {
                    if p == PRINCIPAL {
                        signal.add_permits(1);
                        std::future::pending().await
                    } else {
                        Ok(None)
                    }
                }
            });
    let app = router(ServerState {
        store: Arc::new(store),
        clock: Arc::new(ManualClock::new(Timestamp::UNIX_EPOCH)),
        security: common::security(),
        issuer: None,
    });
    let mut tasks = Vec::new();
    for _ in 0..4 {
        tasks.push(tokio::spawn(
            app.clone()
                .oneshot(request(json!({"principal": PRINCIPAL}))),
        ));
    }
    started.acquire_many(4).await.unwrap().forget();
    let probe = || {
        app.clone()
            .oneshot(request(json!({"principal": Principal(9)})))
    };
    let busy = probe().await.unwrap();
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(problem_code(busy).await, "account-read-busy");
    let one = tasks.pop().unwrap();
    one.abort();
    assert!(one.await.unwrap_err().is_cancelled());
    assert_eq!(probe().await.unwrap().status(), StatusCode::NOT_FOUND);
    tokio::time::advance(Duration::from_secs(5)).await;
    for task in tasks {
        let timeout = task.await.unwrap().unwrap();
        assert_eq!(timeout.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(problem_code(timeout).await, "account-read-timeout");
    }
    assert_eq!(probe().await.unwrap().status(), StatusCode::NOT_FOUND);
}

async fn problem_code(response: axum::response::Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice::<Value>(&bytes).unwrap()["code"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn account_read_client_rejects_partial_malformed_and_unconfirmed_answers() {
    let valid = json!({
        "account_id": AccountId(1), "status": "Active", "as_of": Timestamp::UNIX_EPOCH,
        "period_start": Timestamp::UNIX_EPOCH, "schedule": null, "billing_period_end": null,
        "overage_forgiven": 0,
        "conservation": { "deposited": 1, "balance": 1, "active_lease_grants": 0, "settled_usage": 0,
            "overage_recorded": 0, "restored": 0, "expired": 0, "settlement_loss": 0 }
    });
    let mut unbalanced = valid.clone();
    unbalanced["conservation"]["balance"] = json!(0);
    let mut missing = valid.clone();
    missing.as_object_mut().unwrap().remove("schedule");
    let mut impossible = valid.clone();
    impossible["overage_forgiven"] = json!(1);
    let mut bad_period = valid.clone();
    bad_period["billing_period_end"] = json!(Timestamp::from_second(1).unwrap());
    let mut overflow = valid.clone();
    overflow["conservation"]["deposited"] = json!(u64::MAX);
    overflow["conservation"]["overage_recorded"] = json!(2);
    overflow["conservation"]["settled_usage"] = json!(2);
    overflow["conservation"]["balance"] = json!(u64::MAX);
    for (status, body) in [
        (StatusCode::OK, bad_period.to_string()),
        (StatusCode::OK, overflow.to_string()),
        (StatusCode::PARTIAL_CONTENT, valid.to_string()),
        (StatusCode::OK, unbalanced.to_string()),
        (StatusCode::OK, missing.to_string()),
        (StatusCode::OK, impossible.to_string()),
        (StatusCode::NOT_FOUND, "missing route".into()),
        (
            StatusCode::NOT_FOUND,
            json!({"status":404,"code":"unknown-principal","title":"unknown"}).to_string(),
        ),
    ] {
        let app = Router::new().fallback(move || async move { (status, body) });
        let (_, reader, task) = start(app).await;
        assert_eq!(
            reader.account_for_principal(PRINCIPAL).await,
            Err(AccountReadError::InvalidResponse)
        );
        task.abort();
    }

    // A body the client cannot read within the byte budget is a transport failure.
    let oversized = format!("{valid}{}", " ".repeat(4096));
    let app = Router::new().fallback(move || async move { oversized });
    let (_, reader, task) = start(app).await;
    assert_eq!(
        reader.account_for_principal(PRINCIPAL).await,
        Err(AccountReadError::Unavailable)
    );
    task.abort();
}

#[tokio::test]
async fn account_read_client_preserves_server_refusals() {
    for (code, expected) in [
        ("account-read-busy", AccountReadError::Busy),
        ("account-read-timeout", AccountReadError::Timeout),
        ("storage", AccountReadError::Unavailable),
    ] {
        let app = Router::new().fallback(move || async move {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({
                    "status":503, "code":code, "title":"unavailable"
                })),
            )
        });
        let (_, reader, task) = start(app).await;
        assert_eq!(reader.account_for_principal(PRINCIPAL).await, Err(expected));
        task.abort();
    }
}

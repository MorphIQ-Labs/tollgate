//! The `provisioner` role (#39): a self-service account service's credential,
//! scoped so that compromising it cannot fund, close, grant a capacity class
//! its identity does not list (`Assured` by default, #186), reach an
//! operator's accounts, or undo an operator's suspension.
mod common;
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tollgate_core::{
    AccountId, AccountStatus, CapacityClass, CostUnits, EnforcementMode, KeyId, Principal,
};
use tollgate_server::{ServerState, router};
use tollgate_store::{
    AccountView, AdminAuthority, AdminStore, GrantPolicy, MemoryStore, SystemClock,
};

const ISSUER_SECRET: &str = "fixture-provisioner-issuer-secret-39-only-0123456789";

fn app() -> (Arc<MemoryStore>, axum::Router) {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    let issuer = Arc::new(tollgate_auth::HmacRegistry::new(ISSUER_SECRET.as_bytes()));
    let router = router(ServerState {
        store: Arc::clone(&store),
        clock: Arc::new(SystemClock),
        security: common::security(),
        issuer: Some(issuer),
    });
    (store, router)
}

fn request(token: &str, method: &str, path: impl Into<String>, body: &Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path.into())
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(if body.is_null() {
            Body::empty()
        } else {
            Body::from(body.to_string())
        })
        .unwrap()
}

async fn call(
    app: &axum::Router,
    token: &str,
    method: &str,
    path: impl Into<String>,
    body: Value,
) -> (StatusCode, Value) {
    common::send(app, request(token, method, path, &body)).await
}

/// A key snapshot the store accepts for an active, best-effort account.
fn key_snapshot(account: AccountId, mode: EnforcementMode) -> Value {
    use tollgate_store::Clock as _;
    let snapshot = tollgate_core::AccountSnapshot::builder(
        account,
        tollgate_core::Generation(1),
        AccountStatus::Active,
        SystemClock
            .now()
            .checked_add(jiff::SignedDuration::from_hours(1))
            .unwrap(),
        tollgate_core::PermissionBits(0),
        tollgate_core::ResolvedLimits::new(1),
        Arc::new(tollgate_core::CostTable::builder(CostUnits(1), CostUnits(1)).build()),
    )
    .capacity_class(CapacityClass::BestEffort)
    .enforcement_mode(mode)
    .build();
    json!({ "snapshot": snapshot })
}

fn budget(allowance: u64) -> Value {
    json!({"budget": {"allowance": allowance, "period": "UtcCalendarMonth", "rollover": "None"}})
}

async fn view(store: &MemoryStore, account: AccountId) -> Option<AccountView> {
    AdminStore::account_view(store, account).await.unwrap()
}

/// Create and activate an account the way a signup service does, returning
/// the account and one issued key.
async fn provisioned(app: &axum::Router, account: AccountId) -> KeyId {
    provisioned_by(app, common::PROVISIONER, account).await
}

/// [`provisioned`], as the provisioner identity `p` authenticates.
async fn provisioned_by(app: &axum::Router, p: &str, account: AccountId) -> KeyId {
    let base = format!("/v1/admin/accounts/{account}");
    let (status, _) = call(
        app,
        p,
        "POST",
        "/v1/admin/accounts",
        json!({"account_id": account, "initial_balance": 0, "status": "Suspended"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = call(
        app,
        p,
        "POST",
        format!("{base}/status"),
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let key = KeyId(account.0 + 1_000);
    let (status, _) = call(
        app,
        p,
        "POST",
        format!("{base}/keys"),
        json!({"key_id": key, "max_active_keys": 4}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    key
}

fn audit(capture: &common::EventCapture) -> Vec<std::collections::BTreeMap<String, String>> {
    capture
        .events()
        .into_iter()
        .filter(|event| event.target == "tollgate::audit")
        .map(|event| event.fields)
        .collect()
}

#[tokio::test]
async fn a_provisioner_completes_every_self_service_call() {
    let (store, app) = app();
    let capture = common::EventCapture::default();
    let account = AccountId(7);
    let base = format!("/v1/admin/accounts/{account}");
    let p = common::PROVISIONER;
    capture
        .during(async {
            let (status, _) = call(
                &app,
                p,
                "POST",
                "/v1/admin/accounts",
                json!({"account_id": account, "initial_balance": 0, "status": "Suspended"}),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);

            // The store fixed the shape, `BestEffort` included, and recorded
            // who made it.
            let (status, body) = call(&app, p, "GET", &base, Value::Null).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["status"], "Suspended");
            assert_eq!(body["capacity_class"], "BestEffort");
            assert_eq!(body["origin"], "Provisioner");
            assert_eq!(body["status_set_by"], "Provisioner");
            assert_eq!(body["deposited"], 0);

            let (status, _) = call(
                &app,
                p,
                "POST",
                format!("{base}/capacity-class"),
                json!({"capacity_class": "BestEffort"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            // The ceiling is inclusive.
            let (status, body) = call(
                &app,
                p,
                "PUT",
                format!("{base}/budget"),
                budget(common::PROVISIONER_MAX_BUDGET),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let (status, _) = call(
                &app,
                p,
                "PUT",
                format!("{base}/budget"),
                json!({"budget": null}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let (status, _) = call(
                &app,
                p,
                "POST",
                format!("{base}/status"),
                json!({"status": "Active"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);

            let key = KeyId(70);
            let (status, body) = call(
                &app,
                p,
                "POST",
                format!("{base}/keys"),
                json!({"key_id": key, "max_active_keys": 4}),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            let (status, body) = call(&app, p, "GET", format!("{base}/keys"), Value::Null).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["keys"][0]["key_id"], json!(key));
            let (status, body) = call(
                &app,
                p,
                "PUT",
                format!("{base}/keys/{key}/snapshot"),
                key_snapshot(account, EnforcementMode::Strict),
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            let (status, _) = call(
                &app,
                p,
                "DELETE",
                format!("{base}/keys/{key}/snapshot"),
                Value::Null,
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT);
            let (status, _) =
                call(&app, p, "DELETE", format!("{base}/keys/{key}"), Value::Null).await;
            assert_eq!(status, StatusCode::OK);
        })
        .await;

    let view = view(&store, account).await.unwrap();
    assert_eq!(view.status, AccountStatus::Active);
    assert_eq!(view.status_set_by, AdminAuthority::Provisioner);
    assert_eq!(view.capacity_class, CapacityClass::BestEffort);
    let events = audit(&capture);
    let confirmed: Vec<_> = events
        .iter()
        .filter(|fields| fields.get("outcome").map(String::as_str) == Some("confirmed"))
        .collect();
    assert_eq!(confirmed.len(), 9, "{events:#?}");
    for fields in confirmed {
        assert_eq!(fields["actor"], "test-provisioner");
        assert_eq!(fields["role"], "provisioner");
    }
    assert!(
        events
            .iter()
            .all(|fields| !format!("{fields:?}").contains(common::PROVISIONER)),
        "no credential in the audit trail"
    );
}

#[tokio::test]
async fn a_provisioner_is_refused_and_audited_before_the_store_moves() {
    let (store, app) = app();
    let account = AccountId(8);
    let key = provisioned(&app, account).await;
    let base = format!("/v1/admin/accounts/{account}");
    let fresh = AccountId(9);
    let principal = Principal(1);
    let over = budget(common::PROVISIONER_MAX_BUDGET + 1);
    let elastic = key_snapshot(
        account,
        EnforcementMode::Elastic {
            overage_cap: CostUnits(1),
        },
    );
    // (method, path, body, action the audit record names)
    let refusals: Vec<(&str, String, Value, &str)> = vec![
        (
            "POST",
            format!("{base}/deposit"),
            json!({"units": 25}),
            "POST /v1/admin/accounts/{account}/deposit",
        ),
        (
            "PUT",
            format!("/v1/admin/snapshots/{principal}"),
            key_snapshot(account, EnforcementMode::Strict),
            "PUT /v1/admin/snapshots/{principal}",
        ),
        (
            "DELETE",
            format!("/v1/admin/snapshots/{principal}"),
            Value::Null,
            "DELETE /v1/admin/snapshots/{principal}",
        ),
        (
            "POST",
            "/v1/admin/accounts".into(),
            json!({"account_id": fresh, "initial_balance": 5, "status": "Suspended"}),
            "create_account",
        ),
        (
            "POST",
            "/v1/admin/accounts".into(),
            json!({"account_id": fresh, "initial_balance": 0, "status": "Active"}),
            "create_account",
        ),
        (
            "POST",
            format!("{base}/status"),
            json!({"status": "Suspended"}),
            "set_account_status",
        ),
        (
            "POST",
            format!("{base}/status"),
            json!({"status": "Closed"}),
            "set_account_status",
        ),
        (
            "POST",
            format!("{base}/capacity-class"),
            json!({"capacity_class": "Assured"}),
            "set_capacity_class",
        ),
        ("PUT", format!("{base}/budget"), over, "set_budget_schedule"),
        (
            "PUT",
            format!("{base}/keys/{key}/snapshot"),
            elastic,
            "publish_key_snapshot",
        ),
    ];
    for (method, path, body, action) in refusals {
        let before = view(&store, account).await;
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::PROVISIONER, method, &path, body))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {problem}");
        assert_eq!(problem["code"], "scope-forbidden", "{method} {path}");
        assert_eq!(
            view(&store, account).await,
            before,
            "{method} {path} moved the account"
        );
        assert!(
            view(&store, fresh).await.is_none(),
            "{method} {path} created an account"
        );
        let events = audit(&capture);
        assert_eq!(
            events.len(),
            1,
            "{method} {path}: exactly one refusal record, no start: {events:#?}"
        );
        let fields = &events[0];
        assert_eq!(fields["outcome"], "refused");
        assert_eq!(fields["actor"], "test-provisioner");
        assert_eq!(fields["role"], "provisioner");
        assert_eq!(fields["action"], action, "{method} {path}");
        assert_eq!(fields["code"], "scope-forbidden");
    }
    // The key snapshot refused above was never stored: publishing a strict one
    // is a first publication, not a replacement.
    let (status, _) = call(
        &app,
        common::PROVISIONER,
        "PUT",
        format!("{base}/keys/{key}/snapshot"),
        key_snapshot(account, EnforcementMode::Strict),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_provisioner_cannot_reach_an_account_an_operator_created() {
    let (store, app) = app();
    let account = AccountId(10);
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        "/v1/admin/accounts",
        json!({"account_id": account, "initial_balance": 500, "status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let key = KeyId(100);
    let base = format!("/v1/admin/accounts/{account}");
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        format!("{base}/keys"),
        json!({"key_id": key, "max_active_keys": 4}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let before = view(&store, account).await.unwrap();
    assert_eq!(before.origin, AdminAuthority::Operator);

    for (method, path, body) in [
        ("GET", base.clone(), Value::Null),
        ("PUT", format!("{base}/budget"), budget(1)),
        (
            "POST",
            format!("{base}/budget/periods"),
            json!({"period_id": "in_scope", "ends_at": "2030-01-01T00:00:00Z"}),
        ),
        (
            "POST",
            format!("{base}/capacity-class"),
            json!({"capacity_class": "BestEffort"}),
        ),
        (
            "POST",
            format!("{base}/status"),
            json!({"status": "Active"}),
        ),
        (
            "POST",
            format!("{base}/keys"),
            json!({"key_id": KeyId(101), "max_active_keys": 4}),
        ),
        (
            "POST",
            format!("{base}/limits"),
            json!(common::provisioner_template().limits.account_limits()),
        ),
        ("GET", format!("{base}/keys"), Value::Null),
        ("DELETE", format!("{base}/keys/{key}"), Value::Null),
        (
            "PUT",
            format!("{base}/keys/{key}/snapshot"),
            key_snapshot(account, EnforcementMode::Strict),
        ),
        ("DELETE", format!("{base}/keys/{key}/snapshot"), Value::Null),
    ] {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::PROVISIONER, method, &path, body))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {problem}");
        assert_eq!(
            problem["code"], "account-not-provisioned",
            "{method} {path}"
        );
        assert_eq!(
            view(&store, account).await.unwrap(),
            before,
            "{method} {path}"
        );
        let events = audit(&capture);
        assert!(
            events.iter().any(|fields| {
                fields.get("role").map(String::as_str) == Some("provisioner")
                    && fields.get("actor").map(String::as_str) == Some("test-provisioner")
                    && fields.get("code").map(String::as_str) == Some("account-not-provisioned")
            }),
            "{method} {path}: {events:#?}"
        );
        assert!(
            events
                .iter()
                .all(|fields| fields.get("outcome").map(String::as_str) != Some("confirmed")),
            "{method} {path}"
        );
    }
    // The operator's key was never touched.
    let (status, body) = call(
        &app,
        common::OPERATOR,
        "GET",
        format!("{base}/keys"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["keys"].as_array().unwrap().len(), 1);
    assert_eq!(body["keys"][0]["live"], true);

    // An unknown account is 404 for a provisioner too, not a scope refusal.
    let (status, problem) = call(
        &app,
        common::PROVISIONER,
        "GET",
        format!("/v1/admin/accounts/{}/keys", AccountId(404)),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(problem["code"], "unknown-account");
}

/// Every account-scoped route a provisioner reaches, against `account`.
fn account_routes(account: AccountId, key: KeyId) -> Vec<(&'static str, String, Value)> {
    let base = format!("/v1/admin/accounts/{account}");
    vec![
        ("GET", base.clone(), Value::Null),
        ("PUT", format!("{base}/budget"), budget(1)),
        (
            "POST",
            format!("{base}/budget/periods"),
            json!({"period_id": "in_scope", "ends_at": "2030-01-01T00:00:00Z"}),
        ),
        (
            "POST",
            format!("{base}/capacity-class"),
            json!({"capacity_class": "BestEffort"}),
        ),
        (
            "POST",
            format!("{base}/status"),
            json!({"status": "Active"}),
        ),
        (
            "POST",
            format!("{base}/keys"),
            json!({"key_id": KeyId(account.0 + 5_000), "max_active_keys": 4}),
        ),
        (
            "POST",
            format!("{base}/limits"),
            json!(common::provisioner_template().limits.account_limits()),
        ),
        ("GET", format!("{base}/keys"), Value::Null),
        ("DELETE", format!("{base}/keys/{key}"), Value::Null),
        (
            "PUT",
            format!("{base}/keys/{key}/snapshot"),
            key_snapshot(account, EnforcementMode::Strict),
        ),
        ("DELETE", format!("{base}/keys/{key}/snapshot"), Value::Null),
    ]
}

/// `Assured` is a per-identity grant (#186): the identity that lists it can
/// promote and demote an account it created, publication then follows the
/// ledger's class, and it cannot reach another identity's or an operator's
/// account (#187). An identity that does not list it is refused on its own
/// account.
#[tokio::test]
async fn a_listed_capacity_class_is_granted_only_to_its_identity() {
    let capture = common::EventCapture::default();
    let _guard = capture.on_this_thread();
    let (store, app) = app();
    let theirs = AccountId(185);
    provisioned(&app, theirs).await;
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "POST",
        format!("/v1/admin/accounts/{theirs}/capacity-class"),
        json!({"capacity_class": "Assured"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "scope-forbidden");
    assert_eq!(
        view(&store, theirs).await.unwrap().capacity_class,
        CapacityClass::BestEffort,
        "a refused grant moves nothing"
    );

    let account = AccountId(186);
    let key = provisioned_by(&app, common::ASSURED_PROVISIONER, account).await;
    let base = format!("/v1/admin/accounts/{account}");
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        format!("{base}/capacity-class"),
        json!({"capacity_class": "Assured"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        view(&store, account).await.unwrap().capacity_class,
        CapacityClass::Assured
    );
    let mut snapshot = key_snapshot(account, EnforcementMode::Strict);
    snapshot["snapshot"]["capacity_class"] = json!("Assured");
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "PUT",
        format!("{base}/keys/{key}/snapshot"),
        snapshot,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "an approved template publishes at the ledger's class: {body}"
    );
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        format!("{base}/capacity-class"),
        json!({"capacity_class": "BestEffort"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        view(&store, account).await.unwrap().capacity_class,
        CapacityClass::BestEffort
    );

    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        format!("/v1/admin/accounts/{theirs}/capacity-class"),
        json!({"capacity_class": "Assured"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["code"], "account-not-owned",
        "the grant reaches only this identity's accounts (#187)"
    );
    assert_eq!(
        view(&store, theirs).await.unwrap().capacity_class,
        CapacityClass::BestEffort
    );

    let operators = AccountId(187);
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        "/v1/admin/accounts",
        json!({"account_id": operators, "initial_balance": 0, "status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        format!("/v1/admin/accounts/{operators}/capacity-class"),
        json!({"capacity_class": "BestEffort"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        format!("/v1/admin/accounts/{operators}/capacity-class"),
        json!({"capacity_class": "Assured"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "account-not-provisioned");
    assert_eq!(
        view(&store, operators).await.unwrap().capacity_class,
        CapacityClass::BestEffort,
        "a listed class reaches only provisioned accounts"
    );
    let refusals: Vec<_> = audit(&capture)
        .into_iter()
        .filter(|event| {
            event.get("action").map(String::as_str) == Some("set_capacity_class")
                && event.get("outcome").map(String::as_str) == Some("refused")
        })
        .collect();
    assert_eq!(refusals.len(), 3, "{refusals:?}");
}

/// Ownership is per identity (#187): a provisioner reaches the accounts it
/// created and no other provisioner's, on every account-scoped route, and each
/// refusal is audited before the store moves.
#[tokio::test]
async fn a_provisioner_cannot_reach_another_provisioners_account() {
    let (store, app) = app();
    let account = AccountId(188);
    let key = provisioned(&app, account).await;
    let before = view(&store, account).await.unwrap();
    assert_eq!(
        before.created_by.as_ref().map(|creator| creator.as_str()),
        Some("test-provisioner")
    );
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "GET",
        format!("/v1/admin/accounts/{account}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["created_by"], "test-provisioner");

    for (method, path, body) in account_routes(account, key) {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::ASSURED_PROVISIONER, method, &path, body))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {problem}");
        assert_eq!(problem["code"], "account-not-owned", "{method} {path}");
        assert_eq!(
            problem["title"], "account was created by another provisioner identity",
            "{method} {path}"
        );
        assert_eq!(
            view(&store, account).await.unwrap(),
            before,
            "{method} {path}"
        );
        let events = audit(&capture);
        assert!(
            events.iter().any(|fields| {
                fields.get("actor").map(String::as_str) == Some("test-assured-provisioner")
                    && fields.get("code").map(String::as_str) == Some("account-not-owned")
                    && fields.get("reason").map(String::as_str)
                        == Some("account was created by another provisioner identity")
            }),
            "{method} {path}: {events:#?}"
        );
        assert!(
            events
                .iter()
                .all(|fields| fields.get("outcome").map(String::as_str) != Some("confirmed")),
            "{method} {path}"
        );
    }
}

/// A provisioner's check that finds no account, or cannot read one, is audited
/// as one `failed` event with no `started`, on every account-scoped route: a
/// probe of identifiers is as visible as a refusal for them (#187).
#[tokio::test]
async fn a_provisioners_unresolved_account_check_is_audited() {
    let (store, app) = app();
    let missing = AccountId(190);
    for (method, path, body) in account_routes(missing, KeyId(1)) {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::PROVISIONER, method, &path, body))
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {problem}");
        assert_eq!(problem["code"], "unknown-account", "{method} {path}");
        let events = audit(&capture);
        assert_eq!(events.len(), 1, "{method} {path}: {events:#?}");
        assert_eq!(events[0]["outcome"], "failed", "{method} {path}");
        assert_eq!(events[0]["code"], "unknown-account", "{method} {path}");
        assert_eq!(events[0]["status"], "404", "{method} {path}");
        assert_eq!(events[0]["actor"], "test-provisioner", "{method} {path}");
    }
    assert!(view(&store, missing).await.is_none());

    // An operator's read of an unknown account is a read, and reads are not
    // audited.
    let capture = common::EventCapture::default();
    let (status, _) = capture
        .during(call(
            &app,
            common::OPERATOR,
            "GET",
            format!("/v1/admin/accounts/{missing}"),
            Value::Null,
        ))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(audit(&capture).is_empty());

    let inner = MemoryStore::new(GrantPolicy::default()).unwrap();
    let failing = delegating::DelegatingStore::wrapping(inner).on_account_view(|_, _| async move {
        Err(tollgate_store::StoreError("injected read failure".into()))
    });
    let app = router(ServerState {
        store: Arc::new(failing),
        clock: Arc::new(SystemClock),
        security: common::security(),
        issuer: None,
    });
    for (method, path, body) in account_routes(missing, KeyId(1)) {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::PROVISIONER, method, &path, body))
            .await;
        assert!(status.is_server_error(), "{method} {path}: {problem}");
        let events = audit(&capture);
        assert_eq!(events.len(), 1, "{method} {path}: {events:#?}");
        assert_eq!(events[0]["outcome"], "failed", "{method} {path}");
        assert_eq!(events[0]["code"], problem["code"].as_str().unwrap());
    }
}

/// An account provisioned before creators were recorded belongs to the one
/// identity the manifest names (#187), and to no other provisioner.
#[tokio::test]
async fn an_unattributed_account_belongs_to_the_identity_the_manifest_names() {
    let (inner, app) = app();
    let account = AccountId(189);
    let (status, _) = call(
        &app,
        common::PROVISIONER,
        "POST",
        "/v1/admin/accounts",
        json!({"account_id": account, "initial_balance": 0, "status": "Suspended"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    // As the store holds one a provisioner created before creators were
    // recorded: the handler and the store both read it as unattributed.
    inner.forget_account_creator(account);
    let path = format!("/v1/admin/accounts/{account}/status");
    let (status, problem) = call(
        &app,
        common::PROVISIONER,
        "POST",
        &path,
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{problem}");
    assert_eq!(
        problem["code"], "account-not-owned",
        "an identity that does not own unattributed accounts cannot reach one"
    );
    assert_eq!(
        problem["title"],
        "account has no recorded creator and this identity does not own such accounts"
    );
    let (status, problem) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        &path,
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{problem}");
    assert_eq!(
        AdminStore::account_view(&*inner, account)
            .await
            .unwrap()
            .unwrap()
            .status,
        AccountStatus::Active
    );
}

/// Ownership is enforced by the store itself, not only by the handlers'
/// earlier check (#187). A store whose account read wrongly names the caller as
/// the creator gets every provisioner write past the handler, and each is
/// still refused `account-not-owned` by the store operation that would make
/// it, audited as `failed`, with nothing moved. Reads are the handlers' alone:
/// they change nothing, and their check is made on the very view returned.
#[tokio::test]
async fn the_store_refuses_another_identitys_account_whatever_the_handler_read() {
    let (inner, honest) = app();
    let account = AccountId(191);
    let key = provisioned(&honest, account).await;
    let store = delegating::DelegatingStore::wrapping(Arc::clone(&inner)).on_account_view(
        |inner, account| async move {
            Ok(AdminStore::account_view(&*inner, account)
                .await?
                .map(|view| AccountView {
                    created_by: Some(
                        tollgate_store::ProvisionerIdentity::new("test-assured-provisioner")
                            .unwrap(),
                    ),
                    ..view
                }))
        },
    );
    let misled = router(ServerState {
        store: Arc::new(store),
        clock: Arc::new(SystemClock),
        security: common::security(),
        issuer: Some(Arc::new(tollgate_auth::HmacRegistry::new(
            ISSUER_SECRET.as_bytes(),
        ))),
    });
    let before = view(&inner, account).await.unwrap();
    for (method, path, body) in account_routes(account, key)
        .into_iter()
        .filter(|(method, _, _)| *method != "GET")
    {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(
                &misled,
                common::ASSURED_PROVISIONER,
                method,
                &path,
                body,
            ))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {problem}");
        assert_eq!(problem["code"], "account-not-owned", "{method} {path}");
        assert_eq!(
            view(&inner, account).await.unwrap(),
            before,
            "{method} {path}"
        );
        assert!(
            audit(&capture).iter().any(
                |fields| fields["outcome"] == "failed" && fields["code"] == "account-not-owned"
            ),
            "{method} {path}: refused by the store, not the handler"
        );
    }
}

#[tokio::test]
async fn an_operator_suspension_holds_against_provisioner_activation() {
    let (store, app) = app();
    let account = AccountId(11);
    provisioned(&app, account).await;
    let status_path = format!("/v1/admin/accounts/{account}/status");

    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        &status_path,
        json!({"status": "Suspended"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let held = view(&store, account).await.unwrap();
    assert_eq!(held.status_set_by, AdminAuthority::Operator);

    // Retrying signup cannot lift an abuse suspension.
    let capture = common::EventCapture::default();
    let (status, problem) = capture
        .during(call(
            &app,
            common::PROVISIONER,
            "POST",
            &status_path,
            json!({"status": "Active"}),
        ))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(problem["code"], "operator-hold");
    assert_eq!(view(&store, account).await.unwrap(), held);
    assert!(
        audit(&capture)
            .iter()
            .any(|fields| fields["outcome"] == "failed"
                && fields["role"] == "provisioner"
                && fields["code"] == "operator-hold")
    );

    // An operator lifts it; a provisioner's repeat is then a no-op that keeps
    // the operator as the status author.
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        &status_path,
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &app,
        common::PROVISIONER,
        "POST",
        &status_path,
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let lifted = view(&store, account).await.unwrap();
    assert_eq!(lifted.status, AccountStatus::Active);
    assert_eq!(lifted.status_set_by, AdminAuthority::Operator);

    // Closed stays terminal whoever asks.
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "POST",
        &status_path,
        json!({"status": "Closed"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, problem) = call(
        &app,
        common::PROVISIONER,
        "POST",
        &status_path,
        json!({"status": "Active"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(problem["code"], "account-closed");
}

#[tokio::test]
async fn a_refused_role_is_audited_with_its_actor_role_and_action() {
    let (_store, app) = app();
    for (token, method, path, actor, role, action) in [
        (
            common::INSTANCE,
            "POST",
            "/v1/admin/accounts",
            "test-instance",
            "instance",
            "POST /v1/admin/accounts",
        ),
        (
            common::OPERATOR,
            "POST",
            "/v1/leases/acquire",
            "test-operator",
            "operator",
            "POST /v1/leases/acquire",
        ),
        (
            common::PROVISIONER,
            "GET",
            "/v1/keys",
            "test-provisioner",
            "provisioner",
            "GET /v1/keys",
        ),
    ] {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, token, method, path, json!({})))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
        assert_eq!(problem["code"], "scope-forbidden");
        let events = audit(&capture);
        assert_eq!(events.len(), 1, "{events:#?}");
        let fields = &events[0];
        assert_eq!(fields["outcome"], "refused");
        assert_eq!(fields["actor"], actor);
        assert_eq!(fields["role"], role);
        assert_eq!(fields["action"], action);
        assert_eq!(fields["resource"], path);
        assert!(
            !format!("{fields:?}").contains(token),
            "no credential logged"
        );
    }
}

#[tokio::test]
async fn provisioner_generation_extremes_cannot_block_operator_transitions() {
    for offered in [u64::MAX, i64::MAX as u64] {
        let (store, app) = app();
        let account = AccountId(12);
        let key = provisioned(&app, account).await;
        let base = format!("/v1/admin/accounts/{account}");
        let mut body = key_snapshot(account, EnforcementMode::Strict);
        body["snapshot"]["generation"] = json!(offered);
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(
                &app,
                common::PROVISIONER,
                "PUT",
                format!("{base}/keys/{key}/snapshot"),
                body,
            ))
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{problem}");
        // The HTTP route must select store allocation; the operator path
        // remains caller-generation ordered (covered by api.rs).
        let events = audit(&capture);
        assert!(
            events
                .iter()
                .any(|e| e.get("outcome").map(String::as_str) == Some("confirmed"))
        );
        for (suffix, body) in [
            ("capacity-class", json!({"capacity_class": "Assured"})),
            ("status", json!({"status": "Suspended"})),
            ("status", json!({"status": "Closed"})),
        ] {
            let (status, problem) = call(
                &app,
                common::OPERATOR,
                "POST",
                format!("{base}/{suffix}"),
                body,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{suffix}: {problem}");
        }
        let view = view(&store, account).await.unwrap();
        assert_eq!(view.status, AccountStatus::Closed);
        assert_eq!(view.status_set_by, AdminAuthority::Operator);
        assert_eq!(view.capacity_class, CapacityClass::Assured);
    }
}

#[tokio::test]
async fn unapproved_snapshot_fields_are_audited_before_any_store_call() {
    let app = router(ServerState {
        store: Arc::new(delegating::RejectingStore::new(
            "policy refusal must precede every store call",
        )),
        clock: Arc::new(SystemClock),
        security: common::security(),
        issuer: None,
    });
    let account = AccountId(43);
    let path = format!("/v1/admin/accounts/{account}/keys/{}/snapshot", KeyId(1043));
    let approved = key_snapshot(account, EnforcementMode::Strict);
    let mut changed = Vec::new();
    for (field, value) in [
        ("permissions", json!(1)),
        (
            "policy_revision",
            json!(tollgate_core::PolicyRevision([1; 32])),
        ),
        ("enforcement_mode", json!({"Elastic": {"overage_cap": 1}})),
    ] {
        let mut body = approved.clone();
        body["snapshot"][field] = value;
        changed.push(body);
    }
    for (field, value) in [
        ("fixed_request", json!(0)),
        ("minimum_charge", json!(0)),
        ("weights", json!([0])),
        ("permissions", json!([1])),
    ] {
        let mut body = approved.clone();
        body["snapshot"]["cost_table"][field] = value;
        changed.push(body);
    }
    for (field, value) in [
        ("max_items_per_request", json!(2)),
        ("rate_units_per_second", json!(1)),
        ("rate_burst_units", json!(1)),
        ("weighted_rate_enabled", json!(true)),
        ("max_concurrent_requests", json!(1)),
        ("principal_max_concurrent_requests", json!(1)),
        ("request_rate_per_second", json!(1)),
    ] {
        let mut body = approved.clone();
        body["snapshot"]["limits"][field] = value;
        if field == "request_rate_per_second" {
            body["snapshot"]["limits"]["request_burst"] = json!(1);
        }
        // Principal concurrency requires an account bound to deserialize.
        if field == "principal_max_concurrent_requests" {
            body["snapshot"]["limits"]["max_concurrent_requests"] = json!(2);
        }
        changed.push(body);
    }
    for body in changed {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, common::PROVISIONER, "PUT", &path, body.clone()))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}: {problem}");
        assert_eq!(problem["code"], "scope-forbidden");
        let events = audit(&capture);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["outcome"], "refused");
        assert_eq!(events[0]["role"], "provisioner");
        assert_eq!(events[0]["action"], "publish_key_snapshot");
        assert_eq!(events[0]["actor"], "test-provisioner");
        assert_eq!(events[0]["code"], "scope-forbidden");
    }
}

#[tokio::test]
async fn unapproved_account_limits_are_audited_before_any_store_call() {
    let app = router(ServerState {
        store: Arc::new(delegating::RejectingStore::new(
            "limits refusal must precede every store call",
        )),
        clock: Arc::new(SystemClock),
        security: common::security(),
        issuer: None,
    });
    let path = format!("/v1/admin/accounts/{}/limits", AccountId(205));
    let paid = common::paid_provisioner_template().limits.account_limits();
    let mut other = json!(paid);
    other["rate_burst_units"] = json!(401);
    for (actor, limits) in [
        (common::PROVISIONER, other),
        (common::ASSURED_PROVISIONER, json!(paid)),
    ] {
        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(call(&app, actor, "POST", &path, limits))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{problem}");
        assert_eq!(problem["code"], "scope-forbidden");
        let events = audit(&capture);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["outcome"], "refused");
        assert_eq!(events[0]["action"], "set_account_limits");
        assert_eq!(events[0]["role"], "provisioner");
        assert_eq!(events[0]["code"], "scope-forbidden");
    }
}

#[tokio::test]
async fn a_provisioner_can_upgrade_and_downgrade_limits_until_an_operator_holds_them() {
    use tollgate_store::{SnapshotResolution, SnapshotSource};

    let (store, app) = app();
    let account = AccountId(205);
    let base = format!("/v1/admin/accounts/{account}");
    let path = format!("{base}/limits");
    let actor = common::PROVISIONER;
    let first = provisioned(&app, account).await;
    let second = KeyId(first.0 + 1);
    let (status, body) = call(
        &app,
        actor,
        "POST",
        format!("{base}/keys"),
        json!({"key_id": second, "max_active_keys": 4}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let free = common::provisioner_template().limits;
    let paid = common::paid_provisioner_template().limits;
    for key in [first, second] {
        let (status, body) = call(
            &app,
            actor,
            "PUT",
            format!("{base}/keys/{key}/snapshot"),
            key_snapshot(account, EnforcementMode::Strict),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    }
    let principals = store.principals().await.unwrap().unwrap();
    assert_eq!(principals.len(), 2);
    let capture = common::EventCapture::default();
    for (revision, limits) in [(2, paid), (3, free)] {
        let (status, body) = capture
            .during(call(
                &app,
                actor,
                "POST",
                &path,
                json!(limits.account_limits()),
            ))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({"republished": 2, "unreadable": 0}));
        for &principal in &principals {
            let SnapshotResolution::Present(live) = store.snapshot(principal).await.unwrap() else {
                panic!("principal {principal} has a live snapshot");
            };
            assert_eq!((live.limits, live.limits_revision), (limits, revision));
        }
        for key in [first, second] {
            let mut snapshot = key_snapshot(account, EnforcementMode::Strict);
            snapshot["snapshot"]["limits"] = json!(limits);
            let (status, body) = call(
                &app,
                actor,
                "PUT",
                format!("{base}/keys/{key}/snapshot"),
                snapshot,
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        }
    }
    let events = audit(&capture);
    let upgrade = events
        .iter()
        .find(|event| event["outcome"] == "confirmed")
        .unwrap();
    assert_eq!(upgrade["role"], "provisioner");
    assert!(upgrade["before"].contains("revision: 1"));
    assert!(upgrade["after"].contains("revision: 2"));

    let (status, body) = call(
        &app,
        common::OPERATOR,
        "POST",
        &path,
        json!(free.account_limits()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["republished"], 0);
    let (status, body) = call(&app, actor, "GET", &base, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["limits_held"], true);

    let capture = common::EventCapture::default();
    let (status, problem) = capture
        .during(call(
            &app,
            actor,
            "POST",
            &path,
            json!(paid.account_limits()),
        ))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{problem}");
    assert_eq!(problem["code"], "operator-hold");
    assert!(audit(&capture).iter().any(|event| {
        event["role"] == "provisioner"
            && event["outcome"] == "failed"
            && event["code"] == "operator-hold"
    }));
    let (status, body) = call(&app, actor, "POST", &path, json!(free.account_limits())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"republished": 0, "unreadable": 0}));
}

/// Account limits are stamped into every live snapshot, so a credential policy
/// an operator published holds them even when the operator never called the
/// limits route (#205). Repeating the stamped limits changes nothing and is
/// allowed.
#[tokio::test]
async fn an_operators_key_policy_holds_the_accounts_limits_against_the_provisioner() {
    let (_store, app) = app();
    let account = AccountId(205);
    let key = provisioned(&app, account).await;
    let base = format!("/v1/admin/accounts/{account}");
    let (status, body) = call(
        &app,
        common::OPERATOR,
        "PUT",
        format!("{base}/keys/{key}/snapshot"),
        key_snapshot(account, EnforcementMode::Strict),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, body) = call(&app, common::PROVISIONER, "GET", &base, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["key_policy_held"], true);
    assert_eq!(body["limits_held"], false);

    let path = format!("{base}/limits");
    let capture = common::EventCapture::default();
    let paid = common::paid_provisioner_template().limits.account_limits();
    let (status, problem) = capture
        .during(call(&app, common::PROVISIONER, "POST", &path, json!(paid)))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{problem}");
    assert_eq!(problem["code"], "operator-hold");
    assert!(audit(&capture).iter().any(|event| {
        event["role"] == "provisioner"
            && event["outcome"] == "failed"
            && event["code"] == "operator-hold"
    }));
    let free = common::provisioner_template().limits.account_limits();
    let (status, body) = call(&app, common::PROVISIONER, "POST", &path, json!(free)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"republished": 0, "unreadable": 0}));
}

#[tokio::test]
async fn template_reload_changes_future_publications_and_bad_reload_preserves_approval() {
    use tollgate_server::config::SecurityLoader;
    use tollgate_store::{Clock, SnapshotResolution, SnapshotSource};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    let mut manifest = json!({
        "policy_templates": {"standard": common::provisioner_template()},
        "bearers": [{"identity": "signup", "role": "provisioner", "token_file": "token",
            "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]
    });
    std::fs::write(&path, manifest.to_string()).unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    let app = router(ServerState {
        store: Arc::clone(&store),
        clock: Arc::new(SystemClock),
        security: Arc::clone(&security),
        issuer: Some(Arc::new(tollgate_auth::HmacRegistry::new(
            ISSUER_SECRET.as_bytes(),
        ))),
    });
    let account = AccountId(44);
    let key = provisioned(&app, account).await;
    let endpoint = format!("/v1/admin/accounts/{account}/keys/{key}/snapshot");
    let approved = key_snapshot(account, EnforcementMode::Strict);
    assert_eq!(
        call(
            &app,
            common::PROVISIONER,
            "PUT",
            &endpoint,
            approved.clone()
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    // The durable snapshot and its generation survive a refused replacement.
    let principal = store.principals().await.unwrap().unwrap()[0];
    let before = match store.snapshot(principal).await.unwrap() {
        SnapshotResolution::Present(snapshot) => snapshot.generation,
        other => panic!("expected live snapshot: {other:?}"),
    };
    manifest["policy_templates"]["standard"]["permissions"] = json!(1);
    std::fs::write(&path, manifest.to_string()).unwrap();
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    loader.install(loaded, &security).unwrap();
    assert_eq!(
        call(
            &app,
            common::PROVISIONER,
            "PUT",
            &endpoint,
            approved.clone()
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    match store.snapshot(principal).await.unwrap() {
        SnapshotResolution::Present(snapshot) => assert_eq!(snapshot.generation, before),
        other => panic!("expected unchanged snapshot: {other:?}"),
    }
    let mut newly_approved = approved;
    newly_approved["snapshot"]["permissions"] = json!(1);
    assert_eq!(
        call(
            &app,
            common::PROVISIONER,
            "PUT",
            &endpoint,
            newly_approved.clone()
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    manifest["bearers"][0]["allowed_policy_templates"] = json!(["missing"]);
    std::fs::write(&path, manifest.to_string()).unwrap();
    assert!(loader.load(SystemClock.now()).await.is_err());
    assert_eq!(
        call(&app, common::PROVISIONER, "PUT", &endpoint, newly_approved)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn operators_can_publish_policies_outside_provisioner_templates() {
    let (_store, app) = app();
    let account = AccountId(45);
    let key = provisioned(&app, account).await;
    let endpoint = format!("/v1/admin/accounts/{account}/keys/{key}/snapshot");
    let mut free = key_snapshot(account, EnforcementMode::Strict);
    free["snapshot"]["cost_table"]["fixed_request"] = json!(0);
    free["snapshot"]["cost_table"]["minimum_charge"] = json!(0);
    assert_eq!(
        call(&app, common::PROVISIONER, "PUT", &endpoint, free.clone())
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&app, common::OPERATOR, "PUT", &endpoint, free).await.0,
        StatusCode::NO_CONTENT
    );
}

/// A schedule and a key policy an operator sets hold against the provisioner
/// too (#186): its plan sync can neither change nor clear the operator's
/// allowance, nor write any of the account's credential policies once an
/// operator has written one, a credential it issues afterwards included, so
/// revoking and reissuing does not escape the hold. Agreeing with the
/// operator's schedule, and withdrawing an already withdrawn policy, succeed
/// and change nothing. Each refusal is found in the store, so it is a
/// `failed` audit event.
#[tokio::test]
async fn an_operators_budget_and_key_policy_hold_against_the_provisioner() {
    let (store, app) = app();
    let account = AccountId(186);
    let key = provisioned(&app, account).await;
    let budget_path = format!("/v1/admin/accounts/{account}/budget");
    let snapshot_path = format!("/v1/admin/accounts/{account}/keys/{key}/snapshot");
    let refused = |method: &'static str, path: String, body: Value| {
        let app = app.clone();
        async move {
            let capture = common::EventCapture::default();
            let (status, problem) = capture
                .during(call(&app, common::PROVISIONER, method, &path, body))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {problem}");
            assert_eq!(problem["code"], "operator-hold", "{method} {path}");
            assert!(
                audit(&capture)
                    .iter()
                    .any(|fields| fields["outcome"] == "failed"
                        && fields["role"] == "provisioner"
                        && fields["code"] == "operator-hold"),
                "{method} {path}"
            );
        }
    };

    let (status, body) = call(&app, common::PROVISIONER, "PUT", &budget_path, budget(100)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call(&app, common::OPERATOR, "PUT", &budget_path, budget(50)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let held = view(&store, account).await.unwrap();
    assert!(held.budget_held);
    refused("PUT", budget_path.clone(), budget(100)).await;
    refused("PUT", budget_path.clone(), json!({"budget": null})).await;
    let (status, body) = call(&app, common::PROVISIONER, "PUT", &budget_path, budget(50)).await;
    assert_eq!(status, StatusCode::OK, "agreeing is not refused: {body}");
    assert_eq!(view(&store, account).await.unwrap(), held);

    let template = key_snapshot(account, EnforcementMode::Strict);
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "PUT",
        &snapshot_path,
        template.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let mut operators = key_snapshot(account, EnforcementMode::Strict);
    operators["snapshot"]["generation"] = json!(50);
    operators["snapshot"]["cost_table"]["minimum_charge"] = json!(0);
    let (status, body) = call(&app, common::OPERATOR, "PUT", &snapshot_path, operators).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    refused("PUT", snapshot_path.clone(), template.clone()).await;
    refused("DELETE", snapshot_path.clone(), Value::Null).await;
    assert!(view(&store, account).await.unwrap().key_policy_held);

    let (status, body) = call(
        &app,
        common::OPERATOR,
        "DELETE",
        &snapshot_path,
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    refused("PUT", snapshot_path.clone(), template).await;
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "DELETE",
        &snapshot_path,
        Value::Null,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "withdrawing a withdrawn policy changes nothing: {body}"
    );

    // Revoke the held credential and issue another: revocation and issuance
    // are never held, but the new credential's policy is the operator's.
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "DELETE",
        format!("/v1/admin/accounts/{account}/keys/{key}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let reissued = KeyId(account.0 + 7_000);
    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "POST",
        format!("/v1/admin/accounts/{account}/keys"),
        json!({"key_id": reissued, "max_active_keys": 4}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    refused(
        "PUT",
        format!("/v1/admin/accounts/{account}/keys/{reissued}/snapshot"),
        key_snapshot(account, EnforcementMode::Strict),
    )
    .await;

    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "GET",
        format!("/v1/admin/accounts/{account}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["budget_held"], true);
    assert_eq!(body["key_policy_held"], true);
}

/// A class an operator sets holds against the provisioner (#186): a
/// provisioner whose identity lists `Assured` cannot restore it after an
/// operator moved the account to `BestEffort`, nor demote an account an
/// operator promoted. Repeating the operator's class, one its grant lists,
/// succeeds and changes nothing, so a plan sync that agrees is not refused. The refusal is found in
/// the store transaction, so it is a `failed` audit event.
#[tokio::test]
async fn an_operator_capacity_class_holds_against_the_provisioner() {
    let (store, app) = app();
    let account = AccountId(188);
    provisioned_by(&app, common::ASSURED_PROVISIONER, account).await;
    let class = format!("/v1/admin/accounts/{account}/capacity-class");
    let set = |actor: &'static str, target: &'static str| {
        let (app, class) = (app.clone(), class.clone());
        async move {
            call(
                &app,
                actor,
                "POST",
                class,
                json!({"capacity_class": target}),
            )
            .await
        }
    };
    let (status, body) = set(common::ASSURED_PROVISIONER, "Assured").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let promoted = view(&store, account).await.unwrap();
    assert!(!promoted.capacity_class_held);

    for (operator, refused) in [("BestEffort", "Assured"), ("Assured", "BestEffort")] {
        let (status, body) = set(common::OPERATOR, operator).await;
        assert_eq!(status, StatusCode::OK, "{operator}: {body}");
        let held = view(&store, account).await.unwrap();
        assert!(held.capacity_class_held);

        let capture = common::EventCapture::default();
        let (status, problem) = capture
            .during(set(common::ASSURED_PROVISIONER, refused))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{refused}: {problem}");
        assert_eq!(problem["code"], "operator-hold");
        assert_eq!(view(&store, account).await.unwrap(), held, "{refused}");
        assert!(
            audit(&capture)
                .iter()
                .any(|fields| fields["outcome"] == "failed"
                    && fields["role"] == "provisioner"
                    && fields["action"] == "set_capacity_class"
                    && fields["code"] == "operator-hold"),
            "{refused}"
        );

        let (status, body) = set(common::ASSURED_PROVISIONER, operator).await;
        assert_eq!(status, StatusCode::OK, "{operator}: {body}");
        assert_eq!(view(&store, account).await.unwrap(), held, "{operator}");
    }
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "GET",
        format!("/v1/admin/accounts/{account}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["capacity_class_held"], true);
}

/// A billing-cycle schedule body for the budget route (#186).
fn billing_budget(allowance: u64) -> Value {
    json!({"budget": {"allowance": allowance, "period": "BillingCycle", "rollover": "None"}})
}

/// `ends_at` for a period `days` from now, as the wire carries it.
fn ends_in(days: i64) -> Value {
    use tollgate_store::Clock as _;
    json!(
        SystemClock
            .now()
            .checked_add(jiff::SignedDuration::from_hours(24 * days))
            .unwrap()
            .to_string()
    )
}

/// A provisioner starts billing periods on its own billing-cycle accounts,
/// bounded by its ceiling under the deposit's lock; every refusal carries its
/// published code and moves nothing (#186).
#[tokio::test]
async fn a_provisioner_starts_bounded_idempotent_billing_periods() {
    let (store, app) = app();
    let account = AccountId(186);
    provisioned_by(&app, common::ASSURED_PROVISIONER, account).await;
    let base = format!("/v1/admin/accounts/{account}");
    let periods = format!("{base}/budget/periods");
    let deposited = |view: Option<AccountView>| view.unwrap().conservation.deposited;

    let ends = ends_in(30);
    let start = |id: &str, ends: &Value| json!({"period_id": id, "ends_at": ends});
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        &periods,
        start("in_1", &ends),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "not-billing-cycle");

    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "PUT",
        format!("{base}/budget"),
        billing_budget(600),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        deposited(view(&store, account).await),
        CostUnits(0),
        "a schedule deposits nothing"
    );

    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        &periods,
        start("in_1", &ends),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "started");
    assert_eq!(body["period"]["allowance"], 600);
    assert_eq!(deposited(view(&store, account).await), CostUnits(600));
    let ended = body["period"]["ends_at"].clone();
    let (status, body) = call(&app, common::ASSURED_PROVISIONER, "GET", &base, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["billing_period_end"], ended,
        "the account read reports the end a new start must not precede"
    );

    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        &periods,
        start("in_1", &ends),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["outcome"], "already_started",
        "a retried event moves nothing"
    );
    for (id, ends, status, code) in [
        (
            "in_1",
            ends_in(31),
            StatusCode::CONFLICT,
            "billing-period-conflict",
        ),
        (
            "in_0",
            ends_in(29),
            StatusCode::CONFLICT,
            "billing-period-superseded",
        ),
        // In the open cycle, an amendment past its 45-day bound can never
        // start, and the next cycle must wait for this one to end.
        (
            "in_2",
            ends_in(46),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid-period-end",
        ),
        (
            "in_2",
            ends_in(59),
            StatusCode::CONFLICT,
            "billing-cycle-open",
        ),
        // A past end is earlier than the open period's, so order refuses it
        // first.
        (
            "in_2",
            ends_in(-1),
            StatusCode::CONFLICT,
            "billing-period-superseded",
        ),
    ] {
        let (got, body) = call(
            &app,
            common::ASSURED_PROVISIONER,
            "POST",
            &periods,
            start(id, &ends),
        )
        .await;
        assert_eq!(
            (got, body["code"].as_str()),
            (status, Some(code)),
            "{id}: {body}"
        );
    }
    assert_eq!(
        deposited(view(&store, account).await),
        CostUnits(600),
        "refusals move nothing"
    );

    // The ceiling is the identity's, checked against the schedule the store
    // holds: an operator's larger schedule cannot be started by the provisioner.
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "PUT",
        format!("{base}/budget"),
        billing_budget(common::PROVISIONER_MAX_BUDGET + 1),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(
        &app,
        common::ASSURED_PROVISIONER,
        "POST",
        &periods,
        start("in_2", &ends_in(32)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "scope-forbidden");
    assert_eq!(deposited(view(&store, account).await), CostUnits(600));
    let (status, body) = call(
        &app,
        common::OPERATOR,
        "POST",
        &periods,
        start("in_2", &ends),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "an operator has no ceiling: {body}");
    assert_eq!(body["outcome"], "amended");
    assert_eq!(
        body["deposited"],
        common::PROVISIONER_MAX_BUDGET + 1 - 600,
        "an upgrade keeping the billing date gains only the increase"
    );

    // An upgrade that resets the billing date opens a new cycle (#194): what
    // was left expires and the full allowance is deposited.
    let (status, _) = call(
        &app,
        common::OPERATOR,
        "PUT",
        format!("{base}/budget"),
        billing_budget(common::PROVISIONER_MAX_BUDGET + 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(
        &app,
        common::OPERATOR,
        "POST",
        &periods,
        start("in_reset", &ends_in(32)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "started");
    assert_eq!(body["expired"], common::PROVISIONER_MAX_BUDGET + 1);
    assert_eq!(
        body["period"]["allowance"],
        common::PROVISIONER_MAX_BUDGET + 2
    );
    assert_eq!(
        deposited(view(&store, account).await),
        CostUnits(2 * common::PROVISIONER_MAX_BUDGET + 3),
        "the full new allowance"
    );

    let (status, body) = call(
        &app,
        common::PROVISIONER,
        "POST",
        &periods,
        start("in_3", &ends_in(33)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        body["code"], "account-not-owned",
        "only the creating identity starts its periods"
    );
}

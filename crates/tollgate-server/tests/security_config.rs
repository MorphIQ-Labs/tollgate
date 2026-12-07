mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::json;
use std::sync::Arc;
use tollgate_auth::{CredentialVerifier, HmacRegistry};
use tollgate_server::config::SecurityLoader;
use tollgate_server::security::{ControlIdentity, Role, SecurityPolicy, ServerSecurity};
use tollgate_server::transport::{TlsConfig, certificate_fingerprint, is_loopback};
use tollgate_server::{ServerState, router};
use tollgate_store::{Clock, GrantPolicy, MemoryStore, SystemClock};
use tower::ServiceExt;

/// An identity is an audit actor: a name is 1 to 128 identifier characters.
#[test]
fn an_identity_name_is_a_bounded_identifier() {
    let named = |name: &str| ControlIdentity::new(name, Role::Instance);
    for name in [
        "a".to_owned(),
        "a".repeat(127),
        "a".repeat(128),
        "ops@a.b_c:d/e-9".to_owned(),
    ] {
        assert_eq!(named(&name).unwrap().name(), name);
    }
    for name in [
        String::new(),
        "a".repeat(129),
        "a".repeat(4_096),
        "two words".to_owned(),
        "line\nbreak".to_owned(),
        "caf\u{e9}".to_owned(),
    ] {
        assert!(named(&name).is_err(), "{name:?}");
    }
}

/// A provisioner's authority is its limits, so no identity holds the role
/// without them.
#[test]
fn a_provisioner_identity_cannot_be_built_without_limits() {
    let error = ControlIdentity::new("signup", Role::Provisioner)
        .expect_err("an unbounded provisioner must be refused");
    assert!(error.0.contains("provisioner"), "{error}");
}

#[tokio::test]
async fn security_reload_stages_validates_and_only_then_replaces() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    let token_path = directory.path().join("instance.token");
    std::fs::write(&token_path, common::INSTANCE).unwrap();
    let manifest = json!({ "bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}] });
    std::fs::write(&path, manifest.to_string()).unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    let app = router(ServerState {
        store: MemoryStore::new(GrantPolicy::default()).unwrap(),
        clock: Arc::new(SystemClock),
        security: Arc::clone(&security),
        issuer: None,
    });
    assert!(
        loader.load(SystemClock.now()).await.unwrap().is_none(),
        "unchanged input does not rotate"
    );
    std::fs::write(&path, "{broken manifest").unwrap();
    assert!(loader.load(SystemClock.now()).await.is_err());
    let call = |token: &str| {
        app.clone().oneshot(
            Request::builder()
                .uri("/v1/snapshots")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
    };
    assert_eq!(
        call(common::INSTANCE).await.unwrap().status(),
        StatusCode::OK
    );
    std::fs::write(&path, manifest.to_string()).unwrap();
    const REPLACEMENT: &str = "replacement-instance-credential-fixture";
    std::fs::write(&token_path, REPLACEMENT).unwrap();
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    // Loading alone does not make a credential authoritative.
    assert_eq!(
        call(REPLACEMENT).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    loader.install(loaded, &security).unwrap();
    assert_eq!(call(REPLACEMENT).await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        call(common::INSTANCE).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    std::fs::write(&token_path, "invalid").unwrap();
    assert!(loader.load(SystemClock.now()).await.is_err());
    assert_eq!(call(REPLACEMENT).await.unwrap().status(), StatusCode::OK);
    std::fs::write(&path, "{}").unwrap();
    let withdrawn = loader.load(SystemClock.now()).await.unwrap().unwrap();
    loader.install(withdrawn, &security).unwrap();
    assert_eq!(
        call(REPLACEMENT).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

/// The owned reloader applies changed files by itself, keeps the last valid
/// generation while the files are broken, and applies the next valid one. The
/// test only edits files and lets time pass.
#[tokio::test(start_paused = true)]
async fn the_reloader_applies_file_changes_and_recovers_from_a_broken_manifest() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    let token_path = directory.path().join("instance.token");
    std::fs::write(&token_path, common::INSTANCE).unwrap();
    let manifest = json!({ "bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}] }).to_string();
    std::fs::write(&path, &manifest).unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    let app = router(ServerState {
        store: MemoryStore::new(GrantPolicy::default()).unwrap(),
        clock: Arc::new(SystemClock),
        security: Arc::clone(&security),
        issuer: None,
    });
    let _reloader =
        tollgate_server::config::SecurityReloader::spawn(loader, security, Arc::new(SystemClock));
    let status = async |token: &str| {
        let request = Request::builder()
            .uri("/v1/snapshots")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request).await.unwrap().status()
    };
    let accepted = async |token: &str| {
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while status(token).await != StatusCode::OK {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        })
        .await
        .expect("the reloader must apply the changed files");
    };

    const REPLACEMENT: &str = "replacement-instance-credential-fixture";
    std::fs::write(&token_path, REPLACEMENT).unwrap();
    accepted(REPLACEMENT).await;
    assert_eq!(status(common::INSTANCE).await, StatusCode::UNAUTHORIZED);

    std::fs::write(&path, "{broken manifest").unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    assert_eq!(status(REPLACEMENT).await, StatusCode::OK);

    const REPAIRED: &str = "repaired-instance-credential-fixture";
    std::fs::write(&token_path, REPAIRED).unwrap();
    std::fs::write(&path, &manifest).unwrap();
    accepted(REPAIRED).await;
    assert_eq!(status(REPLACEMENT).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_failed_install_is_retried_and_cannot_remove_tls() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("instance.token"), common::INSTANCE).unwrap();
    std::fs::write(&path, json!({ "bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}] }).to_string()).unwrap();
    let certificates = common::certificates();
    let tls = TlsConfig::from_pem(
        certificates.server.as_bytes(),
        certificates.server_key.as_bytes(),
        None,
    )
    .unwrap();
    let security = ServerSecurity::new(common::policy(), Some(tls)).unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    assert!(loader.install(loaded, &security).is_err());
    assert!(security.encrypted());
    assert!(loader.load(SystemClock.now()).await.unwrap().is_some());
}

#[tokio::test]
async fn file_boundaries_are_part_of_the_rotation_fingerprint() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("a"), "a".repeat(64)).unwrap();
    std::fs::write(directory.path().join("b"), "b".repeat(64)).unwrap();
    std::fs::write(
        &path,
        json!({ "bearers": [
        {"identity": "a", "role": "instance", "token_file": "a"},
        {"identity": "b", "role": "operator", "token_file": "b"}
    ] })
        .to_string(),
    )
    .unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let _security = loader.start(loaded).unwrap();
    // Concatenated bytes remain equal, but both credentials have changed.
    std::fs::write(directory.path().join("a"), "a".repeat(64) + "b").unwrap();
    std::fs::write(directory.path().join("b"), "b".repeat(63)).unwrap();
    assert!(loader.load(SystemClock.now()).await.unwrap().is_some());
}

#[tokio::test]
async fn malformed_or_ambiguous_credentials_cannot_become_authoritative() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::INSTANCE).unwrap();
    for manifest in [
        json!({"unexpected": true}),
        json!({"bearers": [{"identity": "actor", "role": "superuser", "token_file": "token"}]}),
        json!({"bearers": [{"identity": "actor\ninjected", "role": "instance", "token_file": "token"}]}),
        json!({"bearers": [{"identity": "actor", "role": "instance", "token_file": "missing"}]}),
        json!({"bearers": [
            {"identity": "actor", "role": "instance", "token_file": "token"},
            {"identity": "actor", "role": "operator", "token_file": "token"}]}),
        json!({"bearers": [{"identity": "actor", "role": "instance", "token_file": "token", "unexpected": true}]}),
    ] {
        std::fs::write(&path, manifest.to_string()).unwrap();
        assert!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_err()
        );
    }
}

/// A provisioner entry needs its budget ceiling, and no other role may carry
/// one, whichever credential source names it (#39). Google subjects are
/// covered beside the loader's key fetch in `config.rs`.
#[tokio::test]
async fn a_provisioner_entry_requires_its_ceiling_and_no_other_role_takes_one() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    let certificates = common::certificates();
    std::fs::write(directory.path().join("client.pem"), &certificates.client).unwrap();
    for (entry, valid) in [
        (
            json!({"policy_templates": {"standard": common::provisioner_template()}, "bearers": [{"identity": "signup", "role": "provisioner", "token_file": "token", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]}),
            true,
        ),
        (
            json!({"policy_templates": {"standard": common::provisioner_template()}, "bearers": [{"identity": "signup", "role": "provisioner", "token_file": "token"}]}),
            false,
        ),
        (
            json!({"bearers": [{"identity": "ops", "role": "operator", "token_file": "token", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]}),
            false,
        ),
        (
            json!({"bearers": [{"identity": "svc", "role": "instance", "token_file": "token", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]}),
            false,
        ),
        (
            json!({"policy_templates": {"standard": common::provisioner_template()}, "certificates": [{"identity": "signup", "role": "provisioner", "certificate": "client.pem", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]}),
            true,
        ),
        (
            json!({"policy_templates": {"standard": common::provisioner_template()}, "certificates": [{"identity": "signup", "role": "provisioner", "certificate": "client.pem"}]}),
            false,
        ),
        (
            json!({"certificates": [{"identity": "ops", "role": "operator", "certificate": "client.pem", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]}),
            false,
        ),
    ] {
        std::fs::write(&path, entry.to_string()).unwrap();
        assert_eq!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_ok(),
            valid,
            "{entry}"
        );
    }

    // A loaded provisioner bearer reaches the shared admin routes and no other.
    std::fs::write(
        &path,
        json!({"policy_templates": {"standard": common::provisioner_template()}, "bearers": [{"identity": "signup", "role": "provisioner", "token_file": "token", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}]})
            .to_string(),
    )
    .unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let app = router(ServerState {
        store: MemoryStore::new(GrantPolicy::default()).unwrap(),
        clock: Arc::new(SystemClock),
        security: loader.start(loaded).unwrap(),
        issuer: None,
    });
    for (path, expected) in [
        ("/v1/admin/accounts", StatusCode::CREATED),
        (
            "/v1/admin/accounts/00000000000000000000000000000001/deposit",
            StatusCode::FORBIDDEN,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("authorization", format!("Bearer {}", common::PROVISIONER))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"account_id": "00000000000000000000000000000001", "initial_balance": 0, "status": "Suspended", "units": 1})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{path}");
    }
}

#[tokio::test]
async fn static_credential_files_enforce_both_length_bounds_and_visible_framing() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    let token = directory.path().join("instance.token");
    std::fs::write(&path, json!({"bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}]}).to_string()).unwrap();
    for (bytes, valid) in [
        (vec![], false),
        (vec![b'a'; 31], false),
        (vec![b'a'; 32], true),
        (vec![b'a'; 16377], true),
        (vec![b'a'; 16378], false),
        (vec![b' '; 32], false),
        (vec![b'\t'; 32], false),
        (vec![0xff; 32], false),
        ([vec![b'a'; 32], b"\r\n".to_vec()].concat(), true),
    ] {
        std::fs::write(&token, bytes).unwrap();
        assert_eq!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_ok(),
            valid
        );
    }
}

#[test]
fn certificate_configuration_checks_trust_key_pairs_and_handshake_bounds() {
    let a = common::certificates();
    let b = common::certificates();
    for (cert, key, ca) in [
        ("", a.server_key.as_str(), None),
        (a.server.as_str(), "", None),
        (a.server.as_str(), b.server_key.as_str(), None),
        (a.server.as_str(), a.server_key.as_str(), Some("broken CA")),
    ] {
        assert!(
            TlsConfig::from_pem(cert.as_bytes(), key.as_bytes(), ca.map(str::as_bytes)).is_err()
        );
    }
    let identity = ControlIdentity::new("client", Role::Instance).unwrap();
    let fingerprint = certificate_fingerprint(a.client.as_bytes()).unwrap();
    assert_ne!(
        fingerprint,
        certificate_fingerprint(a.other_client.as_bytes()).unwrap()
    );
    assert!(certificate_fingerprint(format!("{}{}", a.client, a.ca).as_bytes()).is_err());
    assert!(
        ServerSecurity::new(
            SecurityPolicy::new()
                .with_certificate(fingerprint, identity.clone())
                .unwrap(),
            None
        )
        .is_err()
    );
    assert!(
        SecurityPolicy::new()
            .with_certificate(fingerprint, identity.clone())
            .unwrap()
            .with_certificate(fingerprint, identity)
            .is_err()
    );
    let tls = TlsConfig::from_pem(a.server.as_bytes(), a.server_key.as_bytes(), None).unwrap();
    let certificate_policy = SecurityPolicy::new()
        .with_certificate(
            fingerprint,
            ControlIdentity::new("client", Role::Instance).unwrap(),
        )
        .unwrap();
    assert!(
        ServerSecurity::new(certificate_policy, Some(tls.clone())).is_err(),
        "a TLS listener without a client CA cannot map certificate identities"
    );
    for duration in [std::time::Duration::ZERO, std::time::Duration::MAX] {
        assert!(
            tls.clone()
                .with_handshake_limits(duration, std::num::NonZeroUsize::new(1).unwrap())
                .is_err()
        );
    }
    for address in ["127.0.0.1", "::1", "::ffff:127.0.0.1"] {
        assert!(is_loopback(address.parse().unwrap()));
    }
    for address in ["0.0.0.0", "::", "::ffff:10.0.0.1", "192.168.1.1"] {
        assert!(!is_loopback(address.parse().unwrap()));
    }
}

const ISSUER_SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// A manifest with one instance bearer and, optionally, an issuer file.
fn write_issuer_manifest(directory: &std::path::Path, issuer: Option<&[u8]>) -> std::path::PathBuf {
    let path = directory.join("security.json");
    std::fs::write(directory.join("instance.token"), common::INSTANCE).unwrap();
    let mut manifest = json!({ "bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}] });
    if let Some(secret) = issuer {
        std::fs::write(directory.join("issuer.secret"), secret).unwrap();
        manifest["issuer"] = json!({"secret_file": "issuer.secret"});
    }
    std::fs::write(&path, manifest.to_string()).unwrap();
    path
}

/// The format is exact so that one stored value keys issuer and verifiers
/// identically: an uppercase spelling would be a different HMAC key.
#[tokio::test]
async fn issuer_secret_files_must_be_exactly_64_lowercase_hex_characters() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(directory.path(), Some(ISSUER_SECRET.as_bytes()));
    let secret = directory.path().join("issuer.secret");
    for (bytes, valid) in [
        (ISSUER_SECRET.as_bytes().to_vec(), true),
        (format!("{ISSUER_SECRET}\n").into_bytes(), true),
        (format!("{ISSUER_SECRET}\r\n").into_bytes(), true),
        (format!("{ISSUER_SECRET}\n\n").into_bytes(), false),
        (vec![], false),
        (ISSUER_SECRET.as_bytes()[..63].to_vec(), false),
        (format!("{ISSUER_SECRET}0").into_bytes(), false),
        (ISSUER_SECRET.to_uppercase().into_bytes(), false),
        (format!("{}g", &ISSUER_SECRET[..63]).into_bytes(), false),
        (format!(" {}", &ISSUER_SECRET[..63]).into_bytes(), false),
    ] {
        std::fs::write(&secret, &bytes).unwrap();
        assert_eq!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_ok(),
            valid,
            "{:?}",
            String::from_utf8_lossy(&bytes)
        );
    }
    std::fs::remove_file(&secret).unwrap();
    assert!(
        SecurityLoader::new(&path)
            .load(SystemClock.now())
            .await
            .is_err(),
        "a named issuer file that is missing refuses the configuration"
    );
}

/// Operator and issuer authority cannot collapse into one secret.
#[tokio::test]
async fn an_issuer_secret_equal_to_a_bearer_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(directory.path(), Some(ISSUER_SECRET.as_bytes()));
    std::fs::write(
        directory.path().join("instance.token"),
        format!("{ISSUER_SECRET}\n"),
    )
    .unwrap();
    let Err(error) = SecurityLoader::new(&path).load(SystemClock.now()).await else {
        panic!("an issuer secret shared with a bearer must be refused");
    };
    assert_eq!(
        error.to_string(),
        "issuer secret must differ from every bearer credential"
    );
}

/// The HMAC key is the file's 64 characters as bytes — what every verifier
/// handed the same value as text already uses — not their decoded value.
#[tokio::test]
async fn the_manifest_issuer_keys_on_the_file_text() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(
        directory.path(),
        Some(format!("{ISSUER_SECRET}\n").as_bytes()),
    );
    let mut loader = SecurityLoader::new(&path);
    assert!(loader.issuer().is_none(), "no issuer before start");
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let _security = loader.start(loaded).unwrap();
    let minted = loader
        .issuer()
        .expect("the manifest configures an issuer")
        .mint(tollgate_core::KeyId(7))
        .unwrap();
    let verifier = |key: &[u8]| {
        let registry = HmacRegistry::new(key);
        registry.install([(minted.principal, minted.digest, None)]);
        registry
            .verify(&minted.secret)
            .map(|verified| verified.principal)
    };
    assert_eq!(verifier(ISSUER_SECRET.as_bytes()), Some(minted.principal));
    let decoded: Vec<u8> = (0..32)
        .map(|i| u8::from_str_radix(&ISSUER_SECRET[2 * i..2 * i + 2], 16).unwrap())
        .collect();
    assert_eq!(
        verifier(&decoded),
        None,
        "the decoded bytes are not the key"
    );
}

#[tokio::test]
async fn a_manifest_without_an_issuer_configures_none() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(directory.path(), None);
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let _security = loader.start(loaded).unwrap();
    assert!(loader.issuer().is_none());
}

/// A stray edit or half-finished rotation of the issuer file cannot freeze
/// certificate or bearer rotation: the rest of the manifest installs, the
/// live issuer keeps minting, and the pending change is reported once.
#[tokio::test]
async fn an_issuer_change_is_deferred_without_blocking_other_rotation() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(directory.path(), Some(ISSUER_SECRET.as_bytes()));
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    let live = loader.issuer().unwrap();
    let app = router(ServerState {
        store: MemoryStore::new(GrantPolicy::default()).unwrap(),
        clock: Arc::new(SystemClock),
        security: Arc::clone(&security),
        issuer: None,
    });
    let call = |token: &str| {
        app.clone().oneshot(
            Request::builder()
                .uri("/v1/snapshots")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
    };

    const REPLACEMENT: &str = "replacement-instance-credential-fixture";
    const OTHER: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
    let capture = common::EventCapture::default();
    let _guard = capture.on_this_thread();
    std::fs::write(directory.path().join("instance.token"), REPLACEMENT).unwrap();
    std::fs::write(directory.path().join("issuer.secret"), OTHER).unwrap();
    let staged = loader.load(SystemClock.now()).await.unwrap().unwrap();
    loader.install(staged, &security).unwrap();
    assert_eq!(call(REPLACEMENT).await.unwrap().status(), StatusCode::OK);
    assert!(loader.issuer_change_pending());
    assert!(
        Arc::ptr_eq(&live, &loader.issuer().unwrap()),
        "only a restart replaces the issuer"
    );
    assert!(
        loader.load(SystemClock.now()).await.unwrap().is_none(),
        "the installed manifest is not retried every five seconds"
    );

    // Withdrawing the issuer entirely is a change too.
    let manifest = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, json!({ "bearers": [{"identity": "instance", "role": "instance", "token_file": "instance.token"}] }).to_string()).unwrap();
    let staged = loader.load(SystemClock.now()).await.unwrap().unwrap();
    loader.install(staged, &security).unwrap();
    assert!(loader.issuer_change_pending());
    assert!(loader.issuer().is_some());

    // Restoring the live secret clears the pending state.
    std::fs::write(&path, manifest).unwrap();
    std::fs::write(directory.path().join("issuer.secret"), ISSUER_SECRET).unwrap();
    let staged = loader.load(SystemClock.now()).await.unwrap().unwrap();
    loader.install(staged, &security).unwrap();
    assert!(!loader.issuer_change_pending());

    let events = capture.events();
    let pending: Vec<_> = events
        .iter()
        .filter(|event| {
            event.fields.get("reason").map(String::as_str) == Some("issuer-change-requires-restart")
        })
        .collect();
    assert_eq!(
        pending.len(),
        2,
        "once per distinct staged issuer: {events:?}"
    );
    assert!(
        pending
            .iter()
            .all(|event| event.level == tracing::Level::WARN)
    );
    let rendered = format!("{events:?}");
    for secret in [ISSUER_SECRET, OTHER] {
        assert!(!rendered.contains(secret), "{rendered}");
    }
}

/// An invalid issuer is a failed load like any other malformed file: the
/// whole reload is refused and the live generation keeps serving.
#[tokio::test]
async fn an_invalid_issuer_on_reload_keeps_the_live_generation() {
    let directory = tempfile::tempdir().unwrap();
    let path = write_issuer_manifest(directory.path(), Some(ISSUER_SECRET.as_bytes()));
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    let app = router(ServerState {
        store: MemoryStore::new(GrantPolicy::default()).unwrap(),
        clock: Arc::new(SystemClock),
        security: Arc::clone(&security),
        issuer: None,
    });
    for (token, issuer) in [
        (common::INSTANCE.to_owned(), "too-short".to_owned()),
        (ISSUER_SECRET.to_owned(), ISSUER_SECRET.to_owned()),
    ] {
        std::fs::write(directory.path().join("instance.token"), &token).unwrap();
        std::fs::write(directory.path().join("issuer.secret"), &issuer).unwrap();
        assert!(loader.load(SystemClock.now()).await.is_err());
        let status = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/snapshots")
                    .header("authorization", format!("Bearer {}", common::INSTANCE))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status();
        assert_eq!(status, StatusCode::OK, "the live generation still serves");
        assert!(!loader.issuer_change_pending());
    }
}

#[tokio::test]
async fn manifest_policy_allowlists_fail_closed_for_bearers_and_certificates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    std::fs::write(
        directory.path().join("client.pem"),
        common::certificates().client,
    )
    .unwrap();
    for (source, credential) in [
        ("bearers", json!({"token_file": "token"})),
        ("certificates", json!({"certificate": "client.pem"})),
    ] {
        let mut entry = credential;
        entry["identity"] = json!("signup");
        entry["role"] = json!("provisioner");
        entry["max_budget_allowance"] = json!(1000);
        let mut manifest =
            json!({"policy_templates": {"standard": common::provisioner_template()}});
        for allowed in [None, Some(json!([])), Some(json!(["missing"]))] {
            entry
                .as_object_mut()
                .unwrap()
                .remove("allowed_policy_templates");
            if let Some(allowed) = allowed {
                entry["allowed_policy_templates"] = allowed;
            }
            manifest[source] = json!([entry.clone()]);
            std::fs::write(&path, manifest.to_string()).unwrap();
            assert!(
                SecurityLoader::new(&path)
                    .load(SystemClock.now())
                    .await
                    .is_err(),
                "{manifest}"
            );
        }
        entry["allowed_policy_templates"] = json!(["standard"]);
        manifest[source] = json!([entry.clone()]);
        std::fs::write(&path, manifest.to_string()).unwrap();
        assert!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_ok()
        );
        // A valid allowlist belongs only to provisioners, even without a ceiling.
        entry
            .as_object_mut()
            .unwrap()
            .remove("max_budget_allowance");
        for role in ["operator", "instance"] {
            entry["role"] = json!(role);
            manifest[source] = json!([entry.clone()]);
            std::fs::write(&path, manifest.to_string()).unwrap();
            assert!(
                SecurityLoader::new(&path)
                    .load(SystemClock.now())
                    .await
                    .is_err()
            );
        }
        entry["role"] = json!("provisioner");
        entry["max_budget_allowance"] = json!(1000);
        manifest[source] = json!([entry]);
        manifest["policy_templates"]["standard"]["limits"]["rate_units_per_second"] = json!(0);
        std::fs::write(&path, manifest.to_string()).unwrap();
        assert!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_err()
        );
    }
}

/// The manifest's TLS material rotates under a running server, and a
/// replacement the loader cannot read, or one the server refuses to install,
/// leaves the previous certificate and credentials serving. The test only edits
/// files, lets the owned reloader's interval pass, and connects.
#[tokio::test]
async fn the_reloader_rotates_tls_and_keeps_the_previous_material_when_refused() {
    use tollgate_client::{BearerToken, HttpStore, HttpStoreConfig, StaticBearer};
    use tollgate_server::config::SecurityReloader;
    use tollgate_store::SnapshotSource;

    let capture = common::EventCapture::default();
    let _subscriber = capture.on_this_thread();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("instance.token"), common::INSTANCE).unwrap();
    let write = |name: &str, contents: &str| {
        std::fs::write(directory.path().join(name), contents).unwrap();
    };
    let bearers =
        json!([{"identity": "instance", "role": "instance", "token_file": "instance.token"}]);
    let manifest = json!({
        "bearers": bearers,
        "certificates": [{"identity": "peer", "role": "instance", "certificate": "client.pem"}],
        "tls": {"certificate": "server.pem", "private_key": "server.key", "client_ca": "ca.pem"},
    });
    let install = |certificates: &common::Certificates| {
        write("server.pem", &certificates.server);
        write("server.key", &certificates.server_key);
        write("ca.pem", &certificates.ca);
        write("client.pem", &certificates.client);
    };
    let first = common::certificates();
    install(&first);
    std::fs::write(&path, manifest.to_string()).unwrap();
    let mut loader = SecurityLoader::new(&path);
    let loaded = loader.load(SystemClock.now()).await.unwrap().unwrap();
    let security = loader.start(loaded).unwrap();
    assert!(security.encrypted());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(tollgate_server::serve(
        listener,
        ServerState {
            store: MemoryStore::new(GrantPolicy::default()).unwrap(),
            clock: Arc::new(SystemClock),
            security: Arc::clone(&security),
            issuer: None,
        },
        std::time::Duration::from_secs(3_600),
        async {
            drop(stopped.await);
        },
    ));
    // A new client, so every probe handshakes against the live material. The
    // certificate identity exercises the client CA, the bearer the token.
    let reaches = async |certificates: &common::Certificates, bearer: bool| {
        let mut config = HttpStoreConfig {
            root_ca_pem: Some(certificates.ca.clone().into_bytes()),
            ..Default::default()
        };
        if bearer {
            config.bearer = Some(StaticBearer::new(
                BearerToken::new(common::INSTANCE).unwrap(),
            ));
        } else {
            config.identity_pem = Some(
                format!("{}{}", certificates.client, certificates.client_key)
                    .into_bytes()
                    .into(),
            );
        }
        HttpStore::with_config(format!("https://{address}"), config)
            .unwrap()
            .principals()
            .await
            .is_ok()
    };
    assert!(reaches(&first, false).await);

    let _reloader = SecurityReloader::spawn(loader, Arc::clone(&security), Arc::new(SystemClock));
    // Move the reloader's five-second timer forward, then give its file reads
    // real time, until `done` holds.
    let reload_until = async |done: &dyn Fn() -> bool| {
        for _ in 0..200 {
            if done() {
                return;
            }
            tokio::time::pause();
            tokio::time::advance(std::time::Duration::from_secs(5)).await;
            tokio::time::resume();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the reloader made no expected progress");
    };
    let logged = |message: &str| {
        capture
            .events()
            .iter()
            .filter(|event| {
                event
                    .fields
                    .get("message")
                    .is_some_and(|logged| logged.contains(message))
            })
            .count()
    };

    let second = common::certificates();
    install(&second);
    // A pass may observe the files half written, so wait for the whole set.
    let mut rotated = false;
    for _ in 0..100 {
        reload_until(&{
            let seen = logged("security configuration replaced");
            move || logged("security configuration replaced") > seen
        })
        .await;
        if reaches(&second, false).await {
            rotated = true;
            break;
        }
    }
    assert!(rotated, "the new certificate and client CA serve");
    assert!(!reaches(&first, true).await, "the old certificate is gone");

    // Unreadable replacement: a key that does not match its certificate.
    write("server.key", &first.server_key);
    reload_until(&|| logged("security reload failed") > 0).await;
    assert!(reaches(&second, false).await);
    write("server.key", &second.server_key);

    // Readable but refused: a reload cannot remove TLS.
    std::fs::write(&path, json!({"bearers": bearers}).to_string()).unwrap();
    reload_until(&|| logged("security replacement refused") > 0).await;
    assert!(security.encrypted());
    assert!(
        reaches(&second, false).await,
        "the previous policy still maps the peer"
    );

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

/// One identity owns accounts with no recorded creator, so no account has two
/// provisioner owners (#187). The same identity under two schemes is one owner.
#[tokio::test]
async fn at_most_one_provisioner_identity_owns_unattributed_accounts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    std::fs::write(
        directory.path().join("client.pem"),
        common::certificates().client,
    )
    .unwrap();
    let entry = |identity: &str, owns: bool| {
        json!({
            "identity": identity,
            "role": "provisioner",
            "max_budget_allowance": 1000,
            "allowed_policy_templates": ["standard"],
            "owns_unattributed_accounts": owns,
        })
    };
    for (bearer, certificate, loads) in [
        (entry("signup", true), entry("billing", false), true),
        (entry("signup", true), entry("billing", true), false),
        (entry("signup", true), entry("signup", true), true),
        (entry("signup", false), entry("billing", false), true),
    ] {
        let mut bearer = bearer;
        bearer["token_file"] = json!("token");
        let mut certificate = certificate;
        certificate["certificate"] = json!("client.pem");
        let manifest = json!({
            "policy_templates": {"standard": common::provisioner_template()},
            "bearers": [bearer],
            "certificates": [certificate],
        });
        std::fs::write(&path, manifest.to_string()).unwrap();
        assert_eq!(
            SecurityLoader::new(&path)
                .load(SystemClock.now())
                .await
                .is_ok(),
            loads,
            "{manifest}"
        );
    }
}

/// A misplaced ownership flag is reported as itself (#187). The single-owner
/// rule runs after every entry has resolved its role, so an operator entry
/// carrying the flag beside the real owner is refused for being an operator
/// with provisioner limits, not for being a second owner it never was.
#[tokio::test]
async fn a_misplaced_ownership_flag_is_reported_as_misplaced() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    std::fs::write(
        directory.path().join("client.pem"),
        common::certificates().client,
    )
    .unwrap();
    let manifest = json!({
        "policy_templates": {"standard": common::provisioner_template()},
        "bearers": [{
            "token_file": "token",
            "identity": "signup",
            "role": "provisioner",
            "max_budget_allowance": 1000,
            "allowed_policy_templates": ["standard"],
            "owns_unattributed_accounts": true,
        }],
        "certificates": [{
            "certificate": "client.pem",
            "identity": "ops",
            "role": "operator",
            "owns_unattributed_accounts": true,
        }],
    });
    std::fs::write(&path, manifest.to_string()).unwrap();
    let error = SecurityLoader::new(&path)
        .load(SystemClock.now())
        .await
        .err()
        .expect("an operator cannot own unattributed accounts");
    assert_eq!(
        error.to_string(),
        "provisioner limits apply only to a provisioner identity"
    );
}

/// `allowed_capacity_classes` reaches a provisioner through every credential
/// scheme, and no other role (#186). Google subjects are covered beside the
/// loader's own tests. A list without `BestEffort` is refused only once the
/// list reaches the provisioner's limits, so a path that dropped the key would
/// load that entry and fail here.
#[tokio::test]
async fn capacity_classes_reach_provisioners_through_bearers_and_certificates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("security.json");
    std::fs::write(directory.path().join("token"), common::PROVISIONER).unwrap();
    std::fs::write(
        directory.path().join("client.pem"),
        common::certificates().client,
    )
    .unwrap();
    for (source, credential) in [
        ("bearers", json!({"token_file": "token"})),
        ("certificates", json!({"certificate": "client.pem"})),
    ] {
        let manifest_with = |entry: serde_json::Value| {
            let mut manifest =
                json!({"policy_templates": {"standard": common::provisioner_template()}});
            manifest[source] = json!([entry]);
            manifest
        };
        let mut entry = credential.clone();
        entry["identity"] = json!("signup");
        entry["role"] = json!("provisioner");
        entry["max_budget_allowance"] = json!(1000);
        entry["allowed_policy_templates"] = json!(["standard"]);
        for (classes, loads) in [
            (json!(["BestEffort", "Assured"]), true),
            (json!(["Assured"]), false),
        ] {
            entry["allowed_capacity_classes"] = classes.clone();
            let manifest = manifest_with(entry.clone());
            std::fs::write(&path, manifest.to_string()).unwrap();
            assert_eq!(
                SecurityLoader::new(&path)
                    .load(SystemClock.now())
                    .await
                    .is_ok(),
                loads,
                "{source} {classes}"
            );
        }
        for role in ["operator", "instance"] {
            let mut misplaced = credential.clone();
            misplaced["identity"] = json!("ops");
            misplaced["role"] = json!(role);
            misplaced["allowed_capacity_classes"] = json!(["BestEffort"]);
            let manifest = manifest_with(misplaced);
            std::fs::write(&path, manifest.to_string()).unwrap();
            assert!(
                SecurityLoader::new(&path)
                    .load(SystemClock.now())
                    .await
                    .is_err(),
                "{source} {role}"
            );
        }
    }
}

/// The single owner of unattributed accounts is enforced where every policy is
/// installed, not only by the manifest loader, so an embedder that builds a
/// policy in code cannot give two identities every unattributed account
/// (#187). A refused replacement keeps the installed generation.
#[test]
fn a_programmatic_policy_cannot_name_two_owners_of_unattributed_accounts() {
    use tollgate_server::security::ProvisionerLimits;

    let owner = |name: &str| {
        ControlIdentity::provisioner(
            name,
            ProvisionerLimits::new(
                tollgate_core::CostUnits(common::PROVISIONER_MAX_BUDGET),
                vec![common::provisioner_template()],
            )
            .unwrap()
            .owning_unattributed_accounts(),
        )
        .unwrap()
    };
    let tokens: [&[u8]; 2] = [
        b"fixture-first-owner-credential-187-only",
        b"fixture-second-owner-credential-187-only",
    ];
    let scheme = |secret: &[u8], token: &[u8], identity: ControlIdentity| {
        let verifier = Arc::new(HmacRegistry::new(secret));
        verifier.install_credentials([token]);
        let principal = verifier.verify(token).unwrap().principal;
        (
            verifier as Arc<dyn CredentialVerifier + Send + Sync>,
            [(principal, identity)],
        )
    };

    // Two owners in one scheme, and one in each of two schemes.
    let registry = Arc::new(HmacRegistry::new(b"fixture-server-secret-187"));
    registry.install_credentials(tokens);
    let verifier: Arc<dyn CredentialVerifier + Send + Sync> = registry.clone();
    let one_scheme = SecurityPolicy::new()
        .with_bearer(
            verifier.clone(),
            [
                (
                    verifier.verify(tokens[0]).unwrap().principal,
                    owner("first"),
                ),
                (
                    verifier.verify(tokens[1]).unwrap().principal,
                    owner("second"),
                ),
            ],
        )
        .unwrap();
    let (first, first_ids) = scheme(b"fixture-first-secret-187", tokens[0], owner("first"));
    let (second, second_ids) = scheme(b"fixture-second-secret-187", tokens[1], owner("second"));
    let two_schemes = || {
        SecurityPolicy::new()
            .with_bearer(first.clone(), first_ids.clone())
            .unwrap()
            .with_bearer(second.clone(), second_ids.clone())
            .unwrap()
    };
    assert!(ServerSecurity::new(one_scheme, None).is_err());
    assert!(ServerSecurity::new(two_schemes(), None).is_err());

    // One identity under two schemes is one owner.
    let (again, again_ids) = scheme(b"fixture-again-secret-187", tokens[1], owner("first"));
    let shared = SecurityPolicy::new()
        .with_bearer(first.clone(), first_ids.clone())
        .unwrap()
        .with_bearer(again, again_ids)
        .unwrap();
    let security = ServerSecurity::new(shared, None).expect("one owner installs");

    assert!(
        security.replace(two_schemes(), None).is_err(),
        "a replacement is held to the same rule"
    );
    assert!(
        security.replace(common::policy(), None).is_ok(),
        "the installed generation was kept and can still be replaced"
    );
}

/// A policy whose single HMAC scheme maps one token to each identity given.
fn one_scheme_policy(identities: Vec<ControlIdentity>) -> SecurityPolicy {
    let registry = Arc::new(HmacRegistry::new(b"fixture-server-secret-187-names"));
    let tokens: Vec<Vec<u8>> = (0..identities.len())
        .map(|index| format!("fixture-name-credential-187-{index}").into_bytes())
        .collect();
    registry.install_credentials(tokens.iter().map(Vec::as_slice));
    let verifier: Arc<dyn CredentialVerifier + Send + Sync> = registry;
    let mapped: Vec<_> = tokens
        .iter()
        .zip(identities)
        .map(|(token, identity)| (verifier.verify(token).unwrap().principal, identity))
        .collect();
    SecurityPolicy::new().with_bearer(verifier, mapped).unwrap()
}

fn provisioner_limits() -> tollgate_server::security::ProvisionerLimits {
    tollgate_server::security::ProvisionerLimits::new(
        tollgate_core::CostUnits(common::PROVISIONER_MAX_BUDGET),
        vec![common::provisioner_template()],
    )
    .unwrap()
}

/// A provisioner name is what a provisioned account records as its creator
/// (#187), so every entry carrying it must grant one authority, and no other
/// role may share it. Checked where every policy is installed.
#[test]
fn one_provisioner_name_grants_one_authority() {
    let provisioner = |limits| ControlIdentity::provisioner("signup", limits).unwrap();
    let assured = provisioner_limits()
        .with_capacity_classes([
            tollgate_core::CapacityClass::BestEffort,
            tollgate_core::CapacityClass::Assured,
        ])
        .unwrap();
    for (label, other) in [
        (
            "ownership",
            provisioner(provisioner_limits().owning_unattributed_accounts()),
        ),
        ("capacity classes", provisioner(assured)),
        (
            "another role",
            ControlIdentity::new("signup", Role::Operator).unwrap(),
        ),
    ] {
        let policy = one_scheme_policy(vec![provisioner(provisioner_limits()), other]);
        assert!(
            ServerSecurity::new(policy, None).is_err(),
            "one name with differing {label} must not install"
        );
    }
    let agreeing = one_scheme_policy(vec![
        provisioner(provisioner_limits()),
        provisioner(provisioner_limits()),
    ]);
    let security = ServerSecurity::new(agreeing, None).expect("agreeing entries install");
    let differing = one_scheme_policy(vec![
        provisioner(provisioner_limits()),
        provisioner(provisioner_limits().owning_unattributed_accounts()),
    ]);
    assert!(
        security.replace(differing, None).is_err(),
        "a replacement is held to the same rule"
    );
    // Other roles may still share a name with each other, as before #187.
    let shared = one_scheme_policy(vec![
        ControlIdentity::new("ops", Role::Operator).unwrap(),
        ControlIdentity::new("ops", Role::Instance).unwrap(),
    ]);
    assert!(ServerSecurity::new(shared, None).is_ok());
}

/// An upgrade with an unchanged manifest leaves accounts provisioned before
/// #187 reachable by no provisioner. Installing such a policy says so loudly,
/// once: at startup, and on a replacement that newly leaves them unowned.
/// Reinstalling it, as every Google key refresh does, a refused replacement,
/// naming an owner, or having no provisioner says nothing.
#[test]
fn a_policy_without_an_owner_of_unattributed_accounts_warns() {
    fn warnings<T>(install: impl FnOnce() -> T) -> (T, usize) {
        let capture = common::EventCapture::default();
        let result = {
            let _guard = capture.on_this_thread();
            install()
        };
        let count = capture
            .events()
            .iter()
            .filter(|event| {
                event.level == tracing::Level::WARN
                    && event.fields.get("reason").map(String::as_str)
                        == Some("unattributed-accounts-unowned")
            })
            .count();
        (result, count)
    }
    let provisioner = |name, limits| ControlIdentity::provisioner(name, limits).unwrap();
    let unowned = || one_scheme_policy(vec![provisioner("signup", provisioner_limits())]);
    let owned = || {
        one_scheme_policy(vec![
            provisioner(
                "signup",
                provisioner_limits().owning_unattributed_accounts(),
            ),
            provisioner("other", provisioner_limits()),
        ])
    };
    let operators =
        || one_scheme_policy(vec![ControlIdentity::new("ops", Role::Operator).unwrap()]);

    let (security, count) = warnings(|| ServerSecurity::new(unowned(), None).unwrap());
    assert_eq!(count, 1, "startup with no owner warns");
    let (_, count) = warnings(|| security.replace(unowned(), None).unwrap());
    assert_eq!(
        count, 0,
        "reinstalling an unowned policy does not repeat it"
    );

    let (security, count) = warnings(|| ServerSecurity::new(owned(), None).unwrap());
    assert_eq!(count, 0, "a named owner is silent");
    let conflicting = one_scheme_policy(vec![
        provisioner("signup", provisioner_limits()),
        provisioner(
            "signup",
            provisioner_limits().owning_unattributed_accounts(),
        ),
    ]);
    let (refused, count) = warnings(|| security.replace(conflicting, None));
    assert!(refused.is_err());
    assert_eq!(
        count, 0,
        "a refused replacement installs nothing to warn about"
    );
    let (_, count) = warnings(|| security.replace(unowned(), None).unwrap());
    assert_eq!(count, 1, "dropping the owner on reload warns");

    let (_, count) = warnings(|| ServerSecurity::new(operators(), None).unwrap());
    assert_eq!(count, 0, "no provisioner, nothing to own");
}

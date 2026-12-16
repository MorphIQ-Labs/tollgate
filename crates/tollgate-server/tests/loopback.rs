//! The via-server topology, end to end over real loopback TCP: the same
//! instance stack from the direct-store no-double-spend test — admission
//! engine, lease manager, usage writer — running over `HttpStore` against a
//! live `tollgate-server`. Pluggability made executable: the client code is
//! identical, only the `Arc<dyn LeaseAllocator>`/`Arc<dyn UsageSink>` differ.
//!
//! The workspace denies discarding a fallible call (issue GL-36), because that
//! is how production failures went unseen. This harness's oneshot teardown
//! signals are the exception the rule is not aimed at: the test's assertions
//! are what fail if shutdown misbehaves, and a receiver that has already gone
//! away is the normal end of a test.
#![allow(
    clippy::disallowed_methods,
    reason = "an end-to-end test over real loopback TCP against a live server: wall-clock time is \
              what the server itself runs on, so the harness must speak the same instants"
)]
#![allow(
    clippy::let_underscore_must_use,
    reason = "test teardown discards results the assertions have already read"
)]

mod common;

use std::sync::Arc;

use jiff::{SignedDuration, Timestamp};

use tollgate_admission::{AdmissionEngine, ArcSwapSnapshotMap, NoGate, SnapshotMap};
use tollgate_client::{
    SlotRegistry, SnapshotManager, SnapshotManagerConfig, SystemClock, TrackedPrincipals,
    UsageWriterConfig,
};
use tollgate_core::{
    AccountId, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits, DenyReason,
    DiscardedUsage, FencingToken, Generation, KeyId, LeaseGrant, LeaseId, LocalLease, OpIndex,
    PermissionBits, PolicyRevision, Principal, PublishableSnapshot, RequestId, ResolvedLimits,
    UsageEvent, UsageSource,
};
#[path = "../../tollgate-store/tests/support/delegating.rs"]
mod delegating;
use delegating::DelegatingStore;

use tollgate_store::wire::{API_PREFIX, MAX_INGEST_BODY_BYTES};
use tollgate_store::{
    AccountConfig, AllocateError, GrantPolicy, LeaseAllocator as _, MemoryStore,
    SnapshotResolution, SnapshotSource as _, UsageSink,
};

use tollgate_server::{ServerState, router, serve};

const ACCOUNT: AccountId = AccountId((1u128 << 127) | 1);
const PRINCIPAL: Principal = Principal((1u128 << 127) | 7);
const DEPOSIT: u64 = 5_000;
const COST_PER_REQUEST: u64 = 51;

#[tokio::test]
async fn zero_reclaim_interval_is_rejected() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let error = serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store,
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::ZERO,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[derive(Clone, Copy)]
struct PriceOp;
impl OpIndex for PriceOp {
    fn index(&self) -> usize {
        0
    }
}

/// The consuming application's policy identity for the loopback fixture.
const REVISION: PolicyRevision = PolicyRevision([0xa7; 32]);

fn snapshot() -> Arc<AccountSnapshot> {
    Arc::new(
        AccountSnapshot::builder(
            ACCOUNT,
            Generation(1),
            AccountStatus::Active,
            Timestamp::from_second(4_102_444_800).unwrap(),
            PermissionBits::bit(0),
            ResolvedLimits::new(64)
                .with_weighted_rate(tollgate_core::MAX_RATE_PER_SECOND, u64::from(u32::MAX)),
            Arc::new(
                CostTable::builder(CostUnits(50), CostUnits(50))
                    .weight(&PriceOp, CostUnits(1))
                    .build(),
            ),
        )
        // A stated revision, so the end-to-end path carries a real value
        // rather than the zero an omission would also produce (GL-94).
        .policy_revision(REVISION)
        .build(),
    )
}

fn publishable(snapshot: Arc<AccountSnapshot>) -> PublishableSnapshot {
    PublishableSnapshot::try_new(snapshot).expect("test snapshot limits are valid")
}

fn runtime_config(principal: Principal) -> tollgate_client::InstanceRuntimeConfig {
    tollgate_client::InstanceRuntimeConfig {
        shares: tollgate_client::ShareClaimConfig {
            claim_interval: std::time::Duration::from_secs(1),
            share_ttl: std::time::Duration::from_secs(10),
            claim_timeout: std::time::Duration::from_secs(1),
        },
        snapshot_history_capacity:
            tollgate_admission::ArcSwapSnapshotMap::DEFAULT_GENERATION_CAPACITY,
        snapshots: SnapshotManagerConfig {
            principals: TrackedPrincipals::All {
                seed: vec![principal],
            },
            refresh_interval: std::time::Duration::from_millis(20),
            unknown_ttl: SignedDuration::from_secs(1),
            revoked_ttl: SignedDuration::from_secs(1),
            retry_backoff: std::time::Duration::from_millis(10),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(5),
        },
        leases: tollgate_client::AccountLeaseConfig {
            target_grant: CostUnits(2_000),
            low_water: CostUnits(500),
            lease_ttl: SignedDuration::from_secs(3_600),
            expiry_safety_margin: SignedDuration::from_secs(2),
            poll_interval: std::time::Duration::from_millis(10),
            store_call_timeout: std::time::Duration::from_secs(5),
            shutdown_release_deadline: std::time::Duration::from_secs(10),
        },
        usage: UsageWriterConfig {
            queue_capacity: 64,
            max_batch: 16,
            flush_interval: std::time::Duration::from_millis(10),
            retry_backoff: std::time::Duration::from_millis(10),
            shutdown_drain_deadline: std::time::Duration::from_secs(60),
            ingest_timeout: std::time::Duration::from_secs(5),
        },
        sharding: tollgate_core::LocalSharding::SINGLE,
        idle_account_linger: std::time::Duration::from_millis(30),
        manager_restart_backoff: std::time::Duration::from_millis(10),
        shutdown_deadline: std::time::Duration::from_secs(70),
    }
}

/// A complete body that states a generation and is no snapshot this build can
/// enforce is an answer: unreadable at that generation. Without a generation to
/// order it, it is a failure to answer (INVARIANTS.md GL-22).
#[tokio::test]
async fn a_served_snapshot_that_does_not_decode_resolves_unreadable() {
    use axum::routing::get;

    let mut invalid = (*snapshot()).clone();
    invalid.limits = ResolvedLimits::new(64).with_weighted_rate(u64::from(u32::MAX), 113);
    let invalid = serde_json::to_value(invalid).unwrap();
    // What a newer server publishing a value this build does not know sends.
    let mut unknown_status = serde_json::to_value(&*snapshot()).unwrap();
    unknown_status["status"] = serde_json::json!("Quarantined");
    let generation = snapshot().generation;

    let mut unstamped = unknown_status.clone();
    unstamped.as_object_mut().unwrap().remove("generation");
    let cases = [
        (invalid.to_string(), Some(generation)),
        (unknown_status.to_string(), Some(generation)),
        (unstamped.to_string(), None),
        (r#"{"generation":"7"}"#.to_owned(), None),
        ("<html>gateway</html>".to_owned(), None),
        (r#"{"generation":7"#.to_owned(), None),
    ];
    for (body, expected) in cases {
        let served = body.clone();
        let app = axum::Router::new().route(
            &format!("{API_PREFIX}/snapshots/{{principal}}"),
            get(move || {
                let served = served.clone();
                async move { served }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let answer = common::http(format!("http://{address}"))
            .snapshot(PRINCIPAL)
            .await;
        match (expected, answer) {
            (Some(expected), Ok(SnapshotResolution::Unreadable { generation })) => {
                assert_eq!(generation, expected, "{body}");
            }
            (None, Err(error)) => assert!(
                error.0.contains("snapshot decode"),
                "unexpected error for {body}: {error}"
            ),
            (_, answer) => panic!("unexpected answer for {body}: {answer:?}"),
        }
        server.abort();
    }
}

/// A served snapshot whose rate is above the ceiling (#197), as a server that
/// predates it may serve, is still present: the reader keeps serving it at the
/// rate governor has always enforced, rather than withdrawing the principal.
#[tokio::test]
async fn a_served_snapshot_above_the_rate_ceiling_stays_present() {
    use axum::routing::get;

    let mut faster = (*snapshot()).clone();
    faster.limits = ResolvedLimits::new(64)
        .with_weighted_rate(tollgate_core::MAX_RATE_PER_SECOND + 1, u64::from(u32::MAX));
    let served = serde_json::to_string(&faster).unwrap();
    let app = axum::Router::new().route(
        &format!("{API_PREFIX}/snapshots/{{principal}}"),
        get(move || {
            let served = served.clone();
            async move { served }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let answer = common::http(format!("http://{address}"))
        .snapshot(PRINCIPAL)
        .await
        .unwrap();
    let SnapshotResolution::Present(present) = answer else {
        panic!("expected the snapshot to stay present, got {answer:?}");
    };
    assert_eq!(
        present.limits.weighted_rate().unwrap().units_per_second(),
        tollgate_core::MAX_RATE_PER_SECOND + 1
    );
    server.abort();
}

/// A row the control plane's store cannot read crosses the wire as itself, and
/// an ordinary absence stays one.
#[tokio::test]
async fn an_unreadable_stored_snapshot_crosses_the_wire_with_its_generation() {
    let store = Arc::new(
        DelegatingStore::wrapping(MemoryStore::new(GrantPolicy::default()).unwrap()).on_snapshot(
            |_, principal| async move {
                Ok(if principal == PRINCIPAL {
                    SnapshotResolution::Unreadable {
                        generation: Generation(7),
                    }
                } else {
                    SnapshotResolution::Unknown
                })
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store,
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_secs(60),
        std::future::pending(),
    ));
    let http = common::http(format!("http://{address}"));

    assert!(matches!(
        http.snapshot(PRINCIPAL).await.unwrap(),
        SnapshotResolution::Unreadable {
            generation: Generation(7)
        }
    ));
    assert!(matches!(
        http.snapshot(tollgate_core::Principal(PRINCIPAL.0 + 1))
            .await
            .unwrap(),
        SnapshotResolution::Unknown
    ));
    server.abort();
}

#[tokio::test]
async fn an_unstructured_route_404_is_not_a_confirmed_unknown_principal() {
    let app = axum::Router::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
    });

    let http = common::http(format!("http://{address}"));
    let error = http.snapshot(PRINCIPAL).await.unwrap_err();
    assert!(
        error.0.contains("unstructured 404") && !error.0.contains("unknown-principal response"),
        "unexpected error: {error}"
    );

    let _ = stop_tx.send(());
    server.await.unwrap();
}

/// A revocation orders itself by its generation. A 410 that omits it, or
/// carries another code, is a failed read: never a revocation at an invented
/// generation, and never an unknown principal (INVARIANTS.md GL-15).
#[tokio::test]
async fn a_410_that_cannot_order_a_revocation_is_a_failed_read() {
    for (problem, named) in [
        (
            r#"{"status":410,"code":"revoked-principal","title":"revoked"}"#,
            "omitted generation",
        ),
        (
            r#"{"status":410,"code":"gone","title":"retired route","generation":7}"#,
            "retired route",
        ),
    ] {
        let (base, server) = listening(axum::Router::new().fallback(move || async move {
            (
                axum::http::StatusCode::GONE,
                [("content-type", "application/problem+json")],
                problem,
            )
        }))
        .await;
        let error = common::http(base).snapshot(PRINCIPAL).await.unwrap_err();
        assert!(error.0.contains(named), "unexpected error: {error}");
        server.abort();
    }
}

#[tokio::test]
async fn http_negative_ttl_refetches_without_push() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(1_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: Arc::clone(&store),
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_secs(60),
        async move {
            let _ = stop_rx.await;
        },
    ));

    let http = common::http(format!("http://{address}"));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let engine = AdmissionEngine::new(Arc::clone(&map));
    let slots = SlotRegistry::new();
    let manager = SnapshotManager::spawn(
        http.clone(),
        map,
        Arc::clone(&slots),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            principals: TrackedPrincipals::Fixed(vec![PRINCIPAL]),
            refresh_interval: std::time::Duration::from_secs(60),
            unknown_ttl: SignedDuration::from_millis(100),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(20),
            max_concurrent_fetches: 1,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("initial unknown resolution must make the manager ready");
    assert!(matches!(
        engine.begin(PRINCIPAL, PermissionBits::bit(0), Timestamp::now()),
        Err(DenyReason::UnknownPrincipal)
    ));

    // HttpStore has no push stream. Publication can therefore become visible
    // only through the negative-TTL targeted pull; the 60s full refresh must
    // not determine recovery latency.
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot()))
        .expect("snapshot fixture matches its account and credential");
    drop(
        slots.slot(ACCOUNT).replace(Arc::new(LocalLease::new(
            LeaseGrant {
                lease_id: LeaseId(1),
                account_id: ACCOUNT,
                fencing_token: FencingToken(1),
                units: CostUnits(1_000),
                expires_at: Timestamp::now()
                    .checked_add(SignedDuration::from_secs(60))
                    .unwrap(),
            },
            CostUnits::ZERO,
        ))),
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match engine
                .begin(PRINCIPAL, PermissionBits::bit(0), Timestamp::now())
                .and_then(|context| {
                    context.admit(
                        &[(PriceOp, 1)],
                        DiscardedUsage::new().slot(),
                        Timestamp::now(),
                    )
                }) {
                Ok(pending) => {
                    pending.cancel();
                    break;
                }
                Err(DenyReason::UnknownPrincipal) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Err(other) => panic!("unexpected deny while waiting for refetch: {other}"),
            }
        }
    })
    .await
    .expect("negative TTL must trigger a targeted HTTP refetch");

    store.remove_snapshot(PRINCIPAL);
    assert!(matches!(
        http.snapshot(PRINCIPAL).await.unwrap(),
        SnapshotResolution::Revoked {
            generation: Generation(1)
        }
    ));

    manager.shutdown().await;
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// GL-109: the fold has to survive the transport, and as *one* request. Split
/// into a release and an acquire over HTTP it would reopen exactly the gap the
/// operation closes — another instance taking the returned units, and the
/// grant policy sizing the replacement below what was handed back. Pinned here
/// because it is a wire contract: a server that does not route
/// `/leases/consolidate` leaves the via-server topology stranding the tail of
/// every allowance while the direct-store topology does not.
#[tokio::test]
async fn a_consolidation_folds_the_tail_grant_over_http() {
    let store = MemoryStore::new(GrantPolicy {
        shrink_divisor: 1,
        min_grant: CostUnits(1),
        max_ttl: SignedDuration::from_secs(3_600),
        reclaim_grace: SignedDuration::ZERO,
    })
    .unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(58),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: Arc::clone(&store),
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_millis(200),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));

    let tail = http
        .acquire(ACCOUNT, CostUnits(49), SignedDuration::from_secs(60), at(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(tail.units, CostUnits(49), "49 held, 9 left in the ledger");

    let folded = http
        .consolidate(
            tail.lease_id,
            tail.fencing_token,
            tail.units,
            CostUnits(100),
            CostUnits::ZERO,
            SignedDuration::from_secs(60),
            at(1),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(folded.units, CostUnits(58), "one lease, the whole balance");
    assert_ne!(folded.lease_id, tail.lease_id);

    // The old capability is spent server-side, so the transport carried the
    // settlement half too and not just the grant.
    assert_eq!(
        http.release(tail.lease_id, tail.fencing_token, CostUnits(0), at(2))
            .await
            .unwrap_err(),
        AllocateError::LeaseNotActive
    );

    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// Limit shares cross the wire whole (#208): a claim's attestation and
/// demand reach the allocator, its share, pending flags and expiry come back,
/// share moves between two holders only after the first attests giving it up,
/// and a release frees what a holder held. Pinned here because it is a wire
/// contract: a transport that dropped the attestation would free nothing, and
/// one that dropped the pending flag would leave a waiting instance refusing.
#[tokio::test]
async fn limit_shares_are_claimed_and_released_over_http() {
    use tollgate_core::{HolderId, LimitScope, LimitShare, RateShare};
    use tollgate_store::{
        AdminStore, ShareAllocator, ShareAnswer, ShareClaim, ShareDemand, ShareError, ShareGrant,
    };

    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(100),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let limits = ResolvedLimits::new(64)
        .with_request_rate(
            std::num::NonZeroU32::new(50).unwrap(),
            std::num::NonZeroU32::new(150).unwrap(),
        )
        .with_concurrency(std::num::NonZeroU32::new(10).unwrap(), None)
        .unwrap()
        .with_limit_scope(LimitScope::Fleet)
        .account_limits();
    AdminStore::set_account_limits(&*store, ACCOUNT, limits)
        .await
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: Arc::clone(&store),
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_millis(200),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));
    let ttl = SignedDuration::from_secs(10);

    async fn claim(
        http: &impl ShareAllocator,
        holder: u128,
        enforcing: LimitShare,
        ttl: SignedDuration,
    ) -> ShareGrant {
        // Each claim is its holder's next.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let claim = ShareClaim {
            account: ACCOUNT,
            sequence: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            enforcing,
            demand: ShareDemand {
                requests: 1,
                concurrency: 1,
                ..ShareDemand::default()
            },
        };
        let outcomes = http
            .claim_shares(HolderId(holder), &[claim], ttl, at(0))
            .await
            .unwrap();
        match outcomes.as_slice() {
            [outcome] if outcome.account == ACCOUNT => match outcome.answer {
                ShareAnswer::Granted(grant) => grant,
                ShareAnswer::Unshared => panic!("the account is fleet-scoped"),
            },
            other => panic!("one answer for one claim, got {other:?}"),
        }
    }

    let whole = claim(&*http, 1, LimitShare::ZERO, ttl).await;
    assert_eq!(whole.share.concurrency, 10);
    assert_eq!(whole.share.requests, RateShare::of(50, 50, 150));
    assert_eq!(whole.limits_revision, 1);
    assert!(!whole.pending.any());

    // Everything is held, and the wire says more is coming.
    let waiting = claim(&*http, 2, LimitShare::ZERO, ttl).await;
    assert!(waiting.share.is_zero());
    assert!(waiting.pending.concurrency && waiting.pending.requests);
    assert!(!waiting.pending.weighted, "the account limits no cost rate");

    // The first holder is told to shrink; its attestation is what frees it.
    let shrunk = claim(&*http, 1, whole.share, ttl).await;
    assert_eq!(shrunk.share.concurrency, 5);
    assert!(
        claim(&*http, 2, LimitShare::ZERO, ttl)
            .await
            .share
            .is_zero()
    );
    claim(&*http, 1, shrunk.share, ttl).await;
    let granted = claim(&*http, 2, LimitShare::ZERO, ttl).await;
    assert_eq!(granted.share.concurrency, 5);
    assert_eq!(granted.share.requests.rate(), 25);

    // A release frees everything the holder held.
    http.release_shares(HolderId(1)).await.unwrap();
    let alone = claim(&*http, 2, granted.share, ttl).await;
    assert_eq!(alone.share.concurrency, 10);

    // A claim's number crosses the wire, and orders a holder's claims: one
    // numbered below the record was overtaken on its way. It would free
    // everything if it were settled; it is answered with what stands.
    let numbered = |sequence: u64, enforcing: LimitShare| ShareClaim {
        account: ACCOUNT,
        sequence,
        enforcing,
        demand: ShareDemand {
            requests: 1,
            concurrency: 1,
            ..ShareDemand::default()
        },
    };
    let share_of = |outcomes: Vec<tollgate_store::ShareOutcome>| match outcomes[0].answer {
        ShareAnswer::Granted(grant) => grant.share,
        ShareAnswer::Unshared => panic!("the account is fleet-scoped"),
    };
    let latest = http
        .claim_shares(HolderId(2), &[numbered(900, alone.share)], ttl, at(0))
        .await
        .unwrap();
    assert_eq!(share_of(latest), alone.share);
    let overtaken = http
        .claim_shares(HolderId(2), &[numbered(3, LimitShare::ZERO)], ttl, at(0))
        .await
        .unwrap();
    assert_eq!(share_of(overtaken), alone.share);
    assert!(
        claim(&*http, 1, LimitShare::ZERO, ttl)
            .await
            .share
            .is_zero(),
        "nothing was freed"
    );
    // Nor does the latest claim delivered a second time.
    let again = http
        .claim_shares(HolderId(2), &[numbered(900, LimitShare::ZERO)], ttl, at(0))
        .await
        .unwrap();
    assert_eq!(share_of(again), alone.share);

    // Fractional demand, a fractional grant and its attestation all
    // cross HTTP. A rounded attestation would strand half a request/s.
    for holder in [1, 2] {
        http.release_shares(HolderId(holder)).await.unwrap();
    }
    let mut shares = [LimitShare::ZERO; 2];
    for seq in 1..=4 {
        for (i, ticks) in [128, 50 * 256 - 128].into_iter().enumerate() {
            let mut request = numbered(seq, shares[i]);
            request.demand.rates_256 = Some(tollgate_store::RateDemand {
                requests: ticks,
                weighted: 0,
            });
            request.demand.requests = ticks.div_ceil(256);
            shares[i] = share_of(
                http.claim_shares(HolderId(4 + i as u128), &[request], ttl, at(0))
                    .await
                    .unwrap(),
            );
            if seq >= 3 {
                assert_eq!(shares[i].requests.ticks(), ticks);
            }
        }
    }

    // A refusal arrives in the domain's words, and an account that is not
    // fleet-scoped is answered as such.
    let malformed = ShareClaim {
        account: ACCOUNT,
        sequence: 0,
        enforcing: LimitShare::ZERO,
        demand: ShareDemand::default(),
    };
    assert_eq!(
        http.claim_shares(HolderId(3), &[malformed], SignedDuration::ZERO, at(0))
            .await
            .unwrap_err(),
        ShareError::InvalidTtl
    );
    let unknown = ShareClaim {
        account: AccountId(404),
        sequence: 0,
        ..malformed
    };
    let outcomes = http
        .claim_shares(HolderId(3), &[unknown], ttl, at(0))
        .await
        .unwrap();
    assert_eq!(outcomes[0].answer, ShareAnswer::Unshared);

    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// An answer is paired with its claim by account. A server whose answers do
/// not line up with the claims sent — one missing, or one for another
/// account — has not answered: the client reports a failure and the holder
/// stays on what it enforces, rather than enforcing a share meant for a
/// different account.
#[tokio::test]
async fn share_answers_that_do_not_match_the_claims_are_refused() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tollgate_core::{HolderId, LimitShare};
    use tollgate_store::{
        ShareAllocator, ShareAnswer, ShareClaim, ShareDemand, ShareError, ShareOutcome,
    };

    let drop_last = Arc::new(AtomicBool::new(false));
    let store = Arc::new(
        DelegatingStore::wrapping(MemoryStore::new(GrantPolicy::default()).unwrap())
            .on_claim_shares({
                let drop_last = Arc::clone(&drop_last);
                move |_, _, claims, _, _| {
                    let drop_last = Arc::clone(&drop_last);
                    async move {
                        let mut outcomes: Vec<ShareOutcome> = claims
                            .iter()
                            .map(|claim| ShareOutcome {
                                account: claim.account,
                                answer: ShareAnswer::Unshared,
                            })
                            .collect();
                        if drop_last.load(Ordering::SeqCst) {
                            outcomes.pop();
                        } else {
                            outcomes.reverse();
                        }
                        Ok(outcomes)
                    }
                }
            }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store,
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_millis(200),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));
    let claims = [AccountId(1), AccountId(2)].map(|account| ShareClaim {
        account,
        sequence: 0,
        enforcing: LimitShare::ZERO,
        demand: ShareDemand::default(),
    });

    // Every claim answered, for the wrong accounts.
    let misordered = http
        .claim_shares(HolderId(1), &claims, SignedDuration::from_secs(10), at(0))
        .await
        .unwrap_err();
    assert!(
        matches!(misordered, ShareError::Storage(_)),
        "{misordered:?}"
    );
    // Each answer for the right account, and one claim not answered.
    drop_last.store(true, Ordering::SeqCst);
    let short = http
        .claim_shares(HolderId(1), &claims, SignedDuration::from_secs(10), at(0))
        .await
        .unwrap_err();
    assert!(matches!(short, ShareError::Storage(_)), "{short:?}");

    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_stack_over_loopback_http() {
    full_stack(common::TransportMode::LoopbackBearer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_stack_over_tls_bearer() {
    full_stack(common::TransportMode::TlsBearer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_stack_over_mtls() {
    full_stack(common::TransportMode::Mtls).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GrantOperation {
    Acquire,
    Consolidate,
}

struct HeldGrant {
    grant: LeaseGrant,
    deliver: tokio::sync::oneshot::Sender<()>,
}

/// Real HTTP operations, with a controlled handoff of one committed grant to
/// the manager. Cancelling this handoff models losing the allocation result;
/// it does not simulate a TCP stack or assert that cancellation rolls back I/O.
///
/// `HttpStore` implements four of the seven store traits and has no
/// `AdminStore` or `StoreHealth` anywhere in the client crate. The wrapper
/// still works because `DelegatingStore<S>` is generic in `S` with each trait
/// impl bounded on `S`, so it implements exactly the traits its inner store
/// does — no more, and nothing invented to fill the gap.
fn held_grant_allocator(
    http: &Arc<tollgate_client::HttpStore>,
    operation: GrantOperation,
    held: tokio::sync::mpsc::UnboundedSender<HeldGrant>,
) -> Arc<DelegatingStore<tollgate_client::HttpStore>> {
    async fn hold(
        held: &tokio::sync::mpsc::UnboundedSender<HeldGrant>,
        allocation: tollgate_store::Allocation,
    ) -> tollgate_store::Allocation {
        let (deliver, received) = tokio::sync::oneshot::channel();
        held.send(HeldGrant {
            grant: allocation.grant,
            deliver,
        })
        .unwrap();
        received
            .await
            .expect("the test retains the delivery handle");
        allocation
    }

    let acquired = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (on_acquire, on_consolidate) = (held.clone(), held);
    Arc::new(
        DelegatingStore::wrapping(Arc::clone(http))
            .on_acquire(move |http, account, requested, ttl, now| {
                let (held, acquired) = (on_acquire.clone(), Arc::clone(&acquired));
                async move {
                    let grant = http.acquire(account, requested, ttl, now).await?;
                    let previous = acquired.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok(if operation == GrantOperation::Acquire && previous == 1 {
                        hold(&held, grant).await
                    } else {
                        grant
                    })
                }
            })
            .on_consolidate(
                move |http, lease, fence, unspent, requested, needed, ttl, now| {
                    let held = on_consolidate.clone();
                    async move {
                        let grant = http
                            .consolidate(lease, fence, unspent, requested, needed, ttl, now)
                            .await?;
                        Ok(if operation == GrantOperation::Consolidate {
                            hold(&held, grant).await
                        } else {
                            grant
                        })
                    }
                },
            ),
    )
}

async fn wait_for_observation(
    mut observed: impl FnMut() -> bool,
) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !observed() {
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// Shutdown returns every confirmed, quiesced grant. A cancelled acquisition
/// may have committed an unknown capability, which must remain reported and
/// conserved until expiry. Observe both stages instead of assuming liquidity.
async fn assert_shutdown_accounting(
    store: &MemoryStore,
    handle: &tollgate_client::RuntimeHandle,
    stopped: &tollgate_client::RuntimeShutdownReport,
    deposited: CostUnits,
    committed: CostUnits,
    reclaim_at: Timestamp,
) -> Vec<tollgate_store::ReclaimedLease> {
    assert!(
        !stopped.background_failed && !stopped.deadline_expired,
        "{stopped:?}"
    );
    assert!(stopped.unfinished_accounts.is_empty(), "{stopped:?}");
    assert!(!stopped.snapshots.as_ref().unwrap().task_died);
    assert_eq!(stopped.accounts.len(), 1);
    let account = &stopped.accounts[&ACCOUNT];
    assert!(!account.task_died, "{account:?}");
    assert_eq!(account.abandoned, 0, "no request still holds a known grant");
    let usage = stopped.usage.as_ref().unwrap();
    assert_eq!(usage.lost, 0);
    assert_eq!(usage.rejected, 0);
    assert_eq!(usage.unresolved, 0);
    assert!(!usage.counter_overflow);

    let report = handle.report();
    assert!(!report.counter_overflow, "{report:?}");
    assert_eq!(report.unrecovered_grants, 0, "{report:?}");
    assert_eq!(report.accounting.unaccounted, 0);
    let refill = report.refill.unwrap();
    assert_eq!(
        refill.acquired, refill.released,
        "every confirmed grant settled"
    );
    assert_eq!(refill.abandoned, 0);
    let accounts = handle.account_reports(reclaim_at);
    assert_eq!(accounts.len(), 1);
    assert_eq!(accounts[0].account, ACCOUNT);
    assert_eq!(accounts[0].uncertain_acquires, report.uncertain_acquires);

    let before = store.conservation(ACCOUNT).unwrap();
    assert!(before.holds(), "ledger: {before:?}; runtime: {report:?}");
    assert_eq!(before.deposited, deposited);
    assert_eq!(before.overage_recorded, CostUnits::ZERO);
    assert_eq!(store.usage_recorded(ACCOUNT), committed);
    assert_eq!(before.settled_usage, committed);
    assert_eq!(before.settlement_loss, CostUnits::ZERO);
    assert_eq!(before.expired, CostUnits::ZERO);
    if report.uncertain_acquires == 0 {
        assert_eq!(before.active_lease_grants, CostUnits::ZERO, "{report:?}");
    }

    // No server task remains. Advance only the store's explicit time input;
    // there is no sleep or extra measurement in this expiry observation.
    let reclaimed = store.reclaim_expired(reclaim_at).await.unwrap();
    assert!(
        u64::try_from(reclaimed.len()).unwrap() <= report.uncertain_acquires,
        "only reported unanswered acquisitions may remain: {reclaimed:?}; {report:?}"
    );
    let forfeited = reclaimed.iter().fold(CostUnits::ZERO, |sum, lease| {
        assert_eq!(lease.account_id, ACCOUNT);
        sum.checked_add(lease.forfeited).unwrap()
    });
    assert_eq!(
        forfeited, before.active_lease_grants,
        "unanswered grants funded no usage, and all of them are forfeited"
    );
    // Nobody can prove an unanswered grant unspent, so it becomes loss rather
    // than balance (GL-136).
    let after = store.conservation(ACCOUNT).unwrap();
    assert!(after.holds(), "{after:?}");
    assert_eq!(after.active_lease_grants, CostUnits::ZERO);
    assert_eq!(after.balance, before.balance);
    assert_eq!(store.usage_recorded(ACCOUNT), committed);
    assert_eq!(after.settled_usage, committed);
    assert_eq!(after.settlement_loss, forfeited);
    assert_eq!(after.expired, CostUnits::ZERO);
    reclaimed
}

#[tokio::test]
async fn shutdown_accounts_for_unanswered_grants_over_http() {
    controlled_shutdown(common::TransportMode::LoopbackBearer).await;
}

#[tokio::test]
async fn shutdown_accounts_for_unanswered_grants_over_tls() {
    controlled_shutdown(common::TransportMode::TlsBearer).await;
}

#[tokio::test]
async fn shutdown_accounts_for_unanswered_grants_over_mtls() {
    controlled_shutdown(common::TransportMode::Mtls).await;
}

async fn controlled_shutdown(mode: common::TransportMode) {
    for operation in [GrantOperation::Acquire, GrantOperation::Consolidate] {
        for deliver_result in [false, true] {
            // Freeze business time inside the generated TLS certificate's
            // validity window; expiry checks below advance only this input.
            let now = Timestamp::now();
            let clock = Arc::new(tollgate_client::ManualClock::new(now));
            let store = MemoryStore::new(GrantPolicy::default()).unwrap();
            store.create_account(AccountConfig {
                account_id: ACCOUNT,
                initial_balance: CostUnits(104),
                status: AccountStatus::Active,
                capacity_class: CapacityClass::Assured,
            });
            store
                .publish_snapshot(PRINCIPAL, publishable(snapshot()))
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (security, http) = common::transport(mode, listener.local_addr().unwrap());
            let (stop, stopping) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(serve(
                listener,
                ServerState {
                    security,
                    store: store.clone(),
                    clock: clock.clone(),
                    issuer: None,
                },
                std::time::Duration::from_millis(200),
                async move {
                    let _ = stopping.await;
                },
            ));
            let (held, mut pending) = tokio::sync::mpsc::unbounded_channel();
            let allocator = held_grant_allocator(&http, operation, held);
            assert!(matches!(
                http.snapshot(PRINCIPAL).await.unwrap(),
                SnapshotResolution::Present(_)
            ));
            let mut config = runtime_config(PRINCIPAL);
            // 104 deposited -> 52 granted -> 51 billed, leaving 53 unspent.
            // A crossing acquires 26 beside the old lease. A refusal folds its
            // one-unit tail into a replacement grown to the refused 51-unit
            // quote (GL-131). A lost reply leaves 53 less the replacement.
            config.leases.low_water = match operation {
                GrantOperation::Acquire => CostUnits(51),
                GrantOperation::Consolidate => CostUnits::ZERO,
            };
            let (runtime, handle) = tollgate_client::InstanceRuntime::spawn(
                http.clone(),
                allocator.clone(),
                allocator,
                http,
                clock,
                config,
            )
            .unwrap();
            wait_for_observation(|| handle.readiness(now).is_ready())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "readiness: {:?}; runtime: {:?}; accounts: {:?}",
                        handle.readiness(now),
                        handle.report(),
                        handle.account_reports(now)
                    )
                });
            let admitted = handle
                .begin(PRINCIPAL, PermissionBits::bit(0), now)
                .unwrap()
                .admit(
                    &[(PriceOp, 1)],
                    handle.recorder().try_reserve().unwrap(),
                    now,
                )
                .unwrap();
            let committed = admitted
                .acquire_capacity(&NoGate)
                .unwrap()
                .commit(RequestId(1), now)
                .unwrap();
            assert_eq!(committed.units(), CostUnits(51));
            drop(committed);
            if operation == GrantOperation::Consolidate {
                let context = handle
                    .begin(PRINCIPAL, PermissionBits::bit(0), now)
                    .unwrap();
                assert!(matches!(
                    context.admit(
                        &[(PriceOp, 1)],
                        handle.recorder().try_reserve().unwrap(),
                        now,
                    ),
                    Err(DenyReason::LeaseExhausted { .. })
                ));
            }
            let held = tokio::time::timeout(std::time::Duration::from_secs(5), pending.recv())
                .await
                .unwrap()
                .unwrap();
            let replacement = match operation {
                GrantOperation::Acquire => 26,
                GrantOperation::Consolidate => 51,
            };
            assert_eq!(held.grant.units, CostUnits(replacement));
            let mut deliver = Some(held.deliver);
            if deliver_result {
                deliver.take().unwrap().send(()).unwrap();
                wait_for_observation(|| handle.report().refill.unwrap().acquired == 2)
                    .await
                    .unwrap();
            }
            let stopped = runtime.shutdown().await.unwrap();
            if let Some(deliver) = deliver {
                assert!(deliver.is_closed(), "shutdown cancelled the pending result");
            }
            stop.send(()).unwrap();
            server.await.unwrap().unwrap();
            let report = handle.report();
            let ledger = store.conservation(ACCOUNT).unwrap();
            assert!(ledger.holds(), "{ledger:?}");
            assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(51));
            assert_eq!(report.uncertain_acquires, u64::from(!deliver_result));
            assert_eq!(
                handle.account_reports(now)[0].uncertain_acquires,
                report.uncertain_acquires
            );
            assert!(stopped.unfinished_accounts.is_empty());
            assert_eq!(
                ledger.balance,
                CostUnits(if deliver_result { 53 } else { 53 - replacement })
            );
            assert_eq!(
                ledger.active_lease_grants,
                CostUnits(if deliver_result { 0 } else { replacement })
            );
            // Expiry alone is not enough: the allocator also promises grace.
            assert!(
                store
                    .reclaim_expired(held.grant.expires_at)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(store.conservation(ACCOUNT).unwrap(), ledger);
            let reclaim_at = held
                .grant
                .expires_at
                .checked_add(GrantPolicy::default().reclaim_grace)
                .unwrap()
                .checked_add(SignedDuration::from_nanos(1))
                .unwrap();
            let reclaimed = assert_shutdown_accounting(
                &store,
                &handle,
                &stopped,
                CostUnits(104),
                CostUnits(51),
                reclaim_at,
            )
            .await;
            assert_eq!(reclaimed.len(), usize::from(!deliver_result));
            if !deliver_result {
                assert_eq!(reclaimed[0].lease_id, held.grant.lease_id);
                assert_eq!(reclaimed[0].forfeited, CostUnits(replacement));
            }
            assert_eq!(
                handle.report().uncertain_acquires,
                report.uncertain_acquires,
                "expiry does not rewrite the runtime's historical observation"
            );
        }
    }
}

async fn full_stack(mode: common::TransportMode) {
    // Server side: memory backend, system clock, real listener on an
    // ephemeral port.
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(DEPOSIT),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    const HMAC_SECRET: &[u8] = b"fixture-customer-credential-hmac-secret-108";
    let minted = tollgate_auth::HmacRegistry::new(HMAC_SECRET)
        .mint(KeyId((1u128 << 127) | 108))
        .unwrap();
    let principal = minted.principal;
    tollgate_store::KeyDirectory::insert_key(
        &*store,
        tollgate_store::KeyRecord {
            key_id: minted.key_id,
            account_id: ACCOUNT,
            principal,
            digest: minted.digest,
            not_after: None,
        },
    )
    .await
    .unwrap();
    let second = tollgate_auth::HmacRegistry::new(HMAC_SECRET)
        .mint(tollgate_core::KeyId(109))
        .unwrap();
    tollgate_store::KeyDirectory::insert_key(
        &*store,
        tollgate_store::KeyRecord {
            key_id: second.key_id,
            account_id: ACCOUNT,
            principal: second.principal,
            digest: second.digest,
            not_after: None,
        },
    )
    .await
    .unwrap();
    let mut keyed = (*snapshot()).clone();
    keyed.key_id = Some(minted.key_id);
    store
        .publish_snapshot(principal, publishable(Arc::new(keyed)))
        .expect("snapshot fixture matches its account and credential");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (security, http) = common::transport(mode, address);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security,
            store: Arc::clone(&store),
            clock: Arc::new(SystemClock),
            issuer: None,
        },
        std::time::Duration::from_millis(200),
        async move {
            let _ = stop_rx.await;
        },
    ));

    // Instance side: everything over HTTP.
    let clock = Arc::new(SystemClock);
    let keys = tollgate_client::KeyManager::spawn(
        http.clone(),
        HMAC_SECRET,
        clock.clone(),
        tollgate_client::KeyManagerConfig {
            refresh_interval: std::time::Duration::from_millis(20),
            page_limit: std::num::NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let verifier = keys.verifier();
    let key_monitor = keys.monitor();
    let session = tollgate_auth::SessionCredential::new();

    // Cold fetch of the snapshot through the transport (pull path), plus the
    // negative case for an unknown principal.
    let SnapshotResolution::Present(fetched) = http.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    assert_eq!(fetched.generation, Generation(1));
    // The revision survived store -> HTTP -> client. The server decodes into
    // an `AccountSnapshot` and reserializes, so a field it did not carry would
    // be stripped exactly here (GL-94).
    assert_eq!(fetched.policy_revision, REVISION);
    let initial = fetched
        .budget
        .expect("the budget view crosses the transport");
    assert_eq!(
        (initial.balance, initial.consumed),
        (CostUnits(DEPOSIT), Some(CostUnits::ZERO))
    );
    assert!(matches!(
        http.snapshot(Principal(999)).await.unwrap(),
        SnapshotResolution::Unknown
    ));

    let (runtime, engine) = tollgate_client::InstanceRuntime::spawn(
        http.clone(),
        http.clone(),
        http.clone(),
        http.clone(),
        clock,
        runtime_config(principal),
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !(engine.readiness(Timestamp::now()).is_ready()
            && key_monitor.report(Timestamp::now()).ready)
        {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let projected = key_monitor.report(Timestamp::now());
    assert_eq!(projected.projected_keys, 2);
    assert!(projected.stats.pages >= 2);
    assert_eq!(
        tollgate_auth::CredentialVerifier::verify(&verifier, &second.secret)
            .unwrap()
            .principal,
        second.principal
    );
    let recorder = engine.recorder();

    // Spend the account down to stable denial through the admission engine.
    let mut committed_units = 0u64;
    let mut request_seq = 0u128;
    let mut quiet_rounds = 0;
    for _ in 0..300 {
        let mut round_commits = 0;
        for _ in 0..10 {
            let Ok(permit) = recorder.try_reserve() else {
                continue;
            };
            let verified = session
                .authenticate(Some(&minted.secret), &verifier, Timestamp::now())
                .expect("HTTP-projected customer key must authenticate");
            assert_eq!(verified, principal);
            match engine
                .begin(verified, PermissionBits::bit(0), Timestamp::now())
                .and_then(|context| context.admit(&[(PriceOp, 1)], permit, Timestamp::now()))
            {
                Ok(pending) => {
                    request_seq += 1;
                    let committed = pending.acquire_capacity(&NoGate).unwrap();
                    let committed = committed
                        .commit(RequestId(request_seq), Timestamp::now())
                        .unwrap();
                    committed_units += committed.units().get();
                    round_commits += 1;
                    drop(committed);
                }
                // Spending an account down ends in lease refusals and, once the
                // allocator has attested what is left, funding refusals (GL-130).
                // All are zero-charge.
                Err(
                    DenyReason::LeaseUnavailable
                    | DenyReason::LeaseExhausted { .. }
                    | DenyReason::LeaseExpired
                    | DenyReason::BalanceExhausted
                    | DenyReason::BalanceInsufficient { .. },
                ) => {}
                Err(other) => panic!("unexpected deny: {other}"),
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        if round_commits == 0 {
            quiet_rounds += 1;
            if quiet_rounds >= 5 {
                break;
            }
        } else {
            quiet_rounds = 0;
        }
    }
    assert!(quiet_rounds >= 5, "account never drained over HTTP");
    assert!(committed_units <= DEPOSIT);
    assert!(
        committed_units >= DEPOSIT - 5 * COST_PER_REQUEST,
        "underspend: {committed_units}"
    );

    // Orderly shutdown: flush billing, then release leases, then stop the
    // server.
    let report = runtime.shutdown().await.unwrap();
    // The ledger read crosses the transport too: the same generation, with the
    // spend since publication in it (GL-77).
    let SnapshotResolution::Present(spent) = http.snapshot(principal).await.unwrap() else {
        panic!("published snapshot must be present");
    };
    let spent_view = spent.budget.expect("the budget view crosses the transport");
    let consumed = spent_view.consumed.expect("the ledger total crosses too");
    assert_eq!(spent.generation, Generation(1));
    assert!(consumed >= CostUnits(committed_units));
    assert_eq!(spent_view.balance.get() + consumed.get(), DEPOSIT);
    let stats = report.usage.as_ref().unwrap();
    assert_eq!(stats.unattributed, 0);
    assert_eq!(stats.attribution_unreported_batches, 0);
    let activity = tollgate_store::KeyDirectory::credential_activity(&*store, &[minted.key_id])
        .await
        .unwrap();
    assert!(matches!(
        activity[0].state,
        tollgate_store::CredentialActivityState::Committed { .. }
    ));
    let key_shutdown = keys.shutdown().await;
    assert!(!key_shutdown.task_failed && !key_shutdown.deadline_expired);
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();

    let policy = GrantPolicy::default();
    let reclaim_at = Timestamp::now()
        .checked_add(policy.max_ttl)
        .unwrap()
        .checked_add(policy.reclaim_grace)
        .unwrap();
    assert_shutdown_accounting(
        &store,
        &engine,
        &report,
        CostUnits(DEPOSIT),
        CostUnits(committed_units),
        reclaim_at,
    )
    .await;
}

/// GL-48 over the transport that needs it most. `HttpStore::subscribe` is a
/// closed channel — cross-process push is a deferred seam — so the periodic
/// refresh is the *only* way a new customer reaches an HTTP-transport
/// instance, and `GET /v1/snapshots` is the only way it learns the set exists.
#[tokio::test]
async fn http_instance_discovers_a_principal_published_after_it_started() {
    const LATER: Principal = Principal(8);

    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(1_000_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    store
        .publish_snapshot(PRINCIPAL, publishable(snapshot()))
        .expect("snapshot fixture matches its account and credential");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: Arc::clone(&store),
            clock: Arc::new(SystemClock),
        },
        std::time::Duration::from_secs(60),
        async move {
            let _ = stop_rx.await;
        },
    ));

    let http = common::http(format!("http://{address}"));
    let map = Arc::new(ArcSwapSnapshotMap::new());
    let slots = SlotRegistry::new();
    let manager = SnapshotManager::spawn(
        http.clone(),
        Arc::clone(&map) as Arc<dyn SnapshotMap>,
        Arc::clone(&slots),
        Arc::new(SystemClock),
        SnapshotManagerConfig {
            // Nothing seeded: everything this instance serves is discovered.
            principals: TrackedPrincipals::All { seed: Vec::new() },
            refresh_interval: std::time::Duration::from_millis(50),
            unknown_ttl: SignedDuration::from_secs(30),
            revoked_ttl: SignedDuration::from_secs(3_600),
            retry_backoff: std::time::Duration::from_millis(20),
            max_concurrent_fetches: 4,
            fetch_timeout: std::time::Duration::from_secs(5),
            enumeration_timeout: std::time::Duration::from_secs(30),
        },
    )
    .unwrap();

    let mut ready = manager.ready();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !*ready.borrow() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .expect("the enumerated principal must resolve");
    assert!(
        map.get(&PRINCIPAL).is_some(),
        "discovered through GET /v1/snapshots, not configuration"
    );
    assert!(map.get(&LATER).is_none(), "not published yet");

    // Provision a customer against the running control plane.
    store
        .publish_snapshot(LATER, publishable(snapshot()))
        .expect("snapshot fixture matches its account and credential");

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while map.get(&LATER).is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a principal published after start must reach an HTTP instance");

    manager.shutdown().await;
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// What stands between an instance and the server can answer for it: a route
/// not yet deployed, a wrong base path, a proxy's own refusal. None of those
/// judged the batch, so none may discard it (INVARIANTS.md 45).
#[tokio::test]
async fn an_intermediarys_refusal_leaves_usage_to_be_retried() {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    for (status, body) in [
        (StatusCode::NOT_FOUND, ""),
        (StatusCode::BAD_REQUEST, "<html>bad request</html>"),
        (StatusCode::METHOD_NOT_ALLOWED, ""),
        (StatusCode::PAYLOAD_TOO_LARGE, "request entity too large"),
        (
            StatusCode::NOT_FOUND,
            r#"{"status":404,"code":"no-route","title":"no route"}"#,
        ),
    ] {
        let app =
            axum::Router::new().fallback(move || async move { (status, body).into_response() });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = tollgate_client::HttpStore::new(format!("http://{address}")).unwrap();
        let event = UsageEvent::new(
            RequestId(1),
            ACCOUNT,
            tollgate_core::UsageSource::Overage,
            CostUnits(1),
            at(0),
            tollgate_core::PolicyRevision::UNSTATED,
            None,
        );
        let error = client.ingest(&[event], at(0)).await.unwrap_err();
        assert!(error.is_retryable(), "{status} {body:?}: {error}");
        server.abort();
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_second(seconds).unwrap()
}

/// Issue GL-61, end to end: a batch the server refuses for size comes back
/// classified terminal, so the writer will drop it rather than retry forever.
///
/// This is the round trip the wedge actually lived on. The unit tests either
/// side of it prove the server labels the refusal and the writer honours a
/// refusal; only this one proves the label survives the wire — that a real 413
/// from a real `DefaultBodyLimit` becomes `IngestError::Refused` rather than
/// the opaque "server returned 413" that every retry loop treated as an
/// outage.
#[tokio::test]
async fn an_oversized_batch_comes_back_refused_not_retryable() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(1_000_000),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let app = router(ServerState {
        security: common::security(),
        issuer: None,
        store: Arc::clone(&store),
        clock: Arc::new(tollgate_client::ManualClock::new(at(0))),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
    });

    // Past the declared body limit, and *measured* past it rather than
    // estimated. This previously divided the limit by a hardcoded 163-byte
    // guess, under a comment claiming no reliance on a number that would rot
    // if a field were added — and then GL-94 added a field, taking the body from
    // 8% over the limit to 64% over. Being far over is not harmlessly safer:
    // the server rejects and closes while the client is still writing, so the
    // clean 413 this test asserts becomes a connection reset often enough to
    // fail intermittently.
    //
    // Deriving the count from the encoded size keeps the batch just over the
    // limit, where the server reads the body and answers with its own code,
    // and keeps it there for whatever the next field costs.
    //
    // Built directly rather than through `UsageWriter`, whose `max_batch`
    // validation now makes an oversized batch unreachable — which is the
    // point: the transport must still classify correctly for the sinks and
    // versions validation cannot reach.
    let event = |i: u128| {
        UsageEvent::new(
            RequestId(i),
            ACCOUNT,
            UsageSource::Overage,
            CostUnits(1),
            at(0),
            PolicyRevision::UNSTATED,
            None,
        )
    };
    let encoded_event = serde_json::to_string(&event(0))
        .expect("a usage event serialises")
        .len()
        + 1; // the separating comma
    let events_needed = MAX_INGEST_BODY_BYTES / encoded_event + 64;
    let events: Vec<UsageEvent> = (0..events_needed as u128).map(event).collect();

    let http = common::http(format!("http://{address}"));
    let error = UsageSink::ingest(&*http, &events, at(0))
        .await
        .expect_err("a body past the limit must be refused");
    assert!(
        !error.is_retryable(),
        "an oversized batch retried forever is the outage this fix exists to \
         prevent; got {error}"
    );
    assert!(
        error.to_string().contains("batch-too-large"),
        "the refusal must carry the server's own code; got {error}"
    );

    let _ = stop_tx.send(());
    server.await.unwrap();
}

/// Issue GL-61: 408 and 429 are the 4xx statuses that describe the moment, not
/// the payload, so they stay retryable.
///
/// They are the entire reason the classification is not simply
/// `is_client_error()`, and nothing exercised them: the mutation gate found
/// both `&&` operators in that condition unconstrained, meaning a build that
/// treated a rate-limit response as permanent would have shipped. A 429
/// classified terminal drops a batch the server was only asking us to slow
/// down about — a silent, permanent loss of billable events under load, which
/// is when a 429 is most likely.
#[tokio::test]
async fn a_rate_limited_or_timed_out_ingest_stays_retryable() {
    use axum::http::StatusCode;
    use axum::routing::post;

    for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::REQUEST_TIMEOUT] {
        let app = axum::Router::new().route(
            &format!("{API_PREFIX}/usage/ingest"),
            post(move || async move { status }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });

        let http = common::http(format!("http://{address}"));
        let event = UsageEvent::new(
            RequestId(1),
            ACCOUNT,
            UsageSource::Overage,
            CostUnits(1),
            at(0),
            PolicyRevision::UNSTATED,
            None,
        );
        let error = UsageSink::ingest(&*http, &[event], at(0))
            .await
            .expect_err("the server refused");
        assert!(
            error.is_retryable(),
            "{status} says try again later; classifying it terminal drops \
             billable events under exactly the load that produces it"
        );

        let _ = stop_tx.send(());
        server.await.unwrap();
    }
}

#[tokio::test]
async fn authoritative_exhaustion_round_trips_over_http() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits::ZERO,
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let clock = Arc::new(tollgate_client::ManualClock::new(at(0)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: store.clone(),
            clock,
        },
        std::time::Duration::from_secs(60),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));
    for scheduled in [false, true] {
        let period_end = if scheduled {
            tollgate_store::AdminStore::set_budget_schedule(
                &*store,
                ACCOUNT,
                Some(tollgate_core::BudgetSchedule::monthly(CostUnits::ZERO)),
                jiff::Timestamp::UNIX_EPOCH,
            )
            .await
            .unwrap();
            tollgate_core::Period::UtcCalendarMonth.end_after(at(0))
        } else {
            None
        };
        assert_eq!(
            http.acquire(ACCOUNT, CostUnits(1), SignedDuration::from_secs(60), at(0))
                .await
                .unwrap_err(),
            AllocateError::BalanceExhausted(tollgate_core::BalanceExhaustion { period_end })
        );
    }
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// Grants carry their funding evidence over the wire, and an attested
/// shortfall keeps the `insufficient-balance` code with its extension.
#[tokio::test]
async fn shortfall_evidence_round_trips_over_http() {
    let store = MemoryStore::new(GrantPolicy {
        shrink_divisor: 1,
        ..GrantPolicy::default()
    })
    .unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(10),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let clock = Arc::new(tollgate_client::ManualClock::new(at(0)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: store.clone(),
            clock,
        },
        std::time::Duration::from_secs(60),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));
    let ttl = SignedDuration::from_secs(60);
    let evidence = tollgate_core::BalanceShortfall {
        remaining: CostUnits(10),
        period_end: None,
    };
    let held = http
        .acquire(ACCOUNT, CostUnits(10), ttl, at(0))
        .await
        .unwrap();
    assert_eq!(held.funding, Some(evidence));
    assert_eq!(
        http.acquire(ACCOUNT, CostUnits(252), ttl, at(0))
            .await
            .unwrap_err(),
        AllocateError::BalanceInsufficient(evidence)
    );
    let folded = http
        .consolidate(
            held.grant.lease_id,
            held.grant.fencing_token,
            held.grant.units,
            CostUnits(252),
            CostUnits::ZERO,
            ttl,
            at(0),
        )
        .await
        .unwrap();
    assert_eq!(folded.grant.units, CostUnits(10));
    assert_eq!(folded.funding, Some(evidence));
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

/// GL-131 over the wire: the refused quote reaches the server's allocator, and
/// the default shrinking policy grows the replacement to it.
#[tokio::test]
async fn consolidation_needed_round_trips_over_http() {
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits(60),
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    let clock = Arc::new(tollgate_client::ManualClock::new(at(0)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(
        listener,
        ServerState {
            security: common::security(),
            issuer: None,
            store: store.clone(),
            clock,
        },
        std::time::Duration::from_secs(60),
        async move {
            let _ = stop_rx.await;
        },
    ));
    let http = common::http(format!("http://{address}"));
    let ttl = SignedDuration::from_secs(60);
    let held = http
        .acquire(ACCOUNT, CostUnits(1_000), ttl, at(0))
        .await
        .unwrap()
        .grant;
    assert_eq!(held.units, CostUnits(30));
    let grown = http
        .consolidate(
            held.lease_id,
            held.fencing_token,
            held.units,
            CostUnits(1_000),
            CostUnits(51),
            ttl,
            at(0),
        )
        .await
        .unwrap()
        .grant;
    assert_eq!(grown.units, CostUnits(51));
    let _ = stop_tx.send(());
    server.await.unwrap().unwrap();
}

// --- Deferred ingest (#131) ----------------------------------------------------

/// Serve `app` on a loopback port until the returned task is aborted.
async fn listening(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), server)
}

fn charge(account: AccountId, request: u128) -> UsageEvent {
    UsageEvent::new(
        RequestId(request),
        account,
        UsageSource::Overage,
        CostUnits(1),
        at(0),
        PolicyRevision::UNSTATED,
        None,
    )
}

/// A client that never asked for deferral, which every earlier release is, is
/// served by the all-or-nothing call and never reads a success that left events
/// out. One that asks receives the accounts deferred, in a body larger than a
/// report alone may be.
#[tokio::test]
async fn deferral_is_answered_only_to_a_caller_that_asks_for_it() {
    const HELD: u128 = 40;
    let store = MemoryStore::new(GrantPolicy::default()).unwrap();
    store.create_account(AccountConfig {
        account_id: ACCOUNT,
        initial_balance: CostUnits::ZERO,
        status: AccountStatus::Active,
        capacity_class: CapacityClass::Assured,
    });
    // Every account but `ACCOUNT` stands for a held one: the all-or-nothing
    // call fails on it, and the deferring call leaves it out.
    let sink = DelegatingStore::wrapping(Arc::clone(&store))
        .on_ingest(|inner, events, now| async move {
            if events.iter().any(|event| event.account_id != ACCOUNT) {
                return Err(tollgate_store::StoreError("row held".into()).into());
            }
            inner.ingest(&events, now).await
        })
        .on_ingest_deferring(|inner, mut events, now| async move {
            let held: Vec<AccountId> = events
                .iter()
                .map(|event| event.account_id)
                .filter(|account| *account != ACCOUNT)
                .collect();
            events.retain(|event| event.account_id == ACCOUNT);
            let report = inner.ingest(&events, now).await?;
            Ok(tollgate_store::IngestOutcome::deferring(report, held))
        });
    let (base, server) = listening(router(ServerState {
        security: common::security(),
        issuer: None,
        store: Arc::new(sink),
        clock: Arc::new(tollgate_client::ManualClock::new(at(0))),
    }))
    .await;
    let mut events = vec![charge(ACCOUNT, 1)];
    events.extend((1..=HELD).map(|n| charge(AccountId(n), n + 1)));

    // As an earlier client writes it.
    let silent = common::http_client(None)
        .build()
        .unwrap()
        .post(format!("{base}{API_PREFIX}/usage/ingest"))
        .bearer_auth(common::INSTANCE)
        .json(&serde_json::json!({ "events": events }))
        .send()
        .await
        .unwrap();
    assert_eq!(silent.status(), 503);
    let http = common::http(base);
    let refused = UsageSink::ingest(&*http, &events, at(0))
        .await
        .expect_err("all or nothing");
    assert!(refused.is_retryable());
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits::ZERO);

    let outcome = UsageSink::ingest_deferring(&*http, &events, at(0))
        .await
        .unwrap();
    let mut left = events.clone();
    let report = outcome.settle(&mut left).unwrap();
    assert_eq!(report.accepted, 1);
    assert_eq!(left, events[1..]);
    assert_eq!(store.usage_recorded(ACCOUNT), CostUnits(1));

    let replay = UsageSink::ingest(&*http, &events[..1], at(0))
        .await
        .unwrap();
    assert_eq!(replay.duplicate, 1);
    server.abort();
}

/// A server that predates deferral ignores the request for it and answers with
/// a report alone: the new client reads every event as classified.
#[tokio::test]
async fn a_deferring_caller_is_answered_completely_by_an_earlier_server() {
    use axum::routing::post;

    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&asked);
    let app = axum::Router::new().route(
        &format!("{API_PREFIX}/usage/ingest"),
        post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(body["defer_held"].clone());
                axum::Json(serde_json::json!({"accepted": 1, "duplicate": 0, "rejected": 0}))
            }
        }),
    );
    let (base, server) = listening(app).await;
    let http = common::http(base);
    let events = [charge(ACCOUNT, 1)];

    let outcome = UsageSink::ingest_deferring(&*http, &events, at(0))
        .await
        .unwrap();
    UsageSink::ingest(&*http, &events, at(0)).await.unwrap();

    assert_eq!(
        outcome,
        tollgate_store::IngestOutcome::complete(tollgate_store::IngestReport {
            accepted: 1,
            ..Default::default()
        })
    );
    assert_eq!(
        *asked.lock().unwrap(),
        [serde_json::json!(true), serde_json::Value::Null]
    );
    server.abort();
}

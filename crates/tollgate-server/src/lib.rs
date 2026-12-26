//! The control-plane HTTP service.
//!
//! Latency-tolerant by design — its contract is correctness (no double-spend,
//! fencing, idempotent ingest), enforced by whatever [`tollgate_store`] backend
//! it is built over. The service is generic over that backend: anything
//! satisfying [`Backend`] serves identically, which is the
//! pluggability seam the Postgres backend drops into.
//!
//! Surface (`/v1`):
//! - `POST /v1/account-read` — principal-bound account summary (reader only).
//! - `POST /v1/leases/acquire`, `POST /v1/leases/release`,
//!   `POST /v1/leases/consolidate`, `POST /v1/leases/reclaim` — fenced lease
//!   lifecycle.
//! - `GET /v1/keys` — revisioned active credential pages (instance authority only).
//! - `GET /v1/snapshots` — the principal catalogue (GL-48).
//! - `GET /v1/snapshots/{principal}` — compiled snapshot fetch.
//! - `POST /v1/usage/ingest` — idempotent usage batches.
//! - `GET /v1/admin/accounts/{id}/usage/{request}`,
//!   `POST /v1/admin/accounts/{id}/usage/{request}/credit` — one committed charge
//!   and its compensating credit (#98).
//! - `POST /v1/admin/accounts`, `POST /v1/admin/accounts/{id}/deposit`,
//!   `POST /v1/admin/accounts/{id}/status`,
//!   `POST /v1/admin/accounts/{id}/capacity-class`,
//!   `POST /v1/admin/accounts/{id}/limits`,
//!   `POST/GET /v1/admin/accounts/{id}/keys`,
//!   `DELETE /v1/admin/accounts/{id}/keys/{key}`,
//!   `PUT/DELETE /v1/admin/accounts/{id}/keys/{key}/snapshot` (GL-143),
//!   `PUT/DELETE /v1/admin/snapshots/{principal}` — administration.
//! - `GET /livez`, `GET /readyz` — probes.
//!
//! All protected handlers require a verified identity with the route's role.
//! [`serve`] owns TLS and refuses exposed plaintext; [`security::ServerSecurity`]
//! atomically rotates roles, credentials and TLS. Administrative audit events
//! carry receipts captured by the backend at mutation. See
//! `docs/CONTROL_PLANE_SECURITY.md` for deployment and audit collection.

#![deny(missing_docs)]

pub mod config;
pub mod error;
pub mod google;
mod maintenance;
pub mod security;
pub mod transport;

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use tracing::Instrument as _;

use tollgate_auth::CredentialIssuer;
use tollgate_core::{
    AccountId, AccountLimits, AccountStatus, CapacityClass, CostUnits, KeyId, LeaseId, Principal,
    PublishableSnapshot, RequestId,
};
use tollgate_store::wire::{
    API_PREFIX, AccountKeyResponse, AccountKeysResponse, AccountResponse, AcquireRequest,
    AcquireResponse, ClaimSharesRequest, ClaimSharesResponse, ConsolidateRequest,
    ConsolidateResponse, CreateAccountRequest, CreditRequest, CreditResponse, DepositRequest,
    IngestRequest, IngestResponse, IssueKeyRequest, IssuedKeyResponse, MAX_INGEST_BODY_BYTES,
    MAX_SNAPSHOT_BODY_BYTES, PrincipalsResponse, PublishSnapshotRequest, ReleaseRequest,
    ReleaseSharesRequest, RestoreExpiredRequest, RestoreLeaseRequest, RestoreResponse,
    RevokeKeyResponse, SetBudgetRequest, SetBudgetResponse, SetCapacityClassRequest,
    SetStatusRequest, SetStatusResponse, StartBillingPeriodRequest, StartBillingPeriodResponse,
    UsageResponse,
};
use tollgate_store::{
    AccountConfig, AdminState, AdminStore, Clock, CreditNote, DEFAULT_KEY_PAGE_LIMIT,
    DEFAULT_RECLAIM_BATCH_LIMIT, DEFAULT_RESTORE_BATCH_LIMIT, DEFAULT_ROLLOVER_BATCH_LIMIT,
    ForfeitScope, KeyDirectory, KeyRecord, KeySource, LeaseAllocator, ReclaimBatch, ReclaimedLease,
    Reporter, RolloverBatch, ShareAllocator, SnapshotResolution, SnapshotSource, StoreError,
    StoreHealth, UsageSink,
};

use crate::error::{ApiError, ApiJson, ApiPath, ApiQuery};
use crate::security::{
    AdminIdentity, Authorization, InstanceIdentity, OperatorIdentity, Role, ServerSecurity,
};

/// Everything the handlers need. `S` is the storage backend; the clock is the
/// single place wall time enters the server.
pub struct ServerState<S> {
    /// The backend every handler and the [`serve`] maintenance sweep act on.
    pub store: Arc<S>,
    /// The time source for lease and ingest calls, credential page reads,
    /// credential and client-certificate validity checks, audit event times,
    /// and the maintenance sweep.
    pub clock: Arc<dyn Clock>,
    /// The live verifier, role map and TLS generation, shared by the
    /// authorization middleware and the listener [`serve`] builds. Its
    /// transport mode decides whether `serve` accepts a non-loopback
    /// listener.
    pub security: Arc<ServerSecurity>,
    /// Who may mint credentials, if this deployment issues them at all (GL-121).
    ///
    /// `None` is a deliberate answer, not an omission: an instance that only
    /// verifies has no business holding the capability to create credentials,
    /// and the issuance routes answer `501` rather than pretending. That is the
    /// shape `list_principals` already uses for a backend that cannot
    /// enumerate — an unsupported capability is reported, never faked.
    pub issuer: Option<Arc<dyn CredentialIssuer + Send + Sync>>,
}

impl<S> Clone for ServerState<S> {
    fn clone(&self) -> Self {
        ServerState {
            store: Arc::clone(&self.store),
            clock: Arc::clone(&self.clock),
            security: Arc::clone(&self.security),
            issuer: self.issuer.clone(),
        }
    }
}

/// The full store bound the server needs from a backend.
pub trait Backend:
    LeaseAllocator
    + ShareAllocator
    + SnapshotSource
    + UsageSink
    + AdminStore
    + KeySource
    // A server administers credentials as well as projecting them (GL-121), so
    // its backend must be the credential *directory* and not only a source.
    // `HttpStore` implements `KeySource` but not this — correctly: it is a
    // client of a server, never the authority behind one.
    + KeyDirectory
    + StoreHealth
    + Send
    + Sync
    + 'static
{
}
impl<T> Backend for T where
    T: LeaseAllocator
        + ShareAllocator
        + SnapshotSource
        + UsageSink
        + AdminStore
        + KeySource
        + KeyDirectory
        + StoreHealth
        + Send
        + Sync
        + 'static
{
}

/// In-process handler router. Without an owned maintenance task `/readyz`
/// returns 503 even when the store answers; use [`serve`] for a ready service.
pub fn router<S: Backend>(state: ServerState<S>) -> Router {
    router_with_maintenance(state, maintenance::Monitor::unmanaged())
}

fn router_with_maintenance<S: Backend>(
    state: ServerState<S>,
    maintenance: maintenance::Monitor,
) -> Router {
    let authorization = |roles| Authorization {
        security: Arc::clone(&state.security),
        clock: Arc::clone(&state.clock),
        roles,
    };
    // Keep reader concurrency to a quarter of the default 16-connection
    // PostgreSQL pool. Smaller deployments must size upstream demand too.
    let reader = Router::new()
        .route(
            "/account-read",
            post(account_read::<S>).layer(DefaultBodyLimit::max(256)),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            Arc::new(tokio::sync::Semaphore::new(4)),
            bounded_read,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            authorization(&[Role::Reader]),
            security::authorize,
        ))
        .route_layer(axum::middleware::from_fn(private_response));
    let instance = Router::new()
        .route("/leases/acquire", post(acquire::<S>))
        .route("/leases/release", post(release::<S>))
        .route("/leases/consolidate", post(consolidate::<S>))
        .route("/leases/reclaim", post(reclaim::<S>))
        .route("/shares/claim", post(claim_shares::<S>))
        .route("/shares/release", post(release_shares::<S>))
        .route("/snapshots", get(list_principals::<S>))
        .route("/keys", get(active_keys::<S>))
        .route("/snapshots/{principal}", get(fetch_snapshot::<S>))
        .route(
            "/usage/ingest",
            post(ingest::<S>).layer(DefaultBodyLimit::max(MAX_INGEST_BODY_BYTES)),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            authorization(&[Role::Instance]),
            security::authorize,
        ));
    // Two admin routers, split by who may call them rather than by what
    // they touch. Funding, recorded charges and principal-level publication are
    // operator-only
    // at the router, so a provisioner is refused before any extractor runs;
    // every other admin route is shared, and its handler narrows what a
    // provisioner may send (#39).
    let operator = Router::new()
        .route("/accounts/{account}/deposit", post(deposit::<S>))
        .route(
            "/accounts/{account}/usage/{request_id}",
            get(recorded_usage::<S>),
        )
        .route(
            "/accounts/{account}/usage/{request_id}/credit",
            post(credit_usage::<S>),
        )
        .route(
            "/accounts/{account}/leases/{lease_id}/restore-forfeited",
            post(restore_lease::<S>),
        )
        .route(
            "/accounts/{account}/restore-forfeited",
            post(restore_expired::<S>),
        )
        .route(
            "/snapshots/{principal}",
            put(publish_snapshot::<S>)
                .delete(remove_snapshot::<S>)
                .layer(DefaultBodyLimit::max(MAX_SNAPSHOT_BODY_BYTES)),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            authorization(&[Role::Operator]),
            security::authorize,
        ));
    let shared = Router::new()
        .route("/accounts/{account}/limits", post(set_account_limits::<S>))
        .route("/accounts", post(create_account::<S>))
        .route("/accounts/{account}", get(account::<S>))
        .route("/accounts/{account}/budget", put(set_budget::<S>))
        .route(
            "/accounts/{account}/budget/periods",
            post(start_billing_period::<S>),
        )
        .route(
            "/accounts/{account}/keys",
            post(issue_key::<S>).get(list_account_keys::<S>),
        )
        .route(
            "/accounts/{account}/keys/{key}",
            axum::routing::delete(revoke_account_key::<S>),
        )
        .route(
            "/accounts/{account}/keys/{key}/snapshot",
            put(publish_key_snapshot::<S>)
                .delete(remove_key_snapshot::<S>)
                .layer(DefaultBodyLimit::max(MAX_SNAPSHOT_BODY_BYTES)),
        )
        .route("/accounts/{account}/status", post(set_status::<S>))
        .route(
            "/accounts/{account}/capacity-class",
            post(set_capacity_class::<S>),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            authorization(&[Role::Operator, Role::Provisioner]),
            security::authorize,
        ));
    Router::new()
        .route("/livez", get(async || StatusCode::OK))
        .route(
            "/readyz",
            get(readyz::<S>).layer(axum::Extension(maintenance)),
        )
        .nest(
            API_PREFIX,
            instance
                .merge(reader)
                .nest("/admin", operator.merge(shared)),
        )
        .with_state(state)
        .layer(axum::middleware::from_fn(error::report_http_failure))
}

async fn private_response(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

async fn bounded_read(
    State(slots): State<Arc<tokio::sync::Semaphore>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<axum::response::Response, ApiError> {
    let unavailable = |code| ApiError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code,
        title: "account read unavailable".into(),
        generation: None,
        balance_exhaustion: None,
        balance_shortfall: None,
    };
    let _permit = slots
        .try_acquire()
        .map_err(|_| unavailable("account-read-busy"))?;
    tokio::time::timeout(std::time::Duration::from_secs(5), next.run(request))
        .await
        .map_err(|_| unavailable("account-read-timeout"))
}

async fn account_read<S: Backend>(
    _reader: security::ReaderIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<tollgate_store::wire::AccountReadRequest>,
) -> Result<Json<tollgate_store::AccountSummary>, ApiError> {
    let summary = state
        .store
        .account_for_principal(request.principal, state.clock.now())
        .await?
        .ok_or_else(|| ApiError::not_found("no-live-account", "no account for this credential"))?;
    summary.validate()?;
    Ok(Json(summary))
}

/// Serve until `shutdown` resolves, running the maintenance sweep every
/// `reclaim_interval` in the background (INVARIANTS.md GL-9's server half).
pub async fn serve<S: Backend>(
    listener: tokio::net::TcpListener,
    state: ServerState<S>,
    reclaim_interval: std::time::Duration,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    if reclaim_interval.is_zero()
        || tokio::time::Instant::now()
            .checked_add(reclaim_interval)
            .is_none()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "reclaim_interval must be positive and fit the monotonic clock",
        ));
    }
    let listener = transport::SecureListener::new(listener, Arc::clone(&state.security))?;
    let sweep_store = Arc::clone(&state.store);
    let sweep_clock = Arc::clone(&state.clock);
    let mut sweeper = maintenance::Task::spawn(move |health| {
        maintenance_sweep(sweep_store, sweep_clock, reclaim_interval, health).instrument(
            tracing::info_span!(
                "maintenance_sweep",
                interval_ms = reclaim_interval.as_millis()
            ),
        )
    });
    // Axum spawns its signal waiter. Hand it only a receiver; retaining the
    // sender and the caller's future here makes every serve exit close the
    // signal, including cancellation before the caller requests shutdown.
    let (signal, signalled) = tokio::sync::oneshot::channel::<()>();
    let mut signal = Some(signal);
    let server = axum::serve(
        listener,
        router_with_maintenance(state, sweeper.monitor.clone())
            .into_make_service_with_connect_info::<transport::PeerIdentity>(),
    )
    .with_graceful_shutdown(async move {
        // Sender drop is also a shutdown signal: it means serve exited.
        let Ok(()) = signalled.await else { return };
    });
    let server = std::future::IntoFuture::into_future(server);
    tokio::pin!(server, shutdown);
    loop {
        tokio::select! {
            biased;
            result = &mut sweeper.join => {
                if result.as_ref().is_err_and(|error| error.is_cancelled())
                    && sweeper.stop.requested()
                {
                    // Expected cancellation after the graceful-shutdown signal.
                    // Readiness was withdrawn before the abort; HTTP may drain.
                    return server.await;
                }
                sweeper.stop.stop();
                drop(signal.take());
                let reason = match result {
                    Err(error) if error.is_panic() => "panic",
                    Err(_) => "cancelled",
                    Ok(()) => "unexpected-return",
                };
                tracing::error!(
                    operation = "maintenance",
                    reason,
                    "server maintenance task stopped; stopping the listener"
                );
                return Err(std::io::Error::other("server maintenance task stopped unexpectedly"));
            }
            result = &mut server => return result,
            () = &mut shutdown, if signal.is_some() => {
                sweeper.stop.stop();
                drop(signal.take());
            }
        }
    }
}

/// Reclaim expired leases and roll due budget periods forever, on the
/// configured interval.
///
/// This is INVARIANTS.md GL-9's server half, and it is the only thing that
/// returns units stranded by a crashed holder. A store can serve `ping` and
/// fail maintenance, so each outcome is published to readiness and reported
/// independently. Silence about success would
/// leave "the sweep is running but finding nothing" and "the sweep stopped"
/// indistinguishable.
///
/// The rollover pass (GL-97) shares this tick rather than owning a timer,
/// because it needs the same three things and gets them here already: a frozen
/// cutoff, a bounded drain, and a failure that is reported rather than
/// swallowed. It is also the only trigger — without it a schedule is a stored
/// intention nothing ever acts on — and a boundary the pass misses is not lost
/// but late, since the store crosses it on the next tick that sees it. The two
/// passes are independent: one failing must not stop the other, because a
/// stuck rollover stranding quota would be a strictly worse outcome than a
/// late allowance.
async fn maintenance_sweep<S: Backend>(
    store: Arc<S>,
    clock: Arc<dyn Clock>,
    interval: std::time::Duration,
    mut health: maintenance::Publisher,
) {
    #[derive(Default)]
    struct Progress {
        leases: u128,
        units: u128,
        batches: u64,
        /// Accounts whose expired leases a batch left because they were held.
        held: std::collections::BTreeSet<tollgate_core::AccountId>,
    }

    impl Progress {
        /// Count a returned batch and what it settled.
        fn record(&mut self, batch: &ReclaimBatch) -> Result<(), StoreError> {
            let batches = self
                .batches
                .checked_add(1)
                .ok_or_else(|| StoreError("reclaim cycle batch count overflow".into()))?;
            self.settled(batch)?;
            self.batches = batches;
            Ok(())
        }

        /// Count what a returned batch, or a failed call, committed.
        fn settled(&mut self, batch: &ReclaimBatch) -> Result<(), StoreError> {
            let batch_leases =
                u128::from(u64::try_from(batch.len()).map_err(|_| {
                    StoreError("reclaim batch lease count exceeds u64 range".into())
                })?);
            let batch_units = batch.reclaimed().iter().try_fold(0u128, |total, lease| {
                total
                    .checked_add(u128::from(lease.forfeited.get()))
                    .ok_or_else(|| StoreError("reclaim batch unit total overflow".into()))
            })?;
            let leases = self
                .leases
                .checked_add(batch_leases)
                .ok_or_else(|| StoreError("reclaim cycle lease count overflow".into()))?;
            let units = self
                .units
                .checked_add(batch_units)
                .ok_or_else(|| StoreError("reclaim cycle unit total overflow".into()))?;
            self.held.extend(batch.deferred_accounts());
            (self.leases, self.units) = (leases, units);
            Ok(())
        }
    }

    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        // Freeze the cutoff for this cycle. A continuously advancing cutoff
        // could make a busy allocator feed the drain forever; a fixed one is
        // a finite backlog and still returns all quota expired at this tick.
        let now = clock.now();
        let mut progress = Progress::default();
        let outcome = loop {
            match store
                .reclaim_expired_batch(now, DEFAULT_RECLAIM_BATCH_LIMIT)
                .await
            {
                Ok(batch) => {
                    if progress.record(&batch).is_err() {
                        tracing::error!(
                            operation = "reclaim",
                            "reclaim progress counter overflowed; stopping maintenance"
                        );
                        return;
                    }
                    if !batch.is_saturated() {
                        break Ok(());
                    }
                    // MemoryStore can finish a batch without an .await that
                    // yields. Let request handlers run between backlog chunks;
                    // PostgreSQL benefits from the same explicit fairness.
                    tokio::task::yield_now().await;
                }
                // The transactions the call committed stand, and no later
                // call settles those leases again.
                Err(error) => {
                    if progress.settled(&error.committed).is_err() {
                        tracing::error!(
                            operation = "reclaim",
                            "reclaim progress counter overflowed; stopping maintenance"
                        );
                        return;
                    }
                    break Err(error);
                }
            }
        };

        // Whatever else the pass did, expired leases it could not reach stay
        // active, and only this says why (INVARIANTS.md 19).
        if !progress.held.is_empty() {
            tracing::warn!(
                operation = "reclaim",
                held_accounts = progress.held.len(),
                account_ids = ?progress.held,
                "reclaim left expired leases of accounts other work holds; \
                 the next tick tries them again"
            );
        }

        let Ok(report) = health.record(maintenance::Operation::Reclaim, outcome.is_ok()) else {
            tracing::error!(
                operation = "reclaim",
                "maintenance failure counter exhausted"
            );
            return;
        };
        match outcome {
            Ok(()) => {
                if report.recovered_after > 0 {
                    tracing::info!(
                        operation = "reclaim",
                        after_failures = report.recovered_after,
                        "reclaim sweep recovered"
                    );
                }
                // A swept lease is one its holder never released, so its
                // remainder was forfeited rather than returned (GL-136). Units
                // forfeited are an operator signal: a crash, or a shutdown
                // whose release deadline lapsed.
                if progress.units > 0 {
                    tracing::warn!(
                        leases = %progress.leases,
                        forfeited_units = %progress.units,
                        batches = progress.batches,
                        "swept unreleased leases; their remainders are forfeited as provisional loss"
                    );
                } else if progress.leases > 0 {
                    tracing::info!(
                        leases = %progress.leases,
                        forfeited_units = %progress.units,
                        batches = progress.batches,
                        "swept unreleased leases with nothing left to forfeit"
                    );
                }
            }
            Err(_) => {
                macro_rules! report_failure {
                    ($level:ident) => {
                        tracing::$level!(
                            operation = "reclaim",
                            code = "storage",
                            consecutive_failures = report.failures,
                            reclaimed_leases = %progress.leases,
                            forfeited_units = %progress.units,
                            completed_batches = progress.batches,
                            "reclaim sweep failed; confirmed settlements stay committed and remaining expired leases stay stranded until it recovers"
                        );
                    };
                }
                if report.failures >= maintenance::PERSISTENT_FAILURES {
                    report_failure!(error);
                } else {
                    report_failure!(warn);
                }
            }
        }
        if roll_due_periods(store.as_ref(), now, &mut health)
            .await
            .is_break()
        {
            return;
        }
    }
}

/// `accounts` plus the crossings `batch` confirms, or `None` past the counter.
fn count(accounts: u64, batch: &RolloverBatch) -> Option<u64> {
    u64::try_from(batch.len())
        .ok()
        .and_then(|rolled| accounts.checked_add(rolled))
}

/// Unreachable short of a backend ignoring the batch limit forever, and still
/// not a place to wrap: a counter that silently restarts would under-report a
/// boundary that rolled more accounts than it claimed.
fn stop_on_overflow(accounts: u64, batches: u64) -> std::ops::ControlFlow<()> {
    tracing::error!(
        accounts,
        batches,
        "budget rollover progress counter overflowed; stopping maintenance"
    );
    std::ops::ControlFlow::Break(())
}

/// Drain the rollover pass for one tick.
///
/// Bounded per transaction and drained to a partial batch, exactly as the
/// reclaim loop above is, and for a sharper reason: every scheduled account is
/// due at the same instant, so the first tick after midnight on the 1st has
/// the whole scheduled population to cross. A single unbounded statement there
/// would hold locks across the entire account table.
///
/// Failures are reported and the tick ends. Retrying inside the tick would
/// spin against a store that is down; the next tick is the retry, and until it
/// succeeds the affected accounts keep spending last period's allowance, which
/// is late rather than wrong. Only counter exhaustion breaks maintenance;
/// a reported backend failure continues to the next scheduled retry.
async fn roll_due_periods<S: Backend>(
    store: &S,
    now: jiff::Timestamp,
    health: &mut maintenance::Publisher,
) -> std::ops::ControlFlow<()> {
    let mut accounts: u64 = 0;
    let mut batches: u64 = 0;
    let mut deferrals: u128 = 0;
    let (refused, refused_truncated);
    loop {
        match store
            .roll_due_periods(now, DEFAULT_ROLLOVER_BATCH_LIMIT)
            .await
        {
            Ok(batch) => {
                let Some(total) = count(accounts, &batch).zip(batches.checked_add(1)) else {
                    return stop_on_overflow(accounts, batches);
                };
                (accounts, batches) = total;
                // `usize` terms cannot fill a `u128`.
                deferrals += batch.deferred() as u128;
                if !batch.is_saturated() {
                    (refused, refused_truncated) =
                        (batch.refused().to_vec(), batch.refused_truncated());
                    break;
                }
                // MemoryStore can finish a batch without an .await that
                // yields; let request handlers run between chunks.
                tokio::task::yield_now().await;
            }
            Err(error) => {
                // The crossings the failed call committed stand, and no later
                // pass reports them.
                let Some(accounts) = count(accounts, &error.committed) else {
                    return stop_on_overflow(accounts, batches);
                };
                deferrals += error.committed.deferred() as u128;
                let Ok(report) = health.record(maintenance::Operation::Rollover, false) else {
                    tracing::error!(
                        operation = "budget-rollover",
                        "maintenance failure counter exhausted"
                    );
                    return std::ops::ControlFlow::Break(());
                };
                macro_rules! report_failure {
                    ($level:ident) => {
                        tracing::$level!(
                            operation = "budget-rollover",
                            code = "storage",
                            consecutive_failures = report.failures,
                            rolled_accounts = accounts,
                            completed_batches = batches,
                            deferred_accounts = %deferrals,
                            "budget rollover failed; accounts past their boundary keep last period's allowance until it recovers"
                        );
                    };
                }
                if report.failures >= maintenance::PERSISTENT_FAILURES {
                    report_failure!(error);
                } else {
                    report_failure!(warn);
                }
                return std::ops::ControlFlow::Continue(());
            }
        }
    }
    let report = health
        .record(maintenance::Operation::Rollover, true)
        .expect("a successful pass clears its failure counter without arithmetic");
    if report.recovered_after > 0 {
        tracing::info!(
            operation = "budget-rollover",
            after_failures = report.recovered_after,
            "budget rollover recovered"
        );
    }
    if accounts > 0 {
        tracing::info!(accounts, batches, "rolled budget periods");
    }
    if deferrals > 0 {
        tracing::warn!(
            operation = "budget-rollover",
            deferred_accounts = %deferrals,
            "accounts held by other work were not rolled; they keep last period's allowance until a later pass reaches them"
        );
    }
    if !refused.is_empty() {
        tracing::warn!(
            operation = "budget-rollover",
            refused_accounts = refused.len(),
            accounts = ?refused,
            more_refused = refused_truncated,
            "allowances that do not fit the ledger were not deposited; those accounts keep last period's allowance until their schedule is lowered or removed"
        );
    }
    std::ops::ControlFlow::Continue(())
}

/// Ready only when the backing store answers (review finding GL-11): a server
/// whose source of truth or maintenance is unavailable must not attract traffic.
async fn readyz<S: Backend>(
    State(state): State<ServerState<S>>,
    axum::Extension(maintenance): axum::Extension<maintenance::Monitor>,
) -> StatusCode {
    match state.store.ping().await {
        Ok(()) if maintenance.healthy() => StatusCode::OK,
        Ok(()) => StatusCode::SERVICE_UNAVAILABLE,
        Err(_) => {
            tracing::warn!(
                operation = "readiness",
                code = "storage",
                "readiness probe failed: the store did not answer"
            );
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

async fn acquire<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<AcquireRequest>,
) -> Result<Json<AcquireResponse>, ApiError> {
    let grant = state
        .store
        .acquire(
            request.account_id,
            request.requested,
            request.ttl.duration()?,
            state.clock.now(),
        )
        .await?;
    Ok(Json(grant))
}

/// Claim an instance's share of each fleet-scoped account it is serving
/// (#208). The holder names itself: the id distinguishes processes behind one
/// instance identity, and authenticates nothing.
async fn claim_shares<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<ClaimSharesRequest>,
) -> Result<Json<ClaimSharesResponse>, ApiError> {
    let ttl = request
        .ttl
        .duration()
        .map_err(|_| tollgate_store::ShareError::InvalidTtl)?;
    let outcomes = state
        .store
        .claim_shares(request.holder_id, &request.claims, ttl, state.clock.now())
        .await?;
    Ok(Json(ClaimSharesResponse { outcomes }))
}

async fn release_shares<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<ReleaseSharesRequest>,
) -> Result<StatusCode, ApiError> {
    state.store.release_shares(request.holder_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn release<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<ReleaseRequest>,
) -> Result<StatusCode, ApiError> {
    state
        .store
        .release(
            request.lease_id,
            request.fencing_token,
            request.unspent,
            state.clock.now(),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Return a lease's unspent units and re-grant against the restored balance,
/// in one backend transaction.
///
/// It is a route rather than two calls the instance could make itself for the
/// reason the trait method exists: split across the wire, another instance can
/// take the returned units in the gap, and the grant policy can hand back less
/// than was returned (`LeaseAllocator::consolidate`).
async fn consolidate<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<ConsolidateRequest>,
) -> Result<Json<ConsolidateResponse>, ApiError> {
    let grant = state
        .store
        .consolidate(
            request.lease_id,
            request.fencing_token,
            request.unspent,
            request.requested,
            request.needed,
            request.ttl.duration()?,
            state.clock.now(),
        )
        .await?;
    Ok(Json(grant))
}

async fn reclaim<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
) -> Result<Json<Vec<ReclaimedLease>>, ApiError> {
    match state.store.reclaim_expired(state.clock.now()).await {
        Ok(reclaimed) => Ok(Json(reclaimed)),
        Err(error) => {
            // The response is the failure; the log is where an operator finds
            // what the drain had already committed.
            let forfeited: u128 = error
                .committed
                .reclaimed()
                .iter()
                .map(|lease| u128::from(lease.forfeited.get()))
                .sum();
            tracing::warn!(
                operation = "reclaim",
                code = "storage",
                reclaimed_leases = error.committed.len(),
                forfeited_units = %forfeited,
                "requested reclaim failed; confirmed settlements stay committed"
            );
            Err(error.source.into())
        }
    }
}

async fn fetch_snapshot<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(principal): ApiPath<Principal>,
) -> Result<Json<Arc<tollgate_core::AccountSnapshot>>, ApiError> {
    match state.store.snapshot(principal).await? {
        SnapshotResolution::Present(snapshot) => Ok(Json(snapshot.into_inner())),
        SnapshotResolution::Revoked { generation } => Err(ApiError::revoked(generation)),
        SnapshotResolution::Unknown => Err(ApiError::not_found("unknown-principal", "no snapshot")),
        SnapshotResolution::Unreadable { generation } => Err(ApiError::unreadable(generation)),
    }
}

/// The principal catalogue, for instances that track every customer rather
/// than a configured slice (GL-48).
///
/// A backend that cannot enumerate answers 501 rather than an empty list: an
/// empty catalogue and an unsupported one lead an instance to opposite
/// conclusions — forget everything, or keep what you were configured with —
/// and conflating them would silently strand it on a stale set.
async fn list_principals<S: Backend>(
    _identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
) -> Result<Json<PrincipalsResponse>, ApiError> {
    match state.store.principals().await? {
        Some(principals) => Ok(Json(PrincipalsResponse { principals })),
        None => Err(ApiError::not_implemented(
            "enumeration-unsupported",
            "this backend cannot list principals",
        )),
    }
}

async fn ingest<S: Backend>(
    identity: InstanceIdentity,
    State(state): State<ServerState<S>>,
    body: Result<ApiJson<IngestRequest>, ApiError>,
) -> Result<Json<IngestResponse>, ApiError> {
    let ApiJson(request) = body.map_err(|mut error| {
        // Only this route accepts usage batches. The shared JSON rejection
        // describes the byte limit without advice about another route's data.
        if error.status == StatusCode::PAYLOAD_TOO_LARGE {
            error.title.push_str(&format!(
                "; usage batches are capped at {} events",
                tollgate_store::MAX_INGEST_BATCH
            ));
        }
        error
    })?;
    let now = state.clock.now();
    // A deferral is answered only to a sender that asked for one: to any other,
    // success means every event was classified.
    // The authenticated name is the actor of any credit this batch applies.
    let reporter = Reporter::new(identity.0.name())
        .expect("a control identity's name is 1 to 128 bytes of printable ASCII");
    let outcome = state
        .store
        .ingest_from(&reporter, &request.events, request.defer_held, now)
        .await?;
    Ok(Json(outcome.into()))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyQuery {
    after: Option<tollgate_core::KeyId>,
    limit: Option<usize>,
}

async fn active_keys<S: Backend>(
    _instance: InstanceIdentity,
    State(state): State<ServerState<S>>,
    ApiQuery(query): ApiQuery<KeyQuery>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let limit = credential_page_limit(query.limit)?;
    let page = state
        .store
        .active_keys_page(state.clock.now(), query.after, limit)
        .await
        .and_then(|page| {
            page.validate_request(query.after, limit)?;
            Ok(page)
        })
        .map_err(|_| ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "credential-source-unavailable",
            title: "credential source is unavailable".into(),
            generation: None,
            balance_exhaustion: None,
            balance_shortfall: None,
        })?;
    let body = tollgate_store::wire::KeysResponse {
        revision: page.revision(),
        as_of: page.as_of(),
        next_after: page.next_after(),
        unreadable: page.unreadable().key_ids.clone(),
        unnamed_unreadable: page.unreadable().unnamed,
        keys: page.into_records(),
    };
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(body),
    ))
}

/// Create an account. An operator states its opening balance and status; a
/// provisioner may only restate the one account shape it is allowed to make —
/// unfunded and suspended — and the store fixes that shape, `BestEffort`
/// included, whatever arrives (#39).
async fn create_account<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiJson(request): ApiJson<CreateAccountRequest>,
) -> Result<StatusCode, ApiError> {
    let clock = state.clock.as_ref();
    let account = request.account_id;
    match &admin {
        AdminIdentity::Operator(_) => {
            admin
                .run(
                    "create_account",
                    account,
                    clock,
                    state.store.create_account(AccountConfig {
                        account_id: account,
                        initial_balance: request.initial_balance,
                        status: request.status,
                        capacity_class: CapacityClass::Assured,
                    }),
                )
                .await?;
        }
        AdminIdentity::Provisioner(_, creator, _) => {
            if request.initial_balance != CostUnits::ZERO {
                return Err(admin.refuse(
                    "create_account",
                    account,
                    clock,
                    "scope-forbidden",
                    "a provisioner may only create an unfunded account",
                ));
            }
            if request.status != AccountStatus::Suspended {
                return Err(admin.refuse(
                    "create_account",
                    account,
                    clock,
                    "scope-forbidden",
                    "a provisioner may only create a suspended account",
                ));
            }
            admin
                .run(
                    "create_account",
                    account,
                    clock,
                    state
                        .store
                        .create_provisioned_account(account, creator.clone()),
                )
                .await?;
        }
    }
    Ok(StatusCode::CREATED)
}

async fn deposit<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<DepositRequest>,
) -> Result<StatusCode, ApiError> {
    if request.units == CostUnits::ZERO {
        return Err(ApiError::bad_request(
            "zero-deposit",
            "deposit must be positive",
        ));
    }
    operator
        .run(
            "deposit",
            account,
            state.clock.as_ref(),
            state.store.deposit(account, request.units),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// One recorded charge and its credit, if any. Operator only, as the credit
/// is; a read, so it takes no audit receipt.
async fn recorded_usage<S: Backend>(
    _: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, request_id)): ApiPath<(AccountId, RequestId)>,
) -> Result<Json<UsageResponse>, ApiError> {
    let charge = state.store.recorded_charge(account, request_id).await?;
    Ok(Json(charge.into()))
}

/// Credit one committed charge back to its account, once (INVARIANTS.md 44).
///
/// Operator only: a credit is funding. The actor recorded with the credit is the
/// verified identity's name, never anything the request states. A repeat is a
/// `200` with `applied: false` and the original record, which is also how a
/// caller learns the outcome of a call whose response it lost.
async fn credit_usage<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, request_id)): ApiPath<(AccountId, RequestId)>,
    ApiJson(request): ApiJson<CreditRequest>,
) -> Result<Json<CreditResponse>, ApiError> {
    let note = CreditNote::operator(operator.0.name(), request.reason)?;
    let outcome = operator
        .run(
            "credit_usage",
            format!("{account}/usage/{request_id}"),
            state.clock.as_ref(),
            state
                .store
                .credit_usage(account, request_id, &note, state.clock.now()),
        )
        .await?;
    Ok(Json(CreditResponse {
        applied: outcome.applied,
        credit: outcome.credit.into(),
    }))
}

/// Restore the units an expiry reclaim forfeited on one lease (INVARIANTS.md
/// 49). Audited, with the account's settlement loss before and after.
async fn restore_lease<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, lease_id)): ApiPath<(AccountId, LeaseId)>,
    ApiJson(request): ApiJson<RestoreLeaseRequest>,
) -> Result<Json<RestoreResponse>, ApiError> {
    restore(
        &operator,
        &state,
        account,
        ForfeitScope::Lease(lease_id),
        request.reason,
        format!("{account}/leases/{lease_id}"),
    )
    .await
}

/// Restore every reclaimed lease of an account that expired before an instant,
/// a bounded batch at a time.
async fn restore_expired<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<RestoreExpiredRequest>,
) -> Result<Json<RestoreResponse>, ApiError> {
    restore(
        &operator,
        &state,
        account,
        ForfeitScope::ExpiredBefore(request.expired_before),
        request.reason,
        format!("{account}/forfeited"),
    )
    .await
}

async fn restore<S: Backend>(
    operator: &OperatorIdentity,
    state: &ServerState<S>,
    account: AccountId,
    scope: ForfeitScope,
    reason: String,
    target: String,
) -> Result<Json<RestoreResponse>, ApiError> {
    let note = CreditNote::operator(operator.0.name(), reason)?;
    let limit = std::num::NonZeroUsize::new(DEFAULT_RESTORE_BATCH_LIMIT)
        .expect("the restore batch limit is positive");
    let outcome = operator
        .run(
            "restore_forfeited",
            target,
            state.clock.as_ref(),
            state
                .store
                .restore_forfeited(account, scope, &note, limit, state.clock.now()),
        )
        .await?;
    Ok(Json(outcome.into()))
}

async fn set_status<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<SetStatusRequest>,
) -> Result<Json<SetStatusResponse>, ApiError> {
    let clock = state.clock.as_ref();
    // 200 with the blast radius, not 204: the ledger half is one row, but the
    // snapshot half is however many credentials the account has, and an
    // operator has no other way to learn which (GL-51).
    let change = match admin.scope() {
        None => {
            admin
                .run(
                    "set_account_status",
                    account,
                    clock,
                    state.store.set_account_status(account, request.status),
                )
                .await?
        }
        // Activation only, and through the store operation that checks the
        // account's provenance, its creator and the operator hold inside the
        // same transaction as the write (#39, #187). The creator is also
        // checked here first, as on every other route, so a refusal is
        // audited before the store is asked.
        Some(scope) => {
            if request.status != AccountStatus::Active {
                return Err(admin.refuse(
                    "set_account_status",
                    account,
                    clock,
                    "scope-forbidden",
                    "a provisioner may only activate an account",
                ));
            }
            admin
                .check_account(&*state.store, account, "set_account_status", account, clock)
                .await?;
            admin
                .run(
                    "set_account_status",
                    account,
                    clock,
                    state.store.activate_provisioned(account, &scope),
                )
                .await?
        }
    };
    Ok(Json(SetStatusResponse {
        republished: change.republished,
        unreadable: change.unreadable,
    }))
}

/// One account's administrative state, for an operator or an application
/// backend acting for its customer (GL-121).
///
/// A read, so it takes no audit receipt: the receipt convention describes
/// committed *outcomes*, and this commits nothing. It is still operator-only —
/// an instance credential cannot reach it, because it exposes an account's
/// funding position.
///
/// 404 for an unknown account rather than a zeroed body, so a caller cannot
/// read "does not exist" as "exists with no funding".
async fn account<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
) -> Result<Json<AccountResponse>, ApiError> {
    let as_of = state.clock.now();
    let clock = state.clock.as_ref();
    let found = match state.store.account_view(account).await {
        Ok(Some(view)) => Ok(view),
        Ok(None) => Err(ApiError::not_found("unknown-account", "no such account")),
        Err(error) => Err(ApiError::from(error)),
    };
    let view = found.map_err(|error| admin.unresolved("account_view", account, clock, error))?;
    // The view itself is the provenance evidence, so a provisioner's scope
    // check needs no second read here.
    if let Err((code, title)) = admin.reaches(&view) {
        return Err(admin.refuse("account_view", account, clock, code, title));
    }
    let funding = view.conservation;
    Ok(Json(AccountResponse {
        account_id: view.account_id,
        as_of,
        status: view.status,
        capacity_class: view.capacity_class,
        origin: view.origin,
        created_by: view.created_by.clone(),
        status_set_by: view.status_set_by,
        capacity_class_held: view.capacity_class_held,
        limits_held: view.limits_held,
        budget_held: view.budget_held,
        key_policy_held: view.key_policy_held,
        budget: view.schedule,
        period_start: view.period_start,
        billing_period_end: view.billing_period_end,
        balance: funding.balance,
        outstanding_lease_grants: funding.active_lease_grants,
        settled_usage: funding.settled_usage,
        expired_allowance: funding.expired,
        settlement_loss: funding.settlement_loss,
        deposited: funding.deposited,
        overage_recorded: funding.overage_recorded,
        restored: funding.restored,
        overage_forgiven: view.overage_forgiven,
    }))
}

/// Set or clear an account's periodic allowance (GL-121).
///
/// Audited through the receipt convention, so the response reports what the
/// call actually replaced rather than echoing the request back. A repeat is a
/// success with equal `previous` and `current`: the caller's intent is
/// satisfied, and saying so is more useful than a conflict.
async fn set_budget<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<SetBudgetRequest>,
) -> Result<Json<SetBudgetResponse>, ApiError> {
    let clock = state.clock.as_ref();
    // A periodic allowance funds admission, so a provisioner's is bounded by
    // its identity's ceiling (#39). Clearing a schedule funds nothing, so it
    // skips the ceiling. It can defund: leaving a billing cycle, by clearing
    // the schedule or moving to a calendar one, expires the cycle's allowance
    // (#186). So the store refuses a provisioner changing or clearing a
    // schedule an operator set, or leaving an open cycle an operator's start
    // funded, as `operator-hold`; the allowance a provisioner's own starts
    // funded is its to expire.
    if let AdminIdentity::Provisioner(_, _, limits) = &admin
        && request
            .budget
            .is_some_and(|budget| budget.allowance > limits.max_budget_allowance())
    {
        return Err(admin.refuse(
            "set_budget_schedule",
            account,
            clock,
            "scope-forbidden",
            "budget allowance exceeds this provisioner's ceiling",
        ));
    }
    admin
        .check_account(
            &*state.store,
            account,
            "set_budget_schedule",
            account,
            clock,
        )
        .await?;
    // The receipt carries what this call actually replaced, so the outcome is
    // mapped to it rather than re-read. Reporting `request.budget` as
    // `previous` would echo the caller's own input back as history, and a
    // separate read afterwards would be a different snapshot — either way the
    // response would stop describing what committed here.
    let previous = admin
        .run(
            "set_budget_schedule",
            account,
            state.clock.as_ref(),
            async {
                // A provisioner's write reads the schedule's author inside
                // the store's transaction, so one an operator set holds
                // against its plan sync (#186).
                let now = clock.now();
                let written = if let Some(scope) = admin.scope() {
                    state
                        .store
                        .set_provisioned_budget_schedule(account, request.budget, now, &scope)
                        .await
                } else {
                    state
                        .store
                        .set_budget_schedule(account, request.budget, now)
                        .await
                };
                written.map(|receipt| {
                    let replaced = match receipt.before {
                        AdminState::Budget { schedule, .. }
                        | AdminState::BudgetPeriod { schedule, .. } => schedule,
                        _ => None,
                    };
                    tollgate_store::AdminReceipt::new(replaced, receipt.before, receipt.after)
                })
            },
        )
        .await?;
    Ok(Json(SetBudgetResponse {
        previous,
        current: request.budget,
    }))
}

/// Start one period of a billing-cycle account's allowance (#186).
///
/// A billing cycle funds at most its highest authorized allowance: a start
/// with no cycle open opens one, expiring the unspent allowance and depositing
/// the schedule's in its place, as does an upgrade that resets the billing date
/// while one is open; any other start while one is open deposits only an
/// increase over the cycle's allowance (`billing::plan_start`). A provisioner's
/// ceiling is its identity's budget ceiling, which the store compares with
/// the schedule under the deposit's own lock, so a schedule change racing
/// this start cannot slip past it.
async fn start_billing_period<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<StartBillingPeriodRequest>,
) -> Result<Json<StartBillingPeriodResponse>, ApiError> {
    let clock = state.clock.as_ref();
    let target = format!("{account}/budget/periods/{}", request.period_id.as_str());
    admin
        .check_account(
            &*state.store,
            account,
            "start_billing_period",
            &target,
            clock,
        )
        .await?;
    let allowance_ceiling = match &admin {
        AdminIdentity::Provisioner(_, _, limits) => Some(limits.max_budget_allowance()),
        AdminIdentity::Operator(_) => None,
    };
    let start = tollgate_store::BillingPeriodStart {
        period_id: request.period_id.clone(),
        ends_at: request.ends_at,
        allowance_ceiling,
    };
    let outcome = admin
        .run("start_billing_period", &target, clock, async {
            // A provisioner's ownership is decided inside the store's lock
            // as well as here (#187), and its start never marks the cycle
            // operator-funded (#186).
            match admin.scope() {
                Some(scope) => {
                    state
                        .store
                        .start_provisioned_billing_period(account, start, clock.now(), &scope)
                        .await
                }
                None => {
                    state
                        .store
                        .start_billing_period(account, start, clock.now())
                        .await
                }
            }
        })
        .await?;
    Ok(Json(outcome))
}

/// Issue one credential for an account, disclosing its secret exactly once.
///
/// **Order matters and is the contract.** The credential is minted, then
/// stored, and only then returned. A crash between minting and storing loses a
/// secret nobody has — harmless. The reverse order would hand out a credential
/// the server has never heard of, and no later reconciliation could repair it,
/// because what persists is a digest and the secret cannot be derived from it.
///
/// A lost *response* is recoverable without reissuing: the caller chose the
/// `key_id`, so resending the same request answers `409` — the credential
/// exists, and its secret is gone. The remedy is to revoke and issue a new
/// one, never to ask for the same secret again.
async fn issue_key<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<IssueKeyRequest>,
) -> Result<(StatusCode, Json<IssuedKeyResponse>), ApiError> {
    // Before minting: a refused provisioner must not cost entropy, and a key
    // for an account it does not own must never exist even briefly (#39).
    admin
        .check_account(
            &*state.store,
            account,
            "issue_key",
            format!("{account}/keys/{}", request.key_id),
            state.clock.as_ref(),
        )
        .await?;
    let issuer = state.issuer.as_ref().ok_or_else(|| {
        ApiError::not_implemented(
            "issuance-unsupported",
            "this deployment does not issue credentials",
        )
    })?;
    let minted = issuer.mint(request.key_id).map_err(|_| {
        // 503, not 500: entropy exhaustion is an operational condition the
        // caller should retry, not a defect in the request.
        ApiError {
            status: axum::http::StatusCode::SERVICE_UNAVAILABLE,
            code: "entropy-unavailable",
            title: "credential entropy unavailable".into(),
            generation: None,
            balance_exhaustion: None,
            balance_shortfall: None,
        }
    })?;
    // Disclosed exactly as minted: the text is what the digest covers, so
    // the credential the owner presents is the credential that verifies.
    // An embedder's issuer that breaks that contract is refused before the
    // record is stored, so no unpresentable credential ever exists.
    let secret = std::str::from_utf8(&minted.secret)
        .ok()
        .filter(|text| !text.is_empty() && text.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or_else(|| ApiError {
            status: axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            code: "issuer-misconfigured",
            title: "the configured issuer minted a credential that cannot be presented".into(),
            generation: None,
            balance_exhaustion: None,
            balance_shortfall: None,
        })?
        .to_owned();

    let record = KeyRecord {
        key_id: minted.key_id,
        account_id: account,
        principal: minted.principal,
        digest: minted.digest,
        not_after: request.not_after,
    };
    admin
        .run(
            "issue_key",
            format!("{account}/keys/{}", minted.key_id),
            state.clock.as_ref(),
            async {
                // A provisioner's issuance checks its scope under the same
                // account lock as the bound and the write (#187).
                let now = state.clock.now();
                match admin.scope() {
                    Some(scope) => {
                        state
                            .store
                            .issue_provisioned_key(record, request.max_active_keys, now, &scope)
                            .await
                    }
                    None => {
                        state
                            .store
                            .insert_key_within_audited(record, request.max_active_keys, now)
                            .await
                    }
                }
            },
        )
        .await?;

    // 201, as `create_account` answers: this made a credential that did not
    // exist. It is also what distinguishes the successful call from the 409 a
    // resent request gets, which is the signal a retrying caller reads.
    Ok((
        StatusCode::CREATED,
        Json(IssuedKeyResponse {
            key_id: minted.key_id,
            secret,
            not_after: request.not_after,
        }),
    ))
}

/// One page of an account's credentials — metadata only.
///
/// Never the secret, never the digest, and never the principal: the principal
/// is the digest's leading 128 bits, so a listing carrying it would leak half
/// of what the verifier compares against.
async fn list_account_keys<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiQuery(page): ApiQuery<KeyQuery>,
) -> Result<Json<AccountKeysResponse>, ApiError> {
    let limit = credential_page_limit(page.limit)?;
    admin
        .check_account(
            &*state.store,
            account,
            "list_keys",
            format!("{account}/keys"),
            state.clock.as_ref(),
        )
        .await?;
    let as_of = state.clock.now();
    let tollgate_store::AccountKeyPage {
        keys,
        unreadable,
        next_after,
    } = state.store.account_keys(account, page.after, limit).await?;
    Ok(Json(AccountKeysResponse {
        as_of,
        keys: keys
            .into_iter()
            .map(|summary| AccountKeyResponse {
                key_id: summary.key_id,
                not_after: summary.not_after,
                revoked_at: summary.revoked_at,
                live: summary.is_live(as_of),
            })
            .collect(),
        next_after,
        unreadable: unreadable.key_ids,
        unnamed_unreadable: unreadable.unnamed,
    }))
}

/// Revoke one of an account's credentials.
///
/// **Bound to the account in the path.** A `key_id` belonging to someone else
/// is answered 404, not revoked: an application backend administering its own
/// customer must not be able to retire another customer's credential by
/// guessing or mistyping an id. The check is a read of the account's own
/// listing, so it cannot be satisfied by a credential the account does not own.
async fn revoke_account_key<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, key)): ApiPath<(AccountId, KeyId)>,
) -> Result<Json<RevokeKeyResponse>, ApiError> {
    admin
        .check_account(
            &*state.store,
            account,
            "revoke_key",
            format!("{account}/keys/{key}"),
            state.clock.as_ref(),
        )
        .await?;
    let owned = match state
        .store
        .account_keys(account, key.0.checked_sub(1).map(KeyId), one())
        .await
    {
        // A credential whose row cannot be read is still the account's, and
        // retiring it is how an operator removes it.
        Ok(page) => {
            page.keys.iter().any(|summary| summary.key_id == key)
                || page.unreadable.key_ids.contains(&key)
        }
        // Keep revocation credential-scoped, including a missing owner.
        Err(tollgate_store::KeyError::UnknownAccount) => false,
        Err(error) => return Err(error.into()),
    };
    if !owned {
        return Err(ApiError::not_found(
            "unknown-credential",
            "no such credential for this account",
        ));
    }
    let now = state.clock.now();
    let outcome = admin
        .run(
            "revoke_key",
            format!("{account}/keys/{key}"),
            state.clock.as_ref(),
            async {
                // A provisioner's revocation checks the key's account and its
                // scope in the store's own transaction (#187).
                match admin.scope() {
                    Some(scope) => {
                        state
                            .store
                            .revoke_provisioned_key(account, key, now, &scope)
                            .await
                    }
                    None => state.store.revoke_key_audited(key, now).await,
                }
            },
        )
        .await?;
    Ok(Json(RevokeKeyResponse {
        key_id: key,
        retired: matches!(outcome, tollgate_store::Revocation::Retired),
    }))
}

/// Publish the policy for one of an account's credentials (GL-143).
///
/// The operator names the credential by the handles it already holds; the
/// store resolves its principal, which never appears in a request, response
/// or audit. The snapshot is bound to the key in the path: an unstated
/// `key_id` is filled in. One naming a different credential is left as
/// stated, and the store refuses it rather than this handler rewriting it.
async fn publish_key_snapshot<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, key)): ApiPath<(AccountId, KeyId)>,
    ApiJson(request): ApiJson<PublishSnapshotRequest>,
) -> Result<StatusCode, ApiError> {
    let clock = state.clock.as_ref();
    let target = format!("{account}/keys/{key}/snapshot");
    // Approval belongs to the authenticated identity's security generation.
    // Refuse before even reading account provenance or reaching publication.
    if let AdminIdentity::Provisioner(_, _, limits) = &admin
        && !limits.allows_snapshot(&request.snapshot)
    {
        return Err(admin.refuse(
            "publish_key_snapshot",
            target,
            clock,
            "scope-forbidden",
            "snapshot does not match an approved policy template",
        ));
    }
    admin
        .check_account(
            &*state.store,
            account,
            "publish_key_snapshot",
            &target,
            clock,
        )
        .await?;
    let mut snapshot = request.snapshot;
    if snapshot.key_id.is_none() {
        Arc::make_mut(&mut snapshot).key_id = Some(key);
    }
    let snapshot = PublishableSnapshot::try_new(snapshot)?;
    admin
        .run(
            "publish_key_snapshot",
            target,
            state.clock.as_ref(),
            async {
                // A provisioner's publication allocates its generation, so it
                // cannot exhaust them with a jump, and reads the snapshot's
                // author in the same step, so a policy or withdrawal an
                // operator made holds against it (#186).
                if let Some(scope) = admin.scope() {
                    state
                        .store
                        .publish_provisioned_key_snapshot(account, key, snapshot, &scope)
                        .await
                } else {
                    state
                        .store
                        .publish_key_snapshot(account, key, snapshot)
                        .await
                }
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Withdraw the policy bound to one of an account's credentials (GL-143).
///
/// Revocation does not withdraw it, so this is part of revoking a key; it is
/// allowed for a revoked credential for exactly that reason.
async fn remove_key_snapshot<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath((account, key)): ApiPath<(AccountId, KeyId)>,
) -> Result<StatusCode, ApiError> {
    let target = format!("{account}/keys/{key}/snapshot");
    admin
        .check_account(
            &*state.store,
            account,
            "remove_key_snapshot",
            &target,
            state.clock.as_ref(),
        )
        .await?;
    admin
        .run("remove_key_snapshot", target, state.clock.as_ref(), async {
            // A provisioner cannot withdraw a policy an operator published,
            // which would let it publish its own over it next (#186).
            if let Some(scope) = admin.scope() {
                state
                    .store
                    .remove_provisioned_key_snapshot(account, key, &scope)
                    .await
            } else {
                state.store.remove_key_snapshot(account, key).await
            }
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Both credential feeds validate input before any backend read.
fn credential_page_limit(limit: Option<usize>) -> Result<std::num::NonZeroUsize, ApiError> {
    std::num::NonZeroUsize::new(limit.unwrap_or(DEFAULT_KEY_PAGE_LIMIT.get()))
        .filter(|limit| limit.get() <= tollgate_store::MAX_KEY_PAGE_LIMIT)
        .ok_or_else(|| ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid-limit",
            title: format!(
                "credential page limit must be between 1 and {}",
                tollgate_store::MAX_KEY_PAGE_LIMIT
            ),
            generation: None,
            balance_exhaustion: None,
            balance_shortfall: None,
        })
}

fn one() -> std::num::NonZeroUsize {
    std::num::NonZeroUsize::new(1).expect("one is nonzero")
}

async fn set_capacity_class<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(request): ApiJson<SetCapacityClassRequest>,
) -> Result<Json<SetStatusResponse>, ApiError> {
    let clock = state.clock.as_ref();
    // `Assured` is unconditional capacity: an operator's grant unless the
    // operator lists it for this provisioner identity (#39, #186).
    if let AdminIdentity::Provisioner(_, _, limits) = &admin
        && !limits.allows_capacity_class(request.capacity_class)
    {
        return Err(admin.refuse(
            "set_capacity_class",
            account,
            clock,
            "scope-forbidden",
            "capacity class not granted to this provisioner",
        ));
    }
    admin
        .check_account(&*state.store, account, "set_capacity_class", account, clock)
        .await?;
    // 200 with the blast radius, for the reason `set_status` returns one: the
    // ledger half is one row and the snapshot half is however many credentials
    // the account has (GL-99).
    let change = match admin.scope() {
        None => {
            admin
                .run(
                    "set_capacity_class",
                    account,
                    clock,
                    state
                        .store
                        .set_capacity_class(account, request.capacity_class),
                )
                .await?
        }
        // Through the store operation that reads the account's creator and
        // the class author inside the same transaction as the write, so a
        // class an operator set holds against this identity's plan sync
        // (#186, #187).
        Some(scope) => {
            admin
                .run(
                    "set_capacity_class",
                    account,
                    clock,
                    state.store.set_provisioned_capacity_class(
                        account,
                        request.capacity_class,
                        &scope,
                    ),
                )
                .await?
        }
    };
    Ok(Json(SetStatusResponse {
        republished: change.republished,
        unreadable: change.unreadable,
    }))
}

/// An operator can set any valid limits. A provisioner is bounded by its
/// template grant and the store's ownership and operator-hold checks.
async fn set_account_limits<S: Backend>(
    admin: AdminIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(account): ApiPath<AccountId>,
    ApiJson(limits): ApiJson<AccountLimits>,
) -> Result<Json<SetStatusResponse>, ApiError> {
    let clock = state.clock.as_ref();
    if let AdminIdentity::Provisioner(_, _, grant) = &admin
        && !grant.allows_account_limits(limits)
    {
        return Err(admin.refuse(
            "set_account_limits",
            account,
            clock,
            "scope-forbidden",
            "account limits do not match an approved policy template",
        ));
    }
    admin
        .check_account(&*state.store, account, "set_account_limits", account, clock)
        .await?;
    let change = admin
        .run("set_account_limits", account, clock, async {
            match admin.scope() {
                Some(scope) => {
                    state
                        .store
                        .set_provisioned_account_limits(account, limits, &scope)
                        .await
                }
                None => state.store.set_account_limits(account, limits).await,
            }
        })
        .await?;
    Ok(Json(SetStatusResponse {
        republished: change.republished,
        unreadable: change.unreadable,
    }))
}

async fn publish_snapshot<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(principal): ApiPath<Principal>,
    ApiJson(request): ApiJson<PublishSnapshotRequest>,
) -> Result<StatusCode, ApiError> {
    let snapshot = PublishableSnapshot::try_new(request.snapshot)?;
    operator
        .run(
            "publish_snapshot",
            principal,
            state.clock.as_ref(),
            state.store.publish_snapshot(principal, snapshot),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn remove_snapshot<S: Backend>(
    operator: OperatorIdentity,
    State(state): State<ServerState<S>>,
    ApiPath(principal): ApiPath<Principal>,
) -> Result<StatusCode, ApiError> {
    operator
        .run(
            "remove_snapshot",
            principal,
            state.clock.as_ref(),
            state.store.remove_snapshot(principal),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

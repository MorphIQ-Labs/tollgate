//! Axum's transport boundary for Tollgate admission.
//!
//! An application owns one [`tollgate_client::InstanceRuntime`] and shares its
//! handle with [`Tollgate`]. Authentication, permission checks and accounting
//! backpressure precede body decoding. Preparing input never charges it.
//! The account's budget estimate is available to metered routes and, without
//! admitting anything, through [`Tollgate::get_budget`].
//! The runtime owner remains responsible for readiness and graceful shutdown.

#![deny(missing_docs)]

mod auth;
mod budget;
mod input;
mod response;
mod route;

use std::sync::Arc;

use axum::http::request::Parts;
use tollgate_admission::{CapacityGate, RequestContext};
use tollgate_client::{Clock, RuntimeHandle, UsagePermit};
use tollgate_core::{DenyReason, FailureCode, PermissionBits, RequestId};

pub use auth::{BearerAuth, RequestAuthenticator, TollgateConnection};
pub use input::{InputLimits, InputLimitsError, Prepared};
pub use response::{BufferedResponse, ChargeMetadata, ResponseError, render_rejection};
pub use route::{InputError, Validated};

use budget::Estimate;

/// A transport or execution failure. Error renderers receive charge metadata
/// when execution has started; an execution failure does not refund its charge
/// unless the application's [`Tollgate::with_failure_codes`] rule names it.
#[derive(Debug)]
pub enum Rejection {
    /// A domain refusal, already classified by the admission engine.
    Denied(DenyReason),
    /// The bearer authenticator requires the installed connection context.
    MissingConnection,
    /// Axum refused the bounded JSON input.
    Json(axum::extract::rejection::JsonRejection),
    /// A configured or outer body byte limit was exceeded.
    BodyTooLarge,
    /// The configured body-read deadline elapsed.
    BodyTimeout,
    /// Application input validation failed before admission.
    InvalidInput(InputError),
    /// A bodyless route received a body that could contain work.
    UnexpectedBody,
    /// Accounting identity could not be generated before commit.
    RequestIdUnavailable,
    /// The core refused the transition into execution.
    Commit(tollgate_core::CommitError),
    /// Business execution could not construct its buffered response.
    Response(ResponseError),
}

/// Generates accounting IDs unique across service instances and restarts.
///
/// Implementations run before commit and must be local and nonblocking. Do not
/// use a process-local counter in production: IDs deduplicate usage globally.
pub trait RequestIdSource: Send + Sync + 'static {
    /// Obtain the next ID, refusing safely if the source is unavailable.
    fn next_id(&self) -> Result<RequestId, RequestIdUnavailable>;
}

/// A request-ID source could not safely produce an ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestIdUnavailable;

impl<F> RequestIdSource for F
where
    F: Fn() -> Result<RequestId, RequestIdUnavailable> + Send + Sync + 'static,
{
    fn next_id(&self) -> Result<RequestId, RequestIdUnavailable> {
        self()
    }
}

/// Shared application configuration. Construction starts no tasks.
///
/// All operational choices are explicit. The runtime and capacity gate have
/// already validated their configurations in their owning libraries.
pub struct AdapterConfig<A, C: ?Sized, I, G> {
    /// Existing runtime's request-side handle, independent of store topology.
    pub runtime: RuntimeHandle,
    /// Local principal verification; never trust identity from a raw header.
    pub authenticator: A,
    /// Clock shared with the application/runtime for policy instants.
    pub clock: Arc<C>,
    /// Cross-instance accounting IDs, obtained before commit.
    pub request_ids: I,
    /// Startup-selected capacity gate, including zero-sized NoGate.
    pub capacity: G,
}

/// An application's rule for which completed executions failed on its side.
///
/// It sees the outcome the `execute` callback returned and answers the code to
/// record, or `None` to leave the charge standing.
pub type FailureCodes =
    dyn Fn(Result<&BufferedResponse, &ResponseError>) -> Option<FailureCode> + Send + Sync;

/// Cloneable Axum adapter sharing one configuration and runtime handle.
pub struct Tollgate<A, C: ?Sized, I, G> {
    pub(crate) config: Arc<AdapterConfig<A, C, I, G>>,
    pub(crate) failure_codes: Option<Arc<FailureCodes>>,
}

impl<A, C: ?Sized, I, G> Clone for Tollgate<A, C, I, G> {
    fn clone(&self) -> Self {
        Self {
            config: Arc::clone(&self.config),
            failure_codes: self.failure_codes.clone(),
        }
    }
}

impl<A, C, I, G> Tollgate<A, C, I, G>
where
    A: RequestAuthenticator,
    C: Clock + ?Sized,
    I: RequestIdSource,
    G: CapacityGate,
{
    /// Share validated runtime/gate configuration without starting workers.
    #[must_use]
    pub fn new(config: AdapterConfig<A, C, I, G>) -> Self {
        Self {
            config: Arc::new(config),
            failure_codes: None,
        }
    }

    /// Credit the charges `classify` names as failed (INVARIANTS.md 48), on
    /// routes built from the returned adapter.
    ///
    /// `classify` runs after the `execute` callback returns, while the charge
    /// guard is still held. It never runs for a panic, or for a request dropped
    /// before the callback finished, such as a client disconnecting, so those
    /// stay charged. Name only failures the application is responsible for: a
    /// code for a response a caller can provoke makes that work free to them.
    #[must_use]
    pub fn with_failure_codes<F>(mut self, classify: F) -> Self
    where
        F: Fn(Result<&BufferedResponse, &ResponseError>) -> Option<FailureCode>
            + Send
            + Sync
            + 'static,
    {
        self.failure_codes = Some(Arc::new(classify));
        self
    }

    /// Borrow the existing runtime for readiness, metrics and shutdown control.
    #[must_use]
    pub fn runtime(&self) -> &RuntimeHandle {
        &self.config.runtime
    }

    /// A refusal carries the route's estimate: the default before the request
    /// is authorized, the account's afterwards.
    pub(crate) fn stage<E: Estimate>(
        &self,
        parts: &Parts,
        required: PermissionBits,
    ) -> Result<(RequestContext, UsagePermit), (Rejection, E::Value)> {
        let now = self.config.clock.now();
        let principal =
            self.config
                .authenticator
                .authenticate(parts, now)
                .map_err(|rejection| {
                    if let Rejection::Denied(reason) = &rejection {
                        self.config.runtime.counters().record_deny(reason);
                    }
                    (rejection, E::Value::default())
                })?;
        let context = self
            .config
            .runtime
            .begin(principal, required, now)
            .map_err(|reason| (Rejection::Denied(reason), E::Value::default()))?;
        context
            .reserve_usage_slot(|| self.config.runtime.recorder().try_reserve())
            .map_err(|(reason, refused)| {
                let budget = E::read(|| refused.observed_budget());
                (Rejection::Denied(reason), budget)
            })
    }
}

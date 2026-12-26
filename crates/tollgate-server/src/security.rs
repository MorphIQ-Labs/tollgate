//! Control-plane identities, route authorization, and operator-approved provisioner policies.

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use axum::extract::{FromRequestParts, MatchedPath, OriginalUri, Request, State};
use axum::http::{header, request::Parts};
use axum::middleware::Next;
use axum::response::Response;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tollgate_auth::CredentialVerifier;
use tollgate_core::{
    AccountId, AccountLimits, AccountSnapshot, AccountStatus, CapacityClass, CostTable, CostUnits,
    EnforcementMode, Generation, PermissionBits, PolicyRevision, Principal, PublishableSnapshot,
    ResolvedLimits,
};
use tollgate_store::Clock;

use crate::error::ApiError;
use crate::transport::{PeerIdentity, TlsConfig};

/// Roles are disjoint. An operator credential cannot fund an instance, and a
/// provisioner reaches only the self-service subset of the admin API (#39).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Read the ledger of a verified principal. No mutation or key listing.
    Reader,
    /// A service instance: lease lifecycle, snapshot and principal reads,
    /// the active-credential projection (`GET /v1/keys`) and usage ingestion.
    Instance,
    /// An operator: every route under `/v1/admin`, including account
    /// funding, status, budgets, credentials and snapshot publication.
    Operator,
    /// A self-service account service (#39): creates unfunded, suspended,
    /// best-effort accounts, activates them, sets budgets within its
    /// ceiling, sets the capacity classes its identity lists, and manages
    /// their credentials and sets their account limits from approved templates
    /// (#205). Account access is governed by the provisioner ownership rule. It
    /// can never fund, suspend, close, grant an unlisted class (`Assured` by
    /// default, #186), or publish principal snapshots.
    Provisioner,
}

impl Role {
    /// The configuration spelling, which is also the audit spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Reader => "reader",
            Role::Instance => "instance",
            Role::Operator => "operator",
            Role::Provisioner => "provisioner",
        }
    }
}

/// The exact policy an operator permits a provisioner to publish.
///
/// Runtime binding, validity and store-owned fields are not template inputs.
/// Strict enforcement is mandatory even when a template otherwise matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProvisionerPolicyTemplate {
    /// Complete pricing schedule, including per-operation permissions.
    pub cost_table: Arc<CostTable>,
    /// Every shape, rate, compatibility and concurrency limit.
    pub limits: ResolvedLimits,
    /// Routes/work the credential may access.
    pub permissions: PermissionBits,
    /// Policy attribution must name the approved policy too.
    #[serde(default)]
    pub policy_revision: PolicyRevision,
}

impl ProvisionerPolicyTemplate {
    pub(crate) fn validate(&self) -> Result<(), SecurityError> {
        let snapshot = AccountSnapshot::builder(
            AccountId(0),
            Generation(0),
            AccountStatus::Active,
            Timestamp::UNIX_EPOCH,
            self.permissions,
            self.limits,
            Arc::clone(&self.cost_table),
        )
        .build();
        PublishableSnapshot::try_new(Arc::new(snapshot))
            .map(|_| ())
            .map_err(|_| SecurityError("invalid provisioner policy template"))
    }

    fn matches(&self, snapshot: &AccountSnapshot) -> bool {
        snapshot.enforcement_mode == EnforcementMode::Strict
            && snapshot.cost_table == self.cost_table
            && snapshot.limits == self.limits
            && snapshot.permissions == self.permissions
            && snapshot.policy_revision == self.policy_revision
    }
}

/// What a provisioner identity may grant beyond its fixed route scope.
///
/// A budget ceiling and a nonempty approved policy set are mandatory. An
/// identity without either cannot be constructed (#39, #43). Its capacity
/// classes default to `BestEffort` alone, so an identity that states none
/// grants nothing it could not before #186.
#[derive(Debug, Clone, Eq)]
pub struct ProvisionerLimits {
    max_budget_allowance: CostUnits,
    policy_templates: Arc<[ProvisionerPolicyTemplate]>,
    capacity_classes: Vec<CapacityClass>,
    owns_unattributed: bool,
}

// Credential schemes naming one identity must agree on its authority. List
// ordering and duplicate approvals do not change that authority.
impl PartialEq for ProvisionerLimits {
    fn eq(&self, other: &Self) -> bool {
        self.max_budget_allowance == other.max_budget_allowance
            && self.owns_unattributed == other.owns_unattributed
            && self
                .capacity_classes
                .iter()
                .all(|class| other.capacity_classes.contains(class))
            && other
                .capacity_classes
                .iter()
                .all(|class| self.capacity_classes.contains(class))
            && self
                .policy_templates
                .iter()
                .all(|policy| other.policy_templates.contains(policy))
            && other
                .policy_templates
                .iter()
                .all(|policy| self.policy_templates.contains(policy))
    }
}

impl ProvisionerLimits {
    /// Bound the periodic allowance and approve complete snapshot policies.
    ///
    /// # Errors
    /// Refuses an empty policy set or a policy that cannot pass snapshot
    /// validation. Zero-cost policy is permitted only by explicitly approving it.
    pub fn new(
        max_budget_allowance: CostUnits,
        policy_templates: Vec<ProvisionerPolicyTemplate>,
    ) -> Result<Self, SecurityError> {
        if policy_templates.is_empty() {
            return Err(SecurityError(
                "a provisioner identity requires approved policy templates",
            ));
        }
        for template in &policy_templates {
            template.validate()?;
        }
        Ok(Self {
            max_budget_allowance,
            policy_templates: policy_templates.into(),
            capacity_classes: vec![CapacityClass::BestEffort],
            owns_unattributed: false,
        })
    }

    /// Let this identity administer provisioned accounts whose creator was
    /// never recorded: those created before #187. The security manifest
    /// gives this to at most one identity, so no account has two
    /// provisioner owners.
    #[must_use]
    pub fn owning_unattributed_accounts(mut self) -> Self {
        self.owns_unattributed = true;
        self
    }

    /// Whether this identity administers provisioned accounts with no
    /// recorded creator.
    pub fn owns_unattributed_accounts(&self) -> bool {
        self.owns_unattributed
    }

    /// Replace the capacity classes this identity may set on its accounts
    /// (#186). Duplicates do not change the grant.
    ///
    /// # Errors
    /// Refuses a set without `BestEffort`: it is the class the store gives
    /// every provisioned account, and an identity that could not restore it
    /// could promote an account it could never demote.
    pub fn with_capacity_classes(
        mut self,
        classes: impl IntoIterator<Item = CapacityClass>,
    ) -> Result<Self, SecurityError> {
        let mut allowed = Vec::new();
        for class in classes {
            if !allowed.contains(&class) {
                allowed.push(class);
            }
        }
        if !allowed.contains(&CapacityClass::BestEffort) {
            return Err(SecurityError(
                "a provisioner's capacity classes must include BestEffort",
            ));
        }
        self.capacity_classes = allowed;
        Ok(self)
    }

    /// The largest periodic allowance this identity may set, inclusive.
    pub fn max_budget_allowance(&self) -> CostUnits {
        self.max_budget_allowance
    }

    /// Whether this identity may set `class` on an account it may administer:
    /// one it created, or an unattributed one it owns (#187).
    pub fn allows_capacity_class(&self, class: CapacityClass) -> bool {
        self.capacity_classes.contains(&class)
    }

    /// Whether one approved template grants exactly these account-wide limits.
    /// Principal limits, pricing, permissions and policy revision are governed
    /// separately by snapshot publication.
    pub fn allows_account_limits(&self, limits: AccountLimits) -> bool {
        self.policy_templates
            .iter()
            .any(|template| template.limits.account_limits() == limits)
    }

    /// Whether one complete approved template matches this strict snapshot.
    /// Fields from different templates cannot be mixed into a new policy.
    pub fn allows_snapshot(&self, snapshot: &AccountSnapshot) -> bool {
        self.policy_templates
            .iter()
            .any(|template| template.matches(snapshot))
    }
}

/// A role with whatever it carries. Limits exist exactly for a provisioner,
/// so an operator with a ceiling or a provisioner without one is
/// unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Grant {
    Reader,
    Instance,
    Operator,
    /// The validated creator name its accounts record (#187), alongside the
    /// limits. Holding it here, built once when the identity is, is what lets
    /// a request use it without re-validating a name it cannot refuse.
    Provisioner(tollgate_store::ProvisionerIdentity, ProvisionerLimits),
}

/// Validate an identity name by the one rule every role's name follows, the
/// rule a provisioned account's recorded creator follows too (#187). Owning it
/// in [`tollgate_store::ProvisionerIdentity`] is what makes a provisioner's
/// name a recordable creator by construction rather than by a test keeping
/// two copies of the rule in step.
fn identity_name(name: String) -> Result<tollgate_store::ProvisionerIdentity, SecurityError> {
    tollgate_store::ProvisionerIdentity::new(name)
        .map_err(|_| SecurityError("identity must be 1..=128 ASCII identifier characters"))
}

/// A stable, non-secret audit identity chosen by the deployment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlIdentity {
    name: String,
    grant: Grant,
}

impl ControlIdentity {
    /// A reader, instance or operator identity named `name`. A provisioner needs its
    /// limits, so it is built with [`ControlIdentity::provisioner`].
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] for [`Role::Provisioner`], or unless
    /// `name` is 1 to 128 ASCII characters, each alphanumeric or one of
    /// `@ . _ : / -`.
    pub fn new(name: impl Into<String>, role: Role) -> Result<Self, SecurityError> {
        let grant = match role {
            Role::Reader => Grant::Reader,
            Role::Instance => Grant::Instance,
            Role::Operator => Grant::Operator,
            Role::Provisioner => {
                return Err(SecurityError(
                    "a provisioner identity requires budget and approved policy limits",
                ));
            }
        };
        Self::with_grant(name.into(), grant)
    }

    /// A provisioner identity named `name`, bounded by `limits` (#39).
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] for a `name` [`ControlIdentity::new`]
    /// would refuse, or one its accounts could not record as their creator
    /// (#187).
    pub fn provisioner(
        name: impl Into<String>,
        limits: ProvisionerLimits,
    ) -> Result<Self, SecurityError> {
        let creator = identity_name(name.into())?;
        Ok(Self {
            name: creator.as_str().to_owned(),
            grant: Grant::Provisioner(creator, limits),
        })
    }

    fn with_grant(name: String, grant: Grant) -> Result<Self, SecurityError> {
        let name = identity_name(name)?.as_str().to_owned();
        Ok(Self { name, grant })
    }

    /// The audit name, recorded as the actor on authentication and
    /// administrative audit events.
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The one role this identity holds.
    pub fn role(&self) -> Role {
        match &self.grant {
            Grant::Reader => Role::Reader,
            Grant::Instance => Role::Instance,
            Grant::Operator => Role::Operator,
            Grant::Provisioner(..) => Role::Provisioner,
        }
    }
    /// The name a provisioner's accounts record as their creator (#187);
    /// `None` for every other role.
    pub fn provisioner_identity(&self) -> Option<&tollgate_store::ProvisionerIdentity> {
        match &self.grant {
            Grant::Provisioner(creator, _) => Some(creator),
            Grant::Reader | Grant::Instance | Grant::Operator => None,
        }
    }
    /// The provisioner's limits; `None` for every other role.
    pub fn provisioner_limits(&self) -> Option<ProvisionerLimits> {
        match &self.grant {
            Grant::Provisioner(_, limits) => Some(limits.clone()),
            Grant::Reader | Grant::Instance | Grant::Operator => None,
        }
    }
}

/// A refused security configuration, credential file, TLS material or key
/// set.
///
/// The message is a static description of which check failed. It never
/// contains credential, key or token material, so it is safe to log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecurityError(pub &'static str);

impl std::fmt::Display for SecurityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for SecurityError {}

struct BearerScheme {
    verifier: Arc<dyn CredentialVerifier + Send + Sync>,
    identities: HashMap<Principal, ControlIdentity>,
}

/// An immutable, validated mapping. Publish verification and authorization together;
/// rotating one without the other would temporarily assign old credentials new roles.
#[derive(Default)]
pub struct SecurityPolicy {
    bearers: Vec<BearerScheme>,
    certificates: HashMap<[u8; 32], ControlIdentity>,
    /// Identities the manifest configures that no credential yet verifies as:
    /// Google subjects waiting for signing keys. They authenticate nothing, but
    /// they are held to the same name and ownership rules as every mapped
    /// identity, and count when deciding whether anyone owns unattributed
    /// accounts, because they will be mapped without another manifest change
    /// (#187).
    pending: Vec<ControlIdentity>,
}

/// One scheme's principal-to-identity map; a principal named twice is refused.
fn map_principals(
    identities: impl IntoIterator<Item = (Principal, ControlIdentity)>,
) -> Result<HashMap<Principal, ControlIdentity>, SecurityError> {
    let mut mapped = HashMap::new();
    for (principal, identity) in identities {
        if mapped.insert(principal, identity).is_some() {
            return Err(SecurityError("duplicate bearer principal"));
        }
    }
    Ok(mapped)
}

impl SecurityPolicy {
    /// A policy with no credentials. It denies every protected operation.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a bearer scheme: `verifier` authenticates the presented token,
    /// and `identities` maps each principal it verifies as to an identity.
    ///
    /// A request's bearer token is offered to every scheme. It is refused
    /// with `401` if no scheme verifies it, if a verifying scheme's evidence
    /// is no longer reusable at the server's current time, or if two schemes
    /// resolve it to different identities. A verified principal with no
    /// mapping in its scheme is refused with `403` (INVARIANTS.md 32).
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] if `identities` names a principal twice.
    pub fn with_bearer(
        mut self,
        verifier: Arc<dyn CredentialVerifier + Send + Sync>,
        identities: impl IntoIterator<Item = (Principal, ControlIdentity)>,
    ) -> Result<Self, SecurityError> {
        let mapped = map_principals(identities)?;
        self.bearers.push(BearerScheme {
            verifier,
            identities: mapped,
        });
        Ok(self)
    }

    /// The SHA-256 fingerprint of the leaf DER certificate, verified by TLS.
    pub fn with_certificate(
        mut self,
        fingerprint: [u8; 32],
        identity: ControlIdentity,
    ) -> Result<Self, SecurityError> {
        if self.certificates.insert(fingerprint, identity).is_some() {
            return Err(SecurityError("duplicate client certificate"));
        }
        Ok(self)
    }

    /// Identities the manifest configures but no credential verifies as yet,
    /// held to the mapping rule [`with_bearer`](Self::with_bearer) applies,
    /// so a manifest it would refuse once keys arrive is refused now.
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] if `identities` names a principal twice.
    pub(crate) fn with_pending(
        mut self,
        identities: impl IntoIterator<Item = (Principal, ControlIdentity)>,
    ) -> Result<Self, SecurityError> {
        self.pending
            .extend(map_principals(identities)?.into_values());
        Ok(self)
    }

    /// Every identity the policy configures, mapped or pending, in an order
    /// that callers must not let reach an output.
    #[allow(
        clippy::disallowed_methods,
        reason = "callers keep only sorted maps or order-free answers, so hash order never reaches an output"
    )]
    fn identities(&self) -> impl Iterator<Item = &ControlIdentity> {
        self.bearers
            .iter()
            .flat_map(|scheme| scheme.identities.values())
            .chain(self.certificates.values())
            .chain(&self.pending)
    }

    /// How many bearer schemes the policy consults.
    #[cfg(test)]
    pub(crate) fn scheme_count(&self) -> usize {
        self.bearers.len()
    }

    /// Whether `credential` authenticates as some identity at `now`.
    #[cfg(test)]
    pub(crate) fn admits(&self, credential: &[u8], now: Timestamp) -> bool {
        self.bearer(credential, now).is_ok()
    }

    fn bearer(&self, credential: &[u8], now: Timestamp) -> Result<ControlIdentity, ApiError> {
        let mut identity = None;
        for scheme in &self.bearers {
            if let Some(proof) = scheme.verifier.verify(credential) {
                if !proof.is_reusable_at(now) {
                    return Err(ApiError::unauthorized());
                }
                let found = scheme
                    .identities
                    .get(&proof.principal)
                    .ok_or_else(ApiError::forbidden)?;
                if identity.as_ref().is_some_and(|previous| previous != found) {
                    return Err(ApiError::unauthorized());
                }
                identity = Some(found.clone());
            }
        }
        identity.ok_or_else(ApiError::unauthorized)
    }
}

pub(crate) struct SecurityBundle {
    pub policy: SecurityPolicy,
    pub tls: Option<TlsConfig>,
}

/// Shared by the listener and router. A request pins one complete generation.
pub struct ServerSecurity {
    pub(crate) current: ArcSwap<SecurityBundle>,
    encrypted: bool,
}

impl ServerSecurity {
    /// Publishes the first generation and fixes the transport mode: TLS if
    /// `tls` is present, plaintext otherwise. [`replace`](Self::replace)
    /// cannot change that mode later.
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] if `policy` maps client certificates but
    /// `tls` is absent or has no client CA, or if more than one provisioner
    /// identity owns unattributed accounts (#187).
    pub fn new(policy: SecurityPolicy, tls: Option<TlsConfig>) -> Result<Arc<Self>, SecurityError> {
        validate(&policy, tls.as_ref())?;
        if leaves_unattributed_unowned(&policy) {
            warn_unattributed_unowned();
        }
        Ok(Arc::new(Self {
            encrypted: tls.is_some(),
            current: ArcSwap::from_pointee(SecurityBundle { policy, tls }),
        }))
    }

    /// Existing connections consult the new role map on their next request.
    /// Changing transport mode requires restarting the listener; TLS cannot be
    /// removed by a credential reload on an exposed listener.
    pub fn replace(
        &self,
        policy: SecurityPolicy,
        tls: Option<TlsConfig>,
    ) -> Result<(), SecurityError> {
        validate(&policy, tls.as_ref())?;
        if self.encrypted != tls.is_some() {
            return Err(SecurityError(
                "changing TLS mode requires a listener restart",
            ));
        }
        // Warn on the transition only: a Google key refresh reinstalls an
        // otherwise unchanged policy every few minutes.
        let newly_unowned = leaves_unattributed_unowned(&policy)
            && !leaves_unattributed_unowned(&self.current.load().policy);
        self.current.store(Arc::new(SecurityBundle { policy, tls }));
        if newly_unowned {
            warn_unattributed_unowned();
        }
        Ok(())
    }

    /// Whether this server was constructed with TLS. Fixed for its lifetime;
    /// [`serve`](crate::serve) refuses a non-loopback listener when it is
    /// `false`.
    pub fn encrypted(&self) -> bool {
        self.encrypted
    }
}

fn validate(policy: &SecurityPolicy, tls: Option<&TlsConfig>) -> Result<(), SecurityError> {
    if !policy.certificates.is_empty() && tls.is_none_or(|tls| !tls.verifies_clients()) {
        return Err(SecurityError(
            "certificate identities require TLS with a client CA",
        ));
    }
    validate_identities(policy)
}

/// The rules every identity a policy configures is held to, mapped or pending
/// (#187). The manifest loader applies them to the policy it stages and
/// installation to the policy it installs, so a policy an embedder builds in
/// code is held to them too.
///
/// An identity's name is what a provisioned account records as its creator,
/// so a provisioner name names exactly one authority: every entry carrying
/// it, under any scheme, must agree on its limits, and no other role may
/// share it. The request-time check that two schemes agree covers only a
/// token both of them verify. And one identity owns unattributed accounts, so
/// no account has two provisioner owners.
pub(crate) fn validate_identities(policy: &SecurityPolicy) -> Result<(), SecurityError> {
    let mut provisioners = std::collections::BTreeMap::<&str, &ControlIdentity>::new();
    for identity in policy
        .identities()
        .filter(|identity| identity.role() == Role::Provisioner)
    {
        if provisioners
            .insert(identity.name(), identity)
            .is_some_and(|earlier| earlier != identity)
        {
            return Err(SecurityError(
                "entries naming one provisioner identity must grant it the same limits",
            ));
        }
    }
    if policy.identities().any(|identity| {
        identity.role() != Role::Provisioner && provisioners.contains_key(identity.name())
    }) {
        return Err(SecurityError(
            "a provisioner identity's name cannot also name another role",
        ));
    }
    let owners = provisioners
        .values()
        .filter(|identity| {
            identity
                .provisioner_limits()
                .is_some_and(|limits| limits.owns_unattributed_accounts())
        })
        .count();
    if owners > 1 {
        return Err(SecurityError(
            "at most one provisioner identity may own unattributed accounts",
        ));
    }
    Ok(())
}

/// Whether `policy` configures provisioner identities but makes none the owner
/// of unattributed accounts, the accounts provisioned before #187 recorded a
/// creator. No provisioner reaches those, which an upgrade with an unchanged
/// manifest would otherwise do silently. An owner whose credential is still
/// pending counts as an owner: it is configured, and keys arriving map it.
pub(crate) fn leaves_unattributed_unowned(policy: &SecurityPolicy) -> bool {
    let mut provisioners = policy
        .identities()
        .filter_map(ControlIdentity::provisioner_limits)
        .peekable();
    provisioners.peek().is_some() && provisioners.all(|limits| !limits.owns_unattributed_accounts())
}

fn warn_unattributed_unowned() {
    tracing::warn!(
        reason = "unattributed-accounts-unowned",
        "no provisioner identity owns unattributed accounts: provisioner-created \
         accounts from before per-identity ownership are reachable only by operators; \
         set owns_unattributed_accounts on the identity that created them"
    );
}

#[derive(Clone)]
pub(crate) struct Authorization {
    pub security: Arc<ServerSecurity>,
    pub clock: Arc<dyn Clock>,
    /// The roles this router admits. Each route sits under exactly one
    /// router, so each route admits exactly one fixed set.
    pub roles: &'static [Role],
}

/// Transport framing is bounded and singular. Never log a rejected header.
fn bearer(request: &Request) -> Result<Option<&[u8]>, ApiError> {
    let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
    let Some(header) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ApiError::unauthorized());
    }
    let header = header.as_bytes();
    // Google ID tokens and 256-bit static credentials fit comfortably. This is
    // the supported token envelope, enforced before signature work.
    if header.len() > 16 * 1024 {
        return Err(ApiError::unauthorized());
    }
    let Some(separator) = header.iter().position(|b| *b == b' ') else {
        return Err(ApiError::unauthorized());
    };
    let (scheme, token) = (&header[..separator], &header[separator + 1..]);
    if !scheme.eq_ignore_ascii_case(b"Bearer")
        || token.is_empty()
        || !token.iter().all(|b| b.is_ascii_graphic())
    {
        return Err(ApiError::unauthorized());
    }
    Ok(Some(token))
}

pub(crate) async fn authorize(
    State(auth): State<Authorization>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let bundle = auth.security.current.load_full();
    let now = auth.clock.now();
    let bearer = bearer(&request)?;
    let peer = request
        .extensions()
        .get::<axum::extract::ConnectInfo<PeerIdentity>>();
    let certificate = match peer.and_then(|peer| peer.0.certificates.as_deref()) {
        Some(chain) => {
            let tls = bundle.tls.as_ref().ok_or_else(ApiError::unauthorized)?;
            // TLS proved key possession. Recheck current trust and validity so
            // removing a CA or expiring a certificate affects keep-alive too.
            tls.verify(chain, now)
                .map_err(|_| ApiError::unauthorized())?;
            let fingerprint = crate::transport::fingerprint(&chain[0]);
            Some(
                bundle
                    .policy
                    .certificates
                    .get(&fingerprint)
                    .ok_or_else(ApiError::forbidden)?
                    .clone(),
            )
        }
        None => None,
    };
    let token = bearer
        .map(|token| bundle.policy.bearer(token, now))
        .transpose()?;
    let identity = match (token, certificate) {
        (Some(a), Some(b)) if a != b => return Err(ApiError::unauthorized()),
        (Some(identity), _) | (_, Some(identity)) => identity,
        (None, None) => return Err(ApiError::unauthorized()),
    };
    if !auth.roles.contains(&identity.role()) {
        // Audited, because a refused role is the signature of a credential
        // used outside its purpose: a provisioner reaching for a deposit is
        // what a compromised signup service looks like (#39). The route
        // template names the action and the path is the resource; the
        // credential itself is never logged.
        let action = request
            .extensions()
            .get::<MatchedPath>()
            .map_or("unmatched", MatchedPath::as_str);
        tracing::warn!(target: "tollgate::audit", actor = identity.name(),
            role = identity.role().as_str(), action = %format_args!("{} {action}", request.method()),
            resource = request.extensions().get::<OriginalUri>().map_or_else(|| request.uri().path(), |uri| uri.path()),
            at = %now, outcome = "refused",
            code = "scope-forbidden", "control-plane request refused for its role");
        return Err(ApiError::forbidden());
    }
    tracing::debug!(
        actor = identity.name(),
        role = identity.role().as_str(),
        "control-plane request authenticated"
    );
    match identity.grant.clone() {
        Grant::Reader => {
            request.extensions_mut().insert(ReaderIdentity(()));
        }
        Grant::Instance => {
            request
                .extensions_mut()
                .insert(InstanceIdentity(identity.clone()));
        }
        Grant::Operator => {
            request
                .extensions_mut()
                .insert(AdminIdentity::Operator(identity.clone()));
            request.extensions_mut().insert(OperatorIdentity(identity));
        }
        Grant::Provisioner(creator, limits) => {
            request
                .extensions_mut()
                .insert(AdminIdentity::Provisioner(identity, creator, limits));
        }
    }
    Ok(next.run(request).await)
}

// Requiring the proof in handler arguments also fails closed if someone wires
// a handler without its router layer. Constructors stay private to this module.
#[derive(Clone)]
pub(crate) struct ReaderIdentity(());
#[derive(Clone)]
pub(crate) struct InstanceIdentity(pub ControlIdentity);
#[derive(Clone)]
pub(crate) struct OperatorIdentity(pub ControlIdentity);
/// Evidence for a route operators and provisioners share. The router decided
/// only that this identity may ask; the handler decides what a provisioner
/// may send (#39).
#[derive(Clone)]
pub(crate) enum AdminIdentity {
    Operator(ControlIdentity),
    /// The identity, the creator name its accounts record (#187), and its
    /// limits.
    Provisioner(
        ControlIdentity,
        tollgate_store::ProvisionerIdentity,
        ProvisionerLimits,
    ),
}

macro_rules! identity_extractor {
    ($name:ident) => {
        impl<S: Send + Sync> FromRequestParts<S> for $name {
            type Rejection = ApiError;
            async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
                parts
                    .extensions
                    .get::<Self>()
                    .cloned()
                    .ok_or_else(ApiError::unauthorized)
            }
        }
    };
}
identity_extractor!(ReaderIdentity);
identity_extractor!(InstanceIdentity);
identity_extractor!(OperatorIdentity);
identity_extractor!(AdminIdentity);

#[cfg(test)]
mod framing_tests {
    use super::*;

    #[test]
    fn bearer_framing_checks_each_condition_before_scheme_verification() {
        let request = |value: &[u8]| {
            Request::builder()
                .header(
                    header::AUTHORIZATION,
                    axum::http::HeaderValue::from_bytes(value).unwrap(),
                )
                .body(axum::body::Body::empty())
                .unwrap()
        };
        for value in [
            b"Basic token".as_slice(),
            b"Bearer ",
            b"Bearer one\ttwo",
            b"Bearer  token",
            b"Bearer",
            b"Bearer \x80",
        ] {
            assert!(bearer(&request(value)).is_err());
        }
        for size in [1, 16 * 1024 - 7] {
            let token = vec![b'x'; size];
            let mut header = b"bEaReR ".to_vec();
            header.extend_from_slice(&token);
            let request = request(&header);
            assert_eq!(bearer(&request).unwrap(), Some(token.as_slice()));
        }
        for size in [16 * 1024 + 1, 32 * 1024] {
            let mut value = b"Bearer ".to_vec();
            value.resize(size, b'x');
            assert!(bearer(&request(&value)).is_err());
        }
        let mut duplicate = request(b"Bearer token");
        duplicate
            .headers_mut()
            .append(header::AUTHORIZATION, "Bearer token".parse().unwrap());
        assert!(bearer(&duplicate).is_err());
        assert_eq!(
            bearer(&Request::new(axum::body::Body::empty())).unwrap(),
            None
        );
    }

    #[test]
    fn overlapping_bearer_schemes_must_agree_on_the_verified_identity() {
        use tollgate_auth::{HmacRegistry, Verified};
        let verifier = Arc::new(HmacRegistry::new(b"fixture-scheme-agreement-secret"));
        let principal = verifier.install_credentials([b"shared-credential".as_slice()])[0];
        let now = Timestamp::from_second(100).unwrap();
        let instance = ControlIdentity::new("instance", Role::Instance).unwrap();
        let operator = ControlIdentity::new("operator", Role::Operator).unwrap();
        for (second, agrees) in [(instance.clone(), true), (operator, false)] {
            let policy = SecurityPolicy::new()
                .with_bearer(verifier.clone(), [(principal, instance.clone())])
                .unwrap()
                .with_bearer(verifier.clone(), [(principal, second)])
                .unwrap();
            assert_eq!(policy.bearer(b"shared-credential", now).is_ok(), agrees);
            if agrees {
                assert_eq!(policy.bearer(b"shared-credential", now).unwrap(), instance);
            }
        }
        struct Expired(Principal);
        impl CredentialVerifier for Expired {
            fn verify(&self, _: &[u8]) -> Option<Verified> {
                Some(Verified::until(
                    self.0,
                    Timestamp::from_second(100).unwrap(),
                ))
            }
        }
        let policy = SecurityPolicy::new()
            .with_bearer(Arc::new(Expired(principal)), [(principal, instance)])
            .unwrap();
        assert!(policy.bearer(b"shared-credential", now).is_err());
    }
}

impl OperatorIdentity {
    /// See [`audited`].
    pub(crate) async fn run<T, E: Into<ApiError>>(
        &self,
        action: &'static str,
        target: impl std::fmt::Display,
        clock: &dyn Clock,
        operation: impl Future<Output = Result<tollgate_store::AdminReceipt<T>, E>>,
    ) -> Result<T, ApiError> {
        audited(&self.0, action, target, clock, operation).await
    }
}

impl AdminIdentity {
    pub(crate) fn identity(&self) -> &ControlIdentity {
        match self {
            AdminIdentity::Operator(identity) | AdminIdentity::Provisioner(identity, ..) => {
                identity
            }
        }
    }

    /// See [`audited`].
    pub(crate) async fn run<T, E: Into<ApiError>>(
        &self,
        action: &'static str,
        target: impl std::fmt::Display,
        clock: &dyn Clock,
        operation: impl Future<Output = Result<tollgate_store::AdminReceipt<T>, E>>,
    ) -> Result<T, ApiError> {
        audited(self.identity(), action, target, clock, operation).await
    }

    /// Refuse a request outside this identity's scope before any store call,
    /// and audit the refusal: an attempt a role may not make is evidence,
    /// not noise (#39).
    pub(crate) fn refuse(
        &self,
        action: &'static str,
        target: impl std::fmt::Display,
        clock: &dyn Clock,
        code: &'static str,
        title: &'static str,
    ) -> ApiError {
        let identity = self.identity();
        tracing::warn!(target: "tollgate::audit", actor = identity.name(),
            role = identity.role().as_str(), action, resource = %target, at = %clock.now(),
            outcome = "refused", code, reason = title,
            "administrative operation refused for its scope");
        ApiError::refused_scope(code, title)
    }

    /// A provisioner's account check that ended without reaching the scope
    /// decision: the account does not exist, or the store could not read it.
    /// It is one `failed` audit event with no `started`, because no operation
    /// began, so probing account identifiers is as visible as being refused
    /// for them. An operator's reads are not audited, so its errors pass
    /// through unrecorded.
    pub(crate) fn unresolved(
        &self,
        action: &'static str,
        target: impl std::fmt::Display,
        clock: &dyn Clock,
        error: ApiError,
    ) -> ApiError {
        let identity = self.identity();
        if identity.role() == Role::Provisioner {
            tracing::warn!(target: "tollgate::audit", actor = identity.name(),
                role = identity.role().as_str(), action, resource = %target, at = %clock.now(),
                outcome = "failed", code = error.code, status = error.status.as_u16(),
                "administrative operation failed before it started");
        }
        error
    }

    /// Whether this identity may administer `view`'s account, and the refusal
    /// code and title if not. An operator reaches every account. A provisioner
    /// reaches an account a provisioner created (#39) and, of those, only one
    /// this identity created, or one with no recorded creator if the manifest
    /// makes this identity their owner (#187).
    pub(crate) fn reaches(
        &self,
        view: &tollgate_store::AccountView,
    ) -> Result<(), (&'static str, &'static str)> {
        let Some(scope) = self.scope() else {
            return Ok(());
        };
        if view.origin != tollgate_store::AdminAuthority::Provisioner {
            return Err((
                "account-not-provisioned",
                "account was not created by a provisioner",
            ));
        }
        // The rule the store applies inside each provisioner operation, so the
        // earlier, audited refusal here and the store's cannot disagree.
        if scope.reaches(view.created_by.as_ref()) {
            return Ok(());
        }
        Err((
            "account-not-owned",
            if view.created_by.is_some() {
                "account was created by another provisioner identity"
            } else {
                "account has no recorded creator and this identity does not own such accounts"
            },
        ))
    }

    /// What a provisioner may administer, as every provisioner store
    /// operation checks it (#187); `None` for an operator.
    pub(crate) fn scope(&self) -> Option<tollgate_store::ProvisionerScope> {
        match self {
            AdminIdentity::Operator(_) => None,
            AdminIdentity::Provisioner(_, creator, limits) => Some(
                tollgate_store::ProvisionerScope::new(
                    creator.clone(),
                    limits.owns_unattributed_accounts(),
                )
                .granting_capacity_classes(limits.capacity_classes.iter().copied()),
            ),
        }
    }

    /// A provisioner may act only on an account it may administer
    /// ([`reaches`](Self::reaches)); an operator passes unconditionally.
    ///
    /// A read separate from the operation it guards is sound here, where it
    /// would not be for status or capacity class: `origin` and `created_by`
    /// are written once at creation and never change, so no write can slip
    /// between this check and the operation. The mutable facts, who set the
    /// status and who set the class, are checked inside the store's own
    /// transaction instead.
    ///
    /// An unknown account or a failed read is audited as
    /// [`unresolved`](Self::unresolved), a refusal as `refused`, so every
    /// way a provisioner's check ends leaves one audit event.
    pub(crate) async fn check_account<S: tollgate_store::AdminStore + ?Sized>(
        &self,
        store: &S,
        account: tollgate_core::AccountId,
        action: &'static str,
        target: impl std::fmt::Display,
        clock: &dyn Clock,
    ) -> Result<(), ApiError> {
        if let AdminIdentity::Operator(_) = self {
            return Ok(());
        }
        let view = match store.account_view(account).await {
            Ok(Some(view)) => view,
            Ok(None) => {
                let error = tollgate_store::SetStatusError::UnknownAccount.into();
                return Err(self.unresolved(action, target, clock, error));
            }
            Err(error) => return Err(self.unresolved(action, target, clock, error.into())),
        };
        self.reaches(&view)
            .map_err(|(code, title)| self.refuse(action, target, clock, code, title))
    }
}

/// The receipt is the backend's proof. Errors and cancellation never
/// manufacture a before/after pair or claim that an ambiguous write rolled back.
async fn audited<T, E: Into<ApiError>>(
    identity: &ControlIdentity,
    action: &'static str,
    target: impl std::fmt::Display,
    clock: &dyn Clock,
    operation: impl Future<Output = Result<tollgate_store::AdminReceipt<T>, E>>,
) -> Result<T, ApiError> {
    struct Attempt<'a> {
        id: tollgate_core::RequestId,
        identity: &'a ControlIdentity,
        action: &'static str,
        target: String,
        clock: &'a dyn Clock,
        finished: bool,
    }
    impl Drop for Attempt<'_> {
        fn drop(&mut self) {
            if !self.finished {
                tracing::warn!(target: "tollgate::audit", actor = self.identity.name(),
                        role = self.identity.role().as_str(), action = self.action,
                        operation_id = %self.id,
                        resource = self.target, at = %self.clock.now(), outcome = "cancelled_unknown",
                        "administrative operation abandoned; commit outcome may be unknown");
            }
        }
    }
    let mut identifier = [0u8; 16];
    getrandom::fill(&mut identifier).map_err(|_| {
        ApiError::from(tollgate_store::StoreError(
            "audit identity entropy unavailable".into(),
        ))
    })?;
    let mut attempt = Attempt {
        id: tollgate_core::RequestId(u128::from_be_bytes(identifier)),
        identity,
        action,
        target: target.to_string(),
        clock,
        finished: false,
    };
    tracing::info!(target: "tollgate::audit", actor = identity.name(),
            role = identity.role().as_str(), action,
            operation_id = %attempt.id,
            resource = attempt.target, at = %clock.now(), outcome = "started", "administrative operation started");
    let result = operation.await;
    attempt.finished = true;
    match result {
        Ok(receipt) => {
            tracing::info!(target: "tollgate::audit", actor = identity.name(),
            role = identity.role().as_str(), action,
                    operation_id = %attempt.id,
                    resource = attempt.target, at = %clock.now(), outcome = "confirmed",
                    before = ?receipt.before, after = ?receipt.after, "administrative operation completed");
            Ok(receipt.outcome)
        }
        Err(error) => {
            let error = error.into();
            tracing::warn!(target: "tollgate::audit", actor = identity.name(),
            role = identity.role().as_str(), action,
                    operation_id = %attempt.id,
                    resource = attempt.target, at = %clock.now(), outcome = "failed",
                    code = error.code, status = error.status.as_u16(), "administrative operation failed; storage errors may conceal a commit");
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_admin_operations_report_an_unknown_commit_without_a_receipt() {
        use tracing::instrument::WithSubscriber;
        #[derive(Clone, Default)]
        struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let capture = Capture::default();
        let output = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || output.clone())
            .finish();
        let identity =
            OperatorIdentity(ControlIdentity::new("fixture-operator", Role::Operator).unwrap());
        async {
            let operation = identity.run(
                "deposit",
                "fixture-account",
                &tollgate_store::SystemClock,
                std::future::pending::<
                    Result<tollgate_store::AdminReceipt<()>, tollgate_store::StoreError>,
                >(),
            );
            tokio::pin!(operation);
            tokio::select! {
                biased;
                _ = &mut operation => panic!("the backend remains pending"),
                _ = tokio::task::yield_now() => {},
            }
            // Dropping the pending operation must report an ambiguous outcome.
        }
        .with_subscriber(subscriber)
        .await;
        let bytes = capture.0.lock().unwrap();
        let log = std::str::from_utf8(&bytes).unwrap();
        assert!(
            log.contains("started") && log.contains("cancelled_unknown"),
            "{log}"
        );
        assert!(
            log.contains("fixture-operator")
                && log.contains("fixture-account")
                && log.contains("operation_id=")
        );
        assert!(!log.contains("confirmed") && !log.contains("before=") && !log.contains("after="));
    }
}

#[cfg(test)]
mod provisioner_policy_tests {
    use super::*;

    /// Every role names its identity by the one rule a provisioned account's
    /// creator follows (#187): 1 to 128 ASCII bytes, each alphanumeric or one
    /// of `@ . _ : / -`, refused at startup otherwise. A provisioner's grant
    /// holds the validated name, so recording it as a creator cannot fail.
    #[test]
    fn every_role_names_its_identity_by_the_creator_rule() {
        let limits = || ProvisionerLimits::new(CostUnits(1), vec![template(1, 1)]).unwrap();
        let alphabet = (0_u8..=127)
            .map(char::from)
            .filter(|c| c.is_ascii_alphanumeric() || "@._:/-".contains(*c))
            .collect::<String>();
        let mut names: Vec<(String, bool)> = (0_u8..=127)
            .map(|byte| {
                let c = char::from(byte);
                (c.to_string(), alphabet.contains(c))
            })
            .collect();
        names.extend([
            (String::new(), false),
            ("x".repeat(128), true),
            ("x".repeat(129), false),
            ("é".into(), false),
            (alphabet.clone(), true),
        ]);
        for (name, valid) in names {
            assert_eq!(
                ControlIdentity::new(name.clone(), Role::Operator).is_ok(),
                valid,
                "{name:?}"
            );
            assert_eq!(
                ControlIdentity::provisioner(name.clone(), limits()).is_ok(),
                valid,
                "{name:?}"
            );
        }
        let identity = ControlIdentity::provisioner("signup-service", limits()).unwrap();
        assert_eq!(
            identity.provisioner_identity().unwrap().as_str(),
            "signup-service"
        );
    }

    fn template(cost: u64, permissions: u64) -> ProvisionerPolicyTemplate {
        ProvisionerPolicyTemplate {
            cost_table: Arc::new(CostTable::builder(CostUnits(cost), CostUnits(cost)).build()),
            limits: ResolvedLimits::new(1),
            permissions: PermissionBits(permissions),
            policy_revision: PolicyRevision::UNSTATED,
        }
    }

    fn snapshot(template: &ProvisionerPolicyTemplate) -> AccountSnapshot {
        AccountSnapshot::builder(
            AccountId(1),
            Generation(1),
            AccountStatus::Active,
            Timestamp::UNIX_EPOCH,
            template.permissions,
            template.limits,
            Arc::clone(&template.cost_table),
        )
        .build()
    }

    #[test]
    fn provisioner_templates_match_whole_policies_and_are_identity_scoped() {
        let first = template(1, 1);
        let second = template(2, 2);
        let limits =
            ProvisionerLimits::new(CostUnits(100), vec![first.clone(), second.clone()]).unwrap();
        assert_eq!(
            limits,
            ProvisionerLimits::new(
                CostUnits(100),
                vec![second.clone(), first.clone(), first.clone()]
            )
            .unwrap()
        );
        assert_ne!(
            limits,
            ProvisionerLimits::new(CostUnits(101), vec![first.clone(), second.clone()]).unwrap()
        );
        let subset = ProvisionerLimits::new(CostUnits(100), vec![first.clone()]).unwrap();
        assert_ne!(limits, subset);
        assert_ne!(subset, limits);
        let mut candidate = snapshot(&first);
        assert!(limits.allows_snapshot(&candidate));
        candidate.generation = Generation(u64::MAX);
        candidate.valid_until = Timestamp::MAX;
        candidate.account_id = AccountId(2);
        candidate.key_id = Some(tollgate_core::KeyId(3));
        assert!(
            limits.allows_snapshot(&candidate),
            "binding and publication metadata are separate store contracts"
        );
        candidate.cost_table = Arc::clone(&second.cost_table);
        assert!(
            !limits.allows_snapshot(&candidate),
            "a mixed policy is not an approved policy"
        );
        candidate.permissions = second.permissions;
        assert!(
            limits.allows_snapshot(&candidate),
            "the second complete policy is approved too"
        );
        let other_identity = ProvisionerLimits::new(CostUnits(100), vec![first]).unwrap();
        assert!(!other_identity.allows_snapshot(&candidate));
        candidate.enforcement_mode = EnforcementMode::Elastic {
            overage_cap: CostUnits(10),
        };
        assert!(
            !limits.allows_snapshot(&candidate),
            "templates cannot approve unfunded credit"
        );
    }

    #[test]
    fn account_limits_must_come_from_one_approved_template() {
        let mut first = template(1, 1);
        first.limits = ResolvedLimits::new(1).with_weighted_rate(20, 40);
        let mut second = template(2, 2);
        second.limits = ResolvedLimits::new(8).with_weighted_rate(50, 100);
        let grant =
            ProvisionerLimits::new(CostUnits(100), vec![first.clone(), second.clone()]).unwrap();

        assert!(grant.allows_account_limits(first.limits.account_limits()));
        assert!(grant.allows_account_limits(second.limits.account_limits()));
        let mixed = ResolvedLimits::new(1)
            .with_weighted_rate(20, 100)
            .account_limits();
        assert!(!grant.allows_account_limits(mixed));
        let different_batch = ResolvedLimits::new(2).with_weighted_rate(20, 40);
        assert!(grant.allows_account_limits(different_batch.account_limits()));
    }

    #[test]
    fn provisioner_limits_refuse_missing_or_unpublishable_templates() {
        assert!(ProvisionerLimits::new(CostUnits(100), vec![]).is_err());
        let mut invalid = template(1, 1);
        invalid.limits = ResolvedLimits::new(1).with_weighted_rate(0, 1);
        assert!(ProvisionerLimits::new(CostUnits(100), vec![invalid]).is_err());
    }

    #[test]
    fn provisioner_capacity_classes_default_to_best_effort_and_must_keep_it() {
        let base = ProvisionerLimits::new(CostUnits(100), vec![template(1, 1)]).unwrap();
        assert!(base.allows_capacity_class(CapacityClass::BestEffort));
        assert!(
            !base.allows_capacity_class(CapacityClass::Assured),
            "an identity that lists no classes grants nothing new (#186)"
        );
        let assured = base
            .clone()
            .with_capacity_classes([CapacityClass::Assured, CapacityClass::BestEffort])
            .unwrap();
        assert!(assured.allows_capacity_class(CapacityClass::Assured));
        assert!(assured.allows_capacity_class(CapacityClass::BestEffort));
        assert_ne!(base, assured, "the class grant is part of the authority");
        assert_eq!(
            assured,
            base.clone()
                .with_capacity_classes([
                    CapacityClass::BestEffort,
                    CapacityClass::Assured,
                    CapacityClass::Assured,
                ])
                .unwrap(),
            "ordering and duplicates do not change the grant"
        );
        assert_eq!(
            base.clone()
                .with_capacity_classes([CapacityClass::BestEffort])
                .unwrap(),
            base
        );
        assert!(
            base.clone()
                .with_capacity_classes([CapacityClass::Assured])
                .is_err(),
            "an identity must be able to restore the class it creates accounts with"
        );
        assert!(base.with_capacity_classes([]).is_err());
    }
}

//! File-backed security configuration. Operators stage referenced files first,
//! then atomically replace the JSON manifest. Failed loads preserve the live generation.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tollgate_auth::{CredentialIssuer, CredentialVerifier, HmacRegistry};
use zeroize::Zeroizing;

use crate::google::GoogleVerifier;
use crate::security::{
    ControlIdentity, ProvisionerLimits, ProvisionerPolicyTemplate, Role, SecurityError,
    SecurityPolicy, ServerSecurity,
};
use crate::transport::{TlsConfig, certificate_fingerprint};
use tollgate_core::{CapacityClass, CostUnits};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    tls: Option<TlsFiles>,
    #[serde(default)]
    bearers: Vec<BearerFile>,
    #[serde(default)]
    certificates: Vec<CertificateFile>,
    google: Option<GoogleConfig>,
    issuer: Option<IssuerFile>,
    #[serde(default)]
    policy_templates: BTreeMap<String, ProvisionerPolicyTemplate>,
}

/// Customer-credential issuance authority. Distinct from every bearer: the
/// operator who administers accounts and the secret that mints credentials
/// must not collapse into one value.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IssuerFile {
    secret_file: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TlsFiles {
    certificate: PathBuf,
    private_key: PathBuf,
    client_ca: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BearerFile {
    identity: String,
    role: Role,
    token_file: PathBuf,
    /// Required for, and only for, a `provisioner` (#39).
    max_budget_allowance: Option<CostUnits>,
    /// Required nonempty template names for provisioners only (#43).
    allowed_policy_templates: Option<Vec<String>>,
    /// Capacity classes a provisioner may set; `["BestEffort"]` when
    /// absent, and refused on every other role (#186).
    allowed_capacity_classes: Option<Vec<CapacityClass>>,
    /// Whether this provisioner administers accounts whose creator was never
    /// recorded (#187). At most one identity; refused on every other role,
    /// whatever its value.
    owns_unattributed_accounts: Option<bool>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CertificateFile {
    identity: String,
    role: Role,
    certificate: PathBuf,
    /// Required for, and only for, a `provisioner` (#39).
    max_budget_allowance: Option<CostUnits>,
    /// Required nonempty template names for provisioners only (#43).
    allowed_policy_templates: Option<Vec<String>>,
    /// Capacity classes a provisioner may set; `["BestEffort"]` when
    /// absent, and refused on every other role (#186).
    allowed_capacity_classes: Option<Vec<CapacityClass>>,
    /// Whether this provisioner administers accounts whose creator was never
    /// recorded (#187). At most one identity; refused on every other role,
    /// whatever its value.
    owns_unattributed_accounts: Option<bool>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleConfig {
    audience: String,
    subjects: Vec<GoogleSubject>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleSubject {
    subject: String,
    identity: String,
    role: Role,
    /// Required for, and only for, a `provisioner` (#39).
    max_budget_allowance: Option<CostUnits>,
    /// Required nonempty template names for provisioners only (#43).
    allowed_policy_templates: Option<Vec<String>>,
    /// Capacity classes a provisioner may set; `["BestEffort"]` when
    /// absent, and refused on every other role (#186).
    allowed_capacity_classes: Option<Vec<CapacityClass>>,
    /// Whether this provisioner administers accounts whose creator was never
    /// recorded (#187). At most one identity; refused on every other role,
    /// whatever its value.
    owns_unattributed_accounts: Option<bool>,
}

/// Loader state retains Google keys for at most one hour after a successful
/// fetch. Failures retry after five minutes and never extend that deadline.
///
/// The credential issuer is fixed when the loader starts. A later manifest
/// naming a different issuer (added, removed or changed) still installs its
/// transport and control-plane credentials, but the live issuer is kept and
/// the change is reported as pending until restart: credentials already issued
/// verify only where verifiers hold the secret that minted them, so switching
/// authority under running verifiers would strand every new credential.
pub struct SecurityLoader {
    path: PathBuf,
    keys: Option<(Vec<u8>, Timestamp)>,
    next_key_attempt: tokio::time::Instant,
    digest: Option<[u8; 32]>,
    issuer: Option<Arc<HmacRegistry>>,
    issuer_fingerprint: Option<[u8; 32]>,
    pending_issuer: Option<Option<[u8; 32]>>,
}

/// A complete, validated security generation staged by
/// [`SecurityLoader::load`] and not yet live.
///
/// Pass the first one to [`SecurityLoader::start`] and later ones to
/// [`SecurityLoader::install`]. Dropping it discards the generation.
pub struct LoadedSecurity {
    policy: SecurityPolicy,
    tls: Option<TlsConfig>,
    issuer: Option<IssuerSecret>,
    digest: [u8; 32],
}

/// Exactly 64 lowercase hexadecimal characters. The HMAC key is those
/// characters as bytes, not their decoded value, so the one value an operator
/// stores configures the issuer and every verifier identically.
struct IssuerSecret(Zeroizing<[u8; ISSUER_SECRET_LEN]>);

const ISSUER_SECRET_LEN: usize = 64;

impl IssuerSecret {
    fn parse(bytes: &[u8]) -> Result<Self, SecurityError> {
        let text = bytes
            .strip_suffix(b"\n")
            .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
            .unwrap_or(bytes);
        let secret: [u8; ISSUER_SECRET_LEN] = text
            .try_into()
            .ok()
            .filter(|text: &[u8; ISSUER_SECRET_LEN]| {
                text.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
            .ok_or(SecurityError(
                "issuer secret must be exactly 64 lowercase hexadecimal characters",
            ))?;
        Ok(Self(Zeroizing::new(secret)))
    }

    /// Compared, never logged: identifies a secret without retaining it.
    fn fingerprint(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"tollgate-issuer-v1");
        digest.update(self.0.as_slice());
        digest.finalize().into()
    }
}

impl SecurityLoader {
    /// A loader for the JSON manifest at `path`. Nothing is read until
    /// [`load`](Self::load); relative paths inside the manifest resolve
    /// against its directory.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            keys: None,
            next_key_attempt: tokio::time::Instant::now(),
            digest: None,
            issuer: None,
            issuer_fingerprint: None,
            pending_issuer: None,
        }
    }

    /// Mark only after installation succeeds. A failed replacement must remain
    /// eligible for retry even if the source files have not changed again.
    ///
    /// This is the only place the credential issuer is set.
    pub fn start(&mut self, loaded: LoadedSecurity) -> Result<Arc<ServerSecurity>, SecurityError> {
        let security = ServerSecurity::new(loaded.policy, loaded.tls)?;
        self.issuer_fingerprint = loaded.issuer.as_ref().map(IssuerSecret::fingerprint);
        self.issuer = loaded
            .issuer
            .map(|secret| Arc::new(HmacRegistry::new(secret.0.as_slice())));
        self.pending_issuer = None;
        self.digest = Some(loaded.digest);
        Ok(security)
    }

    /// Replaces transport and control-plane credentials. A differing issuer is
    /// never applied; it is reported once per distinct staged value and
    /// remains visible through [`Self::issuer_change_pending`].
    pub fn install(
        &mut self,
        loaded: LoadedSecurity,
        security: &ServerSecurity,
    ) -> Result<(), SecurityError> {
        security.replace(loaded.policy, loaded.tls)?;
        let staged = loaded.issuer.as_ref().map(IssuerSecret::fingerprint);
        if staged == self.issuer_fingerprint {
            if self.pending_issuer.take().is_some() {
                tracing::info!(
                    reason = "issuer-change-withdrawn",
                    "staged credential issuer matches the live one again"
                );
            }
        } else if self.pending_issuer != Some(staged) {
            self.pending_issuer = Some(staged);
            tracing::warn!(
                reason = "issuer-change-requires-restart",
                "credential issuer unchanged; restart to apply the staged issuer"
            );
        }
        self.digest = Some(loaded.digest);
        Ok(())
    }

    /// The durable customer-credential issuer from the manifest's `issuer`
    /// entry, fixed at [`Self::start`]. `None` before start or when the
    /// manifest configures none; issuance then answers `501`.
    pub fn issuer(&self) -> Option<Arc<dyn CredentialIssuer + Send + Sync>> {
        self.issuer
            .as_ref()
            .map(|issuer| Arc::clone(issuer) as Arc<dyn CredentialIssuer + Send + Sync>)
    }

    /// True while the most recently installed manifest names a different
    /// issuer than the live one. Only a restart applies it.
    pub fn issuer_change_pending(&self) -> bool {
        self.pending_issuer.is_some()
    }

    /// Reads the manifest and every file it references, validates them, and
    /// stages a complete generation without making it live.
    ///
    /// Each load builds a fresh control-plane bearer verifier keyed by a new
    /// random secret, so only HMAC digests of the static tokens are retained.
    /// When the manifest configures Google identity, this also refreshes
    /// Google's signing keys if a refresh is due: after a successful fetch,
    /// at half the key set's lifetime, clamped between five seconds and five
    /// minutes; after a failure, five minutes later. A fetched key set is
    /// usable until `now` plus the lifetime its `Cache-Control`/`Age`
    /// headers allow: five minutes without cache metadata, and never more
    /// than one hour. A failed fetch keeps the previous keys and their
    /// original expiry. With no keys at all, a first load fails, and a load
    /// after [`start`](Self::start) stages the generation without its Google
    /// identities, which join it when keys arrive. A fetched key set that
    /// fails validation fails the load and also leaves the previous keys in
    /// place.
    ///
    /// Returns `Ok(None)` when the manifest, every referenced file, and any
    /// signing keys and their expiry are unchanged since the generation last passed to
    /// [`start`](Self::start) or [`install`](Self::install).
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] for an unreadable file, unknown manifest
    /// fields, a malformed or out-of-bounds credential, a duplicate
    /// credential mapping, an issuer secret that is malformed or equal to a
    /// bearer token, invalid TLS material, or unavailable signing keys. The
    /// live generation is unaffected.
    pub async fn load(&mut self, now: Timestamp) -> Result<Option<LoadedSecurity>, SecurityError> {
        self.load_with_keys(now, || {
            crate::google::fetch_keys("https://www.googleapis.com/oauth2/v3/certs")
        })
        .await
    }

    async fn load_with_keys<F: Future<Output = Result<(Vec<u8>, Duration), SecurityError>>>(
        &mut self,
        now: Timestamp,
        fetch: impl FnOnce() -> F,
    ) -> Result<Option<LoadedSecurity>, SecurityError> {
        let bytes = read(&self.path).await?;
        let manifest: Manifest = serde_json::from_slice(&bytes)
            .map_err(|_| SecurityError("invalid security manifest"))?;
        for template in manifest.policy_templates.values() {
            template.validate()?;
        }
        let directory = self.path.parent().unwrap_or(Path::new("."));
        let mut digest = Sha256::new();
        record_digest(&mut digest, bytes.as_slice());
        let mut policy = SecurityPolicy::new();
        let mut secret = Zeroizing::new([0u8; 32]);
        getrandom::fill(secret.as_mut())
            .map_err(|_| SecurityError("control-plane verifier entropy unavailable"))?;
        let registry = Arc::new(HmacRegistry::new(secret.as_ref()));
        let mut tokens = Vec::new();
        let mut actors = Vec::new();
        for bearer in manifest.bearers {
            let bytes = read(&directory.join(bearer.token_file)).await?;
            record_digest(&mut digest, bytes.as_slice());
            let token = Zeroizing::new(
                std::str::from_utf8(&bytes)
                    .map_err(|_| SecurityError("invalid bearer file encoding"))?
                    .trim_end_matches(['\r', '\n'])
                    .to_owned(),
            );
            if token.len() < 32
                || token.len() > 16 * 1024 - 7
                || !token.bytes().all(|b| b.is_ascii_graphic())
            {
                return Err(SecurityError(
                    "static bearer credentials must contain 32..=16377 visible ASCII bytes",
                ));
            }
            actors.push(identity(
                bearer.identity,
                bearer.role,
                bearer.max_budget_allowance,
                bearer.allowed_policy_templates,
                bearer.allowed_capacity_classes,
                bearer.owns_unattributed_accounts,
                &manifest.policy_templates,
            )?);
            tokens.push(token);
        }
        registry.install_credentials(tokens.iter().map(|token| token.as_bytes()));
        let mut mapped = Vec::new();
        for (token, identity) in tokens.iter().zip(actors) {
            let principal = registry
                .verify(token.as_bytes())
                .ok_or(SecurityError("installed credential failed verification"))?
                .principal;
            mapped.push((principal, identity));
        }
        policy = policy.with_bearer(registry, mapped)?;
        let issuer = match manifest.issuer {
            Some(issuer) => {
                let bytes = read(&directory.join(issuer.secret_file)).await?;
                record_digest(&mut digest, bytes.as_slice());
                let secret = IssuerSecret::parse(&bytes)?;
                let collides = tokens
                    .iter()
                    .any(|token| bool::from(token.as_bytes().ct_eq(secret.0.as_slice())));
                if collides {
                    return Err(SecurityError(
                        "issuer secret must differ from every bearer credential",
                    ));
                }
                Some(secret)
            }
            None => None,
        };
        for certificate in manifest.certificates {
            let pem = read(&directory.join(certificate.certificate)).await?;
            record_digest(&mut digest, pem.as_slice());
            policy = policy.with_certificate(
                certificate_fingerprint(&pem)?,
                identity(
                    certificate.identity,
                    certificate.role,
                    certificate.max_budget_allowance,
                    certificate.allowed_policy_templates,
                    certificate.allowed_capacity_classes,
                    certificate.owns_unattributed_accounts,
                    &manifest.policy_templates,
                )?,
            )?;
        }
        let tls = match manifest.tls {
            Some(tls) => {
                let certificates = read(&directory.join(tls.certificate)).await?;
                let key = read(&directory.join(tls.private_key)).await?;
                let ca = match tls.client_ca {
                    Some(path) => Some(read(&directory.join(path)).await?),
                    None => None,
                };
                record_digest(&mut digest, certificates.as_slice());
                record_digest(&mut digest, key.as_slice());
                if let Some(ca) = &ca {
                    record_digest(&mut digest, ca.as_slice());
                }
                Some(TlsConfig::from_pem(
                    &certificates,
                    &key,
                    ca.as_ref().map(|ca| ca.as_slice()),
                )?)
            }
            None => None,
        };
        let mut google_pending = false;
        if let Some(google) = manifest.google {
            if tokio::time::Instant::now() >= self.next_key_attempt {
                self.next_key_attempt = tokio::time::Instant::now() + Duration::from_secs(300);
                match fetch().await {
                    Ok((keys, lifetime)) => {
                        self.next_key_attempt = tokio::time::Instant::now()
                            + (lifetime / 2)
                                .clamp(Duration::from_secs(5), Duration::from_secs(300));
                        let until = now
                            .checked_add(
                                SignedDuration::try_from(lifetime)
                                    .map_err(|_| SecurityError("signing-key lifetime overflow"))?,
                            )
                            .map_err(|_| SecurityError("signing-key expiry overflow"))?;
                        // Validate before replacing a known-good key set.
                        GoogleVerifier::from_jwks(&google.audience, &keys, until)?;
                        self.keys = Some((keys, until));
                    }
                    Err(error) if self.keys.is_some() => {
                        tracing::warn!(%error, "Google key refresh failed; previous expiry remains authoritative")
                    }
                    // A server does not start without an identity its manifest
                    // configures. A running one must not let an outage hold
                    // back the rest of a change, such as removing a leaked
                    // token.
                    Err(error) if self.digest.is_none() => return Err(error),
                    Err(error) => {
                        tracing::warn!(%error, "Google signing keys unavailable")
                    }
                }
            }
            // Subjects are validated whether or not they can be served yet.
            let mut mapped = Vec::new();
            for subject in google.subjects {
                if subject.subject.is_empty() {
                    return Err(SecurityError("Google subject must not be empty"));
                }
                mapped.push((
                    GoogleVerifier::principal(&subject.subject),
                    identity(
                        subject.identity,
                        subject.role,
                        subject.max_budget_allowance,
                        subject.allowed_policy_templates,
                        subject.allowed_capacity_classes,
                        subject.owns_unattributed_accounts,
                        &manifest.policy_templates,
                    )?,
                ));
            }
            match &self.keys {
                Some((keys, until)) => {
                    record_digest(&mut digest, keys);
                    record_digest(&mut digest, &until.as_second().to_be_bytes());
                    let verifier =
                        Arc::new(GoogleVerifier::from_jwks(&google.audience, keys, *until)?);
                    policy = policy.with_bearer(verifier, mapped)?;
                }
                None if self.digest.is_none() => {
                    return Err(SecurityError("Google signing keys unavailable"));
                }
                // No Google token has ever verified under this generation or
                // an earlier one, so leaving the identities out of
                // authentication grants nothing and withdraws nothing. They
                // stay in the policy as pending, so the name and ownership
                // rules see the whole manifest rather than the part that can
                // authenticate today (#187).
                None => {
                    google_pending = true;
                    policy = policy.with_pending(mapped)?;
                }
            }
        }
        // After every entry is resolved, so an entry's own error, such as a
        // provisioner flag on an operator, is reported as itself rather than
        // as the cross-entry rule it would also break.
        crate::security::validate_identities(&policy)?;
        let digest = digest.finalize().into();
        if self.digest == Some(digest) {
            return Ok(None);
        }
        if google_pending {
            tracing::warn!(
                reason = "google-identities-pending",
                "loading without Google identities until signing keys are fetched"
            );
        }
        Ok(Some(LoadedSecurity {
            policy,
            tls,
            issuer,
            digest,
        }))
    }
}

/// Resolve one manifest identity's budget ceiling, approved templates,
/// capacity classes and ownership of unattributed accounts.
/// A provisioner requires a ceiling and templates (#39, #43); its capacity
/// classes default to `BestEffort` (#186) and its ownership of unattributed
/// accounts to none (#187). Every other role refuses all four instead of
/// silently ignoring misplaced authority.
fn identity(
    name: String,
    role: Role,
    max_budget_allowance: Option<CostUnits>,
    allowed_policy_templates: Option<Vec<String>>,
    allowed_capacity_classes: Option<Vec<CapacityClass>>,
    owns_unattributed_accounts: Option<bool>,
    templates: &BTreeMap<String, ProvisionerPolicyTemplate>,
) -> Result<ControlIdentity, SecurityError> {
    if role != Role::Provisioner
        && (allowed_capacity_classes.is_some() || owns_unattributed_accounts.is_some())
    {
        return Err(SecurityError(
            "provisioner limits apply only to a provisioner identity",
        ));
    }
    match (role, max_budget_allowance, allowed_policy_templates) {
        (Role::Provisioner, Some(max), Some(names)) => {
            let approved = names
                .into_iter()
                .map(|name| {
                    templates
                        .get(&name)
                        .cloned()
                        .ok_or(SecurityError("unknown provisioner policy template"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut limits = ProvisionerLimits::new(max, approved)?;
            if let Some(classes) = allowed_capacity_classes {
                limits = limits.with_capacity_classes(classes)?;
            }
            if owns_unattributed_accounts == Some(true) {
                limits = limits.owning_unattributed_accounts();
            }
            ControlIdentity::provisioner(name, limits)
        }
        (Role::Provisioner, _, _) => Err(SecurityError(
            "a provisioner identity requires max_budget_allowance and allowed_policy_templates",
        )),
        (Role::Instance | Role::Operator | Role::Reader, None, None) => {
            ControlIdentity::new(name, role)
        }
        (Role::Instance | Role::Operator | Role::Reader, _, _) => Err(SecurityError(
            "provisioner limits apply only to a provisioner identity",
        )),
    }
}

async fn read(path: &Path) -> Result<Zeroizing<Vec<u8>>, SecurityError> {
    tokio::fs::read(path)
        .await
        .map(Zeroizing::new)
        .map_err(|_| SecurityError("cannot read security manifest or referenced credential file"))
}

fn record_digest(digest: &mut Sha256, bytes: &[u8]) {
    digest.update(bytes.len().to_be_bytes());
    digest.update(bytes);
}

/// Owned periodic reload; dropping it stops file reads and signing-key refresh.
#[must_use]
pub struct SecurityReloader {
    task: tokio::task::JoinHandle<()>,
    stopping: Arc<std::sync::atomic::AtomicBool>,
}

/// The reloader is owned independently of `serve`. Its exit is reported at
/// the task boundary even during unwinding; no panic payload crosses the log
/// boundary. The owner's terminal bit distinguishes deliberate cancellation.
struct ReloadExit(Arc<std::sync::atomic::AtomicBool>);

impl Drop for ReloadExit {
    fn drop(&mut self) {
        if !self.0.load(std::sync::atomic::Ordering::Acquire) {
            tracing::error!(
                operation = "security-reload",
                reason = "unexpected-exit",
                "security reload task stopped; configuration will not refresh"
            );
        }
    }
}

impl SecurityReloader {
    /// Spawns the reload task on the current Tokio runtime.
    ///
    /// Every five seconds it calls [`SecurityLoader::load`] with `clock`'s
    /// time and passes any changed generation to
    /// [`SecurityLoader::install`], which publishes it to `security`. A
    /// failed load or install is logged at `warn` and the previous generation
    /// stays live; the next attempt retries. Pass a loader that has already
    /// been [started](SecurityLoader::start) with `security`'s first
    /// generation.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn(
        mut loader: SecurityLoader,
        security: Arc<ServerSecurity>,
        clock: Arc<dyn tollgate_store::Clock>,
    ) -> Self {
        let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exit = ReloadExit(Arc::clone(&stopping));
        let task = tokio::spawn(async move {
            let _exit = exit;
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                match loader.load(clock.now()).await {
                    Ok(Some(loaded)) => match loader.install(loaded, &security) {
                        Ok(()) => tracing::info!("control-plane security configuration replaced"),
                        Err(error) => {
                            tracing::warn!(%error, "security replacement refused; previous configuration retained")
                        }
                    },
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(%error, "security reload failed; previous configuration retained")
                    }
                }
            }
        });
        Self { task, stopping }
    }
}

impl Drop for SecurityReloader {
    fn drop(&mut self) {
        self.stopping
            .store(true, std::sync::atomic::Ordering::Release);
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template() -> ProvisionerPolicyTemplate {
        ProvisionerPolicyTemplate {
            cost_table: Arc::new(
                tollgate_core::CostTable::builder(CostUnits(1), CostUnits(1)).build(),
            ),
            limits: tollgate_core::ResolvedLimits::new(1),
            permissions: tollgate_core::PermissionBits(0),
            policy_revision: tollgate_core::PolicyRevision::UNSTATED,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_reloader_releases_its_owned_task_and_clock() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("security.json");
        std::fs::write(&path, "{}").unwrap();
        let now = Timestamp::from_second(100).unwrap();
        let mut loader = SecurityLoader::new(path);
        let loaded = loader.load(now).await.unwrap().unwrap();
        let security = loader.start(loaded).unwrap();
        let clock = Arc::new(tollgate_store::ManualClock::new(now));
        let owned = Arc::downgrade(&clock);
        let reloader = SecurityReloader::spawn(loader, security, clock);
        tokio::task::yield_now().await;
        assert!(owned.upgrade().is_some());
        drop(reloader);
        tokio::task::yield_now().await;
        assert!(
            owned.upgrade().is_none(),
            "a dropped reloader cannot retain its task's clock"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn signing_key_refresh_honors_success_cadence_and_failure_backoff() {
        for (lifetime, delay) in [(2, 5), (30, 15), (3600, 300)] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("security.json");
            std::fs::write(
                &path,
                r#"{"google":{"audience":"https://control.example.test","subjects":[]}}"#,
            )
            .unwrap();
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("../tests/fixtures/google-tokens.json")).unwrap();
            let keys = serde_json::to_vec(&fixture["jwks"]).unwrap();
            let now = Timestamp::from_second(1_700_000_100).unwrap();
            let mut loader = SecurityLoader::new(path);
            let loaded = loader
                .load_with_keys(now, || async {
                    Ok((keys.clone(), Duration::from_secs(lifetime)))
                })
                .await
                .unwrap()
                .unwrap();
            let _security = loader.start(loaded).unwrap();
            tokio::time::advance(Duration::from_secs(delay - 1)).await;
            assert!(
                loader
                    .load_with_keys(now, || async { panic!("successful fetch refreshed early") })
                    .await
                    .unwrap()
                    .is_none()
            );
            tokio::time::advance(Duration::from_secs(1)).await;
            let mut attempted = false;
            assert!(
                loader
                    .load_with_keys(now, || async {
                        attempted = true;
                        Err(SecurityError("fixture outage"))
                    })
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(attempted);
            tokio::time::advance(Duration::from_secs(299)).await;
            assert!(
                loader
                    .load_with_keys(now, || async {
                        panic!("failed fetch retried before backoff")
                    })
                    .await
                    .unwrap()
                    .is_none()
            );
            tokio::time::advance(Duration::from_secs(1)).await;
            let mut retried = false;
            loader
                .load_with_keys(now, || async {
                    retried = true;
                    Ok((keys, Duration::from_secs(lifetime)))
                })
                .await
                .unwrap();
            assert!(retried);
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]

        /// Whatever Google's key endpoint does, and from whenever the manifest
        /// names Google, every later reload applies the static credentials it
        /// states, and Google identities join once any fetch has answered
        /// (INVARIANTS.md 32).
        #[test]
        fn a_key_outage_never_holds_back_a_reload(
            steps in proptest::collection::vec(
                (proptest::bool::ANY, proptest::bool::ANY), 1..8,
            ),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("security.json");
                let token = |n: usize| format!("{n:064}");
                let write = |n: usize, google: bool| {
                    std::fs::write(directory.path().join("token"), token(n)).unwrap();
                    let google = if google {
                        r#","google":{"audience":"https://control.example.test","subjects":[]}"#
                    } else {
                        ""
                    };
                    std::fs::write(
                        &path,
                        format!(
                            r#"{{"bearers":[{{"token_file":"token","identity":"ops","role":"operator"}}]{google}}}"#
                        ),
                    )
                    .unwrap();
                };
                let fixture: serde_json::Value =
                    serde_json::from_str(include_str!("../tests/fixtures/google-tokens.json"))
                        .unwrap();
                let keys = serde_json::to_vec(&fixture["jwks"]).unwrap();
                let now = Timestamp::from_second(1_700_000_100).unwrap();
                write(0, false);
                let mut loader = SecurityLoader::new(path.clone());
                let first = loader.load(now).await.unwrap().unwrap();
                let security = loader.start(first).unwrap();
                let (mut current, mut fetched) = (0, false);
                for (rotate, answers) in steps {
                    if rotate {
                        current += 1;
                    }
                    write(current, true);
                    tokio::time::advance(Duration::from_secs(300)).await;
                    fetched |= answers;
                    let keys = keys.clone();
                    let loaded = loader
                        .load_with_keys(now, move || async move {
                            if answers {
                                Ok((keys, Duration::from_secs(600)))
                            } else {
                                Err(SecurityError("fixture outage"))
                            }
                        })
                        .await
                        .expect("a reload is never refused for want of keys");
                    if let Some(loaded) = loaded {
                        let schemes = loaded.policy.scheme_count();
                        proptest::prop_assert_eq!(schemes, 1 + usize::from(fetched));
                        proptest::prop_assert!(
                            loaded.policy.admits(token(current).as_bytes(), now)
                        );
                        if current > 0 {
                            proptest::prop_assert!(
                                !loaded.policy.admits(token(current - 1).as_bytes(), now)
                            );
                        }
                        loader.install(loaded, &security).unwrap();
                    } else {
                        proptest::prop_assert!(!rotate, "a rotation changes the generation");
                    }
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test]
    async fn a_google_provisioner_subject_requires_its_ceiling_and_bounds_its_classes() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/google-tokens.json")).unwrap();
        let keys = serde_json::to_vec(&fixture["jwks"]).unwrap();
        let now = Timestamp::from_second(1_700_000_100).unwrap();
        for (subject, valid) in [
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"]}),
                true,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner"}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "ops", "role": "operator", "max_budget_allowance": 1000}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": []}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["missing"]}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "ops", "role": "operator", "allowed_policy_templates": ["standard"]}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"], "allowed_capacity_classes": ["BestEffort", "Assured"]}),
                true,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"], "allowed_capacity_classes": ["Assured"]}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"], "allowed_capacity_classes": ["Premium"]}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "ops", "role": "operator", "allowed_capacity_classes": ["BestEffort"]}),
                false,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "provisioner", "max_budget_allowance": 1000, "allowed_policy_templates": ["standard"], "owns_unattributed_accounts": true}),
                true,
            ),
            (
                serde_json::json!({"subject": "1", "identity": "ops", "role": "operator", "owns_unattributed_accounts": true}),
                false,
            ),
            // Refused on another role whatever its value, as its sibling key is.
            (
                serde_json::json!({"subject": "1", "identity": "ops", "role": "operator", "owns_unattributed_accounts": false}),
                false,
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("security.json");
            std::fs::write(
                &path,
                serde_json::json!({"policy_templates": {"standard": template()}, "google": {"audience": "https://control.example.test", "subjects": [subject]}})
                    .to_string(),
            )
            .unwrap();
            let loaded = SecurityLoader::new(path)
                .load_with_keys(now, || async {
                    Ok((keys.clone(), Duration::from_secs(60)))
                })
                .await;
            assert_eq!(loaded.is_ok(), valid, "{subject}");
        }
    }

    #[test]
    fn a_manifest_ceiling_reaches_only_the_provisioner_identity() {
        let provisioner = identity(
            "signup".into(),
            Role::Provisioner,
            Some(CostUnits(1000)),
            Some(vec!["standard".into()]),
            None,
            None,
            &BTreeMap::from([("standard".into(), template())]),
        )
        .unwrap();
        assert_eq!(
            provisioner.provisioner_limits(),
            Some(ProvisionerLimits::new(CostUnits(1000), vec![template()]).unwrap())
        );
        let assured = identity(
            "signup".into(),
            Role::Provisioner,
            Some(CostUnits(1000)),
            Some(vec!["standard".into()]),
            Some(vec![CapacityClass::BestEffort, CapacityClass::Assured]),
            Some(true),
            &BTreeMap::from([("standard".into(), template())]),
        )
        .unwrap()
        .provisioner_limits()
        .unwrap();
        assert!(assured.allows_capacity_class(CapacityClass::Assured));
        assert!(assured.owns_unattributed_accounts());
        assert!(
            !provisioner
                .provisioner_limits()
                .unwrap()
                .owns_unattributed_accounts(),
            "no identity owns unattributed accounts unless the manifest says so"
        );
        for role in [Role::Instance, Role::Operator, Role::Reader] {
            let other =
                identity("ops".into(), role, None, None, None, None, &BTreeMap::new()).unwrap();
            assert_eq!(other.provisioner_limits(), None);
        }
    }

    /// Google subjects waiting for signing keys are held to the name and
    /// ownership rules with every mapped identity, and count as owners (#187):
    /// a reload that adds one is refused for a conflict now rather than once
    /// keys arrive, and an owner among them is not reported missing.
    #[tokio::test(start_paused = true)]
    async fn pending_google_subjects_meet_the_ownership_rules_before_keys_arrive() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("security.json");
        std::fs::write(directory.path().join("token"), format!("{:064}", 7)).unwrap();
        let provisioner = |ceiling: u64, owns: bool| {
            serde_json::json!({
                "identity": "signup",
                "role": "provisioner",
                "max_budget_allowance": ceiling,
                "allowed_policy_templates": ["standard"],
                "owns_unattributed_accounts": owns,
            })
        };
        let write = |google: Option<serde_json::Value>| {
            let mut bearer = provisioner(1000, false);
            bearer["token_file"] = serde_json::json!("token");
            let mut manifest = serde_json::json!({
                "policy_templates": {"standard": template()},
                "bearers": [bearer],
            });
            if let Some(subject) = google {
                manifest["google"] = serde_json::json!({
                    "audience": "https://control.example.test",
                    "subjects": [subject],
                });
            }
            std::fs::write(&path, manifest.to_string()).unwrap();
        };
        let now = Timestamp::from_second(1_700_000_100).unwrap();
        write(None);
        let mut loader = SecurityLoader::new(path.clone());
        let first = loader.load(now).await.unwrap().unwrap();
        assert!(
            crate::security::leaves_unattributed_unowned(&first.policy),
            "the fixture starts without an owner"
        );
        let _security = loader.start(first).unwrap();

        let outage = || async { Err(SecurityError("fixture outage")) };
        let subject = |identity: &str, ceiling: u64, owns: bool| {
            let mut subject = provisioner(ceiling, owns);
            subject["identity"] = serde_json::json!(identity);
            subject["subject"] = serde_json::json!("1");
            subject
        };
        for (google, refusal) in [
            (
                subject("signup", 2000, false),
                "entries naming one provisioner identity must grant it the same limits",
            ),
            (
                serde_json::json!({"subject": "1", "identity": "signup", "role": "operator"}),
                "a provisioner identity's name cannot also name another role",
            ),
        ] {
            write(Some(google.clone()));
            tokio::time::advance(Duration::from_secs(300)).await;
            let error = loader
                .load_with_keys(now, outage)
                .await
                .err()
                .unwrap_or_else(|| panic!("a pending conflict must be refused: {google}"));
            assert_eq!(error.0, refusal, "{google}");
        }
        // A subject listed twice is refused while pending, as it is once keys
        // arrive, not only then.
        write(Some(subject("billing", 1000, false)));
        let mut twice: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let repeated = twice["google"]["subjects"][0].clone();
        twice["google"]["subjects"]
            .as_array_mut()
            .unwrap()
            .push(repeated);
        std::fs::write(&path, twice.to_string()).unwrap();
        tokio::time::advance(Duration::from_secs(300)).await;
        assert_eq!(
            loader.load_with_keys(now, outage).await.err().unwrap().0,
            "duplicate bearer principal"
        );
        // With the bearer now also an owner, a second, pending owner is refused.
        write(Some(subject("billing", 1000, true)));
        let mut owners: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        owners["bearers"][0]["owns_unattributed_accounts"] = serde_json::json!(true);
        std::fs::write(&path, owners.to_string()).unwrap();
        tokio::time::advance(Duration::from_secs(300)).await;
        assert_eq!(
            loader.load_with_keys(now, outage).await.err().unwrap().0,
            "at most one provisioner identity may own unattributed accounts"
        );

        write(Some(subject("billing", 1000, true)));
        tokio::time::advance(Duration::from_secs(300)).await;
        let pending = loader
            .load_with_keys(now, outage)
            .await
            .unwrap()
            .expect("the manifest changed");
        assert_eq!(pending.policy.scheme_count(), 1, "the subject is pending");
        assert!(
            !crate::security::leaves_unattributed_unowned(&pending.policy),
            "a pending owner is an owner"
        );
    }

    /// An empty subject would map whatever hashes to it, so it is refused by
    /// name rather than installed.
    #[tokio::test]
    async fn an_empty_google_subject_is_refused() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/google-tokens.json")).unwrap();
        let keys = serde_json::to_vec(&fixture["jwks"]).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("security.json");
        std::fs::write(
            &path,
            r#"{"google":{"audience":"https://control.example.test","subjects":[{"subject":"","identity":"ops","role":"operator"}]}}"#,
        )
        .unwrap();
        let error = SecurityLoader::new(path)
            .load_with_keys(Timestamp::from_second(1_700_000_100).unwrap(), || async {
                Ok((keys, Duration::from_secs(60)))
            })
            .await
            .err()
            .expect("an empty subject must be refused");
        assert_eq!(error.0, "Google subject must not be empty");
    }

    #[tokio::test]
    async fn initial_signing_key_failure_preserves_the_dependency_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("security.json");
        std::fs::write(
            &path,
            r#"{"google":{"audience":"https://control.example.test","subjects":[]}}"#,
        )
        .unwrap();
        let mut loader = SecurityLoader::new(path);
        let now = Timestamp::from_second(100).unwrap();
        let error = loader
            .load_with_keys(now, || async {
                Err(SecurityError("fixture initial outage"))
            })
            .await
            .err()
            .unwrap();
        assert_eq!(error.0, "fixture initial outage");
        // Nothing has been installed, so a load made before the next fetch is
        // due is refused too, rather than staged without the identities.
        let error = loader
            .load_with_keys(now, || async { panic!("fetched before the backoff") })
            .await
            .err()
            .unwrap();
        assert_eq!(error.0, "Google signing keys unavailable");
    }

    #[tokio::test]
    async fn failed_key_refresh_never_extends_verified_identity_validity() {
        use tollgate_auth::CredentialVerifier;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("security.json");
        std::fs::write(
            &path,
            r#"{"google":{"audience":"https://control.example.test","subjects":[]}}"#,
        )
        .unwrap();
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/google-tokens.json")).unwrap();
        let keys = serde_json::to_vec(&fixture["jwks"]).unwrap();
        let token = fixture["tokens"]["valid"].as_str().unwrap();
        let now = Timestamp::from_second(1_700_000_100).unwrap();
        let mut loader = SecurityLoader::new(path);
        let loaded = loader
            .load_with_keys(now, || async {
                Ok((keys.clone(), Duration::from_secs(30)))
            })
            .await
            .unwrap()
            .unwrap();
        let security = loader.start(loaded).unwrap();
        let expiry = now.checked_add(SignedDuration::from_secs(30)).unwrap();
        let verified = |loader: &SecurityLoader| {
            let (keys, until) = loader.keys.as_ref().unwrap();
            GoogleVerifier::from_jwks("https://control.example.test", keys, *until)
                .unwrap()
                .verify(token.as_bytes())
                .unwrap()
        };
        assert!(verified(&loader).is_reusable_at(now));
        assert!(!verified(&loader).is_reusable_at(expiry));
        loader.next_key_attempt = tokio::time::Instant::now();
        assert!(
            loader
                .load_with_keys(expiry, || async { Err(SecurityError("fixture outage")) })
                .await
                .unwrap()
                .is_none()
        );
        assert!(!verified(&loader).is_reusable_at(expiry));
        // Corrupt successful responses also preserve the prior validated keys.
        loader.next_key_attempt = tokio::time::Instant::now();
        assert!(
            loader
                .load_with_keys(expiry, || async {
                    Ok((b"{}".to_vec(), Duration::from_secs(3600)))
                })
                .await
                .is_err()
        );
        assert!(!verified(&loader).is_reusable_at(expiry));
        loader.next_key_attempt = tokio::time::Instant::now();
        let loaded = loader
            .load_with_keys(expiry, || async { Ok((keys, Duration::from_secs(60))) })
            .await
            .unwrap()
            .unwrap();
        loader.install(loaded, &security).unwrap();
        assert!(verified(&loader).is_reusable_at(expiry));
        assert!(
            !verified(&loader)
                .is_reusable_at(expiry.checked_add(SignedDuration::from_secs(60)).unwrap())
        );
    }
}

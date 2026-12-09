//! Credentials and validated transport configuration for background HTTP calls.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use reqwest::header::HeaderValue;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tollgate_store::StoreError;
use zeroize::Zeroizing;

/// An asynchronously refreshed identity source, called only by the background
/// transport. HttpStore's request budget includes this call.
#[async_trait]
pub trait BearerProvider: Send + Sync {
    /// The credential to send on the next control-plane call. Called once
    /// per request, inside that request's deadline.
    ///
    /// # Errors
    ///
    /// A [`StoreError`] fails the call as a storage error; the call is never
    /// sent unauthenticated.
    async fn token(&self) -> Result<BearerToken, StoreError>;
}

/// Validated framing with redacted Debug. Raw bytes are wiped when released.
#[derive(Clone)]
pub struct BearerToken(Zeroizing<String>);

impl BearerToken {
    /// Validate a raw token for the `Authorization: Bearer` header.
    ///
    /// # Errors
    ///
    /// [`StoreError`] when the token is empty, longer than 16 KiB less the
    /// `Bearer ` prefix, or contains anything but visible ASCII (no spaces
    /// or control characters).
    pub fn new(token: impl Into<String>) -> Result<Self, StoreError> {
        let token = Zeroizing::new(token.into());
        if token.is_empty()
            || token.len() > 16 * 1024 - 7
            || !token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(StoreError("invalid bearer token framing or length".into()));
        }
        Ok(Self(token))
    }

    pub(crate) fn header(&self) -> HeaderValue {
        // Both the prefix and every token byte were validated at construction.
        let framed = Zeroizing::new(format!("Bearer {}", self.0.as_str()));
        let mut header =
            HeaderValue::from_str(&framed).expect("validated bearer token is a header value");
        header.set_sensitive(true);
        header
    }
}

impl std::fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BearerToken([redacted])")
    }
}

/// A rotatable credential. Replacement is validated before it becomes visible;
/// revocation is explicit and never turns an authenticated call anonymous.
pub struct StaticBearer(ArcSwapOption<BearerToken>);

impl StaticBearer {
    /// A provider that returns `token` until replaced or revoked.
    pub fn new(token: BearerToken) -> Arc<Self> {
        Arc::new(Self(ArcSwapOption::from(Some(Arc::new(token)))))
    }
    /// Rotate to `token`; calls that ask for a credential afterward use it.
    pub fn replace(&self, token: BearerToken) {
        self.0.store(Some(Arc::new(token)));
    }
    /// Withdraw the credential. Later calls fail with a storage error rather
    /// than going out unauthenticated, until [`replace`](Self::replace).
    pub fn revoke(&self) {
        self.0.store(None);
    }
}

#[async_trait]
impl BearerProvider for StaticBearer {
    async fn token(&self) -> Result<BearerToken, StoreError> {
        self.0
            .load_full()
            .map(|token| (*token).clone())
            .ok_or_else(|| StoreError("control-plane credential was revoked".into()))
    }
}

/// A Google Cloud workload uses its attached service account; there is no
/// per-instance secret.
/// The metadata endpoint is fixed, never supplied by an untrusted URL or header.
pub struct GoogleIdentity {
    client: reqwest::Client,
    audience: String,
    cached: tokio::sync::Mutex<Option<(tokio::time::Instant, BearerToken)>>,
}

impl GoogleIdentity {
    /// A provider of Google-signed identity tokens for `audience`, fetched
    /// from the fixed metadata endpoint and cached for 60 seconds. The
    /// server verifies expiry, issuer, audience and subject on every call.
    ///
    /// # Errors
    ///
    /// [`StoreError`] when `audience` is empty or the metadata client cannot
    /// be built.
    pub fn new(audience: impl Into<String>) -> Result<Arc<Self>, StoreError> {
        let audience = audience.into();
        if audience.is_empty() {
            return Err(StoreError(
                "Google identity audience must not be empty".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .use_preconfigured_tls(tls_config(None, None)?)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| StoreError("cannot configure metadata client".into()))?;
        Ok(Arc::new(Self {
            client,
            audience,
            cached: tokio::sync::Mutex::new(None),
        }))
    }
}

#[async_trait]
impl BearerProvider for GoogleIdentity {
    async fn token(&self) -> Result<BearerToken, StoreError> {
        self.token_from("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity", tokio::time::Instant::now).await
    }
}

impl GoogleIdentity {
    // Private test seams exercise the full cache and HTTP protocol against a
    // local metadata fixture. The public provider always selects Google's fixed
    // endpoint and samples time after acquiring the cache guard.
    async fn token_from(
        &self,
        endpoint: &str,
        clock: impl FnOnce() -> tokio::time::Instant,
    ) -> Result<BearerToken, StoreError> {
        let mut cached = self.cached.lock().await;
        let now = clock();
        if let Some((until, token)) = &*cached
            && now < *until
        {
            return Ok(token.clone());
        }
        let mut response = self
            .client
            .get(endpoint)
            .header("Metadata-Flavor", "Google")
            .query(&[("audience", self.audience.as_str()), ("format", "full")])
            .send()
            .await
            .map_err(|_| StoreError("Google metadata identity request failed".into()))?;
        if !response.status().is_success()
            || response
                .headers()
                .get("Metadata-Flavor")
                .is_none_or(|v| v != "Google")
        {
            return Err(StoreError(
                "Google metadata identity request was refused".into(),
            ));
        }
        let mut bytes = Zeroizing::new(Vec::new());
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| StoreError("Google metadata identity response interrupted".into()))?
        {
            if bytes.len() + chunk.len() > 16 * 1024 - 7 {
                return Err(StoreError(
                    "Google metadata identity response too large".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let token = BearerToken::new(
            std::str::from_utf8(&bytes)
                .map_err(|_| StoreError("invalid metadata identity encoding".into()))?
                .to_owned(),
        )?;
        // Metadata issues a current token (~1h validity); retaining it for 60s
        // limits refresh traffic. The server independently verifies expiration,
        // issuer, audience and its current subject allowlist on every request.
        *cached = Some((now + Duration::from_secs(60), token.clone()));
        Ok(token)
    }
}

/// Authentication and TLS settings for HttpStore. A custom CA replaces public
/// roots. Identity PEM contains the certificate chain and private key.
///
/// [`Default`] gives a two-second connect timeout, a ten-second request
/// timeout, public roots, no client certificate and no bearer, which
/// tollgate-server refuses. Every rule is checked when the client is built,
/// by [`HttpStore::with_config`](crate::HttpStore::with_config) and
/// [`HttpStore::reconfigure`](crate::HttpStore::reconfigure).
pub struct HttpStoreConfig {
    /// Bound on establishing one connection to the server.
    /// Too short fails calls across a slow network path; too long lets an
    /// unreachable server consume most of `request_timeout`. Must be
    /// positive and representable.
    pub connect_timeout: Duration,
    /// Bound on one whole call: obtaining the bearer credential, connecting,
    /// sending, and reading the response body. Background components apply
    /// their own per-call timeouts as well (`store_call_timeout`,
    /// `ingest_timeout`, `fetch_timeout`), and the shorter bound wins. Set it
    /// above the server's slowest legitimate answer, a full ingest batch or
    /// catalogue page included; too short turns slow answers into retried
    /// storage errors. Must be positive and representable.
    pub request_timeout: Duration,
    /// PEM bundle of CA certificates that replace the public roots for
    /// verifying the server. Must contain at least one certificate; not
    /// allowed with plaintext `http`.
    pub root_ca_pem: Option<Vec<u8>>,
    /// PEM certificate chain and private key presenting this instance's
    /// client certificate for mutual TLS. Wiped from memory when dropped;
    /// not allowed with plaintext `http`.
    pub identity_pem: Option<Zeroizing<Vec<u8>>>,
    /// Source of the bearer credential sent on every call. `None` sends no
    /// `Authorization` header.
    pub bearer: Option<Arc<dyn BearerProvider>>,
}

impl Default for HttpStoreConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(2),
            request_timeout: Duration::from_secs(10),
            root_ca_pem: None,
            identity_pem: None,
            bearer: None,
        }
    }
}

/// The rustls configuration every control-plane HTTP client is built with
/// (#195).
///
/// The crypto provider is aws-lc-rs, chosen here rather than read from a
/// process-wide default, so an embedder's own TLS setup can neither change nor
/// be changed by it. aws-lc-rs negotiates the hybrid post-quantum key exchange
/// X25519MLKEM768 with any peer that offers it, and classical groups with any
/// that does not. Servers are verified against `root_ca_pem` when given, and
/// otherwise against the Mozilla roots in `webpki-roots`. `identity_pem`, one
/// PEM holding the client's certificate chain and private key, authenticates
/// this client to a server that asks. TLS 1.2 and 1.3 only, HTTP/1.1 only: the
/// clients are built without HTTP/2, and reqwest leaves ALPN to a
/// preconfigured configuration.
///
/// # Errors
///
/// [`StoreError`] for CA PEM that is malformed, holds no certificate, or holds
/// an unusable one, and for an identity PEM without a usable certificate chain
/// and matching key. The error never contains key material.
fn tls_config(
    root_ca_pem: Option<&[u8]>,
    identity_pem: Option<&[u8]>,
) -> Result<rustls::ClientConfig, StoreError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    match root_ca_pem {
        Some(pem) => {
            let certificates: Vec<_> = CertificateDer::pem_slice_iter(pem)
                .collect::<Result<_, _>>()
                .map_err(|_| StoreError("invalid control-plane CA PEM".into()))?;
            if certificates.is_empty() {
                return Err(StoreError("control-plane CA PEM is empty".into()));
            }
            for certificate in certificates {
                roots
                    .add(certificate)
                    .map_err(|_| StoreError("invalid control-plane CA PEM".into()))?;
            }
        }
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| StoreError("no safe TLS protocol version".into()))?
        .with_root_certificates(roots);
    let mut config = match identity_pem {
        Some(pem) => {
            let invalid = || StoreError("invalid control-plane identity PEM".into());
            let chain: Vec<_> = CertificateDer::pem_slice_iter(pem)
                .collect::<Result<_, _>>()
                .map_err(|_| invalid())?;
            if chain.is_empty() {
                return Err(invalid());
            }
            let key = PrivateKeyDer::from_pem_slice(pem).map_err(|_| invalid())?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|_| invalid())?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

pub(crate) fn client(
    base: &str,
    config: &HttpStoreConfig,
) -> Result<(String, reqwest::Client), StoreError> {
    let url =
        reqwest::Url::parse(base).map_err(|_| StoreError("invalid control-plane URL".into()))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(StoreError(
            "control-plane URL must be HTTP(S), with no userinfo, query or fragment".into(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| StoreError("control-plane URL needs a host".into()))?;
    let localhost = host == "localhost";
    let loopback = localhost
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| match ip {
                IpAddr::V4(ip) => ip.is_loopback(),
                IpAddr::V6(ip) => {
                    ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
                }
            });
    if url.scheme() == "http"
        && (!loopback || config.identity_pem.is_some() || config.root_ca_pem.is_some())
    {
        return Err(StoreError(
            "plaintext is allowed only on loopback without TLS configuration".into(),
        ));
    }
    for duration in [config.connect_timeout, config.request_timeout] {
        if duration.is_zero() || std::time::Instant::now().checked_add(duration).is_none() {
            return Err(StoreError(
                "HTTP deadlines must be positive and representable".into(),
            ));
        }
    }
    let mut builder = reqwest::Client::builder()
        .use_preconfigured_tls(tls_config(
            config.root_ca_pem.as_deref(),
            config.identity_pem.as_deref().map(|pem| &pem[..]),
        )?)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(config.connect_timeout)
        .timeout(config.request_timeout);
    // Pin the special loopback name. Trusting its spelling while letting DNS
    // choose the address could transmit a credential to a remote plaintext peer.
    if localhost {
        builder = builder.resolve(
            "localhost",
            SocketAddr::from(([127, 0, 0, 1], url.port_or_known_default().unwrap_or(80))),
        );
    }
    Ok((
        url.as_str().trim_end_matches('/').to_owned(),
        builder
            .build()
            .map_err(|_| StoreError("invalid HTTP/TLS client configuration".into()))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Complete a TLS handshake in memory between `client` and `server`, and
    /// return the key-exchange group they agreed.
    fn handshake(client: rustls::ClientConfig, server: rustls::ServerConfig) -> rustls::NamedGroup {
        let mut client = rustls::ClientConnection::new(
            Arc::new(client),
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = rustls::ServerConnection::new(Arc::new(server)).unwrap();
        for _ in 0..16 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
            let mut wire = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut wire).unwrap();
            }
            let mut read = &wire[..];
            while !read.is_empty() {
                server.read_tls(&mut read).unwrap();
                server.process_new_packets().unwrap();
            }
            let mut wire = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut wire).unwrap();
            }
            let mut read = &wire[..];
            while !read.is_empty() {
                client.read_tls(&mut read).unwrap();
                client.process_new_packets().unwrap();
            }
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        client.negotiated_key_exchange_group().unwrap().name()
    }

    /// The control-plane client offers the hybrid post-quantum key exchange
    /// and gets it from a server that supports it, still connects to one that
    /// offers only a classical group, and refuses CA and identity PEM it
    /// cannot use (#195).
    #[test]
    fn the_client_negotiates_post_quantum_key_exchange_and_still_reaches_classical_servers() {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let ca = certificate.cert.pem();
        let server = |provider: rustls::crypto::CryptoProvider| {
            rustls::ServerConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![certificate.cert.der().clone()],
                    PrivateKeyDer::from_pem_slice(
                        certificate.signing_key.serialize_pem().as_bytes(),
                    )
                    .unwrap(),
                )
                .unwrap()
        };
        let client = || tls_config(Some(ca.as_bytes()), None).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider;
        assert_eq!(
            handshake(client(), server(provider())),
            rustls::NamedGroup::X25519MLKEM768
        );
        let classical = rustls::crypto::CryptoProvider {
            kx_groups: vec![rustls::crypto::aws_lc_rs::kx_group::X25519],
            ..provider()
        };
        assert_eq!(
            handshake(client(), server(classical)),
            rustls::NamedGroup::X25519
        );

        let refused =
            |ca: Option<&[u8]>, identity: Option<&[u8]>| tls_config(ca, identity).unwrap_err().0;
        assert_eq!(refused(Some(b""), None), "control-plane CA PEM is empty");
        assert_eq!(
            refused(None, Some(ca.as_bytes())),
            "invalid control-plane identity PEM",
            "a certificate without its key"
        );
        let mut identity = ca.clone();
        identity.push_str(&certificate.signing_key.serialize_pem());
        assert!(tls_config(None, Some(identity.as_bytes())).is_ok());
    }

    #[test]
    fn client_validation_rejects_each_unsafe_url_component_independently() {
        for url in [
            "https://user@example.com",
            "https://:password@example.com",
            "https://example.com?query",
            "https://example.com#fragment",
            "http://example.com",
            "http://[2001:db8::1]",
            "http://[::ffff:192.0.2.1]",
        ] {
            assert!(client(url, &HttpStoreConfig::default()).is_err(), "{url}");
        }
        for url in [
            "http://localhost",
            "http://127.0.0.2",
            "http://[::1]",
            "http://[::ffff:127.0.0.1]",
        ] {
            assert!(client(url, &HttpStoreConfig::default()).is_ok(), "{url}");
            for (root, identity) in [(true, false), (false, true), (true, true)] {
                let config = HttpStoreConfig {
                    root_ca_pem: root.then(Vec::new),
                    identity_pem: identity.then(|| Zeroizing::new(Vec::new())),
                    ..Default::default()
                };
                let error = client(url, &config).err().unwrap();
                assert_eq!(
                    error.0,
                    "plaintext is allowed only on loopback without TLS configuration"
                );
            }
        }
    }

    struct Metadata {
        endpoint: String,
        response: Arc<std::sync::Mutex<Vec<u8>>>,
        requests: tokio::sync::mpsc::UnboundedReceiver<String>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Drop for Metadata {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    impl Metadata {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!(
                "http://{}/computeMetadata/v1/instance/service-accounts/default/identity",
                listener.local_addr().unwrap()
            );
            let response = Arc::new(std::sync::Mutex::new(Vec::new()));
            let replies = response.clone();
            let (requests, received) = tokio::sync::mpsc::unbounded_channel();
            let task = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        if stream.read(&mut byte).await.unwrap() == 0 {
                            break;
                        }
                        request.extend_from_slice(&byte);
                    }
                    requests.send(String::from_utf8(request).unwrap()).unwrap();
                    let reply = replies.lock().unwrap().clone();
                    // A size-limit refusal may close before the fixture has
                    // finished writing its intentionally oversized response.
                    if stream.write_all(&reply).await.is_err() {
                        continue;
                    }
                }
            });
            Self {
                endpoint,
                response,
                requests: received,
                task,
            }
        }
        fn reply(&self, status: u16, flavor: Option<&str>, body: &[u8]) {
            let mut reply = format!(
                "HTTP/1.1 {status} Fixture\r\nConnection: close\r\nContent-Length: {}\r\n",
                body.len()
            );
            if let Some(flavor) = flavor {
                reply.push_str(&format!("Metadata-Flavor: {flavor}\r\n"));
            }
            reply.push_str("\r\n");
            let mut bytes = reply.into_bytes();
            bytes.extend_from_slice(body);
            *self.response.lock().unwrap() = bytes;
        }
    }

    #[tokio::test]
    async fn google_metadata_cache_refreshes_at_its_exact_deadline_and_never_caches_failure() {
        assert!(GoogleIdentity::new("").is_err());
        let provider = GoogleIdentity::new("https://control.example.test").unwrap();
        let mut server = Metadata::start().await;
        server.reply(200, Some("Google"), b"fixture-token-one");
        let now = tokio::time::Instant::now();
        let first = provider.token_from(&server.endpoint, || now).await.unwrap();
        assert_eq!(first.header(), "Bearer fixture-token-one");
        let request = server.requests.recv().await.unwrap();
        let path = request
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        let url = reqwest::Url::parse(&format!("http://metadata.fixture{path}")).unwrap();
        assert_eq!(
            url.path(),
            "/computeMetadata/v1/instance/service-accounts/default/identity"
        );
        assert_eq!(
            url.query_pairs()
                .collect::<std::collections::HashMap<_, _>>()
                .get("audience")
                .unwrap(),
            "https://control.example.test"
        );
        assert_eq!(
            url.query_pairs()
                .collect::<std::collections::HashMap<_, _>>()
                .get("format")
                .unwrap(),
            "full"
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("metadata-flavor: google\r\n")
        );
        server.reply(503, Some("Google"), b"unavailable");
        let cached = provider
            .token_from(&server.endpoint, || now + Duration::from_secs(59))
            .await
            .unwrap();
        assert_eq!(cached.header(), first.header());
        assert!(server.requests.try_recv().is_err());
        assert!(
            provider
                .token_from(&server.endpoint, || now + Duration::from_secs(60))
                .await
                .is_err()
        );
        server.requests.recv().await.unwrap();
        server.reply(200, Some("Google"), b"fixture-token-two");
        let replacement = provider
            .token_from(&server.endpoint, || now + Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(replacement.header(), "Bearer fixture-token-two");
        server.requests.recv().await.unwrap();
        assert!(server.requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn metadata_requires_success_google_provenance_and_a_complete_bounded_token() {
        let server = Metadata::start().await;
        for (status, flavor, body, accepted) in [
            (200, Some("Google"), vec![b'a'; 16377], true),
            (200, Some("Google"), vec![b'a'; 16378], false),
            (200, Some("Google"), vec![b'a'; 32768], false),
            (200, Some("Google"), vec![], false),
            (200, Some("Google"), vec![0xff], false),
            (200, Some("Google"), b"token\n".to_vec(), false),
            (200, Some("Impostor"), b"token".to_vec(), false),
            (200, None, b"token".to_vec(), false),
            (503, Some("Google"), b"token".to_vec(), false),
            (302, Some("Google"), b"token".to_vec(), false),
        ] {
            server.reply(status, flavor, &body);
            let provider = GoogleIdentity::new("fixture-audience").unwrap();
            let result = provider
                .token_from(&server.endpoint, tokio::time::Instant::now)
                .await;
            assert_eq!(
                result.is_ok(),
                accepted,
                "status={status} flavor={flavor:?} length={}",
                body.len()
            );
            if body.len() > 16377 {
                assert_eq!(
                    result.unwrap_err().0,
                    "Google metadata identity response too large"
                );
            }
        }
        *server.response.lock().unwrap() = b"HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: 100\r\nConnection: close\r\n\r\ntruncated".to_vec();
        let provider = GoogleIdentity::new("fixture-audience").unwrap();
        assert!(
            provider
                .token_from(&server.endpoint, tokio::time::Instant::now)
                .await
                .is_err()
        );
    }

    #[test]
    fn bearer_framing_is_bounded_sensitive_and_redacted() {
        for invalid in ["", "one two", "one\ttwo", "one\ntwo", "\u{7f}"] {
            assert!(BearerToken::new(invalid).is_err());
        }
        assert!(BearerToken::new("x".repeat(16378)).is_err());
        let token = BearerToken::new("x".repeat(16377)).unwrap();
        assert_eq!(token.header().as_bytes().len(), 16384);
        assert!(token.header().is_sensitive());
        assert_eq!(format!("{token:?}"), "BearerToken([redacted])");
    }
}

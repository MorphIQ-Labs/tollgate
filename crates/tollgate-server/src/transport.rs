//! TLS is owned by the listener. HTTP headers cannot manufacture a peer identity.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::connect_info::Connected;
use axum::serve::{IncomingStream, Listener};
use jiff::Timestamp;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime, pem::PemObject};
use rustls::server::danger::ClientCertVerifier;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_rustls::{TlsAcceptor, server::TlsStream};

use crate::security::{SecurityError, ServerSecurity};

/// Parsed and validated before binding or atomic replacement. Private keys are
/// never rendered in diagnostics. Optional client authentication permits bearer
/// users and unauthenticated health probes on the same encrypted listener.
#[derive(Clone)]
pub struct TlsConfig {
    config: Arc<rustls::ServerConfig>,
    verifier: Option<Arc<dyn ClientCertVerifier>>,
    handshake_timeout: Duration,
    max_handshakes: NonZeroUsize,
}

impl TlsConfig {
    /// Builds a server configuration from the PEM certificate chain, its PEM
    /// private key and, optionally, a PEM bundle of client CAs.
    ///
    /// The server uses rustls's safe default protocol versions and offers
    /// only HTTP/1.1. It accepts no 0-RTT data and does not resume sessions.
    /// With a client CA, the handshake requests a client certificate and
    /// verifies any that is presented, but does not require one, so bearer
    /// callers and probes share the listener. A verified certificate grants
    /// nothing until its leaf fingerprint is mapped to an identity with
    /// [`SecurityPolicy::with_certificate`](crate::security::SecurityPolicy::with_certificate).
    ///
    /// Handshake limits default to five seconds and 128 pending handshakes;
    /// see [`with_handshake_limits`](Self::with_handshake_limits).
    ///
    /// # Errors
    ///
    /// Returns a [`SecurityError`] for empty or malformed PEM, an invalid
    /// client CA, or a private key that does not match the certificate. The
    /// error never contains key material.
    pub fn from_pem(
        certificates: &[u8],
        private_key: &[u8],
        client_ca: Option<&[u8]>,
    ) -> Result<Self, SecurityError> {
        let certificates = parse_certificates(certificates)?;
        let private_key = PrivateKeyDer::from_pem_slice(private_key)
            .map_err(|_| SecurityError("invalid TLS private key PEM"))?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = client_ca
            .map(|pem| {
                let mut roots = rustls::RootCertStore::empty();
                for certificate in parse_certificates(pem)? {
                    roots
                        .add(certificate)
                        .map_err(|_| SecurityError("invalid client CA certificate"))?;
                }
                rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    Arc::clone(&provider),
                )
                .allow_unauthenticated()
                .build()
                .map_err(|_| SecurityError("invalid client CA configuration"))
            })
            .transpose()?;
        let builder = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| SecurityError("no safe TLS protocol version"))?;
        let builder = match &verifier {
            Some(verifier) => builder.with_client_cert_verifier(Arc::clone(verifier)),
            None => builder.with_no_client_auth(),
        };
        let mut config = builder
            .with_single_cert(certificates, private_key)
            .map_err(|_| SecurityError("TLS certificate and private key do not match"))?;
        // HTTP/1.1 matches the current control-plane server. No 0-RTT replay of
        // a non-idempotent deposit; session resumption is not enabled.
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        config.max_early_data_size = 0;
        config.send_tls13_tickets = 0;
        config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        Ok(Self {
            config: Arc::new(config),
            verifier,
            handshake_timeout: Duration::from_secs(5),
            max_handshakes: NonZeroUsize::new(128).expect("128 is nonzero"),
        })
    }

    /// A configurable connection-burst budget, independent of accounts or body
    /// sizes. Excess connections wait in the OS backlog rather than spawning
    /// unbounded handshake tasks. Each task has its own deadline.
    pub fn with_handshake_limits(
        mut self,
        timeout: Duration,
        max_pending: NonZeroUsize,
    ) -> Result<Self, SecurityError> {
        if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
            return Err(SecurityError(
                "TLS handshake timeout must be positive and representable",
            ));
        }
        self.handshake_timeout = timeout;
        self.max_handshakes = max_pending;
        Ok(self)
    }

    pub(crate) fn verifies_clients(&self) -> bool {
        self.verifier.is_some()
    }

    pub(crate) fn verify(
        &self,
        chain: &[CertificateDer<'static>],
        now: Timestamp,
    ) -> Result<(), SecurityError> {
        let verifier = self
            .verifier
            .as_ref()
            .ok_or(SecurityError("client CA is not configured"))?;
        let (leaf, intermediates) = chain
            .split_first()
            .ok_or(SecurityError("missing client certificate"))?;
        let seconds = u64::try_from(now.as_second())
            .map_err(|_| SecurityError("invalid certificate verification time"))?;
        verifier
            .verify_client_cert(
                leaf,
                intermediates,
                UnixTime::since_unix_epoch(Duration::from_secs(seconds)),
            )
            .map_err(|_| SecurityError("client certificate no longer valid"))?;
        Ok(())
    }
}

/// The rustls configuration the server's own outbound HTTPS client uses
/// (#195): aws-lc-rs, chosen explicitly as the listener's is, so no
/// process-wide default provider is read; the Mozilla roots in
/// `webpki-roots`; no client certificate; HTTP/1.1 only, since reqwest leaves
/// ALPN to a preconfigured configuration.
pub(crate) fn client_tls_config() -> Result<rustls::ClientConfig, SecurityError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| SecurityError("no safe TLS protocol version"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

pub(crate) fn parse_certificates(
    pem: &[u8],
) -> Result<Vec<CertificateDer<'static>>, SecurityError> {
    let certificates: Vec<_> = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|_| SecurityError("invalid certificate PEM"))?;
    if certificates.is_empty() {
        return Err(SecurityError("certificate PEM is empty"));
    }
    Ok(certificates)
}

/// The SHA-256 fingerprint of a client's DER leaf certificate, given as PEM.
///
/// This is the key [`SecurityPolicy::with_certificate`] maps to an identity;
/// the security manifest derives it from each configured leaf file.
///
/// # Errors
///
/// Returns a [`SecurityError`] unless the PEM holds exactly one certificate.
///
/// [`SecurityPolicy::with_certificate`]: crate::security::SecurityPolicy::with_certificate
pub fn certificate_fingerprint(pem: &[u8]) -> Result<[u8; 32], SecurityError> {
    let certificates = parse_certificates(pem)?;
    if certificates.len() != 1 {
        return Err(SecurityError(
            "identity requires exactly one leaf certificate",
        ));
    }
    Ok(fingerprint(&certificates[0]))
}

pub(crate) fn fingerprint(certificate: &CertificateDer<'_>) -> [u8; 32] {
    Sha256::digest(certificate.as_ref()).into()
}

/// Includes IPv4-mapped loopback addresses; all DNS names are resolved by the
/// caller before the listener is checked. Prefixes such as `localhost.evil`
/// are never trusted.
pub fn is_loopback(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => ip.is_loopback(),
        IpAddr::V6(ip) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
        }
    }
}

#[derive(Clone)]
pub(crate) struct PeerIdentity {
    address: SocketAddr,
    pub certificates: Option<Arc<[CertificateDer<'static>]>>,
}

impl std::fmt::Debug for PeerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerIdentity")
            .field("address", &self.address)
            .field("certificate_present", &self.certificates.is_some())
            .finish()
    }
}

impl Connected<IncomingStream<'_, SecureListener>> for PeerIdentity {
    fn connect_info(stream: IncomingStream<'_, SecureListener>) -> Self {
        stream.remote_addr().clone()
    }
}

pub(crate) trait ServerIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> ServerIo for T {}

pub(crate) struct SecureListener {
    listener: TcpListener,
    security: Arc<ServerSecurity>,
    handshakes: JoinSet<(io::Result<TlsStream<TcpStream>>, SocketAddr)>,
}

impl SecureListener {
    pub fn new(listener: TcpListener, security: Arc<ServerSecurity>) -> io::Result<Self> {
        if !security.encrypted() && !is_loopback(listener.local_addr()?.ip()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "non-loopback listeners require TLS",
            ));
        }
        Ok(Self {
            listener,
            security,
            handshakes: JoinSet::new(),
        })
    }
}

impl Listener for SecureListener {
    type Io = Box<dyn ServerIo>;
    type Addr = PeerIdentity;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let bundle = self.security.current.load_full();
            let capacity = bundle
                .tls
                .as_ref()
                .map_or(1, |tls| tls.max_handshakes.get());
            tokio::select! {
                biased;
                result = self.handshakes.join_next(), if !self.handshakes.is_empty() => {
                    match result {
                        Some(Ok((Ok(stream), address))) => {
                            let certificates = stream.get_ref().1.peer_certificates().map(Arc::from);
                            return (Box::new(stream), PeerIdentity { address, certificates });
                        }
                        Some(Ok((Err(error), address))) => tracing::debug!(%address, %error, "TLS handshake refused"),
                        Some(Err(error)) => tracing::warn!(%error, "TLS handshake task failed"),
                        None => {}
                    }
                }
                accepted = self.listener.accept(), if self.handshakes.len() < capacity => {
                    match accepted {
                        Ok((stream, address)) => match &self.security.current.load_full().tls {
                            None => return (Box::new(stream), PeerIdentity { address, certificates: None }),
                            Some(tls) => {
                                let acceptor = TlsAcceptor::from(Arc::clone(&tls.config));
                                let timeout = tls.handshake_timeout;
                                self.handshakes.spawn(async move {
                                    let result = tokio::time::timeout(timeout, acceptor.accept(stream)).await
                                        .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "TLS handshake deadline")));
                                    (result, address)
                                });
                            }
                        },
                        Err(error) => {
                            tracing::warn!(%error, "control-plane accept failed");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(PeerIdentity {
            address: self.listener.local_addr()?,
            certificates: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::SecurityPolicy;

    /// An identity is pinned by this fingerprint, so it must be SHA-256 of the
    /// DER bytes and nothing else. FIPS 180-4's "abc" vector (#176).
    #[test]
    fn a_certificate_fingerprint_is_the_sha256_of_its_der() {
        let expected: [u8; 32] = [
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ];
        assert_eq!(fingerprint(&CertificateDer::from(&b"abc"[..])), expected);
    }

    /// Complete a TLS handshake in memory between `client` and `server`, and
    /// return the key-exchange group they agreed.
    pub(crate) fn handshake(
        client: rustls::ClientConfig,
        server: Arc<rustls::ServerConfig>,
    ) -> rustls::NamedGroup {
        let mut client = rustls::ClientConnection::new(
            Arc::new(client),
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = rustls::ServerConnection::new(server).unwrap();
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
        let group = server.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(
            group,
            client.negotiated_key_exchange_group().unwrap().name()
        );
        group
    }

    /// The listener negotiates the hybrid post-quantum key exchange with a
    /// client that offers it, and still serves one that offers only a
    /// classical group (#195).
    #[test]
    fn the_listener_negotiates_post_quantum_key_exchange_and_still_serves_classical_clients() {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let tls = TlsConfig::from_pem(
            certificate.cert.pem().as_bytes(),
            certificate.signing_key.serialize_pem().as_bytes(),
            None,
        )
        .unwrap();
        let client = |provider: rustls::crypto::CryptoProvider| {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(certificate.cert.der().clone()).unwrap();
            rustls::ClientConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth()
        };
        let provider = rustls::crypto::aws_lc_rs::default_provider;
        assert_eq!(
            handshake(client(provider()), Arc::clone(&tls.config)),
            rustls::NamedGroup::X25519MLKEM768
        );
        let classical = rustls::crypto::CryptoProvider {
            kx_groups: vec![rustls::crypto::aws_lc_rs::kx_group::X25519],
            ..provider()
        };
        assert_eq!(
            handshake(client(classical), Arc::clone(&tls.config)),
            rustls::NamedGroup::X25519
        );
    }

    fn security(timeout: Duration, capacity: usize) -> Arc<ServerSecurity> {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let tls = TlsConfig::from_pem(
            certificate.cert.pem().as_bytes(),
            certificate.signing_key.serialize_pem().as_bytes(),
            None,
        )
        .unwrap()
        .with_handshake_limits(timeout, NonZeroUsize::new(capacity).unwrap())
        .unwrap();
        ServerSecurity::new(SecurityPolicy::new(), Some(tls)).unwrap()
    }

    /// A failing `accept` is reported and retried behind a pause, and never
    /// surfaces as a connection. A socket that is not listening fails every
    /// call, which is the shape of a persistent fault such as descriptor
    /// exhaustion.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failing_accept_backs_off_and_yields_no_connection() {
        use std::io::Write;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing_subscriber::layer::SubscriberExt;

        struct Failures(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Failures {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if *event.metadata().level() == tracing::Level::WARN {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        let failures = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(Failures(Arc::clone(&failures))),
        );

        let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let connected = std::net::TcpStream::connect(peer.local_addr().unwrap()).unwrap();
        // Pending data makes the descriptor readable, so `accept` is attempted.
        peer.accept().unwrap().0.write_all(b"x").unwrap();
        connected.set_nonblocking(true).unwrap();
        let socket = std::net::TcpListener::from(std::os::fd::OwnedFd::from(connected));
        let mut listener = SecureListener::new(
            TcpListener::from_std(socket).unwrap(),
            ServerSecurity::new(SecurityPolicy::new(), None).unwrap(),
        )
        .unwrap();

        let began = tokio::time::Instant::now();
        assert!(
            tokio::time::timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err(),
            "a failed accept is never handed to the server"
        );
        let seen = failures.load(Ordering::SeqCst) as u128;
        let at_most = began.elapsed().as_millis() / 100 + 1;
        assert!(
            (2..=at_most).contains(&seen),
            "retried, at most once per 100 ms: {seen} of {at_most}"
        );
    }

    #[tokio::test]
    async fn pending_tls_handshakes_are_bounded_expire_and_drop_with_the_listener() {
        use tokio::io::AsyncReadExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut listener =
            SecureListener::new(listener, security(Duration::from_millis(50), 2)).unwrap();
        let mut first = TcpStream::connect(address).await.unwrap();
        let mut second = TcpStream::connect(address).await.unwrap();
        let mut queued = TcpStream::connect(address).await.unwrap();
        // No peer sends a ClientHello, so accept remains pending. Cancellation
        // of accept retains its bounded tasks for the next call.
        assert!(
            tokio::time::timeout(Duration::from_millis(10), listener.accept())
                .await
                .is_err()
        );
        assert_eq!(listener.handshakes.len(), 2);
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), first.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), second.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), listener.accept())
                .await
                .is_err()
        );
        assert_eq!(listener.handshakes.len(), 1);
        drop(listener);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), queued.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}

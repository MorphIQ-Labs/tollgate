use std::sync::Arc;

use axum::extract::{
    ConnectInfo,
    connect_info::{Connected, MockConnectInfo},
};
use axum::http::{HeaderMap, header, request::Parts};
use jiff::Timestamp;
use tollgate_auth::{CredentialVerifier, SessionCredential};
use tollgate_core::{DenyReason, Principal};

use crate::Rejection;

/// Locally verifies HTTP identity before any body is consumed.
///
/// This is a trusted application seam: no I/O, blocking lock, or asynchronous
/// credential lookup belongs here. Return verified identity, not authority;
/// Tollgate checks current account policy for every request.
pub trait RequestAuthenticator: Send + Sync + 'static {
    /// Verify the request at the supplied policy instant.
    fn authenticate(&self, parts: &Parts, now: Timestamp) -> Result<Principal, Rejection>;
}

/// The credential a request presents: that of its one `Authorization` header,
/// under the `Bearer` scheme in any case. Several headers present none, because
/// a proxy and this process could each read a different one (INVARIANTS.md 46).
fn bearer_credential(headers: &HeaderMap) -> Option<&[u8]> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let (scheme, credential) = value.as_bytes().split_first_chunk::<7>()?;
    scheme
        .eq_ignore_ascii_case(b"Bearer ")
        .then_some(credential)
}

/// Per-connection credential evidence. Install with Axum's ConnectInfo service.
///
/// A fresh accepted connection gets a fresh cache. Clones share only that
/// connection's evidence; never install one global value for all connections.
#[derive(Clone, Default)]
pub struct TollgateConnection {
    session: SessionCredential,
}

impl Connected<axum::serve::IncomingStream<'_, tokio::net::TcpListener>> for TollgateConnection {
    fn connect_info(_stream: axum::serve::IncomingStream<'_, tokio::net::TcpListener>) -> Self {
        Self::default()
    }
}

/// Bearer credential verification through the existing session cache.
pub struct BearerAuth<V: ?Sized> {
    verifier: Arc<V>,
}

impl<V: CredentialVerifier + Send + Sync + ?Sized + 'static> BearerAuth<V> {
    /// Use a local verifier such as HmacRegistry or the managed KeyVerifier.
    #[must_use]
    pub fn new(verifier: Arc<V>) -> Self {
        Self { verifier }
    }
}

impl<V: CredentialVerifier + Send + Sync + ?Sized + 'static> RequestAuthenticator
    for BearerAuth<V>
{
    fn authenticate(&self, parts: &Parts, now: Timestamp) -> Result<Principal, Rejection> {
        let connection = parts
            .extensions
            .get::<ConnectInfo<TollgateConnection>>()
            .map(|info| &info.0)
            // Match Axum's ConnectInfo extractor: real connection data wins;
            // MockConnectInfo is the supported in-process test fallback.
            .or_else(|| {
                parts
                    .extensions
                    .get::<MockConnectInfo<TollgateConnection>>()
                    .map(|info| &info.0)
            })
            .ok_or(Rejection::MissingConnection)?;
        connection
            .session
            .authenticate(
                bearer_credential(&parts.headers),
                self.verifier.as_ref(),
                now,
            )
            .ok_or(Rejection::Denied(DenyReason::UnknownPrincipal))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use proptest::prelude::*;

    fn headers(values: &[Vec<u8>]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(
                header::AUTHORIZATION,
                HeaderValue::from_bytes(value).unwrap(),
            );
        }
        headers
    }

    /// Bytes a header value may carry.
    fn value() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(prop_oneof![Just(b'\t'), 0x20_u8..0x7f, 0x80_u8..], 0..24)
    }

    proptest! {
        /// Any spelling of the scheme presents exactly the bytes after it.
        #[test]
        fn the_scheme_is_read_in_any_case(
            upper in proptest::collection::vec(any::<bool>(), 6),
            token in "[!-~]{1,32}",
        ) {
            let scheme: String = "bearer"
                .chars()
                .zip(upper)
                .map(|(c, up)| if up { c.to_ascii_uppercase() } else { c })
                .collect();
            let headers = headers(&[format!("{scheme} {token}").into_bytes()]);
            prop_assert_eq!(bearer_credential(&headers), Some(token.as_bytes()));
        }

        /// Another scheme, or none, presents nothing.
        #[test]
        fn anything_else_presents_no_credential(value in value()) {
            prop_assume!(
                value.len() < 7 || !value[..7].eq_ignore_ascii_case(b"bearer ")
            );
            let headers = headers(&[value]);
            prop_assert_eq!(bearer_credential(&headers), None);
        }

        /// More than one header presents nothing, whatever they say and in
        /// whatever order.
        #[test]
        fn several_headers_present_no_credential(
            mut values in proptest::collection::vec(value(), 1..4),
            token in "[!-~]{1,32}",
            at in any::<proptest::sample::Index>(),
        ) {
            let position = at.index(values.len() + 1);
            values.insert(position, format!("Bearer {token}").into_bytes());
            let headers = headers(&values);
            prop_assert_eq!(bearer_credential(&headers), None);
        }
    }

    #[test]
    fn a_request_without_the_header_presents_no_credential() {
        assert_eq!(bearer_credential(&HeaderMap::new()), None);
    }
}

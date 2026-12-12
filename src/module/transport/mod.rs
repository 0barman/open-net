//! Native WebSocket transport with explicitly configured trust and routing.

pub(crate) mod failure;

use crate::error::NetError;
use crate::module::transport::failure::{ConnectStage, ConnectionFailure};
use crate::ws::{HandshakeDiagnostic, HandshakeDiagnosticKind, HandshakeDiagnosticOptions};
#[cfg(test)]
use std::{collections::VecDeque, future::Future, net::SocketAddr, time::Duration};
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Error as WsError;

pub(crate) mod compiled_network_config;
#[cfg(test)]
mod diagnostic_tests;
mod proxy;
#[cfg(test)]
mod proxy_tests;
pub(crate) mod stream;
#[cfg(test)]
mod tcp_race_tests;
#[cfg(test)]
mod tests;

pub(crate) use stream::{proxy_tls_io, tcp_ref, NativeWebSocketStream};

#[cfg(test)]
pub(crate) fn test_proxy_tls_error(error: std::io::Error) -> std::io::Error {
    stream::mark_proxy_tls_error(error)
}

/// Preserve a TLS alert's origin after the WebSocket handshake, too.
pub(crate) fn tls_error_stage(error: &std::io::Error) -> Option<crate::error::ErrorStage> {
    if proxy_tls_io(error).is_some() {
        Some(crate::error::ErrorStage::ProxyTls)
    } else if error
        .get_ref()
        .is_some_and(|source| source.is::<rustls::Error>())
    {
        Some(crate::error::ErrorStage::Tls)
    } else {
        None
    }
}

#[derive(Debug)]
pub(crate) struct TransportFailure {
    pub(crate) failure: ConnectionFailure,
    pub(crate) diagnostic: Option<HandshakeDiagnostic>,
}

impl TransportFailure {
    pub(crate) fn io(
        error: std::io::Error,
        stage: ConnectStage,
        options: Option<&HandshakeDiagnosticOptions>,
    ) -> Self {
        let kind = error.kind();
        Self {
            failure: failure(NetError::from(error), stage, true),
            diagnostic: options
                .map(|_| HandshakeDiagnostic::new(HandshakeDiagnosticKind::Io(kind))),
        }
    }

    pub(crate) fn with_options(
        failure: ConnectionFailure,
        options: Option<&HandshakeDiagnosticOptions>,
    ) -> Self {
        Self {
            diagnostic: options.map(|_| HandshakeDiagnostic::from_failure(failure.clone())),
            failure,
        }
    }
}

impl From<ConnectionFailure> for TransportFailure {
    fn from(failure: ConnectionFailure) -> Self {
        Self {
            failure,
            diagnostic: None,
        }
    }
}

fn classify_tls_io_with_diagnostics(
    error: std::io::Error,
    stage: ConnectStage,
    options: Option<&HandshakeDiagnosticOptions>,
) -> TransportFailure {
    let diagnostic = options.map(|_| HandshakeDiagnostic::new(tls_io_kind(&error, stage)));
    TransportFailure {
        failure: classify_tls_io(error, stage),
        diagnostic,
    }
}

pub(crate) fn classify_upgrade_error_with_diagnostics(
    error: WsError,
    options: Option<&HandshakeDiagnosticOptions>,
) -> TransportFailure {
    // Capture only the bytes Tungstenite already obtained. No additional read
    // or deadline is introduced to collect HTTP error bodies.
    let diagnostic = options.map(|options| match &error {
        WsError::Http(response) => HandshakeDiagnostic::http(
            options,
            response
                .headers()
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes())),
            response.body().as_deref(),
        ),
        WsError::Io(error) => {
            HandshakeDiagnostic::new(tls_io_kind(error, ConnectStage::WebSocketUpgrade))
        }
        WsError::Tls(error) => {
            let kind = match error {
                tokio_tungstenite::tungstenite::error::TlsError::Rustls(error) => {
                    rustls_kind(error)
                }
                _ => HandshakeDiagnosticKind::TlsProtocol,
            };
            HandshakeDiagnostic::new(kind)
        }
        WsError::Capacity(_)
        | WsError::Protocol(_)
        | WsError::Utf8(_)
        | WsError::HttpFormat(_)
        | WsError::AttackAttempt => HandshakeDiagnostic::new(HandshakeDiagnosticKind::Protocol),
        WsError::Url(_) => HandshakeDiagnostic::new(HandshakeDiagnosticKind::Local),
        _ => HandshakeDiagnostic::new(HandshakeDiagnosticKind::Other),
    });
    TransportFailure {
        failure: classify_upgrade_error(error),
        diagnostic,
    }
}

fn tls_io_kind(error: &std::io::Error, stage: ConnectStage) -> HandshakeDiagnosticKind {
    let proxy_error = proxy_tls_io(error);
    let error = proxy_error.unwrap_or(error);
    if let Some(source) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<rustls::Error>())
    {
        rustls_kind(source)
    } else if (proxy_error.is_some() || matches!(stage, ConnectStage::Tls | ConnectStage::ProxyTls))
        && error.kind() == std::io::ErrorKind::InvalidData
    {
        HandshakeDiagnosticKind::TlsProtocol
    } else {
        HandshakeDiagnosticKind::Io(error.kind())
    }
}

fn rustls_kind(error: &rustls::Error) -> HandshakeDiagnosticKind {
    use rustls::AlertDescription;
    match error {
        rustls::Error::InvalidCertificate(_)
        | rustls::Error::InvalidCertRevocationList(_)
        | rustls::Error::NoCertificatesPresented
        | rustls::Error::AlertReceived(
            AlertDescription::NoCertificate
            | AlertDescription::BadCertificate
            | AlertDescription::UnsupportedCertificate
            | AlertDescription::CertificateRevoked
            | AlertDescription::CertificateExpired
            | AlertDescription::CertificateUnknown
            | AlertDescription::UnknownCA
            | AlertDescription::CertificateUnobtainable
            | AlertDescription::BadCertificateStatusResponse
            | AlertDescription::BadCertificateHashValue
            | AlertDescription::CertificateRequired,
        ) => HandshakeDiagnosticKind::TlsCertificate,
        _ => HandshakeDiagnosticKind::TlsProtocol,
    }
}

fn tcp_failure(error: NetError) -> ConnectionFailure {
    let stage = if error.context().stage == Some(crate::error::ErrorStage::Dns) {
        ConnectStage::Dns
    } else {
        ConnectStage::Tcp
    };
    failure(error, stage, true)
}

/// The same resolver/connector path is exercised with injected pending futures
/// in unit tests, so DNS and TCP timeout tests never depend on an external host.
#[cfg(test)]
async fn resolve_and_connect<R, A, C, F, S>(
    resolver: R,
    connector: C,
    deadline: Instant,
) -> Result<S, ConnectionFailure>
where
    R: Future<Output = std::io::Result<A>>,
    A: IntoIterator<Item = SocketAddr>,
    C: FnMut(SocketAddr) -> F,
    F: Future<Output = std::io::Result<S>>,
{
    crate::module::tcp_transport::resolve_and_connect_observed(resolver, connector, deadline,
        #[cfg(feature = "quality-doctor")]
        None,
    ).await.map_err(tcp_failure)
}

fn classify_tls_io(error: std::io::Error, stage: ConnectStage) -> ConnectionFailure {
    let proxy_error = proxy_tls_io(&error);
    let source_error = proxy_error.unwrap_or(&error);
    if source_error
        .get_ref()
        .is_some_and(|source| source.is::<rustls::Error>())
        || ((proxy_error.is_some() || matches!(stage, ConnectStage::Tls | ConnectStage::ProxyTls))
            && error.kind() == std::io::ErrorKind::InvalidData)
    {
        // rustls protocol/certificate alerts can arrive when Upgrade first reads
        // a TLS 1.3 server's rejection of the client's certificate.
        let tls_stage = if proxy_error.is_some() || stage == ConnectStage::ProxyTls {
            ConnectStage::ProxyTls
        } else {
            ConnectStage::Tls
        };
        failure(
            NetError::with_source(crate::error::ErrorKind::Tls, error),
            tls_stage,
            false,
        )
    } else {
        failure(NetError::from(error), stage, true)
    }
}

pub(crate) fn classify_upgrade_error(error: WsError) -> ConnectionFailure {
    let stage = ConnectStage::WebSocketUpgrade;
    match error {
        WsError::Http(response) => {
            let code = response.status().as_u16();
            let retryable = response.status().is_server_error() || code == 408 || code == 429;
            ConnectionFailure::new(
                NetError::from(WsError::Http(response)),
                stage,
                Some(code),
                retryable,
            )
        }
        WsError::Io(error) => classify_tls_io(error, stage),
        error => {
            let retryable = matches!(error, WsError::ConnectionClosed | WsError::AlreadyClosed);
            failure(NetError::from(error), stage, retryable)
        }
    }
}

fn timeout(stage: ConnectStage) -> ConnectionFailure {
    failure(
        NetError::from(crate::error::ErrorKind::TimedOut),
        stage,
        true,
    )
}

fn ensure_deadline(deadline: Instant, stage: ConnectStage) -> Result<(), ConnectionFailure> {
    if Instant::now() >= deadline {
        Err(timeout(stage))
    } else {
        Ok(())
    }
}

fn failure(error: NetError, stage: ConnectStage, retryable: bool) -> ConnectionFailure {
    ConnectionFailure::new(error, stage, None, retryable)
}

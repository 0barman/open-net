//! Direct dial, TLS validation and retry execution.
use crate::error::{ErrorKind, ErrorStage, NetError};
use crate::module::tcp_transport::{self, TcpTarget};
use crate::retry::{RetrySchedule, RetryStopReason};
use crate::retry_core::RetryState;
use crate::tcp::{TcpClient, TcpClientConfig, TcpConnection, TcpDialOptions, TcpEndpoint, TcpHost};
#[cfg(feature = "quality-doctor")]
use crate::{module::quality::QualityProbe, quality::PhaseKind};
use crate::{LogType, Result};
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::Instant;

#[cfg(feature = "tcp-client-tls")]
use crate::{api::tls_config::TlsRole, network::TlsConfig};
#[cfg(feature = "tcp-client-tls")]
use std::sync::{Arc, OnceLock};

impl TcpClientConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        checked_deadline(self.connect_timeout(), "tcp.connect_timeout")?;
        if let Some(keepalive) = self.keepalive() {
            keepalive.validate()?;
        }
        #[cfg(feature = "tcp-client-tls")]
        if self.tls_config().is_some() {
            self.tls.compiled()?;
        }
        Ok(())
    }
}

#[cfg(feature = "tcp-client-tls")]
#[derive(Clone, Default)]
pub(crate) struct ClientTls {
    policy: Option<TlsConfig>,
    compiled: Arc<OnceLock<Arc<rustls::ClientConfig>>>,
}

#[cfg(feature = "tcp-client-tls")]
impl ClientTls {
    pub(crate) fn new(policy: TlsConfig) -> Self {
        Self {
            policy: Some(policy),
            ..Self::default()
        }
    }

    pub(crate) fn policy(&self) -> Option<&TlsConfig> {
        self.policy.as_ref()
    }

    fn compiled(&self) -> Result<Arc<rustls::ClientConfig>> {
        if let Some(compiled) = self.compiled.get() {
            return Ok(compiled.clone());
        }
        let compiled = self
            .policy()
            .unwrap_or(&TlsConfig::default())
            .compile_for(TlsRole::Target)?;
        Ok(self.compiled.get_or_init(|| compiled).clone())
    }
}

#[derive(Clone, Debug)]
pub(crate) enum EndpointAddress {
    Text(String),
    Socket(SocketAddr),
}

impl EndpointAddress {
    pub(crate) fn host_port(&self) -> Result<(TcpHost<'_>, u16)> {
        Ok(match self.target()? {
            TcpTarget::Host(host, port) => {
                (host.parse().map_or(TcpHost::Name(host), TcpHost::Ip), port)
            }
            TcpTarget::Socket(addr) => (TcpHost::Ip(addr.ip()), addr.port()),
        })
    }

    fn target(&self) -> Result<TcpTarget<'_>> {
        let invalid = || NetError::input("tcp.endpoint", "expected host:port or [IPv6]:port");
        let address = match self {
            Self::Socket(address) if address.port() == 0 => return Err(invalid()),
            Self::Socket(address) => return Ok(TcpTarget::Socket(*address)),
            Self::Text(address) => address,
        };
        let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
        let host = if let Some(ip) = host.strip_prefix('[').and_then(|v| v.strip_suffix(']')) {
            // Only scoped literals need a socket route. Keep lookup diagnostics
            // for ordinary textual IP addresses.
            if ip.contains('%') {
                let socket = address
                    .parse::<std::net::SocketAddrV6>()
                    .map_err(|_| invalid())?;
                if socket.port() == 0 {
                    return Err(invalid());
                }
                return Ok(TcpTarget::Socket(SocketAddr::V6(socket)));
            }
            ip.parse::<std::net::Ipv6Addr>().map_err(|_| invalid())?;
            ip
        } else if host.is_empty()
            || host.contains([':', '[', ']', '/', '@', '?', '#'])
            || host.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(invalid());
        } else {
            host
        };
        let port = port
            .parse::<u16>()
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(invalid)?;
        Ok(TcpTarget::Host(host, port))
    }
}

fn checked_deadline(timeout: Duration, field: &'static str) -> Result<Instant> {
    if timeout.is_zero() {
        return Err(NetError::config(field, "must be greater than zero"));
    }
    Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| NetError::config(field, "must fit a monotonic deadline"))
}

pub(crate) async fn connect(
    owner: &TcpClient,
    endpoint: TcpEndpoint,
    options: TcpDialOptions,
) -> Result<TcpConnection> {
    #[cfg(feature = "quality-doctor")]
    let observation = owner.inner.quality.connection();
    let result = match prepare_dial(
        owner,
        endpoint,
        options,
        #[cfg(feature = "quality-doctor")]
        observation.0.clone(),
        #[cfg(feature = "quality-doctor")]
        false,
    ) {
        Ok(dial) => owner.run_io(dial).await.inspect_err(log_dial_failure),
        Err(error) => Err(error),
    };
    #[cfg(feature = "quality-doctor")]
    let result = observation.complete(result, None);
    result
}

/// The managed session owns this future and its socket through DNS, TCP and TLS.
/// Dropping it during shutdown releases the in-progress transport on this task.
pub(super) async fn connect_on_runtime(
    owner: &TcpClient,
    endpoint: TcpEndpoint,
    options: TcpDialOptions,
    #[cfg(feature = "quality-doctor")] quality: Option<QualityProbe>,
) -> Result<TcpConnection> {
    let dial = prepare_dial(
        owner,
        endpoint,
        options,
        #[cfg(feature = "quality-doctor")]
        quality,
        #[cfg(feature = "quality-doctor")]
        true,
    )?;
    dial.await.inspect_err(log_dial_failure)
}

fn log_dial_failure(error: &NetError) {
    crate::log_e!(LogType::TCP; "tcp.connect", "error_kind|error_stage|attempts",
        format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")),
        error.retry_report().map(|report| report.attempts()));
}

fn prepare_dial(
    owner: &TcpClient,
    endpoint: TcpEndpoint,
    options: TcpDialOptions,
    #[cfg(feature = "quality-doctor")] quality: Option<QualityProbe>,
    #[cfg(feature = "quality-doctor")] managed: bool,
) -> Result<impl Future<Output = Result<TcpConnection>> + Send + 'static> {
    #[cfg(feature = "tcp-client-tls")]
    let use_tls = endpoint.server_name.is_some();
    #[cfg(not(feature = "tcp-client-tls"))]
    let use_tls = false;
    crate::log_t!(LogType::TCP; "tcp.connect", "tls|max_attempts|has_total_timeout",
            use_tls, options.retry.max_attempts(), options.total_timeout.is_some());
    let deadline = options
        .total_timeout
        .map(|duration| {
            // Include time waiting to be scheduled, using the same clock as
            // DNS, TLS and retry backoff even if the caller's clock is paused.
            let _runtime = owner.runtime().enter();
            checked_deadline(duration, "tcp.total_timeout")
        })
        .transpose()
        .inspect_err(log_dial_failure)?;
    let client = owner.clone();
    Ok(async move {
        let connection = dial(
            client.config().clone(),
            endpoint,
            options.retry,
            deadline,
            #[cfg(feature = "quality-doctor")]
            quality.as_ref(),
            #[cfg(feature = "quality-doctor")]
            managed,
        )
        .await?;
        #[cfg(feature = "quality-doctor")]
        let _phase = quality
            .as_ref()
            .map(|p| p.phase(PhaseKind::ConnectionAdmission));
        // Raw callers may stop polling once run_io publishes its result.
        client.register_connection(&connection)?;
        crate::log_s!(LogType::TCP; "tcp.connect", "state|tls", "connected", use_tls);
        Ok(connection)
    })
}

async fn dial(
    config: TcpClientConfig,
    endpoint: TcpEndpoint,
    retry: RetrySchedule,
    total: Option<Instant>,
    #[cfg(feature = "quality-doctor")] quality: Option<&QualityProbe>,
    #[cfg(feature = "quality-doctor")] managed: bool,
) -> Result<TcpConnection> {
    let target = endpoint.address.target()?;
    #[cfg(feature = "tcp-client-tls")]
    let tls = endpoint
        .server_name
        .as_ref()
        .map(|name| {
            let server = rustls::pki_types::ServerName::try_from(name.clone()).map_err(|_| {
                NetError::input("tcp.server_name", "expected a TLS server identity")
                    .with_stage(ErrorStage::Tls)
            })?;
            Ok::<_, NetError>((server, config.tls.compiled()?))
        })
        .transpose()?;
    let start = Instant::now();
    let mut attempts = RetryState::new(retry);
    loop {
        let attempt_number = attempts
            .begin_attempt()
            .map_err(|e| NetError::with_source(ErrorKind::Internal, e))?;
        crate::log_s!(LogType::TCP; "tcp.connect.attempt", "attempt", attempt_number);
        // Session attempts are already numbered by the reconnect supervisor.
        #[cfg(feature = "quality-doctor")]
        if let Some(probe) = quality.filter(|_| !managed) {
            probe.attempt(u64::from(attempt_number));
        }
        let attempt = checked_deadline(config.connect_timeout(), "tcp.connect_timeout")?;
        let deadline = total.map_or(attempt, |t| t.min(attempt));
        let outcome = dial_once(
            &config,
            target,
            deadline,
            #[cfg(feature = "tcp-client-tls")]
            tls.as_ref(),
            #[cfg(feature = "quality-doctor")]
            quality,
        )
        .await;
        let error = match outcome {
            Ok(connection) => return Ok(connection),
            Err(error) => error,
        };
        let reason = if !matches!(
            error.kind(),
            ErrorKind::Io | ErrorKind::TimedOut | ErrorKind::Dns
        ) {
            RetryStopReason::NotRetryable
        } else if total.is_some_and(|t| Instant::now() >= t) {
            RetryStopReason::TimedOut
        } else if let Some(delay) = attempts
            .next_delay()
            .map_err(|e| NetError::with_source(ErrorKind::InvalidPolicy, e))?
        {
            let wake = Instant::now().checked_add(delay).ok_or_else(|| {
                NetError::config("tcp.retry", "delay must fit a monotonic deadline")
            })?;
            if total.is_some_and(|t| wake >= t) {
                RetryStopReason::TimedOut
            } else {
                crate::log_s!(LogType::TCP; "tcp.connect.retry", "failed_attempt|delay_ms|error_kind|error_stage",
                    attempt_number, u64::try_from(delay.as_millis()).unwrap_or(u64::MAX), format!("{:?}", error.kind()),
                    error.context().stage.map(|stage| format!("{stage:?}")));
                #[cfg(feature = "quality-doctor")]
                let _phase = quality.map(|p| p.phase(PhaseKind::Backoff));
                tokio::time::sleep_until(wake).await;
                continue;
            }
        } else {
            RetryStopReason::AttemptsExhausted
        };
        attempts.finish(reason);
        let error = if reason == RetryStopReason::TimedOut && total.is_some() {
            let context = error.context().clone();
            NetError::with_source(ErrorKind::DeadlineExceeded, error).with_context(context)
        } else {
            error
        };
        return Err(error.with_retry_report(attempts.report(start.elapsed())));
    }
}

#[cfg(feature = "tcp-client-tls")]
type TlsTarget = (
    rustls::pki_types::ServerName<'static>,
    Arc<rustls::ClientConfig>,
);

async fn dial_once(
    config: &TcpClientConfig,
    target: TcpTarget<'_>,
    deadline: Instant,
    #[cfg(feature = "tcp-client-tls")] tls: Option<&TlsTarget>,
    #[cfg(feature = "quality-doctor")] quality: Option<&QualityProbe>,
) -> Result<TcpConnection> {
    let socket = tcp_transport::connect_tcp(
        target,
        deadline,
        #[cfg(feature = "quality-doctor")]
        quality,
    )
    .await?;
    socket
        .set_nodelay(config.nodelay())
        .map_err(|error| NetError::from(error).with_stage(ErrorStage::Tcp))?;
    if let Some(keepalive) = config.keepalive() {
        if let Err(error) = tcp_transport::keepalive::apply(&socket, keepalive) {
            crate::log_e!(LogType::TCP; "tcp.configure_keepalive", "io_kind", format!("{:?}", error.kind()));
        }
    }
    let local = socket
        .local_addr()
        .map_err(|error| NetError::from(error).with_stage(ErrorStage::Tcp))?;
    let peer = socket
        .peer_addr()
        .map_err(|error| NetError::from(error).with_stage(ErrorStage::Tcp))?;
    #[cfg(feature = "tcp-client-tls")]
    if let Some((name, config)) = tls {
        if Instant::now() >= deadline {
            return Err(NetError::from(ErrorKind::TimedOut).with_stage(ErrorStage::Tls));
        }
        crate::log_s!(LogType::TCP; "tcp.connect.tls", "state", "handshaking");
        #[cfg(feature = "quality-doctor")]
        let _phase = quality.map(|p| p.phase(PhaseKind::Tls));
        let stream = tcp_transport::connect_tls(socket, config.clone(), name.clone(), deadline)
            .await
            .map_err(|_| NetError::from(ErrorKind::TimedOut).with_stage(ErrorStage::Tls))?
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::InvalidData
                    || error.get_ref().is_some_and(|src| src.is::<rustls::Error>())
                {
                    NetError::with_source(ErrorKind::Tls, error).with_stage(ErrorStage::Tls)
                } else {
                    NetError::from(error).with_stage(ErrorStage::Tls)
                }
            })?;
        return Ok(TcpConnection::new(local, peer, stream));
    }
    Ok(TcpConnection::new(local, peer, socket))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv6Addr, SocketAddrV6};

    #[test]
    fn unscoped_text_keeps_the_lookup_path() -> Result<()> {
        for (text, host) in [
            ("localhost:443", "localhost"),
            ("127.0.0.1:443", "127.0.0.1"),
            ("[::1]:443", "::1"),
        ] {
            let endpoint = TcpEndpoint::plain(text);
            if !matches!(endpoint.address.target()?, TcpTarget::Host(name, 443) if name == host) {
                return Err(std::io::Error::other(format!("unexpected route for {text}")).into());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ipv6_preserves_scope_through_the_socket_connector() -> Result<()> {
        let address = SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
            42017,
            0,
            11,
        ));
        for endpoint in [
            TcpEndpoint::from(address),
            TcpEndpoint::plain("[fe80::1%11]:42017"),
            #[cfg(feature = "tcp-client-tls")]
            TcpEndpoint::tls_addr(address, "localhost"),
            #[cfg(feature = "tcp-client-tls")]
            TcpEndpoint::tls("[fe80::1%11]:42017", "localhost"),
        ] {
            let observed = endpoint
                .address
                .target()?
                .connect_with(
                    |candidate| std::future::ready(Ok(candidate)),
                    checked_deadline(Duration::from_secs(5), "tcp.test_deadline")?,
                    #[cfg(feature = "quality-doctor")]
                    None,
                )
                .await?;
            if observed != address {
                return Err(NetError::from(std::io::Error::other(format!(
                    "connector received {observed:?}, expected {address:?}"
                ))));
            }
        }
        Ok(())
    }
}

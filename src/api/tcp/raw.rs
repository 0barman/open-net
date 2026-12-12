//! Direct TCP connections with independent lifetimes and optional verified TLS.

mod connection;
pub use crate::module::tcp_transport::keepalive::TcpKeepaliveConfig;
pub use connection::{TcpAbortGuard, TcpAbortHandle, TcpConnection};

use super::TcpClient;
use crate::inner::tcp::raw;
use crate::retry::RetrySchedule;
use crate::Result;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

#[cfg(feature = "tcp-client-tls")]
use crate::inner::tcp::raw::ClientTls;
#[cfg(feature = "tcp-client-tls")]
use crate::network::TlsConfig;

/// Immutable socket and per-attempt dial settings for a named TCP client.
#[derive(Clone)]
pub struct TcpClientConfig {
    connect_timeout: Duration,
    nodelay: bool,
    keepalive: Option<TcpKeepaliveConfig>,
    #[cfg(feature = "tcp-client-tls")]
    pub(crate) tls: ClientTls,
}

impl std::fmt::Debug for TcpClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("TcpClientConfig");
        debug
            .field("connect_timeout", &self.connect_timeout)
            .field("nodelay", &self.nodelay)
            .field("keepalive", &self.keepalive);
        #[cfg(feature = "tcp-client-tls")]
        debug.field("tls", &self.tls_config());
        debug.finish()
    }
}

impl Default for TcpClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            nodelay: true,
            keepalive: None,
            #[cfg(feature = "tcp-client-tls")]
            tls: ClientTls::default(),
        }
    }
}

impl TcpClientConfig {
    /// Return the budget shared by DNS, TCP and TLS in a single attempt.
    pub fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    /// Return whether TCP_NODELAY is requested.
    pub fn nodelay(&self) -> bool {
        self.nodelay
    }

    /// Return the requested TCP keepalive settings, if configured.
    pub fn keepalive(&self) -> Option<&TcpKeepaliveConfig> {
        self.keepalive.as_ref()
    }

    /// Return the explicitly configured TLS policy, if any.
    #[cfg(feature = "tcp-client-tls")]
    pub fn tls_config(&self) -> Option<&TlsConfig> {
        self.tls.policy()
    }

    /// Set the budget for one attempt, including DNS, TCP and optional TLS.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Set TCP_NODELAY on each new socket (enabled by default).
    pub fn with_nodelay(mut self, enabled: bool) -> Self {
        self.nodelay = enabled;
        self
    }

    /// Request platform keepalive probes. No application bytes are sent.
    pub fn with_keepalive(mut self, config: TcpKeepaliveConfig) -> Self {
        self.keepalive = Some(config);
        self
    }

    /// Select target trust, identity and provider for explicit TLS connections.
    #[cfg(feature = "tcp-client-tls")]
    pub fn with_tls_config(mut self, config: TlsConfig) -> Self {
        self.tls = ClientTls::new(config);
        self
    }
}

/// The routing host returned by [`TcpEndpoint::host_port`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TcpHost<'a> {
    /// A borrowed host name. A TLS implementation must validate it separately.
    Name(&'a str),
    /// A bare IP address. The endpoint retains any IPv6 scope ID for dialing.
    Ip(IpAddr),
}

/// A dial address and optional, independently specified TLS server identity.
/// Enable `tcp-client` for plain endpoints and `tcp-client-tls` for TLS endpoints.
#[derive(Clone, Debug)]
pub struct TcpEndpoint {
    pub(crate) address: raw::EndpointAddress,
    #[cfg(feature = "tcp-client-tls")]
    pub(crate) server_name: Option<String>,
}

impl From<SocketAddr> for TcpEndpoint {
    /// Dial this exact socket address, including its IPv6 scope ID, using plain TCP.
    fn from(address: SocketAddr) -> Self {
        Self {
            address: raw::EndpointAddress::Socket(address),
            #[cfg(feature = "tcp-client-tls")]
            server_name: None,
        }
    }
}

impl TcpEndpoint {
    /// Validate the route and return its host and port without resolving a name.
    ///
    /// This uses the same address rules as dialing. An explicit TLS server name
    /// is independent of the route. Dial the original endpoint to retain any
    /// IPv6 scope ID.
    ///
    /// ```
    /// use open_net::tcp::{TcpEndpoint, TcpHost};
    ///
    /// let endpoint = TcpEndpoint::plain("[fe80::1%11]:443");
    /// let (host, port) = endpoint.host_port()?;
    /// // Own the host before moving the endpoint into connect_with.
    /// let default_identity = match host {
    ///     TcpHost::Name(name) => name.to_owned(),
    ///     TcpHost::Ip(ip) => ip.to_string(),
    /// };
    /// # Ok::<(), open_net::NetError>(())
    /// ```
    pub fn host_port(&self) -> Result<(TcpHost<'_>, u16)> {
        self.address.host_port()
    }

    /// Connect directly to a DNS name, IPv4 address, or bracketed IPv6 address with port.
    /// A bracketed IPv6 address can include a numeric scope ID, e.g. `[fe80::1%11]:443`.
    /// Validation occurs when dialing or calling [`Self::host_port`].
    pub fn plain(address: impl Into<String>) -> Self {
        Self {
            address: raw::EndpointAddress::Text(address.into()),
            #[cfg(feature = "tcp-client-tls")]
            server_name: None,
        }
    }

    /// Connect with TLS and verify the server against `server_name`.
    /// Requires the `tcp-client-tls` feature.
    #[cfg(feature = "tcp-client-tls")]
    pub fn tls(address: impl Into<String>, server_name: impl Into<String>) -> Self {
        Self {
            address: raw::EndpointAddress::Text(address.into()),
            server_name: Some(server_name.into()),
        }
    }

    /// Dial this exact socket address and verify the certificate against `server_name`.
    /// Requires the `tcp-client-tls` feature.
    #[cfg(feature = "tcp-client-tls")]
    pub fn tls_addr(address: SocketAddr, server_name: impl Into<String>) -> Self {
        Self {
            address: raw::EndpointAddress::Socket(address),
            server_name: Some(server_name.into()),
        }
    }
}

/// Retry and total elapsed-time bounds for one logical dial.
/// The default is a single attempt and the client's per-attempt timeout.
#[derive(Clone, Debug, Default)]
pub struct TcpDialOptions {
    pub(crate) retry: RetrySchedule,
    pub(crate) total_timeout: Option<Duration>,
}

impl TcpDialOptions {
    /// Set the total attempt count, backoff and jitter.
    pub fn with_retry(mut self, retry: RetrySchedule) -> Self {
        self.retry = retry;
        self
    }

    /// Include scheduling, all attempts and backoff in one deadline measured
    /// on the SDK runtime's clock from the first poll of the dial.
    pub fn with_total_timeout(mut self, timeout: Duration) -> Self {
        self.total_timeout = Some(timeout);
        self
    }
}

impl TcpClient {
    /// Open an independent plaintext stream. Dropping the future cancels its dial.
    pub async fn connect(&self, address: impl Into<String>) -> Result<TcpConnection> {
        self.connect_with(TcpEndpoint::plain(address), TcpDialOptions::default())
            .await
    }

    /// Open an independent verified TLS stream. DNS, TCP and TLS share one attempt budget.
    /// Requires the `tcp-client-tls` feature.
    #[cfg(feature = "tcp-client-tls")]
    pub async fn connect_tls(
        &self,
        address: impl Into<String>,
        server_name: impl Into<String>,
    ) -> Result<TcpConnection> {
        self.connect_with(
            TcpEndpoint::tls(address, server_name),
            TcpDialOptions::default(),
        )
        .await
    }

    /// Dial with an explicit route and policy. Concurrent calls are independent.
    /// Dropping the future cancels its attempts and backoff. An OS resolver
    /// lookup already in progress can finish, but its result is discarded.
    pub async fn connect_with(
        &self,
        endpoint: TcpEndpoint,
        options: TcpDialOptions,
    ) -> Result<TcpConnection> {
        raw::connect(self, endpoint, options).await
    }
}

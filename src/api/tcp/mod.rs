//! Direct TCP connections and managed, application-framed TCP sessions.
//!
//! Enable `tcp-client` for plain TCP or `tcp-client-tls` for authenticated TLS.
//! Raw connections implement Tokio I/O. Managed sessions accept complete wire
//! frames as `Vec<u8>` and use a caller-supplied function to locate frame boundaries.
//!
//! Subscribe to [`crate::LogType::TCP`] to observe client, dial, session and
//! heartbeat events. Keep the subscription alive while the application needs logs.
//!
//! ```
//! use open_net::{LogLevel, LogSubscriptionOptions, LogType, OpenNetLogger};
//! let _logs = OpenNetLogger::register_shared_log_listener(
//!     Box::new(|record| eprintln!("{} {}", record.tag, record.content)),
//!     LogSubscriptionOptions::new(&[LogType::TCP]).with_max_level(LogLevel::Debug),
//! )?;
//! # Ok::<(), std::io::Error>(())
//! ```
mod client;
mod heartbeat;
mod raw;
mod send;
mod session;

pub use client::TcpClient;
pub use heartbeat::{HeartbeatFailureAction, TcpHeartbeatConfig, TcpHeartbeatHandle};
pub use raw::{
    TcpAbortGuard, TcpAbortHandle, TcpClientConfig, TcpConnection, TcpDialOptions, TcpEndpoint,
    TcpHost, TcpKeepaliveConfig,
};
pub use send::{
    Priority, ReplaySafety, TcpChunkOptions, TcpSendOptions, TcpSendReceipt, TcpSender,
};
pub use session::{
    TcpHandshakeCallback, TcpHandshakeIo, TcpSession, TcpSessionOptions, TcpSessionState,
};

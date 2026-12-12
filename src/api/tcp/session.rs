//! Client-owned sessions with application-defined wire framing.
mod framing;
mod options;

use super::{
    Priority, TcpChunkOptions, TcpClient, TcpEndpoint, TcpHeartbeatConfig, TcpHeartbeatHandle,
    TcpSendOptions, TcpSender,
};
use crate::inner::tcp::session::Session;
use crate::{NetError, Result};
pub use framing::TcpHandshakeIo;
pub use options::{TcpHandshakeCallback, TcpSessionOptions};
use std::io;
use tokio::sync::watch;

/// Latest state of a managed session. State observers can skip intermediate
/// transitions. Generation numbers are unique within this session.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub enum TcpSessionState {
    Connecting,
    Handshaking,
    Ready(u64),
    /// The session is evaluating recovery after a disconnect or waiting for a retry.
    BackingOff,
    Closed,
    Failed(NetError),
}

impl TcpSessionState {
    /// The generation currently accepting ordinary sends, if any.
    pub fn ready_generation(&self) -> Option<u64> {
        match self {
            Self::Ready(id) => Some(*id),
            _ => None,
        }
    }

    /// Final outcome once all connection workers have retired.
    pub fn terminal_result(&self) -> Option<Result<()>> {
        match self {
            Self::Closed => Some(Ok(())),
            Self::Failed(error) => Some(Err(error.clone())),
            _ => None,
        }
    }
}

/// Sole owner of a managed TCP session. Dropping the owner requests shutdown.
/// Sender clones and status observers do not keep its connection alive.
/// Available with the `tcp-client` feature.
pub struct TcpSession {
    inner: Session,
}

impl TcpClient {
    /// Start a managed session on this client's runtime. Returns after admission;
    /// use `wait_ready` for the first successful transport and application login.
    ///
    /// `frame_len` sees bytes starting at the current inbound frame. Return
    /// `None` until its wire length is known, or `Some(total)` including the
    /// header and trailer. The total can exceed the currently available bytes.
    /// Zero, over-limit lengths and incomplete frames at EOF are errors. The
    /// parser is never used to rewrite or validate outbound application bytes.
    /// A parser error ends the current physical connection. Each ready
    /// connection runs a separate Tokio task for reading and another for
    /// writing. Both can make progress on a single runtime worker.
    pub async fn start_session_with_framing<F>(
        &self,
        endpoint: TcpEndpoint,
        options: TcpSessionOptions,
        frame_len: F,
    ) -> Result<TcpSession>
    where
        F: Fn(&[u8]) -> io::Result<Option<usize>> + Send + Sync + 'static,
    {
        Ok(TcpSession {
            inner: Session::start(self, endpoint, options, frame_len)?,
        })
    }
}

impl TcpSession {
    /// Clone a send handle without taking ownership of the session lifetime.
    pub fn sender(&self) -> TcpSender {
        self.inner.sender.clone()
    }

    /// Submit and flush a complete, application-encoded wire frame.
    pub async fn send_frame(&self, frame: Vec<u8>, priority: Priority) -> Result<()> {
        self.inner.sender.send_frame(frame, priority).await
    }

    /// Stream independently encoded frames as in [`TcpSender::send_chunked_with`].
    pub async fn send_chunked_with<R, F>(
        &self,
        reader: R,
        options: TcpChunkOptions,
        encode: F,
    ) -> Result<u64>
    where
        R: tokio::io::AsyncRead + Unpin,
        F: FnMut(u64, &[u8]) -> io::Result<Vec<u8>>,
    {
        self.inner
            .sender
            .send_chunked_with(reader, options, encode)
            .await
    }

    /// Submit a wire frame with explicit queue, generation and replay options.
    pub async fn send_frame_with(&self, frame: Vec<u8>, options: TcpSendOptions) -> Result<()> {
        self.inner.sender.send_frame_with(frame, options).await
    }

    /// Start application heartbeat scheduling for this session.
    pub fn start_heartbeat(&self, config: TcpHeartbeatConfig) -> Result<TcpHeartbeatHandle> {
        self.inner.start_heartbeat(config)
    }

    /// Observe the latest state of this session on any runtime. Release snapshot
    /// borrows before awaiting operations that can publish a state transition.
    pub fn subscribe_state(&self) -> watch::Receiver<TcpSessionState> {
        self.inner.state.clone()
    }

    /// Wait for a currently ready generation or a terminal error.
    pub async fn wait_ready(&self) -> Result<u64> {
        self.inner.wait_ready().await
    }

    /// Receive the next complete wire frame, including the application's header.
    pub async fn recv_frame(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self
            .recv_frame_with_generation()
            .await?
            .map(|(_, frame)| frame))
    }

    /// Consume one item from the same inbox as `recv_frame`, retaining its
    /// connection generation. Buffered frames precede the final result.
    pub async fn recv_frame_with_generation(&mut self) -> Result<Option<(u64, Vec<u8>)>> {
        self.inner.recv_frame().await
    }

    /// Stop dialing, recoveries, heartbeat and I/O. Cancellation of this wait
    /// leaves cleanup running. Repeated callers observe the same final result.
    pub async fn close(&self) -> Result<()> {
        self.inner.close().await
    }
}

impl Drop for TcpSession {
    fn drop(&mut self) {
        self.inner.request_close();
    }
}

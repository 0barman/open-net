use super::TcpHandshakeIo;
use crate::inner::tcp::session::{Handshake, ReconnectClassifier};
use crate::retry::{RetryDecision, RetrySchedule};
use crate::{NetError, Result};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// A login callback that can borrow the current connection across await points.
/// Cloneable async closures returning a `Send` future implement this trait
/// automatically. Use this bound when forwarding an application callback.
///
/// ```
/// use open_net::tcp::{Priority, TcpHandshakeCallback, TcpHandshakeIo, TcpSessionOptions};
///
/// fn session_options<F>(login: F) -> TcpSessionOptions
/// where
///     F: for<'a> TcpHandshakeCallback<'a> + Send + Sync + 'static,
/// {
///     TcpSessionOptions::default().with_handshake(login)
/// }
///
/// let options = session_options(async |io: &mut TcpHandshakeIo| {
///     io.send_frame(b"HELLO".to_vec(), Priority::High).await
/// });
/// ```
pub trait TcpHandshakeCallback<'a> {
    /// Run the application handshake on this generation's framed connection.
    fn handshake(
        &self,
        io: &'a mut TcpHandshakeIo,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

/// Bounded queues, framing limits and connection recovery for a managed session.
#[derive(Clone)]
pub struct TcpSessionOptions {
    pub(crate) max_frame: usize,
    pub(crate) send_count: usize,
    pub(crate) send_bytes: usize,
    pub(crate) receive_count: usize,
    pub(crate) receive_bytes: Option<usize>,
    pub(crate) retry: Option<RetrySchedule>,
    pub(crate) handshake_timeout: Duration,
    pub(crate) handshake: Option<Arc<Handshake>>,
    pub(crate) classifier: Option<Arc<ReconnectClassifier>>,
}

impl Default for TcpSessionOptions {
    fn default() -> Self {
        Self {
            max_frame: 1024 * 1024,
            send_count: 128,
            send_bytes: 4 * 1024 * 1024,
            receive_count: 128,
            receive_bytes: None,
            retry: None,
            handshake_timeout: Duration::from_secs(10),
            handshake: None,
            classifier: None,
        }
    }
}

impl fmt::Debug for TcpSessionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpSessionOptions")
            .field("max_frame_len", &self.max_frame)
            .field("send_queue_frames", &self.send_count)
            .field("send_queue_bytes", &self.send_bytes)
            .field("receive_queue_capacity", &self.receive_count)
            .field("receive_queue_bytes", &self.receive_bytes)
            .field("reconnect", &self.retry)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("has_handshake", &self.handshake.is_some())
            .field("has_classifier", &self.classifier.is_some())
            .finish()
    }
}

impl TcpSessionOptions {
    /// Limit each incoming or outgoing complete wire frame, including its header.
    pub fn with_max_frame_len(mut self, bytes: usize) -> Self {
        self.max_frame = bytes;
        self
    }
    /// Bound ordinary outstanding sends independently by frame count and wire bytes.
    pub fn with_send_queue_limits(mut self, frames: usize, bytes: usize) -> Self {
        self.send_count = frames;
        self.send_bytes = bytes;
        self
    }
    /// Set the business inbox frame limit, preserving any explicit byte limit.
    pub fn with_receive_queue_capacity(mut self, frames: usize) -> Self {
        self.receive_count = frames;
        self
    }
    /// Bound queued business frames by count and total wire bytes (including headers).
    /// Matched heartbeat acknowledgements bypass this inbox. Reading a frame releases
    /// its bytes immediately. A frame larger than the byte limit ends the session with
    /// `ItemTooLarge`. Exhausting the remaining space ends it with `QueueFull`.
    /// The frame limit must be positive. A byte limit of zero allows only matched
    /// acknowledgements. By default only the frame count is limited.
    pub fn with_receive_queue_limits(mut self, frames: usize, bytes: usize) -> Self {
        self.receive_count = frames;
        self.receive_bytes = Some(bytes);
        self
    }
    /// Enable recovery with a fresh attempt budget on each loss of a ready
    /// connection. The first dial in each outage is immediate; subsequent failed
    /// attempts use the schedule. Even a single-attempt schedule permits one
    /// fresh dial after a disconnect. The default has recovery disabled.
    pub fn with_reconnect(mut self, schedule: RetrySchedule) -> Self {
        self.retry = Some(schedule);
        self
    }
    /// Classify candidate failures. Cancellation, invalid settings, TLS errors,
    /// callback panics and local receive overflow remain terminal.
    pub fn with_reconnect_classifier(
        mut self,
        classifier: impl Fn(&NetError) -> RetryDecision + Send + Sync + 'static,
    ) -> Self {
        self.classifier = Some(Arc::new(classifier));
        self
    }
    /// Set the maximum application login time for each physical connection.
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }
    /// Install the async login called once per physical connection. It can use
    /// `send_frame` and `recv_frame` before ordinary sends are admitted. When
    /// passed an async closure, each attempt invokes its own clone. Capture an
    /// `Arc` to access shared application credentials on reconnection.
    pub fn with_handshake<F>(mut self, login: F) -> Self
    where
        F: for<'a> TcpHandshakeCallback<'a> + Send + Sync + 'static,
    {
        self.handshake = Some(Arc::new(move |io| login.handshake(io)));
        self
    }

    /// Validate settings without allocating queues or starting workers.
    pub fn validate(&self) -> Result<()> {
        if !(1..=isize::MAX as usize).contains(&self.max_frame) {
            return Err(NetError::config(
                "tcp.max_frame_len",
                "must be a positive addressable length",
            ));
        }
        if self.send_count == 0 || self.send_bytes == 0 {
            return Err(NetError::config(
                "tcp.send_queue",
                "frame and byte limits must be positive",
            ));
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.receive_count) {
            return Err(NetError::config(
                "tcp.receive_queue_capacity",
                "outside supported channel capacity",
            ));
        }
        if self.handshake_timeout.is_zero()
            || std::time::Instant::now()
                .checked_add(self.handshake_timeout)
                .is_none()
        {
            return Err(NetError::config(
                "tcp.handshake_timeout",
                "must be a positive representable duration",
            ));
        }
        Ok(())
    }
}

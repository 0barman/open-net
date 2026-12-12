//! Application heartbeat configuration and its owning handle.

use crate::inner::tcp::heartbeat::{AckMatcher, Controller, FrameFactory};
use crate::tcp::Priority;
use crate::{retry::RetrySchedule, Result};
use std::{io, sync::Arc, time::Duration};

/// Action after all attempts of one heartbeat cycle have failed.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum HeartbeatFailureAction {
    /// Keep the connection and schedule the next cycle.
    #[default]
    Continue,
    /// Disable this heartbeat controller.
    Stop,
    /// End the current physical connection and apply the session's reconnect policy.
    Reconnect,
}

/// Application-defined heartbeat frames and response handling.
#[derive(Clone)]
pub struct TcpHeartbeatConfig {
    pub(crate) priority: Priority,
    pub(crate) interval: Duration,
    pub(crate) factory: Arc<FrameFactory>,
    pub(crate) send_timeout: Duration,
    pub(crate) response: Option<(Duration, Arc<AckMatcher>)>,
    pub(crate) retry: RetrySchedule,
    pub(crate) action: HeartbeatFailureAction,
}

impl TcpHeartbeatConfig {
    /// Create a periodically scheduled application frame. Each attempt gets a fresh probe ID.
    /// Probes default to the highest priority, a ten-second write deadline and no ACK.
    pub fn new<F>(interval: Duration, factory: F) -> Self
    where
        F: Fn(u64) -> io::Result<Vec<u8>> + Send + Sync + 'static,
    {
        Self {
            priority: Priority::High,
            interval,
            factory: Arc::new(factory),
            send_timeout: Duration::from_secs(10),
            response: None,
            retry: RetrySchedule::no_retry(),
            action: HeartbeatFailureAction::Continue,
        }
    }

    /// Schedule periodic and manual probes at this priority. High uses the
    /// preferred control queue. Normal and Low join the corresponding FIFO.
    /// All priorities retain a reserved slot even when ordinary admission is full.
    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Limit each probe's local write, including time queued behind another frame.
    /// For an explicit first probe this also covers waiting for a ready generation.
    pub fn with_send_timeout(mut self, timeout: Duration) -> Self {
        self.send_timeout = timeout;
        self
    }

    /// Match inbound frames from the active generation once the writer has
    /// accepted the complete probe. Earlier frames go to the application.
    /// The ACK deadline starts at successful local flush.
    pub fn with_response<F>(mut self, timeout: Duration, matcher: F) -> Self
    where
        F: Fn(u64, &[u8]) -> bool + Send + Sync + 'static,
    {
        self.response = Some((timeout, Arc::new(matcher)));
        self
    }

    /// Retry a failed probe with a new ID on this connection.
    pub fn with_retry(mut self, retry: RetrySchedule) -> Self {
        self.retry = retry;
        self
    }

    /// Select the action after the probe's retry budget is exhausted.
    pub fn with_failure_action(mut self, action: HeartbeatFailureAction) -> Self {
        self.action = action;
        self
    }
}

/// Owner of one application heartbeat. Dropping the handle stops this schedule.
pub struct TcpHeartbeatHandle {
    pub(crate) controller: Arc<Controller>,
}

impl TcpHeartbeatHandle {
    /// Run a probe now. Concurrent callers join the same active probe and its retry budget.
    /// If the session is still connecting or logging in, the first send's timeout
    /// bounds that wait. A request expiring before a ready generation claims it
    /// returns `TimedOut` and sends no frame.
    pub async fn send_now(&self) -> Result<()> {
        self.controller.send_now().await
    }

    /// Set the next send for one new interval from now. Leaves an active response deadline intact.
    pub fn set_interval(&self, interval: Duration) -> Result<()> {
        self.controller.set_interval(interval)
    }

    /// Delay only the next send to at least now + delay. Does not extend a pending ACK deadline.
    pub fn defer_next(&self, delay: Duration) -> Result<()> {
        self.controller.defer_next(delay)
    }

    /// Stop scheduling, release the registered callbacks and cancel active waiters.
    /// A callback already executing can finish. Repeated calls are harmless.
    pub fn stop(&self) {
        self.controller.cancel();
    }
}

impl Drop for TcpHeartbeatHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

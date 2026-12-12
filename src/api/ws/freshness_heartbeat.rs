//! Independent application probes and session-scoped observations of matched replies.

use super::{
    ApplicationHeartbeatMatcher, ConnectionId, IncomingMessage, Message, ReceiveOptions,
    ReceiveOverflow, Sender, Session,
};
use crate::error::{ErrorKind, ErrorStage};
use crate::{NetError, Result};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

mod worker;

// A stalled policy consumer must be able to distinguish actual checks from lost observations.
const TICK_CAPACITY: usize = 32;

/// Configures periodic application probes and a matcher shared across physical reconnects.
#[derive(Clone)]
pub struct FreshnessHeartbeatConfig {
    interval: Duration,
    payload: Message,
    matcher: ApplicationHeartbeatMatcher,
    send_timeout: Duration,
}

impl FreshnessHeartbeatConfig {
    /// Creates a configuration with a ten-second local send budget. The matcher receives business
    /// messages on a dedicated subscription and should return promptly. Configuration errors are
    /// reported by [`Session::start_freshness_heartbeat`] before a task is started.
    pub fn new(
        interval: Duration,
        payload: impl Into<Message>,
        matcher: impl Fn(&IncomingMessage) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            interval,
            payload: payload.into(),
            matcher: Arc::new(matcher),
            send_timeout: Duration::from_secs(10),
        }
    }

    /// Sets the budget for local queue admission and writing a probe.
    pub fn with_send_timeout(mut self, timeout: Duration) -> Self {
        self.send_timeout = timeout;
        self
    }

    fn validate(&self) -> Result<()> {
        super::config::deadline(self.interval, "freshness_heartbeat.interval", false)?;
        super::config::deadline(self.send_timeout, "freshness_heartbeat.send_timeout", false)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Recorded {
    connection_id: Option<ConnectionId>,
    last_match: Option<(ConnectionId, SystemTime)>,
    matched_responses: u64,
}

impl Recorded {
    fn at(self, now: SystemTime) -> FreshnessHeartbeatSnapshot {
        FreshnessHeartbeatSnapshot {
            recorded: self,
            age: self
                .last_match
                .map(|(_, at)| now.duration_since(at).map_or(Duration::ZERO, |age| age)),
        }
    }
}

/// An immutable sample. The last accepted response remains visible across physical reconnects
/// within the lifetime of this heartbeat handle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FreshnessHeartbeatSnapshot {
    recorded: Recorded,
    age: Option<Duration>,
}

impl FreshnessHeartbeatSnapshot {
    /// The physical connection active at sampling, or `None` when disconnected or stopped.
    pub fn connection_id(&self) -> Option<ConnectionId> {
        self.recorded.connection_id
    }

    /// Source connection and local SDK receive time of the most recent accepted response.
    pub fn last_match(&self) -> Option<(ConnectionId, SystemTime)> {
        self.recorded.last_match
    }

    /// Wall-clock age at sampling, including time spent suspended. Before the first match this
    /// is `None`; a local clock adjusted behind the receive time reports zero age.
    pub fn last_match_age(&self) -> Option<Duration> {
        self.age
    }

    /// Total matches observed by this handle, including matches with equal receive timestamps.
    pub fn matched_responses(&self) -> u64 {
        self.recorded.matched_responses
    }
}

#[derive(Default)]
struct Observations(Mutex<Recorded>);

impl Observations {
    fn lock(&self) -> MutexGuard<'_, Recorded> {
        match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                crate::log_e!(crate::LogType::WSC; "ws.freshness.snapshot", "error", "lock_poisoned_recovered");
                poisoned.into_inner()
            }
        }
    }

    fn set_connection(&self, id: Option<ConnectionId>) {
        self.lock().connection_id = id;
    }

    fn record_if_current(
        &self,
        id: ConnectionId,
        received_at: SystemTime,
        current: impl FnOnce() -> Result<Option<ConnectionId>>,
    ) -> Result<()> {
        let mut state = self.lock();
        // A match may finish on the callback pool after a new connection became active.
        // Validate the origin together with publishing the sample, outside user code.
        if current()? == Some(id) {
            state.connection_id = Some(id);
            state.last_match = Some((id, received_at));
            state.matched_responses = state.matched_responses.saturating_add(1);
        }
        Ok(())
    }

    fn sample_at(&self, now: SystemTime) -> FreshnessHeartbeatSnapshot {
        self.lock().at(now)
    }

    fn snapshot(&self) -> FreshnessHeartbeatSnapshot {
        self.sample_at(SystemTime::now())
    }
}

/// Controls business heartbeat monitoring for one Session. Drop or [`Self::stop`] cancels
/// monitoring while leaving the session usable.
#[must_use]
pub struct FreshnessHeartbeatHandle {
    sender: Sender,
    payload: Message,
    send_timeout: Duration,
    observations: Arc<Observations>,
    cancel: CancellationToken,
    ticks: broadcast::Receiver<FreshnessHeartbeatSnapshot>,
    task: Option<JoinHandle<Result<()>>>,
}

impl FreshnessHeartbeatHandle {
    pub(super) fn start(session: &Session, config: FreshnessHeartbeatConfig) -> Result<Self> {
        config.validate()?;
        let states = session.watch_state()?;
        let receiver = session.subscribe_messages(ReceiveOptions {
            overflow: ReceiveOverflow::DropOldest,
            ..ReceiveOptions::default()
        })?;
        let sender = session.sender();
        let runtime = sender.runtime.clone();
        let observations = Arc::new(Observations::default());
        let cancel = CancellationToken::new();
        let (tx, ticks) = broadcast::channel(TICK_CAPACITY);
        let runner = worker::run(
            sender.clone(),
            receiver,
            states,
            config.clone(),
            observations.clone(),
            tx,
            cancel.clone(),
        );
        let stopped = cancel.clone();
        let task = runtime.spawn(async move {
            let result = runner.await;
            stopped.cancel();
            result
        })?;
        Ok(Self {
            sender,
            payload: config.payload,
            send_timeout: config.send_timeout,
            observations,
            cancel,
            ticks,
            task: Some(task),
        })
    }

    /// Samples the active connection and the most recently accepted match.
    pub fn snapshot(&self) -> FreshnessHeartbeatSnapshot {
        let state = self.observations.lock();
        let mut sample = state.at(SystemTime::now());
        sample.recorded.connection_id = if self.cancel.is_cancelled() || self.sender.is_closed() {
            None
        } else {
            match self.sender.runtime.current_connection_id() {
                Ok(id) => id,
                Err(error) => {
                    crate::log_e!(crate::LogType::WSC; "ws.freshness.connection", "kind", format!("{:?}", error.kind()));
                    None
                }
            }
        };
        sample
    }

    /// Waits for an actual periodic checkpoint, including the first checkpoint on each
    /// connection. Manual probes do not produce checkpoints. Returns `Ok(None)` on normal stop.
    /// A slow tick consumer receives [`ErrorKind::ObservationLagged`] at [`ErrorStage::Dispatch`].
    /// The next call waits for a new checkpoint. Lost incoming observations terminate the monitor
    /// with [`ErrorKind::ObservationLagged`] at [`ErrorStage::Receive`]. Matcher failures also
    /// terminate the monitor. The wait can be cancelled and polled again.
    pub async fn next_tick(&mut self) -> Result<Option<FreshnessHeartbeatSnapshot>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {}
            tick = self.ticks.recv() => match tick {
                Ok(sample) => return Ok(Some(sample)),
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    self.ticks = self.ticks.resubscribe();
                    return Err(NetError::from(ErrorKind::ObservationLagged).with_stage(ErrorStage::Dispatch));
                }
                Err(broadcast::error::RecvError::Closed) => {}
            },
        }
        if let Some(task) = &mut self.task {
            let result = task.await;
            self.task = None;
            result.map_err(|error| {
                NetError::with_source(ErrorKind::Internal, error).with_stage(ErrorStage::Runtime)
            })??;
        }
        Ok(None)
    }

    /// Immediately writes the configured probe using a connection ID from this session. Returns
    /// `false` when the target is stale before writing. Successful local writing returns `true`;
    /// transport failures, including uncertain delivery, are reported as errors.
    pub async fn probe_if_current(&self, expected: ConnectionId) -> Result<bool> {
        worker::probe(
            &self.sender,
            &self.payload,
            self.send_timeout,
            expected,
            &self.cancel,
        )
        .await
    }

    /// Requests cancellation of this monitor. This operation is idempotent.
    pub fn stop(&self) {
        self.cancel.cancel();
    }
}

impl Drop for FreshnessHeartbeatHandle {
    fn drop(&mut self) {
        self.stop();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[cfg(all(test, open_net_demo_freshness_tests))]
mod tests {
    include!("../../../../open-net-demo/tests/ws_freshness_unit/freshness_heartbeat_test.rs");
}

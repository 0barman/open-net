//! Application heartbeats, scheduled on the managed stream's reserved control slot.

use super::send::ControlWrite;
#[cfg(feature = "quality-doctor")]
use crate::{
    api::quality::{PhaseKind, QualityOutcome},
    module::quality::QualityProbe,
};

#[cfg(feature = "quality-doctor")]
struct HeartbeatReport(Option<QualityProbe>);

#[cfg(feature = "quality-doctor")]
impl HeartbeatReport {
    fn complete(mut self, result: &Result<()>) {
        if let Some(probe) = self.0.take() {
            match result {
                Ok(()) => probe.result(QualityOutcome::Success),
                Err(e) => probe.error(e),
            }
            probe.finish();
        }
    }
}
#[cfg(feature = "quality-doctor")]
impl Drop for HeartbeatReport {
    fn drop(&mut self) {
        if let Some(probe) = self.0.take() {
            probe.result(QualityOutcome::Abandoned);
            probe.finish();
        }
    }
}
use crate::common::retirement::discard_panic_payload;
use crate::tcp::{
    HeartbeatFailureAction, Priority, TcpHeartbeatConfig, TcpHeartbeatHandle, TcpSender,
};
use crate::{
    error::{ErrorKind, ErrorStage},
    retry::RetrySchedule,
    retry_core::RetryState,
    LogType, NetError, Result,
};
use std::{
    io,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard, Weak,
    },
    time::Duration,
};
use tokio::{
    runtime::Handle,
    sync::{oneshot, watch},
    time::{sleep_until, Instant},
};

pub(crate) type FrameFactory = dyn Fn(u64) -> io::Result<Vec<u8>> + Send + Sync;
pub(crate) type AckMatcher = dyn Fn(u64, &[u8]) -> bool + Send + Sync;

fn error(kind: ErrorKind) -> NetError {
    NetError::from(kind).with_stage(ErrorStage::Heartbeat)
}

fn checked_time(field: &'static str, duration: Duration) -> Result<Instant> {
    if duration.is_zero() {
        return Err(NetError::config(field, "must be positive"));
    }
    Instant::now()
        .checked_add(duration)
        .ok_or_else(|| NetError::config(field, "out of range"))
}

fn lock<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state.lock().unwrap_or_else(|p| p.into_inner())
}

struct Cycle {
    completion: watch::Sender<Option<Result<()>>>,
    // Only present until a ready generation claims an explicit send_now request.
    pending_until: Option<Instant>,
}

impl Cycle {
    fn new(pending_until: Option<Instant>) -> Self {
        Self {
            completion: watch::Sender::new(None),
            pending_until,
        }
    }
}

#[derive(Default)]
struct Callbacks {
    factory: Option<Arc<FrameFactory>>,
    matcher: Option<Arc<AckMatcher>>,
}

fn drop_callback<T>(callback: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(callback))) {
        discard_panic_payload(payload);
    }
}

impl Drop for Callbacks {
    fn drop(&mut self) {
        // One destructor may panic. Release the other callback independently.
        drop_callback(self.factory.take());
        drop_callback(self.matcher.take());
    }
}

fn invoke_callback<F: ?Sized, R>(callback: Arc<F>, invoke: impl FnOnce(&F) -> R) -> Result<R> {
    let result = catch_unwind(AssertUnwindSafe(|| invoke(&callback)));
    // stop() can release the registered copy while application code is running.
    drop_callback(callback);
    result.map_err(|payload| {
        discard_panic_payload(payload);
        error(ErrorKind::CallbackPanicked)
    })
}

struct Probe {
    #[cfg(feature = "quality-doctor")]
    report: HeartbeatReport,
    generation: u64,
    id: u64,
    write: Arc<ControlWrite>,
    timeout: Option<Duration>,
    observed: Option<Instant>,
    received: Option<oneshot::Sender<Instant>>,
}

impl Probe {
    fn completed_result(&self) -> Option<Result<()>> {
        let flushed = self.write.flushed_at()?;
        let Some(timeout) = self.timeout else {
            return Some(Ok(()));
        };
        let observed = self.observed?;
        let deadline = flushed.checked_add(timeout);
        Some(if deadline.is_some_and(|at| observed <= at) {
            Ok(())
        } else {
            Err(error(ErrorKind::TimedOut))
        })
    }
}

struct Schedule {
    callbacks: Callbacks,
    interval: Duration,
    due: Instant,
    stopped: Option<NetError>,
    cycle: Option<Cycle>,
    probe: Option<Probe>,
}

impl Schedule {
    fn take_expired_request(&mut self, now: Instant) -> Option<Cycle> {
        if self
            .cycle
            .as_ref()
            .and_then(|cycle| cycle.pending_until)
            .is_some_and(|deadline| deadline <= now)
        {
            self.cycle.take()
        } else {
            None
        }
    }
}

pub(crate) struct Controller {
    priority: Priority,
    runtime: Handle,
    send_timeout: Duration,
    response_timeout: Option<Duration>,
    retry: RetrySchedule,
    action: HeartbeatFailureAction,
    schedule: Mutex<Schedule>,
    updated: watch::Sender<()>,
}

impl Controller {
    // Extract under the state lock; user supplied executor wakers may reenter any API.
    fn take_cycle(state: &mut Schedule) -> (Option<Cycle>, Option<Probe>) {
        (state.cycle.take(), state.probe.take())
    }

    fn complete((cycle, ack): (Option<Cycle>, Option<Probe>), result: Result<()>) {
        // A matched ACK and FIN can both arrive before the probe future is
        // polled again. The same decision must retire the report and caller.
        #[cfg(feature = "quality-doctor")]
        let result = if let Some(ack) = ack {
            if let Some(probe) = ack.report.0.as_ref() {
                let result = result.map_err(|e| e.with_quality_ref(probe.reference()));
                ack.report.complete(&result);
                result
            } else {
                result
            }
        } else {
            result
        };
        #[cfg(not(feature = "quality-doctor"))]
        drop(ack);
        if let Some(cycle) = cycle {
            cycle.completion.send_replace(Some(result));
        }
    }

    fn stop(&self, error: NetError) {
        let (cycle, callbacks) = {
            let mut state = lock(&self.schedule);
            if state.stopped.is_some() {
                return;
            }
            state.stopped = Some(error.clone());
            (
                Self::take_cycle(&mut state),
                std::mem::take(&mut state.callbacks),
            )
        };
        Self::complete(cycle, Err(error));
        self.updated.send_replace(());
        drop(callbacks);
    }

    async fn stopped(&self) {
        let mut updates = self.updated.subscribe();
        loop {
            if lock(&self.schedule).stopped.is_some() {
                return;
            }
            let _ = updates.changed().await;
        }
    }

    fn inbound(&self, generation: u64, wire: &[u8]) -> Result<bool> {
        let (id, matcher) = {
            let state = lock(&self.schedule);
            let Some(ack) = state
                .probe
                .as_ref()
                .filter(|a| a.generation == generation && a.write.written())
            else {
                return Ok(false);
            };
            let Some(matcher) = state.callbacks.matcher.clone() else {
                return Ok(false);
            };
            (ack.id, matcher)
        };
        if !invoke_callback(matcher, |matcher| matcher(id, wire))
            .inspect_err(|failure| self.stop(failure.clone()))?
        {
            return Ok(false);
        }
        // Matcher is application code. The controller could have stopped or retried in the meantime.
        let mut state = lock(&self.schedule);
        let Some(ack) = state
            .probe
            .as_mut()
            .filter(|a| a.generation == generation && a.id == id)
        else {
            return Ok(false);
        };
        let observed = Instant::now();
        let signal = ack.received.take();
        if signal.is_some() {
            ack.observed = Some(observed);
            #[cfg(feature = "quality-doctor")]
            if let Some(probe) = &ack.report.0 {
                probe.mark(PhaseKind::Heartbeat);
                probe.mark(PhaseKind::ResponseMatched);
            }
        }
        drop(state);
        if let Some(signal) = signal {
            let _ = signal.send(observed);
        }
        Ok(true)
    }

    async fn serve(&self, ids: &AtomicU64, generation: u64, sender: &TcpSender) -> Result<()> {
        let mut updates = self.updated.subscribe();
        loop {
            let (sleep_to, pending_until, scheduled) = {
                let mut state = lock(&self.schedule);
                if state.stopped.is_some() {
                    return Ok(());
                }
                let now = Instant::now();
                if let Some(expired) = state.take_expired_request(now) {
                    // An abandoned send_now must preserve the scheduled periodic deadline.
                    drop(state);
                    expired
                        .completion
                        .send_replace(Some(Err(error(ErrorKind::TimedOut))));
                    continue;
                }
                if state.cycle.is_some() || now >= state.due {
                    let until = state
                        .cycle
                        .get_or_insert_with(|| Cycle::new(None))
                        .pending_until
                        .take();
                    let scheduled = until
                        .and_then(|end| end.checked_sub(self.send_timeout))
                        .unwrap_or(state.due);
                    state.due = checked_time("tcp.heartbeat.interval", state.interval)?;
                    (None, until, scheduled)
                } else {
                    (Some(state.due), None, state.due)
                }
            };
            if let Some(due) = sleep_to {
                tokio::select! { _ = sleep_until(due) => {}, _ = updates.changed() => {} }
                continue;
            }
            let result = self
                .probe_cycle(ids, generation, sender, pending_until, scheduled)
                .await;
            let failure = result.as_ref().err().cloned();
            if let Some(error) = &failure {
                crate::log_e!(LogType::TCP; "tcp.heartbeat.failed", "generation|action|error_kind|error_stage",
                    generation, format!("{:?}", self.action),
                    format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
            }
            let stop = failure.is_some() && self.action == HeartbeatFailureAction::Stop;
            let (cycle, callbacks) = {
                let mut state = lock(&self.schedule);
                if stop && state.stopped.is_none() {
                    state.stopped = failure.clone();
                }
                (
                    Self::take_cycle(&mut state),
                    stop.then(|| std::mem::take(&mut state.callbacks)),
                )
            };
            Self::complete(cycle, result);
            drop(callbacks);
            if stop {
                self.updated.send_replace(());
                return Ok(());
            }
            if self.action == HeartbeatFailureAction::Reconnect {
                if let Some(failure) = failure {
                    return Err(failure);
                }
            }
        }
    }

    async fn probe_cycle(
        &self,
        ids: &AtomicU64,
        generation: u64,
        sender: &TcpSender,
        mut first_deadline: Option<Instant>,
        mut scheduled: Instant,
    ) -> Result<()> {
        let mut retry = RetryState::new(self.retry.clone());
        loop {
            retry
                .begin_attempt()
                .map_err(|e| NetError::with_source(ErrorKind::InvalidPolicy, e))?;
            let id = ids
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| error(ErrorKind::ResourceExhausted))?;
            let deadline = match first_deadline.take() {
                Some(until) => until,
                None => checked_time("tcp.heartbeat.send_timeout", self.send_timeout)?,
            };
            #[cfg(feature = "quality-doctor")]
            let mut report = HeartbeatReport(sender.heartbeat_probe());
            #[cfg(feature = "quality-doctor")]
            if let Some(probe) = &report.0 {
                probe.connection(generation);
                probe.cycle(id);
                probe.attempt(u64::from(retry.attempts()));
                probe.heartbeat_schedule_delay(Instant::now().saturating_duration_since(scheduled));
                probe.mark(PhaseKind::HeartbeatObserved);
                probe.tcp_send(self.priority, None);
            }
            let result = self
                .probe(
                    id,
                    generation,
                    sender,
                    deadline,
                    #[cfg(feature = "quality-doctor")]
                    &mut report,
                )
                .await;
            let retired = lock(&self.schedule).probe.take();
            #[cfg(feature = "quality-doctor")]
            let result = {
                let report = retired.map(|ack| ack.report).unwrap_or(report);
                let result = result.map_err(|e| match &report.0 {
                    Some(p) => e.with_quality_ref(p.reference()),
                    None => e,
                });
                report.complete(&result);
                result
            };
            #[cfg(not(feature = "quality-doctor"))]
            drop(retired);
            let failure = match result {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            if matches!(
                failure.kind(),
                ErrorKind::CallbackPanicked
                    | ErrorKind::InvalidInput
                    | ErrorKind::ItemTooLarge
                    | ErrorKind::Closed
                    | ErrorKind::NotConnected
            ) {
                return Err(failure);
            }
            let Some(delay) = retry
                .next_delay()
                .map_err(|e| NetError::with_source(ErrorKind::InvalidPolicy, e))?
            else {
                return Err(failure);
            };
            let at = Instant::now()
                .checked_add(delay)
                .ok_or_else(|| error(ErrorKind::DeadlineExceeded))?;
            crate::log_s!(LogType::TCP; "tcp.heartbeat.retry", "generation|attempt|delay_ms|error_kind",
                generation, retry.attempts(), u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                format!("{:?}", failure.kind()));
            scheduled = at;
            sleep_until(scheduled).await;
        }
    }

    async fn probe(
        &self,
        id: u64,
        generation: u64,
        sender: &TcpSender,
        deadline: Instant,
        #[cfg(feature = "quality-doctor")] report: &mut HeartbeatReport,
    ) -> Result<()> {
        let wire = {
            let factory = lock(&self.schedule)
                .callbacks
                .factory
                .clone()
                .ok_or_else(|| error(ErrorKind::Cancelled))?;
            invoke_callback(factory, |factory| factory(id))?
                .map_err(|e| NetError::provider(e).with_stage(ErrorStage::Heartbeat))?
        };
        if Instant::now() >= deadline {
            return Err(error(ErrorKind::TimedOut));
        }
        // Install the matcher before enqueueing so the reader can accept the
        // peer's response as soon as the writer has submitted the full frame.
        #[cfg(feature = "quality-doctor")]
        let quality = report.0.clone();
        #[cfg(feature = "quality-doctor")]
        let write = {
            if let Some(probe) = &quality {
                probe.bytes(wire.len() as u64);
            }
            Arc::new(ControlWrite::observed(quality.clone()))
        };
        #[cfg(not(feature = "quality-doctor"))]
        let write = Arc::new(ControlWrite::default());
        let (received, response) = match self.response_timeout {
            Some(timeout) => {
                let (signal, receiver) = oneshot::channel();
                (Some(signal), Some((timeout, receiver)))
            }
            None => (None, None),
        };
        {
            let mut state = lock(&self.schedule);
            if let Some(error) = &state.stopped {
                return Err(error.clone());
            }
            state.probe = Some(Probe {
                #[cfg(feature = "quality-doctor")]
                report: HeartbeatReport(report.0.take()),
                generation,
                id,
                write: write.clone(),
                timeout: self.response_timeout,
                observed: None,
                received,
            });
        }
        let flushed = sender
            .control_frame(wire, self.priority, generation, deadline, write)
            .await?;
        if let Some((timeout, ack)) = response {
            #[cfg(feature = "quality-doctor")]
            let _waiting = quality.map(|p| p.phase(PhaseKind::ResponseWait));
            let deadline = flushed
                .checked_add(timeout)
                .ok_or_else(|| error(ErrorKind::TimedOut))?;
            let observed = tokio::time::timeout_at(deadline, ack)
                .await
                .map_err(|_| error(ErrorKind::TimedOut))?
                .map_err(|_| error(ErrorKind::Cancelled))?;
            if observed > deadline {
                return Err(error(ErrorKind::TimedOut));
            }
        }
        Ok(())
    }

    pub(crate) async fn send_now(&self) -> Result<()> {
        let (mut completion, timer, expired) = {
            let _runtime = self.runtime.enter();
            let mut state = lock(&self.schedule);
            if let Some(e) = &state.stopped {
                return Err(e.clone());
            }
            let deadline = checked_time("tcp.heartbeat.send_timeout", self.send_timeout)?;
            // An abandoned send_now has no caller left to poll its timer.
            let expired = state.take_expired_request(Instant::now());
            let cycle = state
                .cycle
                .get_or_insert_with(|| Cycle::new(Some(deadline)));
            (
                cycle.completion.subscribe(),
                cycle.pending_until.map(|until| (until, sleep_until(until))),
                expired,
            )
        };
        if let Some(expired) = expired {
            expired
                .completion
                .send_replace(Some(Err(error(ErrorKind::TimedOut))));
        }
        self.updated.send_replace(());
        let completed = async {
            completion
                .wait_for(Option::is_some)
                .await
                .map_err(|_| error(ErrorKind::Closed))?
                .clone()
                .unwrap_or_else(|| Err(error(ErrorKind::Internal)))
        };
        tokio::pin!(completed);
        if let Some((until, timer)) = timer {
            tokio::select! {
                result = &mut completed => return result,
                _ = timer => {
                    let expired = lock(&self.schedule).take_expired_request(until);
                    // Once claimed, the writer owns this deadline. Its positive
                    // receipt can be followed by a separate ACK window or retries.
                    if let Some(expired) = expired {
                        expired.completion.send_replace(Some(Err(error(ErrorKind::TimedOut))));
                    }
                }
            }
        }
        completed.await
    }

    pub(crate) fn set_interval(&self, interval: Duration) -> Result<()> {
        let due = {
            let _runtime = self.runtime.enter();
            checked_time("tcp.heartbeat.interval", interval)?
        };
        let mut state = lock(&self.schedule);
        if let Some(e) = &state.stopped {
            return Err(e.clone());
        }
        state.interval = interval;
        state.due = due;
        drop(state);
        self.updated.send_replace(());
        Ok(())
    }

    pub(crate) fn defer_next(&self, delay: Duration) -> Result<()> {
        let due = {
            let _runtime = self.runtime.enter();
            Instant::now()
                .checked_add(delay)
                .ok_or_else(|| NetError::config("tcp.heartbeat.defer", "out of range"))?
        };
        let mut state = lock(&self.schedule);
        if let Some(e) = &state.stopped {
            return Err(e.clone());
        }
        state.due = state.due.max(due);
        drop(state);
        self.updated.send_replace(());
        Ok(())
    }

    pub(crate) fn cancel(&self) {
        self.stop(error(ErrorKind::Cancelled));
    }
}

struct Registry {
    controller: Weak<Controller>,
    closed: bool,
}

struct Hub {
    runtime: Handle,
    registry: Mutex<Registry>,
    updated: watch::Sender<()>,
    ids: AtomicU64,
}

/// Only the session supervisor polls this future, so termination never detaches a heartbeat worker.
#[derive(Clone)]
pub(crate) struct Heartbeats(Arc<Hub>);

impl Heartbeats {
    pub(crate) fn new(runtime: Handle) -> Self {
        Self(Arc::new(Hub {
            runtime,
            registry: Mutex::new(Registry {
                controller: Weak::new(),
                closed: false,
            }),
            updated: watch::channel(()).0,
            ids: AtomicU64::new(1),
        }))
    }

    pub(crate) fn start(&self, config: TcpHeartbeatConfig) -> Result<TcpHeartbeatHandle> {
        crate::log_t!(LogType::TCP; "tcp.heartbeat.start", "expects_ack|failure_action",
            config.response.is_some(), format!("{:?}", config.action));
        let due = {
            let _runtime = self.0.runtime.enter();
            checked_time("tcp.heartbeat.send_timeout", config.send_timeout)?;
            if let Some((timeout, _)) = config.response.as_ref() {
                checked_time("tcp.heartbeat.response_timeout", *timeout)?;
            }
            checked_time("tcp.heartbeat.interval", config.interval)?
        };
        let mut registry = lock(&self.0.registry);
        if registry.closed {
            return Err(error(ErrorKind::Closed));
        }
        if registry
            .controller
            .upgrade()
            .is_some_and(|c| lock(&c.schedule).stopped.is_none())
        {
            return Err(error(ErrorKind::SessionAlreadyExists));
        }
        let controller = Arc::new(Controller {
            priority: config.priority,
            runtime: self.0.runtime.clone(),
            send_timeout: config.send_timeout,
            response_timeout: config.response.as_ref().map(|(timeout, _)| *timeout),
            retry: config.retry,
            action: config.action,
            schedule: Mutex::new(Schedule {
                callbacks: Callbacks {
                    factory: Some(config.factory),
                    matcher: config.response.map(|(_, m)| m),
                },
                interval: config.interval,
                due,
                stopped: None,
                cycle: None,
                probe: None,
            }),
            updated: watch::channel(()).0,
        });
        registry.controller = Arc::downgrade(&controller);
        drop(registry);
        self.0.updated.send_replace(());
        Ok(TcpHeartbeatHandle { controller })
    }

    pub(super) fn close(&self) {
        let mut registry = lock(&self.0.registry);
        registry.closed = true;
        let controller = std::mem::take(&mut registry.controller).upgrade();
        drop(registry);
        if let Some(controller) = controller {
            controller.stop(error(ErrorKind::Closed));
        }
        self.0.updated.send_replace(());
    }

    pub(super) fn inbound(&self, generation: u64, wire: &[u8]) -> Result<bool> {
        let controller = lock(&self.0.registry).controller.upgrade();
        match controller {
            Some(c) => c.inbound(generation, wire),
            None => Ok(false),
        }
    }

    pub(super) async fn run(&self, generation: u64, sender: &TcpSender) -> Result<()> {
        let mut updates = self.0.updated.subscribe();
        loop {
            let controller = {
                let registry = lock(&self.0.registry);
                if registry.closed {
                    return Err(error(ErrorKind::Closed));
                }
                registry
                    .controller
                    .upgrade()
                    .filter(|c| lock(&c.schedule).stopped.is_none())
            };
            if let Some(controller) = controller {
                // Downtime does not count toward the first periodic probe on a new connection.
                // Keep an explicit defer issued while waiting for this generation.
                {
                    let mut state = lock(&controller.schedule);
                    state.due = state
                        .due
                        .max(checked_time("tcp.heartbeat.interval", state.interval)?);
                }
                let _scope = Generation(&controller);
                tokio::select! {
                    biased;
                    _ = controller.stopped() => {}
                    result = controller.serve(&self.0.ids, generation, sender) => result?,
                }
            } else {
                let _ = updates.changed().await;
            }
        }
    }
}

struct Generation<'a>(&'a Controller);

impl Drop for Generation<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.0.schedule);
        state.due = Instant::now();
        // An explicit request still waiting for admission belongs to no generation.
        if state
            .cycle
            .as_ref()
            .is_some_and(|c| c.pending_until.is_some())
        {
            return;
        }
        let cycle = Controller::take_cycle(&mut state);
        drop(state);
        // Both the reader and writer may finish before the supervisor polls
        // the probe again (for example, a matched ACK immediately followed by
        // FIN). Preserve a confirmed receipt independently of wake ordering.
        let result = cycle
            .1
            .as_ref()
            .and_then(Probe::completed_result)
            .unwrap_or_else(|| Err(error(ErrorKind::NotConnected)));
        Controller::complete(cycle, result);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod ack_tests;

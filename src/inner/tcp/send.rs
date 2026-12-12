//! Admission, scheduling and local completion of application-framed TCP writes.

#[cfg(feature = "quality-doctor")]
mod observation;
#[cfg(feature = "quality-doctor")]
use crate::api::quality::PhaseKind;
mod chunks;
mod queue;
mod receipt;
mod retry;
pub(crate) use receipt::Receipt;

use crate::error::{ErrorKind, ErrorStage};
use crate::tcp::{Priority, ReplaySafety, TcpSendOptions, TcpSendReceipt, TcpSender};
use crate::{retry_core::RetryState, EnqueueError, LogType, NetError, Result};
use futures_util::FutureExt;
use queue::{Admission, Queue, Ticket};
use retry::{Operation, Owner};
use tokio::sync::watch;

type AttemptResult = oneshot::Receiver<Result<Instant>>;
use std::{
    future::{pending, poll_fn, Future},
    io,
    pin::{pin, Pin},
    sync::{Arc, Mutex, MutexGuard},
    task::Poll,
};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::oneshot,
    time::{sleep_until, Instant},
};

fn write_error(kind: ErrorKind) -> NetError {
    NetError::from(kind).with_stage(ErrorStage::Write)
}

async fn deadline_elapsed(deadline: Option<Instant>) {
    match deadline {
        Some(at) => sleep_until(at).await,
        None => pending().await,
    }
}

#[derive(Default)]
enum ControlWriteState {
    #[default]
    Pending,
    Written,
    Flushed(Instant),
}

/// The reader can observe a peer response before the send future gets polled
/// again. Publish wire progress in the same poll that accepts the last byte or
/// completes the flush. Only heartbeat writes need this synchronization.
#[derive(Default)]
pub(super) struct ControlWrite {
    state: Mutex<ControlWriteState>,
    #[cfg(feature = "quality-doctor")]
    pub(super) quality: Option<crate::module::quality::QualityProbe>,
}

impl ControlWrite {
    #[cfg(feature = "quality-doctor")]
    pub(super) fn observed(quality: Option<crate::module::quality::QualityProbe>) -> Self {
        Self {
            quality,
            ..Self::default()
        }
    }
    fn state(&self) -> MutexGuard<'_, ControlWriteState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(super) fn written(&self) -> bool {
        !matches!(*self.state(), ControlWriteState::Pending)
    }

    pub(super) fn flushed_at(&self) -> Option<Instant> {
        match *self.state() {
            ControlWriteState::Flushed(at) => Some(at),
            _ => None,
        }
    }

    async fn write<W: AsyncWrite + Unpin>(
        &self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<usize> {
        poll_fn(|cx| {
            let mut state = self.state();
            let result = Pin::new(&mut *writer).poll_write(cx, bytes);
            if let Poll::Ready(Ok(n)) = &result {
                if *n == bytes.len() {
                    *state = ControlWriteState::Written;
                }
            }
            result
        })
        .await
    }

    async fn flush<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> io::Result<Instant> {
        poll_fn(|cx| {
            let mut state = self.state();
            Pin::new(&mut *writer).poll_flush(cx).map_ok(|()| {
                let at = Instant::now();
                *state = ControlWriteState::Flushed(at);
                at
            })
        })
        .await
    }
}

#[derive(Clone)]
pub(crate) struct Sender {
    queue: Arc<Queue>,
    background: watch::Sender<()>,
    dispatch: receipt::Dispatch,
    runtime: tokio::runtime::Handle,
}

impl TcpSender {
    pub(crate) fn new(
        max_frame: usize,
        frames: usize,
        bytes: usize,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            inner: Sender {
                queue: Arc::new(Queue::new(max_frame, frames, bytes)),
                background: watch::Sender::new(()),
                dispatch: receipt::Dispatch::default(),
                runtime,
            },
        }
    }

    pub(super) fn ready(&self, generation: u64) {
        self.inner.queue.ready(generation);
    }

    pub(super) fn is_ready_generation(&self, generation: u64) -> bool {
        self.inner.queue.current(Some(generation)).is_ok()
    }

    pub(super) fn disconnected(&self, generation: u64) {
        self.inner.queue.disconnected(generation);
    }

    pub(super) fn close(&self, error: NetError) {
        self.inner.queue.close(error);
    }

    /// Only a successful admission takes a lease, under the same lock that
    /// closes admission. Rejected sends cannot delay the shutdown barrier.
    pub(super) async fn drain_sends(&self) {
        self.inner.background.closed().await;
        self.inner.dispatch.retire();
    }

    pub(crate) fn enqueue_application_frame(
        &self,
        wire: Vec<u8>,
        options: TcpSendOptions,
    ) -> std::result::Result<TcpSendReceipt, EnqueueError<Vec<u8>>> {
        let _runtime = self.inner.runtime.enter();
        let started = Instant::now();
        let managed = options.timeout.is_some()
            || (options.generation.is_none() && options.retry.max_attempts() > 1);
        let owner = if managed {
            Owner::Background(&self.inner.background)
        } else {
            Owner::Caller
        };
        let (operation, lease) =
            Operation::start(&self.inner.queue, wire, options, owner, started)?;
        #[cfg(feature = "quality-doctor")]
        let quality = operation.quality_ref();
        let result = if let Some(lease) = lease {
            let (reply, result) = oneshot::channel();
            self.inner.runtime.spawn(async move {
                let _lease = lease;
                let outcome = std::panic::AssertUnwindSafe(operation.finish())
                    .catch_unwind().await.unwrap_or_else(|panic| {
                        crate::common::retirement::discard_panic_payload(panic);
                        crate::log_e!(LogType::TCP; "tcp.send.background", "error_kind", "Internal");
                        // A write may already have been attempted. Never replay on panic.
                        Err(NetError::with_source(ErrorKind::DeliveryUnknown, write_error(ErrorKind::Internal))
                            .with_stage(ErrorStage::Write))
                    });
                let _ = reply.send(outcome);
            });
            result
        } else {
            operation.into_receipt()
        };
        self.inner.queue.wake_writer();
        Ok(TcpSendReceipt {
            #[cfg(feature = "quality-doctor")]
            quality,
            result: Receipt::new(result, self.inner.dispatch.clone()),
        })
    }

    async fn on_engine<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        // Only the engine owns timers. Polling on a non-Tokio executor (or another Tokio
        // runtime) must still register queue deadlines and retry sleeps with this runtime.
        let mut send = pin!(operation);
        self.inner.dispatch.isolate(poll_fn(|cx| {
            let _runtime = self.inner.runtime.enter();
            send.as_mut().poll(cx)
        }))
        .await
        .inspect_err(|error| {
            crate::log_e!(LogType::TCP; "tcp.send", "error_kind|error_stage",
                format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
        })
    }

    pub(crate) async fn send_application_frame(
        &self,
        wire: Vec<u8>,
        options: TcpSendOptions,
    ) -> Result<()> {
        self.on_engine(self.send(wire, options, None))
            .await
            .map(|_| ())
    }

    pub(super) async fn control_frame(
        &self,
        wire: Vec<u8>,
        priority: Priority,
        generation: u64,
        deadline: Instant,
        progress: Arc<ControlWrite>,
    ) -> Result<Instant> {
        self.send(
            wire,
            TcpSendOptions::new(priority).with_generation(generation),
            Some((progress, deadline)),
        )
        .await
    }

    async fn send(
        &self,
        wire: Vec<u8>,
        options: TcpSendOptions,
        control: Option<(Arc<ControlWrite>, Instant)>,
    ) -> Result<Instant> {
        let started = Instant::now();
        let owner = control.map_or(Owner::Caller, |(write, at)| Owner::Control(write, at));
        let (operation, _) = Operation::start(&self.inner.queue, wire, options, owner, started)
            .map_err(EnqueueError::into_error)?;
        self.inner.queue.wake_writer();
        operation.finish().await
    }

    async fn attempt(
        &self,
        generation: u64,
        admission: &Arc<Admission>,
        priority: Priority,
        deadline: Option<Instant>,
        retry: Option<ReplaySafety>,
    ) -> Result<Instant> {
        let result = async {
            let (ticket, result) = self.inner.queue.enqueue(
                generation,
                admission.clone(),
                priority,
                deadline,
                retry,
            )?;
            Self::wait_attempt(ticket, result, deadline).await
        }
        .await;
        #[cfg(feature = "quality-doctor")]
        if let Some(trace) = admission.trace.get() {
            trace.finish(result.as_ref().err());
        }
        #[cfg(feature = "quality-doctor")]
        let result = result.map_err(|e| admission.correlate(e));
        result
    }

    async fn wait_attempt(
        mut ticket: Ticket,
        mut result: AttemptResult,
        deadline: Option<Instant>,
    ) -> Result<Instant> {
        tokio::select! {
            biased;
            result = &mut result => {
                ticket.disarm();
                return resolved(result);
            },
            _ = deadline_elapsed(deadline) => {}
        }
        if ticket.withdraw() {
            return Err(write_error(ErrorKind::TimedOut));
        }
        // A claimed frame owns its deadline and classifies its own write outcome.
        resolved(result.await)
    }

    /// One writer per physical generation. On error the supervisor discards its socket.
    pub(super) async fn write_loop<W: AsyncWrite + Unpin>(
        &self,
        generation: u64,
        writer: &mut W,
    ) -> Result<()> {
        loop {
            let entry = self.inner.queue.next(generation).await?;
            let mut attempt = WriteAttempt::new(entry);
            if attempt
                .entry
                .deadline
                .is_some_and(|end| end <= Instant::now())
            {
                attempt.complete(Err(write_error(ErrorKind::TimedOut)));
                continue;
            }
            let deadline = attempt.entry.deadline;
            let write = tokio::select! {
                biased;
                _ = deadline_elapsed(deadline) => Err(write_error(ErrorKind::TimedOut)),
                done = attempt.write(writer) => done,
            };
            match write {
                Ok(flushed) => attempt.complete(Ok(flushed)),
                Err(error) => {
                    // Prevent a new admission to the broken stream before waking its send waiter.
                    self.disconnected(generation);
                    let caller_error = attempt.failure(error.clone());
                    attempt.complete(Err(caller_error));
                    return Err(error);
                }
            }
        }
    }
}

pub(crate) fn resolved(
    value: std::result::Result<Result<Instant>, oneshot::error::RecvError>,
) -> Result<Instant> {
    value.unwrap_or_else(|_| Err(write_error(ErrorKind::Closed)))
}

struct WriteAttempt {
    entry: queue::Entry,
    accepted: usize,
    application_write_started: bool,
}

impl WriteAttempt {
    fn new(entry: queue::Entry) -> Self {
        Self {
            entry,
            accepted: 0,
            application_write_started: false,
        }
    }

    fn check_deadline(&self, at: Instant) -> Result<()> {
        if self.entry.deadline.is_some_and(|end| at >= end) {
            return Err(write_error(ErrorKind::TimedOut));
        }
        Ok(())
    }

    async fn write<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> Result<Instant> {
        let bytes = self.entry.frame.wire()?;
        #[cfg(feature = "quality-doctor")]
        let writing = self.entry.frame.probe().map(|probe| {
            probe.mark(PhaseKind::StartSend);
            if self.entry.frame.control.is_some() {
                probe.mark(PhaseKind::HeartbeatWriteStarted);
            }
            probe.phase(PhaseKind::Write)
        });
        while self.accepted < bytes.len() {
            // A Ready write need not yield to the outer timer, even across
            // several partial writes or a slow synchronous TLS record.
            self.check_deadline(Instant::now())?;
            let remaining = &bytes[self.accepted..];
            let amount = match &self.entry.frame.control {
                Some(progress) => progress.write(writer, remaining).await,
                None => {
                    // Even the first write can expose a prefix without reporting a byte count.
                    self.application_write_started = true;
                    writer.write(remaining).await
                }
            }
            .map_err(|e| NetError::from(e).with_stage(ErrorStage::Write))?;
            if amount == 0 {
                return Err(NetError::from(io::Error::from(io::ErrorKind::WriteZero))
                    .with_stage(ErrorStage::Write));
            }
            self.accepted += amount;
        }
        self.check_deadline(Instant::now())?;
        #[cfg(feature = "quality-doctor")]
        drop(writing);
        #[cfg(feature = "quality-doctor")]
        let _flush = self
            .entry
            .frame
            .probe()
            .map(|probe| probe.phase(PhaseKind::Flush));
        let flushed = match &self.entry.frame.control {
            Some(progress) => progress.flush(writer).await,
            None => writer.flush().await.map(|()| Instant::now()),
        }
        .map_err(|e| NetError::from(e).with_stage(ErrorStage::Write))?;
        self.check_deadline(flushed)?;
        Ok(flushed)
    }

    fn failure(&self, cause: NetError) -> NetError {
        if self.application_write_started || self.accepted != 0 {
            NetError::with_source(ErrorKind::DeliveryUnknown, cause).with_stage(ErrorStage::Write)
        } else {
            cause
        }
    }

    fn complete(&mut self, result: Result<Instant>) {
        self.entry.complete(result);
    }
}

impl Drop for WriteAttempt {
    fn drop(&mut self) {
        let error = self.failure(write_error(ErrorKind::NotConnected));
        self.complete(Err(error));
    }
}

#[cfg(test)]
mod tests;

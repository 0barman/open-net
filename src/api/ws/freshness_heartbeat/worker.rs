use super::{FreshnessHeartbeatConfig, FreshnessHeartbeatSnapshot, Observations};
use crate::error::{ErrorKind, ErrorStage, ReceiveError};
use crate::retry::RetrySetting;
use crate::subscription::StateReceiver;
use crate::ws::{
    ApplicationHeartbeatMatcher, CancellationGroup, ConnectionId, ConnectionSnapshot,
    DeliveryEvidence, DisconnectedPolicy, IncomingMessage, Message, MessageReceiver, SendOptions,
    Sender,
};
use crate::{NetError, Result};
use futures_util::future::{Fuse, FusedFuture, FutureExt};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{sleep_until, Instant as TimerInstant};
use tokio_util::sync::CancellationToken;

pub(super) async fn run(
    sender: Sender,
    receiver: MessageReceiver,
    mut states: StateReceiver<ConnectionSnapshot>,
    config: FreshnessHeartbeatConfig,
    observations: Arc<Observations>,
    ticks: broadcast::Sender<FreshnessHeartbeatSnapshot>,
    cancel: CancellationToken,
) -> Result<()> {
    let closed = sender.runtime.closed_token();
    let work = async {
        // The existing subscription executor dispatches one callback at a time
        // on the client's bounded data-callback pool, outside the I/O runtime.
        let (failure, mut faults) = mpsc::channel(1);
        let owner = Arc::downgrade(&sender.runtime);
        let matcher = config.matcher.clone();
        let stopping = cancel.clone();
        let matched = observations.clone();
        let subscription = receiver.into_callback(move |context, input| {
            let Some(runtime) = owner.upgrade() else {
                return;
            };
            if stopping.is_cancelled() || runtime.is_closed() {
                return;
            }
            let result = recognize(&runtime, &matcher, input).and_then(|response| {
                if let Some((origin, received_at)) = response {
                    // The matcher ran outside every lock. Recheck its physical
                    // connection at the point where the match becomes visible.
                    matched.record_if_current(origin, received_at, || {
                        if stopping.is_cancelled() || runtime.is_closed() {
                            Ok(None)
                        } else {
                            runtime.current_connection_id()
                        }
                    })?;
                }
                Ok(())
            });
            if let Err(error) = result {
                let _ = failure.try_send(error);
                context.unsubscribe();
            }
        })?;
        let mut generation = None;
        let mut due = TimerInstant::now();
        // Keep the write in this task so matches, lifecycle changes and ticks
        // remain observable even while admission or the transport is blocked.
        let write = Fuse::terminated();
        tokio::pin!(write);
        loop {
            if cancel.is_cancelled() || sender.is_closed() {
                return Ok(());
            }
            let current = sender.runtime.current_connection_id()?;
            if current != generation {
                write.set(Fuse::terminated());
                generation = current;
                observations.set_connection(current);
                due = TimerInstant::now();
            }
            tokio::select! {
                state = states.recv() => {
                    if state?.is_none() {
                        return Ok(());
                    }
                }
                error = faults.recv() => {
                    return match error {
                        Some(error) => Err(error),
                        None => subscription.close().await,
                    };
                }
                _ = sleep_until(due), if generation.is_some() => {
                    let Some(expected) = generation else { continue };
                    let sample = observations.snapshot();
                    if sample.connection_id() != Some(expected) || sender.runtime.current_connection_id()? != Some(expected) {
                        continue;
                    }
                    let _ = ticks.send(sample);
                    due = next_deadline(due, TimerInstant::now(), config.interval)?;
                    if write.is_terminated() {
                        write.set(probe(&sender, &config.payload, config.send_timeout, expected, &cancel).fuse());
                    }
                }
                result = &mut write, if !write.is_terminated() => {
                    if let Err(error) = result {
                        if !link_interruption(&error) {
                            return Err(error);
                        }
                        crate::log_e!(crate::LogType::WSC; "ws.freshness.probe",
                            "session_id|connection_id|kind", sender.session_id().as_u64(),
                            generation.map(ConnectionId::as_u64), format!("{:?}", error.kind()));
                    }
                }
            }
        }
    };
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Ok(()),
        _ = closed.cancelled() => Ok(()),
        result = work => result,
    };
    observations.set_connection(None);
    // Session cancellation is published before closed_token is signalled. An
    // already-admitted write or subscription may have noticed it first.
    match result {
        Err(error)
            if (cancel.is_cancelled() || sender.is_closed())
                && matches!(
                    error.kind(),
                    ErrorKind::Cancelled
                        | ErrorKind::Closed
                        | ErrorKind::NotConnected
                        | ErrorKind::QueueClosed
                ) =>
        {
            Ok(())
        }
        result => result,
    }
}

fn next_deadline(due: TimerInstant, now: TimerInstant, period: Duration) -> Result<TimerInstant> {
    let out_of_range =
        || NetError::config("freshness_heartbeat.interval", "exceeds the timer range");
    let next = due.checked_add(period).ok_or_else(out_of_range)?;
    if next > now {
        return Ok(next);
    }
    // Keep the original phase, including when several short periods fit within
    // Tokio's five-millisecond missed-tick tolerance.
    let elapsed = now.saturating_duration_since(due);
    let remainder = elapsed
        .as_nanos()
        .checked_rem(period.as_nanos())
        .ok_or_else(out_of_range)?;
    const NANOS_PER_SECOND: u128 = 1_000_000_000;
    // The remainder is smaller than a Duration, and its subsecond part fits u32.
    let remainder = Duration::new(
        (remainder / NANOS_PER_SECOND) as u64,
        (remainder % NANOS_PER_SECOND) as u32,
    );
    now.checked_add(period.saturating_sub(remainder))
        .ok_or_else(out_of_range)
}

fn link_interruption(error: &NetError) -> bool {
    match error.kind() {
        ErrorKind::Io
        | ErrorKind::DeliveryUnknown
        | ErrorKind::NotConnected
        | ErrorKind::Closed
        | ErrorKind::Cancelled => true,
        ErrorKind::TimedOut => {
            error.context().stage == Some(ErrorStage::Write)
                || error.ws_timeout_phase() == Some(crate::ws::WsTimeoutPhase::Write)
        }
        _ => false,
    }
}

fn recognize(
    runtime: &crate::module::ws_client::session_runtime::SessionRuntime,
    matcher: &ApplicationHeartbeatMatcher,
    input: std::result::Result<IncomingMessage, ReceiveError>,
) -> Result<Option<(ConnectionId, SystemTime)>> {
    let message = input.map_err(NetError::from)?;
    let origin = message.connection_id();
    if message.message().is_none() || runtime.current_connection_id()? != Some(origin) {
        return Ok(None);
    }
    let matched = catch_unwind(AssertUnwindSafe(|| matcher(&message)))
        .map_err(|_| NetError::from(ErrorKind::CallbackPanicked).with_stage(ErrorStage::Receive))?;
    Ok(matched.then_some((origin, message.received_at())))
}

pub(super) async fn probe(
    sender: &Sender,
    payload: &Message,
    send_timeout: Duration,
    expected: ConnectionId,
    cancel: &CancellationToken,
) -> Result<bool> {
    let closed = sender.runtime.closed_token();
    let write = async {
        if sender.runtime.current_connection_id()? != Some(expected) {
            return Ok(false);
        }
        let group = CancellationGroup::new();
        // Cancels an admitted operation even if this future is dropped after
        // commit while waiting for local write confirmation.
        let _cancel_on_drop = group.cancel_on_drop();
        let deadline = Instant::now().checked_add(send_timeout).ok_or_else(|| {
            NetError::config(
                "freshness_heartbeat.send_timeout",
                "exceeds the deadline range",
            )
        })?;
        let options = SendOptions {
            disconnected: DisconnectedPolicy::Reject,
            retry_setting: RetrySetting::Disabled,
            enqueue_timeout: Some(send_timeout),
            write_timeout: send_timeout,
            deadline: Some(deadline),
            cancellation: Some(group),
            ..SendOptions::default()
        };
        let reservation = match sender
            .message(payload.clone())
            .options(options)
            .prepare()
            .await
        {
            Ok(reservation) => reservation,
            Err(failure) => {
                return disconnected(
                    sender,
                    expected,
                    failure.into_error(),
                    DeliveryEvidence::NotStarted,
                    cancel,
                )
            }
        };
        // Reject pins the reservation to its admission generation. Checking
        // after prepare, before publication, prevents an A probe writing to B.
        if sender.runtime.current_connection_id()? != Some(expected) {
            return Ok(false);
        }
        let receipt = match reservation.commit() {
            Ok(receipt) => receipt,
            Err(error) => {
                return disconnected(
                    sender,
                    expected,
                    error,
                    DeliveryEvidence::NotStarted,
                    cancel,
                )
            }
        };
        match receipt.written_connection().await {
            Ok(writer) if writer == expected => Ok(true),
            Ok(_) => Err(NetError::from(ErrorKind::Internal).with_stage(ErrorStage::Write)),
            Err(error) => disconnected(sender, expected, error, receipt.state()?.delivery, cancel),
        }
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(NetError::from(ErrorKind::Cancelled)),
        _ = closed.cancelled() => Err(NetError::from(ErrorKind::Closed)),
        result = write => result,
    }
}

fn disconnected(
    sender: &Sender,
    expected: ConnectionId,
    error: NetError,
    delivery: DeliveryEvidence,
    cancel: &CancellationToken,
) -> Result<bool> {
    // A retired writer can cancel its operation before any bytes entered the transport.
    let writer_cancelled = error.kind() == ErrorKind::Cancelled
        && error.context().stage == Some(ErrorStage::Write)
        && error.context().connection_id == Some(expected);
    if delivery == DeliveryEvidence::NotStarted
        && (matches!(error.kind(), ErrorKind::NotConnected | ErrorKind::Closed) || writer_cancelled)
        && !cancel.is_cancelled()
        && !sender.is_closed()
        && sender.runtime.current_connection_id()? != Some(expected)
    {
        return Ok(false);
    }
    Err(error)
}

#[cfg(all(test, open_net_demo_freshness_tests))]
mod tests {
    include!("../../../../../open-net-demo/tests/ws_freshness_unit/worker_test.rs");
}

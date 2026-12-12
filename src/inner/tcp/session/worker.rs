use super::framing::{FrameLength, Frames};
use super::inbox::InboxSender;
use super::HandshakeIo;
use crate::error::{ErrorKind, ErrorStage};
use crate::inner::tcp::heartbeat::Heartbeats;
use crate::retry::RetryDecision;
use crate::retry_core::RetryState;
use crate::tcp::{
    TcpClient, TcpEndpoint, TcpHandshakeIo, TcpSender, TcpSessionOptions, TcpSessionState,
};
use crate::{LogType, NetError, Result};
use futures_util::FutureExt;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::task::JoinSet;

pub(super) struct SessionWorker {
    #[cfg(feature = "quality-doctor")]
    pub(super) quality: crate::inner::tcp::quality::TcpQuality,
    pub(super) client: TcpClient,
    pub(super) endpoint: TcpEndpoint,
    pub(super) options: TcpSessionOptions,
    pub(super) frame_len: FrameLength,
    pub(super) sender: TcpSender,
    pub(super) heartbeat: Heartbeats,
    pub(super) messages: InboxSender,
    pub(super) updates: watch::Sender<TcpSessionState>,
}

struct Stops {
    session: watch::Receiver<bool>,
    client: watch::Receiver<bool>,
}

impl Stops {
    async fn wait(&mut self) {
        tokio::select! {
            _ = self.session.wait_for(|closing| *closing) => {},
            _ = self.client.wait_for(|closing| *closing) => {},
        }
    }
}

enum End {
    Stopped,
    PeerEof,
}

impl SessionWorker {
    pub(super) async fn run(self, session: watch::Receiver<bool>, client: watch::Receiver<bool>) {
        let mut stops = Stops { session, client };
        let outcome = AssertUnwindSafe(self.drive(&mut stops))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| {
                crate::common::retirement::discard_panic_payload(payload);
                Err(NetError::from(ErrorKind::CallbackPanicked))
            });
        self.sender.close(
            outcome
                .as_ref()
                .err()
                .cloned()
                .unwrap_or_else(|| NetError::from(ErrorKind::Closed)),
        );
        self.heartbeat.close();
        self.sender.drain_sends().await;
        self.updates.send_replace(match outcome {
            Ok(()) => {
                crate::log_s!(LogType::TCP; "tcp.session.state", "state", "closed");
                TcpSessionState::Closed
            }
            Err(error) => {
                crate::log_e!(LogType::TCP; "tcp.session.state", "state|error_kind|error_stage",
                    "failed", format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
                TcpSessionState::Failed(error)
            }
        });
    }

    async fn drive(&self, stop: &mut Stops) -> Result<()> {
        let mut generation = 0u64;
        let schedule = self.options.retry.clone().unwrap_or_default();
        let mut retry = RetryState::new(schedule.clone());
        #[cfg(feature = "quality-doctor")]
        let mut pending = None;
        loop {
            retry
                .begin_attempt()
                .map_err(|err| NetError::with_source(ErrorKind::Internal, err))?;
            crate::log_s!(LogType::TCP; "tcp.session.state", "state|attempt", "connecting", retry.attempts());
            self.updates.send_replace(TcpSessionState::Connecting);
            #[cfg(feature = "quality-doctor")]
            let observation = pending.take().unwrap_or_else(|| self.quality.connection());
            #[cfg(feature = "quality-doctor")]
            if let Some(probe) = &observation.0 {
                probe.cycle(generation.saturating_add(1));
                probe.attempt(u64::from(retry.attempts()));
            }
            let dial = self.open_connection(
                #[cfg(feature = "quality-doctor")]
                observation.0.as_ref(),
            );
            let open = tokio::select! {
                biased;
                _ = stop.wait() => return Ok(()),
                result = dial => result,
            };
            #[cfg(feature = "quality-doctor")]
            let open = observation.complete(open, generation.checked_add(1));
            let previously_ready = open.is_ok();
            let ended = match open {
                Ok(io) => {
                    generation = generation
                        .checked_add(1)
                        .ok_or_else(|| NetError::from(ErrorKind::ResourceExhausted))?;
                    self.sender.ready(generation);
                    crate::log_s!(LogType::TCP; "tcp.session.state", "state|generation", "ready", generation);
                    self.updates
                        .send_replace(TcpSessionState::Ready(generation));
                    let control = io.connection.control.clone();
                    let end = self
                        .run_io(io.connection, io.frames, generation, stop)
                        .await;
                    if matches!(end, Ok(End::Stopped)) {
                        // Both I/O owners have retired. Give an idle TLS stream a
                        // chance to send close_notify, without waiting on a stalled peer.
                        let _ = std::future::poll_fn(|cx| control.poll_shutdown(cx)).now_or_never();
                    }
                    end
                }
                Err(error) => Err(error),
            };
            let error = match &ended {
                Ok(End::Stopped) => return Ok(()),
                Ok(End::PeerEof) => NetError::from(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "peer closed the managed TCP connection",
                ))
                .with_stage(ErrorStage::Receive),
                Err(error) => error.clone(),
            };
            if self.options.retry.is_none()
                || (!previously_ready && !retry.can_retry())
                || !self.retryable(&error)?
            {
                return ended.map(|_| ());
            }
            if previously_ready {
                // A connection already serving traffic is outside the new outage
                // budget. Its loss starts a new recovery cycle at attempt one.
                crate::log_s!(LogType::TCP; "tcp.session.reconnect", "state|generation|error_kind|error_stage",
                    "disconnected", generation, format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
                retry = RetryState::new(schedule.clone());
                continue;
            }
            let delay = retry
                .next_delay()
                .map_err(|err| NetError::with_source(ErrorKind::Internal, err))?
                .ok_or_else(|| NetError::from(ErrorKind::RetryExhausted))?;
            let at = tokio::time::Instant::now()
                .checked_add(delay)
                .ok_or_else(|| {
                    NetError::config("tcp.reconnect", "retry delay exceeds the clock range")
                })?;
            crate::log_s!(LogType::TCP; "tcp.session.reconnect", "state|attempt|delay_ms|error_kind|error_stage",
                "backing_off", retry.attempts(), u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
            self.updates.send_replace(TcpSessionState::BackingOff);
            #[cfg(feature = "quality-doctor")]
            let _backoff = {
                let next = pending.insert(self.quality.connection());
                next.0
                    .as_ref()
                    .map(|p| p.phase(crate::quality::PhaseKind::Backoff))
            };
            tokio::select! {
                biased;
                _ = stop.wait() => return Ok(()),
                () = tokio::time::sleep_until(at) => {},
            }
        }
    }

    async fn open_connection(
        &self,
        #[cfg(feature = "quality-doctor")] quality: Option<&crate::module::quality::QualityProbe>,
    ) -> Result<HandshakeIo> {
        // The session supervisor already runs on the client's runtime. Owning
        // the dial future here makes cancellation drop even a half-open TLS
        // stream before the supervisor publishes the terminal state.
        let connection = crate::inner::tcp::raw::connect_on_runtime(
            &self.client,
            self.endpoint.clone(),
            Default::default(),
            #[cfg(feature = "quality-doctor")]
            quality.cloned(),
        )
        .await?;
        let mut io = TcpHandshakeIo {
            inner: HandshakeIo {
                connection,
                frames: Frames::new(self.frame_len.clone(), self.options.max_frame),
            },
        };
        if let Some(login) = &self.options.handshake {
            crate::log_s!(LogType::TCP; "tcp.session.state", "state", "handshaking");
            self.updates.send_replace(TcpSessionState::Handshaking);
            #[cfg(feature = "quality-doctor")]
            let _phase = quality.map(|p| p.phase(crate::quality::PhaseKind::Provider));
            tokio::time::timeout(self.options.handshake_timeout, login(&mut io))
                .await
                .map_err(|_| {
                    NetError::from(ErrorKind::TimedOut).with_stage(ErrorStage::Response)
                })??;
        }
        Ok(io.inner)
    }

    fn retryable(&self, error: &NetError) -> Result<bool> {
        if matches!(
            error.kind(),
            ErrorKind::Closed
                | ErrorKind::EngineDropped
                | ErrorKind::Cancelled
                | ErrorKind::QueueFull
                | ErrorKind::Tls
                | ErrorKind::InvalidConfig
                | ErrorKind::InvalidInput
                | ErrorKind::CallbackPanicked
                | ErrorKind::ItemTooLarge
        ) {
            return Ok(false);
        }
        let decision = if let Some(classify) = &self.options.classifier {
            catch_unwind(AssertUnwindSafe(|| classify(error))).map_err(|payload| {
                crate::common::retirement::discard_panic_payload(payload);
                NetError::from(ErrorKind::CallbackPanicked).with_stage(ErrorStage::Provider)
            })?
        } else {
            RetryDecision::Default
        };
        Ok(match decision {
            RetryDecision::Retry => true,
            RetryDecision::Stop => false,
            RetryDecision::Default => matches!(
                error.kind(),
                ErrorKind::Dns
                    | ErrorKind::Io
                    | ErrorKind::TimedOut
                    | ErrorKind::NotConnected
                    | ErrorKind::DeliveryUnknown
            ),
        })
    }

    async fn run_io<Io>(
        &self,
        connection: Io,
        mut frames: Frames,
        generation: u64,
        stop: &mut Stops,
    ) -> Result<End>
    where
        Io: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (mut read, mut write) = tokio::io::split(connection);
        let mut tasks = JoinSet::new();
        let messages = self.messages.clone();
        #[cfg(feature = "quality-doctor")]
        let quality = self.quality.clone();
        let heartbeat = self.heartbeat.clone();
        tasks.spawn(async move {
            while let Some(frame) = frames.next(&mut read).await? {
                if !heartbeat.inbound(generation, &frame)? {
                    #[cfg(feature = "quality-doctor")]
                    let observation =
                        quality.begin(crate::api::quality::QualityOperationKind::TcpReceive);
                    #[cfg(feature = "quality-doctor")]
                    let routing = observation.as_ref().map(|probe| {
                        probe.connection(generation);
                        probe.bytes(frame.len() as u64);
                        probe.mark(crate::api::quality::PhaseKind::PayloadReceived);
                        probe.phase(crate::api::quality::PhaseKind::ResponseRouting)
                    });
                    let result = messages.try_send(generation, frame);
                    #[cfg(feature = "quality-doctor")]
                    if let Some(probe) = observation {
                        drop(routing);
                        match &result {
                            Ok(()) => probe.result(crate::api::quality::QualityOutcome::Success),
                            Err(e) => probe.error(e),
                        }
                        probe.finish();
                    }
                    result?;
                }
            }
            Ok(End::PeerEof)
        });
        let sender = self.sender.clone();
        tasks.spawn(async move {
            sender.write_loop(generation, &mut write).await?;
            Ok(End::Stopped)
        });
        let ended = tokio::select! {
            biased;
            _ = stop.wait() => Ok(End::Stopped),
            result = tasks.join_next() => match result {
                Some(Ok(outcome)) => outcome,
                Some(Err(error)) => Err(NetError::with_source(ErrorKind::Internal, error)),
                None => Err(NetError::from(ErrorKind::Internal)),
            },
            result = AssertUnwindSafe(self.heartbeat.run(generation, &self.sender)).catch_unwind() => match result {
                Ok(outcome) => outcome.map(|_| End::Stopped),
                Err(payload) => {
                    crate::common::retirement::discard_panic_payload(payload);
                    Err(NetError::from(ErrorKind::CallbackPanicked).with_stage(ErrorStage::Heartbeat))
                },
            },
        };
        // Retire this generation before worker cleanup or user retry
        // classification. Either may take time while callers observe state.
        self.sender.disconnected(generation);
        if self.options.retry.is_some() && !matches!(ended, Ok(End::Stopped)) {
            self.updates.send_replace(TcpSessionState::BackingOff);
        }
        // Closing, losing a transport or replacing its generation always waits
        // for both owners of the physical connection, even after a partial write.
        tasks.shutdown().await;
        ended
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::runtime::Handle;

    #[tokio::test(flavor = "current_thread")]
    async fn blocked_writer_does_not_prevent_reading_an_incoming_frame() {
        tokio::time::timeout(Duration::from_secs(5), async {
            // These capacities force the writer to park, independently of OS socket settings.
            let (socket, mut peer) = tokio::io::duplex(3);
            let sender = TcpSender::new(32, 4, 128, Handle::current());
            sender.ready(1);
            let (messages, mut inbox) = super::super::inbox::channel(4, None);
            let (updates, _) = watch::channel(TcpSessionState::Ready(1));
            let frame_len: FrameLength =
                Arc::new(|bytes| Ok(bytes.first().map(|&n| usize::from(n))));
            let frames = Frames::new(frame_len.clone(), 32);
            let worker = SessionWorker {
                #[cfg(feature = "quality-doctor")]
                quality: Default::default(),
                client: TcpClient::new(Default::default(), Handle::current()),
                endpoint: TcpEndpoint::plain("127.0.0.1:1"),
                options: Default::default(),
                frame_len,
                sender: sender.clone(),
                heartbeat: Heartbeats::new(Handle::current()),
                messages,
                updates,
            };
            let (stop, session_stop) = watch::channel(false);
            let (_client, client_stop) = watch::channel(false);
            let workers = tokio::spawn(async move {
                worker
                    .run_io(
                        socket,
                        frames,
                        1,
                        &mut Stops {
                            session: session_stop,
                            client: client_stop,
                        },
                    )
                    .await
            });
            let send = tokio::spawn(async move {
                sender
                    .send_frame(vec![5, 1, 2, 3, 4], crate::tcp::Priority::Normal)
                    .await
            });
            assert_eq!(peer.read_u8().await.unwrap(), 5);
            peer.write_all(&[2, 7]).await.unwrap();
            assert_eq!(inbox.recv().await.unwrap(), (1, vec![2, 7]));
            assert!(
                !send.is_finished(),
                "only four bytes fit before the peer reads again"
            );
            let mut rest = [0; 4];
            peer.read_exact(&mut rest).await.unwrap();
            assert_eq!(rest, [1, 2, 3, 4]);
            send.await.unwrap().unwrap();
            stop.send_replace(true);
            assert!(matches!(workers.await.unwrap(), Ok(End::Stopped)));
        })
        .await
        .unwrap();
    }
}

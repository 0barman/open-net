//! Resources and control flow of one managed session.
mod framing;
mod handshake;
mod inbox;
#[cfg(test)]
mod tests;
mod worker;

use crate::error::ErrorKind;
use crate::inner::tcp::heartbeat::Heartbeats;
use crate::tcp::{
    TcpClient, TcpEndpoint, TcpHeartbeatConfig, TcpHeartbeatHandle, TcpSender, TcpSessionOptions,
    TcpSessionState,
};
use crate::{LogType, NetError, Result};
pub(crate) use framing::HandshakeIo;
pub(crate) use handshake::Handshake;
use std::{io, sync::Arc};
use tokio::sync::watch;

pub(crate) type ReconnectClassifier =
    dyn Fn(&NetError) -> crate::retry::RetryDecision + Send + Sync;

pub(crate) struct Session {
    pub(crate) sender: TcpSender,
    heartbeat: Heartbeats,
    inbox: inbox::InboxReceiver,
    pub(crate) state: watch::Receiver<TcpSessionState>,
    stop: watch::Sender<bool>,
}

impl Session {
    pub(crate) fn start<F>(
        client: &TcpClient,
        endpoint: TcpEndpoint,
        options: TcpSessionOptions,
        frame_len: F,
    ) -> Result<Self>
    where
        F: Fn(&[u8]) -> io::Result<Option<usize>> + Send + Sync + 'static,
    {
        crate::log_t!(LogType::TCP; "tcp.session.start", "handshake|reconnect|max_frame_len",
            options.handshake.is_some(), options.retry.is_some(), options.max_frame);
        let log_start_error = |error: &NetError| {
            crate::log_e!(LogType::TCP; "tcp.session.start", "error_kind|error_stage",
                format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
        };
        options.validate().inspect_err(log_start_error)?;
        let sender = TcpSender::new(
            options.max_frame,
            options.send_count,
            options.send_bytes,
            client.runtime().clone(),
        );
        #[cfg(feature = "quality-doctor")]
        let quality = client.session_quality();
        #[cfg(feature = "quality-doctor")]
        sender.bind_quality(quality.clone());
        let heartbeat = Heartbeats::new(client.runtime().clone());
        let (messages, inbox) = inbox::channel(options.receive_count, options.receive_bytes);
        let (updates, state) = watch::channel(TcpSessionState::Connecting);
        let (stop, stopped) = watch::channel(false);
        let worker = worker::SessionWorker {
            #[cfg(feature = "quality-doctor")]
            quality,
            client: client.clone(),
            endpoint,
            options,
            frame_len: Arc::new(frame_len),
            sender: sender.clone(),
            heartbeat: heartbeat.clone(),
            messages,
            updates,
        };
        let client_closing = client.closing();
        client
            .spawn_managed(worker.run(stopped, client_closing))
            .inspect_err(log_start_error)?;
        Ok(Self {
            sender,
            heartbeat,
            inbox,
            state,
            stop,
        })
    }

    pub(crate) fn start_heartbeat(&self, config: TcpHeartbeatConfig) -> Result<TcpHeartbeatHandle> {
        self.heartbeat.start(config).inspect_err(|error| {
            crate::log_e!(LogType::TCP; "tcp.heartbeat.start", "error_kind|error_stage",
                format!("{:?}", error.kind()), error.context().stage.map(|stage| format!("{stage:?}")));
        })
    }

    pub(crate) async fn wait_ready(&self) -> Result<u64> {
        let mut state = self.state.clone();
        let snapshot = state
            .wait_for(|s| match s {
                // The writer can revoke admission on I/O failure before the
                // supervisor receives its exit and publishes the next state.
                TcpSessionState::Ready(generation) => self.sender.is_ready_generation(*generation),
                TcpSessionState::Closed | TcpSessionState::Failed(_) => true,
                _ => false,
            })
            .await
            .map_err(|_| NetError::from(ErrorKind::RuntimeUnavailable))?;
        match &*snapshot {
            TcpSessionState::Ready(generation) => Ok(*generation),
            TcpSessionState::Failed(error) => Err(error.clone()),
            _ => Err(NetError::from(ErrorKind::Closed)),
        }
    }

    pub(crate) async fn recv_frame(&mut self) -> Result<Option<(u64, Vec<u8>)>> {
        if let Some(item) = self.inbox.recv().await {
            return Ok(Some(item));
        }
        let terminal = ::tokio::sync::watch::Receiver::borrow(&self.state).terminal_result();
        terminal
            .unwrap_or_else(|| Err(NetError::from(ErrorKind::RuntimeUnavailable)))
            .map(|()| None)
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.request_close();
        let mut state = self.state.clone();
        let snapshot = state
            .wait_for(|s| s.terminal_result().is_some())
            .await
            .map_err(|_| NetError::from(ErrorKind::RuntimeUnavailable))?;
        snapshot
            .terminal_result()
            .unwrap_or_else(|| Err(NetError::from(ErrorKind::Internal)))
    }

    pub(crate) fn request_close(&self) {
        self.stop.send_replace(true);
    }
}

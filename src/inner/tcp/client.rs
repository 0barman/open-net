use super::connection::ConnectionControl;
use crate::tcp::{TcpClient, TcpClientConfig, TcpConnection};
use crate::{error::ErrorKind, NetError, Result};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};

pub(crate) struct TcpClientInner {
    pub(crate) config: TcpClientConfig,
    #[cfg(feature = "quality-doctor")]
    pub(super) quality: super::quality::TcpQuality,
    #[cfg(feature = "quality-doctor")]
    pub(super) next_session: std::sync::atomic::AtomicU64,
    runtime: Handle,
    resources: Mutex<Resources>,
    closing: watch::Sender<bool>,
    drained: watch::Receiver<()>,
}

struct Resources {
    // Each admitted task holds a sender until its future and captured resources
    // are dropped. Sealing admission drops the last non-task sender.
    admission: Option<watch::Sender<()>>,
    connections: Vec<Weak<ConnectionControl>>,
}

impl TcpClient {
    #[cfg(test)]
    pub(crate) fn new(config: TcpClientConfig, runtime: Handle) -> Self {
        Self::from_engine(
            config,
            runtime,
            #[cfg(feature = "quality-doctor")]
            Default::default(),
        )
    }

    pub(crate) fn from_engine(
        config: TcpClientConfig,
        runtime: Handle,
        #[cfg(feature = "quality-doctor")] quality: crate::module::quality::QualityContext,
    ) -> Self {
        let (admission, drained) = watch::channel(());
        Self {
            inner: Arc::new(TcpClientInner {
                config,
                #[cfg(feature = "quality-doctor")]
                quality: super::quality::TcpQuality::new(quality),
                #[cfg(feature = "quality-doctor")]
                next_session: std::sync::atomic::AtomicU64::new(1),
                runtime,
                closing: watch::Sender::new(false),
                drained,
                resources: Mutex::new(Resources {
                    admission: Some(admission),
                    connections: Vec::new(),
                }),
            }),
        }
    }

    pub(crate) fn runtime(&self) -> &Handle {
        &self.inner.runtime
    }

    pub(crate) fn closing(&self) -> watch::Receiver<bool> {
        self.inner.closing.subscribe()
    }

    pub(super) fn register_connection(&self, connection: &TcpConnection) -> Result<()> {
        let mut resources = self.inner.resources.lock().map_err(NetError::from_poison)?;
        if resources.admission.is_none() {
            return Err(ErrorKind::Closed.into());
        }
        resources.connections.retain(|c| c.strong_count() != 0);
        resources
            .connections
            .push(Arc::downgrade(&connection.control));
        Ok(())
    }

    pub(crate) fn spawn_managed<F>(&self, task: F) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let lease = self
            .inner
            .resources
            .lock()
            .map_err(NetError::from_poison)?
            .admission
            .clone()
            .ok_or_else(|| NetError::from(ErrorKind::Closed))?;
        self.runtime().spawn(async move {
            let _lease = lease;
            task.await;
        });
        Ok(())
    }

    // A dial may be awaited outside Tokio. Abandoning the result receiver
    // cancels the entire operation, including DNS, connect and retry delays.
    pub(super) async fn run_io<T, F>(&self, future: F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let (mut reply, received) = oneshot::channel();
        let mut closing = self.closing();
        self.spawn_managed(async move {
            let result = tokio::select! {
                biased;
                _ = reply.closed() => return,
                _ = closing.wait_for(|closed| *closed) => Err(ErrorKind::Closed.into()),
                result = future => result,
            };
            let _ = reply.send(result);
        })?;
        received
            .await
            .map_err(|_| NetError::from(ErrorKind::Internal))?
    }

    pub(crate) fn begin_close(&self) {
        let (admission, connections) = {
            let mut resources = self
                .inner
                .resources
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(admission) = resources.admission.take() else {
                return;
            };
            (admission, std::mem::take(&mut resources.connections))
        };
        self.inner.closing.send_replace(true);
        crate::log_s!(crate::LogType::TCP; "tcp.client.close", "state", "closing");
        for connection in connections.into_iter().filter_map(|c| c.upgrade()) {
            connection.abort();
        }
        drop(admission);
    }

    pub(crate) async fn wait_closed(&self) {
        // No values are sent. Channel closure is the retirement barrier.
        let _ = self.inner.drained.clone().changed().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OpenNet, OpenNetConfig};
    use std::time::Duration;

    fn test_engine() -> crate::Result<OpenNet> {
        let config = OpenNetConfig::default().with_runtime_worker_threads(1);
        #[cfg(feature = "ws-client")]
        let config = config.with_network_config(
            crate::network::NetworkConfig::default().with_tls(
                crate::network::TlsConfig::default()
                    .with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
            ),
        );
        OpenNet::new_with_config(config)
    }

    #[tokio::test]
    async fn destruction_wait_rejects_reentry_after_its_first_poll() -> crate::Result<()> {
        let net = test_engine()?;
        let client = net.create_tcp_client("held").await?;
        let (release, held) = oneshot::channel::<()>();
        client.spawn_managed(async move {
            let _ = held.await;
        })?;
        let mut destroy = Box::pin(net.destroy_tcp_client("held"));
        assert!(futures::poll!(&mut destroy).is_pending());
        // A previously admitted wait can also be polled from inside an SDK
        // callback. Reject the self-wait but leave retirement in progress.
        {
            let _scope = crate::common::retirement::ExecutionScope::enter();
            assert!(matches!(futures::poll!(&mut destroy),
                std::task::Poll::Ready(Err(error)) if error.kind() == ErrorKind::InvalidInput
            ));
        }
        let _ = release.send(());
        net.shutdown().await
    }

    #[tokio::test]
    async fn abandoned_destroy_keeps_name_until_work_exits_and_engine_can_join_it(
    ) -> crate::Result<()> {
        let net = test_engine()?;
        let client = net.create_tcp_client("held").await?;
        let (release, held) = oneshot::channel::<()>();
        client.spawn_managed(async move {
            let _ = held.await;
        })?;
        let mut destroy = Box::pin(net.destroy_tcp_client("held"));
        assert!(futures::poll!(&mut destroy).is_pending());
        drop(destroy);
        assert!(
            matches!(net.get_tcp_client("held"), Err(e) if e.kind() == ErrorKind::ConnectionClosing)
        );
        assert!(
            matches!(net.create_tcp_client("held").await, Err(e) if e.kind() == ErrorKind::ClientAlreadyExists)
        );
        let mut shutdown = Box::pin(net.shutdown());
        assert!(futures::poll!(&mut shutdown).is_pending());
        let _ = release.send(());
        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .map_err(|_| NetError::from(ErrorKind::TimedOut))??;
        Ok(())
    }
}

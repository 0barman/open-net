use super::OpenNetInner;
use crate::error::{ErrorKind, ErrorStage};
use crate::tcp::{TcpClient, TcpClientConfig};
use crate::{NetError, Result};
use std::collections::HashMap;
use std::sync::Mutex;
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct TcpClients(Mutex<HashMap<String, Entry>>);

struct Entry {
    client: TcpClient,
    destroying: bool,
}

impl TcpClients {
    pub(super) fn begin_close(&self) {
        let clients: Vec<_> = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|entry| entry.client.clone())
            .collect();
        for client in clients {
            client.begin_close();
        }
    }

    pub(super) async fn retire(&self) {
        let entries = std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()));
        for entry in entries.into_values() {
            entry.client.begin_close();
            entry.client.wait_closed().await;
        }
    }
}

fn client_name(name: &str) -> Result<&str> {
    let name = name.trim();
    if name.is_empty() {
        return Err(NetError::input("tcp.name", "client name must not be empty"));
    }
    Ok(name)
}

impl OpenNetInner {
    pub(crate) fn create_tcp_client(
        &self,
        name: &str,
        config: TcpClientConfig,
    ) -> Result<TcpClient> {
        let name = client_name(name)?;
        config.validate()?;
        let mut entries = self.tcp_clients.0.lock().map_err(NetError::from_poison)?;
        self.ensure_open()?;
        if entries.contains_key(name) {
            return Err(ErrorKind::ClientAlreadyExists.into());
        }
        let client = TcpClient::from_engine(
            config,
            self.common_engine.runtime_handle(),
            #[cfg(feature = "quality-doctor")]
            self.quality.context(),
        );
        entries.insert(
            name.to_owned(),
            Entry {
                client: client.clone(),
                destroying: false,
            },
        );
        Ok(client)
    }

    pub(crate) fn get_tcp_client(&self, name: &str) -> Result<TcpClient> {
        let name = client_name(name)?;
        let entries = self.tcp_clients.0.lock().map_err(NetError::from_poison)?;
        self.ensure_open()?;
        let entry = entries
            .get(name)
            .ok_or_else(|| NetError::from(ErrorKind::ClientNotFound))?;
        if entry.destroying {
            return Err(ErrorKind::ConnectionClosing.into());
        }
        Ok(entry.client.clone())
    }

    pub(crate) async fn destroy_tcp_client(&self, name: &str) -> Result<()> {
        let name = client_name(name)?.to_owned();
        // Once destruction wins admission, engine shutdown must keep the runtime
        // alive through name release and completion, even if the caller leaves.
        let retirement = self.common_engine.retirement_work().register();
        let client = {
            let mut entries = self.tcp_clients.0.lock().map_err(NetError::from_poison)?;
            self.ensure_open()?;
            let entry = entries
                .get_mut(&name)
                .ok_or_else(|| NetError::from(ErrorKind::ClientNotFound))?;
            if entry.destroying {
                return Err(ErrorKind::ConnectionClosing.into());
            }
            entry.destroying = true;
            entry.client.clone()
        };
        let registry = self.tcp_clients.clone();
        let (finished, wait) = oneshot::channel();
        let runtime = self.common_engine.runtime_handle();
        let retiring = client.clone();
        runtime.spawn(async move {
            let _retirement = retirement;
            retiring.wait_closed().await;
            registry
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&name);
            crate::log_s!(crate::LogType::TCP; "tcp.client.destroy", "state", "retired");
            let _ = finished.send(());
        });
        client.begin_close();
        tokio::pin!(wait);
        std::future::poll_fn(|cx| {
            if crate::common::retirement::ExecutionScope::is_current()
                || crate::api::subscription::CallbackScope::is_current()
                || tokio::runtime::Handle::try_current()
                    .is_ok_and(|current| current.id() == runtime.id())
            {
                return std::task::Poll::Ready(Err(NetError::input(
                    "tcp.destroy",
                    "wait for client destruction outside SDK callbacks and workers",
                )
                .with_stage(ErrorStage::Close)));
            }
            std::future::Future::poll(wait.as_mut(), cx)
                .map_err(|_| NetError::from(ErrorKind::RuntimeUnavailable))
        })
        .await
    }
}

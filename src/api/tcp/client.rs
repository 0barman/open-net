use super::TcpClientConfig;
use crate::inner::tcp::client::TcpClientInner;
use std::sync::Arc;

/// Cloneable owner of independent TCP dials and managed sessions registered under one name.
#[derive(Clone)]
pub struct TcpClient {
    pub(crate) inner: Arc<TcpClientInner>,
}

impl TcpClient {
    /// Returns the immutable settings shared by dials on this client.
    pub fn config(&self) -> &TcpClientConfig {
        &self.inner.config
    }
}

use crate::inner::tcp::session::HandshakeIo;
use crate::tcp::Priority;
use crate::Result;

/// Application login I/O for one physical connection. Received frames include the
/// entire wire header. Any bytes read ahead during login go to the session inbox.
pub struct TcpHandshakeIo {
    pub(crate) inner: HandshakeIo,
}

impl TcpHandshakeIo {
    /// Write and flush exactly these bytes, including the application header.
    /// Login has exclusive access before the session is ready, so all priorities
    /// are written immediately in call order.
    pub async fn send_frame(&mut self, frame: Vec<u8>, _priority: Priority) -> Result<()> {
        self.inner.send_frame(frame).await
    }

    /// Read one complete wire frame. A clean EOF produces `Ok(None)`.
    pub async fn recv_frame(&mut self) -> Result<Option<Vec<u8>>> {
        self.inner.recv_frame().await
    }
}

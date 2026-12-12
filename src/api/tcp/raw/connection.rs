use crate::inner::tcp::connection::ConnectionControl;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A non-owning handle to interrupt both directions of one physical connection.
#[derive(Clone)]
pub struct TcpAbortHandle(Weak<ConnectionControl>);

impl TcpAbortHandle {
    /// Release the socket and wake blocked I/O. Repeated calls are harmless.
    pub fn abort(&self) {
        if let Some(control) = self.0.upgrade() {
            control.abort();
        }
    }

    /// Return a guard that interrupts both directions when dropped.
    /// Keep the guard with the connection owner across TLS wrapping or splitting.
    pub fn abort_on_drop(self) -> TcpAbortGuard {
        TcpAbortGuard(self)
    }
}

impl std::fmt::Debug for TcpAbortHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpAbortHandle").finish_non_exhaustive()
    }
}

/// A non-owning guard that calls [`TcpAbortHandle::abort`] on drop.
///
/// Dropping the guard wakes blocked I/O without waiting for the tasks to exit.
/// Keep it alive through any graceful shutdown or final reads.
#[must_use = "dropping the guard immediately aborts the connection"]
#[derive(Debug)]
pub struct TcpAbortGuard(TcpAbortHandle);

impl Drop for TcpAbortGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// An owned, ordered byte stream implementing Tokio's [`AsyncRead`] and [`AsyncWrite`].
///
/// Plaintext write shutdown sends FIN and allows reads of the peer's final
/// response. TLS write shutdown sends `close_notify`. Subsequent reads depend
/// on the protocol version and the peer.
///
/// Cancelling a raw `write_all` may leave part of a frame on the wire. Abort
/// the connection if continuing would append another frame to that prefix.
/// Dropping all stream halves releases the socket. Client destruction and
/// engine shutdown also release it while idle halves remain in the application.
pub struct TcpConnection {
    pub(crate) local: SocketAddr,
    pub(crate) peer: SocketAddr,
    pub(crate) control: Arc<ConnectionControl>,
}

impl std::fmt::Debug for TcpConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpConnection")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl TcpConnection {
    /// Return the actual local socket address selected when the connection was established.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Return the connected socket address, including the resolved peer IP.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }

    /// Get a cloneable handle that does not keep the connection alive.
    pub fn abort_handle(&self) -> TcpAbortHandle {
        TcpAbortHandle(Arc::downgrade(&self.control))
    }
}

impl AsyncRead for TcpConnection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.control.poll_read(cx, buf)
    }
}

impl AsyncWrite for TcpConnection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.control.poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.control.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.control.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.control.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.control.poll_shutdown(cx)
    }
}

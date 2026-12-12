use crate::tcp::TcpConnection;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

struct SocketState {
    stream: Option<Box<dyn Stream>>,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

/// The socket is owned here so shutdown can release it even while the application
/// keeps a split half alive without polling it again.
pub(crate) struct ConnectionControl(Mutex<SocketState>);

// Readiness wakers belong to the caller's executor. Dispatch them outside all
// socket locks, and do not let an unwind or a reentrant shutdown wait strand
// other connections that this client is still retiring.
pub(super) fn run_waker_callback(callback: impl FnOnce()) {
    let _scope = crate::common::retirement::ExecutionScope::enter();
    if let Err(payload) = catch_unwind(AssertUnwindSafe(callback)) {
        crate::common::retirement::discard_panic_payload(payload);
    }
}

impl TcpConnection {
    pub(super) fn new(
        local: SocketAddr,
        peer: SocketAddr,
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ) -> Self {
        Self {
            local,
            peer,
            control: Arc::new(ConnectionControl::new(stream)),
        }
    }
}

enum Direction {
    Read,
    Write,
}

impl ConnectionControl {
    fn new(stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static) -> Self {
        Self(Mutex::new(SocketState {
            stream: Some(Box::new(stream)),
            reader: None,
            writer: None,
        }))
    }

    fn lock(&self) -> MutexGuard<'_, SocketState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn abort(&self) {
        let (socket, reader, writer) = {
            let mut state = self.lock();
            (
                state.stream.take(),
                state.reader.take(),
                state.writer.take(),
            )
        };
        // Dropping the underlying stream can also release reactor wakers.
        run_waker_callback(|| drop(socket));
        for waker in [reader, writer].into_iter().flatten() {
            run_waker_callback(|| waker.wake());
        }
    }

    fn poll_io<T>(
        &self,
        cx: &mut Context<'_>,
        direction: Direction,
        poll: impl FnOnce(Pin<&mut dyn Stream>, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let mut state = self.lock();
        let Some(stream) = &mut state.stream else {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        };
        let result = poll(Pin::new(stream.as_mut()), cx);
        let previous = match direction {
            Direction::Read => &mut state.reader,
            Direction::Write => &mut state.writer,
        };
        let displaced = if !result.is_pending() {
            previous.take()
        } else if !previous.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            previous.replace(cx.waker().clone())
        } else {
            None
        };
        drop(state);
        if let Some(waker) = displaced {
            run_waker_callback(|| drop(waker));
        }
        result
    }

    pub(crate) fn poll_read(
        &self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_io(cx, Direction::Read, |stream, cx| stream.poll_read(cx, buf))
    }

    pub(crate) fn poll_write(&self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        self.poll_io(cx, Direction::Write, |stream, cx| {
            stream.poll_write(cx, buf)
        })
    }

    pub(crate) fn poll_write_vectored(
        &self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_io(cx, Direction::Write, |stream, cx| {
            stream.poll_write_vectored(cx, bufs)
        })
    }

    pub(crate) fn is_write_vectored(&self) -> bool {
        self.lock()
            .stream
            .as_ref()
            .is_some_and(|s| s.is_write_vectored())
    }

    pub(crate) fn poll_flush(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_io(cx, Direction::Write, |stream, cx| stream.poll_flush(cx))
    }

    pub(crate) fn poll_shutdown(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_io(cx, Direction::Write, |stream, cx| stream.poll_shutdown(cx))
    }
}

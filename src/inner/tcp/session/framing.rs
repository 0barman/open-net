//! One incremental inbound buffer per physical connection, shared through login.
use crate::error::{ErrorKind, ErrorStage};
use crate::tcp::TcpConnection;
use crate::{NetError, Result};
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

pub(super) type FrameLength =
    Arc<dyn Fn(&[u8]) -> io::Result<Option<usize>> + Send + Sync + 'static>;

pub(super) struct Frames {
    frame_len: FrameLength,
    pub(super) max_len: usize,
    buffer: Vec<u8>,
    start: usize,
    expected: Option<usize>,
}

impl Frames {
    pub(super) fn new(frame_len: FrameLength, max_len: usize) -> Self {
        Self {
            frame_len,
            max_len,
            buffer: Vec::new(),
            start: 0,
            expected: None,
        }
    }

    /// Returns exactly one frame. A declared length is remembered until complete;
    /// bytes belonging to later frames are preserved, including across the handshake.
    pub(super) async fn next<R: AsyncRead + Unpin>(
        &mut self,
        io: &mut R,
    ) -> Result<Option<Vec<u8>>> {
        let mut chunk = [0u8; 8192];
        loop {
            let pending = &self.buffer[self.start..];
            if !pending.is_empty() && self.expected.is_none() {
                let length = catch_unwind(AssertUnwindSafe(|| (self.frame_len)(pending)))
                    .map_err(|payload| {
                        crate::common::retirement::discard_panic_payload(payload);
                        NetError::from(ErrorKind::CallbackPanicked).with_stage(ErrorStage::Receive)
                    })?
                    .map_err(|err| NetError::protocol(err).with_stage(ErrorStage::Receive))?;
                match length {
                    Some(0) => {
                        return Err(NetError::protocol(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "a TCP frame length must be positive",
                        ))
                        .with_stage(ErrorStage::Receive))
                    }
                    Some(n) if n > self.max_len => return Err(frame_too_large()),
                    None if pending.len() == self.max_len => return Err(frame_too_large()),
                    _ => self.expected = length,
                }
            }
            if let Some(n) = self.expected {
                if pending.len() >= n {
                    let frame = pending[..n].to_vec();
                    self.start += n;
                    self.expected = None;
                    return Ok(Some(frame));
                }
            }

            // Compact only after every already complete frame was consumed. Never
            // reserve based on the peer's length before the bytes actually arrive.
            let room = self.max_len - pending.len();
            if self.start != 0 {
                self.buffer.copy_within(self.start.., 0);
                self.buffer.truncate(self.buffer.len() - self.start);
                self.start = 0;
            }
            let size = chunk.len().min(room);
            let n = io
                .read(&mut chunk[..size])
                .await
                .map_err(|err| NetError::from(err).with_stage(ErrorStage::Receive))?;
            if n == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(NetError::from(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "connection ended within a TCP frame",
                    ))
                    .with_stage(ErrorStage::Receive))
                };
            }
            self.buffer.extend_from_slice(&chunk[..n]);
        }
    }
}

fn frame_too_large() -> NetError {
    NetError::from(ErrorKind::ItemTooLarge).with_stage(ErrorStage::Receive)
}

pub(crate) struct HandshakeIo {
    pub(super) connection: TcpConnection,
    pub(super) frames: Frames,
}

impl HandshakeIo {
    /// Write and flush exactly these bytes, including the application header.
    pub(crate) async fn send_frame(&mut self, frame: Vec<u8>) -> Result<()> {
        if frame.is_empty() {
            return Err(NetError::from(ErrorKind::InvalidInput).with_stage(ErrorStage::Write));
        }
        if frame.len() > self.frames.max_len {
            return Err(NetError::from(ErrorKind::ItemTooLarge).with_stage(ErrorStage::Write));
        }
        self.connection
            .write_all(&frame)
            .await
            .map_err(|err| NetError::from(err).with_stage(ErrorStage::Write))?;
        self.connection
            .flush()
            .await
            .map_err(|err| NetError::from(err).with_stage(ErrorStage::Write))
    }

    /// Read one complete wire frame. A clean EOF produces `Ok(None)`.
    pub(crate) async fn recv_frame(&mut self) -> Result<Option<Vec<u8>>> {
        self.frames.next(&mut self.connection).await
    }
}

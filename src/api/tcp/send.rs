//! Outbound application frames and their per-send options.

use crate::inner::tcp::send::{Receipt, Sender};
use crate::{retry::RetrySchedule, EnqueueError, Result};
use std::{io, time::Duration};
use tokio::io::AsyncRead;

/// Priority among complete frames that have yet to start writing.
/// Each priority is FIFO. When all three have frames ready, the writer serves
/// four high, two normal and one low per rotation. Frames already being written are never preempted.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    feature = "quality-doctor",
    derive(serde::Serialize),
    serde(rename_all = "snake_case")
)]
pub enum Priority {
    /// Favours latency-sensitive frames.
    High,
    /// Ordinary application traffic.
    Normal,
    /// Useful for independently framed bulk transfers.
    Low,
}

/// Application guarantees about replay after a connection fails.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[cfg_attr(
    feature = "quality-doctor",
    derive(serde::Serialize),
    serde(rename_all = "snake_case")
)]
pub enum ReplaySafety {
    /// Retry on a new connection only if the writer never attempted this frame.
    /// Even an error on the first write can leave bytes visible to the peer.
    #[default]
    UnsentOnly,
    /// The same wire bytes remain valid on a new connection and duplicate delivery is harmless.
    Idempotent,
}

/// Per-frame options with an explicit application priority.
#[derive(Clone, Debug)]
pub struct TcpSendOptions {
    pub(crate) priority: Priority,
    pub(crate) generation: Option<u64>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) retry: RetrySchedule,
    pub(crate) replay: ReplaySafety,
}

impl TcpSendOptions {
    /// Make one attempt to write and flush this frame at the given priority.
    pub fn new(priority: Priority) -> Self {
        Self {
            priority,
            generation: None,
            timeout: None,
            retry: RetrySchedule::no_retry(),
            replay: ReplaySafety::UnsentOnly,
        }
    }

    /// Require this exact Ready generation for every attempt.
    pub fn with_generation(mut self, generation: u64) -> Self {
        self.generation = Some(generation);
        self
    }

    /// Limit the entire operation, including queueing, writing, recovery and backoff.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set a separate retry budget for this frame. Each successful queue admission counts
    /// once, including the first. A connection lost before admission costs no attempt.
    pub fn with_retry(mut self, retry: RetrySchedule, replay: ReplaySafety) -> Self {
        self.retry = retry;
        self.replay = replay;
        self
    }
}

/// Stream a payload as independently scheduled, application-encoded frames.
#[derive(Clone, Debug)]
pub struct TcpChunkOptions {
    pub(crate) priority: Priority,
    pub(crate) chunk_size: usize,
    pub(crate) generation: Option<u64>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) pacing: Duration,
}

impl TcpChunkOptions {
    /// Read up to 64 KiB per frame, with no pacing delay or total timeout.
    pub fn new(priority: Priority) -> Self {
        Self {
            priority,
            chunk_size: 64 * 1024,
            generation: None,
            timeout: None,
            pacing: Duration::ZERO,
        }
    }

    /// Set the positive maximum read size. The buffer is also capped by the
    /// session's frame and send-byte limits. Allow room for any framing overhead
    /// when choosing this value. Encoded frames are checked independently.
    pub fn with_chunk_size(mut self, bytes: usize) -> Self {
        self.chunk_size = bytes;
        self
    }

    /// Require this ready generation. Otherwise the first ready generation at call time is used.
    pub fn with_generation(mut self, generation: u64) -> Self {
        self.generation = Some(generation);
        self
    }

    /// Set one positive deadline budget for reads, encoding, pacing, queuing and writes.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Wait this long between consecutive frames. Zero disables pacing.
    pub fn with_pacing(mut self, delay: Duration) -> Self {
        self.pacing = delay;
        self
    }
}

/// Cloneable send side of a managed session. Clones do not keep the session running.
#[derive(Clone)]
pub struct TcpSender {
    pub(crate) inner: Sender,
}

/// Observes the final local write and flush result, including any retries.
/// Dropping the receipt or a waiting future leaves the send and its retries running.
pub struct TcpSendReceipt {
    #[cfg(feature = "quality-doctor")]
    pub(crate) quality: Option<crate::api::quality::QualityReportRef>,
    pub(crate) result: Receipt,
}

impl TcpSendReceipt {
    /// Diagnostic reference shared by every attempt of this logical frame.
    /// Absent when collection is inactive or this observation was skipped.
    #[cfg(feature = "quality-doctor")]
    pub fn quality_ref(&self) -> Option<crate::api::quality::QualityReportRef> {
        self.quality
    }

    /// Wait for the local write and flush. Subsequent waits return the same result.
    /// If a write was attempted and the frame could not be flushed successfully,
    /// the receipt yields [`DeliveryUnknown`](crate::error::ErrorKind::DeliveryUnknown),
    /// even if the first write reported an error. A successful idempotent replay
    /// resolves the receipt successfully but cannot rule out duplicate delivery.
    pub async fn written(&self) -> Result<()> {
        self.result.written().await
    }
}

impl TcpSender {
    /// Immediately submit a complete frame with the same options and retry rules
    /// as [`Self::send_frame_with`]. Rejection returns the original frame in
    /// [`EnqueueError`]. Once accepted, the session drives the entire operation
    /// even if the caller never waits or drops the [`TcpSendReceipt`]. The frame
    /// continues to count against both queue limits while waiting to retry.
    pub fn try_enqueue_frame_with(
        &self,
        wire: Vec<u8>,
        options: TcpSendOptions,
    ) -> std::result::Result<TcpSendReceipt, EnqueueError<Vec<u8>>> {
        self.enqueue_application_frame(wire, options)
    }

    /// Send a complete wire frame. Success means all bytes were written and flushed locally.
    pub async fn send_frame(&self, wire: Vec<u8>, priority: Priority) -> Result<()> {
        self.send_frame_with(wire, TcpSendOptions::new(priority))
            .await
    }

    /// Encode each nonempty read as a complete frame using its zero-based byte offset.
    /// The encoder supplies all protocol headers. EOF adds no frame. Returns the number
    /// of payload bytes flushed locally. Other frames can be scheduled between chunks.
    ///
    /// The transfer waits for queue capacity and for each frame to flush before
    /// reading more. It stays on one generation and never replays a prefix. An error
    /// may follow successful chunks. Dropping this future withdraws queued work but
    /// a claimed frame may still finish. Use protocol receipts to resume a transfer.
    pub async fn send_chunked_with<R, F>(
        &self,
        reader: R,
        options: TcpChunkOptions,
        encode: F,
    ) -> Result<u64>
    where
        R: AsyncRead + Unpin,
        F: FnMut(u64, &[u8]) -> io::Result<Vec<u8>>,
    {
        self.send_chunks(reader, options, encode).await
    }

    /// Send with a specific priority, deadline, generation or replay policy.
    ///
    /// Admission rejects a full queue immediately. Dropping a queued operation removes it.
    /// Once the writer claims a frame it finishes that attempt, even if the waiter disappears.
    /// Dropping this future stops further retries. To keep retrying independently,
    /// use [`Self::try_enqueue_frame_with`].
    /// If a write was attempted and the frame could not be flushed successfully,
    /// [`ReplaySafety::UnsentOnly`] returns [`DeliveryUnknown`](crate::error::ErrorKind::DeliveryUnknown).
    /// [`ReplaySafety::Idempotent`] allows the entire frame to be retried on a new
    /// connection when the generation is unpinned and the retry budget and deadline allow.
    pub async fn send_frame_with(&self, wire: Vec<u8>, options: TcpSendOptions) -> Result<()> {
        self.send_application_frame(wire, options).await
    }
}

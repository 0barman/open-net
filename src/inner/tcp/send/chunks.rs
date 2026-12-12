//! A stream of independently framed writes, pinned to one ready connection.

use super::{deadline_elapsed, write_error, ErrorKind, ErrorStage, NetError, Result, TcpSender};
use crate::common::retirement::discard_panic_payload;
use crate::tcp::TcpChunkOptions;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::{sleep_until, Instant};

impl TcpSender {
    pub(crate) async fn send_chunks<R, F>(
        &self,
        mut reader: R,
        options: TcpChunkOptions,
        mut encode: F,
    ) -> Result<u64>
    where
        R: AsyncRead + Unpin,
        F: FnMut(u64, &[u8]) -> io::Result<Vec<u8>>,
    {
        self.on_engine(async {
            if options.chunk_size == 0 || options.chunk_size > isize::MAX as usize {
                return Err(NetError::config("tcp.chunk.size", "invalid buffer size"));
            }
            let now = Instant::now();
            let deadline = match options.timeout {
                Some(t) if t.is_zero() => {
                    return Err(NetError::config("tcp.chunk.timeout", "must be positive"))
                }
                Some(t) => Some(
                    now.checked_add(t)
                        .ok_or_else(|| NetError::config("tcp.chunk.timeout", "out of range"))?,
                ),
                None => None,
            };
            if now.checked_add(options.pacing).is_none() {
                return Err(NetError::config("tcp.chunk.pacing", "out of range"));
            }
            let queue = &self.inner.queue;
            let generation = queue.current(options.generation)?;
            let chunk_size = options.chunk_size.min(queue.max_chunk_input());
            let mut buffer = Vec::new();
            buffer.try_reserve_exact(chunk_size).map_err(|err| {
                NetError::with_source(ErrorKind::ResourceExhausted, err)
                    .with_stage(ErrorStage::Admission)
            })?;
            buffer.resize(chunk_size, 0);
            let mut offset = 0u64;
            let mut next_send = None;
            let lost = queue.lost_generation(generation);
            tokio::pin!(lost);
            loop {
                // The losing select branch is dropped before its error is
                // handled. Keep the observation outside that branch so a
                // timeout or lost generation cannot look like cancellation.
                #[cfg(feature = "quality-doctor")]
                let mut trace = None;
                let prepare = async {
                    let n = reader
                        .read(&mut buffer)
                        .await
                        .map_err(|e| NetError::from(e).with_stage(ErrorStage::Provider))?;
                    if n == 0 {
                        return Ok(None);
                    }
                    if let Some(at) = next_send {
                        sleep_until(at).await;
                    }
                    let end = offset
                        .checked_add(n as u64)
                        .ok_or_else(|| write_error(ErrorKind::InvalidInput))?;
                    let wire = catch_unwind(AssertUnwindSafe(|| encode(offset, &buffer[..n])))
                        .map_err(|payload| {
                            discard_panic_payload(payload);
                            NetError::from(ErrorKind::CallbackPanicked)
                                .with_stage(ErrorStage::RequestBuild)
                        })?
                        .map_err(|err| {
                            NetError::provider(err).with_stage(ErrorStage::RequestBuild)
                        })?;
                    #[cfg(feature = "quality-doctor")]
                    {
                        trace = queue.observe(options.priority, None, wire.len());
                    }
                    let admission = queue.reserve_chunk(wire).await?;
                    Ok::<_, NetError>(Some((admission, end)))
                };
                let prepared = tokio::select! {
                    biased;
                    err = &mut lost => Err(err),
                    _ = deadline_elapsed(deadline) => Err(write_error(ErrorKind::TimedOut)),
                    result = prepare => result,
                }
                .and_then(|item| {
                    if deadline.is_some_and(|at| at <= Instant::now()) {
                        Err(write_error(ErrorKind::TimedOut))
                    } else {
                        Ok(item)
                    }
                });
                #[cfg(feature = "quality-doctor")]
                let prepared = prepared.map_err(|e| match trace.take() {
                    Some(t) => t.rejected(e),
                    None => e,
                });
                let Some((admission, end)) = prepared? else {
                    return Ok(offset);
                };
                #[cfg(feature = "quality-doctor")]
                admission.attach(trace);
                // Once claimed, only the writer can distinguish a timeout from an
                // uncertain write. Never cancel its result by racing another timer.
                let flushed = self
                    .attempt(generation, &admission, options.priority, deadline, None)
                    .await?;
                offset = end;
                if !options.pacing.is_zero() {
                    next_send = Some(
                        flushed
                            .checked_add(options.pacing)
                            .ok_or_else(|| write_error(ErrorKind::DeadlineExceeded))?,
                    );
                }
            }
        })
        .await
    }
}

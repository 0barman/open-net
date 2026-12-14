# Sending TCP frames and chunks

[TCP overview](../tcp.md) · [TCP reference](README.md) · [Managed sessions](session.md) · [Heartbeats](heartbeat.md)

Send a complete wire frame when your application already has the bytes. To send
a large payload, split it into independently decodable frames so the writer can
schedule other messages between them. In both cases, success confirms a local
write and flush. Use a protocol acknowledgement to confirm peer processing.

## Choose a send method

| Application need | Call | Queue behavior | If you stop waiting |
| --- | --- | --- | --- |
| Send one frame at a chosen priority | [`send_frame`](#tcpsendersend_frame) | Rejects a full queue immediately | Queued work is withdrawn. A claimed attempt can finish. |
| Bind a frame to a connection, limit its lifetime or configure replay | [`send_frame_with`](#tcpsendersend_frame_with) | Same immediate admission check | Queued work is withdrawn and further retries stop. |
| Recover rejected bytes or let an accepted send finish independently | [`try_enqueue_frame_with`](#tcpsendertry_enqueue_frame_with) | Returns a receipt or the rejected frame and error synchronously | The session continues the send and any retries. |
| Send data from a reader with bounded buffering | [`send_chunked_with`](#tcpsendersend_chunked_with) | Waits for capacity and each local flush | Earlier chunks remain sent. A claimed chunk can finish. |

Keep the `TcpSession` alive. Its `sender()` method returns a cloneable
`TcpSender` for other tasks. Dropping the session requests shutdown even if
senders or receipts remain. Session methods use the same writer as its senders.
During login, use [`TcpHandshakeIo::send_frame`](session.md#tcphandshakeiosend_frame)
on the exclusive handshake stream.

## Send and verify frames on loopback

All send operations require only `tcp-client`. This example additionally enables
`quality-doctor` to associate a queued frame with a diagnostic report. Copy the
dependencies into `Cargo.toml` and the program into `src/main.rs`. Run it with
`cargo run`. It creates a local listener on an available port and needs no
external server.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client", "quality-doctor"] }
tokio = { version = "1", features = ["io-util", "macros", "net", "rt", "time"] }
```

Each frame starts with a one-byte body length. The first five frames carry a
single letter. Each bulk frame carries a one-byte source offset followed by up
to two payload bytes. The short offset belongs to this small example. Choose a
field wide enough for your protocol. The peer checks the received bytes
independently of the local receipts.

```rust
use open_net::{
    quality::{QualityDoctorConfig, QualityLookup, QualityProtocols},
    retry::RetrySchedule,
    tcp::{Priority, ReplaySafety, TcpChunkOptions, TcpSendOptions, TcpSessionOptions},
    BoxError, OpenNet, OpenNetConfig,
};
use std::{io::{self, Write}, time::Duration};
use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

fn encode(offset: u64, payload: &[u8]) -> io::Result<Vec<u8>> {
    let size = u8::try_from(payload.len())
        .map_err(|_| io::ErrorKind::InvalidInput)?
        .checked_add(1)
        .ok_or(io::ErrorKind::InvalidInput)?;
    let position = u8::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut wire = vec![size, position];
    wire.extend_from_slice(payload);
    Ok(wire)
}

async fn exchange(net: &OpenNet) -> Result<(), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let doctor = net.quality_doctor().ok_or("diagnostics disabled")?;
    let client = net.create_tcp_client("outbound").await?;
    let reconnect = RetrySchedule::builder().max_attempts(2).build()?;
    let settings = TcpSessionOptions::default()
        .with_send_queue_limits(8, 4096)
        .with_reconnect(reconnect);
    let session = client.start_session_with_framing(
        listener.local_addr()?.into(),
        settings,
        |buf| Ok(buf.first().map(|n| usize::from(*n) + 1)),
    ).await?;
    let generation = session.wait_ready().await?;
    let (mut peer, _) = listener.accept().await?;
    let sender = session.sender();

    session.send_frame(vec![1, b'A'], Priority::High).await?;
    sender.send_frame(vec![1, b'B'], Priority::Normal).await?;
    let bound = TcpSendOptions::new(Priority::Normal)
        .with_generation(generation)
        .with_timeout(Duration::from_secs(2));
    session.send_frame_with(vec![1, b'C'], bound.clone()).await?;
    sender.send_frame_with(vec![1, b'D'], bound).await?;

    let attempts = RetrySchedule::builder().max_attempts(2).build()?;
    let options = TcpSendOptions::new(Priority::Normal)
        .with_retry(attempts, ReplaySafety::UnsentOnly)
        .with_timeout(Duration::from_secs(3));
    let receipt = match sender.try_enqueue_frame_with(vec![1, b'E'], options) {
        Ok(receipt) => receipt,
        Err(rejected) => {
            let (wire, error) = rejected.into_parts();
            writeln!(io::stderr(), "{} bytes rejected, kind {:?}", wire.len(), error.kind())?;
            return Err(error.into());
        }
    };
    let reference = receipt.quality_ref();
    receipt.written().await?;
    if let Some(key) = reference {
        if let QualityLookup::Available(report) = doctor.lookup(&key) {
            writeln!(io::stdout(), "Send outcome {:?}", report.outcome())?;
        }
    }

    let chunks = TcpChunkOptions::new(Priority::Low)
        .with_chunk_size(2)
        .with_generation(generation)
        .with_timeout(Duration::from_secs(3))
        .with_pacing(Duration::from_millis(5));
    let first = sender.send_chunked_with(b"fgh".as_slice(), chunks.clone(), encode).await?;
    let second = session.send_chunked_with(b"ij".as_slice(), chunks, encode).await?;
    let expected = b"\x01A\x01B\x01C\x01D\x01E\x03\x00fg\x02\x02h\x03\x00ij";
    let mut received = vec![0; expected.len()];
    peer.read_exact(&mut received).await?;
    if (first, second) != (3, 2) || received.as_slice() != expected {
        return Err(io::Error::other("unexpected transfer length or wire data").into());
    }
    session.close().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let quality = QualityDoctorConfig::basic().with_protocols(QualityProtocols::tcp());
    let config = OpenNetConfig::default().with_quality_doctor(quality);
    let net = OpenNet::new_with_config(config)?;
    let work = timeout(Duration::from_secs(10), exchange(&net)).await;
    let cleanup = net.shutdown().await;
    work??;
    cleanup?;
    Ok(())
}
```

The example awaits each frame to make the wire order deterministic. In an
application, separate producers can submit independently. Use `try_enqueue_frame_with`
when the producer must return immediately and another task will collect the result.

## Scheduling and queue limits

The writer selects complete frames. Within each priority it serves frames in
arrival order. When all three queues have frames ready, each rotation serves
four `Priority::High`, two `Priority::Normal` and one `Priority::Low`. A high
priority frame cannot interrupt a write or flush in progress. Small low-priority
chunks give [heartbeats](heartbeat.md) more opportunities to run between writes.
A heartbeat has a separate reserved slot.

The default session accepts up to 128 outstanding application frames and
4 MiB of outstanding wire bytes. A complete frame can be at most 1 MiB by
default. Choose [queue limits](session.md#tcpsessionoptionswith_send_queue_limits)
and a [maximum frame length](session.md#tcpsessionoptionswith_max_frame_len)
that include all headers and trailers. The receive parser never validates or
adds outgoing framing.

| Condition | Observable result | Application action |
| --- | --- | --- |
| No ready connection or a different generation | `NotConnected` | Check session state and decide whether the operation is still relevant. |
| Empty frame | `InvalidInput` at `Admission` | Supply a complete nonempty wire frame. |
| Frame exceeds the frame limit or total byte capacity | `ItemTooLarge` at `Admission` | Reduce the encoded frame size or change session limits. |
| Insufficient remaining frame or byte capacity | `QueueFull` at `Admission` for a single frame | Slow the producer. Chunk sends wait for space. |
| Deadline expires before any write attempt | `TimedOut` | Decide whether a later submission is appropriate. |
| A write was attempted without a confirmed flush | `DeliveryUnknown` | Reconcile with the peer before repeating a non-idempotent action. |

A closed session can return its terminal error. Inspect `NetError::kind()`,
`context().stage` and the underlying cause to distinguish admission, scheduling
and I/O failures. A local timeout after writing starts can leave bytes at the
peer. The writer retires the affected connection. The outer error is
`DeliveryUnknown` with a `TimedOut` cause in this case. The recorded flush time
decides whether the deadline was met, even if the application polls much later.

## Replay and connection identity

Use `wait_ready().await?` to obtain a ready generation. Pin work that refers to
that connection, such as a reply tied to its login. Unpinned work can use the
generation ready at admission. A send does not wait for its initial connection.

[Session reconnects](session.md#tcpsessionoptionswith_reconnect) establish new
connections. A separate [retry schedule](../retry.md) determines whether one
accepted frame can be admitted again. The default is one attempt. Every successful
queue admission counts, including a frame still waiting when a connection fails.
A ready notification alone consumes no attempt. While waiting for another
connection or for backoff, the frame retains both its frame slot and its byte
budget. A retry joins the tail of its priority queue on a new ready generation.

| Replay policy | When an unpinned frame may be retried |
| --- | --- |
| `ReplaySafety::UnsentOnly` (default) | The connection failed before the writer attempted the frame. Even an error on the first write can leave delivery uncertain. |
| `ReplaySafety::Idempotent` | The entire frame is valid on another connection and duplicate delivery is harmless. A replay can follow an uncertain write. |

Both policies require an eligible connection failure, another ready generation,
remaining attempts and time. A pinned generation disables replay. A successful
replay resolves the operation successfully but duplicates remain possible. If
recovery fails after an uncertain write, the final error remains
`DeliveryUnknown`. A missing application acknowledgement after a successful
flush does not trigger a send retry. Both `Priority` and `ReplaySafety` are
non-exhaustive. Include a wildcard arm when matching them.

## `TcpSendOptions::new()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn new(priority: Priority) -> Self
```

### Steps

Choose the frame priority, apply any per-frame limits and pass the options to
`send_frame_with` or `try_enqueue_frame_with`.

### Parameters

`priority` is required. Choose `High`, `Normal` or `Low` according to the
[writer schedule](#scheduling-and-queue-limits).

### Callback parameters

None.

### Return values

A `TcpSendOptions` value with no generation pin, no send timeout, one attempt
and `ReplaySafety::UnsentOnly`.

### Errors and behavior

Construction is infallible. No frame is submitted and no capacity is reserved.
Cloning the options copies the settings for another independent send.

### Example

Frames C, D and E start with `Priority::Normal`. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSendOptions::with_generation()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_generation(mut self, generation: u64) -> Self
```

### Steps

Obtain the generation from `wait_ready()` or the received frame being answered.
Bind the send to it before submitting the bytes.

### Parameters

`generation` is the exact connection generation required by this frame.
The method consumes the options.

### Callback parameters

None.

### Return values

Updated options with the specified generation.

### Errors and behavior

The setter records the value without checking current state. Admission returns
`NotConnected` when no generation is ready or the ready generation differs.
A pin prevents the frame from moving to a replacement connection, even with a
[retry policy](#tcpsendoptionswith_retry).

### Example

Frames C and D use the generation obtained when the session became ready. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSendOptions::with_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_timeout(mut self, timeout: Duration) -> Self
```

### Steps

Choose one duration for the whole send, including queueing, writing, flushing,
backoff and waiting for a replacement connection.

### Parameters

`timeout` is a positive `std::time::Duration` that can be added to the monotonic
clock. The method consumes the options.

### Callback parameters

None.

### Return values

Updated options. The last timeout supplied applies to the send.

### Errors and behavior

Validation happens on submission. Zero or an unrepresentable deadline returns
`InvalidConfig` for `tcp.send.timeout`. The clock starts at synchronous submission
or when the async send is polled. Retries share the same deadline. See
[timeout outcomes](#scheduling-and-queue-limits) for uncertain writes.

### Example

The bound sends use two seconds and the queued send uses three seconds. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSendOptions::with_retry()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_retry(mut self, retry: RetrySchedule, replay: ReplaySafety) -> Self
```

### Steps

Configure session reconnection independently. Build a [retry schedule](../retry.md),
choose the replay guarantee your protocol provides and submit an unpinned frame.

### Parameters

| Parameter | Meaning |
| --- | --- |
| `retry` | Owned schedule whose maximum includes the first admission. |
| `replay` | `UnsentOnly` permits retry before the first write attempt. `Idempotent` additionally permits full replay after uncertain delivery. |

### Callback parameters

None.

### Return values

Updated options containing both settings.

### Errors and behavior

The setter accepts a validated schedule. It neither starts a reconnect nor
retries initial rejection. A retry requires a later ready generation. Pinned
frames cannot replay. See [replay and connection identity](#replay-and-connection-identity)
for credit retention and delivery uncertainty.

### Example

Frame E allows two admissions under `ReplaySafety::UnsentOnly`. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpChunkOptions::new()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn new(priority: Priority) -> Self
```

### Steps

Choose the priority shared by every encoded frame. Pass the options and
a reader to [`send_chunked_with`](#tcpsendersend_chunked_with).

### Parameters

`priority` is required. `Low` is suitable for bulk transfers that can yield
between frames to more urgent traffic.

### Callback parameters

None.

### Return values

A `TcpChunkOptions` value with a 64 KiB read limit, no explicit generation,
no pacing delay and no total timeout.

### Errors and behavior

Construction is infallible. The operation chooses a ready generation when
it starts and stays there for the entire transfer. Each new call begins at
payload offset zero.

### Example

Both payloads use low-priority chunks. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpChunkOptions::with_chunk_size()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_chunk_size(mut self, bytes: usize) -> Self
```

### Steps

Subtract framing overhead from the largest permitted wire frame and from
the send queue byte limit. Choose a payload size that fits both.

### Parameters

`bytes` is the maximum payload read size in `1..=isize::MAX as usize`.
The method consumes the options.

### Callback parameters

None.

### Return values

Updated options with the requested maximum size per read.

### Errors and behavior

Transfer startup rejects an invalid size with `InvalidConfig` for
`tcp.chunk.size`. The buffer is capped at both session limits. Allocation
failure returns `ResourceExhausted` at `Admission`. A read may supply fewer
bytes than requested. An oversized encoded frame fails with `ItemTooLarge`.

### Example

A two-byte maximum splits the three payload bytes of `fgh` into two frames. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpChunkOptions::with_generation()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_generation(mut self, generation: u64) -> Self
```

### Steps

Use a generation associated with an application transfer or login. Bind
the options before starting to read the payload.

### Parameters

`generation` is the exact ready connection required for the transfer.

### Callback parameters

None.

### Return values

Updated options with an explicit generation for every chunk.

### Errors and behavior

The setter is infallible. A stale generation fails with `NotConnected` before
the first read. Even without an explicit pin, an active transfer cannot move
to a new connection. Interruption can leave a prefix at the peer. Consult the
peer before resuming.

### Example

Both transfers use the login generation captured before the first frame. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpChunkOptions::with_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_timeout(mut self, timeout: Duration) -> Self
```

### Steps

Budget for the entire reader, including encoding, pacing, queue waits, writes
and flushes. Set the duration before invoking the transfer.

### Parameters

`timeout` is a positive, representable `std::time::Duration`.

### Callback parameters

None.

### Return values

Updated options with one deadline for each invocation of the transfer.

### Errors and behavior

Zero or an unrepresentable deadline returns `InvalidConfig` for
`tcp.chunk.timeout` at transfer startup. A completed chunk does not reset the
clock. Expiry can yield `TimedOut` or, for an uncertain write, `DeliveryUnknown`.
A synchronous encoder must return before the runtime can act on expiry.

### Example

Each call has three seconds for all its chunks. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpChunkOptions::with_pacing()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_pacing(mut self, delay: Duration) -> Self
```

### Steps

Choose a gap between successive frames from this transfer. Include the
expected delays in the total transfer timeout.

### Parameters

`delay` is a `std::time::Duration`. `Duration::ZERO` disables pacing.

### Callback parameters

None.

### Return values

Updated options with the requested minimum gap.

### Errors and behavior

The first frame has no pacing delay. Later sends wait until the previous
local flush time plus the delay. The next read can overlap this gap. An
unrepresentable delay at startup returns `InvalidConfig` for `tcp.chunk.pacing`.
If computing a later send instant overflows, the transfer returns `DeadlineExceeded`.

### Example

The low-priority transfer leaves five milliseconds between frames. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSender::try_enqueue_frame_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn try_enqueue_frame_with(
    &self,
    wire: Vec<u8>,
    options: TcpSendOptions,
) -> std::result::Result<TcpSendReceipt, EnqueueError<Vec<u8>>>
```

### Steps

Get a sender from a live session. Submit one complete frame. On acceptance,
keep the receipt if you need the outcome. On rejection call `into_parts()`
to recover the original bytes and inspect the error.

### Parameters

`wire` is the owned frame including every protocol header and trailer.
`options` supplies priority, generation, timeout and replay policy.

### Callback parameters

None.

### Return values

`Ok(receipt)` confirms queue admission. `Err(rejected)` contains the original
`Vec<u8>` and a `NetError`. Use `value()` and `error()` for borrowed access.

### Errors and behavior

Admission checks the [queue limits](#scheduling-and-queue-limits) synchronously.
A rejection schedules no writer work. Once admitted, the session drives
the send and retries independently of the receipt. Dropping the receipt does
not free capacity while the operation remains outstanding.

### Example

The producer recovers the wire length and error if frame E is rejected. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSender::send_frame()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_frame(&self, wire: Vec<u8>, priority: Priority) -> Result<()>
```

### Steps

Wait for a ready session. Encode a complete frame and await the sender.
Use the returned result before deciding how to advance the protocol.

### Parameters

`wire` is an owned, nonempty wire frame. `priority` controls its position
relative to other priority queues.

### Callback parameters

None.

### Return values

`Ok(())` confirms local write and flush. `Err(NetError)` reports rejection
or failure. The input vector is consumed in either case.

### Errors and behavior

This uses [`TcpSendOptions::new`](#tcpsendoptionsnew) with a single attempt.
A full queue returns `QueueFull` immediately. Dropping the future withdraws a
queued frame. An already claimed write may finish. A failed flush can leave
delivery uncertain.

### Example

The cloned sender sends frame B at normal priority. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSender::send_frame_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_frame_with(&self, wire: Vec<u8>, options: TcpSendOptions) -> Result<()>
```

### Steps

Set [per-frame options](#tcpsendoptionsnew), hand the frame to the sender and
keep the future alive through completion if you want its retries to run.

### Parameters

`wire` contains the complete encoded frame. `options` owns its scheduling,
connection, deadline and replay settings.

### Callback parameters

None.

### Return values

`Ok(())` confirms a local flush, including after any successful replay.
`Err(NetError)` reports the final failure. A rejected vector is consumed.

### Errors and behavior

A full queue fails immediately. Dropping the future removes queued work and
stops further retries. A claimed attempt can still finish. Use
[`try_enqueue_frame_with`](#tcpsendertry_enqueue_frame_with) to keep an accepted
send running independently. See [replay rules](#replay-and-connection-identity)
before handling `DeliveryUnknown`.

### Example

Frame D uses the preselected generation and a two-second deadline. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSender::send_chunked_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_chunked_with<R, F>(
    &self,
    reader: R,
    options: TcpChunkOptions,
    encode: F,
) -> Result<u64>
where
    R: tokio::io::AsyncRead + Unpin,
    F: FnMut(u64, &[u8]) -> std::io::Result<Vec<u8>>
```

### Steps

Prepare a reader, select [chunk options](#tcpchunkoptionsnew) and provide a
synchronous encoder. Await the transfer and send any protocol-specific end
marker or acknowledgement request separately.

### Parameters

| Parameter | Meaning |
| --- | --- |
| `reader` | Owned reader or a mutable reference to one. Each nonempty read produces one frame. |
| `options` | Priority, maximum read size, optional generation, pacing and total timeout. |
| `encode` | Mutable closure that builds a complete wire frame from each read. |

### Callback parameters

The first argument is the zero-based `u64` payload offset. The second is a
borrowed, nonempty slice containing only the bytes read. Return `Ok(wire)`
with all headers and trailers or an I/O error. EOF generates no callback.
Keep encoding short because it runs synchronously.

### Return values

`Ok(count)` is the number of payload bytes flushed locally, excluding framing.
An empty source returns zero without invoking the encoder. An error returns
`Err(NetError)` and may follow several successful chunks.

### Errors and behavior

The transfer waits for capacity without re-encoding the same chunk and waits
for its flush before reading again. Frames from other producers can run between
chunks. A reader error is reported at `Provider`. An encoder error becomes
`ProviderFailed` at `RequestBuild`. An unwinding encoder becomes
`CallbackPanicked` at that stage. Empty and oversized encoded frames fail at
`Admission`. Losing the generation ends the transfer without replay. Dropping
the future withdraws queued work but cannot retract a claimed frame.

### Example

The sender encodes `fgh` at payload offsets zero and two. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSendReceipt::written()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn written(&self) -> Result<()>
```

### Steps

Borrow a receipt returned by [immediate submission](#tcpsendertry_enqueue_frame_with)
and await the final outcome. Retain the receipt to check the same result again.

### Parameters

Only the borrowed receipt. The method takes no separate timeout or retry policy.

### Callback parameters

None.

### Return values

`Ok(())` after a successful local flush or `Err(NetError)` for the final
failure. The receipt retains its result through session shutdown.

### Errors and behavior

Dropping the wait leaves the send running. A write attempt without a confirmed
flush can return `DeliveryUnknown`, even if the first write failed. Successful
idempotent replay cannot rule out duplicates. If wakeup worker registration
fails, this wait can return `DeliveryUnknown` at `Dispatch` with a
`ResourceExhausted` cause. In that case wait again on the retained receipt to
obtain the send result.

### Example

The producer waits for frame E before starting the bulk transfer. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSendReceipt::quality_ref()`

### Required features

`tcp-client` and `quality-doctor`.

### Function signature

```text
pub fn quality_ref(&self) -> Option<open_net::quality::QualityReportRef>
```

### Steps

Configure TCP diagnostics and call `net.quality_doctor()` before sending.
Copy the reference from an accepted receipt and use the same collector
to [look up the report](../quality_doctor.md#engine-owned-tcp-diagnostics).

### Parameters

Only the borrowed receipt. No collector or request ID is passed to this method.

### Callback parameters

None.

### Return values

`Some(reference)` identifies the logical frame across retries. `None` means
no observation was allocated, for example when collection was inactive.

### Errors and behavior

This accessor is infallible. It does not wait for completion. A reference can
identify an active observation and does not guarantee retention. Use
`written()` to obtain the send outcome regardless of diagnostic availability.

### Example

The producer saves the reference for frame E, waits for its flush and looks
up the report if available. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSession::send_frame()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_frame(&self, frame: Vec<u8>, priority: Priority) -> Result<()>
```

### Steps

Keep the session alive, wait for readiness and send an application-encoded
frame directly from the session owner.

### Parameters

`frame` contains the complete nonempty wire bytes. `priority` selects the
application queue.

### Callback parameters

None.

### Return values

`Ok(())` after local write and flush or `Err(NetError)` on failure.

### Errors and behavior

Uses the same queue and single-attempt behavior as
[`TcpSender::send_frame`](#tcpsendersend_frame). Admission is immediate. The
call consumes the frame even if admission fails. Stopping the wait can
withdraw queued work but cannot retract bytes already written.

### Example

The session sends frame A at high priority. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSession::send_frame_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_frame_with(&self, frame: Vec<u8>, options: TcpSendOptions) -> Result<()>
```

### Steps

Construct options for this frame and await the send directly on the session.
Use a generation pin when handling a connection-specific reply.

### Parameters

`frame` supplies owned wire bytes. `options` controls priority, generation,
timeout and retry behavior.

### Callback parameters

None.

### Return values

`Ok(())` after the final successful flush or `Err(NetError)` on failure.

### Errors and behavior

This forwards to [`TcpSender::send_frame_with`](#tcpsendersend_frame_with).
A stale generation returns `NotConnected` on an open session. Admission
rejects insufficient capacity immediately. Dropping the future stops further
retries. Check for `DeliveryUnknown` before resubmitting.

### Example

The owner sends frame C with a deadline and generation pin. See the [loopback program](#send-and-verify-frames-on-loopback).

## `TcpSession::send_chunked_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_chunked_with<R, F>(
    &self,
    reader: R,
    options: TcpChunkOptions,
    encode: F,
) -> Result<u64>
where
    R: tokio::io::AsyncRead + Unpin,
    F: FnMut(u64, &[u8]) -> std::io::Result<Vec<u8>>
```

### Steps

Open a reader and choose an encoding suitable for the peer. Pass the reader,
chunk options and encoder directly to the ready session.

### Parameters

`reader` supplies the payload. `options` sets limits and scheduling. `encode`
constructs an owned frame for each nonempty read.

### Callback parameters

The encoder receives the zero-based payload offset and a borrowed slice of
input. Return a complete wire frame or an I/O error. No callback runs at EOF.

### Return values

`Ok(count)` gives the total number of flushed input bytes. `Err(NetError)`
reports failure without returning a resumable offset.

### Errors and behavior

This uses [the sender transfer loop](#tcpsendersend_chunked_with), including
its capacity waits, single-generation boundary and error mapping. An interruption
can follow successful writes. Resume only from a position the peer confirms.

### Example

The second transfer sends `ij` in one frame with a fresh offset of zero. See the [loopback program](#send-and-verify-frames-on-loopback).

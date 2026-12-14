# TCP client guide

Use a raw connection when the application owns socket I/O and framing. Use a managed session for framed messages, application login, reconnects and heartbeats. Both APIs require Rust 1.89 or later.

| Task | API reference |
| --- | --- |
| Register a client, dial a route or stop an I/O task | [Named clients and raw connections](tcp/README.md) |
| Verify a certificate when the route and identity differ | [TCP over TLS](tcp/tls.md) |
| Define a frame, log in and reconnect | [Managed sessions](tcp/session.md) |
| Bound the queue, track a write or transfer a file | [Sending and receipts](tcp/send.md) |
| Check peer responsiveness | [Application heartbeats](tcp/heartbeat.md) |

## Install the TCP client

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client"] }
tokio = { version = "1", features = ["io-util", "macros", "rt"] } # For the echo example below.
```

Create a named client with `OpenNet::create_tcp_client`. Pass a DNS name or IP address with a port to `connect`, or pass a `SocketAddr` to `connect_with` using `TcpEndpoint::from(addr)`. Both forms preserve numeric IPv6 scope IDs, as in `[fe80::1%11]:443`. Use the raw decimal interface index, without URI encoding. A connected stream exposes the actual local and peer addresses through `local_addr()` and `peer_addr()`. Raw reads and writes use `AsyncRead` and `AsyncWrite` and return `std::io::Result`. Managed operations return `open_net::Result`. See the [raw I/O example](../examples/tcp_raw.rs) and [framing example](../examples/tcp_frames.rs).

## Sharing one engine

Keep one `Arc<OpenNet>` in the host and give each component a distinct client name. The registry keeps a client alive even after its last application handle drops. Pass this example the address of an echo server that accepts two simultaneous connections.

```rust
use open_net::{tcp::TcpClientConfig, BoxError, OpenNet, OpenNetConfig};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let address = std::env::args_os()
        .nth(1)
        .ok_or("provide an echo server address")?
        .into_string()
        .map_err(|_| "expected a UTF-8 address")?;
    let net = Arc::new(OpenNet::new_with_config(
        OpenNetConfig::default().with_runtime_worker_threads(1),
    )?);
    let config = TcpClientConfig::default()
        .with_connect_timeout(Duration::from_secs(10))
        .with_nodelay(false);
    let a = net.create_tcp_client_with_config("a", config.clone()).await?;
    let b = net.create_tcp_client_with_config("b", config).await?;
    let _first = a.connect(&address).await?;
    let mut second = b.connect(address).await?;
    net.destroy_tcp_client("a").await?;
    second.write_u8(42).await?;
    if second.read_u8().await? != 42 {
        return Err("unexpected echo".into());
    }
    net.shutdown().await?;
    Ok(())
}
```

Have a host task await destruction outside SDK callbacks and workers. Destruction interrupts the named client's pending I/O. Join any application reader tasks separately. Only the host calls `net.shutdown().await` when all components are done.

## Choosing a connection after login

The [candidate example](../examples/tcp_candidates.rs) uses each input's original position as its ID. It starts dials 500 ms apart and tries application logins one at a time while backup dials continue. The stagger and the decision to stop on a refused connection are application policies.

For application-managed TLS, adapt each candidate task as follows.

1. After the stagger delay, wrap lazy client initialization, the raw dial and the external handshake in one application timeout. The library's `with_total_timeout` starts when the dial is first polled and excludes an external handshake.
2. Use `endpoint.host_port()?` to read the route before moving the endpoint into `connect_with`. Copy a borrowed name if needed. For an IP route, the host omits any IPv6 scope ID. An explicit verification name takes precedence.
3. Before wrapping the raw stream, save its socket addresses. To interrupt a split reader when the connection owner drops, have the owner hold the guard returned by `raw.abort_handle().abort_on_drop()`. Move the guard with the selected stream and retain it through graceful shutdown.
4. Keep the remaining tasks until login succeeds. On failure, abandon the rejected stream and join its reader before reusing shared state. Dropping the task set cancels outstanding tasks. The caller owns streams already taken from the set.

## Sending across a disconnect

After a managed session reaches `Ready`, choose a priority for every application frame. Call `send_frame(wire, Priority::Normal)` to wait for a local write and flush. For a deadline, generation or retry policy, pass `TcpSendOptions::new(priority)` to either `send_frame_with` or `try_enqueue_frame_with`. During login, `TcpHandshakeIo::send_frame` also takes a priority. Login has exclusive access to the connection, so its writes run in call order.

Use the immediate admission API to recover the original allocation if admission fails.

```rust
use open_net::{
    error::ErrorKind,
    retry::{Backoff, RetrySchedule},
    tcp::{Priority, ReplaySafety, TcpSendOptions, TcpSender},
    Result,
};
use std::time::Duration;

async fn send_or_return(sender: &TcpSender, wire: Vec<u8>) -> Result<Option<Vec<u8>>> {
    let retry = RetrySchedule::builder()
        .max_attempts(3)
        .backoff(Backoff::constant(Duration::from_millis(500)))
        .build()?;
    let options = TcpSendOptions::new(Priority::Normal)
        .with_retry(retry, ReplaySafety::UnsentOnly)
        .with_timeout(Duration::from_secs(10));
    let receipt = match sender.try_enqueue_frame_with(wire, options) {
        Ok(receipt) => receipt,
        Err(rejected) if rejected.error().kind() == ErrorKind::QueueFull => {
            return Ok(Some(rejected.into_inner()));
        }
        Err(rejected) => return Err(rejected.into_error()),
    };
    receipt.written().await?;
    Ok(None)
}

fn main() {
    let _ = send_or_return;
}
```

1. At admission, a full queue returns `QueueFull`. A frame too large for an empty queue returns `ItemTooLarge`. Call `into_parts()` on the rejection to recover the error and payload together.
2. After admission, the session drives all attempts even if you drop the receipt or cancel a wait. Repeated calls to `written()` observe the same final result. Dropping an asynchronous `send_frame` or `send_frame_with` future withdraws its queued frame and stops further retries. A writer that has already claimed the frame finishes its current attempt.
3. Success means every byte was written and flushed locally. Once the writer starts a frame, an error or an interruption before a successful flush leaves delivery unknown. Even when the first write reports an error, the peer may already have received bytes. Use an application ACK when peer confirmation is required.
4. The default send makes one attempt. With a retry schedule, `ReplaySafety::UnsentOnly` allows a frame to move to the next connection if the old connection failed before its writer attempted the frame. An uncertain write returns `DeliveryUnknown`. Use `ReplaySafety::Idempotent` to allow a full replay when the same bytes are valid on the new connection and duplicate delivery is harmless. Each retry requires an unpinned generation, a new ready connection and remaining retry and deadline budget. See the [managed upload example](../examples/tcp_managed_upload.rs).

The example allows up to three successful queue admissions, including the original. A connection that disappears before the frame joins its queue consumes no attempt. Once admitted, the attempt counts even if the connection fails before the writer claims it. A single ten-second budget covers admission, queueing, writing, flushing, backoff and waiting for a new ready connection. Configure session reconnection separately with `TcpSessionOptions::with_reconnect`. Initial rejection (including a missing ready connection) returns the original bytes immediately. A pending retry holds its original frame and byte credits. It rejoins the tail of its priority queue on the next eligible connection. A pinned generation disables replay. If automatic replay is allowed after an uncertain write and recovery later times out, the result remains `DeliveryUnknown`. A successful local flush ends the operation even if an application ACK is subsequently lost.

The writer checks the send deadline before continuing a partial write and before flushing. The recorded local flush time determines success, even if you read the receipt much later. A synchronous operation such as encrypting a TLS record can run past the deadline before yielding control. In that case the SDK can only report the timeout when the operation returns. A frame that expired before its first write returns `TimedOut`. An attempted write that misses the deadline returns `DeliveryUnknown` with a `TimedOut` cause. The peer may already have received bytes. The SDK retires the affected stream and does not replay the frame past the deadline.

A receipt keeps its final result after session shutdown. Async frame sends, chunk sends, and receipt waits dispatch executor wakeups on a shared pool of up to four workers. A wakeup can cancel its wait or initiate session closure without blocking the socket writer. Keep custom wakers short because slow callbacks can delay other waiters. The last session releases the pool as outstanding registrations and queued notifications drain, independently of the engine's runtime. If worker startup fails while registering a wait, the wait reports `DeliveryUnknown` at `Dispatch` with a `ResourceExhausted` cause. A retained receipt can be polled again for its final send result.

Calls to destroy the client or shut down the engine from inside an SDK callback initiate cleanup and return an error if they would wait for their own execution context. Await completion from outside the callback.

On a normal session close the SDK gives TLS an opportunity to send `close_notify` after both I/O workers retire. It does not wait indefinitely for a peer that has stopped reading. Complete any application-level exchange that requires peer confirmation before closing.

## Sending chunks alongside heartbeats

Both `TcpSender` and `TcpSession` support `send_chunked_with`. Supply an asynchronous reader and an encoder that turns each payload slice into a complete wire frame. The encoder receives the byte offset in the input. This example encodes a four-byte body length, an eight-byte offset and the payload. The peer must understand this format.

```rust
use open_net::{tcp::{Priority, TcpChunkOptions, TcpSender}, Result};

async fn upload(sender: &TcpSender, mut input: &[u8], generation: u64) -> Result<u64> {
    let options = TcpChunkOptions::new(Priority::Low)
        .with_generation(generation)
        .with_chunk_size(16 * 1024);
    sender.send_chunked_with(&mut input, options, |offset, chunk| {
        let mut wire = Vec::with_capacity(12 + chunk.len());
        wire.extend_from_slice(&((8 + chunk.len()) as u32).to_be_bytes());
        wire.extend_from_slice(&offset.to_be_bytes());
        wire.extend_from_slice(chunk);
        Ok(wire)
    }).await
}

fn main() {
    let _ = upload;
}
```

The default maximum read size is 64 KiB. The input buffer is also capped by the session frame and send-byte limits. A read can return fewer bytes. Allow space for the encoder's header in both the maximum frame size and the send queue byte budget. The SDK waits for queue space and each local flush before reading more. `with_pacing` sets a minimum delay between a flush and the next send. `with_timeout` sets a single budget for the whole transfer, including reads, encoding, pacing, queueing and writes.

Without `with_generation`, the SDK selects the ready generation when the transfer starts. It never replays a prefix on another connection. Success returns the number of input bytes flushed. EOF produces no frame. The application defines the end-of-transfer frame, peer acknowledgement and any recovery after an interruption. The [managed upload example](../examples/tcp_managed_upload.rs) shows a file-like reader, login, heartbeats and a final receipt.

When all application queues are ready, each rotation serves four High, two Normal and one Low frame, in FIFO order within a priority. Heartbeats have a reserved slot and default to the highest priority. `TcpHeartbeatConfig::with_priority` sets the priority for both scheduled probes and `send_now()`. Selection happens between complete frames. A frame already being written or flushed can delay a probe, even at Low priority. The send deadline includes queueing. The response deadline starts after the probe's local flush. A peer sending large downloads must also provide frame boundaries where it can write a response.

## Limiting receive backlog

```rust
use open_net::tcp::TcpSessionOptions;

fn main() {
    let _options = TcpSessionOptions::default()
        .with_max_frame_len(1024 * 1024)
        .with_receive_queue_limits(32, 4 * 1024 * 1024);
}
```

With these settings four queued 1 MiB frames exhaust the byte budget. The mailbox charges each complete wire frame, including its header, until the application dequeues it. Heartbeat ACKs consumed by the heartbeat handler bypass the mailbox. A frame larger than the entire mailbox budget ends the session with `ItemTooLarge` at `Receive`. Accumulated frames exhausting either limit end it with `QueueFull` at `Receive`. Already queued frames arrive in order before the terminal error. The default limits the mailbox to 128 frames. Mixing `with_receive_queue_capacity` and `with_receive_queue_limits` uses the last frame count and retains the explicit byte budget.

## Authenticating a service at a known address

Enable `tcp-client-tls` and select a [provider](tls.md#build-requirements) in the application. The [TCP TLS guide](tcp/tls.md) uses the following dependencies.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client-tls"] }
rustls-openssl = { version = "0.4.2", default-features = false, features = ["tls12"] }
```

Pass the provider in an `Arc` to `TlsConfig::with_crypto_provider`, then pass that configuration to `TcpClientConfig::with_tls_config`. The [runnable TLS example](../examples/tcp_tls.rs) shows the complete setup. With a known `SocketAddr`, call `client.connect_with(TcpEndpoint::tls_addr(address, name), Default::default()).await?`.

The IP and port select the socket. The independent server name selects the certificate identity. For private CAs, configure the trusted roots on `TlsConfig` before creating the client. Applications enabling default WebSocket support also need to supply a provider at engine creation. See [TLS providers and platform setup](tls.md).

## Handling dial errors and logs

```rust
use open_net::{error::{ErrorKind, ErrorStage}, NetError};

fn report_dial(error: &NetError) -> std::io::Result<()> {
    use std::io::Write;
    let mut log = std::io::stderr().lock();
    match (error.kind(), error.context().stage) {
        (ErrorKind::Io, Some(ErrorStage::Dns)) =>
            writeln!(log, "system resolver failed ({:?})", error.io_kind()),
        (ErrorKind::TimedOut, Some(ErrorStage::Dns)) =>
            writeln!(log, "DNS lookup exceeded its deadline"),
        (kind, stage) =>
            writeln!(log, "dial failed ({kind:?}, {stage:?}, {:?})", error.io_kind()),
    }
}

fn main() {
    let _ = report_dial;
}
```

`kind()` classifies the failure, `context().stage` identifies the operation, and `io_kind()` exposes the system I/O classification when available. A total dial deadline can also yield `DeadlineExceeded`. The public `LogType::TCP` category (7) is available with any feature combination. When matching `LogType`, include a wildcard arm to handle other categories.

## Observing TCP connections and managed frames

Enable the `quality-doctor` feature along with `tcp-client` or `tcp-client-tls`.
Choose Basic or Detailed in `OpenNetConfig` and call `net.quality_doctor()`
before dialing. See [the TCP diagnostic example](quality_doctor.md#engine-owned-tcp-diagnostics)
for protocol selection, connection reports and interpreting queue, write,
flush and heartbeat delays. Retain a send receipt's `quality_ref()` to
look up one logical frame across retry attempts.

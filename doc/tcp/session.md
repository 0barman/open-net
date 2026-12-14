# Managed TCP sessions

[Client setup](README.md) · [TCP overview](../tcp.md) · [Sending frames](send.md) · [Heartbeats](heartbeat.md)

Use a managed session when the application can determine the length of a
complete wire frame and wants the client to own reading, writing and recovery.
The application supplies the framing rule and, if needed, a login exchange.
For a custom stream wrapper or independent control of each half of a connection,
use a [raw connection](README.md).

## Run a framed session

Add these dependencies to your application.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client"] }
tokio = { version = "1", features = ["macros", "rt", "net", "io-util", "sync", "time"] }
```

Copy the following program into `src/main.rs` and run `cargo run`. It starts a
local peer on an ephemeral port. The first byte of each frame gives its total
length, including that byte. The peer sends its login reply and a welcome
frame together. The login consumes only the reply, leaving the welcome frame
for the application.

```rust
use open_net::{
    retry::{RetryDecision, RetrySchedule},
    tcp::{
        Priority, TcpEndpoint, TcpHandshakeCallback, TcpHandshakeIo,
        TcpSessionOptions,
    },
    BoxError, NetError, OpenNet,
};
use std::{future::Future, io, pin::Pin, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

fn frame_len(bytes: &[u8]) -> io::Result<Option<usize>> {
    Ok(bytes.first().copied().map(usize::from))
}

struct Login;

impl<'a> TcpHandshakeCallback<'a> for Login {
    fn handshake(
        &self,
        io: &'a mut TcpHandshakeIo,
    ) -> Pin<Box<dyn Future<Output = open_net::Result<()>> + Send + 'a>> {
        Box::pin(async move {
            io.send_frame(vec![2, b'?'], Priority::High).await?;
            match io.recv_frame().await? {
                Some(reply) if reply == [2, b'!'] => Ok(()),
                Some(_) => Err(NetError::protocol("unexpected login response")),
                None => Err(NetError::protocol("peer closed during login")),
            }
        })
    }
}

async fn serve(listener: TcpListener) -> Result<(), BoxError> {
    let (mut socket, _) = listener.accept().await?;
    let mut frame = [0; 2];
    socket.read_exact(&mut frame).await?;
    if frame != [2, b'?'] {
        return Err("invalid login request".into());
    }
    socket.write_all(&[2, b'!', 2, b'W']).await?;
    socket.read_exact(&mut frame).await?;
    socket.write_all(&frame).await?;

    // Keep the connection open until the client closes the session.
    if socket.read(&mut frame).await? != 0 {
        return Err("unexpected data after echo".into());
    }
    Ok(())
}

async fn exchange(net: &OpenNet, endpoint: TcpEndpoint) -> Result<(), BoxError> {
    let client = net.create_tcp_client("framed").await?;
    let schedule = RetrySchedule::builder().max_attempts(2).build()?;
    let options = TcpSessionOptions::default()
        .with_max_frame_len(255)
        .with_send_queue_limits(8, 1024)
        .with_receive_queue_limits(16, 1024)
        .with_receive_queue_capacity(8)
        .with_reconnect(schedule)
        .with_reconnect_classifier(|error| match error.io_kind() {
            Some(io::ErrorKind::ConnectionRefused) => RetryDecision::Stop,
            _ => RetryDecision::Default,
        })
        .with_handshake_timeout(Duration::from_secs(2))
        .with_handshake(Login);
    options.validate()?;

    let mut session = client
        .start_session_with_framing(endpoint, options, frame_len)
        .await?;
    let mut states = session.subscribe_state();
    let generation = session.wait_ready().await?;
    let (source, welcome) = session.recv_frame_with_generation().await?
        .ok_or("missing welcome frame")?;
    if source != generation || welcome != [2, b'W'] {
        return Err("unexpected welcome frame or generation".into());
    }

    let sender = session.sender();
    sender.send_frame(vec![2, b'A'], Priority::Normal).await?;
    let echo = session.recv_frame().await?.ok_or("missing echo")?;
    if echo != [2, b'A'] {
        return Err("unexpected echo".into());
    }
    session.close().await?;
    let final_state = states.wait_for(|state| state.terminal_result().is_some()).await?;
    if final_state.ready_generation().is_some() {
        return Err("closed session still has a ready generation".into());
    }
    final_state.terminal_result().ok_or("missing final result")??;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = TcpEndpoint::from(listener.local_addr()?);
    let net = OpenNet::new()?;
    let result = timeout(Duration::from_secs(10), async {
        tokio::try_join!(serve(listener), exchange(&net, endpoint))
    }).await;
    let shutdown = net.shutdown().await;
    result??;
    shutdown?;
    Ok(())
}
```

The outer timeout limits the whole local exchange. The login timeout applies
separately to each connection. If the exchange fails early, dropping the
session requests cleanup. The program also waits for engine shutdown.

## Connection and frame ownership

1. Keep the engine and the returned `TcpSession` alive. The client starts the
   connection in the background. The session owns a single application inbox.
2. Use `wait_ready()` before sending. Each successful transport and optional
   login receives a generation number, starting at one within that session.
   A failed attempt before readiness consumes no generation number.
3. Give other tasks a `TcpSender`. Keep one mutable session owner to receive
   frames. Reader and writer tasks progress independently once ready.
4. If reconnecting, check the generation on received frames before associating
   them with a request. A frame queued before a disconnect may arrive at the
   application after the next generation is ready. For outgoing messages,
   choose a [generation and replay policy](send.md) separately.
5. Await `close()` when the application needs the final outcome. Handle
   application acknowledgements before closing if the protocol requires them.

| `TcpSessionState` | Meaning |
| --- | --- |
| `Connecting` | The initial dial or a recovery attempt is in progress, including any configured transport TLS. |
| `Handshaking` | The application login callback has exclusive access to framed I/O. |
| `Ready(generation)` | The connection completed login and opened ordinary send admission. |
| `BackingOff` | The session is evaluating recovery or waiting for another attempt. |
| `Closed` | The session ended successfully, including a clean peer EOF when no recovery follows. |
| `Failed(error)` | The session ended with a terminal error. |

State observers can skip intermediate values. Match this non-exhaustive enum
with a fallback arm. The session can stop accepting writes before observers
receive the next state.

## `TcpClient::start_session_with_framing()`

### Required features

`tcp-client`. For a TLS endpoint, also enable `tcp-client-tls` and configure a
[TLS provider](../tls.md).

### Function signature

```text
pub async fn start_session_with_framing<F>(
    &self,
    endpoint: TcpEndpoint,
    options: TcpSessionOptions,
    frame_len: F,
) -> Result<TcpSession>
where
    F: Fn(&[u8]) -> io::Result<Option<usize>> + Send + Sync + 'static
```

### Steps

Choose a route and session options. Pass a framing function, await admission
and retain the returned owner. Await `wait_ready()` to check connection and
login success.

### Parameters

| Parameter | Purpose |
| --- | --- |
| `endpoint` | Route and optional TLS identity reused on each attempt. |
| `options` | Frame size, queue limits, application login and recovery settings. |
| `frame_len` | Synchronous parser shared across the session's physical connections. |

### Callback parameters

The parser receives a nonempty slice starting at the current inbound frame.
It can contain a partial header, part of a body or several complete frames.

- Return `Ok(None)` while the length is unknown.
- Return `Ok(Some(total))` as soon as you know the complete length, including
  header and trailer. The client remembers it until enough bytes arrive and
  preserves any bytes that follow the frame.
- Return an I/O error for an invalid header. The client maps this to
  `Protocol` at `Receive`.

The parser also frames login replies. The application must encode outbound
frames itself.

### Return values

`Ok(TcpSession)` confirms admission. `Err(NetError)` reports configuration or
client admission failure.

### Errors and behavior

Invalid options yield `InvalidConfig`. A client closed to new sessions returns
`Closed`. Dial and login failures occur after admission. Inspect `wait_ready()`
or the terminal state for those errors.

A zero declared length produces `Protocol`. A declared length over the limit
or an undecided length at the limit produces `ItemTooLarge`. EOF with a partial
frame produces `Io` with `io_kind() == Some(UnexpectedEof)`. All three occur
at `Receive` and end that physical connection.

### Example

The [local session](#run-a-framed-session) uses `frame_len` to read the total
length from one byte.

## `TcpSessionOptions::with_max_frame_len()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_max_frame_len(self, bytes: usize) -> Self
```

### Steps

Set the largest legal frame in your wire format before starting the session.

### Parameters

`bytes` includes all headers and trailers. The default is 1 MiB.

### Callback parameters

None.

### Return values

The updated options, with the supplied limit for both directions.

### Errors and behavior

Use 1 through `isize::MAX as usize`. Validation rejects other values with
`InvalidConfig`. The limit applies to every frame, including login and
heartbeat traffic. A smaller send or receive byte budget can further restrict
application frames.

### Example

The [local session](#run-a-framed-session) caps frames at 255 bytes because the
total length fits in one byte.

## `TcpSessionOptions::with_send_queue_limits()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_send_queue_limits(self, frames: usize, bytes: usize) -> Self
```

### Steps

Set both limits to bound outstanding application sends across all priorities.
Include the largest encoded frame you intend to submit.

### Parameters

`frames` limits the number of outstanding sends and defaults to 128. `bytes`
limits their total wire bytes and defaults to 4 MiB.

### Callback parameters

None.

### Return values

The updated options with both limits replaced.

### Errors and behavior

Both values must be positive. Validation rejects zero with `InvalidConfig`. One
frame over the byte limit produces `ItemTooLarge`. If the remaining capacity is
insufficient, immediate enqueue returns `QueueFull`. A pending retry holds its
credits. Heartbeats use a separate control slot. See [send admission](send.md).

### Example

The [local session](#run-a-framed-session) sets limits of eight frames and
1,024 bytes.

## `TcpSessionOptions::with_receive_queue_capacity()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_receive_queue_capacity(self, frames: usize) -> Self
```

### Steps

Choose how many complete application frames the inbox may retain before the
consumer reads them.

### Parameters

`frames` defaults to 128. The supported range is 1 through `usize::MAX >> 3`.

### Callback parameters

None.

### Return values

The updated options with the new count and any explicit byte limit preserved.

### Errors and behavior

Validation returns `InvalidConfig` for an unsupported count. By default, the
inbox has no separate byte limit. A full inbox ends the session with
`QueueFull` at `Receive`. Buffered frames remain available before that error.

### Example

The [local session](#run-a-framed-session) lowers the count from 16 to eight
while keeping the 1,024-byte limit.

## `TcpSessionOptions::with_receive_queue_limits()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_receive_queue_limits(self, frames: usize, bytes: usize) -> Self
```

### Steps

Choose both the maximum backlog and the total bytes your application allows in
the inbox.

### Parameters

`frames` must be in the range 1 through `usize::MAX >> 3`. `bytes` counts
complete wire bytes including headers. Zero allows only matched heartbeat
acknowledgements to pass the receive path once ready.

### Callback parameters

None.

### Return values

The updated options with both receive limits replaced.

### Errors and behavior

Invalid counts fail validation. A single frame exceeding the byte budget ends
the session with `ItemTooLarge`. Exhausting the remaining frame or byte
capacity ends it with `QueueFull`. Both errors occur at `Receive`. Dequeuing
releases the bytes immediately. Matched [heartbeat
acknowledgements](heartbeat.md) bypass the inbox.

### Example

The [local session](#run-a-framed-session) sets an explicit byte limit before
adjusting the count.

## `TcpSessionOptions::with_reconnect()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_reconnect(self, schedule: RetrySchedule) -> Self
```

### Steps

Build a [retry schedule](../retry.md) and attach it before starting the
session. Omit this method to disable recovery.

### Parameters

`schedule` sets the total attempts per outage, backoff and jitter. The attempt
count includes the first dial.

### Callback parameters

None.

### Return values

The updated options with recovery enabled.

### Errors and behavior

The first dial is immediate. After a ready connection drops, an eligible loss
starts a fresh budget with another immediate dial. Even
`RetrySchedule::no_retry()` permits that one dial per outage when installed
here. Later unsuccessful attempts use the schedule until the budget runs out.
Exhaustion preserves the final connection error. Configure [frame
replay](send.md) independently.

### Example

The [local session](#run-a-framed-session) permits up to two connection
attempts per outage.

## `TcpSessionOptions::with_reconnect_classifier()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_reconnect_classifier(
    self,
    classifier: impl Fn(&NetError) -> RetryDecision + Send + Sync + 'static,
) -> Self
```

### Steps

Enable recovery with `with_reconnect` and add a short synchronous classifier
when your application needs a different retry decision.

### Parameters

`classifier` receives eligible failures. Installing a classifier alone leaves
recovery disabled.

### Callback parameters

Inspect the borrowed error and return `RetryDecision::Retry`, `Stop` or
`Default`. For a clean peer EOF after readiness, the callback sees an I/O error
with `UnexpectedEof` at `Receive`. Stopping there gives a clean session end.

### Return values

The updated options with the classifier installed.

### Errors and behavior

The default retries `Dns`, `Io`, `TimedOut`, `NotConnected` and
`DeliveryUnknown`. The classifier cannot override a spent attempt budget or the
terminal kinds `Closed`, `EngineDropped`, `Cancelled`, `QueueFull`, `Tls`,
`InvalidConfig`, `InvalidInput`, `CallbackPanicked` and `ItemTooLarge`. The
session skips the callback in those cases.

### Example

The [local session](#run-a-framed-session) stops on connection refusal and
delegates other errors to the default classifier.

## `TcpSessionOptions::with_handshake_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_handshake_timeout(self, timeout: Duration) -> Self
```

### Steps

Set a separate deadline for the application login on each established
transport.

### Parameters

`timeout` defaults to ten seconds. Use a positive duration that fits a
monotonic deadline.

### Callback parameters

None.

### Return values

The updated options with the requested login timeout.

### Errors and behavior

Validation rejects zero and unrepresentable deadlines even when no login is
installed. With a login, expiration returns `TimedOut` at `Response` for that
attempt. The dial has its own connection timeout. Keep the callback
asynchronous so the timer can make progress.

### Example

The [local session](#run-a-framed-session) gives login two seconds within a
ten-second limit on the example as a whole.

## `TcpSessionOptions::with_handshake()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_handshake<F>(self, login: F) -> Self
where
    F: for<'a> TcpHandshakeCallback<'a> + Send + Sync + 'static
```

### Steps

Install an application login if the peer requires one before ordinary frames.
By default the session becomes ready after the transport connects.

### Parameters

`login` runs once for each successfully established transport, including after
reconnects. A cloneable async closure can implement the callback automatically.

### Callback parameters

The callback borrows `&mut TcpHandshakeIo` and must return a sendable future
yielding `Result<()>`. Send complete login frames, check the reply and return
`Ok(())` only after the protocol accepts the connection.

### Return values

The updated options with the login callback installed.

### Errors and behavior

Login runs after any transport TLS handshake. Ordinary sends cannot enter the
connection during login. An error ends the attempt before it receives a
generation number. If recovery is enabled, the session applies the configured
classification and budget.

### Example

The [local session](#run-a-framed-session) installs `Login` to verify a
two-byte reply.

## `TcpSessionOptions::validate()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn validate(&self) -> Result<()>
```

### Steps

Finish configuring the session. Call `validate()` to report configuration
errors before opening a session.

### Parameters

Only `&self`. You can pass the same options to session creation after
validation.

### Callback parameters

None.

### Return values

`Ok(())` when the configuration is valid. For `InvalidConfig`, inspect
`error.config_error()` for the rejected field.

### Errors and behavior

Validation checks the maximum frame length, both send limits, receive count and
handshake timeout. It allows a zero receive byte limit. It runs without
allocating queues, invoking callbacks or dialing. Session creation repeats
validation.

### Example

The [local session](#run-a-framed-session) propagates validation errors before
starting any session work.

## `TcpHandshakeCallback::handshake()`

### Required features

`tcp-client`.

### Function signature

```text
fn handshake(
    &self,
    io: &'a mut TcpHandshakeIo,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
```

### Steps

Implement `TcpHandshakeCallback<'a>` for a login type or provide a cloneable
async closure to `with_handshake`. Let the session invoke it on each
connection.

### Parameters

`&self` is the callback. `io` is the exclusive framed connection borrowed for
the lifetime of this attempt.

### Callback parameters

Use `io.send_frame(...)` and `io.recv_frame()` to exchange application login
frames. The returned future can retain the mutable connection borrow while
awaiting I/O.

### Return values

A pinned, boxed future that produces `Ok(())` for a successful login or
`Err(NetError)` to reject the attempt.

### Errors and behavior

The closure implementation clones the closure for each invocation. Share
credentials through application-owned synchronized state if reconnects need
updated values. Closing the session or reaching the login timeout can drop the
pending future. Avoid blocking calls and do not wait for the same session to
become ready from this callback.

### Example

The [local session](#run-a-framed-session) implements this trait for `Login`
and returns a protocol error on an unexpected reply.

## `TcpHandshakeIo::send_frame()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_frame(&mut self, frame: Vec<u8>, priority: Priority) -> Result<()>
```

### Steps

Encode a complete login request, including its wire header. Await the write
before reading a reply.

### Parameters

`frame` contains the exact bytes to write. `priority` accepts any `Priority`.
Login writes have exclusive use of the transport and execute in call order.

### Callback parameters

None.

### Return values

`Ok(())` confirms a local write and flush. Read the login reply to verify peer
acceptance.

### Errors and behavior

An empty frame yields `InvalidInput`. A frame over the session maximum yields
`ItemTooLarge`. These errors and transport I/O errors carry the `Write` stage.
The ordinary application send queue is bypassed.

### Example

The [local session](#run-a-framed-session) sends a two-byte request at
`Priority::High`.

## `TcpHandshakeIo::recv_frame()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn recv_frame(&mut self) -> Result<Option<Vec<u8>>>
```

### Steps

Read each required login response and validate it before completing the
callback. Handle a peer that ends the stream before replying.

### Parameters

Only the mutable login I/O handle.

### Callback parameters

None.

### Return values

`Ok(Some(frame))` contains one complete frame including its header. `Ok(None)`
indicates a clean EOF between frames.

### Errors and behavior

The session framing rule and size limit apply during login. A partial frame at
EOF produces `UnexpectedEof` in `io_kind()`. Return an error from the callback
if the exchange is incomplete. Bytes read ahead survive a successful login and
enter ordinary frame processing.

### Example

The [local session](#run-a-framed-session) consumes the login reply without
losing the welcome frame that follows it.

## `TcpSession::sender()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn sender(&self) -> TcpSender
```

### Steps

Keep the session owner in the task reading its inbox. Obtain a sender and clone
it for tasks that submit complete frames.

### Parameters

Only `&self`. The session retains its receive side.

### Callback parameters

None.

### Return values

A `TcpSender` sharing the session's send limits, readiness and recovery
lifecycle.

### Errors and behavior

Obtaining a handle is infallible. It does not wait for readiness or keep the
session alive after the owner drops. Check each send result, even after
`wait_ready()` succeeds. See [sending frames](send.md) for admission and
delivery errors.

### Example

The [local session](#run-a-framed-session) sends a request through the sender
and reads the echo from the session.

## `TcpSession::subscribe_state()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn subscribe_state(&self) -> tokio::sync::watch::Receiver<TcpSessionState>
```

### Steps

Create a receiver for each task that needs the latest session state. Inspect
the current value before waiting for subsequent changes.

### Parameters

Only `&self`. Each receiver tracks its own read position.

### Callback parameters

None.

### Return values

A receiver for the latest `TcpSessionState`. Its initial value can already
reflect a completed dial or a terminal outcome.

### Errors and behavior

Subscription is infallible. The receiver can skip short-lived states. Release
any borrowed snapshot before awaiting work that may publish a new state.
Retaining this receiver does not keep a session running.

### Example

The [local session](#run-a-framed-session) uses `wait_for` to inspect the final
state after closing.

## `TcpSessionState::ready_generation()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn ready_generation(&self) -> Option<u64>
```

### Steps

Inspect a state snapshot before correlating incoming data or pinning a send to
a particular connection.

### Parameters

Only the state snapshot.

### Callback parameters

None.

### Return values

`Some(generation)` for `Ready(generation)` and `None` for all other states.

### Errors and behavior

The getter is infallible and reads only the supplied snapshot. Readiness may
change immediately. Compare generation numbers only within one session. Use
`wait_ready()` to wait for current admission.

### Example

The [local session](#run-a-framed-session) reads this value from a terminal
state, where it is `None`.

## `TcpSessionState::terminal_result()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn terminal_result(&self) -> Option<Result<()>>
```

### Steps

Inspect this getter inside a state receiver predicate or after waiting for the
terminal state.

### Parameters

Only the state snapshot.

### Callback parameters

None.

### Return values

`None` while the session can still make progress. `Closed` maps to
`Some(Ok(()))`. `Failed(error)` maps to `Some(Err(error))` with a cloned error.

### Errors and behavior

The getter does not wait or initiate closure. A terminal state means the
connection workers have retired. The application inbox can still hold frames
queued before termination.

### Example

The [local session](#run-a-framed-session) waits for a final result and
propagates any failure.

## `TcpSession::wait_ready()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn wait_ready(&self) -> Result<u64>
```

### Steps

Await this method after session admission and when your application wants to
resume sending after a connection loss.

### Parameters

Only `&self`. Apply an application timeout to this wait if needed.

### Callback parameters

None.

### Return values

`Ok(generation)` for a ready connection that still accepts submissions at the
check. The first ready generation is one.

### Errors and behavior

A successful close before readiness returns `Closed`. A failed session returns
its terminal error. Loss of the state publisher before a usable result yields
`RuntimeUnavailable`. Cancelling this wait leaves the session running. A later
send can still fail if the connection changes.

### Example

The [local session](#run-a-framed-session) compares the returned generation
with the source of the welcome frame.

## `TcpSession::recv_frame()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn recv_frame(&mut self) -> Result<Option<Vec<u8>>>
```

### Steps

Use a mutable session owner to read complete application frames in order.
Choose `recv_frame_with_generation()` if the application must distinguish
connections.

### Parameters

Only `&mut self`. Both receive methods consume the same inbox.

### Callback parameters

None.

### Return values

`Ok(Some(frame))` includes the entire wire frame. `Ok(None)` means the session
ended successfully and the inbox is empty.

### Errors and behavior

Buffered frames precede a terminal error. The read can remain pending through
recovery. Heartbeat replies consumed by the heartbeat handler never enter this
inbox. Dequeuing immediately releases any charged bytes.

### Example

The [local session](#run-a-framed-session) reads the echo and checks its full
wire representation.

## `TcpSession::recv_frame_with_generation()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn recv_frame_with_generation(&mut self) -> Result<Option<(u64, Vec<u8>)>>
```

### Steps

Receive the next frame and compare its source generation with the connection
associated with your application request.

### Parameters

Only `&mut self`. Each successful frame read removes one item from the same
inbox as `recv_frame()`.

### Callback parameters

None.

### Return values

`Ok(Some((generation, frame)))` contains the source generation and complete
frame. `Ok(None)` signals a successful end after all buffered frames.

### Errors and behavior

The generation belongs to the connection that received the frame. It may differ
from the current ready generation. Buffered frames remain ordered through a
reconnect or terminal failure. The terminal error is returned after the inbox
drains.

### Example

The [local session](#run-a-framed-session) verifies that the welcome frame
belongs to the generation returned by `wait_ready()`.

## `TcpSession::close()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn close(&self) -> Result<()>
```

### Steps

Finish any required application exchange and then await closure. Keep the
session owner if you need to inspect the outcome or consume buffered frames.

### Parameters

Only `&self`. The method has no timeout parameter.

### Callback parameters

None.

### Return values

`Ok(())` for successful termination. A session that ended in failure returns
its terminal error, including on repeated calls.

### Errors and behavior

Polling this future requests shutdown of dialing, recovery, login, heartbeat
and I/O. Cancelling the wait leaves cleanup running. Dropping the owner also
requests shutdown without waiting. A lost state publisher can return
`RuntimeUnavailable`. Closing a session does not unregister the named client,
wait for application acknowledgements or close other sessions.

### Example

The [local session](#run-a-framed-session) closes after the echo, then checks
the final state while its sender and observer still exist.

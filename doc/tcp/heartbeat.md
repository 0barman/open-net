# Application heartbeats for managed TCP sessions

[Client setup](README.md) · [TCP overview](../tcp.md) · [Sessions and framing](session.md) · [Sending frames](send.md)

Use a heartbeat when the peer can recognize a probe in your application's
frame format. A successful local flush confirms that the writer finished
its work. To check that the peer processed the probe, configure a response
matcher and include the probe ID in the reply.

Keep both the `TcpSession` and its `TcpHeartbeatHandle` alive. A session runs
one heartbeat schedule. Dropping the handle stops that schedule. Dropping
the session requests shutdown of the entire session.

## Try a round trip on loopback

This program starts a local peer on an ephemeral port. Every frame contains
a one-byte tag and an eight-byte big-endian ID. The peer answers `P` with
`A` and echoes the ID. The session reader routes a matching reply directly
to the heartbeat, so the application does not need to call `recv_frame()`
to complete the probe.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client"] }
tokio = { version = "1", features = ["io-util", "macros", "net", "rt", "time"] }
```

Copy the program into `src/main.rs` and run `cargo run`. It exits silently
after confirming the reply and shutting down the session and engine.

```rust
use open_net::{
    retry::{Backoff, RetrySchedule},
    tcp::{HeartbeatFailureAction, Priority, TcpEndpoint, TcpHeartbeatConfig, TcpSessionOptions},
    BoxError, OpenNet,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn answer_probes(listener: TcpListener) -> Result<(), BoxError> {
    let (mut socket, _) = listener.accept().await?;
    let mut tag = [0_u8; 1];
    while socket.read(&mut tag).await? != 0 {
        if tag != [b'P'] {
            return Err("unexpected frame tag".into());
        }
        let id = socket.read_u64().await?;
        socket.write_u8(b'A').await?;
        socket.write_u64(id).await?;
        socket.flush().await?;
    }
    Ok(())
}

async fn probe(net: &OpenNet, endpoint: TcpEndpoint) -> Result<(), BoxError> {
    let client = net.create_tcp_client("heartbeat").await?;
    let options = TcpSessionOptions::default().with_max_frame_len(9);
    let session = client
        .start_session_with_framing(endpoint, options, |_| Ok(Some(9)))
        .await?;
    session.wait_ready().await?;

    let retry = RetrySchedule::builder()
        .max_attempts(2)
        .backoff(Backoff::constant(Duration::from_millis(200)))
        .build()?;
    let config = TcpHeartbeatConfig::new(Duration::from_secs(30), |id| {
        let mut frame = vec![b'P'];
        frame.extend_from_slice(&id.to_be_bytes());
        Ok(frame)
    })
    .with_priority(Priority::High)
    .with_send_timeout(Duration::from_secs(2))
    .with_response(Duration::from_secs(1), |id, frame| {
        frame.strip_prefix(b"A").is_some_and(|bytes| bytes == id.to_be_bytes())
    })
    .with_retry(retry)
    .with_failure_action(HeartbeatFailureAction::Stop);

    let heartbeat = session.start_heartbeat(config)?;
    heartbeat.set_interval(Duration::from_secs(60))?;
    heartbeat.defer_next(Duration::from_secs(90))?;
    // An explicit probe can run before the next periodic deadline.
    let result = heartbeat.send_now().await;
    heartbeat.stop();
    let closed = session.close().await;
    result?;
    closed?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = TcpEndpoint::from(listener.local_addr()?);
    let net = OpenNet::new()?;
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(answer_probes(listener), probe(&net, endpoint))
    }).await;
    let shutdown = net.shutdown().await;
    result??;
    shutdown?;
    Ok(())
}
```

The example stops after one manual cycle. In a long-lived application, retain
the handle alongside the session and drain ordinary frames. The
[upload example](../../examples/tcp_managed_upload.rs) shows how to run
periodic heartbeats during a transfer.

## How a probe completes

1. **Schedule.** Each ready physical connection has a generation number.
   The first periodic probe waits at least one interval after the generation
   becomes ready. Time spent disconnected does not count. Use `send_now()`
   for an immediate check.
2. **Write.** The factory builds a complete wire frame for a fresh probe ID.
   The send timeout covers frame construction, time in the queue, writing
   and flushing. A manual request made during connection setup or login
   also spends its first send budget waiting for readiness.
3. **Match.** Once the writer has accepted the entire frame, the reader can
   recognize a response from the same generation, even while the writer is
   flushing. The response timeout starts at successful local flush. A match
   alone cannot make a failed write successful.
4. **Retry or finish.** A retry uses a new ID and a fresh send budget on
   the same connection. A cycle ends on success, a non-retryable failure
   or exhaustion of the attempt budget. Concurrent manual checks share
   the active cycle, including any backoff.

In the example, a probe flushed after 1.5 seconds gets a full second to
receive its reply. If that reply times out, the next attempt starts after
200 ms. A late reply with the first ID cannot satisfy the second attempt.
Unmatched frames go to the application inbox.

## Choosing the failure action

`HeartbeatFailureAction` controls what happens when a cycle fails. Match
this non-exhaustive enum with a fallback arm.

| Action | Effect |
| --- | --- |
| `Continue` (default) | Keep scheduling periodic probes on the current connection while it remains available. |
| `Stop` | Stop the heartbeat and retain the failure on the handle. Leave the session open. |
| `Reconnect` | End the current connection and apply the session's reconnect policy to the failure. |

To recover from a missed response, enable `TcpSessionOptions::with_reconnect`
and select `Reconnect`. Recovery is disabled by default. The session decides
whether the failure permits a new connection. A successful reconnect starts
a new generation with the same active schedule. Probes from a lost generation
are not replayed on the new one.

## Method reference

The signatures below use `open_net::Result`, `std::time::Duration`,
`std::io` and `open_net::retry::RetrySchedule`. The heartbeat types and
`Priority` belong to `open_net::tcp`.

## `TcpSession::start_heartbeat()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn start_heartbeat(&self, config: TcpHeartbeatConfig) -> Result<TcpHeartbeatHandle>
```

### Steps

Start a framed session, build the heartbeat configuration and store the
returned handle. You may register the schedule before `wait_ready()` finishes.

### Parameters

`config` contains the interval, wire-frame factory, priority, timeouts,
optional reply matcher, retry schedule and failure action.

### Callback parameters

Registration stores the callbacks. The factory receives a probe ID and
the optional matcher receives that ID and a complete inbound frame.

### Return values

`Ok(handle)` owns the schedule. Registration does not wait for a probe.

### Errors and behavior

`InvalidConfig` identifies a zero or out-of-range interval, send timeout
or response timeout. `SessionAlreadyExists` means the session already has
an active heartbeat. Stop that handle before registering a replacement.
A closed session returns `Closed`.

### Example

[Register a schedule on a ready session](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::new()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn new<F>(interval: Duration, factory: F) -> Self
where
    F: Fn(u64) -> io::Result<Vec<u8>> + Send + Sync + 'static
```

### Steps

Choose an interval and encode the probe as one complete outbound frame.
Include any length prefix, message tag and ID required by the peer.

### Parameters

`interval` sets the periodic schedule. `factory` builds the bytes for each
attempt. Both the initial attempt and retries call it.

### Callback parameters

The factory receives a fresh `u64` probe ID and returns the wire bytes or
an I/O error. It runs synchronously, so keep it short.

### Return values

A configuration with `Priority::High`, a ten-second send timeout, no
response matcher, one attempt per cycle and `HeartbeatFailureAction::Continue`.

### Errors and behavior

`start_heartbeat` validates the interval. During a probe, a factory error
becomes `ProviderFailed` at `Heartbeat`. An empty frame fails with
`InvalidInput` and an oversized frame with `ItemTooLarge` at admission.
A factory that unwinds fails the attempt with `CallbackPanicked`.
The inbound length parser does not add headers to outgoing probes.

### Example

[Encode a tag and a big-endian ID](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::with_priority()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_priority(self, priority: Priority) -> Self
```

### Steps

Select a priority before registering the schedule. The setting applies to
periodic probes and manual checks.

### Parameters

`priority` selects the preferred control queue with `High`. `Normal` and
`Low` join the corresponding first-in, first-out queues.

### Callback parameters

None.

### Return values

The updated configuration.

### Errors and behavior

All priorities retain a reserved admission slot when the application queues
are full. A probe must still fit the session's maximum frame length. The
writer finishes its current frame before choosing the next one.

### Example

[Give probes high priority](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::with_send_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_send_timeout(self, timeout: Duration) -> Self
```

### Steps

Allow enough time to finish an in-progress application frame and flush the
probe. Budget separately for a peer response.

### Parameters

`timeout` limits one attempt's local send. The default is ten seconds.

### Callback parameters

None.

### Return values

The updated configuration.

### Errors and behavior

`start_heartbeat` rejects zero and out-of-range values with `InvalidConfig`.
A manual request that expires before a ready generation accepts it returns
`TimedOut` and sends no frame. Once the write starts, a timeout can leave
delivery uncertain. Synchronous factory work can delay observation of expiry.

### Example

[Set a two-second send budget](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::with_response()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_response<F>(self, timeout: Duration, matcher: F) -> Self
where
    F: Fn(u64, &[u8]) -> bool + Send + Sync + 'static
```

### Steps

Match both the response type and probe ID. Return `false` for ordinary
application traffic and replies to other attempts.

### Parameters

`timeout` is the response window after local flush. `matcher` selects
the frames consumed by the heartbeat.

### Callback parameters

The matcher receives the active probe ID and a borrowed complete wire frame,
including its header. It runs synchronously on the read path. Returning `true`
consumes a reply for the still-active probe. Earlier frames received before
the complete probe write go to the application without calling the matcher.

### Return values

The updated configuration with response matching enabled.

### Errors and behavior

`start_heartbeat` rejects zero and out-of-range timeouts with `InvalidConfig`.
A missing or late reply fails the attempt with `TimedOut` at `Heartbeat`.
A matcher that unwinds stops the heartbeat and reports `CallbackPanicked`.

### Example

[Check the response tag and echoed ID](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::with_retry()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_retry(self, retry: RetrySchedule) -> Self
```

### Steps

Build a [retry schedule](../retry.md) and pass it to the heartbeat
configuration. Include the initial attempt when choosing the count.

### Parameters

`retry` supplies the per-cycle attempt limit, backoff and jitter.

### Callback parameters

None.

### Return values

The updated configuration. The default permits one attempt.

### Errors and behavior

The schedule builder reports invalid settings before this call. Probe retries
skip `InvalidInput`, `ItemTooLarge`, `CallbackPanicked`, `Closed` and
`NotConnected`. Sending a retry does not reconnect the session.

### Example

[Allow two attempts with a 200 ms delay](#try-a-round-trip-on-loopback).

## `TcpHeartbeatConfig::with_failure_action()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_failure_action(self, action: HeartbeatFailureAction) -> Self
```

### Steps

Choose whether a failed cycle should leave the schedule running, stop it or
end the current physical connection.

### Parameters

`action` selects [`Continue`, `Stop` or `Reconnect`](#choosing-the-failure-action).

### Callback parameters

None.

### Return values

The updated configuration.

### Errors and behavior

The setter is infallible. The action governs subsequent scheduling.
A caller awaiting the failed cycle still receives its error. A request that
expires before a ready generation accepts it does not start a cycle on a
connection or trigger recovery.

### Example

[Stop scheduling after a failed cycle](#try-a-round-trip-on-loopback).

## `TcpHeartbeatHandle::send_now()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn send_now(&self) -> Result<()>
```

### Steps

Await the method for an immediate check. It joins a pending or active cycle
if one exists. Otherwise it requests a probe without waiting for the
periodic deadline.

### Parameters

None.

### Callback parameters

A new attempt uses the registered factory and optional matcher. Joining a
cycle does not invoke a separate factory for each caller.

### Return values

`Ok(())` means the frame was flushed locally and any required reply matched
in time. Without a matcher, success confirms only local flush.

### Errors and behavior

All callers share the first request's remaining deadline and retry budget.
The wait can outlast a single send timeout because responses and retries
have separate budgets. Dropping the future stops that caller's wait and
leaves the shared cycle running. If the connection ends before confirmation,
the waiter can receive `NotConnected`. A confirmed result survives a peer
close immediately after the reply.

### Example

[Check the peer immediately](#try-a-round-trip-on-loopback).

## `TcpHeartbeatHandle::set_interval()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn set_interval(&self, interval: Duration) -> Result<()>
```

### Steps

Call this method to change the recurring interval. It also resets the next
periodic deadline to one new interval from the call.

### Parameters

`interval` is the new positive duration between scheduled cycles.

### Callback parameters

None.

### Return values

`Ok(())` confirms the schedule was updated.

### Errors and behavior

Zero or an unrepresentable deadline returns `InvalidConfig`. A stopped
handle returns its stored error for a valid interval. Rescheduling leaves
an active response deadline intact.

### Example

[Change the interval to one minute](#try-a-round-trip-on-loopback).

## `TcpHeartbeatHandle::defer_next()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn defer_next(&self, delay: Duration) -> Result<()>
```

### Steps

After recent activity, postpone the next periodic probe without changing
the recurring interval.

### Parameters

`delay` sets a lower bound of now plus this duration. A zero delay is valid.

### Callback parameters

None.

### Return values

`Ok(())` means the later of the existing and requested deadlines applies.

### Errors and behavior

An unrepresentable deadline returns `InvalidConfig`. A stopped handle returns
its stored error for a valid delay. A deferral does not extend an active
response deadline or postpone a manual check. Starting a cycle schedules
the next periodic probe using the recurring interval.

### Example

[Defer a one-minute schedule for 90 seconds](#try-a-round-trip-on-loopback).

## `TcpHeartbeatHandle::stop()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn stop(&self)
```

### Steps

Call `stop()` or drop the handle to end the schedule. To use a different
factory or matcher, start another schedule on the open session.

### Parameters

None.

### Callback parameters

None. The controller releases its registered callbacks. A callback already
executing can finish.

### Return values

Returns `()` synchronously. Repeated calls are harmless.

### Errors and behavior

An explicit stop wakes outstanding waiters with `Cancelled`. A session
that closes the controller first records `Closed`. The handle retains the
first stop reason. Stopping the schedule does not close the session or
retract bytes already sent.

### Example

[Stop the heartbeat before closing the session](#try-a-round-trip-on-loopback).

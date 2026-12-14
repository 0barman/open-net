# Named TCP clients and raw connections

[TCP guide](../tcp.md) · [TLS](tls.md) · [Sessions](session.md) · [Sending](send.md) · [Heartbeats](heartbeat.md)

Use `TcpClient` for independent connections that share socket settings and a
shutdown boundary. A successful raw dial gives the caller a `TcpConnection`.
The caller owns framing, read and write deadlines, and any application login.
Choose a [managed session](session.md) to have open-net frame incoming bytes,
schedule outgoing frames and reconnect.

## Select the operation

| Goal | Entry point |
| --- | --- |
| Register a name or reuse a handle | [create_tcp_client](#opennetcreate_tcp_client), [create_tcp_client_with_config](#opennetcreate_tcp_client_with_config), [get_tcp_client](#opennetget_tcp_client) |
| Inspect or change socket policy before registration | [config](#tcpclientconfig), [connect timeout](#tcpclientconfigwith_connect_timeout), [no delay](#tcpclientconfigwith_nodelay), [keepalive](#tcpclientconfigwith_keepalive) |
| Inspect a route without connecting | [plain](#tcpendpointplain), [host_port](#tcpendpointhost_port) |
| Dial once or control retries | [connect](#tcpclientconnect), [connect_with](#tcpclientconnect_with), [retry](#tcpdialoptionswith_retry), [total deadline](#tcpdialoptionswith_total_timeout) |
| Capture the connected address pair | [local_addr](#tcpconnectionlocal_addr), [peer_addr](#tcpconnectionpeer_addr) |
| Interrupt one connection or release an entire client | [abort_handle](#tcpconnectionabort_handle), [abort_on_drop](#tcpaborthandleabort_on_drop), [destroy_tcp_client](#opennetdestroy_tcp_client) |

Add these dependencies. Each program on this page runs independently with
`cargo run`. The examples use only the local machine.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client"] }
tokio = { version = "1", features = ["io-util", "macros", "net", "rt", "sync", "time"] }
```

Signatures below use `open_net::Result<T>` for SDK errors. Once a stream is
connected, `AsyncRead` and `AsyncWrite` report `std::io::Result<T>`.
The examples use `BoxError` so both error types can propagate with `?`.

## Write a request and read the final reply

This peer waits for the end of the request before replying. A plain TCP
write shutdown sends FIN and leaves the read half available. The outer
deadline bounds the exchange, including the peer task. An interrupted
`write_all` may already have sent a prefix. Release the stream or abort it
before trying a complete replacement message on a fresh connection.

```rust
use open_net::{BoxError, OpenNet};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("echo").await?;
    let peer = async {
        let (mut socket, _) = listener.accept().await?;
        let byte = socket.read_u8().await?;
        if socket.read(&mut [0; 1]).await? != 0 {
            return Err("expected end of request".into());
        }
        socket.write_u8(byte).await?;
        Ok::<(), BoxError>(())
    };
    let exchange = async {
        let mut stream = client.connect(address.to_string()).await?;
        if stream.peer_addr() != address || stream.local_addr().port() == 0 {
            return Err("unexpected socket address".into());
        }
        stream.write_u8(42).await?;
        stream.shutdown().await?;
        if stream.read_u8().await? != 42 {
            return Err("unexpected reply".into());
        }
        Ok::<(), BoxError>(())
    };
    timeout(Duration::from_secs(5), async {
        tokio::try_join!(peer, exchange)
    }).await??;
    net.destroy_tcp_client("echo").await?;
    net.shutdown().await?;
    Ok(())
}
```

## Register and inspect a socket policy

The registry owns a handle until the client is destroyed or its engine shuts
down. Dropping an application handle does not unregister the name. A lookup
returns a clone with the same immutable configuration.

```rust
use open_net::{tcp::{TcpClientConfig, TcpKeepaliveConfig}, BoxError, OpenNet};
use std::time::Duration;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let probes = TcpKeepaliveConfig {
        idle: Duration::from_secs(60),
        interval: Duration::from_secs(10),
    };
    probes.validate()?;
    let budget = Duration::from_secs(3);
    let policy = TcpClientConfig::default()
        .with_connect_timeout(budget)
        .with_nodelay(true)
        .with_keepalive(probes);
    let net = OpenNet::new()?;
    let client = net.create_tcp_client_with_config("telemetry", policy).await?;
    drop(client);
    let shared = net.get_tcp_client("telemetry")?;
    let config = shared.config();
    if config.connect_timeout() != budget || !config.nodelay() || config.keepalive().is_none() {
        return Err("unexpected client settings".into());
    }
    net.destroy_tcp_client("telemetry").await?;
    net.shutdown().await?;
    Ok(())
}
```

## Inspect a route without DNS

A host can be a borrowed `TcpHost::Name(&str)` or a `TcpHost::Ip(IpAddr)`.
For a scoped IPv6 literal, `%11` means interface index 11. The index is
decimal and must fit `u32`. Write it directly inside the brackets. There is
no URI decoding, so `%25` denotes index 25. Interface names such as `%eth0`
are invalid here. A typed `SocketAddr` carries its own scope.

Keep the original endpoint for dialing. Rebuilding a socket from just the
returned IP and port loses the scope. When wrapping the stream yourself,
prefer the application's explicit certificate name. Use the routing host as
a fallback only when the protocol calls for that identity.

```rust
use open_net::{tcp::{TcpEndpoint, TcpHost}, BoxError};

fn main() -> Result<(), BoxError> {
    let endpoint = TcpEndpoint::plain("[fe80::1%11]:443");
    let (host, port) = endpoint.host_port()?;
    let owned_host = match host {
        TcpHost::Name(name) => name.to_owned(),
        TcpHost::Ip(ip) => ip.to_string(),
    };
    if owned_host != "fe80::1" || port != 443 {
        return Err("unexpected route".into());
    }
    let _candidate = (endpoint, owned_host, port);
    Ok(())
}
```

## Bound a dial and interrupt a split stream

A typed address selects the exact socket. The listener below accepts a
connection and stays silent. The connection owner keeps a `TcpAbortGuard`
across the split. Dropping it also interrupts a read held by another task.
The task still belongs to the caller, who must join it separately.

```rust
use open_net::{
    retry::{Backoff, RetrySchedule},
    tcp::{TcpDialOptions, TcpEndpoint},
    BoxError, OpenNet,
};
use std::{io, time::Duration};
use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = TcpEndpoint::from(listener.local_addr()?);
    let retry = RetrySchedule::builder()
        .max_attempts(2)
        .backoff(Backoff::constant(Duration::from_millis(100)))
        .build()?;
    let options = TcpDialOptions::default()
        .with_retry(retry)
        .with_total_timeout(Duration::from_secs(5));
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("reader").await?;
    let stream = client.connect_with(endpoint, options).await?;
    let _peer = timeout(Duration::from_secs(5), listener.accept()).await??;
    let stop = stream.abort_handle();
    let guard = stop.clone().abort_on_drop();
    let (mut reader, _writer) = tokio::io::split(stream);
    let (started, wait) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        started.send(()).map_err(|_| io::ErrorKind::Interrupted)?;
        reader.read_u8().await
    });
    wait.await?;
    drop(guard);
    match timeout(Duration::from_secs(5), task).await?? {
        Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {}
        Err(e) => return Err(e.into()),
        Ok(_) => return Err("unexpected data from a silent peer".into()),
    }
    stop.abort(); // A second request is harmless.
    net.shutdown().await?;
    Ok(())
}
```

## Diagnose a failed dial

Use `NetError::kind()` to classify the failure and `context().stage` to
locate it. See [reporting dial errors](../tcp.md#handling-dial-errors-and-logs)
and [retry observations](../retry.md).

| Observation | What to check |
| --- | --- |
| `InvalidInput` at `RequestBuild` | Check the route syntax and port before retrying. |
| `InvalidConfig` | Inspect `config_error()` for the invalid setting. |
| `Io` at `Dns` or `Tcp` | Inspect `io_kind()` for resolver or socket details such as `ConnectionRefused`. |
| `TimedOut` | A phase exhausted the attempt budget. Inspect the stage and any retry report. |
| `DeadlineExceeded` | The total deadline expired or the next retry could not start before it. |
| `Tls` | Check the expected server identity, trusted roots and the peer's certificate chain. |
| `Closed` | The client is closing or closed. Acquire a live client before dialing. |

## `OpenNet::create_tcp_client()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn create_tcp_client(&self, name: &str) -> Result<TcpClient>
```

### Steps

Create one engine, register the client and keep the returned handle for repeated dials.

### Parameters

`name` identifies the client within this engine. Leading and trailing whitespace is trimmed.

### Callback parameters

None.

### Return values

`Ok(TcpClient)` registers the default policy. No socket is opened until a dial or session starts.

### Errors and behavior

An empty name returns `InvalidInput`. A registered or retiring name returns `ClientAlreadyExists`. An engine shutting down returns `Closed`. Use [get_tcp_client](#opennetget_tcp_client) to share an existing client.

### Example

[Write a request and read the final reply](#write-a-request-and-read-the-final-reply).

## `OpenNet::create_tcp_client_with_config()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn create_tcp_client_with_config(
    &self,
    name: &str,
    config: TcpClientConfig,
) -> Result<TcpClient>
```

### Steps

Build a `TcpClientConfig`, then register it under a unique name. Clone the configuration before this call to reuse it under another name.

### Parameters

`name` is a nonempty, trimmed registry key. `config` supplies socket options, the attempt timeout and any explicit [TLS policy](tls.md).

### Callback parameters

None.

### Return values

`Ok(TcpClient)` gives a cloneable handle. Subsequent dials on this client share its policy.

### Errors and behavior

Registration validates the timeout, keepalive settings and explicit TLS policy. Inspect `config_error()` on configuration failures. A duplicate name returns `ClientAlreadyExists` and leaves the existing client unchanged.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `OpenNet::get_tcp_client()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn get_tcp_client(&self, name: &str) -> Result<TcpClient>
```

### Steps

Look up a client synchronously after its owner registers it. Use the returned handle directly for a dial or a new session.

### Parameters

`name` is the registered name after trimming whitespace.

### Callback parameters

None.

### Return values

`Ok(TcpClient)` shares the original client and its shutdown boundary.

### Errors and behavior

A blank name gives `InvalidInput`. An absent name gives `ClientNotFound`. A retiring entry gives `ConnectionClosing`. During engine shutdown, lookup returns `Closed`.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `OpenNet::destroy_tcp_client()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn destroy_tcp_client(&self, name: &str) -> Result<()>
```

### Steps

Stop issuing work for the name and await destruction from the host task. Join any reader or writer tasks your application started.

### Parameters

`name` selects one registered TCP client. Other clients on the same engine remain available.

### Callback parameters

None.

### Return values

`Ok(())` confirms that SDK work for the client has ended and its name can be registered again. Old handles remain closed.

### Errors and behavior

Destruction interrupts dials, sessions and raw I/O. Cancelling an admitted wait leaves cleanup running and the name reserved. A second destroy during cleanup returns `ConnectionClosing`. A missing name returns `ClientNotFound`. From an SDK worker or callback, an admitted destruction starts but the wait returns `InvalidInput` at `Close` to avoid waiting on itself.

### Example

[Write a request and read the final reply](#write-a-request-and-read-the-final-reply).

## `TcpClient::config()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn config(&self) -> &TcpClientConfig
```

### Steps

Read the registered settings from any handle. To derive a policy for another client, clone the settings and apply the builders to that clone.

### Parameters

Only the borrowed client handle.

### Callback parameters

None.

### Return values

A reference to the immutable `TcpClientConfig` shared by this client.

### Errors and behavior

Infallible. The settings remain readable after destruction and do not indicate whether the client can still dial.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::with_connect_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_connect_timeout(mut self, timeout: Duration) -> Self
```

### Steps

Set the per-attempt budget before registration. Add a [total dial deadline](#tcpdialoptionswith_total_timeout) to bound multiple attempts.

### Parameters

`timeout` is a positive `Duration` that fits a monotonic deadline. The default is ten seconds.

### Callback parameters

None.

### Return values

The updated configuration, ready for another builder call or registration.

### Errors and behavior

The builder stores the value. Registration rejects zero or an unrepresentable deadline with `InvalidConfig`. DNS, socket establishment and any built-in TLS handshake share one attempt budget. It ends before application login and stream I/O.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::connect_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn connect_timeout(&self) -> Duration
```

### Steps

Read the attempt limit before choosing an overall timeout or backoff schedule.

### Parameters

Only the borrowed configuration.

### Callback parameters

None.

### Return values

The configured `Duration`. A default configuration returns ten seconds.

### Errors and behavior

Infallible. Each attempt gets a fresh budget, capped by the remaining total dial time.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::with_nodelay()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_nodelay(mut self, enabled: bool) -> Self
```

### Steps

Choose whether outgoing sockets request `TCP_NODELAY` before registering the client.

### Parameters

`enabled` is `true` by default. Set it to `false` to allow the operating system to coalesce small writes using the Nagle algorithm.

### Callback parameters

None.

### Return values

The updated configuration.

### Errors and behavior

This builder performs no I/O. A socket-option failure during connection setup is reported by the dial. Enabling the option does not guarantee one packet per application write.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::nodelay()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn nodelay(&self) -> bool
```

### Steps

Inspect the selected socket policy on a configuration or through `client.config()`.

### Parameters

Only the borrowed configuration.

### Callback parameters

None.

### Return values

`true` when the client will request `TCP_NODELAY`. The default is `true`.

### Errors and behavior

Infallible. The getter reads the configured request without querying a live socket.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::with_keepalive()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_keepalive(mut self, config: TcpKeepaliveConfig) -> Self
```

### Steps

Choose `idle` and `interval`, optionally [validate](#tcpkeepaliveconfigvalidate) them, then attach the settings before client registration.

### Parameters

`config` sets the idle time before the first probe and the interval between subsequent probes. `TcpKeepaliveConfig::default()` uses five and two seconds respectively.

### Callback parameters

None.

### Return values

The updated configuration with keepalive requested. A second call replaces the previous settings.

### Errors and behavior

Registration validates the durations. Applying the options can still fail at dial time. Kernel probes send no application frame. Use [application heartbeats](heartbeat.md) to check the remote protocol handler.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpClientConfig::keepalive()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn keepalive(&self) -> Option<&TcpKeepaliveConfig>
```

### Steps

Inspect the policy to decide whether the client requests socket probes.

### Parameters

Only the borrowed configuration.

### Callback parameters

None.

### Return values

`None` by default. After `with_keepalive`, returns `Some(&TcpKeepaliveConfig)` with the selected `idle` and `interval` fields.

### Errors and behavior

Infallible. The result describes the request made by the client. Actual timing and option support depend on the operating system.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpKeepaliveConfig::validate()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn validate(&self) -> Result<()>
```

### Steps

Call this before registering a configuration assembled from user settings. Client registration repeats the validation.

### Parameters

Both public fields are `Duration` values. `idle` and `interval` must be positive.

### Callback parameters

None.

### Return values

`Ok(())` if the values satisfy the duration checks on the current target.

### Errors and behavior

`InvalidConfig` identifies `tcp.keepalive.idle` or `tcp.keepalive.interval`. Windows checks whole milliseconds in `1..u32::MAX`. Other targets check whole seconds in `1..=i32::MAX` for each supported native setting. Validation cannot guarantee that applying a socket option will succeed.

### Example

[Register and inspect a socket policy](#register-and-inspect-a-socket-policy).

## `TcpEndpoint::plain()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn plain(address: impl Into<String>) -> Self
```

### Steps

Create a plain route for [connect_with](#tcpclientconnect_with) or a [managed session](session.md). Call [host_port](#tcpendpointhost_port) to check it immediately.

### Parameters

`address` is a host and port such as `service.example.com:8080`, `127.0.0.1:8080`, `[::1]:8080` or `[fe80::1%11]:8080`. For a typed route use `TcpEndpoint::from(socket_addr)`.

### Callback parameters

None.

### Return values

An owned, cloneable endpoint. A typed `SocketAddr` retains its exact route, including the IPv6 scope ID.

### Errors and behavior

Construction is infallible. Validation runs on inspection or dial. Omit URL schemes, paths, credentials and query strings. Plain endpoints never initiate a TLS handshake.

### Example

[Inspect a route without DNS](#inspect-a-route-without-dns).

## `TcpEndpoint::host_port()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn host_port(&self) -> Result<(TcpHost<'_>, u16)>
```

### Steps

Inspect the route before moving the endpoint into a dial. Copy a borrowed name first if you need it later.

### Parameters

Only the borrowed endpoint. Its TLS identity, if set, is independent of this operation.

### Callback parameters

None.

### Return values

A `(TcpHost, u16)` pair. `Name` borrows the input host. `Ip` holds an IPv4 or IPv6 value without brackets or a scope ID. The port is in `1..=65535`.

### Errors and behavior

No DNS lookup or network I/O occurs. An invalid route, unbracketed IPv6 address, invalid numeric scope or zero port gives `InvalidInput` at `RequestBuild` for `tcp.endpoint`. A successful parse does not establish DNS validity, reachability or a valid certificate identity.

### Example

[Inspect a route without DNS](#inspect-a-route-without-dns).

## `TcpDialOptions::with_retry()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_retry(mut self, retry: RetrySchedule) -> Self
```

### Steps

Build a [retry schedule](../retry.md), attach it to the dial options and pass those options to `connect_with`.

### Parameters

`retry` supplies the maximum attempts including the first, plus backoff and any jitter. The default permits one attempt.

### Callback parameters

None.

### Return values

The updated options for one logical dial. The client configuration remains unchanged.

### Errors and behavior

Only `Io`, `TimedOut` and `Dns` failures are eligible. A retry budget cannot replay bytes on an established stream. Inspect `retry_report()` on a failed attempt sequence. Validation errors before the first attempt may have no report.

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

## `TcpDialOptions::with_total_timeout()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn with_total_timeout(mut self, timeout: Duration) -> Self
```

### Steps

Set the overall dial budget in addition to the client’s [per-attempt timeout](#tcpclientconfigwith_connect_timeout).

### Parameters

`timeout` is a positive `Duration`. By default there is no independent total deadline.

### Callback parameters

None.

### Return values

The updated options. The SDK measures elapsed time from the first poll of the dial future.

### Errors and behavior

Scheduling, attempts and backoff share this budget. A zero or unrepresentable deadline yields `InvalidConfig` on dial. `DeadlineExceeded` can arrive before the deadline if the next backoff would consume all remaining time. Wrap any separate application handshake in your own timeout.

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

## `TcpClient::connect()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn connect(&self, address: impl Into<String>) -> Result<TcpConnection>
```

### Steps

Pass a text route, await the connection and use the stream with the asynchronous I/O traits.

### Parameters

`address` follows the [plain endpoint syntax](#tcpendpointplain). The client supplies the socket settings and attempt timeout.

### Callback parameters

None.

### Return values

A new plaintext `TcpConnection`. Every call opens an independent stream.

### Errors and behavior

Equivalent to `connect_with` with a plain endpoint and default options. Dropping the future cancels the dial. A system resolver call already underway may finish in the background and its result is discarded. See [dial errors](#diagnose-a-failed-dial).

### Example

[Write a request and read the final reply](#write-a-request-and-read-the-final-reply).

## `TcpClient::connect_with()`

### Required features

`tcp-client`.

### Function signature

```text
pub async fn connect_with(
    &self,
    endpoint: TcpEndpoint,
    options: TcpDialOptions,
) -> Result<TcpConnection>
```

### Steps

Select an endpoint, set retry and deadline options, then await the dial. A typed route can come from `TcpEndpoint::from(address)` or [tls_addr](tls.md#tcpendpointtls_addr).

### Parameters

`endpoint` owns the route and optional verification identity. `options` applies to this dial. Pass `TcpDialOptions::default()` for one attempt.

### Callback parameters

None.

### Return values

A connected stream after socket setup and any requested TLS handshake. Concurrent calls do not replace one another.

### Errors and behavior

Dropping the future cancels attempts and backoff for this call. Scoped literals and typed sockets dial directly. Textual names and unscoped literals follow the lookup path. Once connected, application I/O has its own lifetime. See [dial errors](#diagnose-a-failed-dial).

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

## `TcpConnection::local_addr()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn local_addr(&self) -> SocketAddr
```

### Steps

Capture the local address before moving the stream into a wrapper or splitting it.

### Parameters

Only the borrowed connection.

### Callback parameters

None.

### Return values

A copy of the local `SocketAddr` selected at connect time, including the local port.

### Errors and behavior

Infallible. The address is stored when the connection is established. It can remain available after an abort and cannot confirm liveness.

### Example

[Write a request and read the final reply](#write-a-request-and-read-the-final-reply).

## `TcpConnection::peer_addr()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn peer_addr(&self) -> SocketAddr
```

### Steps

Read the address after a successful dial to identify which route connected.

### Parameters

Only the borrowed connection.

### Callback parameters

None.

### Return values

A copy of the remote `SocketAddr` with the actual peer IP and port.

### Errors and behavior

Infallible. A resolved peer IP does not identify the original DNS name or establish the certificate identity. Treat endpoint addresses as sensitive diagnostic data.

### Example

[Write a request and read the final reply](#write-a-request-and-read-the-final-reply).

## `TcpConnection::abort_handle()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn abort_handle(&self) -> TcpAbortHandle
```

### Steps

Capture the handle before splitting or wrapping the stream. Keep a clone wherever immediate cancellation may be requested.

### Parameters

Only the borrowed connection.

### Callback parameters

None.

### Return values

A cloneable `TcpAbortHandle` holding a weak reference to this physical stream.

### Errors and behavior

Infallible. Holding the handle cannot extend the socket lifetime. Dropping the handle alone has no effect. Use [abort_on_drop](#tcpaborthandleabort_on_drop) for cancellation tied to an owner.

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

## `TcpAbortHandle::abort()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn abort(&self)
```

### Steps

Call from a cancellation path, then join the application tasks that were using this stream.

### Parameters

Only the borrowed handle. Clones target the same physical connection.

### Callback parameters

None.

### Return values

Returns `()` immediately after requesting interruption. There is no task-completion result.

### Errors and behavior

Releases the socket and wakes blocked readers and writers. I/O polling the aborted connection reports `std::io::ErrorKind::ConnectionAborted`. Repeated calls and calls after the stream is gone are harmless. A partial write can already have reached the peer.

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

## `TcpAbortHandle::abort_on_drop()`

### Required features

`tcp-client`.

### Function signature

```text
pub fn abort_on_drop(self) -> TcpAbortGuard
```

### Steps

Bind the guard to a named variable or store it with the stream owner. Move both when selecting a connection. Keep the guard alive through final reads and graceful shutdown.

### Parameters

Consumes the handle. Clone the handle first if explicit cancellation must also remain available.

### Callback parameters

None.

### Return values

A non-cloneable `TcpAbortGuard` with a weak reference to the connection. Its destructor calls `abort()`.

### Errors and behavior

Discarding the guard immediately, including with `let _ = ...`, interrupts the stream immediately. Dropping the guard releases the socket without joining tasks or waiting for a graceful close. Any other guard created from a clone can also interrupt the same stream.

### Example

[Bound a dial and interrupt a split stream](#bound-a-dial-and-interrupt-a-split-stream).

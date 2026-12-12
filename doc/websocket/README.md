# WebSocket client

[Library overview](../../README.md) · [TLS providers](../tls.md) · [Engine and subscription lifetime](../lifecycle.md)

See [message and request retries](retry.md) for shared schedules, per-operation
policies, wire request identity and factory-backed replay.

The `ws-client` feature prepares a TLS connector when the engine starts.
Choose a cryptographic provider even if the first connection uses `ws://`.
Pass the provider in the WebSocket `NetworkConfig` or install a process-wide
provider before creating the engine.

Create a consumer with `cargo new websocket-example` and run the dependency
commands below in that crate. Each Rust block is a complete independent `src/main.rs` program.
Use `cargo check` to compile a program and `cargo run` to execute it.
Examples that establish a session need a reachable WebSocket server.

## First client with an explicit provider

The application supplies an `Arc<open_net::tls::CryptoProvider>`. The
following commands install the dependencies used by the examples.

```sh
cargo add open-net --no-default-features --features ws-client
cargo add rustls-openssl --no-default-features --features tls12
cargo add tokio --features macros,rt-multi-thread,time
```

Check the provider's [build requirements](../tls.md#build-requirements).
Replace `wss://example.com/stream` with your server's actual endpoint. A named
client owns connection workers; a session represents a logical connection that
may reconnect according to its policy. `clone()` shares handles and lifecycle
state rather than making independent connections.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::{NetError, OpenNet};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let provider: Arc<CryptoProvider> =
        Arc::new(rustls_openssl::default_provider());
    let network = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(provider),
    );

    let net = OpenNet::new_with_network_config(network)?;
    let client = net.create_ws_client("market-feed").await?;
    let work = async {
        let session = client.connect("wss://example.com/stream").await?;
        session.close().await
    }.await;
    let cleanup = net.shutdown().await;
    work.and(cleanup)
}
```

`OpenNet::new()` and `OpenNet::new_with_config()` compile the engine's default
WebSocket connector immediately when `ws-client` is enabled. Without an
explicit provider or a provider already installed by the host, they return
`InvalidConfig` with configuration field `tls.provider`. This failure is
reported before a worker or network connection is started.

## Per-client provider and network policy

An engine can keep one provider as its default while a particular client uses a
complete replacement policy. The replacement includes TLS, proxy, and network
status settings.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::{NetError, OpenNet};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let provider: Arc<CryptoProvider> =
        Arc::new(rustls_openssl::default_provider());
    let defaults = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(Arc::clone(&provider)),
    );
    let net = OpenNet::new_with_network_config(defaults)?;

    let isolated = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(provider),
    );
    let client = net
        .create_ws_client_with_network_config(
            "isolated-feed",
            open_net::ws::WebSocketClientConfig::default(),
            isolated,
        )
        .await?;

    client.shutdown().await?;
    net.destroy_ws_client("isolated-feed").await?;
    net.shutdown().await?;
    Ok(())
}
```

`create_ws_client_with_config()` inherits the engine policy. The explicit
`create_ws_client_with_network_config()` form compiles its supplied policy once
and keeps it isolated from other clients.

## Custom roots and client identity

Applications can provide a CA bundle and a client certificate identity. PEM
parsing is bounded; private-key loading and certificate/key matching use the
provider selected for the client.

```rust,no_run
use open_net::network::{
    ClientIdentity, NetworkConfig, RootCertificateMode, TlsConfig,
};
use open_net::tls::CryptoProvider;
use open_net::{NetError, OpenNet};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let provider: Arc<CryptoProvider> =
        Arc::new(rustls_openssl::default_provider());
    let identity = ClientIdentity::from_pem(
        std::fs::read("client.pem")?,
        std::fs::read("client-key.pem")?,
    )?;
    let tls = TlsConfig::default()
        .with_crypto_provider(provider)
        .with_root_certificates(
            std::fs::read("ca.pem")?,
            RootCertificateMode::Replace,
        )?
        .with_client_identity(identity);
    let net = OpenNet::new_with_network_config(NetworkConfig::default().with_tls(tls))?;
    let client = net.create_ws_client("mtls-feed").await?;
    client.shutdown().await?;
    net.destroy_ws_client("mtls-feed").await?;
    net.shutdown().await?;
    Ok(())
}
```

`TlsConfig::crypto_provider()` reports only the explicitly configured provider;
it does not install or resolve a process-wide default. The explicit provider
takes precedence over a provider installed by the host application.

## Client and session operations

### Reusing named clients

Register a client on `OpenNet` before opening a session. Registration starts
the client's workers. The client stays disconnected until you open a session.
The engine retains the registration when application handles are dropped.

| Registration method | Client settings | Network policy |
| --- | --- | --- |
| `create_ws_client(name)` | Defaults | Engine policy |
| `create_ws_client_with_config(name, config)` | Supplied `WebSocketClientConfig` | Engine policy |
| `create_ws_client_with_network_config(name, config, network)` | Supplied `WebSocketClientConfig` | Complete per-client `NetworkConfig` |

Use `get_or_create_ws_client_with_config` when several application paths share
one logical client name. The configuration is applied only when the name is
created; later calls return a clone of the existing client. Use
`destroy_ws_client_if_exists` from repeated cleanup paths.

| Operation | Existing ready name | Missing name | Creation or destruction in progress |
| --- | --- | --- | --- |
| `create_ws_client` / `create_ws_client_with_config` / `create_ws_client_with_network_config` | Duplicate creation fails with `ClientAlreadyExists`. | Create disconnected workers and reserve the name. | Creation cannot replace a reserved name. |
| `get_ws_client` | Return a shared handle, without changing configuration. | `ClientNotFound`. | `ConnectionClosing`. |
| `get_or_create_ws_client_with_config` | Reuse the handle and its original configuration. | Create with the supplied configuration and engine network policy. | Wait for the transition and retry lookup/creation. |
| `destroy_ws_client` | Close workers and release the name after retirement. | `ClientNotFound`. | `ConnectionClosing`. |
| `destroy_ws_client_if_exists` | Close workers and release the name after retirement. | `Ok(())`. | Wait for the transition and complete cleanup. |

Calling `WebSocketClient::shutdown` closes that client but does not remove its
registry name. Destroy the registration before reusing the name. A lookup or
get-or-create call is not a way to reopen a closed handle. Once the name is
reused, old clones still refer to the old closed instance.

### Opening, using and closing a session

A client and all its clones share one active session slot. A second session
returns `SessionAlreadyExists`. After client shutdown, starting a session
returns `Closed`. Keep the `Session` owner alive while sending and receiving.
Dropping it requests cancellation even if senders or subscriptions survive.

| Call | What to expect |
| --- | --- |
| `client.connect(options).await` | Waits for an established connection. Accepts a URL or `ConnectOptions`. |
| `client.start_session(options, journal).await` | Returns after admission. Use `watch_state()` to observe progress and `wait_connected().await` for readiness or connection failure. Pass `None` to skip the journal. |
| `session.sender().send(message).await` | Waits for capacity and the local write. Default sends reject a disconnected session. Check a peer reply separately. |
| `sender.enqueue(message).await` | Returns a receipt on admission. Await `receipt.written()` for the local write result. A rejected submission retains the message in `EnqueueError`. |
| `session.take_messages()` | Takes the default bounded inbox once. Returns `None` if already taken or disabled. Dropping the receiver removes that subscription. |
| `inbox.recv().await` | Returns `Ok(Some(item))` for a message, `Ok(None)` when the stream ends or a `ReceiveError` on failure. Use `item.message()` for the application payload. |
| `session.close().await` | On an established connection, waits for the peer's Close reply. A silent peer can cause `TimedOut` at `Close`. The client can start another session after cleanup. |
| `session.cancel()` and `session.closed().await` | Request cancellation, then wait for cleanup and the terminal result. Cancellation can return an error from `closed()`. |

### Send and verify a text echo

Pass the URL of a WebSocket peer that echoes the first text message and
answers the Close frame, for example `cargo run -- ws://127.0.0.1:8081`.
The ten-second deadline covers registration, connection, the echo exchange
and session close. The host awaits [engine shutdown](../lifecycle.md)
separately, even if the exchange fails or times out.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::{BoxError, OpenNet};
use std::{sync::Arc, time::Duration};

async fn exchange(net: &OpenNet, url: &str) -> Result<(), BoxError> {
    let client = net.create_ws_client("echo").await?;
    let mut session = client.connect(url).await?;
    let mut inbox = session.take_messages().ok_or("missing initial inbox")?;
    let text = "hello";
    session.sender().send(text).await?;
    let reply = inbox.recv().await?.ok_or("peer closed before the echo")?;
    if reply.message().and_then(|message| message.as_text()) != Some(text) {
        return Err("unexpected echo".into());
    }
    session.close().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let url = std::env::args_os()
        .nth(1)
        .ok_or("provide a WebSocket echo URL")?
        .into_string()
        .map_err(|_| "expected a UTF-8 URL")?;
    let tls = TlsConfig::default()
        .with_crypto_provider(Arc::new(rustls_openssl::default_provider()));
    let net = OpenNet::new_with_network_config(NetworkConfig::default().with_tls(tls))?;
    let result = tokio::time::timeout(Duration::from_secs(10), exchange(&net, &url)).await;
    let shutdown = net.shutdown().await;
    result??;
    shutdown?;
    Ok(())
}
```

## `OpenNet::get_or_create_ws_client_with_config()`

### Required features

`ws-client`, including a provider for the engine's TLS configuration.

### Function signature

```text
pub async fn get_or_create_ws_client_with_config(&self, thread_name: &str, config: WebSocketClientConfig) -> Result<WebSocketClient, NetError>
```

### Steps

Choose one stable name per application role. Configure the engine, await this
method and use the returned client to connect when needed. Clone the handle when
sharing it. Coordinate destruction when that role is no longer needed.

### Parameters

| Parameter | Type | Required | Description |
| --- | --- | --- | --- |
| `thread_name` | `&str` | Yes | Trimmed registry name; blank names and NUL characters are rejected. |
| `config` | `WebSocketClientConfig` | Yes | Used only if this call creates the client. Existing configuration is not replaced or merged. |

### Callback parameters

None. The method creates or retrieves a client; it does not connect or register
message callbacks.

### Return values

`Ok(WebSocketClient)` is a shared handle to the registered client. `Err(NetError)`
reports invalid input, creation/configuration failure or an engine lifecycle
failure such as `Closed`.

### Errors and behavior

Concurrent callers for one name wait for registry transitions instead of
receiving a duplicate-name error from this convenience method. When callers
provide different settings, whichever creation succeeds supplies the immutable
configuration; do not depend on a particular caller winning. Define the shared
configuration in one place.

New clients inherit the engine's complete network policy. This method has no
per-client `NetworkConfig` argument; use `create_ws_client_with_network_config`
when deliberately creating an override. Cancelling a wait does not undo creation
already submitted to the SDK. Retrieve or destroy the registration by name later.

### Example

This program demonstrates reuse without connecting to a server.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::{ws::WebSocketClientConfig, NetError, OpenNet};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let network = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
    );
    let net = OpenNet::new_with_network_config(network)?;
    let client = net
        .get_or_create_ws_client_with_config(
            "market-feed",
            WebSocketClientConfig::default(),
        )
        .await?;
    let reused = net
        .get_or_create_ws_client_with_config(
            "market-feed",
            WebSocketClientConfig::default(),
        )
        .await?;
    if client.id() != reused.id() {
        return Err(std::io::Error::other("expected the same named client").into());
    }

    net.destroy_ws_client_if_exists("market-feed").await?;
    net.destroy_ws_client_if_exists("market-feed").await?;
    net.shutdown().await
}
```

## `OpenNet::destroy_ws_client_if_exists()`

### Required features

`ws-client`.

### Function signature

```text
pub async fn destroy_ws_client_if_exists(&self, thread_name: &str) -> Result<(), NetError>
```

### Steps

Stop application producers, then await destruction from an external owner. Use
this method when cleanup may run repeatedly or race another creator/destroyer.

### Parameters

`thread_name: &str` is the required name to remove. Leading/trailing whitespace
is trimmed; blank names and NUL characters return `InvalidInput`.

### Callback parameters

None. Do not block an SDK callback on cleanup that must wait for that callback.

### Return values

`Ok(())` means the requested registry cleanup completed or the name was absent.
`Err(NetError)` reports validation, lifecycle or cleanup failure. In particular,
a closed engine can return `Closed`; idempotent missing-name handling does not
mean all errors are suppressed.

### Errors and behavior

The SDK waits for any creation or destruction in progress and retires the workers.
The caller can await this future without running its own async runtime.
Cancelling the wait leaves accepted cleanup in progress. The name stays reserved
until the workers exit. An error does not certify successful retirement.

This operation addresses a name, not a particular saved handle. Coordinate new
creators with cleanup: a future caller can create that name again, and another
name-based destroy could then close that replacement.

### Example

This program demonstrates repeated cleanup and an absent name without network I/O.

```rust
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::OpenNet;
use std::sync::Arc;

#[tokio::main]
async fn main() -> open_net::Result<()> {
    let network = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
    );
    let net = OpenNet::new_with_network_config(network)?;
    let _client = net.create_ws_client("temporary").await?;
    net.destroy_ws_client_if_exists("temporary").await?;
    net.destroy_ws_client_if_exists("temporary").await?;
    net.destroy_ws_client_if_exists("never-created").await?;
    net.shutdown().await
}
```

## Retry a rejected WebSocket upgrade

For an endpoint that can temporarily reject a valid credential, pass the
relevant HTTP statuses to `start_session_with_upgrade_retry_statuses`.
The session copies the list and applies it on both its initial handshake
and later reconnects. By default, the SDK retries HTTP rejections with
status 408, 429, or 5xx when the reconnect policy permits. An empty list
uses those defaults. Proxy CONNECT, TLS and provider errors retain their
own classifications.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::{NetError, OpenNet, StatusCode};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let network = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
    );
    let net = OpenNet::new_with_network_config(network)?;
    let client = net.create_ws_client("chat").await?;
    let work = async {
        let session = client.start_session_with_upgrade_retry_statuses(
            "wss://example.com/chat",
            None,
            &[StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN],
        ).await?;
        session.wait_connected().await?;
        session.close().await
    }.await;
    work.and(net.shutdown().await)
}
```

The method returns once the SDK accepts the session. Use `wait_connected()`
to wait for an established connection. To observe each attempt from startup,
pass `Some(JournalOptions::default())`, take the journal and drain it while
the session runs. `AttemptFailed` carries the retry decision and `Established`
identifies a successful handshake. Backoff, retry limits, deadlines and
cancellation still apply. A terminal 403 rejection is available through
`session.closed().await` as a `NetError`. Its `http_status()` retains 403
even when `kind()` is `RetryExhausted`. Attempts reuse the session URL. If
the server requires a new token in its query string, start a new session
with that URL.

## Recovering an active connection

When an application detects a fault, keep the `ConnectionId` on which it
occurred and call `session.reconnect_if_current(id).await?`. A `true` result
means the worker accepted recovery for that connection. A duplicate request or
a late notification for a replaced connection returns `false`. An active
connection with `ReconnectPolicy::Disabled` yields `InvalidPolicy`.

The session keeps its senders, inbox and subscriptions across recovery. To
catch up after reconnecting, consume connection events from the start of the
session and act on `Established` with a new ID. Use a continuously drained
journal when the application needs a complete sequence. Pending messages
follow their original deadlines, disconnected policies and write retry options.

For application-level probes, call
`session.start_application_heartbeat_with_reconnect(config)?` and keep the
returned handle. Configure a response matcher, a response timeout and the
consecutive-miss threshold. Each successful local write starts a response
wait for the connection that carried it. A matching reply clears its streak.
When the threshold is reached, the worker accepts at most one recovery for
that ID. The handle resumes on the next connection with a fresh streak and
retains its cumulative counters. Write and matcher errors follow the
configured `failure_action`. Use `start_application_heartbeat` for a loop
whose `Stop` action ends probing while the session stays active.

## Periodic business probes and response freshness

Use `Session::start_freshness_heartbeat` when the next probe is due even if the
previous one has no reply. The handle schedules an immediate probe on each new
physical connection. While a local write is pending it continues checking
freshness and receiving replies. Missed timer intervals during suspension are
skipped. The send timeout covers local admission and writing.

The following example uses a text `ping`/`pong` business protocol and recovers
after the active connection's latest reply becomes more than 120 seconds old. Set the session's
initial inbox to `DiscardUnmatched` if only the matcher consumes messages. An
application using the default inbox can take and drain it before starting the
monitor.

```rust,no_run
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::ws::{ConnectOptions, FreshnessHeartbeatConfig, InitialMessages, Message};
use open_net::{NetError, OpenNet};
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let network = NetworkConfig::default().with_tls(
        TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
    );
    let net = OpenNet::new_with_network_config(network)?;
    let client = net.create_ws_client("chat").await?;
    let work = async {
        let mut options = ConnectOptions::new("wss://example.com/chat");
        options.initial_messages = InitialMessages::DiscardUnmatched;
        let session = client.start_session(options, None).await?;
        let config = FreshnessHeartbeatConfig::new(Duration::from_millis(9900), "ping", |incoming| {
            incoming.message().and_then(Message::as_text) == Some("pong")
        }).with_send_timeout(Duration::from_secs(5));
        let mut heartbeat = session.start_freshness_heartbeat(config)?;
        while let Some(tick) = heartbeat.next_tick().await? {
            if let (Some(id), Some(age)) = (tick.connection_id(), tick.last_match_age()) {
                if tick.last_match().is_some_and(|(source, _)| source == id)
                    && age > Duration::from_secs(120)
                {
                    session.reconnect_if_current(id).await?;
                }
            }
        }
        session.close().await
    }.await;
    work.and(net.shutdown().await)
}
```

The matcher sees text and binary business messages on the client's data callback
pool. Return promptly so the bounded subscription can keep up. A matcher already
running when the handle stops can finish, and its result is discarded. The
snapshot records the SDK receive time,
the source connection ID, and the total number of accepted replies. Before the
first match, `last_match()` and `last_match_age()` return `None`. Reconnecting
preserves the last accepted reply and its original ID. A late match from a
retired connection cannot refresh the new connection. Age includes time spent
suspended and reports zero when the wall clock moves behind the receive time.

On return to the foreground, use `heartbeat.snapshot()` for an immediate
decision. Pass its current connection ID to `heartbeat.probe_if_current(id)`
for one extra write, or to `session.reconnect_if_current(id)` for recovery.
Manual probes leave the periodic schedule intact. `stop()` and dropping the
handle end monitoring. The application can continue using the session.

`next_tick()` reports `ObservationLagged` at the `Dispatch` stage when the
application falls behind its checkpoint queue. Resume with a fresh checkpoint
on the next call. Loss on the matcher's receive subscription ends monitoring
with `ObservationLagged` at the `Receive` stage. In both cases the application
can distinguish missing local observations from a remote peer going silent.
If the matcher unwinds, `next_tick()` reports `CallbackPanicked` and ordinary
session traffic can continue.

## Control heartbeats and bounded recovery

A WebSocket control Ping asks the peer for a matching Pong. This detects a
connection that has stopped responding; it is distinct from application messages
and from `ReconnectPolicy`, which controls later connection attempts. The default
client has `heartbeat: Some(HeartbeatConfig::default())`; set `heartbeat = None`
to disable active SDK probes.

| Configuration field | Default | Meaning and bounds |
| --- | --- | --- |
| `HeartbeatConfig::interval` | 20 seconds | Interval for checking whether to send a normal Ping. Positive and representable as a monotonic deadline. No new normal probe is created while another is pending. |
| `HeartbeatConfig::pong_timeout` | 45 seconds | Time to wait for a matching Pong after the normal Ping is written. Positive and representable. |
| `HeartbeatRetryConfig::pong_recovery_attempts` | 0 | Additional fast probes after the normal Pong deadline expires; `0..=10`. Zero disables recovery. |
| `HeartbeatRetryConfig::pong_retry_interval` | 1500 milliseconds | Matching-Pong wait and spacing for recovery probes. Must be positive and representable when recovery is enabled. |
| `HeartbeatRetryConfig::ping_write_retries` | 0 | Additional safe normal-Ping write attempts, excluding the first write; `0..=1024`. Zero disables write retry. |
| `HeartbeatRetryConfig::ping_write_retry_interval` | 1500 milliseconds | Delay between safe normal-Ping write retries. Must be positive and representable when write retry is enabled. |

Recovery and write retries are disabled by default. When recovery is enabled, a
normal Pong timeout starts a bounded sequence of additional probes on the same
physical connection. A valid matching Pong ends recovery. Exhausting recovery
retires the connection with a heartbeat timeout; any reconnect follows the
session's separate reconnect policy. Old-connection or unrelated Pong payloads
do not acknowledge the current probe. Recovery yields to close/cancellation and
control work; it is not a blocking sleep in an application callback.

The SDK retries a Ping only when a full write buffer rejects that exact frame
before accepting it. It flushes the buffered frames before retrying. An I/O
error, write timeout or unknown delivery retires the connection. Recovery
probes follow their own budget and do not use the normal Ping write retries.

### Large messages, backpressure, and heartbeat deadlines

The default outgoing fragment payload is 32 KiB. A 10 MiB message therefore
uses 320 data frames while remaining **one application message**; 10 MB means
10,000,000 bytes and is a different boundary. The writer checks ready control
work and heartbeat work between fragments. Control Ping/Pong frames can occur
before the message's final frame, as permitted by
[RFC 6455 section 5.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.4).
Another text/binary message cannot be interleaved within that message.

These scheduling opportunities are not an end-to-end latency guarantee:

- A started frame write or flush cannot be pre-empted safely. Data writes may be
  coalesced in bounded batches, currently with flush thresholds of four frames
  or about 128 KiB; a single larger configured frame can exceed that byte threshold.
  The 250 microsecond batching check runs at safe frame boundaries; it is not an
  independent real-time timer. The first/final frame and control boundaries
  drain pending data. Fairness yields also use a bounded work budget, rather
  than yielding after every frame. These are implementation details, not
  configurable transport guarantees.
- Ping/Pong cannot overtake application bytes already submitted to TLS/TCP.
  `tcp.send_buffer_size = None` keeps the operating system's setting. A smaller
  requested send buffer can reduce queued data in some environments, but the
  effective size and throughput tradeoff are platform dependent.
- `pong_timeout` begins after the local Ping write succeeds, not after the peer
  receives it. It includes remaining transport queues, network and peer delays,
  and local receive scheduling. A live peer that replies correctly can still
  exceed a short deadline under load. Unrelated traffic does not extend it.
- `data_frame_payload_size = None`, or a very large fragment size, removes or
  widens the opportunities to insert controls. Outgoing fragmentation does not
  constrain frames sent by the server. A Pong behind one large incoming frame
  cannot be parsed until the preceding frame's bytes arrive; the server must
  provide useful frame boundaries too.

Read and write tasks make independent progress when asynchronous socket writes
are pending. A received matching Pong is acknowledged before publishing control
observations to application receivers. However, `ResponseProtocol::route` runs
synchronously on the receive task: expensive parsing, sleeping, or blocking I/O
there delays subsequent frames. Keep classification short; defer heavy work to
application tasks or use manual response resolution. Slow application consumers
also need adequate receive budgets; an overflow disconnect is a different cause
from a heartbeat timeout.

Application-level text/binary heartbeats use ordinary message admission and
scheduling. They can wait behind a large message even when that message uses
small WebSocket fragments. A protocol that needs business-message scheduling
within a large transfer must define multiple complete messages or use a separate
connection. Changing frame sizes must not silently change application message
boundaries.

When investigating a disconnect, retain both the connection and operation
results. `TimedOut` at `ErrorStage::Heartbeat` identifies a missing timely
matching Pong; an in-progress business operation may independently report
`DeliveryUnknown`. A stalled frame/control write can also retire the connection
with unknown delivery. Queue/receive overflow, server Close, and transport errors
must not be labelled as Pong timeouts. The default interval (20 s), Pong timeout
(45 s), and data/control write limits (1.5 s) remain separate budgets.

Use [QualityDoctor](../quality_doctor.md#websocket-heartbeat-timeline) to inspect
local probe stages. A server's Ping-to-client-Pong RTT measures the opposite
direction from the SDK's client-Ping-to-server-Pong exchange; neither is pure
network RTT. Local diagnostics do not reveal the server's receive/reply times.
Correlate those with server-side evidence for the same probe before assigning a
delay to a particular queue. Loopback tests with shortened deadlines do not
establish a bound for WSS, proxies, mobile networks, or production load.

### Configure heartbeat retries

`HeartbeatConfig::retry` controls recovery probes and Ping write retries. When
setting `interval` and `pong_timeout` in a struct literal, use
`..HeartbeatConfig::default()` to keep retries disabled, or explicitly provide
`retry: HeartbeatRetryConfig { ... }`. These are control-heartbeat settings;
they do not enable replay of application requests or messages.

## `HeartbeatConfig::validate()`

### Required features

`ws-client`. Validation alone needs no cryptographic provider or runtime.

### Function signature

```text
pub fn validate(&self) -> Result<(), NetError>
```

### Steps

Start with defaults, change the normal interval/deadline and optional retry
policy, then validate before assigning the value to a client configuration.
`WebSocketClientConfig::validate` also validates an enabled heartbeat.

### Parameters

No argument beyond `&self`; its public fields are described in the table above.

### Callback parameters

None.

### Return values

`Ok(())` means the configuration satisfies its bounds. `Err(NetError)` has kind
`InvalidConfig`; `config_error()` identifies the invalid field and reason.

### Errors and behavior

Zero/unrepresentable normal interval or Pong timeout is rejected. The nested
retry configuration is also validated. Success does not start a heartbeat,
connect to a peer or prove the chosen time budgets suit that peer.

### Example

This offline program configures the heartbeat interval and Pong timeout while
keeping retries disabled.

```rust
use open_net::ws::{HeartbeatConfig, WebSocketClientConfig};
use std::time::Duration;

fn main() -> open_net::Result<()> {
    let heartbeat = HeartbeatConfig {
        interval: Duration::from_secs(20),
        pong_timeout: Duration::from_secs(45),
        ..HeartbeatConfig::default()
    };
    heartbeat.validate()?;
    let mut config = WebSocketClientConfig::default();
    config.heartbeat = Some(heartbeat);
    config.validate()
}
```

## `HeartbeatRetryConfig::validate()`

### Required features

`ws-client`. Import `HeartbeatRetryConfig` from `open_net::ws`.

### Function signature

```text
pub fn validate(&self) -> Result<(), NetError>
```

### Steps

Choose a bounded number of additional recovery probes and safe Ping write
attempts. Validate, place the policy in `HeartbeatConfig::retry`, then validate
the complete client configuration before creation.

### Parameters

No argument beyond `&self`. All four fields, defaults and limits are listed in
the heartbeat table above; duration values use `std::time::Duration`.

### Callback parameters

None.

### Return values

`Ok(())` for a valid policy; otherwise `Err(NetError)` with `InvalidConfig` and a
field under `heartbeat.retry.*`.

### Errors and behavior

Counts above 10 recovery probes or 1024 write retries fail. An enabled retry path
requires a nonzero interval that fits a monotonic deadline. A zero count disables
that path, so its stored interval is not validated or used. Setting retry counts
does not make a write with unknown delivery safe to repeat.

### Example

This offline configuration enables three additional recovery probes and at most
two additional safe normal-Ping writes. It does not contact a server.

```rust
use open_net::ws::{HeartbeatConfig, HeartbeatRetryConfig, WebSocketClientConfig};
use std::time::Duration;

fn main() -> open_net::Result<()> {
    let retry = HeartbeatRetryConfig {
        pong_recovery_attempts: 3,
        pong_retry_interval: Duration::from_millis(1500),
        ping_write_retries: 2,
        ping_write_retry_interval: Duration::from_millis(250),
    };
    retry.validate()?;
    let mut config = WebSocketClientConfig::default();
    config.heartbeat = Some(HeartbeatConfig {
        retry,
        ..HeartbeatConfig::default()
    });
    config.validate()
}
```

## Explicit HTTP and HTTPS CONNECT proxies

### Required features

`ws-client`; no additional proxy feature. HTTP clients use the separate
[`HttpProxyConfig` API](../http/tls_and_proxy.md#explicit-and-environment-proxies).

### Function signature

```text
ProxyBasicAuth::new(username: &str, password: &str) -> Result<ProxyBasicAuth, NetError>
ProxyConfig::http_connect(url: &str, auth: Option<ProxyBasicAuth>) -> Result<ProxyConfig, NetError>
ProxyConfig::https_connect(url: &str, auth: Option<ProxyBasicAuth>, proxy_tls: TlsConfig) -> Result<ProxyConfig, NetError>
ProxyConfig::http_connect_with_auth_policy(url: &str, auth: Option<ProxyBasicAuth>, policy: ProxyAuthTransportPolicy) -> Result<ProxyConfig, NetError>
ProxyConfig::direct() -> ProxyConfig
NetworkConfig::with_proxy(self, proxy: ProxyConfig) -> NetworkConfig
```

### Steps

Create optional proxy credentials, parse the proxy endpoint, and install
the proxy in a complete network policy. HTTPS proxies take a separate
`TlsConfig` for the client-to-proxy TLS session. Use that policy as an engine
default or as a complete per-client replacement.

### Parameters

| Parameter | Required | Description |
| --- | --- | --- |
| `url: &str` | Yes | HTTP constructors accept `http://host[:port]` (default port 80); `https_connect` accepts `https://host[:port]` (default port 443). At most 2048 bytes; no embedded credentials, non-root path, query or fragment. SOCKS is unsupported. |
| `auth: Option<ProxyBasicAuth>` | Yes | `None` for no proxy credentials or a separately constructed Basic identity. |
| `proxy_tls: TlsConfig` | HTTPS proxies | Independent provider, roots and optional mTLS identity for the proxy. |
| `policy: ProxyAuthTransportPolicy` | Explicit HTTP policy constructor | `RequireTls` is the default; `AllowPlaintext` permits Basic credentials over an unencrypted proxy connection. |
| `username`, `password` | For Basic authentication | Each at most 4096 ASCII bytes, without control characters. Username cannot contain a colon; password may contain ordinary colons. |

### Callback parameters

None.

### Return values

Credential and endpoint constructors return an owned configuration or
`Err(NetError)`. `with_proxy` replaces the policy and returns the updated
`NetworkConfig`. These operations do not connect to the proxy.

### Errors and behavior

Both `ws://` and `wss://` targets use an HTTP/1.1 CONNECT tunnel when configured.
Default/direct mode never reads proxy environment variables. Proxy credentials
belong to the CONNECT request and are removed from the target WebSocket
handshake. Configuration Debug output redacts credentials.

`http_connect(url, Some(auth))` returns `InvalidConfig` before any network
connection. Use `https_connect` for encrypted proxy authentication, or
`http_connect_with_auth_policy(..., ProxyAuthTransportPolicy::AllowPlaintext)`
for an explicit plaintext exception. Neither localhost/private addresses nor
a WSS target exempt authentication from the default policy.

`NetworkConfig::with_tls` configures only the target WSS session. Proxy TLS has
its own roots, provider and client identity. HTTPS proxy
verification uses the proxy URL's host and fails without sending Basic
credentials when the certificate is invalid. There is no HTTP downgrade or
direct fallback. HTTPS proxying to a `ws://` target protects only the
client-to-proxy connection; use `wss://` for target TLS.

Invalid proxy input produces `InvalidConfig` under `proxy.*`. Proxy TLS
certificate/protocol failures carry `ErrorStage::ProxyTls`, target TLS failures
retain `ErrorStage::Tls`, and CONNECT failures carry `ErrorStage::Proxy`.
A rejected CONNECT response exposes its status through `NetError::http_status()`
when available. For example, a 407 rejection is `HandshakeRejected` at `Proxy`.
Classify the stage and status instead of parsing formatted error strings.

Per-client `NetworkConfig` replaces TLS, proxy and network-status settings
together. To change only routing, clone an existing policy and call `with_proxy`.
Starting from `NetworkConfig::default()` would also discard its explicit provider
and other settings. HTTP clients do not inherit this WebSocket policy.
See [WebSocket proxy authentication](proxy.md) for private proxy roots,
plaintext exceptions and connection stages.

### Example

This program prepares proxy-routed and direct clients without connecting. Replace
the demonstration credentials and endpoint before connecting to a real service.

```rust
use open_net::network::{NetworkConfig, ProxyBasicAuth, ProxyConfig, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::ws::WebSocketClientConfig;
use open_net::OpenNet;
use std::sync::Arc;

#[tokio::main]
async fn main() -> open_net::Result<()> {
    let provider: Arc<CryptoProvider> = Arc::new(rustls_openssl::default_provider());
    let auth = ProxyBasicAuth::new("demo-user", "demo-password")?;
    let proxy = ProxyConfig::https_connect(
        "https://proxy.example.com:8443",
        Some(auth),
        TlsConfig::default().with_crypto_provider(Arc::clone(&provider)),
    )?;
    let defaults = NetworkConfig::default()
        .with_proxy(proxy)
        .with_tls(TlsConfig::default().with_crypto_provider(provider));
    let net = OpenNet::new_with_network_config(defaults.clone())?;
    let _proxied = net.create_ws_client("through-proxy").await?;
    let direct = defaults.with_proxy(ProxyConfig::direct());
    let _direct = net.create_ws_client_with_network_config(
        "direct", WebSocketClientConfig::default(), direct,
    ).await?;
    net.shutdown().await
}
```

## Closing a session

On an established connection, `Session::close()` and `Session::close_with()`
wait for the peer's Close frame. The first close request sets the outgoing
frame and deadline for all callers. Set `WebSocketClientConfig::close_timeout`
to bound the wait and I/O cleanup. A silent peer can cause `TimedOut` at
the `Close` stage. To interrupt the connection immediately, call
`Session::cancel()` and then await `Session::closed()` to observe completion.

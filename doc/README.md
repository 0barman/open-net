# open-net developer guide

Start with Rust 1.89 or later. Choose the protocol your application speaks,
then use the linked guide for imports, complete programs and method signatures.

## Choose a client

| Task | Feature | Start here |
| --- | --- | --- |
| Read and write a byte stream | `tcp-client` | [TCP quick start](tcp.md) and [raw connections](tcp/README.md) |
| Authenticate a TCP peer | `tcp-client-tls` | [TLS endpoints and identity](tcp/tls.md) |
| Exchange application frames over TCP | `tcp-client` | [Sessions and login](tcp/session.md), [sending and receipts](tcp/send.md), [heartbeats](tcp/heartbeat.md) |
| Maintain a WebSocket connection | `ws-client` | [WebSocket client](websocket/README.md), [retries](websocket/retry.md), [proxy authentication](websocket/proxy.md) |
| Make HTTP requests | `http-client` | [HTTP setup](http/README.md), [requests and responses](http/requests_and_responses.md), [callbacks](http/callback_requests.md), [streaming and SSE](http/streaming_and_sse.md) |
| Observe network changes | `net-status` | [Snapshots and events](net_status/README.md), [network names](net_status/network_names.md), [LAN IPv4 selection](lan_ipv4.md) |
| Inspect connection and operation timings | `quality-doctor` plus the transport | [Diagnostics and reports](quality_doctor.md) |

## Install and configure

For a TCP-only application, add the following dependency to `Cargo.toml`.

```toml
[dependencies]
open-net = { version = "0.5.0", default-features = false, features = ["tcp-client"] }
```

The default feature is `ws-client`. Both `ws-client` and `http-client` enable
`net-status`. The `tcp-client-tls` feature enables `tcp-client`. Features add
together across the dependency graph. Check the [feature table](../README.md#cargo-features)
when selecting HTTP extensions or combining protocols. Each example lists its
application dependencies. Include the runtime and provider used by that example
in your own manifest.

With `ws-client` enabled, supply a [TLS provider](tls.md) before constructing
`OpenNet`, even for a plain WebSocket connection. HTTP clients prepare their TLS
connector when created. Plain TCP on its own needs no provider. For TCP over
TLS, configure the client explicitly or install a provider in the host process.

## Own the engine and its work

1. Create `OpenNet` with `new` or `new_with_config`. Share it across components
   that should shut down together. Standalone HTTP clients own their own workers.
2. Register each client once under an application-defined name. Pass handles to
   the components that need them. Keep subscription handles alive while observing
   [logs](log/README.md) or network events.
3. Set deadlines for the work your application performs. A connection timeout
   does not limit later socket reads. A [retry schedule](retry.md) controls the
   attempt budget. Each protocol decides when a retry is safe.
4. Close sessions and join application tasks before releasing shared state.
   A callback can call `OpenNet::begin_shutdown()`. Await `OpenNet::shutdown()`
   from an external task to confirm cleanup. See [engine and client lifecycle](lifecycle.md).

## OpenNet API by task

Use `open_net::OpenNet` as the entry point. Methods in this table belong to
the engine unless a different receiver is shown. Call `get_*` synchronously.
Await named client creation and destruction. A lookup never creates a client.

| Task | Methods and result |
| --- | --- |
| Start an engine | [`new`](net_status/README.md#opennetnew) uses defaults. [`new_with_config`](net_status/README.md#opennetnew_with_config) accepts `OpenNetConfig` for workers, queues and diagnostics. [`new_with_network_config`](websocket/README.md#first-client-with-an-explicit-provider) selects the default WebSocket network policy. |
| Create independent TCP streams | [`create_tcp_client`](tcp/README.md#opennetcreate_tcp_client) and [`create_tcp_client_with_config`](tcp/README.md#opennetcreate_tcp_client_with_config) register settings. `get_tcp_client` shares the handle. `destroy_tcp_client` interrupts connections belonging to that name. |
| Use a shared WebSocket worker | [`create_ws_client` and its configuration variants](websocket/README.md#client-and-session-operations) start a worker. [`get_or_create_ws_client_with_config`](websocket/README.md#opennetget_or_create_ws_client_with_config) keeps an existing policy. `get_ws_client` looks up the handle. Use `destroy_ws_client` for strict removal or [`destroy_ws_client_if_exists`](websocket/README.md#opennetdestroy_ws_client_if_exists) for repeated cleanup. |
| Choose when HTTP workers start | [`create_http_client_with_config`](http/README.md#opennetcreate_http_client_with_config) creates a client immediately. `get_http_client` and `destroy_http_client` operate by name. [`managed_http`](http/lifecycle.md#opennetmanaged_http) registers synchronously and defers initialization until first use. |
| Observe network state | [`create_net_status_client`](net_status/README.md#opennetcreate_net_status_client) registers a view. Await `NetStatusClient::start` to begin observing. `get_net_status_client` shares a view and `destroy_net_status_client` releases it. [`network_status_context`](net_status/README.md#opennetnetwork_status_context) exposes the cached state to a standalone HTTP client. |
| Observe performance | [`quality_doctor`](quality_doctor.md#owners-and-activation) returns `None` when disabled. Acquire the collector before the first operation you want to observe. |
| Stop all registered clients | [`begin_shutdown`](lifecycle.md#opennetbegin_shutdown) requests permanent shutdown. [`shutdown`](lifecycle.md#opennetshutdown) waits for completion. |

## Handle a failed operation

`open_net::Result<T>` carries `NetError` on failure. Branch on
[`kind()`](http/requests_and_responses.md#neterrorkind) and read
[`context().stage`](http/requests_and_responses.md#neterrorcontext)
to locate the failure. Use `config_error()` for invalid settings and
`io_kind()` for an underlying system I/O error. A
[retry report](retry.md#neterrorretry_report) can explain why attempts ended.

If an immediate submission returns `EnqueueError<T>`, call
[`into_parts()`](http/callback_requests.md#enqueueerrorinto_parts) to recover
both the value and the error. Once admitted, a send can fail after the peer
has received some bytes. Check the protocol's delivery guarantees before
resubmitting the value.

## Example data and privacy

Use a loopback test peer you control. Example domains illustrate configuration
and may have no listening service. Keep credentials, private keys, network names
and internal addresses out of logs. Ordinary network monitoring omits network
names. Request a [name observer](net_status/network_names.md) only when needed.

Use HTTPS for credentials. TLS to the destination cannot protect credentials
already sent to a plaintext proxy. Check the [HTTP proxy rules](http/tls_and_proxy.md)
or [WebSocket proxy rules](websocket/proxy.md) before supplying credentials.

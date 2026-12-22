# open-net

See the [developer guide](doc/README.md) for installation, feature selection
and complete examples.

## Overview

open-net is an asynchronous networking library for Rust applications. It provides
`NetStatusClient` for observing network state, `HttpClient` for HTTP requests and
responses, `WebSocketClient` for persistent WebSocket connections, and
`TcpClient` for raw connections and framed sessions. `OpenNet`
manages named clients and shared engine resources. HTTP clients can also be
constructed independently with `HttpClient::new`.

## Supported Platforms

| Platform | Support scope |
| --- | --- |
| macOS | Native desktop applications |
| Windows | Native desktop applications |
| Ubuntu | Linux kernel 5.0 or later |

We tested the packaged crate on an x86_64 virtual machine running Ubuntu kernel
`5.0.0-13-generic` and a minimal userspace. The TCP checks covered
bidirectional data transfer, half-close, and cancellation of a pending read.
The network status test verified IPv4 and IPv6 route changes and recovery in
an isolated network namespace.

## Cargo Features

| Capability | Minimum feature | Automatically enables / additional requirements |
| --- | --- | --- |
| Raw and application-framed TCP clients | `tcp-client` | Direct connections, independently cancellable dials, managed sessions and application heartbeats |
| TCP over TLS | `tcp-client-tls` | Enables `tcp-client`. Supply a TLS provider to authenticate the server |
| Engine, basic configuration, logging, errors, shared subscription types | None | Available with `default-features = false` |
| Shared retry schedules, built-in backoff, jitter and reports | None | Import from `open_net::api::retry`; transport policies remain protocol-specific |
| Passive HTTP/WS/TCP phase diagnostics | `quality-doctor` | Default Off; explicit accessor activates bounded storage lazily; does not enable transports. See [QualityDoctor](doc/quality_doctor.md). |
| Network monitoring, snapshots, IPv4/IPv6 capability, state subscriptions and ordered events | `net-status` | Create a named `NetStatusClient` through `OpenNet` |
| Recoverable event callbacks | `net-status` | Stable subscription identity; queue overflow reconciles to a new atomic baseline |
| On-demand network observation | `net-status` | Windows; async and blocking reachability refresh, with cached IP-stack capability; no network-name collection |
| Explicit network-name observation | `net-status` | `NetworkNameObserver`; Windows only, separately owned and explicitly requested |
| LAN IPv4 candidates and evidence-based recommendation | `net-status` | `network::lan_ipv4_snapshot()` or `NetStatusClient::query_lan_ipv4()`; fresh synchronous OS query |
| Subnet-based LAN IPv4 selection | `net-status` | `network::preferred_lan_ipv4()` ranks candidates by subnet priority |
| WebSocket client | `ws-client` | Default; enables `net-status`; select a TLS provider separately |
| HTTP/HTTPS, custom methods, buffered bodies and known-length uploads | `http-client` | Enables `net-status`; import from `open_net::api::http` |
| Lazy named HTTP clients and shared shutdown | `http-client` | `OpenNet::managed_http`; fixed configuration with SDK-owned initialization and cleanup |
| Buffered responses, text/JSON parsing, explicit HTTP status checks | `http-client` | JSON response parsing does not require codecs |
| Streaming response bytes and SSE events | `http-client` | Decode events from a GET or POST response with `into_sse_events` |
| Custom request traits, callback submission, completion handles | `http-client` | No extra feature |
| Timeouts, retries, admission capacity, cancellation, shutdown | `http-client` | No separate timeout or retry feature |
| HTTP proxy, custom root certificates, mutual TLS | `http-client` | Use HTTP-specific proxy and TLS configuration |
| HTTP network snapshots and subscriptions | `http-client` | Standalone clients require a supplied network context for observation |
| Query, JSON, form, multipart request encoding | `http-client-codecs` | Enables `http-client`; manual body bytes need no codecs |
| Cookie storage, limits, persistence snapshots | `http-client-cookies` | Enables `http-client`; also install a cookie store |
| HTTP/2, version policy, flow control | `http-client-http2` | Enables `http-client`; `Http2Only` requires HTTPS for the initial URL and redirect targets, with no HTTP/1 fallback |
| HTTP middleware | `http-client-middleware` | Enables `http-client`; concrete buffered/streaming requests, not trait `send*` |
| Basic/Bearer auth, asynchronous providers, token refresh | `http-client-auth` | Enables `http-client`; manually setting `Authorization` needs no auth feature |

The default feature is `ws-client`, which also enables `net-status`. Adding
`features = ["http-client"]` keeps that default WebSocket feature enabled. For an
HTTP-only dependency, use `default-features = false, features = ["http-client"]`.
For network monitoring alone, use
`default-features = false, features = ["net-status"]`.

Applications choose a [TLS provider](doc/tls.md) explicitly or install a
process-wide default. With `ws-client` enabled, supply the provider before
engine construction. HTTP clients also prepare a TLS connector when created.
A missing provider returns `InvalidConfig` for `tls.provider`, including for
clients intended for plain HTTP or WS. See [TCP over TLS](doc/tcp/tls.md)
for when a TCP client validates its configuration.

Cargo features are additive. Another dependency can enable a feature even when
one declaration disables defaults. This library has no features named `http`,
`json`, `sse`, `retry` or `tls`.

## TCP clients

To use TCP on its own, add this dependency to your application.

```toml
open-net = { version = "0.5.2", default-features = false, features = ["tcp-client"] }
```

See the [TCP guide](doc/tcp.md) for send receipts, receive limits, typed addresses and TLS provider setup.

A managed session takes ownership of complete wire frames as `Vec<u8>`. Supply a
function over `&[u8]` that returns the first frame's total length, including
its header and trailer. The SDK buffers partial frames and preserves trailing
bytes for the next frame. Consumer crates can use these APIs from an existing
async application without adding a codec crate. For a continuous byte stream,
the raw connection implements `AsyncRead` and `AsyncWrite`.

The examples assume an application-protocol echo peer. Run them with
`cargo run --no-default-features --features tcp-client --example tcp_frames -- HOST:PORT`
or select [raw I/O](examples/tcp_raw.rs) and [authenticated TLS](examples/tcp_tls.rs).
See [custom binary framing](examples/tcp_frames.rs) for the complete wire format.
For staggered dials where a candidate must also complete the application login,
see [candidate selection](examples/tcp_candidates.rs). The
[managed upload example](examples/tcp_managed_upload.rs) combines login,
prioritized requests, application heartbeats and a chunked file transfer.

## Using this library from your application

Start with Rust 1.89 or later and create a consumer with `cargo new my-app`.
For an HTTP-only application, add the dependency from your application's directory.

```sh
cargo add open-net@0.5.2 --no-default-features --features http-client
```

Each guide lists the application dependencies needed to compile its examples.
Include them in your application's manifest.

## Integration Guides

- [Installation, feature selection and privacy](doc/README.md)
- [Engine and client lifecycle](doc/lifecycle.md)
- [Logging, subscriptions and drop statistics](doc/log/README.md)
- [TCP quick start](doc/tcp.md)
  - [Named clients, endpoints and raw I/O](doc/tcp/README.md)
  - [TLS connections](doc/tcp/tls.md)
  - [Managed sessions, framing and login](doc/tcp/session.md)
  - [Sending frames, receipts and chunks](doc/tcp/send.md)
  - [Heartbeats](doc/tcp/heartbeat.md)
- [NetStatusClient](doc/net_status/README.md)
  - [Network names and privacy](doc/net_status/network_names.md)
- [LAN IPv4 candidates and selection](doc/lan_ipv4.md)
- [TLS providers and build requirements](doc/tls.md)
- [Shared retry schedules and observations](doc/retry.md)
- [First request with HttpClient](doc/http/README.md)
  - [Requests and responses](doc/http/requests_and_responses.md)
  - [Callback requests](doc/http/callback_requests.md)
  - [Streaming and SSE](doc/http/streaming_and_sse.md)
  - [Lifecycle and cancellation](doc/http/lifecycle.md)
  - [Network status](doc/http/network_status.md)
  - [Configuration](doc/http/configuration.md)
  - [Transport security and redirects](doc/http/redirects.md)
  - [Request codecs and multipart](doc/http/request_codecs.md)
  - [Timeouts and admission](doc/http/timeouts_and_admission.md)
  - [Retries](doc/http/retry.md)
  - [TLS and proxies](doc/http/tls_and_proxy.md)
  - [Cookies](doc/http/cookies.md)
  - [Authentication](doc/http/authentication.md)
  - [Middleware](doc/http/middleware.md)
  - [HTTP/2](doc/http/http2.md)
- [WebSocketClient](doc/websocket/README.md)
  - [Message and request retries](doc/websocket/retry.md)
  - [HTTPS proxies and authentication](doc/websocket/proxy.md)

## Engine shutdown

Use `OpenNet::begin_shutdown()` to request permanent shutdown synchronously,
including from SDK callbacks. Await `OpenNet::shutdown()` from an external
control flow to confirm that the engine's owned workers, registered clients,
monitoring and callbacks/providers have retired. Cancelling or timing out the
wait leaves cleanup running. The application can poll this wait on its own executor.

Standalone HTTP workers, other engines, process-wide log subscriptions and
application-created tasks have separate owners. Drop initiates cleanup but does
not confirm completion. See [engine and client lifecycle](doc/lifecycle.md) for
a comparison of shutdown APIs, callback restrictions and complete examples.





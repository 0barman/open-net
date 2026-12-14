# TCP over TLS

[TCP guide](../tcp.md) · [Raw connections](README.md) · [Managed sessions](session.md) · [Provider setup](../tls.md)

A TLS endpoint has two independent inputs. The route determines which socket
to open. The server identity determines which name or IP address the peer
certificate must cover. Use an identity from trusted application configuration.
For example, a service named `service.example.com` may be reachable through
`192.0.2.10:443`. Keep the configured name even when the selected route changes.

| Input available | Method |
| --- | --- |
| Text route and server name, one attempt | [TcpClient::connect_tls](#tcpclientconnect_tls) |
| Text route and a custom dial policy or session | [TcpEndpoint::tls](#tcpendpointtls) |
| Resolved socket and a separate identity | [TcpEndpoint::tls_addr](#tcpendpointtls_addr) |
| Custom trust roots, client identity or provider | [TcpClientConfig::with_tls_config](#tcpclientconfigwith_tls_config) |

Enable `tcp-client-tls`. This includes `tcp-client`. A client can make both
plain and authenticated connections. Selecting TLS in the client configuration
alone leaves `connect` and `TcpEndpoint::plain` in plaintext. Use a TLS endpoint
for every connection that must authenticate its peer.

## Connect to a verified peer

Add the application dependencies below. The selected provider has
[build requirements](../tls.md#build-requirements). With the default
`ws-client` feature enabled, the engine also needs a provider at construction.

```toml
[dependencies]
open-net = { version = "0.5.0-beta.1", default-features = false, features = ["tcp-client-tls"] }
rustls-openssl = { version = "0.4.2", default-features = false, features = ["tls12"] }
tokio = { version = "1", features = ["io-util", "macros", "rt", "time"] }
```

Run `cargo run -- HOST:PORT CERTIFICATE_NAME` against a TLS service you
control. The example accepts a DNS route, an IPv4 address or a bracketed
IPv6 address. Add `--bounded` as the final argument to use an explicit
endpoint and a total dial deadline. The program verifies the peer and
shuts down the write side without sending application data. For a private
test service, set `OPEN_NET_CA_FILE` to a trusted PEM file. This example
uses `RootCertificateMode::Replace` to trust that file exclusively. Choose
`Append` to keep the built-in roots alongside your own.

```rust
use open_net::{
    network::{RootCertificateMode, TlsConfig},
    tcp::{TcpClientConfig, TcpDialOptions, TcpEndpoint},
    BoxError, OpenNet,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, time::timeout};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let mut args = std::env::args_os().skip(1);
    let address = args.next().ok_or("missing route")?
        .into_string().map_err(|_| "route must be UTF-8")?;
    let name = args.next().ok_or("missing server identity")?
        .into_string().map_err(|_| "identity must be UTF-8")?;
    let tls = TlsConfig::default()
        .with_crypto_provider(Arc::new(rustls_openssl::default_provider()));
    let tls = match std::env::var_os("OPEN_NET_CA_FILE") {
        Some(path) => tls.with_root_certificates(
            std::fs::read(path)?,
            RootCertificateMode::Replace,
        )?,
        None => tls,
    };
    let config = TcpClientConfig::default().with_tls_config(tls);
    let net = OpenNet::new()?;
    let client = net.create_tcp_client_with_config("secure", config).await?;
    let _policy = client.config().tls_config().ok_or("missing explicit TLS policy")?;
    let mut stream = match args.next() {
        None => client.connect_tls(address, name).await?,
        Some(flag) if flag == "--bounded" => {
            let endpoint = match address.parse::<SocketAddr>() {
                Ok(socket) => TcpEndpoint::tls_addr(socket, name),
                Err(_) => TcpEndpoint::tls(address, name),
            };
            let options = TcpDialOptions::default()
                .with_total_timeout(Duration::from_secs(5));
            client.connect_with(endpoint, options).await?
        }
        Some(_) => return Err("expected --bounded".into()),
    };
    timeout(Duration::from_secs(5), stream.shutdown()).await??;
    net.shutdown().await?;
    Ok(())
}
```

### Trust and failure handling

- By default the connector uses its built-in roots. Configure private trust
  anchors with `TlsConfig::with_root_certificates` before registering the
  client. The [TLS guide](../tls.md) explains provider precedence and identity
  material. The [standalone example](../../examples/tcp_tls.rs) also writes
  application bytes.
- `TcpEndpoint::host_port` inspects the route alone. For `[fe80::1%11]:443`
  it returns `TcpHost::Ip` with `fe80::1` and port 443. Retain the original
  endpoint for dialing. A certificate identity contains neither an interface
  index nor a port.
- On a validation failure, inspect `NetError::kind()`, `context().stage` and
  `config_error()`. Correct invalid credentials or trust configuration before
  reconnecting. Keep the TLS requirement on every retry.
- Write shutdown sends `close_notify`. Whether further reads succeed depends
  on the peer and negotiated protocol. Finish application acknowledgements
  first. Dropping an [abort guard](README.md#tcpaborthandleabort_on_drop)
  interrupts both directions immediately.

## `TcpClientConfig::with_tls_config()`

### Required features

`tcp-client-tls`.

### Function signature

```text
pub fn with_tls_config(mut self, config: TlsConfig) -> Self
```

### Steps

Select a provider and any custom roots or client identity on `open_net::network::TlsConfig`. Attach the policy before `create_tcp_client_with_config`.

### Parameters

`config` is an owned TLS policy. The caller supplies the expected server identity separately on each authenticated endpoint.

### Callback parameters

None.

### Return values

An updated `TcpClientConfig`. A subsequent call replaces the explicit policy.

### Errors and behavior

The builder is infallible. Registering a client with an explicit policy compiles it immediately and can return `InvalidConfig` for missing provider or unusable credentials. With no explicit policy, the default connector is prepared on a TLS dial.

### Example

[Connect to a verified peer](#connect-to-a-verified-peer).

## `TcpClientConfig::tls_config()`

### Required features

`tcp-client-tls`.

### Function signature

```text
pub fn tls_config(&self) -> Option<&TlsConfig>
```

### Steps

Inspect the policy before registration or through `client.config()` afterwards.

### Parameters

Only the borrowed client configuration.

### Callback parameters

None.

### Return values

`Some(&TlsConfig)` when `with_tls_config` was used, otherwise `None`.

### Errors and behavior

Infallible. The getter does not resolve the process provider. A missing explicit policy still permits a TLS endpoint to use the default policy if a suitable provider is installed.

### Example

[Connect to a verified peer](#connect-to-a-verified-peer).

## `TcpEndpoint::tls()`

### Required features

`tcp-client-tls`.

### Function signature

```text
pub fn tls(address: impl Into<String>, server_name: impl Into<String>) -> Self
```

### Steps

Construct the endpoint with a text route and the expected certificate identity, then pass it to `connect_with` or `start_session_with_framing`.

### Parameters

`address` uses the [plain route syntax](README.md#tcpendpointplain). `server_name` is a DNS name or bare IP address to authenticate, without a scheme or port.

### Callback parameters

None.

### Return values

An owned endpoint requesting TLS for this route. A managed session uses the same identity when reconnecting.

### Errors and behavior

The constructor stores both values. `host_port()` checks only the route. During dialing, a malformed server identity yields `InvalidInput` at `Tls` for `tcp.server_name`. A certificate mismatch fails the handshake.

### Example

[Connect to a verified peer](#connect-to-a-verified-peer).

## `TcpEndpoint::tls_addr()`

### Required features

`tcp-client-tls`.

### Function signature

```text
pub fn tls_addr(address: SocketAddr, server_name: impl Into<String>) -> Self
```

### Steps

Use a socket returned by service discovery or a previous resolution. Supply the independently trusted identity alongside it.

### Parameters

`address` is a `SocketAddr` with a nonzero port and any required IPv6 scope. `server_name` is the expected certificate name or bare IP.

### Callback parameters

None.

### Return values

An endpoint that dials the exact socket without repeating host resolution and then authenticates the peer.

### Errors and behavior

A zero port fails route inspection or dialing. Scope information belongs to the route alone. The address cannot override the supplied certificate identity. A failed verification returns a TLS error.

### Example

[Connect to a verified peer](#connect-to-a-verified-peer).

## `TcpClient::connect_tls()`

### Required features

`tcp-client-tls`.

### Function signature

```text
pub async fn connect_tls(
    &self,
    address: impl Into<String>,
    server_name: impl Into<String>,
) -> Result<TcpConnection>
```

### Steps

Register a client with a provider available, supply the text route and trusted identity, then await the stream.

### Parameters

`address` selects the destination and `server_name` selects the identity, as for [TcpEndpoint::tls](#tcpendpointtls).

### Callback parameters

None.

### Return values

A `TcpConnection` after a successful verified handshake. Use the same asynchronous I/O traits as for a plain stream.

### Errors and behavior

One attempt shares the client timeout across DNS, TCP and TLS. An invalid identity fails before socket setup. Certificate validation failures are reported at `Tls`. For typed routes or retry settings, pass a TLS endpoint to [connect_with](README.md#tcpclientconnect_with).

### Example

[Connect to a verified peer](#connect-to-a-verified-peer).

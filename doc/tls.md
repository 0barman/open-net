# TLS providers

For HTTPS, WSS and TCP over TLS, the application selects an `open_net::tls::CryptoProvider`.
The provider supplies cryptographic algorithms, random number generation,
signature verification and private-key loading. open-net manages the TLS
handshake, certificate validation policy and transport configuration.

## Features and provider setup

The default feature is `ws-client`, which also enables `net-status`.
An HTTP-only consumer can use `default-features = false, features =
["http-client"]`. Neither feature selects a cryptographic provider or enables
an automatic fallback. Network observation alone (`net-status`) needs no provider.

Choose a provider that produces the `open_net::tls::CryptoProvider` type.
Add it as an application dependency. Pass it in each TLS configuration or
install it once in the host process. HTTP and WebSocket clients prepare TLS
connectors at creation, even for an initial plain HTTP or WS connection.

When `ws-client` is enabled, `OpenNet::new` and `OpenNet::new_with_config` compile
the engine's default WebSocket connector immediately. They therefore require a
provider before the engine is created, even if the application will initially
create only HTTP or network-observation clients. Use
`OpenNet::new_with_network_config` with an explicit `TlsConfig` provider, install
the host's process provider first, or disable `ws-client` if it is not needed.

For [TCP over TLS](tcp/tls.md), enable `tcp-client-tls`. Supplying an explicit
`TlsConfig` validates it at client registration. With no explicit policy,
the first TLS dial prepares the default connector. A plain TCP endpoint
always connects without TLS.

## Build requirements

The [per-client example](#select-a-provider-per-client) uses an application
dependency with TLS 1.2 support. Install the provider's native libraries and
development headers for the target architecture. When cross-compiling,
point the build tools at the target libraries and headers.

The example provider can also build its bundled native library from source.
This requires the provider's build tools and a compatible C compiler. Check
which algorithms the selected build supports. Provider selection leaves
open-net's built-in trust roots in place.

## Provider precedence and lifetime

Clients check for a provider in this order.

1. The provider passed to the client's `with_crypto_provider`.
2. The process-wide provider installed by the host application.

open-net leaves process-wide installation to the host. If neither provider is
available, preparing a connector returns `NetError` with kind `InvalidConfig` and
configuration field `tls.provider`.

`TlsConfig::crypto_provider()` and `HttpTlsConfig::crypto_provider()` return
`Option<&Arc<open_net::tls::CryptoProvider>>` for the explicitly configured
provider. They do not resolve the process default. Clones share an explicit provider
through `Arc`; a running client retains its compiled configuration. Create a new
client to change its provider.

WebSocket clients inherit the engine's `NetworkConfig` unless a complete
per-client override is supplied. HTTP uses its own `HttpTlsConfig`; the
WebSocket engine policy does not implicitly configure HTTP clients.

## WebSocket proxy TLS and target TLS

`ProxyConfig::https_connect(url, auth, proxy_tls)` establishes TLS to the proxy
before sending HTTP/1.1 CONNECT. A `wss://` target then establishes a second TLS
session inside that tunnel. `NetworkConfig::with_tls(target_tls)` configures
only the target session.

These are separate `TlsConfig` values. Each independently selects its explicit
provider, or the host's process provider when no explicit provider is supplied.
Proxy roots, target roots and client identities are not copied between them.
Sharing an `Arc<CryptoProvider>` explicitly is supported; it does not share roots
or client identities. A proxy-specific configuration error is reported under
`proxy.tls.*` during network configuration validation or connector creation.
The PEM setters report `tls.*` while parsing their inputs, before
the resulting `TlsConfig` is assigned to either role.

Certificate verification uses the proxy URL's host for the outer session and
the target URL's host for the inner session. DNS hosts use their corresponding
SNI; IP addresses require matching IP subject alternative names. Failure to
verify the proxy certificate or name sends no CONNECT credentials, and there
is no automatic HTTP downgrade or direct-connection fallback. The two TLS
sessions retain strict certificate verification, disabled early data and disabled
session resumption.

An HTTPS proxy protects CONNECT, including its destination and Basic
credentials, on the client-to-proxy connection. For `ws://`, application traffic
after the proxy remains unencrypted. For `wss://`, the inner TLS session protects
application traffic to the target. The proxy still knows the CONNECT destination.
See [WebSocket proxy authentication](websocket/proxy.md) for setup examples,
the policy for Basic authentication over HTTP and explicit plaintext exceptions.

## Select a provider per client

Install the following dependencies to pass a provider directly to each client.

```sh
cargo add open-net --no-default-features --features ws-client,http-client
cargo add rustls-openssl --no-default-features --features tls12
cargo add tokio --features macros,rt-multi-thread
```

Copy this program to `src/main.rs` and run `cargo run`. It creates both
clients and shuts them down without contacting a server.

```rust
use open_net::api::http::{HttpClient, HttpClientConfig, HttpTlsConfig};
use open_net::network::{NetworkConfig, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::{NetError, OpenNet};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), NetError> {
    let provider: Arc<CryptoProvider> = Arc::new(rustls_openssl::default_provider());
    let ws_tls = TlsConfig::default().with_crypto_provider(Arc::clone(&provider));
    let network = NetworkConfig::default().with_tls(ws_tls);
    network.validate()?;
    let engine = OpenNet::new_with_network_config(network)?;
    let websocket = engine.create_ws_client("provider-websocket").await?;
    websocket.shutdown().await?;

    let http_tls = HttpTlsConfig::default().with_crypto_provider(provider);
    let config = HttpClientConfig::new("https://example.com/")?.with_tls(http_tls);
    let http = HttpClient::new(config, "provider-http")?;
    http.shutdown().await?;
    engine.shutdown().await?;
    Ok(())
}
```

When choosing a provider, check its supported platforms, algorithms,
private-key formats and TLS versions. An unsupported algorithm fails with the
selected provider. The client does not switch providers automatically.

## Install a provider in the host application

A host application can install a default provider once before creating clients.
An explicit per-client provider takes precedence. Libraries should leave
process-wide selection to their host.

This program uses the same dependencies as the per-client example. It installs
the process provider, creates an HTTP client and shuts it down without
contacting a server.

```rust
use open_net::api::http::{HttpClient, HttpClientConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    rustls_openssl::default_provider()
        .install_default()
        .map_err(|_| std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "a process-wide TLS provider was already installed",
        ))?;
    let client = HttpClient::new(
        HttpClientConfig::new("https://example.com/")?,
        "application-provider",
    )?;
    client.shutdown().await?;
    Ok(())
}
```

Handle installation errors. Another component may already have chosen a
different provider. You can specify a provider per client without changing
the process default.

## Client identities and validation timing

`ClientIdentity::from_pem` for WebSocket and
`HttpTlsConfig::with_client_identity_pem` for HTTP perform strict, bounded PEM
parsing and retain the decoded certificate chain and unencrypted PKCS#8 key.
Each input is at most 1 MiB, with 1–128 certificate blocks and exactly one
`PRIVATE KEY` block. These APIs do not load keys using a fixed provider.

The selected provider loads the private key and verifies that it matches
the certificate. WebSocket performs these checks during `NetworkConfig::validate()`
and connector creation. HTTP performs them during connector creation by
`HttpClient::new` or the engine's HTTP factory. `HttpClientConfig::validate()`
alone does not compile the HTTP TLS connector. Setters can succeed before
an unsupported key or mismatched identity is rejected. Selecting the provider before or after
setting the identity has the same effect. Private key material stays redacted
from configuration `Debug` output.

## Verify the final dependency graph

Features combine across the application's dependency graph. A dependency
can enable additional cryptographic implementations. Inspect the graph
for the application's intended features and target.

```sh
cargo tree --edges normal,build
cargo tree --edges features
```

An entry in `Cargo.lock` alone does not prove that a library is part of a given
production build. Conversely, disabling defaults in one dependency declaration
does not cancel a feature enabled elsewhere in the graph. Repeat the dependency
check for the actual supported targets when changing providers or features.

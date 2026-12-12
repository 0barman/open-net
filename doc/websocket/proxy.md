# WebSocket proxies and authentication

With `ws-client`, use `open_net::network::ProxyConfig` to choose a direct
connection, an HTTP proxy or an HTTPS proxy. HTTP clients configure proxies
through the separate [`HttpProxyConfig` API](../http/tls_and_proxy.md#explicit-and-environment-proxies).

## Choosing a route

The default policy, `ProxyAuthTransportPolicy::RequireTls`, requires an encrypted
connection to the proxy for Basic authentication. Under this policy,
`ProxyConfig::http_connect(url, Some(auth))` returns `InvalidConfig` before DNS
lookup or TCP connection. The rule also applies to local and private proxy
addresses and to WSS destinations.

```text
ProxyConfig::direct() -> ProxyConfig
ProxyConfig::http_connect(url: &str, auth: Option<ProxyBasicAuth>) -> Result<ProxyConfig, NetError>
ProxyConfig::https_connect(url: &str, auth: Option<ProxyBasicAuth>, proxy_tls: TlsConfig) -> Result<ProxyConfig, NetError>
ProxyConfig::http_connect_with_auth_policy(url: &str, auth: Option<ProxyBasicAuth>, policy: ProxyAuthTransportPolicy) -> Result<ProxyConfig, NetError>
```

`ProxyConfig::proxy_tls()` returns `Option<&TlsConfig>` for HTTPS proxies.
`ProxyConfig::auth_transport_policy()` returns `Option<ProxyAuthTransportPolicy>`.
Direct mode returns `None` and HTTPS proxy mode always returns `RequireTls`.
`ProxyConfig::endpoint()` returns the normalized proxy URL without credentials
or `None` for a direct connection.

| Configuration | Result |
| --- | --- |
| HTTP proxy without Basic credentials | Allowed |
| HTTP proxy with Basic credentials and the default policy | Configuration error |
| HTTP proxy with Basic credentials and explicit `AllowPlaintext` | Allowed |
| HTTPS proxy, with or without Basic credentials | Verify proxy TLS, then send CONNECT |
| Invalid HTTPS proxy certificate or name | Fail without sending credentials or trying another route |

`http_connect` and `http_connect_with_auth_policy` accept only
`http://host[:port]`, with default port 80. `https_connect` accepts only
`https://host[:port]`, with default port 443. Endpoints are limited to 2048 bytes.
The client rejects embedded credentials, non-root paths, query strings and fragments.
Supply credentials using `ProxyBasicAuth::new`, whose username and password are
each limited to 4096 ASCII bytes without control characters. Usernames cannot
contain colons. These constructors do not read proxy environment variables.

## HTTPS CONNECT

Use the TLS endpoint provided by the proxy. The program below supplies the
same cryptographic provider to two independent TLS configurations. It creates
a client without connecting. Install these dependencies first.

```sh
cargo add open-net --no-default-features --features ws-client
cargo add rustls-openssl --no-default-features --features tls12
cargo add tokio --features macros,rt-multi-thread
```

Review the [provider build requirements](../tls.md#build-requirements).
Replace the sample endpoint and credentials before connecting.

```rust
use open_net::network::{NetworkConfig, ProxyBasicAuth, ProxyConfig, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::OpenNet;
use std::sync::Arc;

#[tokio::main]
async fn main() -> open_net::Result<()> {
    let provider: Arc<CryptoProvider> = Arc::new(rustls_openssl::default_provider());
    let proxy_tls = TlsConfig::default().with_crypto_provider(Arc::clone(&provider));
    let target_tls = TlsConfig::default().with_crypto_provider(provider);
    let auth = ProxyBasicAuth::new("demo-user", "demo-password")?;
    let proxy = ProxyConfig::https_connect(
        "https://proxy.example.com:8443",
        Some(auth),
        proxy_tls,
    )?;
    let network = NetworkConfig::default()
        .with_proxy(proxy)
        .with_tls(target_tls);
    network.validate()?;

    let net = OpenNet::new_with_network_config(network)?;
    let _client = net.create_ws_client("through-https-proxy").await?;
    net.shutdown().await
}
```

Each TLS configuration uses the built-in trust roots by default. For a private
proxy CA, supply the CA only to `proxy_tls`. The following program reads
`proxy-ca.pem` and replaces the proxy roots while keeping the target's default
roots. It validates the configuration without connecting.

```rust
use open_net::network::{NetworkConfig, ProxyConfig, RootCertificateMode, TlsConfig};
use open_net::tls::CryptoProvider;
use open_net::NetError;
use std::sync::Arc;

fn private_proxy(
    provider: Arc<CryptoProvider>,
    proxy_ca_pem: &[u8],
) -> Result<NetworkConfig, NetError> {
    let proxy_tls = TlsConfig::default()
        .with_crypto_provider(Arc::clone(&provider))
        .with_root_certificates(proxy_ca_pem, RootCertificateMode::Replace)?;
    let target_tls = TlsConfig::default().with_crypto_provider(provider);
    Ok(NetworkConfig::default()
        .with_proxy(ProxyConfig::https_connect(
            "https://proxy.example.com",
            None,
            proxy_tls,
        )?)
        .with_tls(target_tls))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proxy_ca_pem = std::fs::read("proxy-ca.pem")?;
    let network = private_proxy(
        Arc::new(rustls_openssl::default_provider()),
        &proxy_ca_pem,
    )?;
    network.validate()?;
    Ok(())
}
```

Configure proxy mTLS using `proxy_tls.with_client_identity(...)` and target mTLS
using `target_tls.with_client_identity(...)`. Neither identity is inherited by
the other session. A per-client `NetworkConfig` replaces the complete engine
policy, including both TLS roles. Clone the engine policy to change only routing.

## Basic authentication over a plaintext HTTP proxy

Use `ProxyAuthTransportPolicy::AllowPlaintext` only when the application
explicitly permits sending Basic credentials over an unencrypted connection.

```rust
use open_net::network::{ProxyAuthTransportPolicy, ProxyBasicAuth, ProxyConfig};
use open_net::NetError;

fn plaintext_proxy() -> Result<ProxyConfig, NetError> {
    ProxyConfig::http_connect_with_auth_policy(
        "http://127.0.0.1:8080",
        Some(ProxyBasicAuth::new("demo-user", "demo-password")?),
        ProxyAuthTransportPolicy::AllowPlaintext,
    )
}

fn main() -> Result<(), NetError> {
    let _proxy = plaintext_proxy()?;
    Ok(())
}
```

This opt-in transmits reversible Basic credentials without TLS protection on
the client-to-proxy connection. A `wss://` target does not protect the earlier
CONNECT exchange. The application owns this deployment decision; the SDK does
not infer permission from the proxy address. No exception is needed for an HTTP
proxy with `auth: None`.

## TLS boundaries and connection lifecycle

For an HTTPS proxy and WSS target, the client performs these steps.

1. Validate configuration, resolve the proxy and connect TCP.
2. Verify the proxy TLS certificate using the proxy URL's host and proxy roots.
3. Send and flush HTTP/1.1 CONNECT, including any proxy Basic credentials.
4. Verify target TLS inside the tunnel using the target URL's host and target roots.
5. Send the target WebSocket Upgrade request without `Proxy-Authorization`.

| Proxy / target | Client to proxy | Application data after the proxy |
| --- | --- | --- |
| HTTP / WS | Plaintext CONNECT and traffic | Plaintext |
| HTTP / WSS | Plaintext CONNECT with target TLS inside the tunnel | Target TLS |
| HTTPS / WS | Proxy TLS protects CONNECT and traffic | Plaintext |
| HTTPS / WSS | Encrypted CONNECT with target TLS inside the tunnel | Target TLS |

The proxy knows the CONNECT destination in every proxied mode. Proxy TLS does
not authenticate the target. Target TLS does not authenticate the proxy.
Each TLS role independently uses its explicit provider or the host's global
provider. A provider configured only in `NetworkConfig::with_tls` is not
implicitly reused for proxy TLS.

HTTPS proxies use HTTP/1.1 CONNECT. The SDK does not support HTTP/2 CONNECT or SOCKS.
All setup phases, including both TLS handshakes and flushing CONNECT, share
one connection deadline. Cancellation releases the connection and its
TLS layers. There is no automatic downgrade to an HTTP proxy or fallback to a
direct route.

## Errors and diagnostics

| Situation | Public error stage |
| --- | --- |
| Invalid configuration, including forbidden plaintext Basic | Configuration error (`InvalidConfig`) |
| Proxy TLS certificate or TLS protocol failure | `ErrorStage::ProxyTls` |
| CONNECT rejection or malformed CONNECT response | `ErrorStage::Proxy` |
| Target TLS certificate or TLS protocol failure | `ErrorStage::Tls` |

A CONNECT rejection exposes its HTTP status through
`NetError::http_status()`. For example, a 407 is `HandshakeRejected` at `Proxy`.
Proxy TLS error provenance is retained when an alert is observed during a later
CONNECT, target handshake, or established connection read/write operation.
Certificate and TLS protocol failures do not trigger automatic retries or
reconnection, even after connection setup. The configured retry policy applies
to ordinary transport interruptions and timeouts.

Include a fallback arm when matching the non-exhaustive `ErrorStage` enum.
Configuration `Debug` output redacts credentials and client private keys.
Use the structured error kind, stage and status when handling failures.

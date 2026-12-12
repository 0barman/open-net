#![cfg(feature = "tcp-client")]

#[path = "support/tcp.rs"]
mod tcp;

use open_net::error::{ErrorKind, ErrorStage};
use open_net::tcp::{TcpEndpoint, TcpHost};
use open_net::BoxError;
use std::{net::SocketAddr, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

#[test]
fn host_port_reports_route_without_scope_or_tls_identity() -> Result<(), BoxError> {
    let scoped = "[fe80::1%11]:42017";
    let socket = scoped.parse::<SocketAddr>()?;
    let route = (TcpHost::Ip(socket.ip()), socket.port());
    for (endpoint, expected) in [
        (
            TcpEndpoint::plain("chat.example:443"),
            (TcpHost::Name("chat.example"), 443),
        ),
        (
            TcpEndpoint::plain("127.0.0.1:80"),
            (TcpHost::Ip("127.0.0.1".parse()?), 80),
        ),
        (
            TcpEndpoint::plain("[::1]:443"),
            (TcpHost::Ip("::1".parse()?), 443),
        ),
        (TcpEndpoint::plain(scoped), route),
        (TcpEndpoint::from(socket), route),
        #[cfg(feature = "tcp-client-tls")]
        (TcpEndpoint::tls(scoped, "localhost"), route),
        #[cfg(feature = "tcp-client-tls")]
        (TcpEndpoint::tls_addr(socket, "localhost"), route),
    ] {
        let actual = endpoint.host_port()?;
        if actual != expected {
            return Err(format!("{endpoint:?} gave {actual:?}, expected {expected:?}").into());
        }
    }
    Ok(())
}

#[tokio::test]
async fn malformed_scoped_addresses_fail_at_request_build() -> Result<(), BoxError> {
    let net = tcp::engine()?;
    let client = net.create_tcp_client("invalid-scope").await?;
    for address in [
        "[::1%1:443",
        "[::1%]:443",
        "[::1%en0]:443",
        "[::1%4294967296]:443",
        "[::1%1]:0",
        "[::1%1]:65536",
    ] {
        for (entry, result) in [
            ("host_port", TcpEndpoint::plain(address).host_port().err()),
            ("connect", client.connect(address).await.err()),
        ] {
            let error = result.ok_or_else(|| format!("{entry} accepted {address}"))?;
            if error.kind() != ErrorKind::InvalidInput
                || error.context().stage != Some(ErrorStage::RequestBuild)
            {
                return Err(format!("{entry} rejected {address} with {error:?}").into());
            }
        }
    }
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn numeric_scope_text_and_socket_exchange_bytes() -> Result<(), BoxError> {
    let listener = TcpListener::bind("[::1]:0").await?;
    let address = format!("[::1%0]:{}", listener.local_addr()?.port());
    let socket = address.parse::<SocketAddr>()?;
    let net = tcp::engine()?;
    let client = net.create_tcp_client("scope").await?;
    for typed in [true, false] {
        timeout(Duration::from_secs(5), async {
            let mut stream = if typed {
                client
                    .connect_with(TcpEndpoint::from(socket), Default::default())
                    .await?
            } else {
                client.connect(&address).await?
            };
            let (mut peer, _) = listener.accept().await?;
            stream.write_u8(1).await?;
            if peer.read_u8().await? != 1 {
                return Err("unexpected request byte".into());
            }
            peer.write_u8(2).await?;
            if stream.read_u8().await? != 2 {
                return Err("unexpected response byte".into());
            }
            Ok::<_, BoxError>(())
        })
        .await??;
    }
    net.shutdown().await?;
    Ok(())
}

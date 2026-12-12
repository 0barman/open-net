#![cfg(feature = "tcp-client")]

#[path = "support/tcp.rs"]
mod tcp;

use open_net::{tcp::TcpClientConfig, BoxError};
use std::{io, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

#[tokio::test]
async fn destroy_wakes_only_the_named_clients_reader() -> Result<(), BoxError> {
    let net = tcp::engine()?;
    let client = TcpClientConfig::default().with_nodelay(false);
    let a = net
        .create_tcp_client_with_config("a", client.clone())
        .await?;
    let b = net.create_tcp_client_with_config("b", client).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();

    timeout(Duration::from_secs(5), async {
        let mut first = a.connect(&address).await?;
        let (_peer_a, _) = listener.accept().await?;
        let mut second = b.connect(&address).await?;
        let (mut peer_b, _) = listener.accept().await?;

        // Poll on a separate task so completing destroy cannot itself repoll the read.
        let (waiting, ready) = oneshot::channel();
        let reader = tokio::spawn(async move {
            let read = first.read_u8();
            tokio::pin!(read);
            if futures::poll!(&mut read).is_ready() {
                return Err("expected A's read to block");
            }
            waiting.send(()).map_err(|_| "reader lost its receiver")?;
            match read.await {
                Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => Ok(()),
                _ => Err("destroying A did not abort its pending read"),
            }
        });
        ready.await?;
        net.destroy_tcp_client("a").await?;
        reader.await??;

        second.write_u8(1).await?;
        if peer_b.read_u8().await? != 1 {
            return Err("client B could not send after A closed".into());
        }
        peer_b.write_u8(2).await?;
        if second.read_u8().await? != 2 {
            return Err("client B could not receive after A closed".into());
        }
        net.shutdown().await?;
        Ok::<_, BoxError>(())
    })
    .await?
}

#![cfg(feature = "tcp-client")]

#[path = "support/tcp.rs"]
mod tcp;

use open_net::{tcp::TcpAbortGuard, BoxError};
use std::{io, pin::pin, sync::Arc, task::Poll, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
    time::timeout,
};
use tokio_rustls::{
    rustls::{
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
        version::TLS12,
        ClientConfig, RootCertStore, ServerConfig,
    },
    TlsAcceptor, TlsConnector,
};

const LIMIT: Duration = Duration::from_secs(5);

// An independent task must actually be woken after its read returned Pending.
async fn abort_pending_read(
    mut reader: impl AsyncRead + Unpin + Send + 'static,
    guard: TcpAbortGuard,
) -> Result<(), BoxError> {
    let (blocked, wait) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut byte = [0];
        let mut read = pin!(reader.read(&mut byte));
        if let Poll::Ready(result) = futures::poll!(&mut read) {
            return result;
        }
        blocked.send(()).map_err(|_| io::ErrorKind::Interrupted)?;
        read.await
    });
    wait.await.map_err(|_| "read completed before abort")?;
    drop(guard);
    match task.await? {
        Err(err) if err.kind() == io::ErrorKind::ConnectionAborted => Ok(()),
        Err(err) => Err(format!("expected ConnectionAborted, got {err:?}").into()),
        Ok(n) => Err(format!("aborted read unexpectedly returned {n} bytes").into()),
    }
}

#[tokio::test]
async fn guard_preserves_half_close_and_interrupts_a_split_reader() -> Result<(), BoxError> {
    timeout(LIMIT, async {
        let net = tcp::engine()?;
        let client = net.create_tcp_client("plain").await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let stream = client.connect(addr.to_string()).await?;
        let (mut peer, _) = listener.accept().await?;
        drop(stream.abort_handle());
        let guard = stream.abort_handle().abort_on_drop();
        let (mut reader, mut writer) = tokio::io::split(stream);
        writer.shutdown().await?;
        if peer.read(&mut [0]).await? != 0 {
            return Err("expected EOF after write shutdown".into());
        }
        peer.write_u8(42).await?;
        if reader.read_u8().await? != 42 {
            return Err("missing final byte after write shutdown".into());
        }
        abort_pending_read(reader, guard).await?;

        let mut stream = client.connect(addr.to_string()).await?;
        let (_peer, _) = listener.accept().await?;
        let guard = stream.abort_handle().abort_on_drop();
        stream.abort_handle().abort();
        drop(guard);
        if !matches!(stream.read_u8().await, Err(e) if e.kind() == io::ErrorKind::ConnectionAborted)
        {
            return Err("repeated abort changed the read error".into());
        }
        net.shutdown().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn guard_works_across_external_tls_and_split() -> Result<(), BoxError> {
    let provider = Arc::new(rustls_openssl::default_provider());
    let cert = CertificateDer::from_pem_slice(include_bytes!("fixtures/network/server.pem"))?;
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("fixtures/network/server-key.pem"))?;
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&TLS12])?
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)?;
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_slice(include_bytes!(
        "../src/test_fixtures/network/ca.pem"
    ))?)?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&TLS12])?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let acceptor = TlsAcceptor::from(Arc::new(server));
    let connector = TlsConnector::from(Arc::new(client));

    timeout(LIMIT, async {
        let net = tcp::engine()?;
        let tcp = net.create_tcp_client("external-tls").await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        for abort in [false, true] {
            let raw = tcp.connect(listener.local_addr()?.to_string()).await?;
            let guard = raw.abort_handle().abort_on_drop();
            let (socket, _) = listener.accept().await?;
            let (stream, mut peer) = tokio::try_join!(
                connector.connect(ServerName::try_from("localhost")?, raw),
                acceptor.accept(socket)
            )?;
            let (reader, mut writer) = tokio::io::split(stream);
            if abort {
                drop(writer);
                abort_pending_read(reader, guard).await?;
            } else {
                writer.shutdown().await?;
                if peer.read(&mut [0]).await? != 0 {
                    return Err("expected EOF after TLS close_notify".into());
                }
            }
        }
        net.shutdown().await?;
        Ok(())
    })
    .await?
}

#![cfg(feature = "tcp-client")]

#[cfg(feature = "ws-client")]
#[path = "support/crypto_provider.rs"]
mod crypto_provider;

use open_net::error::{ErrorKind, ErrorStage};
use open_net::retry::{Backoff, RetrySchedule};
use open_net::tcp::{TcpClientConfig, TcpDialOptions, TcpEndpoint};
use open_net::OpenNet;
use std::io;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn typed_plain_endpoints_report_both_socket_addresses() -> TestResult {
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("typed-plain").await?;
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        let listener = TcpListener::bind(bind).await?;
        let address = listener.local_addr()?;
        let stream = timeout(
            LIMIT,
            client.connect_with(TcpEndpoint::from(address), TcpDialOptions::default()),
        )
        .await??;
        let (_, observed) = timeout(LIMIT, listener.accept()).await??;
        if stream.local_addr() != observed || stream.peer_addr() != address {
            return Err(format!(
                "expected local {observed}, peer {address}, got local {}, peer {}",
                stream.local_addr(),
                stream.peer_addr()
            )
            .into());
        }
    }
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn independent_streams_half_close_and_wake_on_abort() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("raw").await?;
    let first = client.connect(address.to_string()).await?;
    assert_eq!(first.peer_addr(), address);
    let (mut server_one, _) = listener.accept().await?;
    let mut second = client.connect(address.to_string()).await?;
    let (mut server_two, _) = listener.accept().await?;
    let abort = first.abort_handle();
    let (mut rd, mut wr) = tokio::io::split(first);

    wr.write_all(b"query").await?;
    wr.shutdown().await?;
    let mut sent = Vec::new();
    timeout(LIMIT, server_one.read_to_end(&mut sent)).await??;
    assert_eq!(sent, b"query");
    server_one.write_all(b"R").await?;
    assert_eq!(rd.read_u8().await?, b'R');

    let mut read = Box::pin(rd.read_u8());
    assert!(futures::poll!(&mut read).is_pending());
    abort.abort();
    abort.abort();
    assert_eq!(
        timeout(LIMIT, read).await?.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    second.write_all(b"S").await?;
    assert_eq!(server_two.read_u8().await?, b'S');

    net.destroy_tcp_client("raw").await?;
    assert_eq!(
        second.write_all(b"x").await.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    assert_eq!(timeout(LIMIT, server_two.read(&mut [0])).await??, 0);
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn dial_reports_last_refusal_and_rejects_invalid_inputs() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    drop(listener);
    let net = OpenNet::new()?;
    let config = TcpClientConfig::default().with_connect_timeout(Duration::ZERO);
    assert!(
        matches!(net.create_tcp_client_with_config("invalid", config).await,
        Err(e) if e.kind() == ErrorKind::InvalidConfig)
    );
    let client = net.create_tcp_client("retry").await?;
    for address in ["::1:123", "[not-ip]:7", "host", ":80", "example.com:0"] {
        assert_eq!(
            client.connect(address).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let options = TcpDialOptions::default().with_retry(
        RetrySchedule::builder()
            .max_attempts(2)
            .backoff(Backoff::constant(Duration::from_millis(2)))
            .build()?,
    );
    let error = client
        .connect_with(TcpEndpoint::plain(address.to_string()), options)
        .await
        .unwrap_err();
    assert_eq!(error.context().stage, Some(ErrorStage::Tcp));
    assert_eq!(error.io_kind(), Some(io::ErrorKind::ConnectionRefused));
    assert_eq!(
        error.retry_report().ok_or("missing retry report")?.attempts,
        2
    );
    net.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn dial_total_deadline_and_backoff_share_the_sdk_clock() -> TestResult {
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("clock").await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    drop(listener);
    // Move only the caller's clock. The SDK should reject a retry whose
    // backoff by itself exceeds the total dial budget.
    tokio::time::advance(Duration::from_secs(3600)).await;
    let options = TcpDialOptions::default()
        .with_total_timeout(Duration::from_secs(1))
        .with_retry(
            RetrySchedule::builder()
                .max_attempts(2)
                .backoff(Backoff::constant(Duration::from_secs(2)))
                .build()?,
        );
    let err = client
        .connect_with(TcpEndpoint::plain(address.to_string()), options)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DeadlineExceeded);
    assert_eq!(err.retry_report().unwrap().attempts(), 1);
    net.shutdown().await?;
    Ok(())
}

#[cfg(feature = "tcp-client-tls")]
mod tls {
    use super::*;
    use open_net::network::{RootCertificateMode, TlsConfig};
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    use tokio_rustls::TlsAcceptor;

    use std::{
        future::Future,
        sync::Arc,
        task::{Context, Wake, Waker},
    };
    use tokio::sync::Notify;

    struct DialReady(Notify);
    impl Wake for DialReady {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.notify_one();
        }
    }

    #[tokio::test]
    async fn shutdown_closes_completed_dial_before_caller_collects_it() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let net = OpenNet::new()?;
        let client = net
            .create_tcp_client_with_config("paused-caller", config()?)
            .await?;
        let mut result =
            Box::pin(client.connect_tls(listener.local_addr()?.to_string(), "localhost"));
        let signal = Arc::new(DialReady(Notify::new()));
        // The TLS server cannot finish the handshake until after this first poll. A oneshot wake certifies that the
        // completed result is waiting inside the receiver, still unpolled.
        {
            let waker = Waker::from(signal.clone());
            assert!(result
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending());
        }
        let (socket, _) = timeout(LIMIT, listener.accept()).await??;
        let mut peer = timeout(LIMIT, acceptor(rustls::DEFAULT_VERSIONS)?.accept(socket)).await??;
        timeout(LIMIT, signal.0.notified()).await?;
        net.destroy_tcp_client("paused-caller").await?;
        // Dropping a socket with unread TLS tickets may produce RST instead of FIN.
        match timeout(LIMIT, peer.get_mut().0.read(&mut [0])).await? {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("peer remained connected: {other:?}"),
        }
        let mut collected = result.await?;
        assert_eq!(
            collected.write_u8(1).await.unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
        net.shutdown().await?;
        Ok(())
    }

    fn acceptor(
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
        let cert = CertificateDer::from_pem_slice(include_bytes!("fixtures/network/server.pem"))?;
        let key = PrivateKeyDer::from_pem_slice(include_bytes!("fixtures/network/server-key.pem"))?;
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls_openssl::default_provider(),
        ))
        .with_protocol_versions(versions)?
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    fn config() -> Result<TcpClientConfig, open_net::NetError> {
        let tls = TlsConfig::default()
            .with_crypto_provider(Arc::new(rustls_openssl::default_provider()))
            .with_root_certificates(
                include_bytes!("../src/test_fixtures/network/ca.pem"),
                RootCertificateMode::Replace,
            )?;
        Ok(TcpClientConfig::default().with_tls_config(tls))
    }

    #[tokio::test]
    async fn typed_tls_uses_service_name_and_reports_local_address() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let accept = acceptor(rustls::DEFAULT_VERSIONS)?;
        let net = OpenNet::new()?;
        let client = net
            .create_tcp_client_with_config("typed-tls", config()?)
            .await?;
        for name in ["localhost", "unrelated.invalid"] {
            let connect = client.connect_with(
                TcpEndpoint::tls_addr(address, name),
                TcpDialOptions::default(),
            );
            let peer = async {
                let (socket, observed) = listener.accept().await?;
                Ok::<_, io::Error>((accept.accept(socket).await, observed))
            };
            let (dial, peer) = timeout(LIMIT, async { tokio::join!(connect, peer) }).await?;
            let (handshake, observed) = peer?;
            if name == "localhost" {
                let stream = dial?;
                let _peer = handshake?;
                if stream.local_addr() != observed || stream.peer_addr() != address {
                    return Err(format!(
                        "expected local {observed}, peer {address}, got local {}, peer {}",
                        stream.local_addr(),
                        stream.peer_addr()
                    )
                    .into());
                }
            } else if !matches!(dial, Err(error) if error.kind() == ErrorKind::Tls && error.context().stage == Some(ErrorStage::Tls))
            {
                return Err(
                    "typed TLS endpoint did not report the certificate name mismatch".into(),
                );
            }
        }
        net.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn verifies_service_identity_and_preserves_tls_failure() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let net = OpenNet::new()?;
        let client = net.create_tcp_client_with_config("tls", config()?).await?;
        // The first consumer also needs to interoperate with TLS 1.2-only peers.
        let accept = acceptor(&[&rustls::version::TLS12])?;
        let peer = tokio::spawn(async move {
            let mut stream = accept.accept(listener.accept().await?.0).await?;
            let value = stream.read_u8().await?;
            stream.write_u8(value).await?;
            stream.flush().await?;
            let _ = accept.accept(listener.accept().await?.0).await;
            io::Result::Ok(())
        });
        let mut stream = client.connect_tls(&address, "localhost").await?;
        stream.write_u8(71).await?;
        stream.flush().await?;
        assert_eq!(timeout(LIMIT, stream.read_u8()).await??, 71);
        let retry = RetrySchedule::builder().max_attempts(3).build()?;
        let error = client
            .connect_with(
                TcpEndpoint::tls(address, "unrelated.invalid"),
                TcpDialOptions::default().with_retry(retry),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Tls);
        assert_eq!(error.context().stage, Some(ErrorStage::Tls));
        assert_eq!(
            error
                .retry_report()
                .ok_or("missing TLS retry report")?
                .attempts,
            1
        );
        timeout(LIMIT, peer).await???;
        net.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn stalled_handshake_obeys_the_total_dial_deadline() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = TcpEndpoint::tls(listener.local_addr()?.to_string(), "localhost");
        let net = OpenNet::new()?;
        let client = net
            .create_tcp_client_with_config("deadline", config()?)
            .await?;
        let policy = TcpDialOptions::default().with_total_timeout(Duration::from_millis(300));
        let dial = client.connect_with(endpoint, policy);
        let (result, accepted) =
            timeout(LIMIT, async { tokio::join!(dial, listener.accept()) }).await?;
        let _socket = accepted?;
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DeadlineExceeded);
        assert_eq!(error.context().stage, Some(ErrorStage::Tls));
        assert_eq!(
            error
                .retry_report()
                .ok_or("missing TLS retry report")?
                .attempts,
            1
        );
        net.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn stalled_tls_handshake_is_cancelled_by_drop_and_client_destroy() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let net = OpenNet::new()?;
        let client = net
            .create_tcp_client_with_config("stalled", config()?)
            .await?;
        for destroy in [false, true] {
            let mut dial = Box::pin(client.connect_tls(&address, "localhost"));
            assert!(futures::poll!(&mut dial).is_pending());
            let (mut peer, _) = timeout(LIMIT, listener.accept()).await??;
            let _hello = timeout(LIMIT, peer.read_u8()).await??;
            if destroy {
                net.destroy_tcp_client("stalled").await?;
                assert_eq!(dial.await.unwrap_err().kind(), ErrorKind::Closed);
            } else {
                drop(dial);
            }
            timeout(LIMIT, tokio::io::copy(&mut peer, &mut tokio::io::sink())).await??;
        }
        net.shutdown().await?;
        Ok(())
    }
}

#[tokio::test]
async fn named_close_survives_panicking_and_reentrant_io_wakers() -> TestResult {
    use futures::FutureExt;
    use std::future::Future;
    use std::sync::{mpsc, Arc};
    use std::task::{Context, Wake, Waker};

    struct RunOnWake<F>(F);
    impl<F: Fn() + Send + Sync> Wake for RunOnWake<F> {
        fn wake(self: Arc<Self>) {
            (self.0)();
        }
    }

    let net = Arc::new(OpenNet::new()?);
    let client = net.create_tcp_client("executor-wakers").await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let mut first = client.connect(&address).await?;
    let (_first_peer, _) = listener.accept().await?;
    let mut second = client.connect(&address).await?;
    let (_second_peer, _) = listener.accept().await?;

    let (panicked, panic_seen) = mpsc::channel();
    let panic_waker = Waker::from(Arc::new(RunOnWake(move || {
        let _ = panicked.send(());
        panic!("test application executor waker");
    })));
    let mut first_read = Box::pin(first.read_u8());
    assert!(first_read
        .as_mut()
        .poll(&mut Context::from_waker(&panic_waker))
        .is_pending());

    let (published, received) = mpsc::channel();
    let callback_net = net.clone();
    let reentrant_waker = Waker::from(Arc::new(RunOnWake(move || {
        // Poll once instead of blocking: a regression produces a deterministic
        // None rather than deadlocking the test with its own retirement lease.
        let result = callback_net
            .shutdown()
            .now_or_never()
            .map(|r| r.map_err(|e| e.kind()));
        let _ = published.send(result);
    })));
    let mut second_read = Box::pin(second.read_u8());
    assert!(second_read
        .as_mut()
        .poll(&mut Context::from_waker(&reentrant_waker))
        .is_pending());

    timeout(LIMIT, net.destroy_tcp_client("executor-wakers")).await??;
    panic_seen.try_recv()?;
    assert_eq!(received.try_recv()?, Some(Err(ErrorKind::InvalidInput)));
    assert_eq!(
        first_read.await.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    assert_eq!(
        second_read.await.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    timeout(LIMIT, net.shutdown()).await??;
    Ok(())
}

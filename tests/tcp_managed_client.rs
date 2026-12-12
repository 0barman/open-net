//! End-to-end checks through the public API. All peers are in-process loopback sockets.
#![cfg(feature = "tcp-client")]

use open_net::{
    error::ErrorKind,
    tcp::{
        Priority, TcpEndpoint, TcpHandshakeCallback, TcpHandshakeIo, TcpHeartbeatConfig,
        TcpSessionOptions,
    },
    BoxError,
};
use std::{io, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

#[path = "support/tcp.rs"]
mod tcp;
use tcp::engine;

// One length byte followed by that many bytes; empty bodies are legal.
fn wire_length(buf: &[u8]) -> io::Result<Option<usize>> {
    Ok(buf.first().map(|len| 1 + usize::from(*len)))
}

// Exercise the exact public bound used by generic application adapters.
fn with_login<F>(options: TcpSessionOptions, login: F) -> TcpSessionOptions
where
    F: for<'a> TcpHandshakeCallback<'a> + Send + Sync + 'static,
{
    options.with_handshake(login)
}

#[tokio::test]
async fn handshake_and_business_share_buffer_and_heartbeat_ack_goes_to_probe(
) -> Result<(), BoxError> {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut hello = [0; 2];
            stream.read_exact(&mut hello).await?;
            assert_eq!(hello, [1, b'H']);
            // Handshake ACK, a zero-body business frame, and part of a binary frame.
            stream.write_all(&[1, b'A', 0, 3, 0]).await?;
            stream.write_all(&[128, 255]).await?;
            let mut ping = [0; 10];
            stream.read_exact(&mut ping).await?;
            assert_eq!(&ping[..2], &[9, b'P']);
            ping[1] = b'R';
            stream.write_all(&ping).await?;
            let mut data = [0; 3];
            stream.read_exact(&mut data).await?;
            assert_eq!(data, [2, b'O', b'K']);
            let mut end = [0; 1];
            assert_eq!(stream.read(&mut end).await?, 0);
            Ok::<(), io::Error>(())
        });
        let net = engine()?;
        let client = net.create_tcp_client("framed").await?;
        let options = with_login(
            TcpSessionOptions::default().with_max_frame_len(32),
            async |io: &mut TcpHandshakeIo| -> open_net::Result<()> {
                io.send_frame(vec![1, b'H'], Priority::High).await?;
                assert_eq!(io.recv_frame().await?, Some(vec![1, b'A']));
                Ok(())
            },
        );
        let mut session = client
            .start_session_with_framing(
                TcpEndpoint::plain(address.to_string()),
                options,
                wire_length,
            )
            .await?;
        let generation = session.wait_ready().await?;
        assert_eq!(session.recv_frame().await?, Some(vec![0]));
        assert_eq!(
            session.recv_frame_with_generation().await?,
            Some((generation, vec![3, 0, 128, 255]))
        );
        let heartbeat = session.start_heartbeat(
            TcpHeartbeatConfig::new(Duration::from_secs(60), |id: u64| {
                let mut wire = vec![9, b'P'];
                wire.extend(id.to_be_bytes());
                Ok(wire)
            })
            .with_response(Duration::from_secs(3), |id, wire: &[u8]| {
                wire.starts_with(&[9, b'R']) && wire[2..] == id.to_be_bytes()
            }),
        )?;
        heartbeat.set_interval(Duration::from_secs(90))?;
        heartbeat.defer_next(Duration::from_secs(120))?;
        heartbeat.send_now().await?;
        session
            .send_frame(vec![2, b'O', b'K'], Priority::Normal)
            .await?;
        heartbeat.stop();
        session.close().await?;
        net.shutdown().await?;
        peer.await??;
        Ok::<(), BoxError>(())
    })
    .await?
}

#[test]
fn names_are_scoped_and_destroyed_handles_cannot_reopen() -> Result<(), BoxError> {
    futures::executor::block_on(async {
        let net = engine()?;
        assert!(
            matches!(net.create_tcp_client(" ").await, Err(e) if e.kind()==ErrorKind::InvalidInput)
        );
        let old = net.create_tcp_client(" client ").await?;
        assert!(net.get_tcp_client("client").is_ok());
        assert!(
            matches!(net.create_tcp_client("client").await, Err(e) if e.kind()==ErrorKind::ClientAlreadyExists)
        );
        let other = net.create_tcp_client("other").await?;
        net.destroy_tcp_client("client").await?;
        assert!(
            matches!(net.get_tcp_client("client"), Err(e) if e.kind()==ErrorKind::ClientNotFound)
        );
        let replacement = net.create_tcp_client("client").await?;
        assert!(matches!(old.connect("127.0.0.1:1").await, Err(e) if e.kind()==ErrorKind::Closed));
        // Bad input reaches endpoint validation only on still-open clients.
        assert!(
            matches!(other.connect("invalid").await, Err(e) if e.kind()==ErrorKind::InvalidInput)
        );
        assert!(
            matches!(replacement.connect("invalid").await, Err(e) if e.kind()==ErrorKind::InvalidInput)
        );
        net.begin_shutdown();
        assert!(
            matches!(net.create_tcp_client("late").await, Err(e) if e.kind()==ErrorKind::Closed)
        );
        net.shutdown().await?;
        net.shutdown().await?;
        Ok(())
    })
}

#[tokio::test]
async fn disconnected_generation_is_unavailable_while_classifying_reconnect() -> Result<(), BoxError>
{
    use open_net::retry::{RetryDecision, RetrySchedule};
    use std::sync::{mpsc, Arc, Mutex};
    use tokio::sync::Notify;

    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let net = engine()?;
        let client = net.create_tcp_client("classify-outage").await?;
        let entered = Arc::new(Notify::new());
        let classify = entered.clone();
        let (resume, resumed) = mpsc::channel();
        let resumed = Mutex::new(resumed);
        let options = TcpSessionOptions::default()
            .with_reconnect(RetrySchedule::no_retry())
            .with_reconnect_classifier(move |_| {
                classify.notify_one();
                if resumed
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .is_ok()
                {
                    RetryDecision::Retry
                } else {
                    RetryDecision::Stop
                }
            });
        let session = client
            .start_session_with_framing(
                TcpEndpoint::plain(listener.local_addr()?.to_string()),
                options,
                wire_length,
            )
            .await?;
        let first_peer = listener.accept().await?.0;
        assert_eq!(session.wait_ready().await?, 1);
        drop(first_peer);
        entered.notified().await;

        let mut next_ready = std::pin::pin!(session.wait_ready());
        assert_eq!(session.subscribe_state().borrow().ready_generation(), None);
        assert!(futures::poll!(&mut next_ready).is_pending());
        assert_eq!(
            session
                .send_frame(vec![0], Priority::Normal)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::NotConnected
        );
        resume.send(())?;
        let _next_peer = listener.accept().await?.0;
        assert_eq!(next_ready.await?, 2);
        session.close().await?;
        net.shutdown().await.map_err(BoxError::from)
    })
    .await?
}

#[cfg(feature = "tcp-client-tls")]
#[tokio::test]
async fn session_close_retires_an_incomplete_tls_dial_before_publishing_closed(
) -> Result<(), BoxError> {
    use open_net::{network::TlsConfig, tcp::TcpClientConfig};
    use std::{
        future::Future,
        sync::{mpsc, Arc},
        task::{Context, Wake, Waker},
    };

    // Observe the peer from the SDK worker publishing Closed. A detached dial
    // cannot run a second time on the engine's single worker during this read.
    struct ObserveClose {
        peer: std::net::TcpStream,
        result: mpsc::Sender<io::Result<u64>>,
    }
    impl Wake for ObserveClose {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let result = io::copy(&mut &self.peer, &mut io::sink());
            let _ = self.result.send(result);
        }
    }

    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let net = engine()?;
        let options = TcpClientConfig::default().with_tls_config(
            TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
        );
        let client = net
            .create_tcp_client_with_config("session-tls-close", options)
            .await?;
        let session = client
            .start_session_with_framing(
                TcpEndpoint::tls(listener.local_addr()?.to_string(), "localhost"),
                TcpSessionOptions::default(),
                wire_length,
            )
            .await?;
        let (mut peer, _) = listener.accept().await?;
        // ClientHello has reached the peer; keep the handshake pending.
        assert_eq!(peer.read_u8().await?, 22);
        let peer = peer.into_std()?;
        peer.set_nonblocking(false)?;
        peer.set_read_timeout(Some(Duration::from_secs(2)))?;
        let (result, observed) = mpsc::channel();
        let waker = Waker::from(Arc::new(ObserveClose { peer, result }));
        let mut states = session.subscribe_state();
        let mut closed = std::pin::pin!(states.wait_for(|s| s.terminal_result().is_some()));
        assert!(closed
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        session.close().await?;
        match observed.recv_timeout(Duration::from_secs(4))? {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            Err(error) => return Err(BoxError::from(error)),
        }
        net.shutdown().await.map_err(BoxError::from)
    })
    .await?
}

#[tokio::test]
async fn immediate_admission_uses_the_session_runtime_from_a_plain_thread() -> Result<(), BoxError>
{
    use open_net::{
        retry::RetrySchedule,
        tcp::{ReplaySafety, TcpSendOptions},
    };
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let net = engine()?;
        let client = net.create_tcp_client("immediate-thread").await?;
        let session = client
            .start_session_with_framing(
                TcpEndpoint::from(listener.local_addr()?),
                TcpSessionOptions::default(),
                wire_length,
            )
            .await?;
        let (mut stream, _) = listener.accept().await?;
        let generation = session.wait_ready().await?;
        let tx = session.sender();
        let retry = RetrySchedule::builder().max_attempts(2).build()?;
        let options = TcpSendOptions::new(Priority::High)
            .with_retry(retry, ReplaySafety::UnsentOnly)
            .with_timeout(Duration::from_secs(3));
        // No caller-side Tokio context, task or polling of the receipt is needed
        // to advance the write. An invalid generation must reject before returning.
        let receipt = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            let wire = vec![2, b'O', b'K'];
            let ptr = wire.as_ptr();
            let rejected = tx
                .try_enqueue_frame_with(wire, options.clone().with_generation(generation + 1))
                .err()
                .expect("stale generation accepted");
            let (wire, err) = rejected.into_parts();
            assert_eq!(wire.as_ptr(), ptr);
            assert_eq!(err.kind(), ErrorKind::NotConnected);
            tx.try_enqueue_frame_with(wire, options)
                .map_err(|e| e.into_error())
        })
        .join()
        .expect("submission thread panicked")?;
        let mut observed = [0; 3];
        stream.read_exact(&mut observed).await?;
        assert_eq!(&observed, b"\x02OK");
        session.close().await?;
        net.shutdown().await?;
        receipt.written().await?;
        receipt.written().await?;
        assert_eq!(
            stream.read_u8().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        Ok::<(), BoxError>(())
    })
    .await?
}

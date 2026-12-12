//! Public heartbeat ownership and admission deadlines.
#![cfg(feature = "tcp-client")]

use open_net::{
    error::ErrorKind,
    retry::RetrySchedule,
    tcp::{
        Priority, TcpEndpoint, TcpHandshakeIo, TcpHeartbeatConfig, TcpHeartbeatHandle,
        TcpSessionOptions, TcpSessionState,
    },
    BoxError, OpenNet, OpenNetConfig,
};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Semaphore,
    time::timeout,
};

struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("heartbeat callback capture dropped");
    }
}

fn engine() -> open_net::Result<OpenNet> {
    let config = OpenNetConfig::default().with_runtime_worker_threads(1);
    #[cfg(feature = "ws-client")]
    let config = config.with_network_config(
        open_net::network::NetworkConfig::default().with_tls(
            open_net::network::TlsConfig::default()
                .with_crypto_provider(Arc::new(rustls_openssl::default_provider())),
        ),
    );
    OpenNet::new_with_config(config)
}

#[tokio::test]
async fn stopping_or_dropping_the_handle_releases_callbacks_owning_the_session(
) -> Result<(), BoxError> {
    let net = engine()?;
    let client = net.create_tcp_client("heartbeat-owner").await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    for explicit_stop in [true, false] {
        let session = Arc::new(
            client
                .start_session_with_framing(
                    TcpEndpoint::plain(listener.local_addr()?.to_string()),
                    TcpSessionOptions::default(),
                    |_| Ok(Some(1)),
                )
                .await?,
        );
        session.wait_ready().await?;
        let (mut socket, _) = listener.accept().await?;
        let weak = Arc::downgrade(&session);
        let factory_owner = session.clone();
        let matcher_owner = session.clone();
        let hb = session.start_heartbeat(
            TcpHeartbeatConfig::new(Duration::from_secs(600), move |_| {
                let _ = factory_owner.sender();
                Ok(vec![1])
            })
            .with_response(Duration::from_secs(2), move |_, _| {
                let _ = matcher_owner.sender();
                true
            }),
        )?;
        drop(session);
        if explicit_stop {
            hb.stop();
            assert!(
                weak.upgrade().is_none(),
                "a stopped handle retained the session"
            );
        }
        drop(hb);
        assert!(
            weak.upgrade().is_none(),
            "a dropped handle retained the session"
        );
        assert_eq!(
            timeout(Duration::from_secs(3), socket.read(&mut [0])).await??,
            0
        );
    }
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn close_publishes_closed_when_a_heartbeat_callback_panics_on_drop() -> Result<(), BoxError> {
    struct ObserveMatcherDrop(std::sync::mpsc::Sender<bool>);
    impl Drop for ObserveMatcherDrop {
        fn drop(&mut self) {
            let _ = self.0.send(std::thread::panicking());
        }
    }

    let net = engine()?;
    let client = net.create_tcp_client("heartbeat-drop-panic").await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let session = client
        .start_session_with_framing(
            TcpEndpoint::plain(listener.local_addr()?.to_string()),
            TcpSessionOptions::default(),
            |_| Ok(Some(1)),
        )
        .await?;
    session.wait_ready().await?;
    let capture = Arc::new(PanicOnDrop);
    let released = Arc::downgrade(&capture);
    let (report, unwinding) = std::sync::mpsc::channel();
    let observer = ObserveMatcherDrop(report);
    let heartbeat = session.start_heartbeat(
        TcpHeartbeatConfig::new(Duration::from_secs(600), move |_| {
            let _ = &capture;
            Ok(vec![1])
        })
        .with_response(Duration::from_secs(2), move |_, _| {
            let _ = &observer;
            false
        }),
    )?;
    let states = session.subscribe_state();
    timeout(Duration::from_secs(3), session.close()).await??;
    assert!(matches!(*states.borrow(), TcpSessionState::Closed));
    assert!(released.upgrade().is_none());
    assert!(!unwinding.try_recv()?);
    drop(heartbeat);
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn matcher_can_stop_heartbeat_and_panic_on_final_release() -> Result<(), BoxError> {
    let net = engine()?;
    let client = net.create_tcp_client("heartbeat-active-drop").await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let mut session = client
        .start_session_with_framing(
            TcpEndpoint::plain(listener.local_addr()?.to_string()),
            TcpSessionOptions::default(),
            |_| Ok(Some(1)),
        )
        .await?;
    session.wait_ready().await?;
    let (mut peer, _) = listener.accept().await?;
    let handle = Arc::new(OnceLock::<TcpHeartbeatHandle>::new());
    let stop = Arc::downgrade(&handle);
    let capture = PanicOnDrop;
    let heartbeat = session.start_heartbeat(
        TcpHeartbeatConfig::new(Duration::from_secs(600), |_| Ok(vec![1])).with_response(
            Duration::from_secs(3),
            move |_, _| {
                let _ = &capture;
                stop.upgrade().unwrap().get().unwrap().stop();
                false
            },
        ),
    )?;
    assert!(handle.set(heartbeat).is_ok());
    timeout(Duration::from_secs(3), async {
        let (probe, business) = tokio::join!(handle.get().unwrap().send_now(), async {
            assert_eq!(peer.read_u8().await?, 1);
            peer.write_u8(2).await
        });
        business?;
        assert_eq!(probe.unwrap_err().kind(), ErrorKind::Cancelled);
        assert_eq!(session.recv_frame().await?, Some(vec![2]));
        session.close().await?;
        Ok::<_, BoxError>(())
    })
    .await??;
    net.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn send_now_expires_during_login_and_does_not_send_a_stale_probe_after_ready(
) -> Result<(), BoxError> {
    let net = engine()?;
    let client = net.create_tcp_client("heartbeat-login").await?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let login = Arc::new(Semaphore::new(0));
    let gate = login.clone();
    let options = TcpSessionOptions::default()
        .with_reconnect(RetrySchedule::no_retry())
        .with_handshake(async move |_io: &mut TcpHandshakeIo| {
            gate.acquire().await.unwrap().forget();
            Ok(())
        });
    let session = client
        .start_session_with_framing(
            TcpEndpoint::plain(listener.local_addr()?.to_string()),
            options,
            |_| Ok(Some(1)),
        )
        .await?;
    let hb = Arc::new(
        session.start_heartbeat(
            TcpHeartbeatConfig::new(Duration::from_secs(600), |_| Ok(vec![1]))
                .with_send_timeout(Duration::from_millis(30)),
        )?,
    );
    // Exercise both the initial login and the next login after a ready socket is lost.
    for generation in 1..=2 {
        let (mut socket, _) = timeout(Duration::from_secs(3), listener.accept()).await??;
        // Drive the public future from a plain executor; it must use the SDK's timer.
        let (done, outcome) = tokio::sync::oneshot::channel();
        let control = hb.clone();
        let caller = std::thread::spawn(move || {
            let _ = done.send(futures::executor::block_on(control.send_now()));
        });
        let failure = timeout(Duration::from_secs(2), outcome)
            .await??
            .unwrap_err();
        caller.join().unwrap();
        assert_eq!(failure.kind(), ErrorKind::TimedOut);
        login.add_permits(1);
        assert_eq!(session.wait_ready().await?, generation);
        session.send_frame(vec![2], Priority::Normal).await?;
        assert_eq!(timeout(Duration::from_secs(3), socket.read_u8()).await??, 2);
        if generation == 2 {
            session.close().await?;
            let mut late = Vec::new();
            timeout(Duration::from_secs(3), socket.read_to_end(&mut late)).await??;
            assert!(late.is_empty());
        }
    }
    net.shutdown().await?;
    Ok(())
}

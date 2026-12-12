#![cfg(test)]

use super::framing::Frames;
use super::*;
use crate::retry::RetrySchedule;
use crate::tcp::{Priority, TcpHandshakeIo};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

// The length byte is part of the application's wire frame.
fn first_byte(wire: &[u8]) -> io::Result<Option<usize>> {
    Ok(wire.first().map(|byte| usize::from(*byte)))
}

#[tokio::test]
async fn framing_retains_declared_length_and_yields_each_complete_frame() -> TestResult {
    let declarations = Arc::new(AtomicUsize::new(0));
    let count = declarations.clone();
    let mut frames = Frames::new(
        Arc::new(move |bytes| {
            count.fetch_add(1, Ordering::Relaxed);
            first_byte(bytes)
        }),
        3,
    );
    let (mut source, mut input) = tokio::io::duplex(16);
    source.write_all(&[3]).await?;
    // Polling until Pending must preserve the declaration on resumption.
    {
        let read = frames.next(&mut input);
        tokio::pin!(read);
        tokio::select! {
            biased;
            _ = &mut read => panic!("incomplete frame was delivered"),
            () = std::future::ready(()) => {}
        }
        source.write_all(&[2, 4, 1, 2, 8]).await?;
        assert_eq!(read.await?, Some(vec![3, 2, 4]));
    }
    assert_eq!(frames.next(&mut input).await?, Some(vec![1]));
    assert_eq!(frames.next(&mut input).await?, Some(vec![2, 8]));
    assert_eq!(declarations.load(Ordering::Relaxed), 3);
    drop(source);
    assert_eq!(frames.next(&mut input).await?, None);
    Ok(())
}

#[tokio::test]
async fn framing_rejects_zero_oversize_unbounded_and_residual_data() {
    for (wire, kind) in [
        (&[0][..], ErrorKind::Protocol),
        (&[4][..], ErrorKind::ItemTooLarge),
        (&[3, 9][..], ErrorKind::Io),
    ] {
        let mut frames = Frames::new(Arc::new(first_byte), 3);
        let mut input = wire;
        let err = frames.next(&mut input).await.unwrap_err();
        assert_eq!(err.kind(), kind);
        if kind == ErrorKind::Io {
            assert_eq!(err.io_kind(), Some(io::ErrorKind::UnexpectedEof));
        }
    }
    let mut frames = Frames::new(Arc::new(|_| Ok(None)), 2);
    let mut input = &[1, 2][..];
    assert_eq!(
        frames.next(&mut input).await.unwrap_err().kind(),
        ErrorKind::ItemTooLarge
    );
}

#[tokio::test(flavor = "current_thread")]
async fn application_login_preserves_read_ahead_and_generations() -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listen = TcpListener::bind("127.0.0.1:0").await?;
        let address = listen.local_addr()?.to_string();
        let peer = tokio::spawn(async move {
            for sequence in [1, 2] {
                let (mut socket, _) = listen.accept().await?;
                let mut login = [0; 2];
                socket.read_exact(&mut login).await?;
                assert_eq!(login, [2, b'?']);
                // Two complete frames in one write, only the first is the login response.
                socket.write_all(&[2, b'!', 2, sequence]).await?;
                let mut ready = [0; 2];
                socket.read_exact(&mut ready).await?;
                assert_eq!(ready, [2, sequence]);
                if sequence == 2 {
                    let mut eof = [0; 1];
                    assert_eq!(socket.read(&mut eof).await?, 0);
                }
            }
            Ok::<(), io::Error>(())
        });
        let client = TcpClient::new(Default::default(), Handle::current());
        let credential = Arc::new(vec![2, b'?']);
        let config = TcpSessionOptions::default()
            .with_reconnect(RetrySchedule::builder().max_attempts(2).build()?)
            .with_handshake(async move |io: &mut TcpHandshakeIo| {
                io.send_frame((*credential).clone(), Priority::High).await?;
                assert_eq!(io.recv_frame().await?, Some(vec![2, b'!']));
                Ok(())
            });
        let mut session = client
            .start_session_with_framing(TcpEndpoint::plain(address), config, first_byte)
            .await?;
        for expected in [1u8, 2] {
            let (generation, wire) = session
                .recv_frame_with_generation()
                .await?
                .ok_or_else(|| io::Error::other("missing frame"))?;
            assert_eq!(generation, u64::from(expected));
            assert_eq!(wire, vec![2, expected]);
            session.send_frame(wire, Priority::Normal).await?;
        }
        session.close().await?;
        peer.await??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

#[tokio::test]
async fn inbox_overflow_preserves_pending_frames_and_is_terminal() -> TestResult {
    // Each branch keeps the peer open until the session publishes its own terminal error.
    let defaults = TcpSessionOptions::default();
    for (options, wire, queued_tags, kind) in [
        (
            defaults.clone().with_receive_queue_capacity(1),
            &[2, b'a', 2, b'b'][..],
            b"a".as_slice(),
            ErrorKind::QueueFull,
        ),
        (
            defaults
                .clone()
                .with_receive_queue_limits(1, 4)
                .with_receive_queue_capacity(3),
            &[2, b'a', 2, b'b', 1],
            b"ab",
            ErrorKind::QueueFull,
        ),
        (
            defaults
                .clone()
                .with_receive_queue_capacity(1)
                .with_receive_queue_limits(2, 8),
            &[2, b'a', 2, b'b', 1],
            b"ab",
            ErrorKind::QueueFull,
        ),
        (
            defaults.clone().with_receive_queue_limits(1, 2),
            &[2, b'a', 3, b'b', b'c'],
            b"a",
            ErrorKind::ItemTooLarge,
        ),
        (
            defaults.with_receive_queue_limits(1, 0),
            &[2, b'a'],
            b"",
            ErrorKind::ItemTooLarge,
        ),
    ] {
        check_inbox_overflow(options, wire, queued_tags, kind).await?;
    }
    Ok(())
}

async fn check_inbox_overflow(
    options: TcpSessionOptions,
    wire: &'static [u8],
    queued_tags: &[u8],
    kind: ErrorKind,
) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listen = TcpListener::bind("127.0.0.1:0").await?;
        let address = listen.local_addr()?.to_string();
        let (release, released) = oneshot::channel::<()>();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listen.accept().await?;
            socket.write_all(wire).await?;
            let _ = released.await;
            Ok::<(), io::Error>(())
        });
        let client = TcpClient::new(Default::default(), Handle::current());
        let options = options.with_reconnect(RetrySchedule::builder().max_attempts(2).build()?);
        let mut session = client
            .start_session_with_framing(TcpEndpoint::plain(address), options, first_byte)
            .await?;
        let mut states = session.subscribe_state();
        let state_error = states
            .wait_for(|s| s.terminal_result().is_some())
            .await?
            .terminal_result()
            .and_then(|result| result.err())
            .ok_or("expected inbox overflow to fail the session")?;
        for &tag in queued_tags {
            if session.recv_frame().await?.as_deref() != Some(&[2, tag]) {
                return Err(format!("wrong frame order while draining {queued_tags:?}").into());
            }
        }
        let receive_error = session
            .recv_frame()
            .await
            .err()
            .ok_or("expected terminal receive error")?;
        for error in [state_error, receive_error] {
            if error.kind() != kind
                || error.context().stage != Some(crate::error::ErrorStage::Receive)
            {
                return Err(format!("expected {kind:?}/Receive, got {error:?}").into());
            }
        }
        drop(release);
        peer.await??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

#[tokio::test]
async fn both_receive_methods_release_bytes_as_soon_as_the_frame_is_taken() -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            for tag in [b'a', b'b', b'c'] {
                socket.write_all(&[2, tag]).await?;
                let mut echoed = [0; 2];
                socket.read_exact(&mut echoed).await?;
                if echoed != [2, tag] {
                    return Err(io::Error::other("wrong echo from client"));
                }
            }
            Ok(())
        });
        let client = TcpClient::new(Default::default(), Handle::current());
        let mut session = client
            .start_session_with_framing(
                TcpEndpoint::plain(address),
                TcpSessionOptions::default().with_receive_queue_limits(2, 2),
                first_byte,
            )
            .await?;
        let generation = session.wait_ready().await?;
        let first = session.recv_frame().await?.ok_or("missing first frame")?;
        session.send_frame(first.clone(), Priority::Normal).await?;
        let (received_generation, second) = session
            .recv_frame_with_generation()
            .await?
            .ok_or("missing second frame")?;
        if received_generation != generation {
            return Err("wrong frame generation".into());
        }
        session.send_frame(second.clone(), Priority::Normal).await?;
        let third = session.recv_frame().await?.ok_or("missing third frame")?;
        if first != [2, b'a'] || second != [2, b'b'] || third != [2, b'c'] {
            return Err("received incorrect wire frames".into());
        }
        session.send_frame(third, Priority::Normal).await?;
        peer.await??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

#[tokio::test]
async fn each_outage_gets_a_fresh_complete_attempt_budget() -> TestResult {
    for budget in [1u32, 3] {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listen = TcpListener::bind("127.0.0.1:0").await?;
            let address = listen.local_addr()?.to_string();
            let peer = tokio::spawn(async move {
                for _ in 0..=budget {
                    let (socket, _) = listen.accept().await?;
                    drop(socket);
                }
                Ok::<(), io::Error>(())
            });
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            let options = TcpSessionOptions::default()
                .with_reconnect(RetrySchedule::builder().max_attempts(budget).build()?)
                .with_handshake(async move |_: &mut TcpHandshakeIo| {
                    if observed.fetch_add(1, Ordering::Relaxed) == 0 {
                        Ok(())
                    } else {
                        Err(
                            io::Error::new(io::ErrorKind::UnexpectedEof, "login interrupted")
                                .into(),
                        )
                    }
                });
            let client = TcpClient::new(Default::default(), Handle::current());
            let mut session = client
                .start_session_with_framing(TcpEndpoint::plain(address), options, first_byte)
                .await?;
            let error = session.recv_frame().await.unwrap_err();
            assert_eq!(error.io_kind(), Some(io::ErrorKind::UnexpectedEof));
            assert_eq!(calls.load(Ordering::Relaxed), 1 + budget as usize);
            peer.await??;
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn wait_ready_rechecks_admission_when_the_writer_fails_first() -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        let listen = TcpListener::bind("127.0.0.1:0").await?;
        let client = TcpClient::new(Default::default(), Handle::current());
        let session = client
            .start_session_with_framing(
                TcpEndpoint::plain(listen.local_addr()?.to_string()),
                TcpSessionOptions::default(),
                first_byte,
            )
            .await?;
        let (_peer, _) = listen.accept().await?;
        let generation = session.wait_ready().await?;
        // Reproduce the window between the writer revoking admission on an
        // I/O error and the supervisor receiving that worker's exit.
        session.sender().disconnected(generation);
        assert_eq!(
            session.subscribe_state().borrow().ready_generation(),
            Some(generation)
        );
        assert!(futures::poll!(std::pin::pin!(session.wait_ready())).is_pending());
        session.close().await?;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

#[tokio::test]
async fn shutting_down_a_client_retires_an_unfinished_handshake() -> TestResult {
    struct InLogin(Arc<AtomicUsize>);
    impl Drop for InLogin {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Release);
        }
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        let listen = TcpListener::bind("127.0.0.1:0").await?;
        let client = TcpClient::new(Default::default(), Handle::current());
        let entered = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(AtomicUsize::new(0));
        let started = entered.clone();
        let completed = finished.clone();
        let options =
            TcpSessionOptions::default().with_handshake(async move |_: &mut TcpHandshakeIo| {
                let _login = InLogin(completed.clone());
                started.notify_one();
                std::future::pending().await
            });
        let session = client
            .start_session_with_framing(
                TcpEndpoint::plain(listen.local_addr()?.to_string()),
                options,
                first_byte,
            )
            .await?;
        let (mut peer, _) = listen.accept().await?;
        entered.notified().await;
        client.begin_close();
        client.wait_closed().await;
        assert_eq!(finished.load(Ordering::Acquire), 1);
        assert_eq!(
            session.wait_ready().await.unwrap_err().kind(),
            ErrorKind::Closed
        );
        let mut byte = [0u8; 1];
        assert_eq!(peer.read(&mut byte).await?, 0);
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

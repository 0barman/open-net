#![cfg(test)]

use super::*;
use crate::tcp::TcpChunkOptions;
use tokio::io::{AsyncRead, ReadBuf};

fn options() -> TcpChunkOptions {
    TcpChunkOptions::new(Priority::Low).with_chunk_size(2)
}

fn encode(_: u64, data: &[u8]) -> io::Result<Vec<u8>> {
    Ok(data.to_vec())
}

struct BrokenSource;

impl AsyncRead for BrokenSource {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()))
    }
}

#[tokio::test]
async fn invalid_options_and_stale_generation_fail_before_reading() {
    let tx = sender(4, 1, 4);
    for (opts, field) in [
        (options().with_chunk_size(0), "tcp.chunk.size"),
        (options().with_chunk_size(usize::MAX), "tcp.chunk.size"),
        (options().with_timeout(Duration::ZERO), "tcp.chunk.timeout"),
        (options().with_timeout(Duration::MAX), "tcp.chunk.timeout"),
        (options().with_pacing(Duration::MAX), "tcp.chunk.pacing"),
    ] {
        let err = tx
            .send_chunked_with(BrokenSource, opts, encode)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidConfig);
        assert_eq!(err.config_error().unwrap().field(), field);
    }
    let err = tx
        .send_chunked_with(BrokenSource, options().with_generation(2), encode)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotConnected);
}

#[tokio::test]
async fn eof_source_and_encoder_failures_never_admit_a_frame() {
    let tx = sender(3, 1, 2);
    let count = tx
        .send_chunked_with(tokio::io::empty(), options(), |_, _| unreachable!())
        .await
        .unwrap();
    assert_eq!(count, 0);
    let err = tx
        .send_chunked_with(BrokenSource, options(), encode)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Io);
    assert_eq!(err.io_kind(), Some(io::ErrorKind::UnexpectedEof));
    assert_eq!(err.context().stage, Some(ErrorStage::Provider));

    let input = &b"x"[..];
    for (kind, stage) in [
        (ErrorKind::CallbackPanicked, ErrorStage::RequestBuild),
        (ErrorKind::ProviderFailed, ErrorStage::RequestBuild),
        (ErrorKind::InvalidInput, ErrorStage::Admission),
        (ErrorKind::ItemTooLarge, ErrorStage::Admission),
    ] {
        let err = tx
            .send_chunked_with(input, options(), |_, _| match kind {
                ErrorKind::CallbackPanicked => panic!("encoder failed"),
                ErrorKind::ProviderFailed => Err(io::ErrorKind::InvalidData.into()),
                ErrorKind::InvalidInput => Ok(vec![]),
                _ => Ok(vec![0; 3]), // Fits the frame limit, exceeds the byte budget.
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), kind);
        assert_eq!(err.context().stage, Some(stage));
    }
    let mut wire = Vec::new();
    admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
    assert!(wire.is_empty());
    tx.try_enqueue_frame_with(vec![1, 2], TcpSendOptions::new(Priority::Normal))
        .unwrap();
}

// This checks real cross-thread notifications. An auto-advancing clock can
// expire the timeout before an external executor gets a scheduling turn.
#[tokio::test]
async fn full_queue_wakes_chunk_sender_without_reencoding_or_reading_ahead() {
    for (max_frame, max_bytes) in [(2, 8), (8, 2)] {
        let tx = sender(max_frame, 1, max_bytes);
        let first = tx
            .try_enqueue_frame_with(vec![b'!'], TcpSendOptions::new(Priority::Normal))
            .unwrap();
        let mut offsets = Vec::new();
        // Even a very large requested read is capped by both session limits.
        let opts = options()
            .with_chunk_size(isize::MAX as usize)
            .with_timeout(Duration::from_secs(1));
        let mut input = &b"abcde"[..];
        let mut send = Box::pin(tx.send_chunked_with(&mut input, opts, |offset, data| {
            offsets.push((offset, data.len()));
            encode(offset, data)
        }));
        admit(send.as_mut());
        let mut wire = Vec::new();
        let sent = tokio::select! {
            biased;
            sent = send => sent.unwrap(),
            done = tx.write_loop(1, &mut wire) => panic!("unexpected exit: {done:?}"),
        };
        first.written().await.unwrap();
        assert_eq!(offsets, [(0, 2), (2, 2), (4, 1)]);
        assert_eq!(sent, 5);
        assert_eq!(wire, b"!abcde");
    }
}

#[tokio::test(start_paused = true)]
async fn read_capacity_and_queued_frame_share_the_transfer_deadline() {
    let opts = options().with_timeout(Duration::from_millis(10));
    let tx = sender(2, 1, 2);
    let (source, _idle) = duplex(1);
    let err = tx
        .send_chunked_with(source, opts.clone(), encode)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TimedOut);
    let first = tx
        .try_enqueue_frame_with(vec![9], TcpSendOptions::new(Priority::High))
        .unwrap();
    for full in [true, false] {
        let err = tx
            .send_chunked_with(&b"ab"[..], opts.clone(), encode)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(err.context().stage, Some(ErrorStage::Write));
        let mut wire = Vec::new();
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        assert_eq!(wire.as_slice(), if full { &[9][..] } else { &[] });
    }
    first.written().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn pacing_never_resets_the_deadline_or_delays_eof() {
    for (input, expected, elapsed) in [("ab", Ok(2), 60), ("abc", Err(ErrorKind::TimedOut), 100)] {
        let tx = sender(1, 1, 1);
        let mut wire = Vec::new();
        let opts = options()
            .with_chunk_size(1)
            .with_pacing(Duration::from_millis(60))
            .with_timeout(Duration::from_millis(100));
        let start = Instant::now();
        // Drive both futures at explicit instants. A notifier thread does
        // not participate in Tokio's paused-clock auto-advance.
        let mut send = Box::pin(tx.send_chunked_with(input.as_bytes(), opts, encode));
        admit(send.as_mut());
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        assert_eq!(wire, b"a");
        admit(send.as_mut());
        tokio::time::advance(Duration::from_millis(59)).await;
        admit(send.as_mut());
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        assert_eq!(wire, b"a");
        tokio::time::advance(Duration::from_millis(1)).await;
        admit(send.as_mut());
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        if input.len() > 2 {
            admit(send.as_mut());
            tokio::time::advance(Duration::from_millis(40)).await;
        }
        let result = send
            .now_or_never()
            .expect("EOF or deadline should finish the send");
        assert_eq!(result.map_err(|e| e.kind()), expected);
        assert_eq!(start.elapsed(), Duration::from_millis(elapsed));
        assert_eq!(wire, b"ab");
    }
}

#[tokio::test]
async fn closing_or_switching_generation_interrupts_pending_source_after_flush() {
    for close in [false, true] {
        let tx = sender(2, 1, 2);
        let (mut producer, reader) = duplex(2);
        producer.write_all(b"ab").await.unwrap();
        let mut send = Box::pin(tx.send_chunked_with(reader, options(), encode));
        admit(send.as_mut());
        let mut wire = Vec::new();
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        assert_eq!(wire, b"ab");
        admit(send.as_mut()); // Waiting for input with no queue entry to fail.
        if close {
            tx.close(write_error(ErrorKind::Closed));
        } else {
            tx.disconnected(1);
            tx.ready(2);
        }
        let err = send
            .now_or_never()
            .expect("reader still waiting")
            .unwrap_err();
        assert_eq!(
            err.kind(),
            if close {
                ErrorKind::Closed
            } else {
                ErrorKind::NotConnected
            }
        );
        if !close {
            assert_only_marker_on_recovery(&tx, b"ok");
        }
    }
}

#[tokio::test]
async fn cancellation_only_allows_an_already_claimed_chunk_to_finish() {
    for claimed in [false, true] {
        let tx = sender(2, 1, 2);
        let mut input = &b"abcd"[..];
        let mut send = Box::pin(tx.send_chunked_with(&mut input, options(), encode));
        admit(send.as_mut());
        let (mut writer, mut peer) = duplex(1);
        let mut driver = Box::pin(tx.write_loop(1, &mut writer));
        if claimed {
            admit(driver.as_mut());
        }
        drop(send);
        assert_eq!(input, b"cd");
        if claimed {
            assert_eq!(peer.read_u8().await.unwrap(), b'a');
            admit(driver.as_mut());
            assert_eq!(peer.read_u8().await.unwrap(), b'b');
        }
        let receipt = tx
            .try_enqueue_frame_with(vec![b'!'], TcpSendOptions::new(Priority::Low))
            .unwrap();
        admit(driver.as_mut());
        receipt.written().now_or_never().unwrap().unwrap();
        assert_eq!(peer.read_u8().await.unwrap(), b'!');
    }
}

#[tokio::test(start_paused = true)]
async fn partial_chunk_deadline_is_uncertain_and_never_resumes_on_recovery() {
    let tx = sender(2, 1, 2);
    let (mut writer, mut peer) = duplex(1);
    let opts = options().with_timeout(Duration::from_millis(10));
    let (sent, written) = tokio::join!(
        tx.send_chunked_with(&b"abcd"[..], opts, encode),
        tx.write_loop(1, &mut writer)
    );
    assert_eq!(written.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(peer.read_u8().await.unwrap(), b'a');
    assert_only_marker_on_recovery(&tx, b"ok");
}

#[tokio::test]
async fn every_chunk_competes_with_immediate_frames_at_its_selected_priority() {
    let tx = sender(1, 4, 4);
    let stream = |bytes: &'static [u8], priority| {
        Box::pin(tx.send_chunked_with(
            bytes,
            TcpChunkOptions::new(priority).with_chunk_size(1),
            encode,
        ))
    };
    let mut low = stream(b"lL", Priority::Low);
    let mut normal = stream(b"nN", Priority::Normal);
    let mut high = stream(b"hH", Priority::High);
    let mut wire = Vec::new();
    for marker in [b'1', b'2'] {
        // Each rotation starts at High after consuming the previous Low.
        admit(low.as_mut());
        admit(normal.as_mut());
        admit(high.as_mut());
        let receipt = tx
            .try_enqueue_frame_with(vec![marker], TcpSendOptions::new(Priority::Normal))
            .unwrap();
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        receipt.written().now_or_never().unwrap().unwrap();
    }
    for operation in [low, normal, high] {
        assert_eq!(operation.now_or_never().unwrap().unwrap(), 2);
    }
    assert_eq!(wire, b"hn1lHN2L");
}

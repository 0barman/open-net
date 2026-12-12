#![cfg(test)]

use super::*;
use std::error::Error;

fn assert_unknown(error: &NetError, cause: ErrorKind) {
    assert_eq!(error.kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(error.context().stage, Some(ErrorStage::Write));
    let source = error.source().unwrap().downcast_ref::<NetError>().unwrap();
    assert_eq!(source.kind(), cause);
}

#[tokio::test(start_paused = true)]
async fn timeout_after_first_pending_write_preserves_deadline_cause() {
    let tx = sender(2, 1, 2);
    let (mut writer, _peer) = duplex(1);
    writer.write_all(&[0xee]).await.unwrap(); // Fill the buffer before the first application write.
    let options = replay(ReplaySafety::UnsentOnly).with_timeout(Duration::from_millis(10));
    let mut send = Box::pin(tx.send_frame_with(vec![1, 2], options));
    admit(send.as_mut());
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    admit(driver.as_mut());
    let cause = driver.await.unwrap_err();
    assert_eq!(cause.kind(), ErrorKind::TimedOut);
    assert_only_marker_on_recovery(&tx, &[3, 4]);
    assert_unknown(&send.await.unwrap_err(), ErrorKind::TimedOut);
}

#[tokio::test]
async fn retiring_writer_during_first_pending_write_completes_send_as_unknown() {
    let tx = sender(2, 1, 2);
    let (mut writer, _peer) = duplex(1);
    writer.write_all(&[0xee]).await.unwrap();
    let mut send = Box::pin(tx.send_frame_with(vec![1, 2], replay(ReplaySafety::UnsentOnly)));
    admit(send.as_mut());
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    admit(driver.as_mut());
    tx.disconnected(1);
    drop(driver);
    assert_only_marker_on_recovery(&tx, &[3, 4]);
    let error = send
        .now_or_never()
        .expect("send waited for replay")
        .unwrap_err();
    assert_unknown(&error, ErrorKind::NotConnected);
}

#[tokio::test]
async fn zero_return_for_nonempty_first_write_preserves_write_zero() {
    for options in [None, Some(replay(ReplaySafety::UnsentOnly))] {
        let tx = sender(2, 1, 2);
        let mut send = Box::pin(async {
            match options {
                Some(options) => tx.send_frame_with(vec![1, 2], options).await,
                None => tx.send_frame(vec![1, 2], Priority::Normal).await,
            }
        });
        admit(send.as_mut());
        let mut writer = io::Cursor::new(Box::<[u8]>::default()); // Fixed-size, zero-capacity writer.
        let cause = tx.write_loop(1, &mut writer).await.unwrap_err();
        assert_eq!(cause.io_kind(), Some(io::ErrorKind::WriteZero));
        assert_only_marker_on_recovery(&tx, &[3, 4]);
        let error = send
            .now_or_never()
            .expect("send waited for replay")
            .unwrap_err();
        assert_unknown(&error, ErrorKind::Io);
        assert_eq!(error.io_kind(), cause.io_kind());
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_pending_at_its_deadline_preserves_timeout_and_write_progress() {
    let tx = sender(2, 1, 2);
    let (mut writer, _peer) = duplex(1);
    writer.write_all(&[0xee]).await.unwrap();
    let progress = Arc::new(ControlWrite::default());
    let mut control = Box::pin(tx.control_frame(
        vec![1],
        Priority::High,
        1,
        Instant::now() + Duration::from_millis(10),
        progress.clone(),
    ));
    admit(control.as_mut());
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    admit(driver.as_mut());
    assert!(!progress.written());
    assert_eq!(driver.await.unwrap_err().kind(), ErrorKind::TimedOut);
    let error = control.await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(error.context().stage, Some(ErrorStage::Write));
    assert!(!progress.written());
    assert!(progress.flushed_at().is_none());
}

#[tokio::test(start_paused = true)]
async fn expired_control_is_withdrawn_from_its_actual_queue_and_releases_the_slot() {
    for priority in [Priority::High, Priority::Normal, Priority::Low] {
        let tx = sender(1, 1, 1);
        let data = tx
            .try_enqueue_frame_with(vec![1], TcpSendOptions::new(priority))
            .unwrap();
        let deadline = || Instant::now() + Duration::from_millis(10);
        let err = tx
            .control_frame(vec![9], priority, 1, deadline(), Arc::default())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        let mut next = Box::pin(tx.control_frame(vec![2], priority, 1, deadline(), Arc::default()));
        admit(next.as_mut());
        let mut wire = Vec::new();
        admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
        next.await.unwrap();
        data.written().await.unwrap();
        assert_eq!(
            wire,
            if priority == Priority::High {
                [2, 1]
            } else {
                [1, 2]
            }
        );
    }
}

// A Ready result can consume the entire budget inside one poll. In particular
// Tokio has no chance to poll the outer sleep between two such partial writes.
struct SlowReady {
    stall_flush: bool,
    writes: usize,
    flushes: usize,
}

impl AsyncWrite for SlowReady {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.writes += 1;
        if self.stall_flush {
            return Poll::Ready(Ok(buf.len()));
        }
        std::thread::sleep(Duration::from_millis(80));
        Poll::Ready(Ok(1))
    }
    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.flushes += 1;
        std::thread::sleep(Duration::from_millis(80));
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn ready_writes_and_flushes_cannot_run_past_application_or_control_deadlines() {
    for control in [false, true] {
        for stall_flush in [false, true] {
            let tx = sender(2, 1, 2);
            let mut writer = SlowReady {
                stall_flush,
                writes: 0,
                flushes: 0,
            };
            let budget = Duration::from_millis(40);
            let send = async {
                if control {
                    tx.control_frame(
                        vec![1, 2],
                        Priority::High,
                        1,
                        Instant::now() + budget,
                        Arc::default(),
                    )
                    .await
                    .map(|_| ())
                } else {
                    tx.send_frame_with(
                        vec![1, 2],
                        replay(ReplaySafety::Idempotent).with_timeout(budget),
                    )
                    .await
                }
            };
            let (result, cause) = tokio::join!(send, tx.write_loop(1, &mut writer));
            assert_eq!(cause.unwrap_err().kind(), ErrorKind::TimedOut);
            assert_unknown(&result.unwrap_err(), ErrorKind::TimedOut);
            assert_eq!(writer.writes, 1);
            assert_eq!(writer.flushes, usize::from(stall_flush));
            assert_only_marker_on_recovery(&tx, &[3, 4]);
        }
    }
}

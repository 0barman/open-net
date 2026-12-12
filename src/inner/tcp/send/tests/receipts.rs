#![cfg(test)]

use super::{assert_only_marker_on_recovery, sender, PartialWrite};
use crate::error::{ErrorKind, ErrorStage};
use crate::tcp::{Priority, TcpSendOptions};
use futures_util::FutureExt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Barrier;
use std::task::{Context, Poll};
use tokio::io::{duplex, AsyncReadExt, AsyncWrite};
use tokio::sync::oneshot;

type TestResult = std::result::Result<(), crate::BoxError>;

fn check(condition: bool, message: &'static str) -> TestResult {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

#[tokio::test]
async fn rejection_returns_original_allocation_and_peer_only_gets_accepted_frames() -> TestResult {
    let tx = sender(8, 2, 4);
    let accepted =
        tx.try_enqueue_frame_with(vec![1, 2, 3], TcpSendOptions::new(Priority::Normal))?;
    drop(accepted);
    for (wire, kind) in [
        (vec![7, 8], ErrorKind::QueueFull),
        (vec![9; 5], ErrorKind::ItemTooLarge),
        (vec![], ErrorKind::InvalidInput),
    ] {
        let original = wire.as_ptr();
        let expected = wire.clone();
        let rejected = tx
            .try_enqueue_frame_with(wire, TcpSendOptions::new(Priority::Normal))
            .err()
            .ok_or("frame was accepted")?;
        let (wire, error) = rejected.into_parts();
        check(
            wire.as_ptr() == original && wire == expected,
            "original frame lost",
        )?;
        check(
            error.kind() == kind && error.context().stage == Some(ErrorStage::Admission),
            "wrong rejection classification",
        )?;
    }

    let (mut stream, mut peer) = duplex(16);
    let mut driver = Box::pin(tx.write_loop(1, &mut stream));
    check(driver.as_mut().now_or_never().is_none(), "writer exited")?;
    let next = tx.try_enqueue_frame_with(vec![4; 4], TcpSendOptions::new(Priority::Normal))?;
    check(driver.as_mut().now_or_never().is_none(), "writer exited")?;
    next.written()
        .now_or_never()
        .ok_or("second frame did not flush")??;
    drop(driver);
    drop(stream);
    let mut received = Vec::new();
    peer.read_to_end(&mut received).await?;
    check(
        received == [1, 2, 3, 4, 4, 4, 4],
        "unexpected frames at peer",
    )
}

struct GatedFlush(oneshot::Receiver<()>);

impl AsyncWrite for GatedFlush {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll(cx).map_err(io::Error::other)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

#[tokio::test]
async fn receipt_and_frame_credit_wait_for_flush_even_when_a_wait_is_dropped() -> TestResult {
    let tx = sender(8, 1, 8);
    let receipt = tx.try_enqueue_frame_with(vec![1], TcpSendOptions::new(Priority::Normal))?;
    let (release, gate) = oneshot::channel();
    let mut writer = GatedFlush(gate);
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    check(
        driver.as_mut().now_or_never().is_none(),
        "writer exited before flush",
    )?;
    check(
        receipt.written().now_or_never().is_none(),
        "receipt succeeded before flush",
    )?;
    let rejected = tx
        .try_enqueue_frame_with(vec![2], TcpSendOptions::new(Priority::Normal))
        .err()
        .ok_or("frame credit released before flush")?;
    check(
        rejected.error().kind() == ErrorKind::QueueFull,
        "wrong rejection while flushing",
    )?;
    release.send(()).map_err(|_| "flush gate closed")?;
    check(
        driver.as_mut().now_or_never().is_none(),
        "writer exited after flush",
    )?;
    receipt
        .written()
        .now_or_never()
        .ok_or("flush result missing")??;
    receipt
        .written()
        .now_or_never()
        .ok_or("flush result lost on repeat wait")??;
    tx.try_enqueue_frame_with(vec![3], TcpSendOptions::new(Priority::Normal))?;
    Ok(())
}

#[tokio::test]
async fn first_and_partial_write_errors_preserve_receipt_cause_on_repeat_wait() -> TestResult {
    for limit in [0, 2] {
        let tx = sender(3, 1, 3);
        let wire = [1, 2, 3];
        let receipt =
            tx.try_enqueue_frame_with(wire.to_vec(), TcpSendOptions::new(Priority::Normal))?;
        let mut writer = PartialWrite {
            accepted: Vec::new(),
            limit,
        };
        let cause = tx.write_loop(1, &mut writer).await.unwrap_err();
        assert_eq!(writer.accepted, wire[..limit]);
        assert_eq!(cause.io_kind(), Some(io::ErrorKind::BrokenPipe));

        assert_only_marker_on_recovery(&tx, &[4; 3]);
        for _ in 0..2 {
            let error = receipt
                .written()
                .now_or_never()
                .ok_or("receipt pending")?
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DeliveryUnknown);
            assert_eq!(error.context().stage, Some(ErrorStage::Write));
            assert_eq!(error.io_kind(), cause.io_kind());
        }
    }
    Ok(())
}

#[tokio::test]
async fn flush_failure_after_all_bytes_are_accepted_preserves_io_cause() -> TestResult {
    let tx = sender(2, 1, 2);
    let (release, gate) = oneshot::channel();
    let mut writer = GatedFlush(gate);
    let receipt = tx.try_enqueue_frame_with(vec![1, 2], TcpSendOptions::new(Priority::Normal))?;
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    check(
        driver.as_mut().now_or_never().is_none(),
        "writer did not wait for flush",
    )?;
    drop(release); // The gate now makes poll_flush return an I/O error.
    let cause = driver.await.unwrap_err();
    assert_eq!(cause.io_kind(), Some(io::ErrorKind::Other));
    assert_only_marker_on_recovery(&tx, &[3, 4]);
    let error = receipt.written().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(error.context().stage, Some(ErrorStage::Write));
    assert_eq!(error.io_kind(), cause.io_kind());
    Ok(())
}

#[tokio::test]
async fn disconnect_racing_admission_either_returns_wire_or_completes_receipt() -> TestResult {
    let tx = sender(3, 1, 3);
    for generation in 1..=16 {
        tx.ready(generation);
        let start = Barrier::new(2);
        let admission = std::thread::scope(|scope| {
            let sender = scope.spawn(|| {
                start.wait();
                tx.try_enqueue_frame_with(vec![1, 2, 3], TcpSendOptions::new(Priority::Normal))
            });
            start.wait();
            tx.disconnected(generation);
            sender.join()
        })
        .map_err(|_| "concurrent sender did not finish")?;
        let error = match admission {
            Ok(receipt) => receipt
                .written()
                .now_or_never()
                .ok_or("accepted receipt left pending")?
                .err()
                .ok_or("disconnected frame reported written")?,
            Err(rejected) => {
                let (wire, error) = rejected.into_parts();
                check(wire == [1, 2, 3], "disconnect lost rejected wire")?;
                error
            }
        };
        check(
            error.kind() == ErrorKind::NotConnected,
            "wrong disconnect result",
        )?;
    }
    Ok(())
}

#[tokio::test]
async fn legacy_send_drop_retracts_queued_frame_and_finishes_claimed_frame() -> TestResult {
    let tx = sender(4, 1, 4);
    let mut queued = Box::pin(tx.send_frame_with(vec![9], TcpSendOptions::new(Priority::Normal)));
    check(
        queued.as_mut().now_or_never().is_none(),
        "queued send did not wait",
    )?;
    drop(queued);
    let mut claimed = Box::pin(tx.send_frame(vec![1, 2], Priority::Normal));
    check(
        claimed.as_mut().now_or_never().is_none(),
        "next send failed admission",
    )?;
    let (mut writer, mut peer) = duplex(1);
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    check(
        driver.as_mut().now_or_never().is_none(),
        "writer exited after first byte",
    )?;
    drop(claimed);
    let first = peer
        .read_u8()
        .now_or_never()
        .ok_or("first byte missing")??;
    check(
        driver.as_mut().now_or_never().is_none(),
        "writer exited after second byte",
    )?;
    drop(driver);
    drop(writer);
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).await?;
    check(
        first == 1 && rest == [2],
        "queued or claimed cancellation changed wire",
    )
}

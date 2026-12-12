#![cfg(test)]

mod chunks;
mod managed;
mod receipts;
mod replay;
mod write_boundaries;

use super::*;
use crate::retry::{Backoff, RetrySchedule};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{duplex, AsyncReadExt};

fn sender(max_frame: usize, frames: usize, bytes: usize) -> TcpSender {
    let sender = TcpSender::new(max_frame, frames, bytes, tokio::runtime::Handle::current());
    sender.ready(1);
    sender
}

// Poll once to observe admission before any writer runs. This gives deterministic queue order.
fn admit<F: Future + ?Sized>(future: Pin<&mut F>) {
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(future.poll(&mut cx).is_pending());
}

fn assert_only_marker_on_recovery(tx: &TcpSender, marker: &[u8]) {
    tx.ready(2);
    let receipt = tx
        .try_enqueue_frame_with(marker.to_vec(), TcpSendOptions::new(Priority::Normal))
        .unwrap();
    let mut received = Vec::new();
    admit(Box::pin(tx.write_loop(2, &mut received)).as_mut());
    receipt
        .written()
        .now_or_never()
        .expect("marker did not flush")
        .unwrap();
    assert_eq!(received, marker);
}

#[tokio::test]
async fn limits_priority_fifo_and_reserved_control() {
    let tx = sender(2, 9, 9);
    let submit = |byte, priority| tx.send_frame_with(vec![byte], TcpSendOptions::new(priority));
    let mut requests: Vec<_> = (1..=6)
        .map(|n| Box::pin(submit(n, Priority::High)))
        .collect();
    requests.push(Box::pin(submit(7, Priority::Normal)));
    requests.push(Box::pin(submit(8, Priority::Normal)));
    requests.push(Box::pin(submit(9, Priority::Low)));
    for pending in &mut requests {
        admit(pending.as_mut());
    }
    assert_eq!(
        tx.send_frame(vec![0], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::QueueFull
    );
    assert_eq!(
        tx.send_frame(vec![0; 3], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ItemTooLarge
    );
    assert_eq!(
        tx.send_frame(vec![], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    let mut control = Box::pin(tx.control_frame(
        vec![10],
        Priority::High,
        1,
        Instant::now() + Duration::from_secs(1),
        Arc::default(),
    ));
    admit(control.as_mut());
    let (mut stream, mut reader) = duplex(20);
    let client = async {
        let mut received = [0; 10];
        reader.read_exact(&mut received).await.unwrap();
        assert_eq!(received, [10, 1, 2, 3, 4, 7, 8, 9, 5, 6]);
        control.await.unwrap();
        for request in requests {
            request.await.unwrap();
        }
        tx.close(write_error(ErrorKind::Closed));
    };
    let (writer, ()) = tokio::join!(tx.write_loop(1, &mut stream), client);
    assert_eq!(writer.unwrap_err().kind(), ErrorKind::Closed);
}

#[tokio::test(start_paused = true)]
async fn dropping_pending_send_and_total_deadline_release_budget() {
    let tx = sender(10, 3, 4);
    let mut cancelled = Box::pin(tx.send_frame(vec![0; 4], Priority::Normal));
    admit(cancelled.as_mut());
    assert_eq!(
        tx.send_frame(vec![1], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::QueueFull
    );
    drop(cancelled);
    let error = tx
        .send_frame_with(
            vec![0; 4],
            replay(ReplaySafety::UnsentOnly).with_timeout(Duration::from_millis(5)),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    let mut next = Box::pin(tx.send_frame(vec![2; 4], Priority::Normal));
    admit(next.as_mut());
    tx.disconnected(1);
    assert_eq!(next.await.unwrap_err().kind(), ErrorKind::NotConnected);
    assert_only_marker_on_recovery(&tx, &[3; 4]);
}

struct PartialWrite {
    accepted: Vec<u8>,
    limit: usize,
}
impl AsyncWrite for PartialWrite {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.accepted.len() >= self.limit {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let n = (self.limit - self.accepted.len()).min(buf.len());
        self.accepted.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn replay(safety: ReplaySafety) -> TcpSendOptions {
    let schedule = RetrySchedule::builder()
        .max_attempts(2)
        .backoff(Backoff::constant(Duration::from_millis(50)))
        .build()
        .unwrap();
    TcpSendOptions::new(Priority::Normal)
        .with_retry(schedule, safety)
        .with_timeout(Duration::from_secs(2))
}

#[tokio::test(start_paused = true)]
async fn partial_write_never_replayed_by_default_or_when_bound() {
    for options in [
        TcpSendOptions::new(Priority::Normal),
        replay(ReplaySafety::UnsentOnly),
        replay(ReplaySafety::Idempotent).with_generation(1),
    ] {
        let tx = sender(8, 1, 8);
        let mut writer = PartialWrite {
            accepted: Vec::new(),
            limit: 2,
        };
        let (send, worker) = tokio::join!(
            tx.send_frame_with(vec![1, 2, 3], options),
            tx.write_loop(1, &mut writer)
        );
        let err = send.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DeliveryUnknown);
        assert_eq!(err.io_kind(), Some(io::ErrorKind::BrokenPipe));
        assert_eq!(writer.accepted, [1, 2]);
        assert_eq!(
            worker.unwrap_err().io_kind(),
            Some(io::ErrorKind::BrokenPipe)
        );
        assert_only_marker_on_recovery(&tx, &[0xee; 8]);
    }
}

#[tokio::test]
async fn idempotent_retry_reserves_bytes_through_backoff_and_uses_new_generation() {
    let tx = sender(8, 1, 4);
    let mut request =
        Box::pin(tx.send_frame_with(vec![1, 2, 3, 4], replay(ReplaySafety::Idempotent)));
    admit(request.as_mut());
    let mut partial = PartialWrite {
        accepted: Vec::new(),
        limit: 2,
    };
    tx.write_loop(1, &mut partial).await.unwrap_err();
    let started = Instant::now();
    admit(request.as_mut());
    tx.ready(2);
    assert_eq!(
        tx.send_frame(vec![1], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::QueueFull
    );
    let (mut stream, mut peer) = duplex(8);
    let collect = async {
        let mut wire = [0; 4];
        peer.read_exact(&mut wire).await.unwrap();
        assert_eq!(wire, [1, 2, 3, 4]);
    };
    let rest = async {
        let (result, ()) = tokio::join!(request, collect);
        result.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(50));
        tx.close(write_error(ErrorKind::Closed));
    };
    let (writer, ()) = tokio::join!(tx.write_loop(2, &mut stream), rest);
    assert_eq!(writer.unwrap_err().kind(), ErrorKind::Closed);
}

#[test]
fn plain_executor_drives_engine_timer_for_queue_deadline() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let tx = TcpSender::new(8, 1, 8, runtime.handle().clone());
    tx.ready(1);
    let err = futures::executor::block_on(tx.send_frame_with(
        vec![1],
        TcpSendOptions::new(Priority::Normal).with_timeout(Duration::from_millis(5)),
    ))
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TimedOut);
}

#[tokio::test]
async fn successful_flush_releases_credit_before_caller_polls_receipt() {
    let tx = sender(1, 1, 1);
    let mut first = Box::pin(tx.send_frame(vec![1], Priority::Normal));
    admit(first.as_mut());
    let mut writer = tokio::io::sink();
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    admit(driver.as_mut()); // first frame has flushed; no next frame is ready.
    let mut second = Box::pin(tx.send_frame(vec![2], Priority::Normal));
    admit(second.as_mut());
    admit(driver.as_mut());
    first.await.unwrap();
    second.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn blocked_partial_write_at_deadline_is_unknown_and_retires_generation() {
    let tx = sender(3, 1, 3);
    let (mut writer, mut peer) = duplex(1);
    let options = TcpSendOptions::new(Priority::Normal).with_timeout(Duration::from_secs(1));
    let (sent, write) = tokio::join!(
        tx.send_frame_with(vec![1, 2, 3], options),
        tx.write_loop(1, &mut writer)
    );
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(write.unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(peer.read_u8().await.unwrap(), 1);
    assert_eq!(
        tx.send_frame(vec![4], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotConnected
    );
    assert_only_marker_on_recovery(&tx, &[4; 3]);
}

#[tokio::test]
async fn unsent_only_replays_a_definitely_unwritten_frame_after_recovery() {
    let tx = sender(8, 2, 16);
    let mut send = Box::pin(tx.send_frame_with(vec![8, 9], replay(ReplaySafety::UnsentOnly)));
    admit(send.as_mut());
    tx.disconnected(1); // The frame is still in the queue and no writer has polled it.
    tx.ready(2);
    let (mut writer, mut peer) = duplex(4);
    let finish = async {
        let (sent, wire) = tokio::join!(send, peer.read_u16());
        sent.unwrap();
        assert_eq!(wire.unwrap().to_be_bytes(), [8, 9]);
    };
    tokio::select! {
        _ = finish => {}
        done = tx.write_loop(2, &mut writer) => panic!("unexpected exit: {done:?}"),
    }
}

#[tokio::test]
async fn control_runs_after_current_frame_before_queued_data() {
    let tx = sender(8, 2, 16);
    let (mut writer, mut peer) = duplex(1);
    let mut active = Box::pin(tx.send_frame(vec![1, 2, 3], Priority::Normal));
    admit(active.as_mut());
    let mut driver = Box::pin(tx.write_loop(1, &mut writer));
    admit(driver.as_mut());
    let mut next = Box::pin(tx.send_frame(vec![4], Priority::Normal));
    let mut control = Box::pin(tx.control_frame(
        vec![9],
        Priority::High,
        1,
        Instant::now() + Duration::from_secs(1),
        Arc::default(),
    ));
    admit(next.as_mut());
    admit(control.as_mut());
    let verify = async {
        let mut wire = [0; 5];
        peer.read_exact(&mut wire).await.unwrap();
        assert_eq!(wire, [1, 2, 3, 9, 4]);
        active.await.unwrap();
        control.await.unwrap();
        next.await.unwrap();
    };
    tokio::select! {
        _ = verify => {}
        done = driver => panic!("unexpected exit: {done:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn exponential_retry_wait_includes_backoff_in_total_deadline() {
    let tx = sender(8, 2, 8);
    let schedule = RetrySchedule::builder()
        .max_attempts(3)
        .backoff(Backoff::exponential(
            Duration::from_millis(100),
            2.0,
            Duration::from_secs(1),
        ))
        .build()
        .unwrap();
    let options = TcpSendOptions::new(Priority::Normal)
        .with_retry(schedule, ReplaySafety::UnsentOnly)
        .with_timeout(Duration::from_millis(250));
    let start = Instant::now();
    let mut send = Box::pin(tx.send_frame_with(vec![1], options));
    admit(send.as_mut());
    tx.disconnected(1);
    admit(send.as_mut()); // Start the 100 ms backoff.
    tx.ready(2);

    tokio::time::advance(Duration::from_millis(99)).await;
    admit(send.as_mut());
    let mut second = Vec::new();
    admit(Box::pin(tx.write_loop(2, &mut second)).as_mut());
    assert!(second.is_empty(), "first retry skipped its backoff");

    tokio::time::advance(Duration::from_millis(1)).await;
    admit(send.as_mut()); // The second attempt is now queued, with no writer running.
    tx.disconnected(2);
    assert_eq!(start.elapsed(), Duration::from_millis(100));
    tx.ready(3);
    let mut third = Vec::new();
    // The external notifier may be scheduled later than Tokio's next
    // virtual timer. Observe the deadline directly on both sides of 250 ms.
    admit(send.as_mut());
    tokio::time::advance(Duration::from_millis(149)).await;
    admit(send.as_mut());
    admit(Box::pin(tx.write_loop(3, &mut third)).as_mut());
    tokio::time::advance(Duration::from_millis(1)).await;
    let error = send
        .now_or_never()
        .expect("deadline did not expire")
        .unwrap_err();
    admit(Box::pin(tx.write_loop(3, &mut third)).as_mut());
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(start.elapsed(), Duration::from_millis(250));
    assert!(
        third.is_empty(),
        "third attempt ran past the total deadline"
    );
}

#[tokio::test]
async fn frame_that_cannot_fit_even_an_empty_byte_budget_is_too_large() {
    let tx = sender(8, 4, 2);
    assert_eq!(
        tx.send_frame(vec![0; 3], Priority::Normal)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ItemTooLarge
    );
}

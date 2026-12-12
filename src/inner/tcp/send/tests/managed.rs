#![cfg(test)]

//! Deterministic fault and clock boundaries for the two owners of a send.
use super::*;
use std::error::Error;
use tokio::time::{advance, timeout};

const FRAME: [u8; 3] = [1, 2, 3];
const MS: fn(u64) -> Duration = Duration::from_millis;

fn policy(n: u32, delay: Backoff, safety: ReplaySafety) -> TcpSendOptions {
    let schedule = RetrySchedule::builder()
        .max_attempts(n)
        .backoff(delay)
        .build()
        .unwrap();
    TcpSendOptions::new(Priority::Normal).with_retry(schedule, safety)
}

// Poll both paths up front so all fault injections happen after admission.
fn submit(
    tx: &TcpSender,
    queued: bool,
    options: TcpSendOptions,
) -> Pin<Box<dyn Future<Output = Result<()>> + '_>> {
    if queued {
        let receipt = tx.try_enqueue_frame_with(FRAME.to_vec(), options).unwrap();
        Box::pin(async move { receipt.written().await })
    } else {
        let mut wait = Box::pin(tx.send_frame_with(FRAME.to_vec(), options));
        admit(wait.as_mut());
        wait
    }
}

#[tokio::test(start_paused = true)]
async fn retries_follow_the_schedule_exactly_and_stop_when_exhausted() {
    for queued in [false, true] {
        for (backoff, expected) in [
            (Backoff::None, [0, 0, 0]),
            (Backoff::constant(MS(20)), [0, 20, 40]),
            (Backoff::sequence([MS(10), MS(30)]), [0, 10, 40]),
            (Backoff::exponential(MS(10), 2.0, MS(40)), [0, 10, 30]),
        ] {
            let tx = sender(3, 1, 3);
            let start = Instant::now();
            let mut waiting = submit(&tx, queued, policy(3, backoff, ReplaySafety::Idempotent));
            // Scheduler clocks do not include the foreign-waker pool. Poll
            // explicitly on either side of each backoff boundary.
            for (i, ms) in expected.into_iter().enumerate() {
                let generation = i as u64 + 1;
                if i > 0 {
                    tx.ready(generation);
                    admit(waiting.as_mut());
                    tokio::task::yield_now().await;
                    let delay = ms - expected[i - 1];
                    if delay > 0 {
                        advance(MS(delay - 1)).await;
                        admit(waiting.as_mut());
                        assert!(tx.inner.queue.next(generation).now_or_never().is_none());
                        advance(MS(1)).await;
                        admit(waiting.as_mut());
                        tokio::task::yield_now().await;
                    }
                }
                let mut writer = PartialWrite {
                    accepted: vec![],
                    limit: 1,
                };
                let cause = tx
                    .write_loop(generation, &mut writer)
                    .now_or_never()
                    .expect("retry did not join the ready queue on time")
                    .unwrap_err();
                assert_eq!(cause.kind(), ErrorKind::Io);
                assert_eq!(writer.accepted, [1]);
                assert_eq!(start.elapsed(), MS(ms));
            }
            tokio::task::yield_now().await;
            let result = waiting.now_or_never().expect("retry budget exhausted");
            assert_eq!(result.unwrap_err().kind(), ErrorKind::DeliveryUnknown);
            assert_only_marker_on_recovery(&tx, b"end");
        }
    }
}

enum Failure {
    HiddenPrefix,
    Flush,
    HangingFlush,
}
struct Fault {
    mode: Failure,
    visible: Vec<u8>,
}
impl AsyncWrite for Fault {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if matches!(self.mode, Failure::HiddenPrefix) {
            self.visible.push(bytes[0]);
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        self.visible.extend_from_slice(bytes);
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.mode {
            Failure::HiddenPrefix => unreachable!(),
            Failure::Flush => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Failure::HangingFlush => Poll::Pending,
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        unreachable!()
    }
}

// Successful retries that depend on an executor wake use real time: the
// paused clock can run through the whole budget while that worker is pending.
#[tokio::test]
async fn hidden_progress_and_failed_flush_obey_both_replay_policies() {
    for queued in [false, true] {
        for safety in [ReplaySafety::UnsentOnly, ReplaySafety::Idempotent] {
            for mode in [Failure::HiddenPrefix, Failure::Flush] {
                let tx = sender(3, 1, 3);
                let waiting = submit(&tx, queued, replay(safety));
                let mut writer = Fault {
                    mode,
                    visible: vec![],
                };
                assert_eq!(
                    tx.write_loop(1, &mut writer).await.unwrap_err().kind(),
                    ErrorKind::Io
                );
                let visible = if matches!(writer.mode, Failure::Flush) {
                    &FRAME[..]
                } else {
                    &FRAME[..1]
                };
                assert_eq!(writer.visible, visible);
                tx.ready(2);
                let mut wire = vec![];
                let result = tokio::select! {
                    sent = waiting => sent,
                    done = tx.write_loop(2, &mut wire) => panic!("writer exited: {done:?}"),
                };
                if safety == ReplaySafety::Idempotent {
                    result.unwrap();
                    assert_eq!(wire, FRAME);
                } else {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::DeliveryUnknown);
                    assert!(wire.is_empty());
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn claimed_flush_timeout_is_unknown_and_never_replayed_past_the_deadline() {
    for queued in [false, true] {
        let tx = sender(3, 1, 3);
        let mut writer = Fault {
            mode: Failure::HangingFlush,
            visible: vec![],
        };
        let waiting = submit(
            &tx,
            queued,
            replay(ReplaySafety::Idempotent).with_timeout(MS(25)),
        );
        let start = Instant::now();
        let (result, writer_result) = tokio::join!(waiting, tx.write_loop(1, &mut writer));
        assert_eq!(writer_result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(writer.visible, FRAME);
        assert_eq!(start.elapsed(), MS(25));
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DeliveryUnknown);
        assert_eq!(
            err.source()
                .unwrap()
                .downcast_ref::<NetError>()
                .unwrap()
                .kind(),
            ErrorKind::TimedOut
        );
        assert_only_marker_on_recovery(&tx, b"end");
    }
}

#[tokio::test(start_paused = true)]
async fn queue_timeout_withdraws_without_a_receipt_or_writer_and_restores_all_credits() {
    let tx = sender(3, 32, 96);
    let options = replay(ReplaySafety::UnsentOnly).with_timeout(MS(100));
    for _ in 0..32 {
        drop(
            tx.try_enqueue_frame_with(FRAME.to_vec(), options.clone())
                .unwrap(),
        );
    }
    tokio::task::yield_now().await;
    advance(MS(99)).await;
    let rejected = tx.try_enqueue_frame_with(vec![0], options).err().unwrap();
    assert_eq!(rejected.error().kind(), ErrorKind::QueueFull);
    advance(MS(1)).await;
    tx.drain_sends().await;
    assert_eq!(tx.inner.background.receiver_count(), 0);
    let mut wire = vec![];
    for _ in 0..32 {
        tx.try_enqueue_frame_with(vec![7; 3], TcpSendOptions::new(Priority::High))
            .unwrap();
    }
    admit(Box::pin(tx.write_loop(1, &mut wire)).as_mut());
    assert_eq!(wire, vec![7; 96]);
}

#[tokio::test(start_paused = true)]
async fn disconnect_while_queued_then_expire_on_the_recovered_queue() {
    for queued in [false, true] {
        let tx = sender(3, 1, 3);
        let start = Instant::now();
        let waiting = submit(
            &tx,
            queued,
            replay(ReplaySafety::UnsentOnly).with_timeout(MS(80)),
        );
        tx.disconnected(1);
        tx.ready(2);
        let err = waiting.await.unwrap_err();
        assert_eq!(start.elapsed(), MS(80));
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_only_marker_on_recovery(&tx, b"end");
    }
}

#[tokio::test(start_paused = true)]
async fn session_close_drains_retries_and_preserves_uncertainty() {
    for partial in [false, true] {
        let tx = sender(3, 1, 3);
        let options = policy(
            3,
            Backoff::constant(Duration::from_secs(60)),
            ReplaySafety::Idempotent,
        );
        let receipt = tx.try_enqueue_frame_with(FRAME.to_vec(), options).unwrap();
        if partial {
            let mut writer = PartialWrite {
                accepted: vec![],
                limit: 1,
            };
            tx.write_loop(1, &mut writer).await.unwrap_err();
        } else {
            tx.disconnected(1);
        }
        tokio::task::yield_now().await;
        let at = Instant::now();
        tx.close(write_error(ErrorKind::Closed));
        tx.drain_sends().await;
        assert_eq!(at.elapsed(), Duration::ZERO);
        let (a, b) = tokio::join!(receipt.written(), receipt.written());
        for err in [a.unwrap_err(), b.unwrap_err()] {
            assert_eq!(
                err.kind(),
                if partial {
                    ErrorKind::DeliveryUnknown
                } else {
                    ErrorKind::Closed
                }
            );
            if partial {
                assert_eq!(
                    err.source()
                        .unwrap()
                        .downcast_ref::<NetError>()
                        .unwrap()
                        .kind(),
                    ErrorKind::Closed
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_timed_or_bound_admission_returns_the_original_buffer_without_background_work() {
    let tx = sender(3, 1, 3);
    let options = replay(ReplaySafety::Idempotent);
    for (opts, kind) in [
        (
            options.clone().with_timeout(Duration::ZERO),
            ErrorKind::InvalidConfig,
        ),
        (
            options.clone().with_timeout(Duration::MAX),
            ErrorKind::InvalidConfig,
        ),
        (options.clone().with_generation(2), ErrorKind::NotConnected),
    ] {
        let wire = FRAME.to_vec();
        let ptr = wire.as_ptr();
        let (wire, err) = tx
            .try_enqueue_frame_with(wire, opts)
            .err()
            .unwrap()
            .into_parts();
        assert_eq!(wire.as_ptr(), ptr);
        assert_eq!(err.kind(), kind);
        assert_eq!(tx.inner.background.receiver_count(), 0);
    }
    let receipt = tx.try_enqueue_frame_with(FRAME.to_vec(), options).unwrap();
    tx.disconnected(1);
    tx.ready(2);
    let mut wire = vec![];
    tokio::select! {
        sent = receipt.written() => sent.unwrap(),
        done = tx.write_loop(2, &mut wire) => panic!("writer exited: {done:?}"),
    }
    assert_eq!(wire, FRAME);
}

#[tokio::test(start_paused = true)]
async fn elapsed_before_admission_returns_original_wire_and_never_registers_work() {
    let tx = sender(3, 1, 3);
    let start = Instant::now();
    advance(MS(50)).await;
    for owner in [Owner::Caller, Owner::Background(&tx.inner.background)] {
        let wire = FRAME.to_vec();
        let ptr = wire.as_ptr();
        let options = replay(ReplaySafety::UnsentOnly).with_timeout(MS(50));
        let (wire, err) = Operation::start(&tx.inner.queue, wire, options, owner, start)
            .err()
            .unwrap()
            .into_parts();
        assert_eq!(wire.as_ptr(), ptr);
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(err.context().stage, Some(ErrorStage::Admission));
        assert_eq!(tx.inner.background.receiver_count(), 0);
    }
    assert_only_marker_on_recovery(&tx, b"end");
}

#[tokio::test(start_paused = true)]
async fn ready_notification_is_not_an_attempt_but_successful_insertion_is() {
    for queued in [false, true] {
        for safety in [ReplaySafety::UnsentOnly, ReplaySafety::Idempotent] {
            let tx = sender(3, 1, 3);
            let mut result = submit(&tx, queued, policy(2, Backoff::None, safety));
            tx.disconnected(1);
            // Register the waiter while disconnected. Deliver a Ready notification,
            // retire G2, and make G3 ready without polling the operation in between.
            assert!(futures_util::poll!(&mut result).is_pending());
            tokio::task::yield_now().await;
            tx.ready(2);
            tx.disconnected(2);
            tx.ready(3);
            let mut entry = tokio::select! {
                _ = &mut result => panic!("unused G2 consumed the remaining attempt"),
                item = tx.inner.queue.next(3) => item.unwrap(),
            };
            assert_eq!(entry.frame.wire().unwrap().as_ref(), FRAME);
            tx.disconnected(3);
            entry.complete(Err(write_error(ErrorKind::NotConnected)));
            tx.ready(4);
            assert_eq!(
                timeout(MS(1), result).await.unwrap().unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            assert!(tx.inner.queue.next(4).now_or_never().is_none());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn completed_tasks_release_their_leases_without_another_submission_or_close() {
    let tx = sender(3, 128, 384);
    for _ in 0..128 {
        drop(
            tx.try_enqueue_frame_with(FRAME.to_vec(), replay(ReplaySafety::UnsentOnly))
                .unwrap(),
        );
    }
    assert_eq!(tx.inner.background.receiver_count(), 128);
    let mut written = vec![];
    // Keep polling the same writer if Tokio yields for its cooperative
    // budget. Bound the polls so a leaked lease fails instead of hanging.
    {
        let mut writer = Box::pin(tx.write_loop(1, &mut written));
        for _ in 0..128 {
            admit(writer.as_mut());
            tokio::task::yield_now().await;
            if tx.inner.background.receiver_count() == 0 {
                break;
            }
        }
    }
    assert_eq!(tx.inner.background.receiver_count(), 0);
    assert_eq!(written, FRAME.repeat(128));
}

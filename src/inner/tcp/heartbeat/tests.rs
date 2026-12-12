#![cfg(test)]

use super::*;
use crate::retry::{Backoff, RetrySchedule};
use crate::tcp::TcpSendOptions;
use tokio::io::{duplex, AsyncReadExt};

fn sender() -> TcpSender {
    let sender = TcpSender::new(16, 1, 16, tokio::runtime::Handle::current());
    sender.ready(1);
    sender
}

fn config() -> TcpHeartbeatConfig {
    TcpHeartbeatConfig::new(Duration::from_secs(30), |id| Ok(id.to_be_bytes().to_vec()))
        .with_response(Duration::from_secs(3), |id, frame| {
            frame == id.to_be_bytes()
        })
}

#[tokio::test(start_paused = true)]
async fn concurrent_probes_share_one_matching_generation_and_id() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats.start(config()).unwrap();
    assert!(
        matches!(heartbeats.start(config()), Err(e) if e.kind() == ErrorKind::SessionAlreadyExists)
    );
    let (mut writer, mut peer) = duplex(32);
    let application = async {
        let respond = async {
            let id = peer.read_u64().await.unwrap();
            assert_eq!(id, 1);
            assert!(!heartbeats.inbound(2, &id.to_be_bytes()).unwrap());
            assert!(!heartbeats.inbound(1, &999u64.to_be_bytes()).unwrap());
            assert!(heartbeats.inbound(1, &id.to_be_bytes()).unwrap());
        };
        let (first, second, ()) = tokio::join!(control.send_now(), control.send_now(), respond);
        first.unwrap();
        second.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(25), peer.read_u64())
                .await
                .is_err()
        );
        control.stop();
        assert_eq!(
            control.send_now().await.unwrap_err().kind(),
            ErrorKind::Cancelled
        );
        assert!(heartbeats.start(config()).is_ok());
    };
    tokio::select! {
        _ = application => {}
        result = tx.write_loop(1, &mut writer) => panic!("writer terminated early: {result:?}"),
        result = heartbeats.run(1, &tx) => panic!("heartbeat terminated early: {result:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn deferring_next_send_never_extends_current_ack_deadline_and_retry_gets_new_id() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(
            config().with_retry(
                RetrySchedule::builder()
                    .max_attempts(2)
                    .backoff(Backoff::constant(Duration::from_secs(2)))
                    .build()
                    .unwrap(),
            ),
        )
        .unwrap();
    let (mut writer, mut peer) = duplex(32);
    let application = async {
        let respond = async {
            let first = peer.read_u64().await.unwrap();
            let start = Instant::now();
            control.set_interval(Duration::from_secs(80)).unwrap();
            control.defer_next(Duration::from_secs(120)).unwrap();
            let second = peer.read_u64().await.unwrap();
            assert_eq!(start.elapsed(), Duration::from_secs(5));
            assert_eq!(second, first + 1);
            assert!(!heartbeats.inbound(1, &first.to_be_bytes()).unwrap());
            assert!(heartbeats.inbound(1, &second.to_be_bytes()).unwrap());
        };
        let (result, ()) = tokio::join!(control.send_now(), respond);
        result.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(100), peer.read_u64())
                .await
                .is_err()
        );
    };
    tokio::select! {
        _ = application => {}
        result = tx.write_loop(1, &mut writer) => panic!("writer terminated early: {result:?}"),
        result = heartbeats.run(1, &tx) => panic!("heartbeat terminated early: {result:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn exhausted_probe_requests_reconnect_and_clear_old_ack() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(config().with_failure_action(HeartbeatFailureAction::Reconnect))
        .unwrap();
    let (mut writer, mut peer) = duplex(32);
    let scenario = async {
        let (send, end, id) =
            tokio::join!(control.send_now(), heartbeats.run(1, &tx), peer.read_u64());
        assert_eq!(send.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(end.unwrap_err().kind(), ErrorKind::TimedOut);
        assert!(!heartbeats.inbound(1, &id.unwrap().to_be_bytes()).unwrap());
        tx.disconnected(1);
        tx.ready(2);
    };
    tokio::select! {
        biased;
        _ = scenario => {}
        result = tx.write_loop(1, &mut writer) => panic!("writer terminated early: {result:?}"),
    }
    let (mut writer, mut peer) = duplex(32);
    let recovered = async {
        let answer = async {
            let next = peer.read_u64().await.unwrap();
            assert_eq!(next, 2);
            assert!(!heartbeats.inbound(1, &next.to_be_bytes()).unwrap());
            assert!(heartbeats.inbound(2, &next.to_be_bytes()).unwrap());
        };
        let (sent, ()) = tokio::join!(control.send_now(), answer);
        sent.unwrap();
    };
    tokio::select! {
        _ = recovered => {}
        result = tx.write_loop(2, &mut writer) => panic!("writer terminated early: {result:?}"),
        result = heartbeats.run(2, &tx) => panic!("heartbeat terminated early: {result:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn handle_drop_and_hub_close_wake_waiters_without_detached_tasks() {
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats.start(config()).unwrap();
    drop(control);
    let replacement = heartbeats.start(config()).unwrap();
    let waiter = async {
        tokio::task::yield_now().await;
        heartbeats.close();
    };
    let (result, ()) = tokio::join!(replacement.send_now(), waiter);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Closed);
    assert!(matches!(heartbeats.start(config()), Err(e) if e.kind() == ErrorKind::Closed));
}

#[tokio::test(start_paused = true)]
async fn periodic_generation_and_reschedule_are_independent_of_send_now() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(TcpHeartbeatConfig::new(Duration::from_secs(9), |id| {
            Ok(id.to_be_bytes().to_vec())
        }))
        .unwrap();
    let (mut writer, mut peer) = duplex(32);
    let scenario = async {
        let start = Instant::now();
        assert_eq!(peer.read_u64().await.unwrap(), 1);
        assert_eq!(start.elapsed(), Duration::from_secs(9));
        control.set_interval(Duration::from_secs(2)).unwrap();
        control.defer_next(Duration::from_secs(5)).unwrap();
        assert_eq!(peer.read_u64().await.unwrap(), 2);
        assert_eq!(start.elapsed(), Duration::from_secs(14));
        drop(control);
        assert!(
            tokio::time::timeout(Duration::from_secs(20), peer.read_u64())
                .await
                .is_err()
        );
    };
    tokio::select! {
        _ = scenario => {}
        result = tx.write_loop(1, &mut writer) => panic!("writer terminated early: {result:?}"),
        result = heartbeats.run(1, &tx) => panic!("heartbeat terminated early: {result:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn disconnected_time_does_not_age_a_new_generations_heartbeat() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let _control = heartbeats
        .start(TcpHeartbeatConfig::new(Duration::from_secs(10), |id| {
            Ok(id.to_be_bytes().to_vec())
        }))
        .unwrap();
    {
        let mut run = Box::pin(heartbeats.run(1, &tx));
        tokio::select! {
            biased;
            result = &mut run => panic!("unexpected heartbeat exit: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(8)) => {}
        }
    }
    tx.disconnected(1);
    tokio::time::advance(Duration::from_secs(90)).await;
    tx.ready(2);
    let (mut writer, mut peer) = duplex(32);
    let started = Instant::now();
    tokio::select! {
        id = peer.read_u64() => { assert_eq!(id.unwrap(), 1); }
        result = tx.write_loop(2, &mut writer) => panic!("writer terminated early: {result:?}"),
        result = heartbeats.run(2, &tx) => panic!("heartbeat terminated early: {result:?}"),
    }
    assert_eq!(started.elapsed(), Duration::from_secs(10));
}

#[tokio::test]
async fn closing_unlocked_heartbeat_wakes_application_waiter() {
    use std::{
        future::Future,
        sync::atomic::AtomicBool,
        task::{Context, Wake, Waker},
    };
    struct Observer {
        heartbeats: Heartbeats,
        control: Arc<Controller>,
        woke: AtomicBool,
        unlocked: AtomicBool,
    }
    impl Wake for Observer {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let unlocked = self.heartbeats.0.registry.try_lock().is_ok()
                && self.control.schedule.try_lock().is_ok();
            self.unlocked.store(unlocked, Ordering::Relaxed);
            self.woke.store(true, Ordering::Relaxed);
        }
    }
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let hb = heartbeats.start(config()).unwrap();
    let observer = Arc::new(Observer {
        heartbeats: heartbeats.clone(),
        control: hb.controller.clone(),
        woke: AtomicBool::new(false),
        unlocked: AtomicBool::new(false),
    });
    let waker = Waker::from(observer.clone());
    let mut pending = Box::pin(hb.send_now());
    assert!(pending
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    heartbeats.close();
    assert!(observer.woke.load(Ordering::Relaxed));
    assert!(
        observer.unlocked.load(Ordering::Relaxed),
        "application waker ran with a heartbeat lock held"
    );
}

#[tokio::test(start_paused = true)]
async fn callers_share_the_first_write_deadline_across_readiness_and_queueing() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(config().with_send_timeout(Duration::from_millis(10)))
        .unwrap();
    let mut abandoned = Box::pin(control.send_now());
    assert!(futures::poll!(&mut abandoned).is_pending());
    drop(abandoned);
    tokio::time::advance(Duration::from_secs(1)).await;

    let started = Instant::now();
    let mut first = Box::pin(control.send_now());
    assert!(futures::poll!(&mut first).is_pending());
    tokio::time::advance(Duration::from_millis(7)).await;
    let mut second = Box::pin(control.send_now());
    assert!(futures::poll!(&mut second).is_pending());
    // Ready now, but no writer picks up the queued heartbeat.
    tokio::select! {
        biased;
        result = heartbeats.run(1, &tx) => panic!("heartbeat stopped: {result:?}"),
        (a, b) = async { tokio::join!(first, second) } => {
            assert_eq!(a.unwrap_err().kind(), ErrorKind::TimedOut);
            assert_eq!(b.unwrap_err().kind(), ErrorKind::TimedOut);
        }
    }
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

#[tokio::test(start_paused = true)]
async fn a_flushed_probe_gets_the_full_ack_window_after_waiting_for_ready() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(config().with_send_timeout(Duration::from_millis(10)))
        .unwrap();
    let mut wait = Box::pin(control.send_now());
    assert!(futures::poll!(&mut wait).is_pending());
    tokio::time::advance(Duration::from_millis(7)).await;
    let (mut writer, mut peer) = duplex(32);
    let respond = async {
        let id = peer.read_u64().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(heartbeats.inbound(1, &id.to_be_bytes()).unwrap());
    };
    tokio::select! {
        result = tx.write_loop(1, &mut writer) => panic!("writer stopped: {result:?}"),
        result = heartbeats.run(1, &tx) => panic!("heartbeat stopped: {result:?}"),
        (outcome, ()) = async { tokio::join!(wait, respond) } => outcome.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn expired_offline_request_preserves_the_deferred_periodic_deadline() {
    let tx = sender();
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let control = heartbeats
        .start(
            TcpHeartbeatConfig::new(Duration::from_secs(5), |id| Ok(id.to_be_bytes().to_vec()))
                .with_send_timeout(Duration::from_secs(1)),
        )
        .unwrap();
    // No generation is serving yet, and the caller drops its wait before expiry.
    let mut abandoned = Box::pin(control.send_now());
    assert!(futures::poll!(&mut abandoned).is_pending());
    drop(abandoned);
    tokio::time::advance(Duration::from_secs(2)).await;
    let delay = Duration::from_secs(100);
    control.defer_next(delay).unwrap();
    let deferred_at = Instant::now();
    let (mut writer, mut peer) = duplex(32);
    tokio::select! {
        id = peer.read_u64() => assert_eq!(id.unwrap(), 1),
        result = tx.write_loop(1, &mut writer) => panic!("writer stopped: {result:?}"),
        result = heartbeats.run(1, &tx) => panic!("heartbeat stopped: {result:?}"),
    }
    assert_eq!(deferred_at.elapsed(), delay);
}

#[tokio::test(start_paused = true)]
async fn periodic_and_manual_probes_share_priority_and_reserved_admission() {
    for (priority, expected) in [
        (None, [9, 1, 2, 3]),
        (Some(Priority::High), [9, 1, 2, 3]),
        (Some(Priority::Normal), [1, 2, 9, 3]),
        (Some(Priority::Low), [1, 2, 3, 9]),
    ] {
        for periodic in [true, false] {
            let runtime = tokio::runtime::Handle::current();
            let tx = TcpSender::new(1, 3, 3, runtime.clone());
            tx.ready(1);
            let heartbeats = Heartbeats::new(runtime);
            let interval = Duration::from_secs(1);
            let config = TcpHeartbeatConfig::new(interval, |_| Ok(vec![9]));
            let handle = heartbeats
                .start(match priority {
                    Some(level) => config.with_priority(level),
                    None => config,
                })
                .unwrap();
            for (byte, level) in [
                (1, Priority::High),
                (2, Priority::Normal),
                (3, Priority::Low),
            ] {
                tx.try_enqueue_frame_with(vec![byte], TcpSendOptions::new(level))
                    .unwrap();
            }
            let mut controller = Box::pin(heartbeats.run(1, &tx));
            let mut manual = Box::pin(handle.send_now());
            assert!(futures::poll!(&mut controller).is_pending());
            if periodic {
                tokio::time::advance(interval).await;
            } else {
                assert!(futures::poll!(&mut manual).is_pending());
            }
            assert!(futures::poll!(&mut controller).is_pending());
            let mut wire = Vec::new();
            assert!(futures::poll!(Box::pin(tx.write_loop(1, &mut wire))).is_pending());
            assert_eq!(wire, expected, "priority={priority:?}, periodic={periodic}");
            assert!(futures::poll!(&mut controller).is_pending());
            if !periodic {
                assert!(matches!(
                    futures::poll!(&mut manual),
                    std::task::Poll::Ready(Ok(()))
                ));
            }
        }
    }
}

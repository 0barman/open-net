#![cfg(test)]

use super::*;
use futures_util::poll;
use std::{
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll},
};
use tokio::io::AsyncWrite;

struct GatedWriter {
    write_budget: Arc<AtomicUsize>,
    flushable: Arc<AtomicBool>,
}

impl AsyncWrite for GatedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let amount = buf.len().min(self.write_budget.load(Ordering::Relaxed));
        if amount == 0 {
            return Poll::Pending;
        }
        self.write_budget.fetch_sub(amount, Ordering::Relaxed);
        Poll::Ready(Ok(amount))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.flushable.load(Ordering::Relaxed) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

fn setup(expects_ack: bool) -> (TcpSender, Heartbeats, TcpHeartbeatHandle) {
    let sender = TcpSender::new(64, 2, 128, tokio::runtime::Handle::current());
    sender.ready(1);
    let heartbeats = Heartbeats::new(tokio::runtime::Handle::current());
    let mut config =
        TcpHeartbeatConfig::new(Duration::from_secs(60), |id| Ok(id.to_be_bytes().to_vec()));
    if expects_ack {
        config = config.with_response(Duration::from_secs(3), |id, frame| {
            frame == id.to_be_bytes()
        });
    }
    let handle = heartbeats.start(config).unwrap();
    (sender, heartbeats, handle)
}

#[tokio::test]
async fn ack_only_matches_after_the_control_frame_was_written() {
    let (sender, heartbeats, handle) = setup(true);
    let mut request = Box::pin(handle.send_now());
    let mut generation = Box::pin(heartbeats.run(1, &sender));
    assert!(poll!(&mut request).is_pending());
    assert!(poll!(&mut generation).is_pending());
    let ack = 1u64.to_be_bytes();
    assert!(
        !heartbeats.inbound(1, &ack).unwrap(),
        "control frame still queued"
    );

    let write_budget = Arc::new(AtomicUsize::new(0));
    let flushable = Arc::new(AtomicBool::new(false));
    let mut io = GatedWriter {
        write_budget: write_budget.clone(),
        flushable: flushable.clone(),
    };
    let mut writer = Box::pin(sender.write_loop(1, &mut io));
    assert!(poll!(&mut writer).is_pending());
    assert!(
        !heartbeats.inbound(1, &ack).unwrap(),
        "writer claimed the frame but wrote no bytes"
    );
    write_budget.store(1, Ordering::Relaxed);
    assert!(poll!(&mut writer).is_pending());
    assert!(
        !heartbeats.inbound(1, &ack).unwrap(),
        "only the first byte of the probe was written"
    );
    write_budget.store(7, Ordering::Relaxed);
    assert!(poll!(&mut writer).is_pending());
    assert!(
        heartbeats.inbound(1, &ack).unwrap(),
        "a valid reply can arrive before local flush"
    );
    assert!(poll!(&mut request).is_pending());
    flushable.store(true, Ordering::Relaxed);
    assert!(poll!(&mut writer).is_pending());
    assert!(poll!(&mut generation).is_pending());
    request.await.unwrap();
}

#[tokio::test]
async fn response_immediately_followed_by_eof_preserves_only_flushed_success() {
    for (flushed, expects_ack, received_ack) in [
        (false, true, true),
        (true, true, true),
        (true, true, false),
        (false, false, false),
        (true, false, false),
    ] {
        let (sender, heartbeats, handle) = setup(expects_ack);
        #[cfg(feature = "quality-doctor")]
        let owner = crate::module::quality::QualityOwner::new(
            crate::quality::QualityDoctorConfig::detailed(),
        );
        #[cfg(feature = "quality-doctor")]
        let doctor = owner.doctor().unwrap();
        #[cfg(feature = "quality-doctor")]
        sender.bind_quality(crate::inner::tcp::quality::TcpQuality::new(owner.context()));
        let mut request = Box::pin(handle.send_now());
        let mut generation = Box::pin(heartbeats.run(1, &sender));
        assert!(poll!(&mut request).is_pending());
        assert!(poll!(&mut generation).is_pending());
        let mut io = GatedWriter {
            write_budget: Arc::new(AtomicUsize::new(8)),
            flushable: Arc::new(AtomicBool::new(flushed)),
        };
        let mut writer = Box::pin(sender.write_loop(1, &mut io));
        assert!(poll!(&mut writer).is_pending());
        if received_ack {
            assert!(heartbeats.inbound(1, &1u64.to_be_bytes()).unwrap());
        }
        // The reader reaches EOF and the supervisor retires the generation
        // before the heartbeat future gets its next poll.
        drop(generation);
        if flushed && (!expects_ack || received_ack) {
            request.await.unwrap();
        } else {
            assert_eq!(request.await.unwrap_err().kind(), ErrorKind::NotConnected);
        }
        #[cfg(feature = "quality-doctor")]
        {
            use crate::quality::{QualityOperationKind, QualityQuery};
            let snapshot = doctor
                .snapshot(QualityQuery::default().with_kind(QualityOperationKind::TcpHeartbeat))
                .unwrap();
            let [report] = snapshot.reports() else {
                panic!("expected exactly one heartbeat")
            };
            let expected = if flushed && (!expects_ack || received_ack) {
                QualityOutcome::Success
            } else {
                QualityOutcome::Failed
            };
            assert_eq!(report.outcome(), Some(expected));
            assert!(report.finished_offset().is_some());
            assert_eq!(
                report
                    .phases()
                    .iter()
                    .any(|p| p.kind() == PhaseKind::ResponseMatched),
                received_ack
            );
        }
    }
}

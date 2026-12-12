#![cfg(test)]

use super::*;
use std::error::Error;

const FRAME: [u8; 3] = [0xab, 0x12, 0x34];
const MARKER: u8 = 0xcd;

// A socket error can hide progress made by the same write. Model what each
// side observes: the peer gets a prefix, the sender gets only an error.
#[derive(Default)]
struct PrefixThenReset {
    peer_bytes: Vec<u8>,
}

impl AsyncWrite for PrefixThenReset {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.peer_bytes.push(bytes[0]);
        Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        panic!("reset stream reached flush")
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

async fn reset_after_prefix(tx: &TcpSender, generation: u64) {
    let mut writer = PrefixThenReset::default();
    let cause = tx.write_loop(generation, &mut writer).await.unwrap_err();
    assert_eq!(cause.io_kind(), Some(io::ErrorKind::ConnectionReset));
    assert_eq!(writer.peer_bytes, [FRAME[0]]);
}

async fn send_across_reset(options: TcpSendOptions) -> (Result<()>, Vec<u8>) {
    let tx = sender(FRAME.len(), 1, FRAME.len());
    let mut send = Box::pin(tx.send_frame_with(FRAME.to_vec(), options));
    admit(send.as_mut());
    reset_after_prefix(&tx, 1).await;

    tx.ready(2);
    let (mut second, mut peer) = duplex(FRAME.len() + 1);
    let finish = async {
        let sent = send.await;
        tx.send_frame(vec![MARKER], Priority::Normal).await.unwrap();
        tx.close(write_error(ErrorKind::Closed));
        sent
    };
    let write = async {
        let writer = tx.write_loop(2, &mut second).await;
        assert_eq!(writer.unwrap_err().kind(), ErrorKind::Closed);
        drop(second);
    };
    let collect = async {
        let mut wire = Vec::new();
        peer.read_to_end(&mut wire).await.unwrap();
        wire
    };
    let ((), sent, wire) = tokio::join!(write, finish, collect);
    (sent, wire)
}

fn assert_unknown_reset(sent: Result<()>) {
    let err = sent.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(err.context().stage, Some(ErrorStage::Write));
    assert_eq!(err.io_kind(), Some(io::ErrorKind::ConnectionReset));
}

#[tokio::test(start_paused = true)]
async fn unsent_only_does_not_replay_after_first_write_error_with_visible_prefix() {
    let (sent, wire) = send_across_reset(replay(ReplaySafety::UnsentOnly)).await;
    assert_eq!(wire, [MARKER]);
    assert_unknown_reset(sent);
}

#[tokio::test]
async fn idempotent_replays_entire_frame_after_first_write_error_with_visible_prefix() {
    let (sent, wire) = send_across_reset(replay(ReplaySafety::Idempotent)).await;
    assert_eq!(wire, [FRAME[0], FRAME[1], FRAME[2], MARKER]);
    sent.unwrap();
}

#[tokio::test(start_paused = true)]
async fn generation_bound_send_reports_unknown_without_replay_after_first_write_error() {
    let (sent, wire) = send_across_reset(replay(ReplaySafety::Idempotent).with_generation(1)).await;
    assert_eq!(wire, [MARKER]);
    assert_unknown_reset(sent);
}

#[tokio::test(start_paused = true)]
async fn idempotent_backoff_deadline_preserves_unknown_delivery() {
    // The new connection is ready immediately but backoff lasts 50 ms.
    let options = replay(ReplaySafety::Idempotent).with_timeout(Duration::from_millis(25));
    let (sent, wire) = send_across_reset(options).await;
    assert_eq!(wire, [MARKER]);
    let error = sent.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DeliveryUnknown);
    assert_eq!(error.context().stage, Some(ErrorStage::Write));
    let cause = error.source().unwrap().downcast_ref::<NetError>().unwrap();
    assert_eq!(cause.kind(), ErrorKind::TimedOut);
}

#[tokio::test]
async fn idempotent_stops_after_two_unconfirmed_attempts() {
    let tx = sender(FRAME.len(), 1, FRAME.len());
    let mut send = Box::pin(tx.send_frame_with(FRAME.to_vec(), replay(ReplaySafety::Idempotent)));
    admit(send.as_mut());
    reset_after_prefix(&tx, 1).await;
    tx.ready(2);
    tokio::select! {
        _ = reset_after_prefix(&tx, 2) => {}
        result = &mut send => panic!("second write was skipped: {result:?}"),
    }
    assert_unknown_reset(send.await);
}

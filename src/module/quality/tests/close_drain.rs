//! Freeze only the reader running this test. Producers use the real queue.
#![cfg(test)]
use super::*;
use std::{cell::RefCell, sync::mpsc as channel};

thread_local! {
    static PAUSE: RefCell<Option<(channel::Sender<()>, channel::Receiver<()>)>> =
        const { RefCell::new(None) };
}

pub(in crate::module::quality) fn after_budget() {
    if let Some((ready, resume)) = PAUSE.with(|p| p.take()) {
        ready.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(5)).unwrap();
    }
}

fn race(doctor: &QualityDoctor, producer: impl FnOnce()) -> Arc<QualitySnapshot> {
    let (ready, paused) = channel::channel();
    let (resume, wait) = channel::channel();
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            PAUSE.with(|p| p.replace(Some((ready, wait))));
            doctor.snapshot(QualityQuery::default()).unwrap()
        });
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        producer();
        resume.send(()).unwrap();
        reader.join().unwrap()
    })
}

#[test]
fn accepted_finish_during_snapshot_precedes_close_and_final_publication() {
    for failed in [false, true] {
        for already_observed in [false, true] {
            let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
            let guard = p.phase(PhaseKind::Connector);
            if already_observed {
                assert_eq!(report(&doctor, p.reference()).active_phases().count(), 1);
            }
            let mut sub = doctor
                .subscribe(QualitySubscriptionOptions::default())
                .unwrap();
            let snapshot = race(&doctor, || {
                guard.finish();
                p.bytes(7);
                p.result(QualityOutcome::Success);
                p.finish();
                if failed {
                    doctor.inner.fail()
                } else {
                    owner.close()
                }
            });
            let r = &snapshot.reports()[0];
            assert_eq!(r.state(), QualityObservationState::Completed);
            assert_eq!(r.outcome(), Some(QualityOutcome::Success));
            assert_eq!(r.payload_bytes(), 7);
            assert!(!r.possibly_incomplete());
            assert_eq!(r.phase_activity()[0].state(), QualityPhaseState::Ended);
            assert!(r.result_offset().unwrap() <= r.finished_offset().unwrap());
            assert_eq!(snapshot.counters().ingress_dropped(), 0);
            assert_eq!(snapshot.counters().orphan_events(), 0);
            let mut seen = 0;
            loop {
                match sub.try_recv().unwrap() {
                    QualityUpdate::ReportUpdated(_) if seen == 0 => {}
                    QualityUpdate::ReportCompleted(v) => {
                        assert_eq!(v.outcome(), r.outcome());
                        assert_eq!(v.revision(), r.revision());
                        seen += 1;
                    }
                    QualityUpdate::Closed => break,
                    other => panic!("unexpected update {other:?}"),
                }
            }
            assert_eq!(seen, 1);
            assert!(matches!(sub.try_recv(), Err(QualityTryRecvError::Closed)));
            assert_eq!(report(&doctor, p.reference()).revision(), r.revision());
        }
    }
}

#[test]
fn rejected_finish_in_current_drain_recovers_before_shutdown() {
    let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
    let _ = report(&doctor, p.reference());
    let snapshot = race(&doctor, || {
        let _reject = reject(&doctor);
        p.bytes(42);
        p.result(QualityOutcome::Timeout);
        p.finish();
        owner.close();
    });
    let r = &snapshot.reports()[0];
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(r.outcome(), Some(QualityOutcome::Timeout));
    assert_eq!(r.payload_bytes(), 42);
    assert!(r.possibly_incomplete());
    let c = snapshot.counters();
    assert_eq!((c.result_recovered(), c.finish_recovered()), (1, 1));
    assert_eq!(c.records_expired(), 0);
    assert_eq!(c.ingress_dropped(), 2);
}

#[test]
fn begin_and_finish_in_next_batch_reach_subscriber_before_closed() {
    let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
    let mut sub = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    let snapshot = race(&doctor, || {
        let other = owner.context().begin(protocol(), operation(), 8).unwrap();
        other.result(QualityOutcome::Success);
        other.finish();
        owner.close();
    });
    assert_eq!(snapshot.reports().len(), 2);
    assert_eq!(
        report(&doctor, p.reference()).state(),
        QualityObservationState::OwnerClosed
    );
    let mut completed = Vec::new();
    loop {
        match sub.try_recv().unwrap() {
            QualityUpdate::Closed => break,
            QualityUpdate::ReportCompleted(r) => completed.push((r.client_id(), r.state())),
            _ => {}
        }
    }
    completed.sort_by_key(|r| r.0);
    assert_eq!(
        completed,
        [
            (7, QualityObservationState::OwnerClosed),
            (8, QualityObservationState::Completed)
        ]
    );
}

#[test]
fn close_defers_final_notification_while_an_admitted_writer_publishes_fallback() {
    let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
    p.result(QualityOutcome::Success);
    let _ = report(&doctor, p.reference());
    let mut sub = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    // Hold the same submission guard used between a rejected Finish and end.set().
    let writing = doctor.inner.enter().unwrap();
    p.lease.lifecycle.finished.store(true, Ordering::Release);
    owner.close();
    assert!(doctor.inner.enter().is_none());
    assert!(matches!(sub.try_recv(), Err(QualityTryRecvError::Empty)));
    assert!(!doctor.inner.store.lock().unwrap().closed);
    p.lease.fallback(doctor.inner.now(), false);
    doctor.inner.active_probes.fetch_sub(1, Ordering::Relaxed);
    drop(writing);
    let Ok(QualityUpdate::ReportCompleted(r)) = sub.try_recv() else {
        panic!("missing terminal report")
    };
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(r.outcome(), Some(QualityOutcome::Success));
    assert!(r.possibly_incomplete());
    assert!(matches!(sub.try_recv(), Ok(QualityUpdate::Closed)));
    assert_eq!(counters(&doctor).finish_recovered(), 1);
}

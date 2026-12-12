//! A subscriber must recover after backpressure and terminate on store failure.
#![cfg(test)]
use super::*;

fn drain(sub: &mut QualitySubscription, gaps: &mut Vec<u64>) -> Vec<QualityReportRef> {
    let mut reports = Vec::new();
    loop {
        match sub.try_recv() {
            Ok(QualityUpdate::ReportCompleted(report)) => {
                assert_eq!(report.outcome(), Some(QualityOutcome::Success));
                assert!(!report.possibly_incomplete());
                reports.push(report.reference());
            }
            Ok(QualityUpdate::Gap(gap)) => {
                assert_eq!(gap.scope(), QualityGapScope::Subscription);
                gaps.push(gap.dropped());
            }
            Err(QualityTryRecvError::Empty) => return reports,
            other => panic!("unexpected subscription update: {other:?}"),
        }
    }
}

fn check_recovery(capacity: usize, overflow: usize) {
    let owner = QualityOwner::new(QualityDoctorConfig::detailed());
    let doctor = owner.doctor().unwrap();
    let mut slow = doctor
        .subscribe(QualitySubscriptionOptions::default().with_capacity(capacity))
        .unwrap();
    let mut fast = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    let mut publish = || {
        let probe = owner.context().begin(protocol(), operation(), 7).unwrap();
        probe.result(QualityOutcome::Success);
        probe.finish();
        let mut gaps = Vec::new();
        assert_eq!(drain(&mut fast, &mut gaps), [probe.reference()]);
        assert!(gaps.is_empty());
        probe.reference()
    };
    let buffered: Vec<_> = (0..capacity).map(|_| publish()).collect();
    for _ in 0..overflow {
        publish();
    }
    let mut gaps = Vec::new();
    assert_eq!(drain(&mut slow, &mut gaps), buffered);
    // Even after a gap, one new report per fully drained batch fits in one
    // slot. A gap must not create another drop, perpetuating the overflow.
    for _ in 0..16 {
        let expected = publish();
        assert_eq!(drain(&mut slow, &mut gaps), [expected]);
    }
    assert_eq!(gaps, [overflow as u64]);
    let counts = counters(&doctor);
    assert_eq!(counts.subscriber_dropped(), overflow as u64);
    assert_eq!(counts.ingress_dropped(), 0);
    owner.close();
    for sub in [&mut slow, &mut fast] {
        assert!(matches!(sub.try_recv(), Ok(QualityUpdate::Closed)));
        assert!(matches!(sub.try_recv(), Err(QualityTryRecvError::Closed)));
    }
}

#[test]
fn single_slot_recovers_after_one_dropped_completion() {
    check_recovery(1, 1);
}

#[test]
fn single_slot_coalesces_loss_without_starving_later_completions() {
    check_recovery(1, 4);
}

#[test]
fn two_slot_and_default_subscriptions_recover_without_harming_fast_reader() {
    for capacity in [2, QualitySubscriptionOptions::default().capacity] {
        check_recovery(capacity, 3);
    }
}

fn poison_store(doctor: &QualityDoctor) {
    let result = std::panic::catch_unwind(|| {
        let _guard = doctor.inner.store.lock().unwrap();
        panic!("intentional report store poisoning");
    });
    assert!(result.is_err());
    assert!(doctor.inner.store.is_poisoned());
}

#[test]
fn poisoned_store_preserves_buffered_report_then_terminates_both_readers() {
    let (_owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut buffered = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    probe.result(QualityOutcome::Success);
    probe.finish();
    let expected = report(&doctor, probe.reference());
    let mut empty = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    poison_store(&doctor);
    let Ok(QualityUpdate::ReportCompleted(actual)) = buffered.try_recv() else {
        panic!("buffered completion lost on store failure");
    };
    assert_eq!(actual.reference(), expected.reference());
    assert_eq!(actual.outcome(), Some(QualityOutcome::Success));
    assert_eq!(doctor.state(), QualityDoctorState::Failed);
    assert!(matches!(
        doctor.snapshot(Default::default()),
        Err(QualityError::CollectorFailed)
    ));
    for sub in [&mut buffered, &mut empty] {
        assert!(matches!(sub.try_recv(), Err(QualityTryRecvError::Closed)));
    }
}

#[tokio::test(start_paused = true)]
async fn poisoned_store_stops_async_polling_even_after_owner_close() {
    let (owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut buffered = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    probe.result(QualityOutcome::Success);
    probe.finish();
    report(&doctor, probe.reference());
    let mut empty = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    poison_store(&doctor);
    owner.close();
    let deadline = Duration::from_secs(1);
    assert!(matches!(
        tokio::time::timeout(deadline, buffered.recv()).await,
        Ok(Ok(Some(QualityUpdate::ReportCompleted(_))))
    ));
    for sub in [&mut empty, &mut buffered] {
        let end = tokio::time::timeout(deadline, sub.recv()).await;
        assert!(
            matches!(end, Ok(Ok(None))),
            "polling did not terminate: {end:?}"
        );
    }
    assert_eq!(doctor.state(), QualityDoctorState::Failed);
}

#[tokio::test(start_paused = true)]
async fn single_slot_returns_gap_in_order_across_sync_and_async_reads() {
    let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
    let mut sub = doctor
        .subscribe(QualitySubscriptionOptions::default().with_capacity(1))
        .unwrap();
    let _ = report(&doctor, p.reference());
    p.mark(PhaseKind::ResponseHeaders);
    let _ = report(&doctor, p.reference());
    assert!(matches!(
        sub.try_recv(),
        Ok(QualityUpdate::ReportUpdated(_))
    ));
    p.result(QualityOutcome::Success);
    p.finish();
    let _ = report(&doctor, p.reference());
    let Ok(Ok(Some(QualityUpdate::Gap(gap)))) =
        tokio::time::timeout(Duration::from_secs(1), sub.recv()).await
    else {
        panic!("missing gap")
    };
    assert_eq!(gap.dropped(), 1);
    assert!(matches!(
        sub.try_recv(),
        Ok(QualityUpdate::ReportCompleted(_))
    ));
    assert_eq!(counters(&doctor).subscriber_dropped(), 1);
    owner.close();
    assert!(matches!(sub.try_recv(), Ok(QualityUpdate::Closed)));
}

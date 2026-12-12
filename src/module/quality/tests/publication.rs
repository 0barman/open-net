//! Count only copies made for publication. Lookups and caller-owned snapshots
//! still return independent copies of the retained reports.
#![cfg(test)]
use super::*;

fn copies(doctor: &QualityDoctor) -> usize {
    doctor.inner.store.lock().unwrap().report_copies
}

fn filtered(doctor: &QualityDoctor, client: u64) -> QualitySubscription {
    doctor
        .subscribe(
            QualitySubscriptionOptions::default()
                .with_filter(QualityQuery::default().with_client_id(client)),
        )
        .unwrap()
}

fn check_no_copies(doctor: &QualityDoctor, probe: &QualityProbe) {
    let guard = probe.phase(PhaseKind::ExecuteToHeaders);
    let running = report(doctor, probe.reference());
    assert_eq!(running.active_phases().count(), 1);
    guard.finish();
    probe.result(QualityOutcome::Success);
    probe.finish();
    let completed = report(doctor, probe.reference());
    assert_eq!(completed.state(), QualityObservationState::Completed);
    assert_eq!(completed.outcome(), Some(QualityOutcome::Success));
    assert_eq!(
        completed.phase_activity()[0].state(),
        QualityPhaseState::Ended
    );
    assert!(!completed.possibly_incomplete());
    assert_eq!(copies(doctor), 0);
}

#[test]
fn no_subscribers_need_no_publication_copies() {
    let (_owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    check_no_copies(&doctor, &probe);
}

#[test]
fn nonmatching_subscribers_skip_copies_but_still_receive_close() {
    let (owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut other = filtered(&doctor, 8);
    check_no_copies(&doctor, &probe);
    assert!(matches!(other.try_recv(), Err(QualityTryRecvError::Empty)));
    owner.close();
    assert!(matches!(other.try_recv(), Ok(QualityUpdate::Closed)));
    assert!(matches!(other.try_recv(), Err(QualityTryRecvError::Closed)));
}

#[test]
fn closed_receiver_is_pruned_without_copying_its_report() {
    let (_owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut sub = filtered(&doctor, 7);
    // Stop between receiver closure and removal from the subscriber list.
    sub.inner.receiver.close();
    check_no_copies(&doctor, &probe);
    assert!(doctor.inner.store.lock().unwrap().subscribers.is_empty());
    assert_eq!(counters(&doctor).subscriber_dropped(), 0);
}

#[test]
fn matching_subscribers_share_one_immutable_copy_per_changed_report() {
    let (_owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut other = filtered(&doctor, 8);
    let mut first = filtered(&doctor, 7);
    let mut second = doctor
        .subscribe(QualitySubscriptionOptions::default())
        .unwrap();
    let guard = probe.phase(PhaseKind::ExecuteToHeaders);
    let updated = |sub: &mut QualitySubscription| match sub.try_recv() {
        Ok(QualityUpdate::ReportUpdated(r)) => r,
        update => panic!("expected running report, got {update:?}"),
    };
    let running = updated(&mut first);
    assert!(Arc::ptr_eq(&running, &updated(&mut second)));
    assert_eq!(copies(&doctor), 1);
    guard.finish();
    probe.result(QualityOutcome::Success);
    probe.finish();
    let completed = |sub: &mut QualitySubscription| match sub.try_recv() {
        Ok(QualityUpdate::ReportCompleted(r)) => r,
        update => panic!("expected completed report, got {update:?}"),
    };
    let done = completed(&mut second);
    assert!(Arc::ptr_eq(&done, &completed(&mut first)));
    assert_eq!(running.reference(), done.reference());
    assert_eq!(running.active_phases().count(), 1);
    assert_eq!(done.active_phases().count(), 0);
    assert_eq!(done.outcome(), Some(QualityOutcome::Success));
    assert!(matches!(other.try_recv(), Err(QualityTryRecvError::Empty)));
    assert_eq!(copies(&doctor), 2);
}

#[test]
fn full_subscription_preserves_gap_before_the_next_shared_report() {
    let (_owner, doctor, probe) = fixture(QualityDoctorConfig::detailed());
    let mut slow = doctor
        .subscribe(QualitySubscriptionOptions::default().with_capacity(2))
        .unwrap();
    let mut fast = filtered(&doctor, 7);
    for _ in 0..3 {
        probe.mark(PhaseKind::ResponseHeaders);
        assert!(matches!(
            fast.try_recv(),
            Ok(QualityUpdate::ReportUpdated(_))
        ));
    }
    for _ in 0..2 {
        assert!(matches!(
            slow.try_recv(),
            Ok(QualityUpdate::ReportUpdated(_))
        ));
    }
    probe.result(QualityOutcome::Success);
    probe.finish();
    let Ok(QualityUpdate::Gap(gap)) = slow.try_recv() else {
        panic!("missing subscription gap");
    };
    assert_eq!(gap.scope(), QualityGapScope::Subscription);
    assert_eq!(gap.dropped(), 1);
    let Ok(QualityUpdate::ReportCompleted(a)) = slow.try_recv() else {
        panic!("missing completion after gap");
    };
    let Ok(QualityUpdate::ReportCompleted(b)) = fast.try_recv() else {
        panic!("unaffected subscription lost its completion");
    };
    assert!(Arc::ptr_eq(&a, &b));
    assert!(!a.possibly_incomplete());
    assert_eq!(copies(&doctor), 4);
    let counts = counters(&doctor);
    assert_eq!(counts.subscriber_dropped(), 1);
    assert_eq!(counts.ingress_dropped(), 0);
}

//! Publicly observable consequences of saturation, cancellation and concurrent reads.
#![cfg(test)]
use super::*;

fn small() -> (QualityOwner, QualityDoctor, QualityProbe) {
    fixture(
        QualityDoctorConfig::detailed().with_limits(
            QualityLimits::default()
                .with_ingress_capacity(1)
                .with_retention(Duration::from_secs(2))
                .with_window(Duration::from_secs(2)),
        ),
    )
}

#[tokio::test(start_paused = true)]
async fn full_queue_preserves_first_result_finish_bytes_and_actual_timestamps() {
    let (_owner, doctor, probe) = small();
    // Begin fills the queue. An admitted operation must retain both facts.
    tokio::time::advance(Duration::from_millis(12)).await;
    probe.failure(
        crate::error::ErrorKind::TimedOut,
        Some(crate::error::ErrorStage::Write),
    );
    probe.result(QualityOutcome::Success);
    tokio::time::advance(Duration::from_millis(7)).await;
    probe.bytes(42);
    probe.finish();
    probe.finish();
    tokio::time::advance(Duration::from_millis(100)).await;
    let r = report(&doctor, probe.reference());
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(r.outcome(), Some(QualityOutcome::Timeout));
    assert!(r.failure().is_some());
    assert_eq!(r.payload_bytes(), 42);
    assert_eq!(r.result_offset(), Some(Duration::from_millis(12)));
    assert_eq!(r.finished_offset(), Some(Duration::from_millis(19)));
    assert!(r.possibly_incomplete());
    assert_eq!(doctor.inner.active_probes.load(Ordering::Acquire), 0);
}

#[tokio::test(start_paused = true)]
async fn saturation_does_not_turn_finished_work_into_expiry() {
    let (_owner, doctor, probe) = small();
    report(&doctor, probe.reference());
    probe.result(QualityOutcome::Success);
    probe.finish();
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(counters(&doctor).records_expired(), 0);
    assert_eq!(counters(&doctor).records_evicted(), 1);
}

#[tokio::test(start_paused = true)]
async fn recovered_finishes_obey_history_and_ttl_boundaries() -> Result<(), &'static str> {
    let limits = QualityLimits::default()
        .with_ingress_capacity(1)
        .with_history_capacity(1);
    let ttl = limits.retention();
    let owner = QualityOwner::new(QualityDoctorConfig::detailed().with_limits(limits));
    let doctor = owner.doctor().ok_or("missing doctor")?;
    let context = owner.context();
    let begin = || {
        context
            .begin(protocol(), operation(), 7)
            .ok_or("begin failed")
    };
    let state = |probe: &QualityProbe| match doctor.lookup(&probe.reference()) {
        QualityLookup::Available(report) => Some(report.state()),
        _ => None,
    };

    // Begin fills ingress, so both finishes reach history through reconcile.
    let first = begin()?;
    first.finish();
    doctor.inner.drive();
    let second = begin()?;
    second.finish();
    let tick = Duration::from_nanos(1);
    tokio::time::advance(ttl.saturating_sub(tick)).await;
    if !matches!(doctor.lookup(&first.reference()), QualityLookup::Evicted)
        || state(&second) != Some(QualityObservationState::Completed)
    {
        return Err("history must retain only the newest completion before TTL");
    }

    let active = begin()?;
    tokio::time::advance(tick).await;
    if !matches!(doctor.lookup(&second.reference()), QualityLookup::Evicted)
        || state(&active) != Some(QualityObservationState::InProgress)
    {
        return Err("only the completed report is due at collector TTL");
    }
    tokio::time::advance(ttl).await;
    if state(&active) != Some(QualityObservationState::Expired) {
        return Err("overdue active report did not expire");
    }
    Ok(())
}

#[test]
fn final_drop_closes_abandoned_observation_only_after_last_clone() {
    let (_owner, doctor, probe) = small();
    let id = probe.reference();
    let copy = probe.clone();
    drop(probe);
    assert_eq!(
        report(&doctor, id).state(),
        QualityObservationState::InProgress
    );
    drop(copy);
    let r = report(&doctor, id);
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(r.outcome(), Some(QualityOutcome::Unknown));
    assert!(r.possibly_incomplete());
    assert_eq!(doctor.inner.active_probes.load(Ordering::Acquire), 0);
}

#[test]
fn a_lost_milestone_does_not_taint_a_different_active_report() {
    let (owner, doctor, a) = small();
    report(&doctor, a.reference());
    let b = owner.context().begin(protocol(), operation(), 19).unwrap();
    a.mark(PhaseKind::FirstBodyChunk);
    assert!(report(&doctor, a.reference()).possibly_incomplete());
    assert!(!report(&doctor, b.reference()).possibly_incomplete());
    b.result(QualityOutcome::Success);
    report(&doctor, b.reference());
    b.finish();
    assert!(!report(&doctor, b.reference()).possibly_incomplete());
}

#[test]
fn eight_producers_and_a_reader_do_not_lose_unsaturated_submissions() {
    let (owner, doctor, first) = fixture(
        QualityDoctorConfig::detailed().with_limits(
            QualityLimits::default()
                .with_ingress_capacity(8192)
                .with_history_capacity(1024)
                .with_active_capacity(1024),
        ),
    );
    first.result(QualityOutcome::Success);
    first.finish();
    let barrier = std::sync::Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let ctx = owner.context();
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..100 {
                    if let Some(p) = ctx.begin(protocol(), operation(), 1) {
                        p.mark(PhaseKind::FirstBodyChunk);
                        p.result(QualityOutcome::Success);
                        p.finish();
                    }
                }
            });
        }
        barrier.wait();
        for _ in 0..6 {
            let _ = counters(&doctor);
        }
    });
    let c = counters(&doctor);
    assert_eq!(c.ingress_queue_full_dropped(), 0);
    assert_eq!(c.ingress_dropped(), 0);
    assert_eq!(c.records_observed(), 801);
    assert_eq!(c.records_expired(), 0);
}

#[test]
fn lost_phase_end_without_summary_only_marks_the_owning_probe() {
    let (owner, doctor, a) = fixture(QualityDoctorConfig::detailed());
    let b = owner.context().begin(protocol(), operation(), 9).unwrap();
    let phase = a.phase(PhaseKind::ExecuteToHeaders);
    report(&doctor, a.reference());
    let withheld = doctor.inner.drop_summaries.lock().unwrap();
    let saturation = reject(&doctor);
    drop(phase);
    drop(saturation);
    drop(withheld);
    let s = doctor.snapshot(QualityQuery::default()).unwrap();
    assert_eq!(s.counters().drop_summaries_lost(), 1);
    assert_eq!(s.counters().phase_events_dropped(), 1);
    assert!(report(&doctor, a.reference()).possibly_incomplete());
    assert!(!report(&doctor, b.reference()).possibly_incomplete());
}

#[test]
fn recovered_finish_precedes_owner_close_without_reopening_the_record() {
    let (owner, doctor, p) = small();
    let id = p.reference();
    p.result(QualityOutcome::Cancelled);
    p.finish();
    owner.close();
    for _ in 0..3 {
        let seen = report(&doctor, id);
        assert_eq!(seen.state(), QualityObservationState::Completed);
        assert_eq!(seen.outcome(), Some(QualityOutcome::Cancelled));
        let c = counters(&doctor);
        assert_eq!((c.result_dropped(), c.finish_dropped()), (1, 1));
        assert_eq!((c.result_recovered(), c.finish_recovered()), (1, 1));
        assert_eq!(c.unfinished_on_drop(), 0);
    }
    assert!(doctor.inner.store.lock().unwrap().pending.is_empty());
}

#[test]
fn fallback_does_not_pass_preceding_facts_still_queued_in_the_next_batch() {
    let (_owner, doctor, p) = small();
    report(&doctor, p.reference());
    p.attempt(7);
    // The current reader froze an empty batch before this attempt and
    // dropped Finish. Reconcile must wait for the following reader.
    let drain = doctor.inner.drain.load(Ordering::Acquire);
    p.finish();
    let mut store = doctor.inner.store.lock().unwrap();
    store.reconcile(drain, &mut Vec::new());
    assert_eq!(
        store.records[&p.reference().id].state(),
        QualityObservationState::InProgress
    );
    drop(store);
    let r = report(&doctor, p.reference());
    assert_eq!(r.associations().attempt(), Some(7));
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(counters(&doctor).orphan_events(), 0);
}

#[test]
fn abandoned_probe_is_bounded_and_does_not_replace_a_selected_failure() {
    let config = QualityDoctorConfig::detailed().with_limits(
        QualityLimits::default()
            .with_active_capacity(1)
            .with_ingress_capacity(16)
            .with_history_capacity(2),
    );
    let (owner, doctor, p) = fixture(config);
    let id = p.reference();
    p.result(QualityOutcome::Failed);
    drop(p);
    let q = owner.context().begin(protocol(), operation(), 2).unwrap();
    let r = report(&doctor, id);
    assert_eq!(r.state(), QualityObservationState::Completed);
    assert_eq!(r.outcome(), Some(QualityOutcome::Failed));
    assert_eq!(counters(&doctor).unfinished_on_drop(), 1);
    assert_eq!(doctor.inner.store.lock().unwrap().pending.len(), 1);
    drop(q);
    for i in 0..200 {
        let p = owner.context().begin(protocol(), operation(), i).unwrap();
        drop(p);
        let _ = counters(&doctor);
    }
    let state = doctor.inner.store.lock().unwrap();
    assert_eq!(state.records.len(), 2);
    assert!(state.pending.is_empty());
    assert_eq!(state.counters.records_expired(), 0);
    assert_eq!(state.counters.unfinished_on_drop(), 202);
}

#[tokio::test(start_paused = true)]
async fn result_producer_resuming_after_finish_cannot_backdate_success() {
    for saturated in [false, true] {
        let (_owner, doctor, p) = small();
        if !saturated {
            report(&doctor, p.reference());
        }
        // A producer has passed emit()'s first finished check. Resume it
        // after another clone finalized the probe but before the reader drains.
        p.finish();
        tokio::time::advance(Duration::from_millis(2)).await;
        p.emit_open(EventKind::Result {
            outcome: QualityOutcome::Success,
            failure: None,
            http_status: None,
        });
        let observed = report(&doctor, p.reference());
        assert_eq!(observed.state(), QualityObservationState::Completed);
        assert_eq!(observed.outcome(), None);
        assert_eq!(observed.result_offset(), None);
        assert!(observed.possibly_incomplete());
    }
}

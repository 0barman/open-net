//! Memory budget and observable semantics of queued phase snapshots.
#![cfg(test)]
use super::*;

#[test]
#[cfg(target_pointer_width = "64")]
fn event_and_queue_stamp_fit_in_160_bytes() {
    // ArrayQueue stores an atomic stamp next to each inline event. Account
    // for alignment too, so 65,536 slots cost at most 10 MiB on this target.
    use std::alloc::Layout;
    use std::sync::atomic::AtomicUsize;
    let event = Layout::new::<Event>();
    let (slot, _) = Layout::new::<AtomicUsize>().extend(event).unwrap();
    let bytes = slot.pad_to_align().size();
    eprintln!("event={} bytes, slot={bytes} bytes", event.size());
    assert!(
        bytes <= 160,
        "event={} bytes, slot={bytes} bytes",
        event.size()
    );
}

fn values(a: &QualityAssociations) -> [Option<u64>; 6] {
    [
        a.attempt(),
        a.hop(),
        a.connection(),
        a.session(),
        a.cycle(),
        a.operation(),
    ]
}

fn associate(p: &QualityProbe, ids: [u64; 6]) {
    p.attempt(ids[0]);
    p.hop(ids[1]);
    p.connection(ids[2]);
    p.session(ids[3]);
    p.cycle(ids[4]);
    p.operation(ids[5]);
}

#[test]
fn overlapping_intervals_and_milestones_keep_their_original_associations() {
    let (owner, doctor, p) = fixture(QualityDoctorConfig::detailed());
    let parent = owner.context().begin(protocol(), operation(), 8).unwrap();
    p.parent(parent.reference());
    parent.finish();
    p.mark(PhaseKind::ResponseHeaders);
    let first = [0, 2, 1 << 40, 4, 5, u64::MAX - 1];
    let second = [11, 0, 13, u64::MAX - 1, 15, 16];
    associate(&p, first);
    let guard = p.phase(PhaseKind::Connector);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            associate(&p, second);
            let other = p.phase(PhaseKind::Connector);
            p.mark(PhaseKind::ResponseHeaders);
            // The report can store MAX. The phase counters encode id + 1,
            // so an unencodable update leaves the last snapshot value intact.
            associate(&p, [u64::MAX; 6]);
            p.mark(PhaseKind::ResponseHeaders);
            other.finish();
        });
    });
    guard.finish();
    p.result(QualityOutcome::Success);
    p.finish();
    let r = report(&doctor, p.reference());
    assert_eq!(r.associations().parent(), Some(parent.reference()));
    assert_eq!(values(r.associations()), [Some(u64::MAX); 6]);
    assert_eq!(r.phases().len(), 5);
    assert_eq!(r.phase_activity().len(), 2);
    assert_eq!(values(r.phases()[0].associations()), [None; 6]);
    for milestone in &r.phases()[1..3] {
        assert_eq!(milestone.end_offset(), None);
        assert_eq!(values(milestone.associations()), second.map(Some));
    }
    for (index, expected) in [first, second].into_iter().enumerate() {
        let activity = &r.phase_activity()[index];
        let interval = &r.phases()[4 - index];
        assert_eq!(activity.instance_id(), interval.instance_id());
        assert_eq!(activity.state(), QualityPhaseState::Ended);
        assert_eq!(values(activity.associations()), expected.map(Some));
        assert_eq!(values(interval.associations()), expected.map(Some));
        assert_eq!(activity.associations().parent(), None);
    }
    assert!(r
        .phases()
        .iter()
        .all(|phase| phase.associations().parent().is_none()));
    assert!(!r.possibly_incomplete());
    assert_eq!(counters(&doctor).ingress_dropped(), 0);
}

#[test]
fn recovered_end_uses_original_fields_even_when_the_next_guard_has_no_id() {
    let (_owner, doctor, p) = fixture(
        QualityDoctorConfig::detailed().with_limits(QualityLimits::default().with_max_phases(1)),
    );
    let first = [0, 1, 2, 3, 4, u64::MAX - 1];
    associate(&p, first);
    let guard = {
        let _full = reject(&doctor);
        p.phase(PhaseKind::Connector)
    };
    associate(&p, [99; 6]);
    p.phase(PhaseKind::Connector).finish();
    guard.finish();
    p.result(QualityOutcome::Success);
    p.finish();
    let r = report(&doctor, p.reference());
    assert_eq!(r.dropped_phases(), 1);
    assert_eq!(r.phases().len(), 1);
    assert_eq!(r.phase_activity().len(), 1);
    let a = &r.phase_activity()[0];
    assert!(!a.start_observed());
    assert_eq!(a.instance_id(), r.phases()[0].instance_id());
    assert_eq!(values(a.associations()), first.map(Some));
    assert_eq!(values(r.phases()[0].associations()), first.map(Some));
    assert_eq!(values(r.associations()), [Some(99); 6]);
    assert!(r.possibly_incomplete());
    assert_eq!(counters(&doctor).ingress_dropped(), 1);
}

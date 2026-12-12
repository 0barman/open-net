//! Passive WS observation ownership. Allocated only for an activated doctor.
use crate::api::quality::{PhaseKind, QualityOutcome};
use crate::module::quality::QualityProbe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// Unwinding/dropped futures are unknown observations, never inferred cancellation.
pub(crate) struct QualityScope {
    pub(crate) probe: Option<QualityProbe>,
    pub(crate) outcome: QualityOutcome,
}
impl QualityScope {
    pub(crate) fn new(probe: Option<QualityProbe>) -> Self {
        Self {
            probe,
            outcome: QualityOutcome::Unknown,
        }
    }
}
impl Drop for QualityScope {
    fn drop(&mut self) {
        if let Some(probe) = &self.probe {
            probe.result(self.outcome);
            probe.finish();
        }
    }
}

pub(crate) struct QualityOperation {
    pub(crate) probe: QualityProbe,
    // Publication and each outstanding writer own one reservation. Their
    // releases must agree on a single last owner even on weakly ordered CPUs.
    pending: AtomicUsize,
    published: AtomicBool,
}

pub(crate) struct QualityPublication {
    pub(crate) observation: Arc<QualityOperation>,
    pub(crate) outcome: QualityOutcome,
    pub(crate) failure: Option<(crate::error::ErrorKind, Option<crate::error::ErrorStage>)>,
    pub(crate) deferred: bool,
}
impl QualityPublication {
    pub(crate) fn select(&self) {
        match self.failure {
            Some((kind, stage)) => self.observation.probe.failure(kind, stage),
            None => self.observation.probe.result(self.outcome),
        }
        self.observation.probe.mark(PhaseKind::ResultSelected);
    }
    pub(crate) fn publish(self) {
        if !self.deferred {
            self.observation.published();
        }
    }
}

impl QualityOperation {
    pub(crate) fn new(probe: QualityProbe) -> Arc<Self> {
        Arc::new(Self {
            probe,
            pending: AtomicUsize::new(1),
            published: AtomicBool::new(false),
        })
    }
    pub(crate) fn observe_scope(self: &Arc<Self>) -> QualityActivityGuard {
        self.pending.fetch_add(1, Ordering::Relaxed);
        QualityActivityGuard(self.clone())
    }
    pub(crate) fn published(&self) {
        // This flag only rejects duplicate delivery callbacks. The pending
        // count alone decides when both delivery and writing have finished.
        if self.published.swap(true, Ordering::Relaxed) {
            return;
        }
        self.probe.mark(PhaseKind::DeliveryFinished);
        self.release();
    }
    fn release(&self) {
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.probe.finish();
        }
    }
}

pub(crate) struct QualityActivityGuard(Arc<QualityOperation>);
impl Drop for QualityActivityGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::quality::{
        QualityDoctorConfig, QualityLookup, QualityObservationState, QualityOperationKind,
        QualityProtocol, QualityQuery,
    };
    use crate::module::quality::QualityOwner;
    use std::sync::Barrier;

    fn operation(owner: &QualityOwner) -> Arc<QualityOperation> {
        let probe = owner
            .context()
            .begin(
                QualityProtocol::WebSocket,
                QualityOperationKind::WsMessage,
                1,
            )
            .unwrap();
        probe.result(QualityOutcome::Success);
        QualityOperation::new(probe)
    }

    #[test]
    fn ws_delivery_waits_for_every_writer_and_releases_publication_only_once() {
        let owner = QualityOwner::new(QualityDoctorConfig::detailed());
        let doctor = owner.doctor().unwrap();
        for publish_first in [true, false] {
            let op = operation(&owner);
            let first = op.observe_scope();
            let last = op.observe_scope();
            drop(first);
            let state = || {
                let QualityLookup::Available(report) = doctor.lookup(&op.probe.reference()) else {
                    panic!("missing WS report")
                };
                report
            };
            if publish_first {
                op.published();
                op.published();
                assert_eq!(state().state(), QualityObservationState::InProgress);
                drop(last);
            } else {
                drop(last);
                assert_eq!(state().state(), QualityObservationState::InProgress);
                op.published();
            }
            let report = state();
            assert_eq!(report.state(), QualityObservationState::Completed);
            assert_eq!(
                report
                    .phases()
                    .iter()
                    .filter(|p| p.kind() == PhaseKind::DeliveryFinished)
                    .count(),
                1
            );
        }
    }

    #[test]
    fn ws_delivery_racing_last_scope_finishes_while_receipts_are_retained() {
        let owner = QualityOwner::new(QualityDoctorConfig::detailed());
        let doctor = owner.doctor().unwrap();
        let ops: Vec<_> = (0..64).map(|_| operation(&owner)).collect();
        let writers: Vec<_> = ops.iter().map(QualityOperation::observe_scope).collect();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for writer in writers {
                    barrier.wait();
                    drop(writer);
                }
            });
            for op in &ops {
                barrier.wait();
                op.published();
            }
        });
        let snapshot = doctor.snapshot(QualityQuery::default()).unwrap();
        assert_eq!(snapshot.reports().len(), ops.len());
        assert!(snapshot.reports().iter().all(|r| {
            r.state() == QualityObservationState::Completed
                && r.outcome() == Some(QualityOutcome::Success)
                && !r.possibly_incomplete()
        }));
        assert_eq!(snapshot.counters().ingress_dropped(), 0);
        assert_eq!(snapshot.counters().unfinished_on_drop(), 0);
    }
}

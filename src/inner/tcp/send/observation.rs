//! One operation per logical frame, including retries. The admission owns it so
//! detached writes, cancelled futures and an unobserved receipt all retire it.
use super::{
    queue::{Admission, Queue},
    Priority, ReplaySafety, TcpSender,
};
use crate::{
    api::quality::{PhaseKind, QualityOperationKind, QualityOutcome},
    inner::tcp::quality::TcpQuality,
    module::quality::{QualityPhaseGuard, QualityProbe},
    NetError,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

pub(super) struct SendTrace {
    probe: QualityProbe,
    admission: Option<QualityPhaseGuard>,
    attempts: AtomicU64,
    finished: AtomicBool,
    uncertain: AtomicBool,
}

impl TcpSender {
    pub(in crate::inner::tcp) fn bind_quality(&self, quality: TcpQuality) {
        let _ = self.inner.queue.quality.set(quality);
    }

    pub(in crate::inner::tcp) fn heartbeat_probe(&self) -> Option<QualityProbe> {
        self.inner
            .queue
            .quality
            .get()?
            .begin(QualityOperationKind::TcpHeartbeat)
    }
}

impl Queue {
    pub(super) fn observe(
        &self,
        priority: Priority,
        replay: Option<ReplaySafety>,
        len: usize,
    ) -> Option<SendTrace> {
        let probe = self
            .quality
            .get()?
            .begin(QualityOperationKind::TcpMessage)?;
        let admission = Some(probe.phase(PhaseKind::Admission));
        probe.tcp_send(priority, replay);
        probe.bytes(len as u64);
        Some(SendTrace {
            probe,
            admission,
            attempts: AtomicU64::new(0),
            finished: AtomicBool::new(false),
            uncertain: AtomicBool::new(false),
        })
    }
}

impl Admission {
    pub(super) fn attach(&self, trace: Option<SendTrace>) {
        if let Some(mut trace) = trace {
            drop(trace.admission.take());
            let _ = self.trace.set(trace);
        }
    }

    pub(super) fn probe(&self) -> Option<&QualityProbe> {
        self.trace
            .get()
            .map(|t| &t.probe)
            .or_else(|| self.control.as_ref()?.quality.as_ref())
    }

    pub(super) fn correlate(&self, error: NetError) -> NetError {
        if let Some(probe) = self.probe() {
            error.with_quality_ref(probe.reference())
        } else {
            error
        }
    }

    pub(super) fn published(&self, generation: u64) -> Option<QualityPhaseGuard> {
        let probe = self.probe()?;
        if let Some(trace) = self.trace.get() {
            let attempt = trace.attempts.fetch_add(1, Relaxed) + 1;
            probe.connection(generation);
            probe.attempt(attempt);
            if attempt > 1 {
                probe.mark(PhaseKind::Requeue);
            }
        }
        probe.mark(PhaseKind::Published);
        Some(probe.phase(PhaseKind::QueueWait))
    }
}

impl SendTrace {
    pub(super) fn rejected(mut self, error: NetError) -> NetError {
        drop(self.admission.take());
        self.finish(Some(&error));
        error.with_quality_ref(self.probe.reference())
    }

    pub(super) fn attempted(&self, failure: Option<&NetError>, retain: bool) {
        if failure.is_some_and(|e| e.kind() == crate::error::ErrorKind::DeliveryUnknown) {
            self.uncertain.store(true, Relaxed);
        }
        if !retain {
            self.finish(failure);
        }
    }

    pub(super) fn finish(&self, failure: Option<&NetError>) {
        if self.finished.swap(true, Relaxed) {
            return;
        }
        if let Some(error) = failure {
            if self.uncertain.load(Relaxed) {
                self.probe.failure(
                    crate::error::ErrorKind::DeliveryUnknown,
                    Some(crate::error::ErrorStage::Write),
                );
            } else {
                self.probe.error(error);
            }
        } else {
            self.probe.mark(PhaseKind::Written);
            self.probe.result(QualityOutcome::Success);
        }
        self.probe.finish();
    }
}

impl Drop for SendTrace {
    fn drop(&mut self) {
        if !self.finished.load(Relaxed) {
            drop(self.admission.take());
            self.finish(Some(&crate::NetError::from(
                crate::error::ErrorKind::Cancelled,
            )));
        }
    }
}

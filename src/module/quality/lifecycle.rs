//! Shared only by an admitted probe and its Begin/active store entry. No strong
//! reference back to the collector, no separate queue that can itself overflow.
use super::*;

#[derive(Default)]
pub(super) struct Lifecycle {
    pub(super) finished: AtomicBool,
    pub(super) selected: AtomicBool,
    pub(super) lost: AtomicBool,
    pub(super) result_lost: AtomicBool,
    pub(super) result: OnceLock<Selection>,
    end: OnceLock<End>,
}

#[derive(Clone, Copy)]
pub(super) struct Selection {
    pub(super) at: Duration,
    pub(super) outcome: QualityOutcome,
    pub(super) failure: Option<QualityFailure>,
    pub(super) http_status: Option<u16>,
}

struct End {
    at: Duration,
    bytes: u64,
    saturated: bool,
    overflow: u64,
    drain: u64,
    abandoned: bool,
}

impl ProbeLease {
    pub(super) fn fallback(&self, at: Duration, abandoned: bool) {
        // The Finish CAS or exclusive final Drop selects exactly one writer.
        let _ = self.lifecycle.end.set(End {
            at,
            bytes: self.bytes.load(Ordering::Relaxed),
            saturated: self.bytes_saturated.load(Ordering::Relaxed),
            overflow: self.phase_overflow.load(Ordering::Relaxed),
            drain: self.collector.drain.load(Ordering::Acquire),
            abandoned,
        });
    }
}

impl Store {
    // Apply fallback facts after earlier events. A Finish rejected during a
    // concurrent drain might follow events that belong to its *next* batch.
    pub(super) fn reconcile(&mut self, drain: u64, updated: &mut Vec<u64>) {
        let mut retired = Vec::new();
        for (&id, lifecycle) in &self.pending {
            let Some(r) = self.records.get_mut(&id) else {
                continue;
            };
            let mut changed = false;
            if !r.possibly_incomplete && lifecycle.lost.load(Ordering::Acquire) {
                r.possibly_incomplete = true;
                changed = true;
            }
            if r.result_at.is_none() && lifecycle.result_lost.load(Ordering::Acquire) {
                restore_selection(r, lifecycle, &mut self.counters);
                changed = true;
            }
            if let Some(end) = lifecycle.end.get().filter(|end| end.drain != drain) {
                restore_selection(r, lifecycle, &mut self.counters);
                r.bytes = r.bytes.max(end.bytes);
                r.counters_saturated |= end.saturated;
                r.phase_overflow = r.phase_overflow.max(end.overflow);
                if end.abandoned {
                    r.outcome.get_or_insert(QualityOutcome::Unknown);
                } else {
                    add(
                        &mut self.counters.finish_recovered,
                        1,
                        &mut self.counters.saturated,
                    );
                }
                close_phase_activity(r, QualityPhaseState::ReportCompleted);
                r.state = QualityObservationState::Completed;
                r.finished = Some(end.at);
                r.possibly_incomplete = true;
                retired.push(id);
                changed = true;
            }
            if changed {
                self.revision = self.revision.saturating_add(1);
                r.revision = self.revision;
                if !updated.contains(&id) {
                    updated.push(id);
                }
            }
        }
        for id in retired {
            self.pending.remove(&id);
        }
    }
}

pub(super) fn restore_selection(
    r: &mut QualityReport,
    lifecycle: &Lifecycle,
    counts: &mut QualityCounters,
) {
    if r.result_at.is_some() {
        return;
    }
    if let Some(fact) = lifecycle.result.get() {
        r.result_at = Some(fact.at);
        r.outcome = Some(fact.outcome);
        r.failure = fact.failure;
        r.http_status = fact.http_status;
        r.possibly_incomplete = true;
        add(&mut counts.result_recovered, 1, &mut counts.saturated);
    }
}

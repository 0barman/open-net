//! TCP uses the engine-owned collector. Observations never own the engine.
use crate::api::quality::{QualityOperationKind, QualityOutcome, QualityProtocol};
use crate::module::quality::{QualityContext, QualityProbe};
use crate::tcp::TcpClient;
use std::sync::atomic::Ordering;

#[derive(Clone, Default)]
pub(crate) struct TcpQuality {
    context: QualityContext,
    client: u64,
    session: Option<u64>,
}

impl TcpQuality {
    pub(super) fn new(context: QualityContext) -> Self {
        if !context.is_enabled_for(QualityProtocol::Tcp) {
            return Self::default();
        }
        Self {
            client: context.allocate_client_id(),
            context,
            session: None,
        }
    }

    pub(crate) fn begin(&self, kind: QualityOperationKind) -> Option<QualityProbe> {
        let probe = self
            .context
            .begin(QualityProtocol::Tcp, kind, self.client)?;
        if let Some(id) = self.session {
            probe.session(id);
        }
        Some(probe)
    }

    pub(super) fn connection(&self) -> ConnectionObservation {
        ConnectionObservation(self.begin(QualityOperationKind::Connection))
    }
}

impl TcpClient {
    pub(crate) fn session_quality(&self) -> TcpQuality {
        let mut quality = self.inner.quality.clone();
        if quality.client != 0 {
            quality.session = self
                .inner
                .next_session
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .ok();
        }
        quality
    }
}

/// Keep an interrupted dial distinct from an explicit network failure. The
/// supervisor owns the observation through the optional application handshake.
pub(super) struct ConnectionObservation(pub(super) Option<QualityProbe>);

impl ConnectionObservation {
    pub(super) fn complete<T>(
        mut self,
        result: crate::Result<T>,
        generation: Option<u64>,
    ) -> crate::Result<T> {
        if let Some(probe) = self.0.take() {
            match &result {
                Ok(_) => {
                    if let Some(id) = generation {
                        probe.connection(id);
                    }
                    probe.result(QualityOutcome::Success);
                }
                Err(error) => probe.error(error),
            }
            probe.finish();
            return result.map_err(|e| e.with_quality_ref(probe.reference()));
        }
        result
    }
}
impl Drop for ConnectionObservation {
    fn drop(&mut self) {
        if let Some(probe) = self.0.take() {
            probe.result(QualityOutcome::Unknown);
            probe.finish();
        }
    }
}

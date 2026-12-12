//! A logical send. The caller or the session drives the same admitted operation.
use super::*;

pub(super) enum Owner<'a> {
    Caller,
    Background(&'a watch::Sender<()>),
    Control(Arc<ControlWrite>, Instant),
}

pub(super) struct Operation {
    queue: Arc<Queue>,
    generation: u64,
    priority: Priority,
    deadline: Option<Instant>,
    retry: RetryState,
    max_attempts: u32,
    replay: Option<ReplaySafety>,
    ticket: Ticket,
    result: AttemptResult,
}

impl Operation {
    pub(super) fn start(
        queue: &Arc<Queue>,
        wire: Vec<u8>,
        options: TcpSendOptions,
        owner: Owner<'_>,
        started: Instant,
    ) -> std::result::Result<(Self, Option<watch::Receiver<()>>), EnqueueError<Vec<u8>>> {
        #[cfg(feature = "quality-doctor")]
        let mut trace = if matches!(owner, Owner::Control(..)) {
            None
        } else {
            queue.observe(
                options.priority,
                (options.generation.is_none() && options.retry.max_attempts() > 1)
                    .then_some(options.replay),
                wire.len(),
            )
        };
        let result = Self::admit(
            queue,
            wire,
            options,
            owner,
            started,
            #[cfg(feature = "quality-doctor")]
            &mut trace,
        );
        #[cfg(feature = "quality-doctor")]
        let result = result.map_err(|e| {
            let Some(trace) = trace else {
                return e;
            };
            let (wire, error) = e.into_parts();
            EnqueueError::new(wire, trace.rejected(error))
        });
        result
    }
    #[cfg(feature = "quality-doctor")]
    pub(super) fn quality_ref(&self) -> Option<crate::api::quality::QualityReportRef> {
        self.ticket.frame.probe().map(|p| p.reference())
    }

    fn admit(
        queue: &Arc<Queue>,
        wire: Vec<u8>,
        options: TcpSendOptions,
        owner: Owner<'_>,
        started: Instant,
        #[cfg(feature = "quality-doctor")] trace: &mut Option<super::observation::SendTrace>,
    ) -> std::result::Result<(Self, Option<watch::Receiver<()>>), EnqueueError<Vec<u8>>> {
        let deadline = match (&owner, options.timeout) {
            (Owner::Control(_, at), _) => Some(*at),
            (_, None) => None,
            (_, Some(timeout)) => {
                if timeout.is_zero() {
                    return Err(EnqueueError::new(
                        wire,
                        NetError::config("tcp.send.timeout", "must be positive"),
                    ));
                }
                let Some(at) = started.checked_add(timeout) else {
                    return Err(EnqueueError::new(
                        wire,
                        NetError::config("tcp.send.timeout", "out of range"),
                    ));
                };
                Some(at)
            }
        };
        let max_attempts = options.retry.max_attempts();

        let replay = (options.generation.is_none() && max_attempts > 1).then_some(options.replay);
        let queue::Accepted {
            generation,
            ticket,
            result,
            lease,
        } = queue.admit(
            wire,
            &options,
            #[cfg(feature = "quality-doctor")]
            trace,
            deadline,
            replay,
            owner,
        )?;
        let retry = RetryState::after_admission(options.retry);
        Ok((
            Self {
                queue: queue.clone(),
                generation,
                priority: options.priority,
                deadline,
                retry,
                max_attempts,
                replay,
                ticket,
                result,
            },
            lease,
        ))
    }

    /// For immediate sends without a timer or a retry, the first result is final.
    pub(super) fn into_receipt(mut self) -> AttemptResult {
        self.ticket.disarm();
        self.result
    }

    pub(super) async fn finish(self) -> Result<Instant> {
        let Self {
            queue,
            mut generation,
            priority,
            deadline,
            mut retry,
            max_attempts,
            replay,
            ticket,
            result,
        } = self;
        // Retain one reservation across all attempts and all reconnect delays.
        let frame = ticket.frame.clone();
        let mut uncertain = false;
        let outcome = async {
            let mut attempt = (ticket, result);
            loop {
                let written = TcpSender::wait_attempt(attempt.0, attempt.1, deadline).await;
                let error = match written {
                    Ok(flushed) => return Ok(flushed),
                    Err(error) => error,
                };
                uncertain |= error.kind() == ErrorKind::DeliveryUnknown;
                if replay.is_none()
                    || (uncertain && replay != Some(ReplaySafety::Idempotent))
                    || !matches!(
                        error.kind(),
                        ErrorKind::NotConnected | ErrorKind::Io | ErrorKind::DeliveryUnknown
                    )
                {
                    return Err(error);
                }
                let Some(delay) = retry
                    .next_delay()
                    .map_err(|e| NetError::with_source(ErrorKind::InvalidPolicy, e))?
                else {
                    return Err(error);
                };
                let until = Instant::now()
                    .checked_add(delay)
                    .ok_or_else(|| write_error(ErrorKind::DeadlineExceeded))?;
                let policy = replay.filter(|_| retry.attempts() + 1 < max_attempts);
                let (next, ticket, result) = tokio::select! {
                    biased;
                    _ = deadline_elapsed(deadline) => return Err(write_error(ErrorKind::TimedOut)),
                    next = queue.retry_after(generation, until, frame.clone(), priority, deadline, policy) => next?,
                };
                generation = next;
                attempt = (ticket, result);
                // next_delay guaranteed a remaining attempt. Only a successful
                // insertion advances this counter and emits a retry event.
                retry.begin_attempt().map_err(|e| NetError::with_source(ErrorKind::InvalidPolicy, e))?;
                crate::log_s!(LogType::TCP; "tcp.send.retry", "generation|attempt|error_kind",
                    generation, retry.attempts(), format!("{:?}", error.kind()));
            }
        }
        .await;
        let outcome = outcome.map_err(|error| {
            if uncertain && error.kind() != ErrorKind::DeliveryUnknown {
                NetError::with_source(ErrorKind::DeliveryUnknown, error)
                    .with_stage(ErrorStage::Write)
            } else {
                error
            }
        });
        #[cfg(feature = "quality-doctor")]
        if let Some(trace) = frame.trace.get() {
            trace.finish(outcome.as_ref().err());
        }
        #[cfg(feature = "quality-doctor")]
        let outcome = outcome.map_err(|e| frame.correlate(e));
        outcome
    }
}

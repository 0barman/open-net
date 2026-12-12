use super::{write_error, ControlWrite, Priority, ReplaySafety};
use crate::error::{ErrorKind, ErrorStage};
use crate::{Bytes, EnqueueError, NetError, Result};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::{
    sync::{oneshot, watch, Notify},
    time::{sleep_until, Instant},
};

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

struct Budget {
    frames: usize,
    bytes: usize,
    control: bool,
}

/// Held by the send operation and by any in-flight attempt. Backoff retains the same allocation.
pub(super) struct Admission {
    #[cfg(feature = "quality-doctor")]
    pub(super) trace: std::sync::OnceLock<super::observation::SendTrace>,
    wire: Mutex<Option<Bytes>>,
    pub(super) control: Option<Arc<ControlWrite>>,
    budget: Arc<Mutex<Budget>>,
    capacity: Arc<Notify>,
}

impl Admission {
    fn uses_control_queue(&self, priority: Priority) -> bool {
        self.control.is_some() && priority == Priority::High
    }

    pub(super) fn wire(&self) -> Result<Bytes> {
        locked(&self.wire)
            .clone()
            .ok_or_else(|| write_error(ErrorKind::Internal))
    }

    // Release the payload and budget independently of when the caller polls its receipt.
    fn release(&self) {
        let Some(wire) = locked(&self.wire).take() else {
            return;
        };
        let mut budget = locked(&self.budget);
        if self.control.is_some() {
            budget.control = false;
        } else {
            budget.frames -= 1;
            budget.bytes -= wire.len();
            drop(budget);
            self.capacity.notify_waiters();
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.release();
    }
}

pub(super) struct Entry {
    #[cfg(feature = "quality-doctor")]
    waiting: Option<crate::module::quality::QualityPhaseGuard>,
    pub(super) frame: Arc<Admission>,
    pub(super) deadline: Option<Instant>,
    retry: Option<ReplaySafety>,
    reply: Option<oneshot::Sender<Result<Instant>>>,
}

impl Entry {
    pub(super) fn complete(&mut self, result: Result<Instant>) {
        if let Some(reply) = self.reply.take() {
            let retain = match result.as_ref().err().map(NetError::kind) {
                Some(ErrorKind::Io | ErrorKind::NotConnected) => self.retry.is_some(),
                Some(ErrorKind::DeliveryUnknown) => self.retry == Some(ReplaySafety::Idempotent),
                _ => false,
            };
            #[cfg(feature = "quality-doctor")]
            {
                drop(self.waiting.take());
                if let Some(trace) = self.frame.trace.get() {
                    trace.attempted(result.as_ref().err(), retain);
                } else if result.is_ok() {
                    if let Some(probe) = self.frame.probe() {
                        probe.mark(crate::api::quality::PhaseKind::Written);
                    }
                }
            }
            if !retain {
                self.frame.release();
            }
            #[cfg(feature = "quality-doctor")]
            let result = result.map_err(|e| self.frame.correlate(e));
            let _ = reply.send(result);
        }
    }
}

/// Opaque identity (Arc pointer) avoids ticket counters and ID reuse.
pub(super) struct Ticket {
    queue: Arc<Queue>,
    pub(super) frame: Arc<Admission>,
    priority: Priority,
    queued: bool,
}

impl Ticket {
    pub(super) fn disarm(&mut self) {
        self.queued = false;
    }
    pub(super) fn withdraw(&mut self) -> bool {
        if !std::mem::take(&mut self.queued) {
            return false;
        }
        let mut state = locked(&self.queue.state);
        let removed = if self.frame.uses_control_queue(self.priority) {
            if state
                .control
                .as_ref()
                .is_some_and(|e| Arc::ptr_eq(&e.frame, &self.frame))
            {
                state.control.take()
            } else {
                None
            }
        } else {
            let entries = &mut state.data[self.priority as usize];
            entries
                .iter()
                .position(|e| Arc::ptr_eq(&e.frame, &self.frame))
                .and_then(|index| entries.remove(index))
        };
        drop(state);
        removed.is_some()
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.withdraw();
    }
}

struct State {
    generation: Option<u64>,
    closed: Option<NetError>,
    data: [VecDeque<Entry>; 3],
    control: Option<Entry>,
    last_control: bool,
    cursor: usize,
}

impl State {
    fn current(&self, required: Option<u64>) -> Result<u64> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        self.generation
            .filter(|g| required.is_none_or(|wanted| wanted == *g))
            .ok_or_else(|| write_error(ErrorKind::NotConnected))
    }

    fn push(
        &mut self,
        frame: Arc<Admission>,
        priority: Priority,
        deadline: Option<Instant>,
        retry: Option<ReplaySafety>,
    ) -> oneshot::Receiver<Result<Instant>> {
        let (reply, result) = oneshot::channel();
        let entry = Entry {
            #[cfg(feature = "quality-doctor")]
            waiting: self
                .generation
                .and_then(|generation| frame.published(generation)),
            frame,
            deadline,
            retry,
            reply: Some(reply),
        };
        if entry.frame.uses_control_queue(priority) {
            self.control = Some(entry);
        } else {
            self.data[priority as usize].push_back(entry);
        }
        result
    }

    fn next(&mut self) -> Option<Entry> {
        const ORDER: [Priority; 7] = [
            Priority::High,
            Priority::High,
            Priority::High,
            Priority::High,
            Priority::Normal,
            Priority::Normal,
            Priority::Low,
        ];
        if self.control.is_some()
            && (!self.last_control || self.data.iter().all(VecDeque::is_empty))
        {
            self.last_control = true;
            return self.control.take();
        }
        for _ in 0..ORDER.len() {
            let priority = ORDER[self.cursor];
            self.cursor = (self.cursor + 1) % ORDER.len();
            if let Some(frame) = self.data[priority as usize].pop_front() {
                self.last_control = false;
                return Some(frame);
            }
        }
        None
    }

    fn take_pending(&mut self) -> impl Iterator<Item = Entry> + 'static {
        std::mem::take(&mut self.data)
            .into_iter()
            .flatten()
            .chain(self.control.take())
    }
}

pub(super) struct Accepted {
    pub generation: u64,
    pub ticket: Ticket,
    pub result: super::AttemptResult,
    pub lease: Option<watch::Receiver<()>>,
}

pub(super) struct Queue {
    #[cfg(feature = "quality-doctor")]
    pub(super) quality: std::sync::OnceLock<crate::inner::tcp::quality::TcpQuality>,
    max_frame: usize,
    max_frames: usize,
    max_bytes: usize,
    capacity: Arc<Notify>,
    budget: Arc<Mutex<Budget>>,
    state: Mutex<State>,
    changed: watch::Sender<()>,
    generation_changed: Notify,
}

impl Queue {
    pub(super) fn new(max_frame: usize, max_frames: usize, max_bytes: usize) -> Self {
        Self {
            #[cfg(feature = "quality-doctor")]
            quality: Default::default(),
            max_frame,
            max_frames,
            max_bytes,
            capacity: Arc::new(Notify::new()),
            budget: Arc::new(Mutex::new(Budget {
                frames: 0,
                bytes: 0,
                control: false,
            })),
            state: Mutex::new(State {
                generation: None,
                closed: None,
                data: Default::default(),
                control: None,
                last_control: false,
                cursor: 0,
            }),
            changed: watch::channel(()).0,
            generation_changed: Notify::new(),
        }
    }

    pub(super) fn current(&self, required: Option<u64>) -> Result<u64> {
        locked(&self.state).current(required)
    }

    pub(super) async fn lost_generation(&self, generation: u64) -> NetError {
        // A stalled source only needs to wake on a connection change, not on
        // unrelated frame admissions. Register before checking the state.
        loop {
            let changed = self.generation_changed.notified();
            if let Err(error) = self.current(Some(generation)) {
                return error;
            }
            changed.await;
        }
    }

    pub(super) fn max_chunk_input(&self) -> usize {
        self.max_frame.min(self.max_bytes)
    }

    pub(super) fn ready(&self, generation: u64) {
        let mut state = locked(&self.state);
        if state.closed.is_none() {
            state.generation = Some(generation);
            state.cursor = 0;
            state.last_control = false;
            drop(state);
            self.generation_changed.notify_waiters();
            self.changed.send_replace(());
        }
    }

    pub(super) fn disconnected(&self, generation: u64) {
        let mut state = locked(&self.state);
        if state.generation == Some(generation) {
            state.generation = None;
            let pending = state.take_pending();
            drop(state);
            self.generation_changed.notify_waiters();
            self.changed.send_replace(());
            for mut entry in pending {
                entry.complete(Err(write_error(ErrorKind::NotConnected)));
            }
        }
    }

    pub(super) fn close(&self, error: NetError) {
        let mut state = locked(&self.state);
        if state.closed.is_none() {
            state.generation = None;
            state.closed = Some(error.clone());
            let pending = state.take_pending();
            drop(state);
            self.generation_changed.notify_waiters();
            self.changed.send_replace(());
            for mut entry in pending {
                entry.retry = None;
                entry.complete(Err(error.clone()));
            }
        }
    }

    pub(super) fn reserve(
        &self,
        wire: Vec<u8>,
        control: Option<Arc<ControlWrite>>,
    ) -> std::result::Result<Arc<Admission>, EnqueueError<Vec<u8>>> {
        self.reserve_until(wire, control, None)
    }

    fn reserve_until(
        &self,
        wire: Vec<u8>,
        control: Option<Arc<ControlWrite>>,
        deadline: Option<Instant>,
    ) -> std::result::Result<Arc<Admission>, EnqueueError<Vec<u8>>> {
        let len = wire.len();
        let invalid = |kind, wire| {
            EnqueueError::new(wire, NetError::from(kind).with_stage(ErrorStage::Admission))
        };
        if len == 0 {
            return Err(invalid(ErrorKind::InvalidInput, wire));
        }
        if len > self.max_frame || (control.is_none() && len > self.max_bytes) {
            return Err(invalid(ErrorKind::ItemTooLarge, wire));
        }
        let mut budget = locked(&self.budget);
        // This is the last contended lock before committing admission.
        // Reject before consuming or reallocating the caller's original Vec.
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(invalid(ErrorKind::TimedOut, wire));
        }
        if control.is_some() {
            // One additional control slot, limited by the same maximum wire-frame size.
            if budget.control {
                return Err(invalid(ErrorKind::QueueFull, wire));
            }
            budget.control = true;
        } else {
            if budget.frames >= self.max_frames || len > self.max_bytes - budget.bytes {
                return Err(invalid(ErrorKind::QueueFull, wire));
            }
            budget.frames += 1;
            budget.bytes += len;
        }
        drop(budget);
        Ok(Arc::new(Admission {
            #[cfg(feature = "quality-doctor")]
            trace: Default::default(),
            wire: Mutex::new(Some(Bytes::from(wire.into_boxed_slice()))),
            control,
            budget: self.budget.clone(),
            capacity: self.capacity.clone(),
        }))
    }

    pub(super) async fn reserve_chunk(&self, mut wire: Vec<u8>) -> Result<Arc<Admission>> {
        loop {
            // Register before testing capacity so a concurrent release cannot be missed.
            let available = self.capacity.notified();
            match self.reserve(wire, None) {
                Ok(frame) => return Ok(frame),
                Err(rejected) if rejected.error().kind() == ErrorKind::QueueFull => {
                    wire = rejected.into_parts().0;
                    available.await;
                }
                Err(rejected) => return Err(rejected.into_error()),
            }
        }
    }

    /// Validate the generation, reserve once and insert under the same lock.
    /// The caller wakes the writer after registering any background operation.
    pub(super) fn admit(
        self: &Arc<Self>,
        wire: Vec<u8>,
        options: &crate::tcp::TcpSendOptions,
        #[cfg(feature = "quality-doctor")] trace: &mut Option<super::observation::SendTrace>,
        deadline: Option<Instant>,
        retry: Option<ReplaySafety>,
        owner: super::retry::Owner<'_>,
    ) -> std::result::Result<Accepted, EnqueueError<Vec<u8>>> {
        let mut state = locked(&self.state);
        let priority = options.priority;
        let generation = match state.current(options.generation) {
            Ok(generation) => generation,
            Err(error) => return Err(EnqueueError::new(wire, error)),
        };
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(EnqueueError::new(
                wire,
                NetError::from(ErrorKind::TimedOut).with_stage(ErrorStage::Admission),
            ));
        }
        let control = match &owner {
            super::retry::Owner::Control(write, _) => Some(write.clone()),
            _ => None,
        };
        let frame = self.reserve_until(wire, control, deadline)?;
        #[cfg(feature = "quality-doctor")]
        frame.attach(trace.take());
        let result = state.push(frame.clone(), priority, deadline, retry);
        let lease = match owner {
            super::retry::Owner::Background(tasks) => Some(tasks.subscribe()),
            _ => None,
        };
        let ticket = Ticket {
            queue: self.clone(),
            frame,
            priority,
            queued: true,
        };
        Ok(Accepted {
            generation,
            ticket,
            result,
            lease,
        })
    }

    pub(super) fn wake_writer(&self) {
        self.changed.send_replace(());
    }

    pub(super) fn enqueue(
        self: &Arc<Self>,
        generation: u64,
        frame: Arc<Admission>,
        priority: Priority,
        deadline: Option<Instant>,
        retry: Option<ReplaySafety>,
    ) -> Result<(Ticket, oneshot::Receiver<Result<Instant>>)> {
        let mut state = locked(&self.state);
        state.current(Some(generation))?;
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(write_error(ErrorKind::TimedOut));
        }
        let result = state.push(frame.clone(), priority, deadline, retry);
        drop(state);
        self.changed.send_replace(());
        Ok((
            Ticket {
                queue: self.clone(),
                frame,
                priority,
                queued: true,
            },
            result,
        ))
    }

    pub(super) async fn next(&self, generation: u64) -> Result<Entry> {
        let mut changes = self.changed.subscribe();
        loop {
            {
                let mut state = locked(&self.state);
                if let Some(error) = &state.closed {
                    return Err(error.clone());
                }
                if state.generation != Some(generation) {
                    return Err(write_error(ErrorKind::NotConnected));
                }
                if let Some(entry) = state.next() {
                    drop(state);
                    #[cfg(feature = "quality-doctor")]
                    let entry = {
                        let mut entry = entry;
                        drop(entry.waiting.take());
                        if let Some(probe) = entry.frame.probe() {
                            probe.mark(crate::api::quality::PhaseKind::Dequeued);
                        }
                        entry
                    };
                    return Ok(entry);
                }
            }
            let _ = changes.changed().await;
        }
    }

    /// Choosing a generation and joining its priority queue are one operation.
    /// A Ready notification alone never spends the retry budget.
    pub(super) async fn retry_after(
        self: &Arc<Self>,
        previous: u64,
        until: Instant,
        frame: Arc<Admission>,
        priority: Priority,
        deadline: Option<Instant>,
        retry: Option<ReplaySafety>,
    ) -> Result<(u64, Ticket, super::AttemptResult)> {
        #[cfg(feature = "quality-doctor")]
        let mut backoff = frame
            .probe()
            .map(|probe| probe.phase(crate::api::quality::PhaseKind::Backoff));
        loop {
            let changed = self.generation_changed.notified();
            let delay_over = Instant::now() >= until;
            #[cfg(feature = "quality-doctor")]
            if delay_over {
                drop(backoff.take());
            }
            {
                let mut state = locked(&self.state);
                if let Some(error) = &state.closed {
                    return Err(error.clone());
                }
                if deadline.is_some_and(|end| Instant::now() >= end) {
                    return Err(write_error(ErrorKind::TimedOut));
                }
                if let Some(generation) = state.generation.filter(|&g| g != previous && delay_over)
                {
                    let result = state.push(frame.clone(), priority, deadline, retry);
                    let ticket = Ticket {
                        queue: self.clone(),
                        frame,
                        priority,
                        queued: true,
                    };
                    drop(state);
                    self.wake_writer();
                    return Ok((generation, ticket, result));
                }
            }
            tokio::select! {
                _ = changed => {}
                _ = sleep_until(until), if !delay_over => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Wake, Waker},
    };

    struct Observer {
        queue: Arc<Queue>,
        woke: AtomicBool,
        unlocked: AtomicBool,
    }
    impl Wake for Observer {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let unlocked =
                self.queue.state.try_lock().is_ok() && self.queue.budget.try_lock().is_ok();
            self.unlocked.store(unlocked, Ordering::Relaxed);
            self.woke.store(true, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn disconnect_and_ready_wake_external_senders_without_queue_locks() {
        let queue = Arc::new(Queue::new(8, 1, 8));
        queue.ready(1);
        let frame = queue.reserve(vec![1], None).unwrap();
        let (_ticket, mut receipt) = queue
            .enqueue(1, frame, Priority::Normal, None, None)
            .unwrap();
        let observer = Arc::new(Observer {
            queue: queue.clone(),
            woke: AtomicBool::new(false),
            unlocked: AtomicBool::new(false),
        });
        let waker = Waker::from(observer.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(std::pin::Pin::new(&mut receipt).poll(&mut cx).is_pending());
        queue.disconnected(1);
        assert!(observer.woke.swap(false, Ordering::Relaxed));
        assert!(
            observer.unlocked.load(Ordering::Relaxed),
            "send receipt woke under queue lock"
        );
        let mut next = Box::pin(queue.retry_after(
            1,
            Instant::now(),
            queue.reserve(vec![2], None).unwrap(),
            Priority::Normal,
            None,
            None,
        ));
        assert!(next.as_mut().poll(&mut cx).is_pending());
        queue.ready(2);
        assert!(observer.woke.load(Ordering::Relaxed));
        assert!(
            observer.unlocked.load(Ordering::Relaxed),
            "retry waiter woke under queue lock"
        );
    }
}

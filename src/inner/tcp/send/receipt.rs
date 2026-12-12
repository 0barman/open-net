//! Only an SDK waker may be registered with Shared, Tokio timers, or the
//! sender's queue. They can invoke wake under a lock or on the writer itself.
use super::{resolved, AttemptResult, ErrorKind, ErrorStage, NetError, Result};
use futures_util::{future::Shared, FutureExt};
use std::{
    future::{poll_fn, Future},
    pin::pin,
    sync::{mpsc, Arc, Mutex, Weak},
    task::{Context, Poll, Wake, Waker},
};

pub(crate) struct Receipt {
    result: Shared<AttemptResult>,
    dispatch: Dispatch,
}

impl Receipt {
    pub(super) fn new(result: AttemptResult, dispatch: Dispatch) -> Self {
        Self {
            result: result.shared(),
            dispatch,
        }
    }

    pub(crate) async fn written(&self) -> Result<()> {
        self.dispatch
            .isolate(async { resolved(self.result.clone().await).map(|_| ()) })
            .await
    }
}

// All live TCP sessions share a small, lazy pool. Its lifetime is independent
// of each Tokio runtime. Each pending registration and queued delivery owns a
// sender, so the last session can retire without cancelling anyone's wake.
// The workers hold only the receiver and exit when the last delivery drains.
const WORKERS: usize = 4;
struct Pool(mpsc::Sender<(Arc<Pool>, Waker)>);

impl Pool {
    fn acquire() -> Result<Arc<Self>> {
        static LIVE: Mutex<Weak<Pool>> = Mutex::new(Weak::new());
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pool) = live.upgrade() {
            return Ok(pool);
        }
        let pool = Self::start()?;
        *live = Arc::downgrade(&pool);
        Ok(pool)
    }

    fn start() -> Result<Arc<Self>> {
        let (tx, rx) = mpsc::channel::<(Arc<Pool>, Waker)>();
        let inbox = Arc::new(Mutex::new(rx));
        for n in 0..WORKERS {
            let inbox = inbox.clone();
            std::thread::Builder::new()
                .name(format!("open-net-tcp-wake-{n}"))
                .spawn(move || loop {
                    let next = inbox.lock().unwrap_or_else(|e| e.into_inner()).recv();
                    let Ok((_lease, waker)) = next else { return };
                    super::super::connection::run_waker_callback(|| waker.wake());
                })
                .map_err(|e| {
                    NetError::with_source(ErrorKind::ResourceExhausted, e)
                        .with_stage(ErrorStage::Dispatch)
                })?;
        }
        Ok(Arc::new(Self(tx)))
    }

    fn post(self: &Arc<Self>, caller: Waker) {
        // No producer is ever sealed while a registration is alive. Workers
        // contain callback panics (including panic payload destructors).
        // The receiver loop can exit only after the last sender has dropped.
        // This registration itself still owns one.
        let _ = self.0.send((self.clone(), caller));
    }
}

#[derive(Clone, Default)]
pub(super) struct Dispatch(Arc<Mutex<DispatchState>>);
#[derive(Default)]
struct DispatchState {
    pool: Option<Arc<Pool>>,
    retired: bool,
    #[cfg(test)]
    fail_start: bool,
}

impl Dispatch {
    pub(super) fn retire(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.retired = true;
        state.pool = None;
    }

    fn pool(&self) -> Result<Arc<Pool>> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pool) = &state.pool {
            return Ok(pool.clone());
        }
        #[cfg(test)]
        if std::mem::take(&mut state.fail_start) {
            return Err(
                NetError::from(ErrorKind::ResourceExhausted).with_stage(ErrorStage::Dispatch)
            );
        }
        let pool = Pool::acquire()?;
        if !state.retired {
            state.pool = Some(pool.clone());
        }
        Ok(pool)
    }

    pub(super) async fn isolate<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        // One stable registration serves all branches of the inner future.
        // Disarm it before dropping the future so even a retained readiness
        // waker cannot keep a cancelled caller (or a worker pool) alive.
        let mut operation = pin!(operation);
        let guard = Registration {
            relay: Arc::new(Relay(Mutex::new(State::Polling))),
        };
        let waker = Waker::from(guard.relay.clone());
        poll_fn(|cx| {
            guard.disarm(State::Polling);
            if let Poll::Ready(result) = operation.as_mut().poll(&mut Context::from_waker(&waker)) {
                return Poll::Ready(result);
            }
            // Only initialize workers for a wait that actually needs a wake.
            // A cached receipt remains readable after the runtime is gone.
            // Failure to create the first workers is reported synchronously,
            // never as Pending. The inner send might already be claimed.
            let pool = self.pool().map_err(|cause| {
                NetError::with_source(ErrorKind::DeliveryUnknown, cause)
                    .with_stage(ErrorStage::Dispatch)
            })?;
            let caller = cx.waker().clone();
            let mut state = guard.relay.0.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(*state, State::Notified) {
                drop(state);
                pool.post(caller);
            } else {
                *state = State::Waiting(pool, caller);
            }
            Poll::Pending
        })
        .await
    }
}

struct Registration {
    relay: Arc<Relay>,
}
impl Registration {
    fn disarm(&self, next: State) {
        let previous = self.relay.replace(next);
        if let State::Waiting(_, caller) = previous {
            super::super::connection::run_waker_callback(|| drop(caller));
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.disarm(State::Notified);
    }
}

enum State {
    Polling,
    Waiting(Arc<Pool>, Waker),
    Notified,
}

struct Relay(Mutex<State>);
impl Relay {
    fn replace(&self, state: State) -> State {
        std::mem::replace(
            &mut *self.0.lock().unwrap_or_else(|e| e.into_inner()),
            state,
        )
    }
}

impl Wake for Relay {
    fn wake(self: Arc<Self>) {
        if let State::Waiting(pool, caller) = self.replace(State::Notified) {
            pool.post(caller);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, time::Duration};
    use tokio::{runtime::Builder, sync::oneshot, time::Instant};

    struct Observer(mpsc::Sender<()>);
    impl Wake for Observer {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    #[test]
    fn worker_start_failure_does_not_strand_a_waiter_or_lose_the_result() {
        use std::error::Error;
        let dispatch = Dispatch::default();
        dispatch.0.lock().unwrap().fail_start = true;
        let (tx, rx) = oneshot::channel();
        let receipt = Receipt::new(rx, dispatch);
        let error = receipt
            .written()
            .now_or_never()
            .expect("registration failed")
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DeliveryUnknown);
        assert_eq!(error.context().stage, Some(ErrorStage::Dispatch));
        assert_eq!(
            error
                .source()
                .unwrap()
                .downcast_ref::<NetError>()
                .unwrap()
                .kind(),
            ErrorKind::ResourceExhausted
        );
        tx.send(Ok(Instant::now())).unwrap();
        receipt.written().now_or_never().unwrap().unwrap();
    }

    #[test]
    fn a_delivered_wake_releases_workers_even_before_the_next_poll() {
        let dispatch = Dispatch::default();
        let pool = Pool::start().unwrap();
        let weak = Arc::downgrade(&pool);
        dispatch.0.lock().unwrap().pool = Some(pool);
        let (tx, rx) = oneshot::channel();
        let receipt = Receipt::new(rx, dispatch.clone());
        let (old, old_rx) = mpsc::channel();
        let (new, new_rx) = mpsc::channel();
        let mut wait = Box::pin(receipt.written());
        for caller in [old, new] {
            let waker = Waker::from(Arc::new(Observer(caller)));
            assert!(wait
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending());
        }
        assert!(matches!(
            old_rx.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        dispatch.retire();
        assert!(weak.upgrade().is_some());
        tx.send(Ok(Instant::now())).unwrap();
        new_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let until = std::time::Instant::now() + Duration::from_secs(2);
        while weak.strong_count() > 0 {
            assert!(
                std::time::Instant::now() < until,
                "unpolled observer retained the pool"
            );
            std::thread::yield_now();
        }
        wait.now_or_never().unwrap().unwrap();
    }

    #[test]
    fn observer_on_another_executor_survives_engine_retirement() {
        let runtime = Builder::new_current_thread().build().unwrap();
        let (tx, rx) = oneshot::channel();
        let dispatch = Dispatch::default();
        let receipt = Receipt::new(rx, dispatch.clone());
        let (noticed, observed) = mpsc::channel();
        let waker = Waker::from(Arc::new(Observer(noticed)));
        let mut cx = Context::from_waker(&waker);
        let mut wait = Box::pin(receipt.written());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        dispatch.retire();
        drop(runtime);
        tx.send(Ok(Instant::now())).unwrap();
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(matches!(wait.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        receipt.written().now_or_never().unwrap().unwrap();
    }
}

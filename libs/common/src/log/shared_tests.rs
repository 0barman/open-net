//! Shared listener tests that require precise control of the emitted records.

use super::test_support::in_isolated_process;
use crate::{
    log_e, log_s, log_t, LogInfo, LogLevel, LogSubscription, LogSubscriptionOptions, LogType,
    OpenNetLogger, SharedLogListener,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const WAIT: Duration = Duration::from_secs(8);

struct NotifyDrop(Sender<()>);
impl Drop for NotifyDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

struct Probe {
    subscription: Option<LogSubscription>,
    records: Receiver<Arc<LogInfo>>,
    dropped: Receiver<()>,
}

impl Probe {
    fn next(&self) -> TestResult<Arc<LogInfo>> {
        Ok(self.records.recv_timeout(WAIT)?)
    }

    fn subscription(&self) -> &LogSubscription {
        self.subscription.as_ref().unwrap()
    }

    fn finish(mut self) -> TestResult {
        drop(self.subscription.take());
        self.dropped.recv_timeout(WAIT)?;
        // Waiting for destruction, rather than sleeping, makes absence observable.
        assert!(matches!(
            self.records.recv_timeout(WAIT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
        Ok(())
    }
}

fn options() -> LogSubscriptionOptions {
    LogSubscriptionOptions::new(&[LogType::Engine])
}

#[test]
fn macros_preserve_field_order_duplicates_and_json() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let probe = probe(options())?;
    log_t!(LogType::Engine; "ordered", "z|a|z|m|a", 1, 2, 3, 4, 5);
    let ordered = probe.next()?;
    assert_eq!(ordered.tag, "ordered");
    assert_eq!(ordered.content, r#"{"z":3,"a":5,"m":4}"#);

    log_t!(LogType::Engine; "escaped", "路径\"\\\n|说明",
        json!(["值", null, true, 1.5]), "\"\\\n\t\u{0000}");
    let escaped = probe.next()?;
    assert_eq!(escaped.tag, "escaped");
    assert_eq!(
        escaped.content,
        r#"{"路径\"\\\n":["值",null,true,1.5],"说明":"\"\\\n\t\u0000"}"#
    );
    let decoded: serde_json::Value = serde_json::from_str(&escaped.content)?;
    assert_eq!(decoded["路径\"\\\n"], json!(["值", null, true, 1.5]));
    assert_eq!(decoded["说明"], "\"\\\n\t\u{0000}");

    log_t!("legacy_empty_keys", "|a|", 1, 2, 3);
    assert_eq!(probe.next()?.content, r#"{"":3,"a":2}"#);
    log_t!(LogType::Engine; "extra_field", "value|unused", 1);
    assert_eq!(probe.next()?.content, r#"{"value":1}"#);
    log_t!(LogType::Engine; "extra_value", "value", 1, 2);
    assert_eq!(probe.next()?.content, r#"{"value":1}"#);
    log_t!(LogType::Engine; "no_payload");
    assert_eq!(probe.next()?.content, "{}");
    probe.finish()
}

fn probe_with(
    options: LogSubscriptionOptions,
    after_send: impl Fn(&LogInfo) + Send + Sync + 'static,
) -> TestResult<Probe> {
    let (records_tx, records) = mpsc::channel();
    let (dropped_tx, dropped) = mpsc::channel();
    let marker = NotifyDrop(dropped_tx);
    let listener: SharedLogListener = Box::new(move |record| {
        let _keep_alive = &marker;
        let _ = records_tx.send(Arc::clone(&record));
        after_send(&record);
    });
    let subscription = OpenNetLogger::register_shared_log_listener(listener, options)?;
    Ok(Probe {
        subscription: Some(subscription),
        records,
        dropped,
    })
}

fn probe(options: LogSubscriptionOptions) -> TestResult<Probe> {
    probe_with(options, |_| {})
}

// The bounded callback wait is also released if any caller assertion unwinds.
struct Gate {
    release: Sender<()>,
    resumed: Receiver<bool>,
}

impl Gate {
    fn release(self) -> TestResult {
        self.release.send(())?;
        assert!(self.resumed.recv_timeout(WAIT)?, "callback gate timed out");
        Ok(())
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        let _ = self.release.send(());
    }
}

fn gated(options: LogSubscriptionOptions) -> TestResult<(Probe, Gate)> {
    let (release, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let (resumed_tx, resumed) = mpsc::channel();
    let gate = Gate { release, resumed };
    let probe = probe_with(options, move |record| {
        if record.tag == "gate" {
            let released = release_rx.lock().unwrap().recv_timeout(WAIT).is_ok();
            let _ = resumed_tx.send(released);
        }
    })?;
    Ok((probe, gate))
}

fn stats(probe: &Probe, queue_full: u64, byte_budget: u64, oversized: u64) {
    let actual = probe.subscription().drop_stats();
    assert_eq!(actual.queue_full, queue_full, "queue_full");
    assert_eq!(actual.byte_budget, byte_budget, "byte_budget");
    assert_eq!(actual.oversized, oversized, "oversized");
    assert_eq!(probe.subscription().dropped_count(), queue_full);
}

// Empty locations allow byte-boundary tests to size records exactly.
fn emit(log_type: LogType, level: LogLevel, tag: &str) {
    crate::common::log::log_def::on_log(String::new(), level, log_type, tag, None, None);
}

fn emit_engine(level: LogLevel, tag: &str) {
    emit(LogType::Engine, level, tag);
}

fn begin_gate(probe: &Probe, level: LogLevel) -> TestResult<Arc<LogInfo>> {
    emit_engine(level, "gate");
    let record = probe.next()?;
    assert_eq!(record.tag, "gate");
    Ok(record)
}

#[test]
fn origin_and_level_filter_matrix() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let levels = [
        LogLevel::None,
        LogLevel::Error,
        LogLevel::Warn,
        LogLevel::Key,
        LogLevel::Info,
        LogLevel::Debug,
    ];
    let probes = levels
        .iter()
        .skip(1)
        .map(|&level| probe(options().with_max_level(level)))
        .collect::<TestResult<Vec<_>>>()?;
    let http = probe(LogSubscriptionOptions::new(&[LogType::HTTP]).with_max_level(LogLevel::Warn))?;
    for &level in &levels {
        emit_engine(level, "matrix");
        emit(LogType::HTTP, level, "matrix");
        emit(LogType::WSC, level, "unsubscribed");
    }
    emit_engine(LogLevel::Error, "sentinel");
    emit(LogType::HTTP, LogLevel::Error, "sentinel");
    for (&maximum, probe) in levels.iter().skip(1).zip(probes) {
        for &expected in levels
            .iter()
            .filter(|&&level| level != LogLevel::None && level <= maximum)
        {
            let record = probe.next()?;
            assert_eq!(record.level, expected);
            assert_eq!(record.log_type, LogType::Engine);
            assert_eq!(record.tag, "matrix");
        }
        let sentinel = probe.next()?;
        assert_eq!(sentinel.tag, "sentinel");
        assert_eq!(sentinel.level, LogLevel::Error);
        assert_eq!(sentinel.log_type, LogType::Engine);
        stats(&probe, 0, 0, 0);
        probe.finish()?;
    }
    for level in [LogLevel::Error, LogLevel::Warn] {
        let record = http.next()?;
        assert_eq!(record.level, level);
        assert_eq!(record.log_type, LogType::HTTP);
        assert_eq!(record.tag, "matrix");
    }
    let sentinel = http.next()?;
    assert_eq!(sentinel.tag, "sentinel");
    assert_eq!(sentinel.level, LogLevel::Error);
    assert_eq!(sentinel.log_type, LogType::HTTP);
    stats(&http, 0, 0, 0);
    http.finish()?;

    // No sibling subscriber can mask None's disabled behavior in this phase.
    let disabled = probe(options().with_max_level(LogLevel::None))?;
    let evaluated = AtomicUsize::new(0);
    for level in levels {
        assert!(!OpenNetLogger::is_enabled_for(LogType::Engine, level));
        crate::internal_log!(
            LogType::Engine,
            level,
            "disabled",
            "n",
            evaluated.fetch_add(1, Ordering::SeqCst)
        );
    }
    assert_eq!(evaluated.load(Ordering::SeqCst), 0);
    stats(&disabled, 0, 0, 0);
    disabled.finish()
}

#[test]
fn macro_parameters_evaluate_once_or_never() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let payloads = AtomicUsize::new(0);
    let tags = AtomicUsize::new(0);
    let fields = AtomicUsize::new(0);
    log_t!(LogType::Engine; "off", "n", payloads.fetch_add(1, Ordering::SeqCst));
    let disabled_levels = AtomicUsize::new(0);
    crate::internal_log!(
        LogType::Engine,
        {
            disabled_levels.fetch_add(1, Ordering::SeqCst);
            LogLevel::Debug
        },
        "off_level"
    );
    assert_eq!(disabled_levels.load(Ordering::SeqCst), 0);
    let warn = probe(options().with_max_level(LogLevel::Warn))?;
    let http = probe(LogSubscriptionOptions::new(&[LogType::HTTP]))?;
    log_t!(LogType::Engine;
        { tags.fetch_add(1, Ordering::SeqCst); "filtered" },
        { fields.fetch_add(1, Ordering::SeqCst); "n" },
        payloads.fetch_add(1, Ordering::SeqCst));
    log_s!(LogType::Engine; "filtered", "n", payloads.fetch_add(1, Ordering::SeqCst));
    log_e!(LogType::WSC; "filtered", "n", payloads.fetch_add(1, Ordering::SeqCst));
    assert_eq!(payloads.load(Ordering::SeqCst), 0);
    assert_eq!(tags.load(Ordering::SeqCst), 0);
    assert_eq!(fields.load(Ordering::SeqCst), 0);
    let debug = probe(options())?;
    let origins = AtomicUsize::new(0);
    log_s!({ origins.fetch_add(1, Ordering::SeqCst); LogType::Engine };
        { tags.fetch_add(1, Ordering::SeqCst); "once" },
        { fields.fetch_add(1, Ordering::SeqCst); "n" },
        payloads.fetch_add(1, Ordering::SeqCst));
    let record = debug.next()?;
    assert_eq!(record.content, "{\"n\":0}");
    assert_eq!(record.level, LogLevel::Debug);
    assert_eq!(origins.load(Ordering::SeqCst), 1);
    assert_eq!(tags.load(Ordering::SeqCst), 1);
    assert_eq!(fields.load(Ordering::SeqCst), 1);
    assert_eq!(payloads.load(Ordering::SeqCst), 1);
    let levels = AtomicUsize::new(0);
    crate::internal_log!(
        LogType::Engine,
        {
            levels.fetch_add(1, Ordering::SeqCst);
            LogLevel::Info
        },
        "level_once"
    );
    assert_eq!(debug.next()?.tag, "level_once");
    assert_eq!(levels.load(Ordering::SeqCst), 1);
    log_e!(LogType::Engine; "accepted", "n", payloads.fetch_add(1, Ordering::SeqCst));
    let a = warn.next()?;
    let b = debug.next()?;
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(payloads.load(Ordering::SeqCst), 2);
    log_e!(LogType::HTTP; "http_sentinel");
    assert_eq!(http.next()?.tag, "http_sentinel");
    warn.finish()?;
    http.finish()?;
    debug.finish()
}

#[test]
fn shared_defaults_enforce_documented_limits() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    // Defaults are independently pinned here, rather than imported constants.
    let (probe, gate) = gated(options())?;
    begin_gate(&probe, LogLevel::Debug)?;
    for _ in 0..256 {
        emit_engine(LogLevel::Debug, "q");
    }
    emit_engine(LogLevel::Debug, "q");
    stats(&probe, 1, 0, 0);
    gate.release()?;
    assert_eq!(probe.next()?.tag, "log_subscription_overflow");
    for _ in 0..256 {
        assert_eq!(probe.next()?.level, LogLevel::Debug);
    }
    probe.finish()?;

    let (probe, gate) = gated(options().with_queue_capacity(128))?;
    begin_gate(&probe, LogLevel::Info)?;
    let exact = "x".repeat(16_384 - 2);
    for _ in 0..64 {
        emit_engine(LogLevel::Info, &exact);
    }
    emit_engine(LogLevel::Info, "q");
    emit_engine(LogLevel::Info, &format!("{exact}x"));
    stats(&probe, 0, 1, 1);
    // Close while blocked: no reliance on ordering of optional synthetic reports.
    let mut probe = probe;
    drop(probe.subscription.take());
    gate.release()?;
    probe.finish()
}

#[test]
fn record_limit_counts_exact_utf8_bytes() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let probe = probe(
        options()
            .with_max_record_bytes(17)
            .with_max_queued_bytes(34),
    )?;
    for value in ["🙂", "🙂x"] {
        crate::common::log::log_def::on_log(
            "é".to_string(),
            LogLevel::Info,
            LogType::Engine,
            "界",
            Some("v"),
            Some(vec![json!(value)]),
        );
    }
    emit_engine(LogLevel::Error, "sentinel");
    let exact = probe.next()?;
    assert_eq!(exact.location, "é");
    assert_eq!(exact.tag, "界");
    assert_eq!(exact.content, "{\"v\":\"🙂\"}");
    assert_eq!(
        exact.location.len() + exact.tag.len() + exact.content.len(),
        17
    );
    stats(&probe, 0, 0, 1);
    assert_eq!(probe.next()?.tag, "sentinel");
    probe.finish()
}

#[test]
fn dequeue_refunds_bytes_despite_retained_arc() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    // The gate record is 6 bytes. Its callback and the test both retain its Arc.
    let (probe, gate) = gated(
        options()
            .with_max_level(LogLevel::Warn)
            .with_queue_capacity(2)
            .with_max_record_bytes(6)
            .with_max_queued_bytes(6),
    )?;
    let retained = begin_gate(&probe, LogLevel::Error)?;
    emit_engine(LogLevel::Error, "next");
    emit_engine(LogLevel::Error, "full");
    stats(&probe, 0, 1, 0);
    gate.release()?;
    let second = probe.next()?;
    assert_eq!(second.tag, "next");
    // Both retained records remain live, but all queue reservations were refunded.
    emit_engine(LogLevel::Error, "last");
    assert_eq!(probe.next()?.tag, "last");
    stats(&probe, 0, 1, 0);
    assert_eq!(retained.tag, "gate");
    assert_eq!(second.tag, "next");
    probe.finish()
}

#[test]
fn drop_reason_priority_and_send_failure_refund() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let (probe, gate) = gated(
        options()
            .with_max_level(LogLevel::Warn)
            .with_queue_capacity(1)
            .with_max_record_bytes(6)
            .with_max_queued_bytes(6),
    )?;
    begin_gate(&probe, LogLevel::Error)?;
    emit_engine(LogLevel::Error, "full");
    emit_engine(LogLevel::Error, "large"); // 7 bytes; all three bounds would fail.
    emit_engine(LogLevel::Error, "full"); // Byte and record count both fail.
    stats(&probe, 0, 1, 1);
    gate.release()?;
    assert_eq!(probe.next()?.tag, "full");
    probe.finish()?;

    let (probe, gate) = gated(
        options()
            .with_max_level(LogLevel::Warn)
            .with_queue_capacity(1)
            .with_max_record_bytes(6)
            .with_max_queued_bytes(12),
    )?;
    begin_gate(&probe, LogLevel::Error)?;
    emit_engine(LogLevel::Error, "full");
    for _ in 0..3 {
        emit_engine(LogLevel::Error, "full");
    }
    // Each failed try_send must refund its reservation; otherwise later attempts
    // incorrectly count as byte_budget instead of queue_full.
    stats(&probe, 3, 0, 0);
    gate.release()?;
    assert_eq!(probe.next()?.tag, "full");
    emit_engine(LogLevel::Error, "last");
    assert_eq!(probe.next()?.tag, "last");
    stats(&probe, 3, 0, 0);
    probe.finish()
}

#[test]
fn warn_listener_drops_without_debug_overflow() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let (probe, gate) = gated(
        options()
            .with_max_level(LogLevel::Warn)
            .with_queue_capacity(1),
    )?;
    begin_gate(&probe, LogLevel::Warn)?;
    emit_engine(LogLevel::Error, "queued");
    emit_engine(LogLevel::Warn, "dropped");
    emit_engine(LogLevel::Debug, "filtered");
    stats(&probe, 1, 0, 0);
    gate.release()?;
    let record = probe.next()?;
    assert_eq!(record.tag, "queued", "Debug overflow bypassed the filter");
    assert_eq!(record.level, LogLevel::Error);
    stats(&probe, 1, 0, 0);
    probe.finish()
}

#[test]
fn tiny_record_limit_suppresses_overflow_report() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let (probe, gate) = gated(
        options()
            .with_queue_capacity(1)
            .with_max_record_bytes(6)
            .with_max_queued_bytes(12),
    )?;
    begin_gate(&probe, LogLevel::Debug)?;
    emit_engine(LogLevel::Debug, "next");
    emit_engine(LogLevel::Debug, "full");
    stats(&probe, 1, 0, 0);
    gate.release()?;
    assert_eq!(probe.next()?.tag, "next");
    stats(&probe, 1, 0, 0);
    probe.finish()
}

#[test]
fn concurrent_producers_obey_byte_limit() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    const PRODUCERS: usize = 8;
    const PER_PRODUCER: usize = 32;
    const FITS: usize = 8;
    let (probe, gate) = gated(
        options()
            .with_max_level(LogLevel::Warn)
            .with_queue_capacity(64)
            .with_max_record_bytes(6)
            .with_max_queued_bytes(FITS * 6),
    )?;
    begin_gate(&probe, LogLevel::Error)?;
    let barrier = Arc::new(Barrier::new(PRODUCERS));
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|_| {
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..PER_PRODUCER {
                    emit_engine(LogLevel::Error, "data");
                }
            })
        })
        .collect();
    for producer in producers {
        producer.join().map_err(|_| "producer panicked")?;
    }
    stats(&probe, 0, (PRODUCERS * PER_PRODUCER - FITS) as u64, 0);
    gate.release()?;
    for _ in 0..FITS {
        assert_eq!(probe.next()?.tag, "data");
    }
    emit_engine(LogLevel::Error, "last");
    assert_eq!(probe.next()?.tag, "last");
    stats(&probe, 0, (PRODUCERS * PER_PRODUCER - FITS) as u64, 0);
    probe.finish()
}

#[test]
fn drop_does_not_wait_for_blocked_shared_callback() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let (mut probe, gate) = gated(options())?;
    let record = begin_gate(&probe, LogLevel::Info)?;
    let weak = Arc::downgrade(&record);
    drop(record);
    emit_engine(LogLevel::Info, "backlog");
    let subscription = probe.subscription.take().unwrap();
    let (done_tx, done) = mpsc::channel();
    let dropper = std::thread::spawn(move || {
        drop(subscription);
        let _ = done_tx.send(());
    });
    done.recv_timeout(WAIT)?;
    dropper.join().map_err(|_| "dropper panicked")?;
    assert!(!OpenNetLogger::is_enabled(LogType::Engine));
    assert!(weak.upgrade().is_some(), "running callback lost its record");
    // Drop has returned, but memory may remain until the callback returns.
    gate.release()?;
    probe.finish()?;
    assert!(
        weak.upgrade().is_none(),
        "worker retained its delivered record"
    );
    Ok(())
}

#[test]
fn shared_callback_unsubscribes_and_suppresses_recursion() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let survivor = probe(options())?;
    let holder = Arc::new(Mutex::new(None::<LogSubscription>));
    let callback_holder = Arc::clone(&holder);
    let evaluations = Arc::new(AtomicUsize::new(0));
    let callback_evaluations = Arc::clone(&evaluations);
    let (done_tx, done) = mpsc::channel();
    let (dropped_tx, dropped) = mpsc::channel();
    let marker = NotifyDrop(dropped_tx);
    let subscription = OpenNetLogger::register_shared_log_listener(
        Box::new(move |_| {
            let _keep_alive = &marker;
            log_t!(LogType::Engine; "recursive", "n", callback_evaluations.fetch_add(1, Ordering::SeqCst));
            drop(callback_holder.lock().unwrap().take());
            let _ = done_tx.send(());
        }),
        options(),
    )?;
    *holder.lock().unwrap() = Some(subscription);
    log_t!(LogType::Engine; "first");
    done.recv_timeout(WAIT)?;
    dropped.recv_timeout(WAIT)?;
    assert!(holder.lock().unwrap().is_none());
    assert_eq!(evaluations.load(Ordering::SeqCst), 0);
    assert_eq!(survivor.next()?.tag, "first");
    log_t!(LogType::Engine; "second");
    assert_eq!(survivor.next()?.tag, "second");
    survivor.finish()
}

#[test]
fn shared_callback_panic_keeps_later_delivery() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let probe = probe_with(options(), |record| {
        if record.tag == "panic" {
            panic!("intentional shared callback panic");
        }
    })?;
    log_t!(LogType::Engine; "panic");
    assert_eq!(probe.next()?.tag, "panic");
    log_t!(LogType::Engine; "after");
    assert_eq!(probe.next()?.tag, "after");
    stats(&probe, 0, 0, 0);
    probe.finish()
}

#[test]
fn shared_overflow_preserves_legacy_count_fields() -> TestResult {
    if !in_isolated_process()? {
        return Ok(());
    }
    let (probe, gate) = gated(options().with_queue_capacity(1))?;
    begin_gate(&probe, LogLevel::Info)?;
    emit_engine(LogLevel::Info, "queued");
    emit_engine(LogLevel::Info, "dropped");
    emit_engine(LogLevel::Info, "dropped");
    stats(&probe, 2, 0, 0);
    gate.release()?;
    let overflow = probe.next()?;
    assert_eq!(overflow.tag, "log_subscription_overflow");
    assert_eq!(overflow.log_type, LogType::Engine);
    assert_eq!(overflow.level, LogLevel::Debug);
    assert!(overflow.location.is_empty());
    let value: serde_json::Value = serde_json::from_str(&overflow.content)?;
    assert_eq!(value["dropped"], 2);
    assert_eq!(value["dropped_total"], 2);
    assert_eq!(probe.next()?.tag, "queued");
    stats(&probe, 2, 0, 0);
    probe.finish()
}

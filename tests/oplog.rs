//! Exercise the exported macros from a consumer with no transport enabled.
use open_net::{
    oplog_e, oplog_r, oplog_s, oplog_t, LogLevel, LogSubscriptionOptions, LogType, OpenNetLogger,
};
use std::{cell::Cell, collections::BTreeMap, sync::mpsc, time::Duration};

#[test]
fn downstream_logging_preserves_filters_fields_and_call_site(
) -> Result<(), Box<dyn std::error::Error>> {
    let evaluations = Cell::new(0);
    let mark = || evaluations.set(evaluations.get() + 1);
    oplog_s!(LogType::Engine, { mark(); LogLevel::Key }; "no listener");
    let (tx, rx) = mpsc::channel();
    let options = LogSubscriptionOptions::new(&[LogType::Engine, LogType::HTTP]);
    let _listener = OpenNetLogger::register_shared_log_listener(
        Box::new(move |record| {
            if tx.send(record).is_err() {
                eprintln!("log receiver closed");
            }
        }),
        options,
    )?;
    oplog_s!(LogType::TCP, { mark(); LogLevel::Info }; "wrong origin");
    oplog_s!(LogType::Engine, LogLevel::None; { mark(); "filtered" }, { mark(); "key" }, mark());
    if evaluations.get() != 0 {
        return Err("a disabled macro evaluated its arguments".into());
    }

    let message = String::from("hello");
    oplog_s!("debug",);
    oplog_r!(LogType::HTTP; "read", "bytes", 32,);
    oplog_t!("ready", "name|count|name", "first", 3, message);
    oplog_e!(LogType::HTTP; "failed");
    oplog_s!({ mark(); LogType::Engine }, { mark(); LogLevel::Key };
        { mark(); "custom" }, { mark(); "message" }, { mark(); &message },);
    oplog_r!("empty", "unused");
    // JSON object keys cannot be arrays. A bad payload must not unwind or
    // disclose the user's tag, field names, partially serialized data or error.
    let invalid = BTreeMap::from([(vec![1, 2], "private")]);
    oplog_t!("private", "other|map", "private", invalid);
    if evaluations.get() != 5 {
        return Err("an enabled argument did not run exactly once".into());
    }

    for (tag, origin, level, payload) in [
        ("debug", LogType::Engine, LogLevel::Debug, "{}"),
        ("read", LogType::HTTP, LogLevel::Debug, r#"{"bytes":32}"#),
        (
            "ready",
            LogType::Engine,
            LogLevel::Info,
            r#"{"name":"hello","count":3}"#,
        ),
        ("failed", LogType::HTTP, LogLevel::Error, "{}"),
        (
            "custom",
            LogType::Engine,
            LogLevel::Key,
            r#"{"message":"hello"}"#,
        ),
        ("empty", LogType::Engine, LogLevel::Debug, "{}"),
        (
            "oplog.serialization_error",
            LogType::Engine,
            LogLevel::Error,
            "{}",
        ),
    ] {
        let record = rx.recv_timeout(Duration::from_secs(2))?;
        if record.tag != tag
            || record.log_type != origin
            || record.level != level
            || record.content != payload
            || !record.location.starts_with(file!())
        {
            return Err(format!("unexpected log record for {tag}").into());
        }
    }
    Ok(())
}

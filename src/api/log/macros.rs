use super::{LogLevel, LogType, OpenNetLogger};
use crate::common::log::log_def::on_log;
use serde_json::Value;

impl OpenNetLogger {
    // Macro expansion in a downstream crate cannot name the private log module.
    // The SDK supplies the location and timestamp, as for internal records.
    #[doc(hidden)]
    #[track_caller]
    pub fn __oplog(
        origin: LogType,
        level: LogLevel,
        tag: &str,
        payload: Option<(&str, serde_json::Result<Vec<Value>>)>,
    ) {
        let location = std::panic::Location::caller().to_string();
        match payload {
            None => on_log(location, level, origin, tag, None, None),
            Some((fields, Ok(values))) => {
                on_log(location, level, origin, tag, Some(fields), Some(values));
            }
            // Neither a serializer's error text nor partial data is safe to log.
            Some((_, Err(_))) => on_log(
                location,
                LogLevel::Error,
                origin,
                "oplog.serialization_error",
                None,
                None,
            ),
        }
    }
}

/// Emits a structured Debug record, optionally specifying the origin and level.
///
/// The default origin is [`LogType::Engine`]. Only interested listeners cause
/// the tag, field names and values to be evaluated. Values are borrowed for
/// serialization. A serialization error emits an `oplog.serialization_error`
/// record without the original payload. Never include secrets in log arguments.
///
/// ```
/// use open_net::{oplog_s, LogLevel, LogType};
/// oplog_s!("ready");
/// oplog_s!(LogType::HTTP; "response", "status|bytes", 200, 1024);
/// oplog_s!(LogType::Engine, LogLevel::Key; "started");
/// ```
#[macro_export]
macro_rules! oplog_s {
    (@payload) => { ::core::option::Option::None };
    (@payload $fields:expr $(, $value:expr)*) => {
        ::core::option::Option::Some((
            $fields,
            ::core::iter::IntoIterator::into_iter([
                $($crate::__serde_json::to_value(&$value)),*
            ]).collect()
        ))
    };
    ($origin:expr, $level:expr; $tag:expr $(, $fields:expr $(, $value:expr)*)? $(,)?) => {{
        let origin = $origin;
        if $crate::OpenNetLogger::is_enabled(origin) {
            let level = $level;
            if $crate::OpenNetLogger::is_enabled_for(origin, level) {
                $crate::OpenNetLogger::__oplog(
                    origin, level, $tag, $crate::oplog_s!(@payload $($fields $(, $value)*)?)
                );
            }
        }
    }};
    ($($args:tt)+) => { $crate::oplog_r!($($args)+) };
}

/// Emits a structured Debug record. See [`oplog_s!`](crate::oplog_s) for field syntax.
#[macro_export]
macro_rules! oplog_r {
    ($origin:expr; $($arg:expr),+ $(,)?) => {
        $crate::oplog_s!($origin, $crate::LogLevel::Debug; $($arg),+)
    };
    ($($arg:expr),+ $(,)?) => {
        $crate::oplog_r!($crate::LogType::Engine; $($arg),+)
    };
}

/// Emits a structured Info record. See [`oplog_s!`](crate::oplog_s) for field syntax.
#[macro_export]
macro_rules! oplog_t {
    ($origin:expr; $($arg:expr),+ $(,)?) => {
        $crate::oplog_s!($origin, $crate::LogLevel::Info; $($arg),+)
    };
    ($($arg:expr),+ $(,)?) => {
        $crate::oplog_t!($crate::LogType::Engine; $($arg),+)
    };
}

/// Emits a structured Error record. See [`oplog_s!`](crate::oplog_s) for field syntax.
#[macro_export]
macro_rules! oplog_e {
    ($origin:expr; $($arg:expr),+ $(,)?) => {
        $crate::oplog_s!($origin, $crate::LogLevel::Error; $($arg),+)
    };
    ($($arg:expr),+ $(,)?) => {
        $crate::oplog_e!($crate::LogType::Engine; $($arg),+)
    };
}

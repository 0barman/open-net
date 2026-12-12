pub mod listener;
pub mod log_def;
pub mod log_info;
pub mod log_level;
pub mod logger;
pub mod summary;

// Internal compatibility paths point to the canonical API definitions.
#[allow(unused_imports)]
pub(crate) use crate::api::log::{
    LogInfo, LogLevel, LogListener, LogSubscription, LogType, OpenNetLogger,
};

#[cfg(test)]
mod shared_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

// Exercise each import independently so exporting a single macro fails its doctest.
#[cfg(doctest)]
mod downstream_visibility {
    //! ```compile_fail
    //! use open_net::log_s;
    //! ```
    //! ```compile_fail
    //! use open_net::log_e;
    //! ```
    //! ```compile_fail
    //! open_net::log_s!("example");
    //! ```
    //! ```compile_fail
    //! use open_net::log_t;
    //! ```
    //! ```compile_fail
    //! use open_net::log_r;
    //! ```
    //! ```compile_fail
    //! use open_net::err;
    //! ```
    //! ```compile_fail
    //! use open_net::internal_log;
    //! ```
    //! ```compile_fail
    //! use open_net::location;
    //! ```
    //! ```compile_fail
    //! use open_net::__log::on_log;
    //! ```
}

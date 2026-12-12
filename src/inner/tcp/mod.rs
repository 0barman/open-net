//! Connection ownership, I/O workers and scheduling for the TCP client API.
pub(crate) mod client;
pub(crate) mod connection;
pub(crate) mod heartbeat;
#[cfg(feature = "quality-doctor")]
pub(crate) mod quality;
pub(crate) mod raw;
pub(crate) mod send;
pub(crate) mod session;

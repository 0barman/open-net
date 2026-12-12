use crate::{NetError, Result};
use std::time::Duration;

/// Idle wait time and probe interval for TCP keepalive probes; specific support depends on the running platform.
#[derive(Clone, Debug)]
pub struct TcpKeepaliveConfig {
    /// How long after the connection is idle before sending keepalive probes, the default is 5 seconds.
    pub idle: Duration,
    /// The time interval between consecutive keepalive probes, default 2 seconds.
    pub interval: Duration,
}

impl Default for TcpKeepaliveConfig {
    fn default() -> Self {
        Self {
            idle: Duration::from_secs(5),
            interval: Duration::from_secs(2),
        }
    }
}

impl TcpKeepaliveConfig {
    /// Validates non-zero keepalive durations and platform-native ranges.
    pub fn validate(&self) -> Result<()> {
        nonzero_duration(self.idle, "tcp.keepalive.idle")?;
        nonzero_duration(self.interval, "tcp.keepalive.interval")?;
        // Match socket2's actual option conversion on each target. Unsupported
        // options must not acquire artificial native range restrictions.
        #[cfg(windows)]
        {
            native_keepalive_duration(self.idle, "tcp.keepalive.idle")?;
            native_keepalive_duration(self.interval, "tcp.keepalive.interval")?;
        }
        #[cfg(all(
            unix,
            not(any(
                target_os = "haiku",
                target_os = "openbsd",
                target_os = "nto",
                target_os = "vita"
            ))
        ))]
        native_keepalive_duration(self.idle, "tcp.keepalive.idle")?;
        #[cfg(any(
            target_os = "aix",
            target_os = "android",
            target_os = "dragonfly",
            target_os = "emscripten",
            target_os = "freebsd",
            target_os = "fuchsia",
            target_os = "hurd",
            target_os = "illumos",
            target_os = "ios",
            target_os = "visionos",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "tvos",
            target_os = "watchos",
            target_os = "cygwin",
            target_os = "nuttx",
            all(target_os = "wasi", not(target_env = "p1"))
        ))]
        native_keepalive_duration(self.interval, "tcp.keepalive.interval")?;
        Ok(())
    }
}

pub(crate) fn nonzero_duration(value: Duration, field: &str) -> Result<()> {
    if value.is_zero() {
        Err(NetError::config(field, "must be greater than zero"))
    } else {
        Ok(())
    }
}

#[cfg(windows)]
fn native_keepalive_duration(value: Duration, field: &str) -> Result<()> {
    if value.as_millis() == 0 || value.as_millis() >= u32::MAX as u128 {
        Err(NetError::config(
            field,
            "must be at least one millisecond and below u32::MAX milliseconds",
        ))
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
fn native_keepalive_duration(value: Duration, field: &str) -> Result<()> {
    if value.as_secs() == 0 || value.as_secs() > i32::MAX as u64 {
        Err(NetError::config(
            field,
            "must be at least one second and fit i32 seconds",
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn apply(
    socket: &tokio::net::TcpStream,
    config: &TcpKeepaliveConfig,
) -> std::io::Result<()> {
    socket2::SockRef::from(socket).set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(config.idle)
            .with_interval(config.interval),
    )
}

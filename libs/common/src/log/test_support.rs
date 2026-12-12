use std::io;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Run exactly the current test in a fresh process with its own log registry.
pub(super) fn in_isolated_process() -> io::Result<bool> {
    const CHILD: &str = "OPEN_NET_LOG_TEST_CHILD";
    let thread = std::thread::current();
    let name = thread
        .name()
        .ok_or_else(|| io::Error::other("missing test name"))?;
    if std::env::var(CHILD).as_deref() == Ok(name) {
        return Ok(true);
    }
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", name, "--include-ignored", "--nocapture"])
        .env(CHILD, name)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(io::ErrorKind::TimedOut, name.to_owned()));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprintln!("{stdout}{stderr}");
    if !output.status.success() || !stdout.contains("test result: ok. 1 passed") {
        return Err(io::Error::other(format!("isolated test {name} failed")));
    }
    Ok(false)
}

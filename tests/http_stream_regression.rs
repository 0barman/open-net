#![cfg(feature = "http-client")]

use open_net::api::error::{ErrorKind, ErrorStage};
use open_net::api::http::{
    HttpClient, HttpClientConfig, HttpRequest, HttpRequestMethod, HttpRetryPolicy, HttpTimeouts,
    TimeoutPhase,
};
use open_net::api::retry::{RetryEvent, RetrySchedule, RetrySetting};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
fn check(ok: bool, message: &str) -> TestResult {
    if ok {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}
struct Peer(tokio::task::JoinHandle<TestResult>);
impl Drop for Peer {
    fn drop(&mut self) {
        self.0.abort();
    }
}
async fn peer() -> TestResult<(String, oneshot::Sender<()>, Peer)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        let mut bytes = [0_u8; 512];
        while !request.windows(4).any(|chunk| chunk == b"\r\n\r\n") {
            let n = socket.read(&mut bytes).await?;
            if n == 0 {
                return Err(std::io::Error::other("request EOF").into());
            }
            request.extend_from_slice(&bytes[..n]);
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n")
            .await?;
        let _ = rx.await;
        let _ = socket.write_all(b"x").await;
        Ok(())
    });
    Ok((url, tx, Peer(task)))
}
fn request(policy: HttpRetryPolicy) -> TestResult<HttpRequest> {
    Ok(HttpRequest::builder()
        .path("/")
        .retry_setting(RetrySetting::Policy(policy))
        .build()?)
}

#[tokio::test]
async fn stream_total_deadline_remains_active_after_headers() -> TestResult {
    let (url, release, _peer) = peer().await?;
    let mut config = HttpClientConfig::new(url)?;
    config.request_queue_capacity = 1;
    let client = HttpClient::new(config, "stream-total-budget")?;
    let mut response = client
        .stream(
            HttpRequest::builder()
                .path("/")
                .timeouts(
                    open_net::api::http::HttpTimeouts::new()
                        .with_total_timeout(Duration::from_millis(60)),
                )
                .build()?,
        )
        .await?;
    let result = tokio::time::timeout(Duration::from_secs(2), response.next_chunk()).await?;
    check(
        matches!(result, Some(Err(ref e)) if e.kind() == ErrorKind::DeadlineExceeded && e.context().stage == Some(ErrorStage::Receive)),
        "body must observe total deadline",
    )?;
    tokio::time::timeout(Duration::from_secs(1), client.drain()).await??;
    check(
        response.next_chunk().await.is_none(),
        "terminal error must fuse stream",
    )?;
    let _ = release.send(());
    client.shutdown().await?;
    Ok(())
}

enum TimeoutSource {
    Request,
    ClientConfig,
}

async fn advance_attempt_clock(duration: Duration) {
    // Use real time for socket I/O. A permanently paused runtime can auto-advance
    // to the next timer while waiting for the kernel to signal socket readiness.
    tokio::time::pause();
    tokio::time::advance(duration).await;
    tokio::time::resume();
}

async fn stream_attempt_deadline(source: TimeoutSource, expected_stage: ErrorStage) -> TestResult {
    const BUDGET: Duration = Duration::from_secs(30);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?;
    let mut request = HttpRequest::builder()
        .path("/")
        .retry_setting(RetrySetting::Policy(HttpRetryPolicy::no_retry()));
    match source {
        TimeoutSource::Request => {
            request = request.timeouts(HttpTimeouts::new().with_attempt_timeout(BUDGET))
        }
        TimeoutSource::ClientConfig => config.timeout = BUDGET,
    }
    let client = HttpClient::new(config, "stream-attempt-deadline")?;
    let opening = client.stream(request.build()?);
    tokio::pin!(opening);
    let accept_request = async {
        let (mut socket, _) = listener.accept().await?;
        read_headers(&mut socket).await?;
        TestResult::Ok(socket)
    };
    let mut socket = tokio::select! {
        result = &mut opening => return Err(format!("stream completed before request arrived: {:?}", result.err()).into()),
        socket = accept_request => socket?,
    };
    let error = if expected_stage == ErrorStage::Response {
        // The request arrived, but the peer withholds all response headers.
        advance_attempt_clock(BUDGET).await;
        opening.await.err().ok_or("stream opened without headers")?
    } else {
        // Spend part of the original attempt before headers. A fresh budget
        // starting at stream acquisition would still have 15 seconds at the read.
        advance_attempt_clock(Duration::from_secs(20)).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = opening.await?;
        socket.write_all(b"x").await?;
        advance_attempt_clock(Duration::from_secs(15)).await;
        let error = response
            .next_chunk()
            .await
            .ok_or("missing body timeout")?
            .expect_err("expired ready body was delivered");
        assert!(
            response.next_chunk().await.is_none(),
            "terminal error must fuse stream"
        );
        error
    };
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert_eq!(error.context().stage, Some(expected_stage));
    assert_eq!(error.timeout_phase(), Some(TimeoutPhase::Attempt));
    tokio::time::timeout(Duration::from_secs(1), client.drain()).await??;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn stream_slow_consumer_cannot_read_ready_chunk_after_attempt_deadline() -> TestResult {
    stream_attempt_deadline(TimeoutSource::Request, ErrorStage::Receive).await
}

#[tokio::test]
async fn stream_attempt_timeout_before_headers_reports_response_stage() -> TestResult {
    stream_attempt_deadline(TimeoutSource::Request, ErrorStage::Response).await
}

#[tokio::test]
async fn stream_default_deadline_covers_admission_wait() -> TestResult {
    let (url, release, _peer) = peer().await?;
    let mut config = HttpClientConfig::new(url)?;
    config.request_queue_capacity = 1;
    config = config.with_timeouts(
        open_net::api::http::HttpTimeouts::new().with_total_timeout(Duration::from_millis(60)),
    )?;
    let client = HttpClient::new(config, "stream-admission-budget")?;
    let first = client
        .stream(
            HttpRequest::builder()
                .path("/")
                .timeouts(open_net::api::http::HttpTimeouts::new().without_total_timeout())
                .build()?,
        )
        .await?;
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.stream(HttpRequest::builder().path("/").build()?),
    )
    .await?;
    check(
        matches!(result, Err(ref e) if e.kind() == ErrorKind::DeadlineExceeded && e.context().stage == Some(ErrorStage::Admission)),
        "admission ignored default total deadline",
    )?;
    drop(first);
    let _ = release.send(());
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn stream_observer_completes_only_after_body_eof() -> TestResult {
    let (url, release, _peer) = peer().await?;
    let client = HttpClient::new(HttpClientConfig::new(url)?, "stream-observer-eof")?;
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&events);
    let policy = HttpRetryPolicy::builder()
        .observer(move |event: &RetryEvent| {
            if let Ok(mut values) = recorded.lock() {
                values.push(event.clone());
            }
        })
        .build()?;
    let mut response = client.stream(request(policy)?).await?;
    {
        let events = events
            .lock()
            .map_err(|_| std::io::Error::other("events poisoned"))?;
        check(
            events.len() == 1
                && matches!(
                    events.first(),
                    Some(RetryEvent::AttemptStarted { attempt: 1 })
                ),
            "headers must start observer without completing",
        )?;
    }
    let _ = release.send(());
    while let Some(chunk) = response.next_chunk().await {
        let _ = chunk?;
    }
    let events = events
        .lock()
        .map_err(|_| std::io::Error::other("events poisoned"))?
        .clone();
    check(
        events.len() == 3
            && matches!(events.last(), Some(RetryEvent::Completed(report)) if report.attempts == 1 && report.stop_reason == Some(open_net::api::retry::RetryStopReason::Completed)),
        "EOF must complete observer exactly once",
    )?;
    client.shutdown().await?;
    Ok(())
}

async fn read_headers(socket: &mut tokio::net::TcpStream) -> TestResult {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 512];
    while !bytes.windows(4).any(|value| value == b"\r\n\r\n") {
        let count = socket.read(&mut buffer).await?;
        if count == 0 {
            return Err(std::io::Error::other("request EOF").into());
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    Ok(())
}

#[tokio::test]
async fn old_request_future_drop_cannot_cancel_same_id_new_callback() -> TestResult {
    use async_trait::async_trait;
    use open_net::api::http::{
        HttpRequestId, HttpRequestOptions, HttpRequestTrait, HttpResponseResult,
    };
    struct Callback(oneshot::Sender<HttpResponseResult>);
    #[async_trait]
    impl HttpRequestTrait for Callback {
        fn get_path(&self) -> String {
            "/".to_owned()
        }
        fn get_method(&self) -> HttpRequestMethod {
            HttpRequestMethod::GET
        }
        async fn deal_with_response(self: Box<Self>, result: HttpResponseResult) {
            let _ = self.0.send(result);
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = HttpClient::new(
        HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?,
        "guard-public-aba",
    )?;
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let _peer = Peer(tokio::spawn(async move {
        let (mut first, _) = listener.accept().await?;
        read_headers(&mut first).await?;
        first
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
            .await?;
        drop(first);
        let (mut second, _) = listener.accept().await?;
        read_headers(&mut second).await?;
        let _ = arrived_tx.send(());
        let _ = release_rx.await;
        let _ = second
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\ny")
            .await;
        Ok(())
    }));
    let mut old = Box::pin(client.get("/"));
    check(
        futures_util::poll!(old.as_mut()).is_pending(),
        "first request did not enter pending",
    )?;
    tokio::time::timeout(Duration::from_secs(2), client.drain()).await??;
    let (result_tx, result_rx) = oneshot::channel();
    client.send_with_options(
        Callback(result_tx),
        HttpRequestOptions::default().with_request_id(HttpRequestId(1)),
    )?;
    tokio::time::timeout(Duration::from_secs(2), arrived_rx).await??;
    drop(old);
    let _ = release_tx.send(());
    let response = tokio::time::timeout(Duration::from_secs(2), result_rx).await???;
    check(
        response.body.as_ref() == b"y",
        "old request corrupted replacement",
    )?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn stream_retry_observer_has_six_events_and_body_drop_is_failure() -> TestResult {
    use open_net::api::http::RetryOn;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = HttpClient::new(
        HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?,
        "stream-observer-retry",
    )?;
    let (_release, release_rx) = oneshot::channel::<()>();
    let _peer = Peer(tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        read_headers(&mut socket).await?;
        socket
            .write_all(
                b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
        drop(socket);
        let (mut socket, _) = listener.accept().await?;
        read_headers(&mut socket).await?;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n")
            .await?;
        let _ = release_rx.await;
        Ok(())
    }));
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&events);
    let policy = HttpRetryPolicy::builder()
        .schedule(RetrySchedule::builder().max_attempts(2).build()?)
        .retry_on(RetryOn::standard())
        .observer(move |event: &RetryEvent| {
            if let Ok(mut events) = recorded.lock() {
                events.push(event.clone());
            }
        })
        .build()?;
    let response = client.stream(request(policy)?).await?;
    check(response.attempts == 2, "status retry did not execute")?;
    check(
        events
            .lock()
            .map_err(|_| std::io::Error::other("events poisoned"))?
            .len()
            == 4,
        "observer completed at headers",
    )?;
    drop(response);
    let values = events
        .lock()
        .map_err(|_| std::io::Error::other("events poisoned"))?
        .clone();
    check(
        matches!(values.as_slice(), [RetryEvent::AttemptStarted { attempt: 1 }, RetryEvent::RetryScheduled { attempt: 1, .. }, RetryEvent::AttemptFinished { attempt: 1, final_attempt: false }, RetryEvent::AttemptStarted { attempt: 2 }, RetryEvent::AttemptFinished { attempt: 2, final_attempt: true }, RetryEvent::Completed(report)] if report.attempts == 2 && report.retry_count == 1 && report.stop_reason == Some(open_net::api::retry::RetryStopReason::Cancelled)),
        "stream observer sequence or drop outcome was incorrect",
    )?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_consumes_on_thread_without_tokio_enter() -> TestResult {
    let (url, release, _peer) = peer().await?;
    let client = HttpClient::new(HttpClientConfig::new(url)?, "stream-cross-executor")?;
    let mut response = client
        .stream(
            HttpRequest::builder()
                .path("/")
                .timeouts(
                    open_net::api::http::HttpTimeouts::new()
                        .with_attempt_timeout(Duration::from_secs(2)),
                )
                .build()?,
        )
        .await?;
    let _ = release.send(());
    let thread = std::thread::spawn(move || -> TestResult {
        futures::executor::block_on(async {
            let chunk = response
                .next_chunk()
                .await
                .ok_or_else(|| std::io::Error::other("missing chunk"))??;
            check(chunk.as_ref() == b"x", "wrong cross-executor body")?;
            check(
                response.next_chunk().await.is_none(),
                "cross-executor EOF missing",
            )
        })
    });
    tokio::task::spawn_blocking(move || {
        thread
            .join()
            .map_err(|_| std::io::Error::other("consumer thread failed"))
    })
    .await???;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn stream_attempt_observer_can_cancel_before_network_io() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = HttpClient::new(
        HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?,
        "stream-observer-cancel",
    )?;
    let canceller = client.clone();
    let policy = HttpRetryPolicy::builder()
        .observer(move |event: &RetryEvent| {
            if matches!(event, RetryEvent::AttemptStarted { .. }) {
                let _ = canceller.cancel_all();
            }
        })
        .build()?;
    let result = client.stream(request(policy)?).await;
    check(
        matches!(result, Err(ref error) if error.kind() == ErrorKind::Cancelled),
        "observer cancellation did not stop opening",
    )?;
    check(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err(),
        "observer cancellation still started network I/O",
    )?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn zero_retry_defaults_apply_to_buffered_timeout() -> TestResult {
    for total in [false, true] {
        let (url, release, _peer) = peer().await?;
        let timeouts = if total {
            open_net::api::http::HttpTimeouts::new().with_total_timeout(Duration::from_millis(60))
        } else {
            open_net::api::http::HttpTimeouts::new().with_attempt_timeout(Duration::from_millis(60))
        };
        let config = HttpClientConfig::new(url)?.with_timeouts(timeouts)?;
        let client = HttpClient::new(config, format!("buffered-zero-retry-{total}"))?;
        let result = tokio::time::timeout(Duration::from_secs(2), client.get("/")).await?;
        // Total is now distinct from an individual attempt timeout.
        let expected = if total {
            ErrorKind::DeadlineExceeded
        } else {
            ErrorKind::TimedOut
        };
        check(
            matches!(result, Err(ref error) if error.kind() == expected),
            "zero retry default timeout did not apply",
        )?;
        let _ = release.send(());
        client.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn stream_total_deadline_before_headers_reports_deadline_exceeded() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = HttpClient::new(
        HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?,
        "stream-head-deadline",
    )?;
    let (_release, release_rx) = oneshot::channel::<()>();
    let _peer = Peer(tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        read_headers(&mut socket).await?;
        let _ = release_rx.await;
        Ok(())
    }));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.stream(
            HttpRequest::builder()
                .path("/")
                .timeouts(
                    open_net::api::http::HttpTimeouts::new()
                        .with_total_timeout(Duration::from_millis(60)),
                )
                .build()?,
        ),
    )
    .await?;
    check(
        matches!(result, Err(ref error) if error.kind() == ErrorKind::DeadlineExceeded),
        "header total deadline lost its error kind",
    )?;
    tokio::time::timeout(Duration::from_secs(1), client.drain()).await??;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn stream_config_timeout_includes_paused_consumption() -> TestResult {
    stream_attempt_deadline(TimeoutSource::ClientConfig, ErrorStage::Receive).await
}

#[tokio::test]
async fn dropped_stream_opening_cleans_before_completed_observer() -> TestResult {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct CapacityProbe;

    #[open_net::async_trait]
    impl open_net::api::http::HttpRequestTrait for CapacityProbe {
        fn get_path(&self) -> String {
            "/".to_owned()
        }

        fn get_method(&self) -> HttpRequestMethod {
            HttpRequestMethod::GET
        }

        async fn deal_with_response(
            self: Box<Self>,
            result: open_net::api::http::HttpResponseResult,
        ) {
            if let Err(error) = result {
                eprintln!("capacity probe completed with {error}");
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?;
    config.request_queue_capacity = 1;
    let client = HttpClient::new(config, "stream-opening-drop")?;
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (_release, release_rx) = oneshot::channel::<()>();
    let _peer = Peer(tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        read_headers(&mut socket).await?;
        let _ = arrived_tx.send(());
        let _ = release_rx.await;
        Ok(())
    }));
    let cleanup_seen = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&cleanup_seen);
    let reentrant = client.clone();
    let policy = HttpRetryPolicy::builder().observer(move |event: &RetryEvent| {
        if matches!(event, RetryEvent::Completed(report) if report.attempts == 1 && report.stop_reason == Some(open_net::api::retry::RetryStopReason::Cancelled)) {
            // This is a nonblocking capacity check using the public submit API.
            observed.store(reentrant.send(CapacityProbe).is_ok(), Ordering::SeqCst);
        }
    }).build()?;
    let opening_client = client.clone();
    let task = tokio::spawn(async move {
        opening_client
            .stream(request(policy)?)
            .await
            .map_err(Into::into) as TestResult<_>
    });
    tokio::time::timeout(Duration::from_secs(2), arrived_rx).await??;
    task.abort();
    let _ = task.await;
    check(
        cleanup_seen.load(Ordering::SeqCst),
        "opening drop notified observer before returning quota",
    )?;
    client.shutdown().await?;
    Ok(())
}

#[path = "support/crypto_provider.rs"]
mod crypto_provider;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SseEnding {
    End,
    Cancel,
    Drop,
    Truncate,
    Timeout,
}

async fn sse_exchange(method: &str, ending: SseEnding) -> TestResult {
    use open_net::api::http::{HeaderMap, HeaderValue, HttpTimeouts};
    use tokio::io::{AsyncBufReadExt, BufReader};

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = HttpClientConfig::new(format!("http://{}", listener.local_addr()?))?;
    config.request_queue_capacity = 1;
    let client = HttpClient::new(config, "sse-events-wire")?;
    let (first_seen, first_consumed) = oneshot::channel();
    let serve = async {
        let (mut socket, _) = listener.accept().await?;
        let mut input = BufReader::new(&mut socket);
        let mut line = String::new();
        input.read_line(&mut line).await?;
        check(
            line == format!("{method} /events HTTP/1.1\r\n"),
            "unexpected SSE request",
        )?;
        loop {
            line.clear();
            check(
                input.read_line(&mut line).await? > 0,
                "incomplete request headers",
            )?;
            if line == "\r\n" {
                break;
            }
        }
        if method == "POST" {
            let mut body = [0; 2];
            input.read_exact(&mut body).await?;
            check(&body == b"{}", "POST body changed")?;
        }
        let segment = "event: segment\r\ndata: 第一行\r\ndata: 第二行\r\n\r\n";
        let end = "event: end\ndata:\n\n";
        let length = segment.len() + end.len();
        let headers = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n");
        socket.write_all(headers.as_bytes()).await?;
        socket.write_all(segment.as_bytes()).await?;
        first_consumed.await?;
        match ending {
            SseEnding::End => socket.write_all(end.as_bytes()).await?,
            SseEnding::Truncate => socket.shutdown().await?,
            SseEnding::Cancel | SseEnding::Drop | SseEnding::Timeout => {
                let mut byte = [0];
                check(
                    socket.read(&mut byte).await? == 0,
                    "connection still active",
                )?;
            }
        }
        TestResult::Ok(())
    };
    let consume = async {
        let mut headers = HeaderMap::new();
        headers.insert("accept", HeaderValue::from_static("text/event-stream"));
        let response = if method == "GET" {
            client.sse("/events", headers).await?
        } else {
            let mut request = HttpRequest::builder()
                .method("POST")
                .path("/events")
                .headers(headers)
                .header("content-type", "application/json")?
                .body(open_net::Bytes::from_static(b"{}"));
            if ending == SseEnding::Timeout {
                request = request.timeouts(
                    HttpTimeouts::new().with_idle_read_timeout(Duration::from_millis(500)),
                );
            }
            client.stream(request.build()?).await?
        };
        check(
            response.status == http::StatusCode::OK,
            "unexpected SSE status",
        )?;
        let id = response.request_id;
        let mut events = response.into_sse_events(256)?;
        let first = events.next_event().await.transpose()?;
        check(
            first.is_some_and(|e| e.event == "segment" && e.data == "第一行\n第二行"),
            "invalid segment event",
        )?;
        first_seen
            .send(())
            .map_err(|_| std::io::Error::other("SSE peer stopped"))?;
        if ending == SseEnding::Cancel {
            client.cancel(id)?;
        }
        match ending {
            SseEnding::Drop => drop(events),
            SseEnding::End => {
                let last = events.next_event().await.transpose()?;
                check(
                    last.is_some_and(|e| e.event == "end" && e.data.is_empty()),
                    "invalid end event",
                )?;
                check(events.next_event().await.is_none(), "expected clean EOF")?;
            }
            SseEnding::Cancel | SseEnding::Timeout | SseEnding::Truncate => {
                let error = match events.next_event().await {
                    Some(Err(error)) => error,
                    _ => return Err(std::io::Error::other("missing terminal stream error").into()),
                };
                if ending == SseEnding::Cancel {
                    check(
                        error.kind() == ErrorKind::Cancelled,
                        "cancellation cause lost",
                    )?;
                } else if ending == SseEnding::Timeout {
                    check(
                        error.context().http_timeout_phase
                            == Some(open_net::api::http::TimeoutPhase::IdleRead),
                        "idle timeout cause lost",
                    )?;
                }
                check(
                    events.next_event().await.is_none(),
                    "expected EOF after error",
                )?;
            }
        }
        client.drain().await?;
        client.shutdown().await?;
        TestResult::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(serve, consume)
    })
    .await??;
    use futures_util::FutureExt;
    check(
        listener.accept().now_or_never().is_none(),
        "SSE request was repeated",
    )
}

#[tokio::test]
async fn sse_events_get_and_post_deliver_named_events() -> TestResult {
    for method in ["GET", "POST"] {
        sse_exchange(method, SseEnding::End).await?;
    }
    Ok(())
}

#[tokio::test]
async fn sse_events_release_cancelled_dropped_truncated_and_expired_post() -> TestResult {
    for ending in [
        SseEnding::Cancel,
        SseEnding::Drop,
        SseEnding::Truncate,
        SseEnding::Timeout,
    ] {
        sse_exchange("POST", ending).await?;
    }
    Ok(())
}

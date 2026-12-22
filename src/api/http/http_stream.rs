use crate::api::error::NetError;
use crate::api::http::http_response::HttpRequestId;
use bytes::Bytes;
use futures_util::Stream;
use http::{HeaderMap, StatusCode};
use std::pin::Pin;
#[cfg(feature = "http-client-http2")]
use std::sync::{Arc, Mutex};

/// Owned, sendable stream of response body chunks.
///
/// Each item is an independently owned [`Bytes`] chunk. `None` marks clean EOF;
/// an error item terminates delivery for the associated response. The stream is
/// `'static` so it can outlive the worker future that opened the response. After
/// its first error it returns permanent EOF. For SDK transport responses, attempt,
/// total, and idle deadlines continue elapsing while consumption is paused. The
/// SDK releases expired transport resources independently of further polling;
/// the next poll returns the terminal error once, followed by permanent EOF.
pub type HttpByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, NetError>> + Send + 'static>>;

/// A response whose body is consumed incrementally.
///
/// Headers and status are available immediately; body bytes are pulled from
/// [`Self::stream`] with [`Self::next_chunk`]. The response does not buffer the
/// whole body and therefore is appropriate for large or long-lived payloads.
///
/// SDK transport streams retain admission capacity until EOF, error, drop, or
/// termination by the SDK supervisor. Timeouts, cancellation, and client shutdown
/// release network resources and admission capacity even if the stream is kept
/// without polling. A later poll receives the terminal error once and then EOF.
///
/// The idle budget includes time spent processing delivered bytes or otherwise
/// pausing consumption. Only delivery of a nonempty chunk resets it; the SDK does
/// not prefetch body bytes to extend this budget. Disable or increase idle timeout
/// when long consumption pauses are expected. With every timeout disabled, a
/// retained stream remains active until consumption, drop, cancellation, or
/// shutdown ends it, and can keep `HttpClient::drain` waiting in the meantime.
/// The opening runtime must remain alive for network I/O; deadline supervision
/// also requires the SDK runtime to remain alive and receive scheduling time.
/// Custom streams supplied to [`Self::new`] retain their own lifecycle semantics.
pub struct HttpStreamResponse {
    /// Response status code returned by the peer.
    pub status: StatusCode,
    /// Response headers returned by the peer.
    pub headers: HeaderMap,
    /// Identifier assigned to the originating request.
    pub request_id: HttpRequestId,
    /// Number of transport attempts used before the stream was opened.
    pub attempts: u32,
    /// Incremental body stream.
    pub stream: HttpByteStream,
    #[cfg(feature = "http-client-http2")]
    info: crate::api::http::HttpResponseInfo,
    #[cfg(feature = "http-client-http2")]
    flow_control: Option<Arc<Mutex<crate::api::http::Http2FlowControlSnapshot>>>,
}

impl HttpStreamResponse {
    /// Construct a streaming response with transport metadata omitted.
    ///
    /// This constructor remains useful to custom middleware and tests. A transport-created
    /// response is enriched internally with transport metadata.
    pub fn new(
        status: StatusCode,
        headers: HeaderMap,
        request_id: HttpRequestId,
        attempts: u32,
        stream: HttpByteStream,
    ) -> Self {
        // The old HTTP/2 wrapper hid custom streams' size hints. Preserve that
        // public behavior without allocating counters or locking on each poll.
        #[cfg(feature = "http-client-http2")]
        let stream = {
            let mut inner = stream;
            Box::pin(futures_util::stream::poll_fn(move |cx| {
                inner.as_mut().poll_next(cx)
            }))
        };
        Self::from_parts(status, headers, request_id, attempts, stream)
    }

    pub(crate) fn from_parts(
        status: StatusCode,
        headers: HeaderMap,
        request_id: HttpRequestId,
        attempts: u32,
        stream: HttpByteStream,
    ) -> Self {
        Self {
            status,
            headers,
            request_id,
            attempts,
            stream,
            #[cfg(feature = "http-client-http2")]
            info: crate::api::http::HttpResponseInfo::default(),
            #[cfg(feature = "http-client-http2")]
            flow_control: None,
        }
    }

    #[cfg(feature = "http-client-http2")]
    pub(crate) fn with_info(mut self, info: crate::api::http::HttpResponseInfo) -> Self {
        // Only a negotiated HTTP/2 response publishes delivery counters.
        if let Some(snapshot) = info.flow_control {
            let state = Arc::new(Mutex::new(snapshot));
            self.stream = Box::pin(CountedStream {
                inner: self.stream,
                state: Arc::clone(&state),
            });
            self.flow_control = Some(state);
        }
        self.info = info;
        self
    }

    #[cfg(feature = "http-client-http2")]
    pub fn info(&self) -> &crate::api::http::HttpResponseInfo {
        &self.info
    }

    #[cfg(feature = "http-client-http2")]
    pub fn flow_control(&self) -> Option<crate::api::http::Http2FlowControlSnapshot> {
        self.flow_control.as_ref().map(|state| match state.lock() {
            Ok(snapshot) => *snapshot,
            Err(_) => {
                crate::log_e!(crate::LogType::HTTP; "http.flow_control", "error", "poisoned_lock");
                Default::default()
            }
        })
    }

    /// Return the UTF-8 `Content-Type` header value, if present.
    pub fn content_type(&self) -> Option<&str> {
        self.headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
    }

    /// Await and return the next body chunk.
    ///
    /// `None` indicates clean end of stream. A returned error should be treated
    /// as terminal for this response; the stream does not transparently replay
    /// bytes that have already been consumed.
    pub async fn next_chunk(&mut self) -> Option<Result<Bytes, NetError>> {
        use futures_util::StreamExt;
        self.stream.next().await
    }

    /// Consume this response as a sequence of UTF-8 server-sent events.
    ///
    /// The media type must be `text/event-stream` (parameters are accepted).
    /// Use [`Self::check_status`] first for the desired HTTP status policy.
    /// `max_event_bytes` is a positive limit on one event block. Each nonempty
    /// line counts its wire bytes plus one normalized line ending. The optional
    /// stream-opening BOM and blank separator are free. The limit also bounds an
    /// unfinished line. Complete events already read from a chunk are yielded in order.
    /// The decoder inherits this response's lifecycle and never reconnects.
    pub fn into_sse_events(self, max_event_bytes: usize) -> Result<super::SseEvents, NetError> {
        super::SseEvents::new(self, max_event_bytes)
    }

    /// Check the response status against a caller-selected acceptance policy.
    pub fn check_status(&self, policy: crate::api::http::HttpStatusPolicy) -> Result<(), NetError> {
        if policy.accepts(self.status) {
            Ok(())
        } else {
            Err(NetError::from_http_status(self.status))
        }
    }
}

#[cfg(feature = "http-client-http2")]
struct CountedStream {
    inner: HttpByteStream,
    state: Arc<Mutex<crate::api::http::Http2FlowControlSnapshot>>,
}

#[cfg(feature = "http-client-http2")]
impl futures_util::Stream for CountedStream {
    type Item = Result<Bytes, NetError>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let result = this.inner.as_mut().poll_next(cx);
        if let std::task::Poll::Ready(Some(Ok(bytes))) = &result {
            if let Ok(mut snapshot) = this.state.lock() {
                snapshot.body_bytes_delivered = snapshot
                    .body_bytes_delivered
                    .saturating_add(bytes.len() as u64);
                snapshot.body_chunks_delivered = snapshot.body_chunks_delivered.saturating_add(1);
            }
        }
        result
    }
}

#[cfg(all(test, feature = "http-client-http2"))]
#[tokio::test]
async fn only_negotiated_http2_streams_track_delivery() -> Result<(), Box<dyn std::error::Error>> {
    use crate::api::http::{Http2Config, HttpResponseInfo};
    use http::Version;

    let body = || futures_util::stream::iter([Ok(Bytes::from_static(b"abc")), Ok(Bytes::new())]);
    let mut custom = HttpStreamResponse::new(
        StatusCode::OK,
        HeaderMap::new(),
        HttpRequestId(1),
        1,
        Box::pin(body()),
    );
    if custom.flow_control.is_some()
        || custom.stream.size_hint() != (0, None)
        || custom.next_chunk().await.transpose()? != Some(Bytes::from_static(b"abc"))
        || custom.stream.size_hint() != (0, None)
    {
        return Err("unexpected custom stream metadata or delivery".into());
    }
    for version in [Version::HTTP_11, Version::HTTP_2] {
        let response = HttpStreamResponse::from_parts(
            StatusCode::OK,
            HeaderMap::new(),
            HttpRequestId(1),
            1,
            Box::pin(body()),
        );
        let info = HttpResponseInfo::from_response(version, &Http2Config::new());
        let mut response = response.with_info(info);
        if response.flow_control() != info.flow_control {
            return Err("unexpected initial delivery counters".into());
        }
        if response.next_chunk().await.transpose()? != Some(Bytes::from_static(b"abc"))
            || response.next_chunk().await.transpose()? != Some(Bytes::new())
            || response.next_chunk().await.is_some()
        {
            return Err("stream contents or EOF changed".into());
        }
        let mut expected = info.flow_control;
        if let Some(flow) = &mut expected {
            flow.body_bytes_delivered = 3;
            flow.body_chunks_delivered = 2;
        }
        if response.flow_control() != expected || response.info() != &info {
            return Err("delivery counters or initial response metadata changed".into());
        }
    }
    Ok(())
}

//! Direct TCP and target TLS primitives shared by native transport clients.

pub(crate) mod keepalive;

use crate::error::{ErrorKind, ErrorStage, NetError};
use std::collections::{HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{sleep_until, timeout_at, Instant};

const TCP_FALLBACK_DELAY: Duration = Duration::from_millis(250);
const TCP_PROBE_REPLACEMENT_AGE: Duration = Duration::from_secs(2);
const MAX_TCP_ATTEMPTS: usize = 3;

#[derive(Clone, Copy)]
pub(crate) enum TcpTarget<'a> {
    Host(&'a str, u16),
    #[cfg(feature = "tcp-client")]
    Socket(SocketAddr),
}

pub(crate) async fn connect_tcp(
    target: TcpTarget<'_>,
    deadline: Instant,
    #[cfg(feature = "quality-doctor")] quality: Option<&crate::module::quality::QualityProbe>,
) -> Result<TcpStream, NetError> {
    target
        .connect_with(
            |address| async move {
                #[cfg(feature = "quality-doctor")]
                let _phase =
                    quality.map(|probe| probe.phase(crate::api::quality::PhaseKind::TcpCandidate));
                TcpStream::connect(address).await
            },
            deadline,
            #[cfg(feature = "quality-doctor")]
            quality,
        )
        .await
}

impl TcpTarget<'_> {
    pub(crate) async fn connect_with<C, F, S>(
        self,
        connector: C,
        deadline: Instant,
        #[cfg(feature = "quality-doctor")] quality: Option<&crate::module::quality::QualityProbe>,
    ) -> Result<S, NetError>
    where
        C: FnMut(SocketAddr) -> F,
        F: Future<Output = std::io::Result<S>>,
    {
        match self {
            Self::Host(host, port) => {
                resolve_and_connect_observed(
                    async {
                        #[cfg(feature = "quality-doctor")]
                        let _phase =
                            quality.map(|probe| probe.phase(crate::api::quality::PhaseKind::Dns));
                        tokio::net::lookup_host((host, port)).await
                    },
                    connector,
                    deadline,
                    #[cfg(feature = "quality-doctor")]
                    quality,
                )
                .await
            }
            #[cfg(feature = "tcp-client")]
            Self::Socket(address) => {
                #[cfg(feature = "quality-doctor")]
                let _phase = quality.map(|p| p.phase(crate::api::quality::PhaseKind::TcpConnect));
                race_tcp_addresses([address].into(), connector, deadline).await
            }
        }
    }
}

pub(crate) async fn resolve_and_connect_observed<R, A, C, F, S>(
    resolver: R,
    connector: C,
    deadline: Instant,
    #[cfg(feature = "quality-doctor")] quality: Option<&crate::module::quality::QualityProbe>,
) -> Result<S, NetError>
where
    R: Future<Output = std::io::Result<A>>,
    A: IntoIterator<Item = SocketAddr>,
    C: FnMut(SocketAddr) -> F,
    F: Future<Output = std::io::Result<S>>,
{
    ensure_deadline(deadline, ErrorStage::Dns)?;
    let addresses = timeout_at(deadline, resolver)
        .await
        .map_err(|_| timeout(ErrorStage::Dns))?
        .map_err(|error| NetError::from(error).with_stage(ErrorStage::Dns))?;
    let addresses = interleave_addresses(addresses);
    if addresses.is_empty() {
        return Err(NetError::from(ErrorKind::Io).with_stage(ErrorStage::Dns));
    }
    #[cfg(feature = "quality-doctor")]
    let _phase = quality.map(|probe| probe.phase(crate::api::quality::PhaseKind::TcpConnect));
    race_tcp_addresses(addresses, connector, deadline).await
}

/// Retain resolver preference for the first family and ordering within each
/// family. Only the TCP endpoint is resolved: with CONNECT, that is the proxy.
fn interleave_addresses(addresses: impl IntoIterator<Item = SocketAddr>) -> VecDeque<SocketAddr> {
    let mut seen = HashSet::new();
    let mut first_family = VecDeque::new();
    let mut other_family = VecDeque::new();
    let mut first_is_ipv6 = None;
    for address in addresses {
        if !seen.insert(address) {
            continue;
        }
        if *first_is_ipv6.get_or_insert(address.is_ipv6()) == address.is_ipv6() {
            first_family.push_back(address);
        } else {
            other_family.push_back(address);
        }
    }
    let mut ordered = VecDeque::with_capacity(seen.len());
    while !first_family.is_empty() || !other_family.is_empty() {
        if let Some(address) = first_family.pop_front() {
            ordered.push_back(address);
        }
        if let Some(address) = other_family.pop_front() {
            ordered.push_back(address);
        }
    }
    ordered
}

struct TcpAttempt<F> {
    started: Instant,
    future: Pin<Box<F>>,
}

fn launch_tcp_attempt<F>(
    active: &mut VecDeque<TcpAttempt<F>>,
    future: F,
    deadline: Instant,
) -> Instant {
    let started = Instant::now();
    active.push_back(TcpAttempt {
        started,
        future: Box::pin(future),
    });
    started
        .checked_add(TCP_FALLBACK_DELAY)
        .map_or(deadline, |next| next.min(deadline))
}

/// Every future (and any socket it owns) stays in this call. Success, timeout,
/// session cancellation and network changes drop all losing work without a
/// detached task. Only the winning TCP socket proceeds to CONNECT/TLS/Upgrade.
pub(crate) async fn race_tcp_addresses<C, F, S>(
    mut addresses: VecDeque<SocketAddr>,
    mut connector: C,
    deadline: Instant,
) -> Result<S, NetError>
where
    C: FnMut(SocketAddr) -> F,
    F: Future<Output = std::io::Result<S>>,
{
    let mut active = VecDeque::new();
    let mut next_launch = Instant::now();
    let mut replaced_probe = false;
    let mut last_error = None;
    loop {
        ensure_deadline(deadline, ErrorStage::Tcp)?;
        if active.is_empty() {
            let Some(address) = addresses.pop_front() else {
                return Err(if replaced_probe {
                    timeout(ErrorStage::Tcp)
                } else {
                    last_error
                        .map_or_else(|| NetError::from(ErrorKind::Io), NetError::from)
                        .with_stage(ErrorStage::Tcp)
                });
            };
            // The first address, or the next address after all active attempts
            // fail, starts immediately rather than waiting for an empty race.
            next_launch = launch_tcp_attempt(&mut active, connector(address), deadline);
        }

        let wake_at = if addresses.is_empty() {
            deadline
        } else if active.len() < MAX_TCP_ATTEMPTS {
            next_launch
        } else {
            // Keep the earliest still-pending candidate as an anchor until the
            // original deadline. Rotate only the oldest of the other two probe
            // slots when untried addresses remain. If the anchor fails, the next
            // earliest candidate becomes the anchor automatically.
            //
            // Two seconds is a bounded exploration tradeoff, not proof that an
            // address is blackholed. It is NOT a per-address hard timeout: the
            // anchor, single-address dials and final candidates retain the full
            // remaining budget. A slow non-anchor probe can still be displaced.
            active
                .get(1)
                .and_then(|attempt| attempt.started.checked_add(TCP_PROBE_REPLACEMENT_AGE))
                .map_or(deadline, |replace_at| {
                    replace_at.max(next_launch).min(deadline)
                })
        };

        tokio::select! {
            biased;
            // No candidate may be launched after the shared attempt deadline.
            _ = sleep_until(deadline) => return Err(timeout(ErrorStage::Tcp)),
            outcome = poll_fn(|cx| {
                for (index, attempt) in active.iter_mut().enumerate() {
                    if let Poll::Ready(result) = attempt.future.as_mut().poll(cx) {
                        return Poll::Ready((index, result));
                    }
                }
                Poll::Pending
            }) => {
                let (index, result) = outcome;
                active.remove(index);
                match result {
                    Ok(socket) => return Ok(socket),
                    Err(error) => last_error = Some(error),
                }
            }
            // Poll completed connections first when success and a stagger or
            // replacement timer become ready together. Retain only one winner.
            _ = sleep_until(wake_at) => {
                ensure_deadline(deadline, ErrorStage::Tcp)?;
                if let Some(address) = addresses.pop_front() {
                    if active.len() == MAX_TCP_ATTEMPTS {
                        active.remove(1);
                        replaced_probe = true;
                    }
                    next_launch = launch_tcp_attempt(&mut active, connector(address), deadline);
                }
            }
        }
    }
}

fn timeout(stage: ErrorStage) -> NetError {
    NetError::from(ErrorKind::TimedOut).with_stage(stage)
}

fn ensure_deadline(deadline: Instant, stage: ErrorStage) -> crate::Result<()> {
    if Instant::now() >= deadline {
        Err(timeout(stage))
    } else {
        Ok(())
    }
}

#[cfg(any(feature = "ws-client", feature = "tcp-client-tls"))]
pub(crate) async fn connect_tls<S>(
    socket: S,
    config: std::sync::Arc<rustls::ClientConfig>,
    server: rustls::pki_types::ServerName<'static>,
    deadline: Instant,
) -> Result<std::io::Result<tokio_rustls::client::TlsStream<S>>, tokio::time::error::Elapsed>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    timeout_at(
        deadline,
        tokio_rustls::TlsConnector::from(config).connect(server, socket),
    )
    .await
}

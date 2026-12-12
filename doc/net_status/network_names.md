# Observing Windows network names

[Back to the NetStatusClient guide](README.md)

Use [`NetStatusClient::observe_network_names()`](README.md#netstatusclientobserve_network_names)
to read a Windows Wi-Fi SSID or a Network List Manager (NLM) name. Keep the
returned `NetworkNameObserver` while your application needs these names.
Name collection is independent of connectivity monitoring.

## Choosing an observation

| What you need | API | Result |
| --- | --- | --- |
| Cached connectivity | `snapshot()`, ordinary state or event subscriptions, or `NetworkStatusContext` | `NetworkSnapshot.network_name` is always `None` on every platform. |
| Fresh Windows reachability | `refresh_reachability(timeout)` or `refresh_reachability_blocking(timeout)` | Requires a `Running` view and a positive timeout. The result has `network_name_source = NotCollected` and empty `network_name_diagnostics`. |
| Windows network name | `observe_network_names(options)` | The observer provides a separate `NetworkNameSnapshot`, including query status, source and diagnostics. It works even when connectivity monitoring is stopped. |

Creating a client, starting the monitor, observing HTTP network status and
using WebSocket network gating never request names. Connectivity refreshes
do not return `NetworkNameSource::CachedObservation`. A source of
`NotCollected` means no name query was requested. It says nothing about
whether Wi-Fi is connected or a name query would succeed.

Match `NetworkNameSource` by variant and include a wildcard for this
non-exhaustive enum. Its numeric values are `CachedObservation = 0`,
`WifiSsid = 1`, `NetworkListManager = 2`, `None = 3` and `NotCollected = 4`.

## Explicit observer API

Enable `net-status`. You can import the observer types from
`open_net::net_status` or the crate root.

```text
NetStatusClient::observe_network_names(
    &self,
    options: NetworkNameOptions,
) -> Result<NetworkNameObserver>

NetworkNameObserver::snapshot(&self) -> Result<NetworkNameSnapshot>
NetworkNameObserver::recv(&mut self) -> impl Future<Output = Result<Option<NetworkNameSnapshot>>>
NetworkNameObserver::close(&mut self) -> impl Future<Output = Result<()>>
```

The constructor validates options and registers the observer synchronously.
It returns without waiting for the first native query. Invalid options produce
`InvalidInput` before lifecycle or platform checks. A closed client or engine
returns `Closed`. Other platforms return `Unsupported` for valid requests on
an open client. Each engine admits up to 32 active name observers. Further
requests return `SubscriptionLimitReached`. Registration leaves the ordinary
monitor state unchanged.

Creation racing with client or engine shutdown can fail with `Closed` or return an observer
that is already closed; it never restores revoked collection. A pending `recv()`
does not retain a private copy of the previously delivered name after cleanup.

Use the following consuming setters to configure `NetworkNameOptions`.

| Method | Default and accepted values |
| --- | --- |
| `NetworkNameOptions::default()` | Interval 30 seconds; query timeout 10 seconds. |
| `with_interval(Duration)` / `interval()` | From 1 second through 1 hour, inclusive. |
| `with_timeout(Duration)` / `timeout()` | From 100 milliseconds through 30 seconds, inclusive. |

The interval is the delay after a sample completes before the next sample becomes
due. The query timeout starts when the serial worker begins that observer's native
query; it does not include time waiting for another observer's query. There is no
hard upper bound on that queue wait.

Keep the observer while you need names. A single owner controls its lifetime,
so it does not implement `Clone`. Its feed reports the latest state and can
coalesce intermediate updates. `recv().await`
delivers an initial `Pending` state, subsequent current observations, and a cleared
`Closed` state once before returning `None`. If the observer closes before the
first receive, `recv()` skips `Pending` and delivers only `Closed`. A direct
`snapshot()` read returns the latest state and may already be `Ready` when
construction returns.

Read the following values through `NetworkNameSnapshot` accessors.

| Accessor | Meaning |
| --- | --- |
| `state()` | `Pending`, `Ready`, `Failed`, or `Closed`; the enum is non-exhaustive. |
| `name()` | Borrowed name, if the current successful query found one. |
| `source()` | Wi-Fi SSID, NLM network name, successful absence, or no collection. |
| `sampled_at()` | Query observation time when present; not a monotonic clock. |
| `error()` | Current sampling failure, if any. |
| `diagnostics()` | Faults bypassed by a successful name fallback, when present. |

`Ready` with `name() == None` means the query successfully found no name. `Pending`
means no current result; `Failed` means the query failed and clears the previously
retained name. Neither a failed name query nor an absent name indicates lost
connectivity. Inspect the separate reachability API for that purpose.

On Windows, name collection prefers an active Wi-Fi SSID, with a freshly queried
connected NLM name as fallback. These have different meanings and are not stable
network identifiers. Windows locates the system utility through
`GetSystemDirectoryW` without searching the application directory or `PATH`.

## Ownership, closing and retention

| Operation | Connectivity monitor | Name observer |
| --- | --- | --- |
| Create ordinary client / read snapshot | Does not start monitoring. | Does not collect names. |
| `start()` / ordinary subscriptions | `start()` activates the view. Subscriptions observe it. | Does not collect names. |
| `observe_network_names(options)` | No start or state change. | Explicitly starts its independent observation lifetime. |
| `client.stop()` | Stops that connectivity view. | Continues until its owner is closed or dropped. |
| `observer.close().await` | No effect. | Revokes collection, clears SDK-held current/pending name data, rejects late results, and waits for retirement. |
| Drop observer | No effect. | Starts cancellation and clearing without blocking the dropping thread. |
| Client `shutdown()` / destroy | Permanently closes the view. | Closes that client's observers and waits for cleanup. |
| Engine shutdown | Closes the engine's monitoring. | Closes its observers and waits for registered work to retire. |

Each explicit observer has an independent boundary. A name acquired by one
observer is never inserted into an ordinary snapshot or delivered to another
client's connectivity observers. Name updates do not advance connectivity
revisions, loss epochs or event sequences.

Cancellation invalidates results but cannot forcibly interrupt a synchronous COM
call that is already running. `close().await` may therefore wait for native work
to return; a query timeout is not a hard upper bound on cleanup duration.
Subprocess work is terminated and reaped when cancelled or expired. Retain and
await explicit cleanup when resource retirement matters.

Clearing SDK caches cannot erase snapshots or strings already returned to the
application. The caller owns those copies and controls their retention, display
and storage. The SDK does not promise secure erasure of heap memory. `Debug`
output for name snapshots/observers omits the name and raw error contents; code
that explicitly reads `name()` can still display or persist it.

## Example

This example opts into name observation without starting connectivity monitoring.
It reports state and whether a name exists, and does not print the name itself.
Applications should use `name()` only for their explicitly requested feature.

Run these commands in your application directory.

```sh
cargo add open-net --no-default-features --features net-status
cargo add tokio --features macros,rt-multi-thread,sync,time
```

```rust
use open_net::error::ErrorKind;
use open_net::{NetworkNameOptions, NetworkNameState, OpenNet, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let net = OpenNet::new()?;
    let client = net.create_net_status_client("explicit-names").await?;
    let result = async {
        let mut observer = match client.observe_network_names(NetworkNameOptions::default()) {
            Ok(observer) => observer,
            Err(error) if error.kind() == ErrorKind::Unsupported => return Ok(()),
            Err(error) => return Err(error),
        };
        let observed: Result<()> = async {
            while let Some(snapshot) = observer.recv().await? {
                if snapshot.state() == NetworkNameState::Pending {
                    continue;
                }
                println!(
                    "State: {:?}; name present: {}",
                    snapshot.state(),
                    snapshot.name().is_some()
                );
                break;
            }
            Ok(())
        }.await;
        let closed = observer.close().await;
        observed.and(closed)
    }.await;
    let destroyed = net.destroy_net_status_client("explicit-names").await;
    result.and(destroyed)
}
```

The [network-name example](../../examples/network_names.rs) requires an
explicit command-line switch to collect names. From the open-net crate
directory, run the following command.

```bash
cargo run --manifest-path Cargo.toml --no-default-features --features net-status --example network_names -- --observe-network-names
```

The [reachability example](../../examples/network_refresh.rs) queries only
connectivity and never includes network names in its output.

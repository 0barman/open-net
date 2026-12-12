//! Stagger TCP dials and select a candidate only after application login succeeds.
//! Run with `cargo run --no-default-features --features tcp-client --example tcp_candidates -- HOST:PORT [HOST:PORT ...]`.
//! Each peer reads exactly `HELLO` then replies with the five bytes `READY`.
//! A timeout or an interrupted login releases that connection and tries the
//! other candidates. This example treats a complete negative login response
//! and a refused TCP dial as terminal application decisions.
use open_net::{
    error::ErrorKind,
    tcp::{TcpClient, TcpConnection, TcpEndpoint},
    BoxError, NetError, OpenNet,
};
use std::{
    io::{self, Write},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;

async fn login(conn: &mut TcpConnection) -> open_net::Result<()> {
    conn.write_all(b"HELLO").await?;
    conn.flush().await?;
    let mut reply = [0; 5];
    conn.read_exact(&mut reply).await?;
    if &reply != b"READY" {
        return Err(NetError::protocol(io::Error::new(
            io::ErrorKind::InvalidData,
            "candidate rejected login",
        )));
    }
    Ok(())
}

async fn choose(
    client: &TcpClient,
    addresses: Vec<String>,
) -> Result<(usize, TcpConnection), BoxError> {
    let mut pending = JoinSet::new();
    let mut delay = Duration::ZERO;
    for (id, address) in addresses.into_iter().enumerate() {
        let client = client.clone();
        let start_after = delay;
        delay = delay.saturating_add(Duration::from_millis(500));
        pending.spawn(async move {
            tokio::time::sleep(start_after).await;
            let dial = client
                .connect_with(TcpEndpoint::plain(address), Default::default())
                .await;
            (id, dial)
        });
    }

    let mut last = NetError::from(ErrorKind::InvalidInput);
    while let Some(task) = pending.join_next().await {
        let (id, dial) = task?;
        let mut conn = match dial {
            Ok(conn) => conn,
            Err(err) if err.io_kind() == Some(io::ErrorKind::ConnectionRefused) => {
                return Err(err.into());
            }
            Err(err) => {
                last = err;
                continue;
            }
        };
        match tokio::time::timeout(Duration::from_secs(5), login(&mut conn)).await {
            Ok(Ok(())) => {
                pending.shutdown().await;
                return Ok((id, conn));
            }
            Ok(Err(err)) if err.kind() == ErrorKind::Protocol => return Err(err.into()),
            Ok(Err(err)) => last = err,
            Err(_) => last = NetError::from(ErrorKind::TimedOut),
        }
        conn.abort_handle().abort();
    }
    Err(last.into())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let addresses = std::env::args_os()
        .skip(1)
        .map(|address| {
            address
                .into_string()
                .map_err(|_| "expected a UTF-8 address")
        })
        .collect::<Result<Vec<_>, _>>()?;
    if addresses.is_empty() {
        return Err("provide at least one candidate host:port".into());
    }
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("candidates").await?;
    let selected = choose(&client, addresses).await;
    net.shutdown().await?;
    let (id, conn) = selected?;
    writeln!(
        io::stdout(),
        "logged in to {} (candidate {id})",
        conn.peer_addr()
    )?;
    Ok(())
}

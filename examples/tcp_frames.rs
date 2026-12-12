//! Echo protocol: one type byte, one body-length byte, then that many bytes.
use open_net::tcp::{Priority, TcpEndpoint, TcpSessionOptions};
use open_net::{BoxError, OpenNet};
use std::io;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let address = std::env::args()
        .nth(1)
        .ok_or("provide host:port of an echo peer")?;
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("device").await?;
    let mut session = client
        .start_session_with_framing(
            TcpEndpoint::plain(address),
            TcpSessionOptions::default().with_max_frame_len(257),
            |buf| Ok(buf.get(1).map(|&length| 2 + usize::from(length))),
        )
        .await?;
    session.wait_ready().await?;
    let request = [1, 3, 0, 128, 255];
    session
        .send_frame(request.to_vec(), Priority::Normal)
        .await?;
    if session.recv_frame().await?.as_deref() != Some(request.as_slice()) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected echo response").into());
    }
    session.close().await?;
    net.destroy_tcp_client("device").await?;
    net.shutdown().await?;
    Ok(())
}

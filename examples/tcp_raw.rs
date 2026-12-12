//! A direct byte-stream exchange; the peer echoes bytes until the client sends EOF.
use open_net::{BoxError, OpenNet};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let address = std::env::args()
        .nth(1)
        .ok_or("provide host:port of an echo peer")?;
    let net = OpenNet::new()?;
    let client = net.create_tcp_client("direct").await?;
    let connection = client.connect(&address).await?;
    let (mut reader, mut writer) = tokio::io::split(connection);
    let request = [0, 127, 128, 255];
    writer.write_all(&request).await?;
    writer.shutdown().await?;
    let mut echo = [0; 4];
    reader.read_exact(&mut echo).await?;
    assert_eq!(echo, request);
    net.shutdown().await?;
    Ok(())
}

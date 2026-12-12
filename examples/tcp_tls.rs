//! Supply the dial address and the server identity separately. For private
//! deployments, use TlsConfig::with_root_certificates to specify the trust roots.
use open_net::{network::TlsConfig, tcp::TcpClientConfig, BoxError, OpenNet};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let mut args = std::env::args().skip(1);
    let address = args
        .next()
        .ok_or("provide host:port and certificate name")?;
    let server_name = args.next().ok_or("supply the expected certificate name")?;
    let tls =
        TlsConfig::default().with_crypto_provider(Arc::new(rustls_openssl::default_provider()));
    let net = OpenNet::new()?;
    let client = net
        .create_tcp_client_with_config("secure", TcpClientConfig::default().with_tls_config(tls))
        .await?;
    let mut connection = client.connect_tls(&address, &server_name).await?;
    connection.write_all(b"hello").await?;
    connection.shutdown().await?;
    net.shutdown().await?;
    Ok(())
}

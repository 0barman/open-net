#![cfg(feature = "tcp-client")]

#[cfg(feature = "ws-client")]
#[path = "support/crypto_provider.rs"]
mod crypto_provider;

use open_net::{
    tcp::{TcpEndpoint, TcpHeartbeatConfig, TcpSessionOptions},
    BoxError, OpenNet, OpenNetConfig,
};
use std::{
    io,
    sync::{mpsc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

#[tokio::test]
async fn heartbeat_ack_and_peer_fin_deliver_the_confirmed_receipt() -> Result<(), BoxError> {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let (fin, closed) = mpsc::channel();
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let id = socket.read_u64().await?;
            socket.write_u64(id).await?;
            socket.shutdown().await?;
            fin.send(()).unwrap();
            Ok::<_, io::Error>(())
        });

        let net =
            OpenNet::new_with_config(OpenNetConfig::default().with_runtime_worker_threads(1))?;
        let client = net.create_tcp_client("heartbeat-eof").await?;
        let mut session = client
            .start_session_with_framing(
                TcpEndpoint::plain(address.to_string()),
                // A matched ACK still completes when the business inbox has zero bytes.
                TcpSessionOptions::default().with_receive_queue_limits(1, 0),
                |_| Ok(Some(8)),
            )
            .await?;
        session.wait_ready().await?;
        let closed = Mutex::new(closed);
        let probe = session.start_heartbeat(
            TcpHeartbeatConfig::new(Duration::from_secs(60), |id| Ok(id.to_be_bytes().to_vec()))
                .with_response(Duration::from_secs(3), move |id, wire| {
                    // Keep both ACK and EOF available to the same reader task
                    // before it yields to the heartbeat supervisor.
                    closed
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(2))
                        .unwrap();
                    wire == id.to_be_bytes()
                }),
        )?;
        probe.send_now().await?;
        assert_eq!(session.recv_frame().await?, None);
        peer.await??;
        net.shutdown().await?;
        Ok::<_, BoxError>(())
    })
    .await?
}

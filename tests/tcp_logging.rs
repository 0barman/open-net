#![cfg(feature = "tcp-client")]

#[cfg(feature = "ws-client")]
#[path = "support/crypto_provider.rs"]
mod crypto_provider;

use open_net::{
    error::ErrorKind,
    tcp::{Priority, TcpEndpoint, TcpSessionOptions},
    BoxError, LogInfo, LogLevel, LogSubscription, LogSubscriptionOptions, LogType, OpenNet,
    OpenNetLogger,
};
use serde_json::Value;
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};

fn subscribe(
    level: LogLevel,
) -> io::Result<(LogSubscription, mpsc::UnboundedReceiver<Arc<LogInfo>>)> {
    let (tx, rx) = mpsc::unbounded_channel();
    let subscription = OpenNetLogger::register_shared_log_listener(
        Box::new(move |record| {
            let _ = tx.send(record);
        }),
        LogSubscriptionOptions::new(&[LogType::TCP]).with_max_level(level),
    )?;
    Ok((subscription, rx))
}

// A lookup after shutdown produces the last real error in this test. Waiting for
// it lets each subscription's callback thread catch up without a timing delay.
async fn through_final_lookup(rx: &mut mpsc::UnboundedReceiver<Arc<LogInfo>>) -> Vec<Arc<LogInfo>> {
    let mut records = Vec::new();
    loop {
        let record = rx.recv().await.expect("subscription still alive");
        let last = record.tag == "tcp.client.get" && record.level == LogLevel::Error;
        records.push(record);
        if last {
            return records;
        }
    }
}

#[tokio::test]
async fn tcp_subscriptions_report_lifecycle_and_redact_application_data() -> Result<(), BoxError> {
    const NAME: &str = "private-client-name";
    const BODY: &str = "secret-frame-contents";
    const PARSE_ERROR: &str = "private parser error detail";
    tokio::time::timeout(Duration::from_secs(10), async {
        let (_all, mut all) = subscribe(LogLevel::Debug)?;
        let (_errors, mut errors) = subscribe(LogLevel::Error)?;
        let net = OpenNet::new()?;
        let peer = TcpListener::bind("127.0.0.1:0").await?;
        let address = peer.local_addr()?;
        let client = net.create_tcp_client(NAME).await?;
        let mut session = client
            .start_session_with_framing(
                TcpEndpoint::plain(address.to_string()),
                TcpSessionOptions::default(),
                |_| Err(io::Error::new(io::ErrorKind::InvalidData, PARSE_ERROR)),
            )
            .await?;
        session.wait_ready().await?;
        let (mut stream, _) = peer.accept().await?;
        session
            .send_frame(BODY.as_bytes().to_vec(), Priority::Normal)
            .await?;
        let mut wire = vec![0; BODY.len()];
        stream.read_exact(&mut wire).await?;
        assert_eq!(wire, BODY.as_bytes());
        stream.write_all(&wire).await?;
        assert_eq!(
            session.recv_frame().await.unwrap_err().kind(),
            ErrorKind::Protocol
        );
        net.destroy_tcp_client(NAME).await?;
        net.shutdown().await?;
        assert!(matches!(net.get_tcp_client(NAME), Err(e) if e.kind() == ErrorKind::Closed));

        let records = through_final_lookup(&mut all).await;
        let errors = through_final_lookup(&mut errors).await;
        assert!(errors
            .iter()
            .all(|record| record.level == LogLevel::Error && record.log_type == LogType::TCP));
        assert!(errors.iter().any(|record| {
            let fields: Value = serde_json::from_str(&record.content).unwrap();
            record.tag == "tcp.session.state"
                && fields["state"] == "failed"
                && fields["error_kind"] == "Protocol"
                && fields["error_stage"] == "Receive"
        }));
        assert!(records
            .iter()
            .any(|record| record.tag == "tcp.client.create" && record.level == LogLevel::Info));
        assert!(records.iter().any(|record| {
            record.tag == "tcp.connect"
                && record.level == LogLevel::Debug
                && serde_json::from_str::<Value>(&record.content).unwrap()["state"] == "connected"
        }));

        let encoded_body = serde_json::to_string(BODY.as_bytes())?;
        let debug_body = format!("{:?}", BODY.as_bytes());
        for record in records {
            assert_eq!(record.log_type, LogType::TCP);
            for private in [
                NAME,
                PARSE_ERROR,
                "127.0.0.1",
                BODY,
                &encoded_body,
                &debug_body,
            ] {
                assert!(
                    !record.content.contains(private) && !record.tag.contains(private),
                    "sensitive data in {}",
                    record.tag
                );
            }
        }
        Ok(())
    })
    .await?
}

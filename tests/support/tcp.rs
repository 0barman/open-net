use open_net::{OpenNet, OpenNetConfig};

pub fn engine() -> open_net::Result<OpenNet> {
    let config = OpenNetConfig::default().with_runtime_worker_threads(1);
    #[cfg(feature = "ws-client")]
    let config = config.with_network_config(
        open_net::network::NetworkConfig::default().with_tls(
            open_net::network::TlsConfig::default()
                .with_crypto_provider(std::sync::Arc::new(rustls_openssl::default_provider())),
        ),
    );
    OpenNet::new_with_config(config)
}

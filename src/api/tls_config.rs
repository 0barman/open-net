//! Certificate material and trust configuration for native TLS connections.

use crate::api::tls::CryptoProvider;
use crate::error::NetError;
use rustls::client::Resumption;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use std::{fmt, sync::Arc};

const MAX_PEM_BYTES: usize = 1024 * 1024;
const MAX_CERTIFICATES: usize = 128;

/// Defines how supplied CA certificates combine with built-in WebPKI roots.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum RootCertificateMode {
    #[default]
    /// Append custom roots to the built-in WebPKI roots.
    Append,
    /// Replace built-in roots with the custom set.
    Replace,
}

/// Strict server-certificate validation with optional client authentication.
#[derive(Clone, Default)]
pub struct TlsConfig {
    pub(crate) provider: Option<Arc<CryptoProvider>>,
    pub(crate) roots: Vec<CertificateDer<'static>>,
    pub(crate) root_mode: RootCertificateMode,
    pub(crate) identity: Option<ClientIdentity>,
}

#[derive(Clone, Copy)]
pub(crate) enum TlsRole {
    Target,
    #[cfg(feature = "ws-client")]
    Proxy,
}

impl TlsRole {
    fn field(self, name: &str) -> String {
        match self {
            Self::Target => format!("tls.{name}"),
            #[cfg(feature = "ws-client")]
            Self::Proxy => format!("proxy.tls.{name}"),
        }
    }
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TlsConfig")
            .field("crypto_provider_configured", &self.provider.is_some())
            .field("custom_certificate_count", &self.roots.len())
            .field("root_mode", &self.root_mode)
            .field("client_identity_configured", &self.identity.is_some())
            .finish()
    }
}

impl TlsConfig {
    /// Selects this TLS layer's rustls cryptography without changing global state.
    ///
    /// Takes precedence over the application's process default.
    /// The provider also loads and validates this layer's private key when the
    /// network configuration is validated or compiled. Proxy and target TLS do
    /// not inherit each other's explicit provider or client identity.
    pub fn with_crypto_provider(mut self, provider: Arc<CryptoProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    /// Returns the explicitly selected provider, if any, without resolving defaults.
    pub fn crypto_provider(&self) -> Option<&Arc<CryptoProvider>> {
        self.provider.as_ref()
    }

    /// Replaces the custom CA bundle and selects its trust mode. Accepts one to
    /// 128 PEM certificates with a total size of at most 1 MiB; malformed,
    /// mismatched, or trailing non-whitespace blocks are rejected.
    pub fn with_root_certificates(
        mut self,
        pem: impl AsRef<[u8]>,
        mode: RootCertificateMode,
    ) -> Result<Self, NetError> {
        self.roots = parse_certificates(pem.as_ref(), "tls.root_certificates")?;
        self.root_mode = mode;
        Ok(self)
    }

    /// Configures a client certificate identity.
    pub fn with_client_identity(mut self, identity: ClientIdentity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Returns how custom roots are combined with built-in roots.
    pub fn root_mode(&self) -> RootCertificateMode {
        self.root_mode
    }

    /// Returns the number of custom roots, excluding built-in WebPKI roots.
    pub fn custom_root_count(&self) -> usize {
        self.roots.len()
    }

    /// Returns the configured client identity, if any.
    pub fn client_identity(&self) -> Option<&ClientIdentity> {
        self.identity.as_ref()
    }

    #[cfg(feature = "ws-client")]
    pub(crate) fn validate_for(&self, role: TlsRole) -> Result<(), NetError> {
        self.validate_material_for(role)?;
        if let Some(identity) = &self.identity {
            let provider = self.provider_for(role)?;
            identity.compile_for(&provider, role)?;
        }
        Ok(())
    }

    pub(crate) fn validate_material_for(&self, role: TlsRole) -> Result<(), NetError> {
        if self.roots.len() > MAX_CERTIFICATES
            || (self.root_mode == RootCertificateMode::Replace && self.roots.is_empty())
        {
            return Err(NetError::config(
                role.field("root_certificates"),
                "replacement roots must be nonempty and bounded",
            ));
        }
        let mut roots = rustls::RootCertStore::empty();
        for certificate in &self.roots {
            roots.add(certificate.clone()).map_err(|_| {
                NetError::config(role.field("root_certificates"), "invalid root certificate")
            })?;
        }
        Ok(())
    }

    fn provider_for(&self, role: TlsRole) -> Result<Arc<CryptoProvider>, NetError> {
        crate::module::tls::select_provider(self.provider.as_ref()).map_err(|_| {
            NetError::config(
                role.field("provider"),
                "configure a rustls CryptoProvider or install an application process default",
            )
        })
    }

    pub(crate) fn compile_for(&self, role: TlsRole) -> Result<Arc<rustls::ClientConfig>, NetError> {
        self.validate_material_for(role)?;
        let provider = self.provider_for(role)?;
        let identity = self
            .identity
            .as_ref()
            .map(|identity| identity.compile_for(&provider, role))
            .transpose()?;
        let mut roots =
            crate::module::tls::root_store(self.root_mode == RootCertificateMode::Append);
        for root in &self.roots {
            roots.add(root.clone()).map_err(|_| {
                NetError::config(role.field("root_certificates"), "invalid root certificate")
            })?;
        }
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| {
                NetError::config(
                    role.field("provider"),
                    "provider does not support the required TLS protocol versions",
                )
            })?
            .with_root_certificates(roots);
        let mut tls = match identity {
            Some(identity) => {
                builder.with_client_cert_resolver(Arc::new(SingleCertAndKey::from(identity)))
            }
            None => builder.with_no_client_auth(),
        };
        // CONNECT and WebSocket Upgrade use HTTP/1.1. Keep target ALPN behavior
        // unchanged and prevent the proxy from selecting unsupported HTTP/2.
        tls.alpn_protocols = match role {
            TlsRole::Target => Vec::new(),
            #[cfg(feature = "ws-client")]
            TlsRole::Proxy => vec![b"http/1.1".to_vec()],
        };
        tls.resumption = Resumption::disabled();
        tls.enable_early_data = false;
        Ok(Arc::new(tls))
    }
}

/// Parsed certificate material, validated cryptographically by the selected provider.
pub struct ClientIdentity {
    certificates: Vec<CertificateDer<'static>>,
    private_key: PrivatePkcs8KeyDer<'static>,
}

impl Clone for ClientIdentity {
    fn clone(&self) -> Self {
        Self {
            certificates: self.certificates.clone(),
            private_key: self.private_key.clone_key(),
        }
    }
}

impl ClientIdentity {
    /// Loads a PEM certificate chain and exactly one unencrypted PKCS#8 key.
    /// Each input is limited to 1 MiB and the chain to 128 certificates.
    /// This parses the PEM material without selecting cryptography. Key loading
    /// and certificate/key matching happen when validating the network policy
    /// and client construction, using the client's final provider.
    pub fn from_pem(
        certificates: impl AsRef<[u8]>,
        private_key: impl AsRef<[u8]>,
    ) -> Result<Self, NetError> {
        let certificates =
            parse_certificates(certificates.as_ref(), "tls.client_identity.certificates")?;
        let blocks = strict_pem_blocks(
            private_key.as_ref(),
            "PRIVATE KEY",
            "tls.client_identity.private_key",
        )?;
        if blocks.len() != 1 {
            return Err(NetError::config(
                "tls.client_identity.private_key",
                "requires one valid PKCS#8 private key matching the certificate",
            ));
        }
        let block = blocks.first().ok_or(NetError::config(
            "tls.client_identity.private_key",
            "requires one valid PKCS#8 private key matching the certificate",
        ))?;
        let key = PrivatePkcs8KeyDer::from_pem_slice(block).map_err(|_| {
            NetError::config(
                "tls.client_identity.private_key",
                "requires one valid PKCS#8 private key matching the certificate",
            )
        })?;
        Ok(Self {
            certificates,
            private_key: key,
        })
    }

    fn compile_for(
        &self,
        provider: &CryptoProvider,
        role: TlsRole,
    ) -> Result<Arc<CertifiedKey>, NetError> {
        let certified_key = CertifiedKey::from_der(
            self.certificates.clone(),
            PrivateKeyDer::Pkcs8(self.private_key.clone_key()),
            provider,
        )
        .map_err(|_| {
            NetError::config(
                role.field("client_identity.private_key"),
                "requires one valid PKCS#8 private key matching the certificate",
            )
        })?;
        certified_key.keys_match().map_err(|_| {
            NetError::config(
                role.field("client_identity.private_key"),
                "requires one valid PKCS#8 private key matching the certificate",
            )
        })?;
        Ok(Arc::new(certified_key))
    }

    /// Returns the number of certificates in the parsed client chain.
    pub fn certificate_count(&self) -> usize {
        self.certificates.len()
    }
}

impl fmt::Debug for ClientIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientIdentity")
            .field("certificate_count", &self.certificates.len())
            .field("private_key", &"[redacted]")
            .finish()
    }
}

fn parse_certificates(pem: &[u8], field: &str) -> Result<Vec<CertificateDer<'static>>, NetError> {
    let blocks = strict_pem_blocks(pem, "CERTIFICATE", field)?;
    let mut certificates = Vec::new();
    certificates
        .try_reserve(blocks.len())
        .map_err(|_| NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
    let mut validation = rustls::RootCertStore::empty();
    for block in blocks {
        let cert = CertificateDer::from_pem_slice(block).map_err(|_| NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
        validation
            .add(cert.clone())
            .map_err(|_| NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
        certificates.push(cert);
    }
    Ok(certificates)
}

fn strict_pem_blocks<'a>(
    pem: &'a [u8],
    label: &str,
    field: &str,
) -> Result<Vec<&'a [u8]>, NetError> {
    if pem.is_empty() || pem.len() > MAX_PEM_BYTES {
        return Err(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"));
    }
    let mut remaining = std::str::from_utf8(pem)
        .map_err(|_| NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?
        .trim();
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let mut blocks = Vec::new();
    while !remaining.is_empty() {
        if blocks.len() == MAX_CERTIFICATES || !remaining.starts_with(&begin) {
            return Err(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"));
        }
        let boundary = remaining
            .find(&end)
            .and_then(|index| index.checked_add(end.len()))
            .ok_or(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
        let block = remaining.get(..boundary).ok_or(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
        if block
            .get(begin.len()..)
            .ok_or(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?
            .contains("-----BEGIN ")
        {
            return Err(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"));
        }
        blocks.try_reserve(1).map_err(|_| NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?;
        blocks.push(block.as_bytes());
        remaining = remaining
            .get(boundary..)
            .ok_or(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"))?
            .trim();
    }
    if blocks.is_empty() {
        return Err(NetError::config(field, "requires a nonempty bounded PEM bundle containing only valid blocks of the requested type"));
    }
    Ok(blocks)
}

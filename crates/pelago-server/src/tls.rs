//! Optional TLS / mTLS configuration for [`crate::PelagoServer`].

use std::fmt;
use std::io;
use std::path::Path;

use tonic::transport::{Certificate, Identity, ServerTlsConfig};

/// Server TLS / mTLS configuration for client gRPC connections.
#[derive(Clone)]
pub struct ServerTlsOptions {
    /// PEM-encoded server certificate chain.
    pub cert_pem: Vec<u8>,
    /// PEM-encoded server private key.
    pub key_pem: Vec<u8>,
    /// Optional PEM-encoded CA certificate(s) for verifying client certificates (mTLS).
    pub client_ca_pem: Option<Vec<u8>>,
}

impl fmt::Debug for ServerTlsOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTlsOptions")
            .field("cert_pem_len", &self.cert_pem.len())
            .field("key_pem_len", &self.key_pem.len())
            .field("mtls", &self.client_ca_pem.is_some())
            .finish()
    }
}

impl ServerTlsOptions {
    /// Loads server TLS / mTLS PEM materials from disk.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if any file cannot be read.
    pub fn from_files(
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
        client_ca_path: Option<&Path>,
    ) -> io::Result<Self> {
        let cert_pem = std::fs::read(cert_path.as_ref())?;
        let key_pem = std::fs::read(key_path.as_ref())?;
        let client_ca_pem = client_ca_path.map(std::fs::read).transpose()?;
        Ok(Self { cert_pem, key_pem, client_ca_pem })
    }

    pub(crate) fn to_tonic_config(&self) -> ServerTlsConfig {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut cfg =
            ServerTlsConfig::new().identity(Identity::from_pem(&self.cert_pem, &self.key_pem));
        if let Some(ca) = &self.client_ca_pem {
            cfg = cfg.client_ca_root(Certificate::from_pem(ca));
        }
        cfg
    }
}

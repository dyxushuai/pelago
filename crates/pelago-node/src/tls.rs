//! Optional TLS / mTLS configuration and rustls state for peer TCP consensus links.

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::NodeError;

/// Optional TLS / mTLS configuration for the peer consensus TCP mesh.
#[derive(Clone)]
pub struct PeerTlsConfig {
    /// PEM-encoded certificate chain presented by this peer.
    pub cert_pem: Vec<u8>,
    /// PEM-encoded private key matching `cert_pem`.
    pub key_pem: Vec<u8>,
    /// PEM-encoded CA certificate(s) trusted for verifying peer certificates.
    pub ca_pem: Vec<u8>,
    /// When `true`, inbound peer connections must present a client cert signed by `ca_pem`.
    pub client_cert_auth: bool,
    /// Optional server name override for outbound peer certificate verification.
    /// When `None`, verifies against the peer socket's IP address SAN.
    pub server_name: Option<String>,
}

impl fmt::Debug for PeerTlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerTlsConfig")
            .field("cert_pem_len", &self.cert_pem.len())
            .field("key_pem_len", &self.key_pem.len())
            .field("ca_pem_len", &self.ca_pem.len())
            .field("client_cert_auth", &self.client_cert_auth)
            .field("server_name", &self.server_name)
            .finish()
    }
}

impl PeerTlsConfig {
    /// Loads peer TLS / mTLS PEM materials from disk.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Storage`] if any PEM file cannot be read.
    pub fn from_files(
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
        ca_path: impl AsRef<Path>,
        client_cert_auth: bool,
        server_name: Option<String>,
    ) -> Result<Self, NodeError> {
        let cert_pem = std::fs::read(cert_path.as_ref())
            .map_err(|e| NodeError::Storage(format!("read peer cert: {e}")))?;
        let key_pem = std::fs::read(key_path.as_ref())
            .map_err(|e| NodeError::Storage(format!("read peer key: {e}")))?;
        let ca_pem = std::fs::read(ca_path.as_ref())
            .map_err(|e| NodeError::Storage(format!("read peer CA: {e}")))?;
        Ok(Self { cert_pem, key_pem, ca_pem, client_cert_auth, server_name })
    }
}

#[derive(Clone)]
pub(crate) struct PeerTlsState {
    pub(crate) acceptor: TlsAcceptor,
    pub(crate) connector: TlsConnector,
    pub(crate) server_config: Arc<ServerConfig>,
    pub(crate) client_config: Arc<ClientConfig>,
    server_name: Option<ServerName<'static>>,
}

impl PeerTlsState {
    pub(crate) fn build(cfg: &PeerTlsConfig) -> Result<Self, NodeError> {
        let _ = rustls::crypto::ring::default_provider().install_default();

        let certs = parse_certs(&cfg.cert_pem, "peer cert")?;
        let server_key = parse_key(&cfg.key_pem, "peer key")?;
        let client_key = parse_key(&cfg.key_pem, "peer key")?;
        let roots = parse_root_store(&cfg.ca_pem)?;

        let server_cfg = if cfg.client_cert_auth {
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots.clone()))
                .build()
                .map_err(|e| NodeError::Storage(format!("peer mTLS verifier: {e}")))?;
            ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs.clone(), server_key)
                .map_err(|e| NodeError::Storage(format!("peer TLS server config: {e}")))?
        } else {
            ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs.clone(), server_key)
                .map_err(|e| NodeError::Storage(format!("peer TLS server config: {e}")))?
        };

        let client_cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, client_key)
            .map_err(|e| NodeError::Storage(format!("peer TLS client config: {e}")))?;

        let server_name = match &cfg.server_name {
            Some(name) => Some(
                ServerName::try_from(name.clone())
                    .map_err(|e| NodeError::Storage(format!("invalid peer server name: {e}")))?,
            ),
            None => None,
        };

        let server_config = Arc::new(server_cfg);
        let client_config = Arc::new(client_cfg);
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::clone(&server_config)),
            connector: TlsConnector::from(Arc::clone(&client_config)),
            server_config,
            client_config,
            server_name,
        })
    }

    pub(crate) fn server_name_for(&self, addr: SocketAddr) -> ServerName<'static> {
        self.server_name.clone().unwrap_or_else(|| ServerName::IpAddress(addr.ip().into()))
    }
}

fn parse_certs(pem: &[u8], label: &str) -> Result<Vec<CertificateDer<'static>>, NodeError> {
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        let cert = item.map_err(|e| NodeError::Storage(format!("parse {label}: {e}")))?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(NodeError::Storage(format!("{label} contains no certificates")));
    }
    Ok(certs)
}

fn parse_key(pem: &[u8], label: &str) -> Result<PrivateKeyDer<'static>, NodeError> {
    PrivateKeyDer::from_pem_slice(pem)
        .map_err(|e| NodeError::Storage(format!("parse {label}: {e}")))
}

fn parse_root_store(ca_pem: &[u8]) -> Result<RootCertStore, NodeError> {
    let mut roots = RootCertStore::empty();
    let ca_certs = parse_certs(ca_pem, "peer CA")?;
    let (added, _) = roots.add_parsable_certificates(ca_certs);
    if added == 0 {
        return Err(NodeError::Storage("peer CA contains no valid certificates".to_owned()));
    }
    Ok(roots)
}

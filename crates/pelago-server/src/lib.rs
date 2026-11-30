//! Wire-compatible etcd v3 gRPC server exposing `KV`, `Watch`, `Lease`, `Cluster`,
//! and `Maintenance` over a [`pelago_node::NodeHandle`], plus optional TLS/mTLS, HTTP health,
//! and Prometheus `/metrics`.

mod cluster;
mod convert;
mod health;
mod kv;
mod lease;
mod metrics;
mod tls;
mod watch;

use std::future::Future;
use std::net::SocketAddr;

use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::cluster_server::ClusterServer;
use pelago_proto::etcdserverpb::kv_server::KvServer;
use pelago_proto::etcdserverpb::lease_server::LeaseServer;
use pelago_proto::etcdserverpb::maintenance_server::MaintenanceServer;
use pelago_proto::etcdserverpb::watch_server::WatchServer;
use tokio::net::TcpListener;
use tokio::sync::watch as tokio_watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use crate::cluster::{ClusterService, MaintenanceService};
pub use crate::health::{serve_health, serve_health_incoming};
use crate::kv::KvService;
use crate::lease::LeaseService;
pub use crate::tls::ServerTlsOptions;
use crate::watch::{DEFAULT_MAX_LIVE_WATCH_QUEUE, WatchService};

const MAX_DECODING_MSG_BYTES: usize = 16 * 1024 * 1024;
const MAX_ENCODING_MSG_BYTES: usize = 64 * 1024 * 1024;

/// etcd v3 gRPC server wrapping a [`NodeHandle`].
#[derive(Clone, Debug)]
pub struct PelagoServer {
    node: NodeHandle,
    tls: Option<ServerTlsOptions>,
    max_live_watch_queue: usize,
}

impl PelagoServer {
    /// Creates a new plaintext gRPC server backed by `node`.
    #[must_use]
    pub fn new(node: NodeHandle) -> Self {
        Self { node, tls: None, max_live_watch_queue: DEFAULT_MAX_LIVE_WATCH_QUEUE }
    }

    /// Enables TLS (or mTLS when `client_ca_pem` is configured) for client gRPC connections.
    #[must_use]
    pub fn with_tls(mut self, tls: ServerTlsOptions) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Overrides the per-stream live watch queue cap before slow-consumer eviction.
    #[must_use]
    pub fn with_max_live_watch_queue(mut self, max: usize) -> Self {
        self.max_live_watch_queue = max.max(1);
        self
    }

    /// Serves all etcd v3 gRPC services on `addr` until `shutdown` resolves.
    ///
    /// # Errors
    ///
    /// Returns a `tonic::transport::Error` if TLS setup, binding, or serving fails.
    pub async fn serve<F>(
        self,
        addr: SocketAddr,
        shutdown: F,
    ) -> Result<(), tonic::transport::Error>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (sd_tx, sd_rx) = tokio_watch::channel(false);
        let signal = async move {
            shutdown.await;
            let _ = sd_tx.send(true);
        };
        self.router(sd_rx)?.serve_with_shutdown(addr, signal).await
    }

    /// Serves all etcd v3 gRPC services on an already-bound [`TcpListener`] until `shutdown` resolves.
    ///
    /// # Errors
    ///
    /// Returns a `tonic::transport::Error` if TLS setup or serving fails.
    pub async fn serve_incoming<F>(
        self,
        listener: TcpListener,
        shutdown: F,
    ) -> Result<(), tonic::transport::Error>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (sd_tx, sd_rx) = tokio_watch::channel(false);
        let signal = async move {
            shutdown.await;
            let _ = sd_tx.send(true);
        };
        self.router(sd_rx)?
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), signal)
            .await
    }

    fn router(
        &self,
        shutdown: tokio_watch::Receiver<bool>,
    ) -> Result<tonic::transport::server::Router, tonic::transport::Error> {
        let mut builder = Server::builder()
            .tcp_nodelay(true)
            .initial_connection_window_size(Some(64 * 1024 * 1024))
            .initial_stream_window_size(Some(8 * 1024 * 1024));
        if let Some(tls) = &self.tls {
            builder = builder.tls_config(tls.to_tonic_config())?;
        }
        Ok(builder
            .add_service(
                KvServer::new(KvService::new(self.node.clone()))
                    .max_decoding_message_size(MAX_DECODING_MSG_BYTES)
                    .max_encoding_message_size(MAX_ENCODING_MSG_BYTES),
            )
            .add_service(
                WatchServer::new(WatchService::new(
                    self.node.clone(),
                    shutdown.clone(),
                    self.max_live_watch_queue,
                ))
                .max_decoding_message_size(MAX_DECODING_MSG_BYTES)
                .max_encoding_message_size(MAX_ENCODING_MSG_BYTES),
            )
            .add_service(
                LeaseServer::new(LeaseService::new(self.node.clone(), shutdown))
                    .max_decoding_message_size(MAX_DECODING_MSG_BYTES)
                    .max_encoding_message_size(MAX_ENCODING_MSG_BYTES),
            )
            .add_service(
                ClusterServer::new(ClusterService::new(self.node.clone()))
                    .max_decoding_message_size(MAX_DECODING_MSG_BYTES)
                    .max_encoding_message_size(MAX_ENCODING_MSG_BYTES),
            )
            .add_service(
                MaintenanceServer::new(MaintenanceService::new(self.node.clone()))
                    .max_decoding_message_size(MAX_DECODING_MSG_BYTES)
                    .max_encoding_message_size(MAX_ENCODING_MSG_BYTES),
            ))
    }
}

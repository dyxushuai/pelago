//! QuePaxa consensus node runtime hosting `pelago-mvcc`, `pelago-watch`, WAL, snapshots,
//! TCP peer mesh, and deterministic lease expiration.

mod apply;
mod disk_writer;
mod events;
mod fault;
mod lease_schedule;
mod runtime;
mod transport;
mod wal;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use pelago_mvcc::{
    Applied, Command, Error as MvccError, HashKvResp, LeaseInfo, RangeReq, RangeResp,
};
use pelago_watch::{StreamId, WatchSink, WatchSpec};
use quepaxa::{Config as QuepaxaConfig, NodeId, Replica, Timestamp};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};

use crate::events::Ev;
pub use crate::events::{wire_cluster_id, wire_member_id};
#[cfg(feature = "test-util")]
pub use crate::fault::FaultController;
use crate::fault::FaultState;
use crate::runtime::{ReplicaRuntime, RuntimeConfig};
use crate::transport::PeerMesh;
use crate::wal::{SnapshotStore, Wal};

/// Configuration for starting one [`ClusterNode`].
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// 16-byte cluster identifier shared by all members.
    pub cluster_id: [u8; 16],
    /// Unique numeric ID of this node.
    pub id: u32,
    /// All cluster members (including `id`) mapped to their peer TCP addresses.
    pub peers: HashMap<u32, SocketAddr>,
    /// Optional advertised client gRPC URLs per member ID.
    pub client_urls: HashMap<u32, String>,
    /// Local TCP address for peer consensus traffic.
    pub listen_peer: SocketAddr,
    /// Local data directory for `records.log` and `snapshot.bin`.
    pub data_dir: PathBuf,
    /// Take an application snapshot and compact the consensus log every N slots (`0` disables auto-snapshot).
    pub snapshot_every: u64,
    /// Periodic interval for `Watch` progress notifications.
    pub progress_notify_interval: Duration,
}

impl NodeConfig {
    /// Creates a minimal configuration with sensible defaults.
    #[must_use]
    pub fn new(
        cluster_id: [u8; 16],
        id: u32,
        listen_peer: SocketAddr,
        peers: HashMap<u32, SocketAddr>,
        data_dir: PathBuf,
    ) -> Self {
        Self {
            cluster_id,
            id,
            peers,
            client_urls: HashMap::new(),
            listen_peer,
            data_dir,
            snapshot_every: 2_000,
            progress_notify_interval: Duration::from_secs(10),
        }
    }
}

/// Runtime status information for `Maintenance.Status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusInfo {
    /// Cluster ID truncated to `u64` for etcd response headers.
    pub cluster_id: u64,
    /// This node's member ID.
    pub member_id: u64,
    /// Current MVCC revision.
    pub revision: i64,
    /// Current preferred leader ID according to `quepaxa` (`0` when fenced).
    pub leader_id: u64,
    /// Consensus commit index (slot count).
    pub commit_index: u64,
    /// Applied slot count.
    pub applied_index: u64,
    /// Approximate MVCC storage bytes in use.
    pub db_size_bytes: i64,
    /// Whether this replica fenced itself after a storage failure.
    pub fenced: bool,
}

/// Member descriptor returned by `Cluster.MemberList`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberInfo {
    /// Numeric member ID.
    pub id: u64,
    /// Human-readable member name.
    pub name: String,
    /// Peer transport URLs.
    pub peer_urls: Vec<String>,
    /// Client gRPC URLs.
    pub client_urls: Vec<String>,
}

/// Result of a linearizable `LeaseTimeToLive` lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseTtlReply {
    /// Store revision when the lookup was evaluated.
    pub revision: i64,
    /// Lease metadata if the lease is active, or `None` if expired / not found.
    pub info: Option<LeaseInfo>,
    /// Remaining advisory TTL in seconds (`-1` if expired / not found).
    pub remaining_ttl_secs: i64,
}

/// Errors returned by [`NodeHandle`] operations.
#[derive(Clone, Debug, Error)]
pub enum NodeError {
    /// Deterministic MVCC state machine error.
    #[error(transparent)]
    Mvcc(#[from] MvccError),
    /// Node is overloaded (`max_outstanding_proposals` reached).
    #[error("node is busy; retry with backoff")]
    Busy,
    /// Encoded command exceeds `max_batch_bytes`.
    #[error("request payload too large")]
    PayloadTooLarge,
    /// Node fenced itself after a storage failure.
    #[error("replica fenced after storage failure")]
    Fenced,
    /// Proposal outcome could not be determined locally (e.g. resolved via snapshot or shutdown).
    #[error("request outcome unknown; verify state before retrying")]
    UnknownOutcome,
    /// Node has shut down.
    #[error("node stopped")]
    Stopped,
    /// Storage initialization or I/O error.
    #[error("storage error: {0}")]
    Storage(String),
    /// Consensus configuration or protocol error.
    #[error("consensus error: {0}")]
    Consensus(String),
}

/// Cheaply cloneable async handle to a running [`ClusterNode`].
#[derive(Clone, Debug)]
pub struct NodeHandle {
    events_tx: mpsc::Sender<Ev>,
    cluster_id: u64,
    member_id: u64,
    fenced: Arc<AtomicBool>,
}

impl NodeHandle {
    /// Truncated `u64` cluster ID for etcd response headers.
    #[must_use]
    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    /// This node's member ID.
    #[must_use]
    pub fn member_id(&self) -> u64 {
        self.member_id
    }

    /// Returns whether this replica has fenced itself after a storage failure.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    /// Proposes a deterministic [`Command`] through consensus and awaits its applied result.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on consensus, overload, or MVCC validation failure.
    pub async fn propose(&self, cmd: Command) -> Result<Applied, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::Propose { cmd, reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Executes a `Range` query, either linearizable (via `quepaxa::Replica::read_barrier`)
    /// or locally serializable.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on consensus failure or MVCC error (e.g. compacted revision).
    pub async fn range(&self, req: RangeReq, serializable: bool) -> Result<RangeResp, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::Read { req, serializable, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Performs a linearizable `LeaseTimeToLive` lookup.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the read barrier fails or the node stops.
    pub async fn lease_ttl(&self, id: i64, include_keys: bool) -> Result<LeaseTtlReply, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::LeaseTtl { id, include_keys, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Performs a linearizable `LeaseLeases` lookup.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the read barrier fails or the node stops.
    pub async fn list_leases(&self) -> Result<(i64, Vec<LeaseInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::LeaseList { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Registers a new watcher within `stream_id`'s namespace and returns its assigned `watch_id`.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn create_watch(
        &self,
        stream_id: StreamId,
        spec: WatchSpec,
        sink: WatchSink,
    ) -> Result<i64, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::WatchCreate { stream_id, spec, sink, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Cancels a watcher by `(stream_id, watch_id)`.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn cancel_watch(
        &self,
        stream_id: StreamId,
        watch_id: i64,
    ) -> Result<bool, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::WatchCancel { stream_id, watch_id, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Cleans up all watchers and namespace state belonging to a closed gRPC stream.
    pub async fn drop_watch_stream(&self, stream_id: StreamId) {
        let _ = self.events_tx.send(Ev::WatchDropStream { stream_id }).await;
    }

    /// Requests an immediate stream-wide progress notification for `stream_id`.
    pub async fn request_watch_progress(&self, stream_id: StreamId, sink: WatchSink) {
        let _ = self.events_tx.send(Ev::WatchProgress { stream_id, sink }).await;
    }

    /// Returns current node status.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn status(&self) -> Result<StatusInfo, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::Status { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Lists current cluster members and the store revision when evaluated.
    ///
    /// When `linearizable` is `true`, routes through a `quepaxa` read barrier.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the read barrier fails, the node is fenced, or shutting down.
    pub async fn members(&self, linearizable: bool) -> Result<(i64, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::Members { linearizable, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Computes a linearizable deterministic hash of MVCC key-value state at `revision`
    /// (`revision <= 0` hashes through the current revision).
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the read barrier fails, `revision` is out of bounds,
    /// the node is fenced, or shutting down.
    pub async fn hash_kv(&self, revision: i64) -> Result<HashKvResp, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::HashKv { revision, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Triggers an immediate snapshot + log compaction (used by `Maintenance.Defragment`).
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn trigger_snapshot(&self) -> Result<i64, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::TriggerSnapshot { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }
}

/// Running consensus node owning its background event loop, WAL writer, and peer transport.
pub struct ClusterNode {
    handle: NodeHandle,
    peer_addr: SocketAddr,
    #[allow(dead_code)]
    fault: FaultState,
    shutdown_tx: watch::Sender<bool>,
    events_tx: mpsc::Sender<Ev>,
    loop_task: Option<tokio::task::JoinHandle<()>>,
    writer_thread: Option<thread::JoinHandle<()>>,
}

impl std::fmt::Debug for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNode")
            .field("member_id", &self.handle.member_id)
            .field("peer_addr", &self.peer_addr)
            .finish()
    }
}

impl ClusterNode {
    /// Starts a consensus node using the caller's Tokio runtime for network tasks.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if WAL recovery, snapshot validation, peer socket binding,
    /// or `quepaxa::Replica` initialization fails.
    pub fn start(cfg: NodeConfig, tokio_rt: tokio::runtime::Handle) -> Result<Self, NodeError> {
        let (wal, records) =
            Wal::open(&cfg.data_dir).map_err(|e| NodeError::Storage(e.to_string()))?;
        let snapshots = SnapshotStore::new(&cfg.data_dir);

        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|e| NodeError::Consensus(format!("rng failed: {e}")))?;

        let mut members: Vec<NodeId> = cfg.peers.keys().map(|&id| NodeId(id)).collect();
        if !members.contains(&NodeId(cfg.id)) {
            members.push(NodeId(cfg.id));
        }
        members.sort_unstable();

        let qcfg = QuepaxaConfig::new(cfg.cluster_id, NodeId(cfg.id), members, seed);
        let replica = Replica::new(qcfg, records, Timestamp(0))
            .map_err(|e| NodeError::Consensus(e.to_string()))?;

        let (events_tx, events_rx) = mpsc::channel(4096);
        let (peer_tx, peer_rx) = mpsc::channel(4096);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let fault = FaultState::default();

        let mesh = PeerMesh::start(
            cfg.id,
            cfg.listen_peer,
            &cfg.peers,
            peer_tx,
            shutdown_rx.clone(),
            fault.clone(),
            &tokio_rt,
        )
        .map_err(|e| NodeError::Storage(format!("bind peer {}: {e}", cfg.listen_peer)))?;

        let peer_urls: HashMap<u32, String> =
            cfg.peers.iter().map(|(&id, addr)| (id, format!("tcp://{addr}"))).collect();

        let rt_cfg = RuntimeConfig {
            cluster_id: cfg.cluster_id,
            id: cfg.id,
            peer_urls,
            client_urls: cfg.client_urls,
            snapshot_every: cfg.snapshot_every,
            progress_notify_interval: cfg.progress_notify_interval,
        };

        let fenced = Arc::new(AtomicBool::new(false));

        let (runtime, writer_thread) = ReplicaRuntime::new(
            rt_cfg,
            replica,
            wal,
            snapshots,
            mesh.links,
            events_tx.clone(),
            fault.clone(),
            Arc::clone(&fenced),
        )?;

        let loop_task = tokio_rt.spawn(runtime.run(events_rx, peer_rx, shutdown_rx));

        let handle = NodeHandle {
            events_tx: events_tx.clone(),
            cluster_id: wire_cluster_id(cfg.cluster_id),
            member_id: wire_member_id(cfg.id),
            fenced,
        };

        Ok(Self {
            handle,
            peer_addr: mesh.listen_addr,
            fault,
            shutdown_tx,
            events_tx,
            loop_task: Some(loop_task),
            writer_thread: Some(writer_thread),
        })
    }

    /// Returns a cloneable [`NodeHandle`] for issuing consensus and MVCC requests.
    #[must_use]
    pub fn handle(&self) -> NodeHandle {
        self.handle.clone()
    }

    /// Returns the fault-injection controller for this running node (requires `test-util`).
    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn fault_controller(&self) -> FaultController {
        self.fault.clone()
    }

    /// Actual bound peer TCP address (useful when binding port `0` in tests).
    #[must_use]
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// Gracefully stops the event loop, peer transport, and WAL writer thread.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.events_tx.try_send(Ev::Shutdown);
        if let Some(task) = self.loop_task.take() {
            let _ = task.await;
        }
        if let Some(t) = self.writer_thread.take() {
            let _ = tokio::task::spawn_blocking(move || t.join()).await;
        }
    }
}

impl Drop for ClusterNode {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.events_tx.try_send(Ev::Shutdown);
        if let Some(task) = self.loop_task.take() {
            task.abort();
        }
    }
}

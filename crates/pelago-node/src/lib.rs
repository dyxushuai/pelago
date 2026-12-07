//! QuePaxa consensus node runtime hosting `pelago-mvcc`, `pelago-watch`, WAL, snapshots,
//! TCP/TLS peer mesh, and deterministic lease expiration.

mod apply;
mod auto_compactor;
mod disk_writer;
mod events;
mod fault;
mod handle;
mod lease_schedule;
#[cfg(all(test, not(feature = "shuttle")))]
mod linearizability;
mod membership;
mod metrics;
mod peer_frame;
mod peer_table;
#[cfg(test)]
mod perf_bench_tests;
mod runtime;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_dfs_tests;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_harness;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_pct_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod sim_net;
mod snapshot_worker;
mod sync;
mod tls;
mod transport;
#[cfg(all(test, not(feature = "shuttle")))]
mod turmoil_chaos_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod turmoil_sim_client;
#[cfg(all(test, not(feature = "shuttle")))]
mod turmoil_sim_harness;
#[cfg(all(test, not(feature = "shuttle")))]
mod turmoil_sim_tests;
mod wal;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use pelago_mvcc::{Error as MvccError, LeaseInfo};
use quepaxa::{Config as QuepaxaConfig, NodeId, Replica, Timestamp};
use thiserror::Error;
use tokio::sync::{mpsc, watch};

pub use crate::auto_compactor::AutoCompaction;
use crate::events::Ev;
pub use crate::events::{wire_cluster_id, wire_member_id};
#[cfg(feature = "test-util")]
pub use crate::fault::FaultController;
use crate::fault::FaultState;
pub use crate::handle::NodeHandle;
pub use crate::metrics::{ConsensusMetrics, NodeMetrics};
use crate::peer_table::PeerTable;
use crate::runtime::{ReplicaRuntime, RuntimeConfig};
use crate::sync::{Arc, AtomicBool, disk_done_channel, thread, unbounded_job_channel};
pub use crate::tls::PeerTlsConfig;
use crate::tls::PeerTlsState;
use crate::transport::PeerMesh;
pub use crate::transport::PeerTransport;
use crate::wal::{SnapshotStore, Wal};
pub use crate::wal::{recover_cluster_from_snapshot, restore_bootstrap_snapshot};

/// Derives a deterministic 16-byte cluster identifier from a human-readable cluster name.
#[must_use]
pub fn derive_cluster_id(name: &str) -> [u8; 16] {
    let mut h: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for &b in name.as_bytes() {
        h ^= u128::from(b);
        h = h.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    h.to_le_bytes()
}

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
    /// Local data directory for WAL segments (`wal-*.log`) and snapshots (`snapshot.bin`).
    pub data_dir: PathBuf,
    /// Take an application snapshot and compact the consensus log every N applied entries/revisions (`0` disables entry-count trigger).
    pub snapshot_every: u64,
    /// Trigger a snapshot once WAL bytes appended since the last snapshot reach this threshold (`0` disables WAL-byte trigger).
    pub snapshot_wal_bytes: u64,
    /// Minimum wall-clock interval between periodic snapshots (ignored when `0 < snapshot_every < 100`).
    pub snapshot_min_interval: Duration,
    /// Periodic interval for `Watch` progress notifications.
    pub progress_notify_interval: Duration,
    /// Optional TLS / mTLS configuration for peer links (plaintext TCP when `None`; required for QUIC).
    pub peer_tls: Option<PeerTlsConfig>,
    /// Peer-to-peer transport protocol (`Tcp` by default, or `Quic`).
    pub peer_transport: PeerTransport,
    /// Optional preferred leader order (every member ID once).
    pub leader_order: Option<Vec<u32>>,
    /// Optional `quepaxa::Config::retransmit_interval` in milliseconds.
    pub retransmit_ms: Option<u64>,
    /// Optional `quepaxa::Config::hedge_min` in milliseconds.
    pub hedge_min_ms: Option<u64>,
    /// Optional `quepaxa::Config::hedge_max` in milliseconds.
    pub hedge_max_ms: Option<u64>,
    /// Optional `quepaxa::Config::max_in_flight_slots`.
    pub max_in_flight_slots: Option<u32>,
    /// Optional `quepaxa::Config::tune_in_flight_slots`.
    pub tune_in_flight_slots: Option<bool>,
    /// Optional `quepaxa::Config::placement`.
    pub placement: Option<bool>,
    /// Optional `(sustain_ms, hold_ms)` for `quepaxa::Config::placement_sustain`/`placement_hold`.
    pub placement_periods_ms: Option<(u64, u64)>,
    /// Optional initial voting member IDs (for joining a cluster outside its initial quorum).
    pub initial_members: Option<Vec<u32>>,
    /// Backend storage quota in bytes (`0` disables automatic `NOSPACE` enforcement).
    pub quota_backend_bytes: u64,
    /// Optional automatic periodic or revision-based MVCC compaction policy.
    pub auto_compaction: Option<AutoCompaction>,
}

/// Default WAL bytes threshold between automatic snapshots (64 MiB).
pub const DEFAULT_SNAPSHOT_WAL_BYTES: u64 = 64 * 1024 * 1024;

/// Default backend quota in bytes (2 GiB, matching upstream etcd v3).
pub const DEFAULT_QUOTA_BACKEND_BYTES: u64 = 2 * 1024 * 1024 * 1024;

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
            snapshot_every: 10_000,
            snapshot_wal_bytes: DEFAULT_SNAPSHOT_WAL_BYTES,
            snapshot_min_interval: Duration::from_secs(5),
            progress_notify_interval: Duration::from_secs(10),
            peer_tls: None,
            peer_transport: PeerTransport::default(),
            leader_order: None,
            retransmit_ms: None,
            hedge_min_ms: None,
            hedge_max_ms: None,
            max_in_flight_slots: None,
            tune_in_flight_slots: None,
            placement: None,
            placement_periods_ms: None,
            initial_members: None,
            quota_backend_bytes: DEFAULT_QUOTA_BACKEND_BYTES,
            auto_compaction: None,
        }
    }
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
    /// Whether this member is a non-voting learner/observer.
    pub is_learner: bool,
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
    /// Storage initialization, TLS config, or I/O error.
    #[error("storage error: {0}")]
    Storage(String),
    /// Consensus configuration or protocol error.
    #[error("consensus error: {0}")]
    Consensus(String),
    /// Invalid argument supplied by caller.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// Referenced cluster member does not exist.
    #[error("member not found: {0:#x}")]
    MemberNotFound(u64),
    /// Operation rejected due to current cluster state.
    #[error("failed precondition: {0}")]
    FailedPrecondition(String),
    /// Backend storage quota exceeded or `NOSPACE` alarm is active.
    #[error("etcdserver: mvcc: database space exceeded")]
    NoSpace,
}

/// Running QuePaxa consensus node owning its replica task, peer mesh, WAL writer, and snapshot worker.
pub struct ClusterNode {
    handle: NodeHandle,
    peer_addr: SocketAddr,
    peers: PeerTable,
    _peer_mesh: PeerMesh,
    #[cfg(feature = "test-util")]
    fault: FaultState,
    shutdown_tx: watch::Sender<bool>,
    events_tx: mpsc::Sender<Ev>,
    loop_task: Option<tokio::task::JoinHandle<()>>,
    writer_thread: Option<thread::JoinHandle<()>>,
    snap_thread: Option<thread::JoinHandle<()>>,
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
    /// Returns [`NodeError`] if WAL recovery, snapshot validation, TLS config, peer socket
    /// binding, or `quepaxa::Replica` initialization fails.
    pub fn start(cfg: NodeConfig, tokio_rt: tokio::runtime::Handle) -> Result<Self, NodeError> {
        let (wal, records) =
            Wal::open(&cfg.data_dir).map_err(|e| NodeError::Storage(e.to_string()))?;
        let snapshots = SnapshotStore::new(&cfg.data_dir);
        let peer_tls_state = cfg.peer_tls.as_ref().map(PeerTlsState::build).transpose()?;

        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|e| NodeError::Consensus(format!("rng failed: {e}")))?;

        let peer_scheme = match (cfg.peer_transport, peer_tls_state.is_some()) {
            (PeerTransport::Quic, _) => "quic",
            (PeerTransport::Tcp, true) => "https",
            (PeerTransport::Tcp, false) => "tcp",
        };
        let (replica, rt_cfg) = build_replica_and_rt_cfg(cfg.clone(), records, seed, peer_scheme)?;

        let (events_tx, events_rx) = mpsc::channel(4096);
        let (peer_tx, peer_rx) = mpsc::channel(4096);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let fault = FaultState::default();

        let (mesh, dialer) = PeerMesh::start_tcp_or_quic(
            cfg.listen_peer,
            cfg.peer_transport,
            peer_tls_state.clone(),
            peer_tx,
            shutdown_rx.clone(),
            fault.clone(),
            &tokio_rt,
        )?;
        let peers = PeerTable::new_with_dialer(
            cfg.id,
            &cfg.peers,
            peer_tls_state,
            fault.clone(),
            dialer,
            tokio_rt.clone(),
        );

        let fenced = Arc::new(AtomicBool::new(false));
        let (disk_done_tx, disk_done_rx) = disk_done_channel();

        let (runtime, writer_thread, snap_thread) = ReplicaRuntime::with_storage(
            rt_cfg,
            replica,
            wal,
            snapshots,
            peers.clone(),
            unbounded_job_channel(),
            unbounded_job_channel(),
            disk_done_tx,
            fault.clone(),
            Arc::clone(&fenced),
        )?;

        let loop_task = tokio_rt.spawn(runtime.run(events_rx, peer_rx, disk_done_rx, shutdown_rx));

        let handle = NodeHandle {
            events_tx: events_tx.clone(),
            cluster_id: wire_cluster_id(cfg.cluster_id),
            member_id: wire_member_id(cfg.id),
            fenced,
        };

        Ok(Self {
            handle,
            peer_addr: mesh.listen_addr,
            peers,
            _peer_mesh: mesh,
            #[cfg(feature = "test-util")]
            fault,
            shutdown_tx,
            events_tx,
            loop_task: Some(loop_task),
            writer_thread: Some(writer_thread),
            snap_thread: Some(snap_thread),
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

    /// Returns the bound local TCP address for peer traffic.
    #[must_use]
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// Gracefully shuts down the consensus loop, peer mesh, WAL writer, and snapshot worker.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        self.peers.shutdown_and_wait().await;
        let _ = self.events_tx.try_send(Ev::Shutdown);
        if let Some(task) = self.loop_task.take() {
            let _ = task.await;
        }
        if let Some(t) = self.writer_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.snap_thread.take() {
            let _ = t.join();
        }
        self._peer_mesh.shutdown().await;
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

pub(crate) fn build_replica_and_rt_cfg(
    cfg: NodeConfig,
    records: Vec<bytes::Bytes>,
    seed: [u8; 32],
    peer_scheme: &str,
) -> Result<(Replica, RuntimeConfig), NodeError> {
    let members: Vec<NodeId> = if let Some(ref init) = cfg.initial_members {
        if init.is_empty() {
            return Err(NodeError::InvalidArgument("initial_members must not be empty".to_owned()));
        }
        let mut ids: Vec<NodeId> = init.iter().map(|&id| NodeId(id)).collect();
        ids.sort_unstable();
        ids
    } else {
        let mut ids: Vec<NodeId> = cfg.peers.keys().map(|&id| NodeId(id)).collect();
        if !ids.contains(&NodeId(cfg.id)) {
            ids.push(NodeId(cfg.id));
        }
        ids.sort_unstable();
        ids
    };

    const MILLI_NS: u64 = 1_000_000;
    let mut qcfg = QuepaxaConfig::new(cfg.cluster_id, NodeId(cfg.id), members.clone(), seed);
    if let Some(order) = cfg.leader_order {
        qcfg.leader_order =
            order.into_iter().map(NodeId).filter(|id| members.contains(id)).collect();
    }
    if let Some(ms) = cfg.retransmit_ms {
        qcfg.retransmit_interval = ms.saturating_mul(MILLI_NS);
    }
    qcfg.follow_interval = qcfg.retransmit_interval;
    if let Some(ms) = cfg.hedge_min_ms {
        qcfg.hedge_min = ms.saturating_mul(MILLI_NS);
    }
    if let Some(ms) = cfg.hedge_max_ms {
        qcfg.hedge_max = ms.saturating_mul(MILLI_NS);
    }
    if let Some(slots) = cfg.max_in_flight_slots {
        qcfg.max_in_flight_slots = slots;
    }
    if let Some(tune) = cfg.tune_in_flight_slots {
        qcfg.tune_in_flight_slots = tune;
    }
    if let Some(placement) = cfg.placement {
        qcfg.placement = placement;
    }
    if let Some((sustain_ms, hold_ms)) = cfg.placement_periods_ms {
        qcfg.placement_sustain = sustain_ms.saturating_mul(MILLI_NS);
        qcfg.placement_hold = hold_ms.saturating_mul(MILLI_NS);
    }
    let replica = Replica::new(qcfg, records, Timestamp(0))
        .map_err(|e| NodeError::Consensus(e.to_string()))?;

    let peer_urls: HashMap<u32, String> =
        cfg.peers.iter().map(|(&id, addr)| (id, format!("{peer_scheme}://{addr}"))).collect();

    let rt_cfg = RuntimeConfig {
        cluster_id: cfg.cluster_id,
        id: cfg.id,
        peer_urls,
        client_urls: cfg.client_urls,
        snapshot_every: cfg.snapshot_every,
        snapshot_wal_bytes: cfg.snapshot_wal_bytes,
        snapshot_min_interval: cfg.snapshot_min_interval,
        progress_notify_interval: cfg.progress_notify_interval,
        quota_backend_bytes: cfg.quota_backend_bytes,
        auto_compaction: cfg.auto_compaction,
    };
    Ok((replica, rt_cfg))
}

//! Deterministic `turmoil` cluster harness, simulated async storage workers, torn-WAL
//! injector, and linearizability history recorder.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tokio::sync::{mpsc, watch};

use crate::build_replica_and_rt_cfg;
use crate::disk_writer::{DiskJob, process_disk_batch};
use crate::fault::FaultState;
use crate::handle::NodeHandle;
use crate::peer_table::PeerTable;
use crate::runtime::ReplicaRuntime;
use crate::sim_net::TurmoilNetConfig;
use crate::snapshot_worker::{SnapJob, process_snap_job};
use crate::sync::{AtomicBool, JobSender, disk_done_channel};
use crate::transport::{PeerDialer, PeerMesh};
use crate::turmoil_sim_client::SimShared;
use crate::wal::{SnapshotStore, Wal};
use crate::{NodeConfig, wire_cluster_id, wire_member_id};

pub(crate) const SIM_PEER_PORT: u16 = 7100;

/// Deterministic SplitMix64 PRNG for reproducible chaos simulations.
#[derive(Clone, Debug)]
pub(crate) struct SimRng {
    state: u64,
}

impl SimRng {
    pub(crate) fn new(seed: u64) -> Self {
        Self { state: seed ^ 0x9E37_79B9_7F4A_7C15 }
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(crate) fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() % upper as u64) as usize
    }

    pub(crate) fn gen_bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }

    pub(crate) fn seed_bytes(&mut self) -> [u8; 32] {
        let mut out = [0u8; 32];
        for chunk in out.chunks_exact_mut(8) {
            chunk.copy_from_slice(&self.next_u64().to_le_bytes());
        }
        out
    }
}

/// Torn-tail crash corruption modes applied to the active `wal-*.log` before restart.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TornWalKind {
    TruncatedHeader,
    TruncatedPayload,
    ZeroedSector,
    CorruptTailCrc,
    CutLastRecord,
}

/// Injects a torn WAL tail onto the highest-numbered `wal-*.log` in `data_dir`.
pub(crate) fn inject_torn_wal_tail(data_dir: &Path, kind: TornWalKind) -> bool {
    let Ok(entries) = fs::read_dir(data_dir) else { return false };
    let mut latest: Option<(u64, PathBuf)> = None;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(mid) = s.strip_prefix("wal-").and_then(|r| r.strip_suffix(".log"))
            && let Ok(seq) = mid.parse::<u64>()
            && latest.as_ref().is_none_or(|(cur, _)| seq > *cur)
        {
            latest = Some((seq, entry.path()));
        }
    }
    let Some((_, path)) = latest else { return false };
    let Ok(mut file) = OpenOptions::new().read(true).write(true).open(&path) else {
        return false;
    };
    let Ok(len) = file.seek(SeekFrom::End(0)) else { return false };
    match kind {
        TornWalKind::TruncatedHeader => {
            let _ = file.write_all(&[0x34, 0x12]);
        }
        TornWalKind::TruncatedPayload => {
            let rec_len = 64u32;
            let len_crc = crc32fast::hash(&rec_len.to_le_bytes());
            let mut buf = Vec::with_capacity(28);
            buf.extend_from_slice(&rec_len.to_le_bytes());
            buf.extend_from_slice(&len_crc.to_le_bytes());
            buf.extend_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
            buf.extend_from_slice(&[0xAB; 16]);
            let _ = file.write_all(&buf);
        }
        TornWalKind::ZeroedSector => {
            let _ = file.write_all(&[0u8; 512]);
        }
        TornWalKind::CorruptTailCrc => {
            let payload = [0x5Au8; 20];
            let rec_len = payload.len() as u32;
            let len_crc = crc32fast::hash(&rec_len.to_le_bytes());
            let bad_crc = crc32fast::hash(&payload) ^ 0xFFFF_0001;
            let mut buf = Vec::with_capacity(12 + payload.len());
            buf.extend_from_slice(&rec_len.to_le_bytes());
            buf.extend_from_slice(&len_crc.to_le_bytes());
            buf.extend_from_slice(&bad_crc.to_le_bytes());
            buf.extend_from_slice(&payload);
            let _ = file.write_all(&buf);
        }
        TornWalKind::CutLastRecord => {
            if len > 16 {
                let mut tail = vec![0u8; 4];
                let _ = file.seek(SeekFrom::End(-4));
                let _ = file.read_exact(&mut tail);
                let _ = file.set_len(len - 5);
            } else {
                let _ = file.write_all(&[0u8; 7]);
            }
        }
    }
    let _ = file.sync_all();
    true
}

#[derive(Clone)]
pub(crate) struct SimClusterConfig {
    pub(crate) seed: u64,
    pub(crate) initial_voters: u32,
    pub(crate) extra_nodes: u32,
    pub(crate) snapshot_every: u64,
    pub(crate) snapshot_min_interval: Duration,
    pub(crate) retransmit_ms: u64,
    pub(crate) link_rate_bytes_per_sec: Option<u64>,
    pub(crate) disk_delay_max_ms: u64,
    pub(crate) tcp_capacity: usize,
    pub(crate) tick_duration: Duration,
    pub(crate) sim_duration: Duration,
    pub(crate) min_latency: Duration,
    pub(crate) max_latency: Duration,
}

impl Default for SimClusterConfig {
    fn default() -> Self {
        Self {
            seed: 7,
            initial_voters: 3,
            extra_nodes: 0,
            snapshot_every: 12,
            snapshot_min_interval: Duration::ZERO,
            retransmit_ms: 80,
            link_rate_bytes_per_sec: None,
            disk_delay_max_ms: 1,
            tcp_capacity: 16,
            tick_duration: Duration::from_millis(5),
            sim_duration: Duration::from_secs(60),
            min_latency: Duration::from_millis(1),
            max_latency: Duration::from_millis(8),
        }
    }
}

pub(crate) struct SimCluster<'a> {
    pub(crate) sim: turmoil::Sim<'a>,
    pub(crate) shared: SimShared,
    pub(crate) addrs: HashMap<u32, SocketAddr>,
    pub(crate) dirs: Vec<TempDir>,
}

impl<'a> SimCluster<'a> {
    pub(crate) fn new(cfg: SimClusterConfig) -> Self {
        let total = cfg.initial_voters + cfg.extra_nodes;
        let mut builder = turmoil::Builder::new();
        builder
            .rng_seed(cfg.seed)
            .tick_duration(cfg.tick_duration)
            .simulation_duration(cfg.sim_duration)
            .tcp_capacity(cfg.tcp_capacity)
            .min_message_latency(cfg.min_latency)
            .max_message_latency(cfg.max_latency);
        let mut sim = builder.build();

        let dirs: Vec<TempDir> =
            (0..total).map(|_| tempfile::tempdir().expect("tempdir")).collect();
        let data_paths: Vec<PathBuf> = dirs.iter().map(|d| d.path().to_path_buf()).collect();
        let shared = SimShared::new(total as usize);

        // Pre-register hosts with placeholder software? No: lookup creates DNS/IP entries, or
        // register hosts first, collect IPs, or use sim.lookup("n{id}") after registering!
        // Actually in turmoil, sim.lookup(name) assigns the IP before sim.host() is called.
        let mut all_addrs = HashMap::new();
        for id in 0..total {
            let ip = sim.lookup(format!("n{id}"));
            all_addrs.insert(id, SocketAddr::new(ip, SIM_PEER_PORT));
        }

        let initial_members: Vec<u32> = (0..cfg.initial_voters).collect();
        let boot_counters: Vec<Arc<AtomicU64>> =
            (0..total).map(|_| Arc::new(AtomicU64::new(0))).collect();

        for id in 0..total {
            let host_name = format!("n{id}");
            let data_dir = data_paths[id as usize].clone();
            let peers = if id < cfg.initial_voters {
                all_addrs
                    .iter()
                    .filter(|&(&pid, _)| pid < cfg.initial_voters)
                    .map(|(&pid, &addr)| (pid, addr))
                    .collect()
            } else {
                all_addrs.clone()
            };
            let initial_opt =
                if id < cfg.initial_voters { None } else { Some(initial_members.clone()) };
            let shared_host = shared.clone();
            let cfg_host = cfg.clone();
            let boot_counter = Arc::clone(&boot_counters[id as usize]);

            sim.host(host_name, move || {
                let boot = boot_counter.fetch_add(1, Ordering::Relaxed);
                let mut rng = SimRng::new(
                    cfg_host.seed ^ ((u64::from(id) + 1) << 32) ^ boot.wrapping_mul(0x517cc1b7),
                );
                let data_dir = data_dir.clone();
                let peers = peers.clone();
                let initial_opt = initial_opt.clone();
                let shared_host = shared_host.clone();
                let cfg_host = cfg_host.clone();
                async move {
                    run_sim_node(id, data_dir, peers, initial_opt, cfg_host, shared_host, &mut rng)
                        .await
                }
            });
        }

        for id in cfg.initial_voters..total {
            sim.crash(format!("n{id}"));
        }

        Self { sim, shared, addrs: all_addrs, dirs: dirs }
    }

    pub(crate) fn crash_node(&mut self, id: u32) {
        self.shared.set_handle(id, None);
        self.sim.crash(format!("n{id}"));
    }

    pub(crate) fn bounce_node(&mut self, id: u32) {
        self.sim.bounce(format!("n{id}"));
    }

    pub(crate) fn crash_with_torn_wal(&mut self, id: u32, kind: TornWalKind) -> bool {
        self.crash_node(id);
        inject_torn_wal_tail(self.dirs[id as usize].path(), kind)
    }

    pub(crate) fn peer_url(&self, id: u32) -> String {
        format!("tcp://{}", self.addrs[&id])
    }
}

async fn run_sim_node(
    id: u32,
    data_dir: PathBuf,
    peers_map: HashMap<u32, SocketAddr>,
    initial_members: Option<Vec<u32>>,
    sim_cfg: SimClusterConfig,
    shared: SimShared,
    rng: &mut SimRng,
) -> turmoil::Result {
    let mut cfg = NodeConfig::new(
        [0x77; 16],
        id,
        SocketAddr::from(([0, 0, 0, 0], SIM_PEER_PORT)),
        peers_map,
        data_dir.clone(),
    );
    cfg.snapshot_every = sim_cfg.snapshot_every;
    cfg.snapshot_min_interval = sim_cfg.snapshot_min_interval;
    cfg.retransmit_ms = Some(sim_cfg.retransmit_ms);
    cfg.hedge_min_ms = Some(sim_cfg.retransmit_ms * 4);
    cfg.hedge_max_ms = Some(sim_cfg.retransmit_ms * 8);
    cfg.initial_members = initial_members;

    let (wal, records) = Wal::open(&cfg.data_dir)?;
    let snapshots = SnapshotStore::new(&cfg.data_dir);
    let (replica, rt_cfg) =
        build_replica_and_rt_cfg(cfg.clone(), records, rng.seed_bytes(), "tcp")?;

    let (events_tx, events_rx) = mpsc::channel(4096);
    let (peer_tx, peer_rx) = mpsc::channel(4096);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let fault = FaultState::default();

    let _mesh =
        PeerMesh::start_turmoil(SIM_PEER_PORT, None, peer_tx, shutdown_rx.clone(), fault.clone())
            .await?;

    let dialer = PeerDialer::Turmoil(TurmoilNetConfig {
        link_rate_bytes_per_sec: sim_cfg.link_rate_bytes_per_sec,
    });
    let peers = PeerTable::new_with_dialer(
        id,
        &cfg.peers,
        None,
        fault.clone(),
        dialer,
        tokio::runtime::Handle::current(),
    );

    let fenced = Arc::new(AtomicBool::new(false));
    let (disk_done_tx, disk_done_rx) = disk_done_channel();
    let (disk_tx, mut disk_rx) = mpsc::unbounded_channel::<DiskJob>();
    let (snap_tx, mut snap_rx) = mpsc::unbounded_channel::<SnapJob>();
    let disk_sender = JobSender::tokio_unbounded(disk_tx);
    let snap_sender = JobSender::tokio_unbounded(snap_tx);

    let runtime = ReplicaRuntime::build_core(
        rt_cfg,
        replica,
        &wal,
        &snapshots,
        peers.clone(),
        disk_sender,
        snap_sender.clone(),
        Arc::clone(&fenced),
    )?;

    let worker_peers = peers.clone();
    let worker_snaps = snapshots.clone();
    let worker_done = disk_done_tx.clone();
    let disk_delay_seed = rng.next_u64();
    let disk_delay_max = sim_cfg.disk_delay_max_ms;
    tokio::spawn(async move {
        let mut wal = wal;
        let mut drng = SimRng::new(disk_delay_seed);
        while let Some(first) = disk_rx.recv().await {
            if disk_delay_max > 0 {
                let ms = drng.gen_range((disk_delay_max + 1) as usize) as u64;
                if ms > 0 {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
            }
            let mut batch = vec![first];
            while let Ok(more) = disk_rx.try_recv() {
                batch.push(more);
            }
            if !process_disk_batch(
                &mut wal,
                &worker_snaps,
                batch,
                &snap_sender,
                &worker_peers,
                &worker_done,
                &fault,
            ) {
                return;
            }
        }
    });

    tokio::spawn(async move {
        while let Some(job) = snap_rx.recv().await {
            if !process_snap_job(id, &snapshots, job, &peers, &disk_done_tx) {
                return;
            }
        }
    });

    let handle = NodeHandle {
        events_tx,
        cluster_id: wire_cluster_id(cfg.cluster_id),
        member_id: wire_member_id(id),
        fenced,
    };
    shared.set_handle(id, Some(handle));

    runtime.run(events_rx, peer_rx, disk_done_rx, shutdown_rx).await;
    Ok(())
}

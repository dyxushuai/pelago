//! Single-owner QuePaxa replica event loop, ordered MVCC/Watch applier, isolated WAL writer,
//! and off-loop snapshot worker thread.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use pelago_mvcc::{Command, CompactReq, Store};
use pelago_watch::WatchHub;
use quepaxa::{ProposalId, Replica, Slot, Timestamp};
use tokio::sync::{mpsc, watch};
use tracing::debug;

use crate::apply::PendingPersist;
use crate::auto_compactor::{AutoCompaction, AutoCompactor};
use crate::disk_writer::{DiskJob, run_disk_writer};
use crate::events::{DiskDone, Ev, PendingWrite, ReadTask, wire_cluster_id, wire_member_id};
use crate::fault::FaultState;
use crate::lease_schedule::LeaseSchedule;
use crate::membership::PendingReconfig;
use crate::peer_table::PeerTable;
use crate::snapshot_worker::{SnapJob, run_snapshot_worker};
use crate::transport::PeerFrame;
use crate::wal::{SnapshotStore, Wal, decode_node_snapshot};
use crate::{NodeError, NodeMetrics, StatusInfo};

pub(crate) struct RuntimeConfig {
    pub(crate) cluster_id: [u8; 16],
    pub(crate) id: u32,
    pub(crate) peer_urls: HashMap<u32, String>,
    pub(crate) client_urls: HashMap<u32, String>,
    pub(crate) snapshot_every: u64,
    pub(crate) progress_notify_interval: Duration,
    pub(crate) quota_backend_bytes: u64,
    pub(crate) auto_compaction: Option<AutoCompaction>,
}

pub(crate) struct ReplicaRuntime {
    pub(crate) cfg: RuntimeConfig,
    start: Instant,
    pub(crate) replica: Replica,
    pub(crate) store: Store,
    pub(crate) watch_hub: WatchHub,
    pub(crate) lease_schedule: LeaseSchedule,
    pub(crate) auto_compactor: AutoCompactor,
    pub(crate) peers: PeerTable,
    pub(crate) disk_tx: std_mpsc::Sender<DiskJob>,
    pub(crate) snap_tx: std_mpsc::Sender<SnapJob>,
    pub(crate) applied: u64,
    pub(crate) last_snapshot: u64,
    pub(crate) snapshotting: bool,
    pub(crate) has_snapshot: bool,
    pub(crate) fenced: bool,
    pub(crate) fenced_flag: Arc<AtomicBool>,
    pub(crate) nospace_alarm_pending: bool,
    pub(crate) pending_peer_snap: Option<u64>,
    pub(crate) pending_disk: Option<PendingPersist>,
    pub(crate) pending_writes: HashMap<ProposalId, PendingWrite>,
    pub(crate) pending_reads: HashMap<ProposalId, ReadTask>,
    pub(crate) pending_reconfig: Option<PendingReconfig>,
    pub(crate) last_reconfig_from: Option<u64>,
    pub(crate) learner_applied: HashMap<u32, (u64, Instant)>,
    pub(crate) last_learner_progress: (u64, Instant),
    last_progress_tick: Instant,
}

impl ReplicaRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        cfg: RuntimeConfig,
        replica: Replica,
        wal: Wal,
        snapshots: SnapshotStore,
        peers: PeerTable,
        disk_done_tx: mpsc::UnboundedSender<DiskDone>,
        fault: FaultState,
        fenced_flag: Arc<AtomicBool>,
    ) -> Result<(Self, thread::JoinHandle<()>, thread::JoinHandle<()>), NodeError> {
        let start = Instant::now();
        let loaded_snap = match snapshots.load().map_err(|e| NodeError::Storage(e.to_string()))? {
            Some(raw) => {
                let snap = decode_node_snapshot(&raw).map_err(NodeError::Storage)?;
                snapshots.mark_loaded(snap.through);
                Some(snap)
            }
            None => None,
        };

        let (store, applied, has_snapshot, snap_install) = match loaded_snap {
            Some(snap) => {
                let through = snap.through;
                let core = snap.core;
                (snap.store, through + 1, true, Some((through, core)))
            }
            None => {
                let store = crate::wal::load_bootstrap_store(wal.dir())
                    .map_err(NodeError::Storage)?
                    .unwrap_or_else(Store::new);
                (store, 0, false, None)
            }
        };

        let now_inst = Instant::now();
        let mut lease_schedule = LeaseSchedule::default();
        lease_schedule.seed(&store.list_leases(), now_inst);
        let auto_compactor = AutoCompactor::new(cfg.auto_compaction, now_inst, store.revision());
        peers.sync_from_meta(store.member_meta());

        let (disk_tx, disk_rx) = std_mpsc::channel();
        let (snap_tx, snap_rx) = std_mpsc::channel();
        let writer_peers = peers.clone();
        let snap_peers = peers.clone();
        let snap_done_tx = disk_done_tx.clone();
        let self_id = cfg.id;

        let writer_snaps = snapshots.clone();
        let writer_handle = thread::Builder::new()
            .name(format!("pelago-wal-{self_id}"))
            .spawn(move || {
                run_disk_writer(wal, writer_snaps, disk_rx, writer_peers, disk_done_tx, fault)
            })
            .map_err(|e| NodeError::Storage(format!("spawn wal writer thread: {e}")))?;

        let snap_handle = thread::Builder::new()
            .name(format!("pelago-snap-{self_id}"))
            .spawn(move || {
                run_snapshot_worker(self_id, snapshots, snap_rx, snap_peers, snap_done_tx)
            })
            .map_err(|e| NodeError::Storage(format!("spawn snapshot worker thread: {e}")))?;

        let mut rt = Self {
            cfg,
            start,
            replica,
            store,
            watch_hub: WatchHub::new(),
            lease_schedule,
            auto_compactor,
            peers,
            disk_tx,
            snap_tx,
            applied,
            last_snapshot: applied,
            snapshotting: false,
            has_snapshot,
            fenced: false,
            fenced_flag,
            nospace_alarm_pending: false,
            pending_peer_snap: None,
            pending_disk: None,
            pending_writes: HashMap::new(),
            pending_reads: HashMap::new(),
            pending_reconfig: None,
            last_reconfig_from: None,
            learner_applied: HashMap::new(),
            last_learner_progress: (0, now_inst),
            last_progress_tick: now_inst,
        };

        // Drain initial actions from `Replica::new` (e.g. incarnation persist) before
        // installing any recovered snapshot; commits below `rt.applied` are skipped.
        rt.drain_actions();
        rt.flush_pending_disk();
        if let Some((through, core)) = snap_install {
            let now = rt.now_ts();
            rt.replica
                .install_snapshot(now, Slot(through), core)
                .map_err(|e| NodeError::Consensus(e.to_string()))?;
            rt.sync_peer_table_after_reconfig(&[]);
            rt.drain_actions();
            rt.flush_pending_disk();
        }
        Ok((rt, writer_handle, snap_handle))
    }

    pub(crate) fn now_ts(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    fn node_role(&self, members: &[quepaxa::MemberView]) -> (u64, u64, bool, bool) {
        let member_id = wire_member_id(self.cfg.id);
        let is_learner = !self.replica.is_member();
        let leader_id = if self.fenced {
            0
        } else {
            members
                .first()
                .map_or(if is_learner { 0 } else { member_id }, |m| wire_member_id(m.id.0))
        };
        let is_leader = !self.fenced && !is_learner && member_id == leader_id;
        (member_id, leader_id, is_leader, is_learner)
    }

    pub(crate) fn stop_workers(&mut self) {
        self.flush_pending_disk();
        self.peers.shutdown_all();
        let _ = self.disk_tx.send(DiskJob::Stop);
        let _ = self.snap_tx.send(SnapJob::Stop);
    }

    pub(crate) async fn run(
        mut self,
        mut events_rx: mpsc::Receiver<Ev>,
        mut peer_rx: mpsc::Receiver<PeerFrame>,
        mut disk_done_rx: mpsc::UnboundedReceiver<DiskDone>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        self.drain_actions();
        self.flush_pending_disk();
        let mut disk_done_open = true;

        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            self.tick_timers();

            let sleep_dur = self.next_sleep_duration();
            let sleep = tokio::time::sleep(sleep_dur);
            tokio::pin!(sleep);

            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                done = async {
                    if disk_done_open {
                        disk_done_rx.recv().await
                    } else {
                        std::future::pending().await
                    }
                } => {
                    match done {
                        Some(done) => {
                            self.handle_disk_done(done);
                            while let Ok(more) = disk_done_rx.try_recv() {
                                self.handle_disk_done(more);
                            }
                            for _ in 0..256 {
                                match peer_rx.try_recv() {
                                    Ok(frame) => self.handle_event(Ev::Peer(frame)),
                                    Err(_) => break,
                                }
                            }
                            self.flush_pending_disk();
                        }
                        None => disk_done_open = false,
                    }
                }
                Some(frame) = peer_rx.recv() => {
                    self.handle_event(Ev::Peer(frame));
                    for _ in 0..256 {
                        match peer_rx.try_recv() {
                            Ok(frame) => self.handle_event(Ev::Peer(frame)),
                            Err(_) => break,
                        }
                    }
                    while let Ok(done) = disk_done_rx.try_recv() {
                        self.handle_disk_done(done);
                    }
                    for _ in 0..64 {
                        match events_rx.try_recv() {
                            Ok(Ev::Shutdown) => {
                                self.stop_workers();
                                return;
                            }
                            Ok(more) => self.handle_event(more),
                            Err(_) => break,
                        }
                    }
                    self.flush_pending_disk();
                }
                ev = events_rx.recv() => {
                    match ev {
                        Some(Ev::Shutdown) | None => break,
                        Some(ev) => {
                            self.handle_event(ev);
                            for _ in 0..256 {
                                match events_rx.try_recv() {
                                    Ok(Ev::Shutdown) => {
                                        self.stop_workers();
                                        return;
                                    }
                                    Ok(more) => self.handle_event(more),
                                    Err(_) => break,
                                }
                            }
                            while let Ok(done) = disk_done_rx.try_recv() {
                                self.handle_disk_done(done);
                            }
                            for _ in 0..256 {
                                match peer_rx.try_recv() {
                                    Ok(frame) => self.handle_event(Ev::Peer(frame)),
                                    Err(_) => break,
                                }
                            }
                            self.flush_pending_disk();
                        }
                    }
                }
                _ = &mut sleep => {}
            }
        }

        self.stop_workers();
    }

    fn next_sleep_duration(&self) -> Duration {
        let mut wait = Duration::from_millis(100);
        if let Some(Timestamp(t)) = self.replica.next_deadline() {
            let now_ns = self.now_ts().0;
            wait = wait.min(Duration::from_nanos(t.saturating_sub(now_ns)));
        }
        let now_inst = Instant::now();
        if let Some(lease_dl) = self.lease_schedule.next_deadline(now_inst) {
            wait = wait.min(lease_dl.saturating_duration_since(now_inst));
        }
        if let Some(compact_dl) = self.auto_compactor.next_deadline() {
            wait = wait.min(compact_dl.saturating_duration_since(now_inst));
        }
        let next_prog = self.last_progress_tick + self.cfg.progress_notify_interval;
        wait = wait.min(next_prog.saturating_duration_since(now_inst));
        wait
    }

    fn tick_timers(&mut self) {
        if self.fenced {
            return;
        }
        if self.replica.next_deadline().is_some_and(|t| t <= self.now_ts()) {
            let now = self.now_ts();
            if let Err(e) = self.replica.handle_timeout(now) {
                tracing::warn!("node {}: replica.handle_timeout failed: {e}", self.cfg.id);
            }
            self.drain_actions();
        }

        let now_inst = Instant::now();
        for (lease_id, expected_epoch) in self.lease_schedule.due_expirations(now_inst) {
            let cmd = Command::LeaseExpire { id: lease_id, expected_epoch };
            let now = self.now_ts();
            if let Err(e) = self.replica.propose(now, cmd.encode()) {
                debug!("node {}: deferring lease {lease_id} expiry: {e}", self.cfg.id);
                break;
            }
            self.drain_actions();
        }

        let can_propose = self.replica.is_member()
            && self.replica.members().first().is_some_and(|m| m.id.0 == self.cfg.id);
        if let Some(target_rev) = self.auto_compactor.tick(
            now_inst,
            self.store.revision(),
            self.store.compacted_revision(),
            can_propose,
        ) {
            let now = self.now_ts();
            match self
                .replica
                .propose(now, Command::Compact(CompactReq { revision: target_rev }).encode())
            {
                Ok(id) => {
                    self.pending_writes.insert(id, PendingWrite::AutoCompact);
                    self.drain_actions();
                }
                Err(e) => {
                    self.auto_compactor.on_finished();
                    debug!("node {}: deferring auto-compact to rev {target_rev}: {e}", self.cfg.id);
                }
            }
        }

        self.maybe_broadcast_learner_progress(false);

        if now_inst.saturating_duration_since(self.last_progress_tick)
            >= self.cfg.progress_notify_interval
        {
            self.last_progress_tick = now_inst;
            self.watch_hub.broadcast_progress(self.store.revision());
        }
        self.flush_pending_disk();
    }

    fn handle_event(&mut self, ev: Ev) {
        match ev {
            Ev::Peer(frame) => self.handle_peer_frame(frame),
            Ev::Propose { cmd, reply } => self.handle_propose(cmd, reply),
            Ev::Read { task, serializable } => match (&task, serializable, self.fenced) {
                (ReadTask::Alarms { .. }, _, true)
                | (ReadTask::Alarms { .. } | ReadTask::Members { .. }, true, _) => {
                    self.exec_read_task(task);
                }
                (_, true, true) => task.send_err(NodeError::Fenced),
                (_, true, false) => self.exec_read_task(task),
                (_, false, _) => self.start_read_barrier(task),
            },
            Ev::WatchCreate { stream_id, spec, sink, reply } => {
                if self.fenced {
                    WatchHub::send_stream_error(&sink, "replica is fenced after a storage failure");
                    let _ = reply.send(-1);
                } else {
                    let _ = reply.send(self.watch_hub.create(&self.store, stream_id, spec, sink));
                }
            }
            Ev::WatchCancel { stream_id, watch_id, reply } => {
                let _ =
                    reply.send(self.watch_hub.cancel(stream_id, watch_id, self.store.revision()));
            }
            Ev::WatchDropStream { stream_id } => self.watch_hub.drop_stream(stream_id),
            Ev::WatchProgress { stream_id, sink } => {
                if self.fenced {
                    WatchHub::send_stream_error(&sink, "replica is fenced after a storage failure");
                } else {
                    self.watch_hub.send_stream_progress(stream_id, &sink, self.store.revision());
                }
            }
            Ev::Status { reply } => {
                let members = self.replica.members();
                let (member_id, leader_id, _, is_learner) = self.node_role(&members);
                let _ = reply.send(StatusInfo {
                    cluster_id: wire_cluster_id(self.cfg.cluster_id),
                    member_id,
                    revision: self.store.revision(),
                    leader_id,
                    commit_index: self.replica.commit_index(),
                    applied_index: self.applied,
                    db_size_bytes: self.store.approx_size_bytes(),
                    fenced: self.fenced,
                    is_learner,
                });
            }
            Ev::Metrics { reply } => {
                let members = self.replica.members();
                let (member_id, leader_id, is_leader, is_learner) = self.node_role(&members);
                let _ = reply.send(NodeMetrics {
                    cluster_id: wire_cluster_id(self.cfg.cluster_id),
                    member_id,
                    leader_id,
                    is_leader,
                    is_learner,
                    fenced: self.fenced,
                    member_count: members.len(),
                    revision: self.store.revision(),
                    compacted_revision: self.store.compacted_revision(),
                    db_size_bytes: self.store.approx_size_bytes(),
                    quota_backend_bytes: self.cfg.quota_backend_bytes,
                    active_leases: self.store.lease_count(),
                    active_watches: self.watch_hub.len(),
                    active_alarms: self.current_alarms().len(),
                    nospace_alarm: self.store.has_nospace_alarm(),
                    pending_writes: self.pending_writes.len(),
                    pending_reads: self.pending_reads.len(),
                    commit_index: self.replica.commit_index(),
                    applied_index: self.applied,
                    consensus: self.replica.metrics().clone(),
                });
            }
            Ev::ExportSnapshot { reply } => {
                if self.fenced {
                    let _ = reply.send(Err(NodeError::Fenced));
                    return;
                }
                let _ = self.snap_tx.send(SnapJob::Export {
                    revision: self.store.revision(),
                    snapshot: self.store.snapshot_view(),
                    reply,
                });
            }
            Ev::MemberAdd { name, peer_urls, client_urls, is_learner, reply } => {
                self.handle_member_add(name, peer_urls, client_urls, is_learner, reply);
            }
            Ev::MemberPromote { wire_id, reply } => self.handle_member_promote(wire_id, reply),
            Ev::MemberRemove { wire_id, reply } => self.handle_member_remove(wire_id, reply),
            Ev::MemberUpdate { wire_id, peer_urls, client_urls, reply } => {
                self.handle_member_update(wire_id, peer_urls, client_urls, reply);
            }
            Ev::TriggerSnapshot { reply } => {
                if self.fenced {
                    let _ = reply.send(Err(NodeError::Fenced));
                    return;
                }
                if self.applied > 0
                    && self.applied == self.replica.emitted_index()
                    && !self.snapshotting
                {
                    self.schedule_snapshot();
                }
                let _ = reply.send(Ok(self.store.revision()));
            }
            Ev::Shutdown => {}
        }
    }
}

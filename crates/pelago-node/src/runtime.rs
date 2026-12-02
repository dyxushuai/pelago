//! Single-owner QuePaxa replica event loop, ordered MVCC/Watch applier, isolated WAL writer,
//! and off-loop snapshot worker thread.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use tokio::time::Instant;

use pelago_mvcc::{Command, CompactReq, Store};
use pelago_watch::WatchHub;
use quepaxa::{ProposalId, Replica, Slot, Timestamp};
use tokio::sync::{mpsc, watch};
use tracing::debug;

use crate::NodeError;
use crate::auto_compactor::{AutoCompaction, AutoCompactor};
use crate::disk_writer::{DiskJob, PendingPersist, run_disk_writer};
use crate::events::{DeferredWrite, Ev, PendingReconfig, PendingWrite, ReadTask, wire_member_id};
use crate::fault::FaultState;
use crate::lease_schedule::LeaseSchedule;
use crate::peer_table::PeerTable;
use crate::snapshot_worker::{SnapJob, run_snapshot_worker};
use crate::sync::{Arc, AtomicBool, DiskDoneRx, DiskDoneTx, JobSender, mpsc as sync_mpsc, thread};
use crate::transport::PeerFrame;
use crate::wal::{SnapStorage, WalStorage, decode_node_snapshot};

pub(crate) struct RuntimeConfig {
    pub(crate) cluster_id: [u8; 16],
    pub(crate) id: u32,
    pub(crate) peer_urls: HashMap<u32, String>,
    pub(crate) client_urls: HashMap<u32, String>,
    pub(crate) snapshot_every: u64,
    pub(crate) snapshot_wal_bytes: u64,
    pub(crate) snapshot_min_interval: Duration,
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
    pub(crate) disk_tx: JobSender<DiskJob>,
    pub(crate) snap_tx: JobSender<SnapJob>,
    pub(crate) applied: u64,
    pub(crate) last_snapshot: u64,
    pub(crate) revs_since_snapshot: u64,
    pub(crate) wal_bytes_since_snapshot: u64,
    pub(crate) last_snapshot_at: Instant,
    pub(crate) snapshotting: bool,
    pub(crate) has_snapshot: bool,
    pub(crate) fenced: bool,
    pub(crate) fenced_flag: Arc<AtomicBool>,
    pub(crate) nospace_alarm_pending: bool,
    pub(crate) pending_peer_snap: Option<u64>,
    pub(crate) peer_snap_persist: Option<quepaxa::PersistId>,
    pub(crate) pending_disk: Option<PendingPersist>,
    pub(crate) pending_writes: BTreeMap<ProposalId, PendingWrite>,
    pub(crate) deferred_writes: Vec<DeferredWrite>,
    pub(crate) pending_reads: BTreeMap<ProposalId, ReadTask>,
    pub(crate) deferred_reads: Vec<ReadTask>,
    pub(crate) pending_reconfig: Option<PendingReconfig>,
    pub(crate) last_reconfig_from: Option<u64>,
    pub(crate) learner_applied: HashMap<u32, (u64, Instant)>,
    pub(crate) last_learner_progress: (u64, Instant),
    last_progress_tick: Instant,
}

impl ReplicaRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_core<W: WalStorage, S: SnapStorage>(
        cfg: RuntimeConfig,
        replica: Replica,
        wal: &W,
        snapshots: &S,
        peers: PeerTable,
        disk_tx: JobSender<DiskJob>,
        snap_tx: JobSender<SnapJob>,
        fenced_flag: Arc<AtomicBool>,
    ) -> Result<Self, NodeError> {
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
                let store = wal
                    .load_bootstrap_store()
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
            revs_since_snapshot: 0,
            wal_bytes_since_snapshot: 0,
            last_snapshot_at: now_inst,
            snapshotting: false,
            has_snapshot,
            fenced: false,
            fenced_flag,
            nospace_alarm_pending: false,
            pending_peer_snap: None,
            peer_snap_persist: None,
            pending_disk: None,
            pending_writes: BTreeMap::new(),
            deferred_writes: Vec::new(),
            pending_reads: BTreeMap::new(),
            deferred_reads: Vec::new(),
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
        Ok(rt)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_storage<W: WalStorage + Send + 'static, S: SnapStorage + Send + 'static>(
        cfg: RuntimeConfig,
        replica: Replica,
        wal: W,
        snapshots: S,
        peers: PeerTable,
        (disk_tx, disk_rx): (JobSender<DiskJob>, sync_mpsc::Receiver<DiskJob>),
        (snap_tx, snap_rx): (JobSender<SnapJob>, sync_mpsc::Receiver<SnapJob>),
        disk_done_tx: DiskDoneTx,
        fault: FaultState,
        fenced_flag: Arc<AtomicBool>,
    ) -> Result<(Self, thread::JoinHandle<()>, thread::JoinHandle<()>), NodeError> {
        let self_id = cfg.id;
        let rt = Self::build_core(
            cfg,
            replica,
            &wal,
            &snapshots,
            peers.clone(),
            disk_tx,
            snap_tx.clone(),
            fenced_flag,
        )?;

        let writer_peers = peers.clone();
        let snap_peers = peers;
        let snap_done_tx = disk_done_tx.clone();
        let writer_snaps = snapshots.clone();

        let writer_handle = thread::Builder::new()
            .name(format!("pelago-wal-{self_id}"))
            .spawn(move || {
                run_disk_writer(
                    wal,
                    writer_snaps,
                    disk_rx,
                    snap_tx,
                    writer_peers,
                    disk_done_tx,
                    fault,
                )
            })
            .map_err(|e| NodeError::Storage(format!("spawn wal writer thread: {e}")))?;

        let snap_handle = thread::Builder::new()
            .name(format!("pelago-snap-{self_id}"))
            .spawn(move || {
                run_snapshot_worker(self_id, snapshots, snap_rx, snap_peers, snap_done_tx)
            })
            .map_err(|e| NodeError::Storage(format!("spawn snapshot worker thread: {e}")))?;

        Ok((rt, writer_handle, snap_handle))
    }

    pub(crate) fn now_ts(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    pub(crate) fn node_role(&self, members: &[quepaxa::MemberView]) -> (u64, u64, bool, bool) {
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
        mut disk_done_rx: DiskDoneRx,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        self.drain_actions();
        self.flush_pending_disk();
        let mut disk_done_open = true;
        let sleep = tokio::time::sleep(Duration::from_millis(100));
        tokio::pin!(sleep);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            self.tick_timers();

            let sleep_dur = self.next_sleep_duration();
            sleep.as_mut().reset(tokio::time::Instant::now() + sleep_dur);

            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                done = async {
                    if disk_done_open { disk_done_rx.recv().await } else { std::future::pending().await }
                } => {
                    match done {
                        Some(done) => {
                            self.handle_disk_done(done);
                            self.drain_disk_done(&mut disk_done_rx);
                            self.drain_peers(&mut peer_rx, 256);
                            self.flush_pending_disk();
                        }
                        None => disk_done_open = false,
                    }
                }
                Some(frame) = peer_rx.recv() => {
                    self.handle_event(Ev::Peer(frame));
                    self.drain_peers(&mut peer_rx, 256);
                    self.drain_disk_done(&mut disk_done_rx);
                    if self.drain_events(&mut events_rx, 64) {
                        return;
                    }
                    self.flush_pending_disk();
                }
                ev = events_rx.recv() => {
                    match ev {
                        Some(Ev::Shutdown) | None => break,
                        Some(ev) => {
                            self.handle_event(ev);
                            if self.drain_events(&mut events_rx, 256) {
                                return;
                            }
                            self.drain_disk_done(&mut disk_done_rx);
                            self.drain_peers(&mut peer_rx, 256);
                            self.flush_pending_disk();
                        }
                    }
                }
                _ = &mut sleep => {}
            }
        }

        self.stop_workers();
    }

    fn drain_disk_done(&mut self, disk_done_rx: &mut DiskDoneRx) {
        while let Ok(done) = disk_done_rx.try_recv() {
            self.handle_disk_done(done);
        }
    }

    fn drain_peers(&mut self, peer_rx: &mut mpsc::Receiver<PeerFrame>, limit: usize) {
        for _ in 0..limit {
            let Ok(frame) = peer_rx.try_recv() else { break };
            self.handle_event(Ev::Peer(frame));
        }
    }

    fn drain_events(&mut self, events_rx: &mut mpsc::Receiver<Ev>, limit: usize) -> bool {
        for _ in 0..limit {
            match events_rx.try_recv() {
                Ok(Ev::Shutdown) => {
                    self.stop_workers();
                    return true;
                }
                Ok(more) => self.handle_event(more),
                Err(_) => break,
            }
        }
        false
    }

    pub(crate) fn next_sleep_duration(&self) -> Duration {
        if self.fenced {
            return Duration::from_millis(100);
        }
        if self.store.has_pending_compaction() {
            return Duration::ZERO;
        }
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
        if self.snapshot_eligible() {
            let floor_dl = self.last_snapshot_at + self.effective_snapshot_min_interval();
            wait = wait.min(floor_dl.saturating_duration_since(now_inst));
        }
        wait
    }

    fn tick_timers(&mut self) {
        if self.fenced {
            return;
        }
        self.step_background_compaction();
        self.maybe_schedule_snapshot();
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

    pub(crate) fn handle_event(&mut self, ev: Ev) {
        match ev {
            Ev::Peer(frame) => self.handle_peer_frame(frame),
            Ev::Propose { cmd, reply } => self.handle_propose(cmd, reply),
            Ev::Read { task, serializable } => match (&task, serializable, self.fenced) {
                (ReadTask::Alarms { .. }, _, true) => self.exec_read_task(task),
                (_, _, true) => task.send_err(NodeError::Fenced),
                (_, true, false) if self.peer_snap_persist.is_some() => {
                    self.deferred_reads.push(task);
                }
                (_, true, false) => self.exec_read_task(task),
                (_, false, false) => self.start_read_barrier(task),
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
            Ev::Metrics { reply } => {
                let _ = reply.send(self.collect_metrics());
            }
            Ev::ExportSnapshot { reply } => {
                if self.fenced {
                    let _ = reply.send(Err(NodeError::Fenced));
                    return;
                }
                self.flush_compaction_to_worker();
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
                self.flush_compaction_to_worker();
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

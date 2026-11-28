//! Single-owner QuePaxa replica event loop, ordered MVCC/Watch applier, and WAL writer thread.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use pelago_mvcc::{Command, Store};
use pelago_watch::WatchHub;
use quepaxa::{Input, OutboundClass, ProposalId, Replica, Slot, Timestamp};
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use crate::apply::PendingPersist;
use crate::disk_writer::{DiskJob, run_disk_writer};
use crate::events::{
    DiskDone, Ev, PendingWrite, ReadTask, map_quepaxa_err, wire_cluster_id, wire_member_id,
};
use crate::fault::FaultState;
use crate::lease_schedule::LeaseSchedule;
use crate::membership::PendingReconfig;
use crate::peer_table::PeerTable;
use crate::transport::PeerFrame;
use crate::wal::{SnapshotStore, Wal, decode_node_snapshot};
use crate::{NodeError, StatusInfo};

pub(crate) struct RuntimeConfig {
    pub(crate) cluster_id: [u8; 16],
    pub(crate) id: u32,
    pub(crate) peer_urls: HashMap<u32, String>,
    pub(crate) client_urls: HashMap<u32, String>,
    pub(crate) snapshot_every: u64,
    pub(crate) progress_notify_interval: Duration,
}

pub(crate) struct ReplicaRuntime {
    pub(crate) cfg: RuntimeConfig,
    start: Instant,
    pub(crate) replica: Replica,
    pub(crate) store: Store,
    pub(crate) watch_hub: WatchHub,
    pub(crate) lease_schedule: LeaseSchedule,
    pub(crate) peers: PeerTable,
    pub(crate) disk_tx: std_mpsc::Sender<DiskJob>,
    pub(crate) applied: u64,
    pub(crate) last_snapshot: u64,
    pub(crate) snapshotting: bool,
    pub(crate) fenced: bool,
    pub(crate) fenced_flag: Arc<AtomicBool>,
    pub(crate) pending_peer_snap: Option<u64>,
    pub(crate) own_snapshot: Option<(u64, Bytes)>,
    pub(crate) pending_disk: Option<PendingPersist>,
    pub(crate) pending_writes: HashMap<ProposalId, PendingWrite>,
    pub(crate) pending_reads: HashMap<ProposalId, ReadTask>,
    pub(crate) pending_reconfig: Option<PendingReconfig>,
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
    ) -> Result<(Self, thread::JoinHandle<()>), NodeError> {
        let start = Instant::now();
        let loaded_snap = match snapshots.load().map_err(|e| NodeError::Storage(e.to_string()))? {
            Some(raw) => {
                let snap = decode_node_snapshot(&raw).map_err(NodeError::Storage)?;
                snapshots.mark_loaded(snap.through);
                Some((snap, raw))
            }
            None => None,
        };

        let (store, applied, own_snapshot, snap_install) = match loaded_snap {
            Some((snap, raw)) => {
                let through = snap.through;
                let core = snap.core;
                (snap.store, through + 1, Some((through, raw)), Some((through, core)))
            }
            None => {
                let store = crate::wal::load_bootstrap_store(wal.dir())
                    .map_err(NodeError::Storage)?
                    .unwrap_or_else(Store::new);
                (store, 0, None, None)
            }
        };

        let mut lease_schedule = LeaseSchedule::default();
        lease_schedule.seed(&store.list_leases(), Instant::now());
        peers.sync_from_meta(store.member_meta());

        let (disk_tx, disk_rx) = std_mpsc::channel();
        let writer_peers = peers.clone();
        let writer_handle = thread::Builder::new()
            .name(format!("pelago-wal-{}", cfg.id))
            .spawn(move || {
                run_disk_writer(wal, snapshots, disk_rx, writer_peers, disk_done_tx, fault)
            })
            .map_err(|e| NodeError::Storage(format!("spawn writer thread: {e}")))?;

        let mut rt = Self {
            cfg,
            start,
            replica,
            store,
            watch_hub: WatchHub::new(),
            lease_schedule,
            peers,
            disk_tx,
            applied,
            last_snapshot: applied,
            snapshotting: false,
            fenced: false,
            fenced_flag,
            pending_peer_snap: None,
            own_snapshot,
            pending_disk: None,
            pending_writes: HashMap::new(),
            pending_reads: HashMap::new(),
            pending_reconfig: None,
            last_progress_tick: Instant::now(),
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
            rt.drain_actions();
            rt.flush_pending_disk();
        }
        Ok((rt, writer_handle))
    }

    pub(crate) fn now_ts(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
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
        // `disk_writer` exits after surfacing a storage failure (`ok == false`), which drops the
        // sole `disk_done_tx`. Keep the event loop running while fenced so alarms/status queries
        // continue to succeed.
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
                                self.flush_pending_disk();
                                self.peers.shutdown_all();
                                let _ = self.disk_tx.send(DiskJob::Stop);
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
                                        self.flush_pending_disk();
                                        self.peers.shutdown_all();
                                        let _ = self.disk_tx.send(DiskJob::Stop);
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

        self.flush_pending_disk();
        self.peers.shutdown_all();
        let _ = self.disk_tx.send(DiskJob::Stop);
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
            let _ = self.replica.handle_timeout(now);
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
            Ev::Peer(PeerFrame::Consensus(bytes)) => {
                if self.fenced {
                    return;
                }
                let now = self.now_ts();
                let _ = self.replica.handle(now, Input::Message(bytes));
                self.drain_actions();
            }
            Ev::Peer(PeerFrame::SnapshotRequest { from }) => {
                if self.fenced {
                    return;
                }
                if let Some((_, ref data)) = self.own_snapshot {
                    self.peers.send_frame(
                        from,
                        PeerFrame::SnapshotResponse { from: self.cfg.id, data: data.clone() },
                        OutboundClass::Bulk,
                    );
                }
            }
            Ev::Peer(PeerFrame::SnapshotResponse { data, .. }) => {
                if self.fenced {
                    return;
                }
                match decode_node_snapshot(&data) {
                    Ok(snap) => {
                        if snap.through + 1 > self.applied
                            && self.pending_peer_snap.is_none_or(|t| snap.through > t)
                        {
                            self.pending_peer_snap = Some(snap.through);
                            // Durably persist snapshot.bin BEFORE calling `Replica::install_snapshot`
                            // so the checkpoint WAL truncation never outruns snapshot durability.
                            self.flush_pending_disk();
                            let _ = self.disk_tx.send(DiskJob::SavePeerSnapshot {
                                snap: Box::new(snap),
                                bytes: data,
                            });
                        }
                    }
                    Err(e) => warn!("node {}: ignoring invalid peer snapshot: {e}", self.cfg.id),
                }
            }
            Ev::Propose { cmd, reply } => {
                let now = self.now_ts();
                match self.replica.propose(now, cmd.encode()) {
                    Ok(id) => {
                        self.pending_writes.insert(id, PendingWrite::Command(reply));
                        self.drain_actions();
                    }
                    Err(e) => {
                        let _ = reply.send(Err(map_quepaxa_err(e)));
                    }
                }
            }
            Ev::Read { req, serializable, reply } => {
                if serializable {
                    if self.fenced {
                        let _ = reply.send(Err(NodeError::Fenced));
                    } else {
                        let _ = reply.send(self.store.range(&req).map_err(NodeError::Mvcc));
                    }
                } else {
                    self.start_read_barrier(ReadTask::Range { req, reply });
                }
            }
            Ev::LeaseTtl { id, include_keys, reply } => {
                self.start_read_barrier(ReadTask::LeaseTtl { id, include_keys, reply });
            }
            Ev::LeaseList { reply } => {
                self.start_read_barrier(ReadTask::LeaseList { reply });
            }
            Ev::WatchCreate { stream_id, spec, sink, reply } => {
                if self.fenced {
                    WatchHub::send_stream_error(&sink, "replica is fenced after a storage failure");
                    let _ = reply.send(-1);
                } else {
                    let wid = self.watch_hub.create(&self.store, stream_id, spec, sink);
                    let _ = reply.send(wid);
                }
            }
            Ev::WatchCancel { stream_id, watch_id, reply } => {
                let ok = self.watch_hub.cancel(stream_id, watch_id, self.store.revision());
                let _ = reply.send(ok);
            }
            Ev::WatchDropStream { stream_id } => {
                self.watch_hub.drop_stream(stream_id);
            }
            Ev::WatchProgress { stream_id, sink } => {
                if self.fenced {
                    WatchHub::send_stream_error(&sink, "replica is fenced after a storage failure");
                } else {
                    self.watch_hub.send_stream_progress(stream_id, &sink, self.store.revision());
                }
            }
            Ev::Status { reply } => {
                let members = self.replica.members();
                let leader_id = if self.fenced {
                    0
                } else {
                    wire_member_id(members.first().map_or(self.cfg.id, |m| m.id.0))
                };
                let _ = reply.send(StatusInfo {
                    cluster_id: wire_cluster_id(self.cfg.cluster_id),
                    member_id: wire_member_id(self.cfg.id),
                    revision: self.store.revision(),
                    leader_id,
                    commit_index: self.replica.commit_index(),
                    applied_index: self.applied,
                    db_size_bytes: self.store.approx_size_bytes(),
                    fenced: self.fenced,
                });
            }
            Ev::Alarms { linearizable, reply } => {
                if self.fenced || !linearizable {
                    let _ = reply.send(Ok((self.store.revision(), self.current_alarms())));
                } else {
                    self.start_read_barrier(ReadTask::Alarms { reply });
                }
            }
            Ev::ExportSnapshot { reply } => {
                if self.fenced {
                    let _ = reply.send(Err(NodeError::Fenced));
                    return;
                }
                let bytes = pelago_mvcc::encode_snapshot(&self.store);
                let _ = reply.send(Ok((self.store.revision(), bytes)));
            }
            Ev::Members { linearizable, reply } => {
                if linearizable {
                    self.start_read_barrier(ReadTask::Members { reply });
                } else {
                    let _ = reply.send(Ok((self.store.revision(), self.build_member_list())));
                }
            }
            Ev::MemberAdd { name, peer_urls, client_urls, reply } => {
                self.handle_member_add(name, peer_urls, client_urls, reply);
            }
            Ev::MemberRemove { wire_id, reply } => {
                self.handle_member_remove(wire_id, reply);
            }
            Ev::MemberUpdate { wire_id, peer_urls, client_urls, reply } => {
                self.handle_member_update(wire_id, peer_urls, client_urls, reply);
            }
            Ev::HashKv { revision, reply } => {
                self.start_read_barrier(ReadTask::HashKv { revision, reply });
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

//! Single-owner QuePaxa replica event loop, ordered MVCC/Watch applier, and WAL writer thread.

use std::collections::HashMap;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, Store};
use pelago_watch::WatchHub;
use quepaxa::{Action, DropReason, Input, OutboundClass, ProposalId, Replica, Slot, Timestamp};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, warn};

use crate::disk_writer::{DiskJob, run_disk_writer};
use crate::events::{Ev, ReadTask};
use crate::lease_schedule::LeaseSchedule;
use crate::transport::{PeerFrame, PeerLink};
use crate::wal::{SnapshotStore, Wal, decode_node_snapshot, encode_node_snapshot};
use crate::{LeaseTtlReply, MemberInfo, NodeError, StatusInfo};

pub(crate) struct RuntimeConfig {
    pub(crate) cluster_id: [u8; 16],
    pub(crate) id: u32,
    pub(crate) peer_urls: HashMap<u32, String>,
    pub(crate) client_urls: HashMap<u32, String>,
    pub(crate) snapshot_every: u64,
    pub(crate) progress_notify_interval: Duration,
}

pub(crate) struct ReplicaRuntime {
    cfg: RuntimeConfig,
    start: Instant,
    replica: Replica,
    store: Store,
    watch_hub: WatchHub,
    lease_schedule: LeaseSchedule,
    peers: HashMap<u32, PeerLink>,
    disk_tx: std_mpsc::Sender<DiskJob>,
    applied: u64,
    last_snapshot: u64,
    snapshotting: bool,
    own_snapshot: Option<(u64, Bytes)>,
    pending_writes: HashMap<ProposalId, oneshot::Sender<Result<Applied, NodeError>>>,
    pending_reads: HashMap<ProposalId, ReadTask>,
    last_progress_tick: Instant,
}

impl ReplicaRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        cfg: RuntimeConfig,
        replica: Replica,
        wal: Wal,
        snapshots: SnapshotStore,
        peers: HashMap<u32, PeerLink>,
        events_tx: mpsc::Sender<Ev>,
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
            None => (Store::new(), 0, None, None),
        };

        let mut lease_schedule = LeaseSchedule::default();
        lease_schedule.seed(&store.list_leases(), Instant::now());

        let (disk_tx, disk_rx) = std_mpsc::channel();
        let writer_peers = peers.clone();
        let writer_events = events_tx;
        let writer_handle = thread::Builder::new()
            .name(format!("pelago-wal-{}", cfg.id))
            .spawn(move || run_disk_writer(wal, snapshots, disk_rx, writer_peers, writer_events))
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
            own_snapshot,
            pending_writes: HashMap::new(),
            pending_reads: HashMap::new(),
            last_progress_tick: Instant::now(),
        };

        // Drain initial actions from `Replica::new` (e.g. incarnation persist) before
        // installing any recovered snapshot; commits below `rt.applied` are skipped.
        rt.drain_actions();
        if let Some((through, core)) = snap_install {
            let now = rt.now_ts();
            rt.replica
                .install_snapshot(now, Slot(through), core)
                .map_err(|e| NodeError::Consensus(e.to_string()))?;
            rt.drain_actions();
        }
        Ok((rt, writer_handle))
    }

    fn now_ts(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_nanos() as u64)
    }

    pub(crate) async fn run(
        mut self,
        mut events_rx: mpsc::Receiver<Ev>,
        mut peer_rx: mpsc::Receiver<PeerFrame>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        self.drain_actions();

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
                ev = events_rx.recv() => {
                    match ev {
                        Some(Ev::Shutdown) | None => break,
                        Some(ev) => {
                            self.handle_event(ev);
                            for _ in 0..256 {
                                match events_rx.try_recv() {
                                    Ok(Ev::Shutdown) => {
                                        let _ = self.disk_tx.send(DiskJob::Stop);
                                        return;
                                    }
                                    Ok(more) => self.handle_event(more),
                                    Err(_) => break,
                                }
                            }
                        }
                    }
                }
                frame = peer_rx.recv() => {
                    if let Some(frame) = frame {
                        self.handle_event(Ev::Peer(frame));
                        for _ in 0..256 {
                            match peer_rx.try_recv() {
                                Ok(more) => self.handle_event(Ev::Peer(more)),
                                Err(_) => break,
                            }
                        }
                    }
                }
                _ = &mut sleep => {}
            }
        }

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
    }

    fn handle_event(&mut self, ev: Ev) {
        match ev {
            Ev::Peer(PeerFrame::Consensus(bytes)) => {
                let now = self.now_ts();
                let _ = self.replica.handle(now, Input::Message(bytes));
                self.drain_actions();
            }
            Ev::Peer(PeerFrame::SnapshotRequest { from }) => {
                if let Some((_, ref data)) = self.own_snapshot
                    && let Some(link) = self.peers.get(&from)
                {
                    link.send_frame(
                        PeerFrame::SnapshotResponse { from: self.cfg.id, data: data.clone() },
                        OutboundClass::Bulk,
                    );
                }
            }
            Ev::Peer(PeerFrame::SnapshotResponse { data, .. }) => {
                match decode_node_snapshot(&data) {
                    Ok(snap) => {
                        if snap.through + 1 > self.applied {
                            let now = self.now_ts();
                            if self
                                .replica
                                .install_snapshot(now, Slot(snap.through), snap.core.clone())
                                .is_ok()
                            {
                                self.store = snap.store;
                                self.lease_schedule.seed(&self.store.list_leases(), Instant::now());
                                self.applied = snap.through + 1;
                                self.last_snapshot = self.applied;
                                self.own_snapshot = Some((snap.through, data.clone()));
                                let _ = self.disk_tx.send(DiskJob::SaveSnapshot {
                                    through: snap.through,
                                    core: snap.core,
                                    bytes: data,
                                });
                                self.drain_actions();
                            }
                        }
                    }
                    Err(e) => warn!("node {}: ignoring invalid peer snapshot: {e}", self.cfg.id),
                }
            }
            Ev::Persisted { id, ok } => {
                let now = self.now_ts();
                let input = if ok { Input::Persisted(id) } else { Input::StorageFailed(id) };
                let _ = self.replica.handle(now, input);
                self.drain_actions();
            }
            Ev::SnapshotSaved { through, core, bytes } => {
                self.snapshotting = false;
                self.own_snapshot = Some((through, bytes));
                let now = self.now_ts();
                if let Err(e) = self.replica.compact(now, Slot(through), core) {
                    warn!("node {}: replica.compact failed: {e}", self.cfg.id);
                }
                self.drain_actions();
            }
            Ev::Propose { cmd, reply } => {
                let now = self.now_ts();
                match self.replica.propose(now, cmd.encode()) {
                    Ok(id) => {
                        self.pending_writes.insert(id, reply);
                        self.drain_actions();
                    }
                    Err(e) => {
                        let _ = reply.send(Err(map_quepaxa_err(e)));
                    }
                }
            }
            Ev::Read { req, serializable, reply } => {
                if serializable {
                    let _ = reply.send(self.store.range(&req).map_err(NodeError::Mvcc));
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
            Ev::WatchCreate { spec, tx, reply } => {
                let wid = self.watch_hub.create(&self.store, spec, tx);
                let _ = reply.send(wid);
            }
            Ev::WatchCancel { watch_id, reply } => {
                let ok = self.watch_hub.cancel(watch_id, self.store.revision());
                let _ = reply.send(ok);
            }
            Ev::WatchDrop { watch_ids } => {
                self.watch_hub.drop_watchers(&watch_ids);
            }
            Ev::WatchProgress { watch_ids } => {
                self.watch_hub.send_progress(&watch_ids, self.store.revision());
            }
            Ev::Status { reply } => {
                let members = self.replica.members();
                let leader_id = members.first().map_or(self.cfg.id, |m| m.id.0);
                let _ = reply.send(StatusInfo {
                    cluster_id: cluster_id_u64(self.cfg.cluster_id),
                    member_id: u64::from(self.cfg.id),
                    revision: self.store.revision(),
                    leader_id: u64::from(leader_id),
                    commit_index: self.replica.commit_index(),
                    applied_index: self.applied,
                    db_size_bytes: self.store.approx_size_bytes(),
                });
            }
            Ev::Members { reply } => {
                let list = self
                    .replica
                    .members()
                    .into_iter()
                    .map(|m| MemberInfo {
                        id: u64::from(m.id.0),
                        name: format!("node-{}", m.id.0),
                        peer_urls: self.cfg.peer_urls.get(&m.id.0).cloned().into_iter().collect(),
                        client_urls: self
                            .cfg
                            .client_urls
                            .get(&m.id.0)
                            .cloned()
                            .into_iter()
                            .collect(),
                    })
                    .collect();
                let _ = reply.send(list);
            }
            Ev::TriggerSnapshot { reply } => {
                if self.applied > 0 && !self.snapshotting {
                    self.schedule_snapshot();
                }
                let _ = reply.send(Ok(self.store.revision()));
            }
            Ev::Shutdown => {}
        }
    }

    fn start_read_barrier(&mut self, task: ReadTask) {
        let now = self.now_ts();
        match self.replica.read_barrier(now) {
            Ok(id) => {
                self.pending_reads.insert(id, task);
                self.drain_actions();
            }
            Err(e) => {
                let err = map_quepaxa_err(e);
                match task {
                    ReadTask::Range { reply, .. } => {
                        let _ = reply.send(Err(err));
                    }
                    ReadTask::LeaseTtl { reply, .. } => {
                        let _ = reply.send(Err(err));
                    }
                    ReadTask::LeaseList { reply } => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
        }
    }

    fn drain_actions(&mut self) {
        let mut actions = Vec::new();
        self.replica.poll_actions(&mut actions);
        let me = self.replica.id();
        let inc = self.replica.incarnation();

        for action in actions {
            match action {
                Action::Send(outbound) => {
                    if let Some(link) = self.peers.get(&outbound.to.0) {
                        link.send_outbound(outbound);
                    }
                }
                Action::Persist { id, records, then, replace } => {
                    let _ = self.disk_tx.send(DiskJob::Persist { id, records, then, replace });
                }
                Action::Commit { slot, entries } => {
                    if slot.0 < self.applied {
                        continue;
                    }
                    self.applied = slot.0 + 1;
                    let now_inst = Instant::now();
                    for entry in entries {
                        let res = match Command::decode(&entry.payload) {
                            Ok(cmd) => match self.store.apply(&cmd) {
                                Ok(applied) => {
                                    self.watch_hub.on_commit(applied.revision, &applied.events);
                                    if let Some(cr) = applied.compacted_rev {
                                        self.watch_hub.on_compact(applied.revision, cr);
                                    }
                                    if let Some(lc) = applied.lease_change {
                                        self.lease_schedule.on_change(lc, now_inst);
                                    }
                                    Ok(applied)
                                }
                                Err(e) => Err(NodeError::Mvcc(e)),
                            },
                            Err(e) => Err(NodeError::Mvcc(e)),
                        };
                        if entry.origin == me
                            && entry.incarnation == inc
                            && let Some(tx) = self.pending_writes.remove(&entry.id)
                        {
                            let _ = tx.send(res);
                        }
                    }
                    if !self.snapshotting
                        && self.cfg.snapshot_every > 0
                        && self.applied >= self.last_snapshot + self.cfg.snapshot_every
                    {
                        self.schedule_snapshot();
                    }
                }
                Action::Committed { id, .. } => {
                    // Already answered during `Action::Commit` unless resolved via snapshot install.
                    if let Some(tx) = self.pending_writes.remove(&id) {
                        let _ = tx.send(Err(NodeError::UnknownOutcome));
                    }
                }
                Action::ReadReady { id, .. } => {
                    if let Some(task) = self.pending_reads.remove(&id) {
                        self.exec_read_task(task);
                    }
                }
                Action::SnapshotNeeded { peer, .. } => {
                    if let Some(link) = self.peers.get(&peer.0) {
                        link.send_frame(
                            PeerFrame::SnapshotRequest { from: self.cfg.id },
                            OutboundClass::Control,
                        );
                    }
                }
                Action::Dropped { id, reason } => {
                    let err = map_drop_reason(reason);
                    if let Some(tx) = self.pending_writes.remove(&id) {
                        let _ = tx.send(Err(err.clone()));
                    }
                    if let Some(task) = self.pending_reads.remove(&id) {
                        match task {
                            ReadTask::Range { reply, .. } => {
                                let _ = reply.send(Err(err));
                            }
                            ReadTask::LeaseTtl { reply, .. } => {
                                let _ = reply.send(Err(err));
                            }
                            ReadTask::LeaseList { reply } => {
                                let _ = reply.send(Err(err));
                            }
                        }
                    }
                }
                Action::Reconfigured { epoch, from, members } => {
                    debug!("node {}: epoch {epoch} at slot {}: {members:?}", self.cfg.id, from.0);
                }
                Action::Retired { epoch } => {
                    warn!("node {}: retired at epoch {epoch}", self.cfg.id);
                }
                _ => {}
            }
        }
    }

    fn exec_read_task(&self, task: ReadTask) {
        match task {
            ReadTask::Range { req, reply } => {
                let _ = reply.send(self.store.range(&req).map_err(NodeError::Mvcc));
            }
            ReadTask::LeaseTtl { id, include_keys, reply } => {
                let revision = self.store.revision();
                let now = Instant::now();
                let out = match self.store.lease_info(id, include_keys) {
                    Some(info) => {
                        let remaining_ttl_secs = self
                            .lease_schedule
                            .remaining_ttl_secs(id, now)
                            .unwrap_or(info.ttl_secs);
                        LeaseTtlReply { revision, info: Some(info), remaining_ttl_secs }
                    }
                    None => LeaseTtlReply { revision, info: None, remaining_ttl_secs: -1 },
                };
                let _ = reply.send(Ok(out));
            }
            ReadTask::LeaseList { reply } => {
                let rev = self.store.revision();
                let _ = reply.send(Ok((rev, self.store.list_leases())));
            }
        }
    }

    fn schedule_snapshot(&mut self) {
        let through = self.applied - 1;
        let core = self.replica.core_state();
        let bytes = encode_node_snapshot(through, &core, &self.store);
        self.last_snapshot = self.applied;
        self.snapshotting = true;
        let _ = self.disk_tx.send(DiskJob::SaveSnapshot { through, core, bytes });
    }
}

pub(crate) fn cluster_id_u64(id: [u8; 16]) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&id[..8]);
    u64::from_le_bytes(b)
}

fn map_quepaxa_err(e: quepaxa::Error) -> NodeError {
    match e {
        quepaxa::Error::Busy => NodeError::Busy,
        quepaxa::Error::PayloadTooLarge => NodeError::PayloadTooLarge,
        quepaxa::Error::Fenced => NodeError::Fenced,
        other => NodeError::Consensus(other.to_string()),
    }
}

fn map_drop_reason(reason: DropReason) -> NodeError {
    match reason {
        DropReason::Fenced => NodeError::Fenced,
        _ => NodeError::UnknownOutcome,
    }
}

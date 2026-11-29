//! Consensus action draining, deterministic MVCC/Watch apply, reads, quota checks, and
//! off-loop local snapshotting.

use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use pelago_mvcc::{Command, Reply};
use quepaxa::{Action, Input, Outbound, OutboundClass, PersistId};
use tracing::{debug, warn};

use crate::disk_writer::DiskJob;
use crate::events::{
    DiskDone, PendingWrite, ReadTask, map_drop_reason, map_quepaxa_err, wire_member_id,
};
use crate::runtime::ReplicaRuntime;
use crate::snapshot_worker::SnapJob;
use crate::transport::PeerFrame;
use crate::{LeaseTtlReply, NodeError};

pub(crate) struct PendingPersist {
    pub(crate) id: PersistId,
    pub(crate) records: Vec<Bytes>,
    pub(crate) then: Vec<Outbound>,
}

impl ReplicaRuntime {
    pub(crate) fn queue_persist(
        &mut self,
        id: PersistId,
        records: Vec<Bytes>,
        then: Vec<Outbound>,
        replace: bool,
    ) {
        if replace {
            self.flush_pending_disk();
            let _ = self.disk_tx.send(DiskJob::Persist { id, records, then, replace: true });
            return;
        }
        if let Some(pending) = &mut self.pending_disk {
            pending.id = id;
            pending.records.extend(records);
            pending.then.extend(then);
        } else {
            self.pending_disk = Some(PendingPersist { id, records, then });
        }
    }

    pub(crate) fn flush_pending_disk(&mut self) {
        if let Some(PendingPersist { id, records, then }) = self.pending_disk.take() {
            let _ = self.disk_tx.send(DiskJob::Persist { id, records, then, replace: false });
        }
    }

    fn fence_local(&mut self) {
        self.fenced = true;
        self.fenced_flag.store(true, Ordering::Release);
        self.watch_hub.fail_all_streams("replica is fenced after a storage failure");
    }

    pub(crate) fn handle_disk_done(&mut self, done: DiskDone) {
        match done {
            DiskDone::Persisted { id, ok } => {
                let now = self.now_ts();
                let input = if ok {
                    Input::Persisted(id)
                } else {
                    self.fence_local();
                    Input::StorageFailed(id)
                };
                if let Err(e) = self.replica.handle(now, input)
                    && !self.fenced
                {
                    warn!("node {}: replica.handle(Persisted) failed: {e}", self.cfg.id);
                }
                self.drain_actions();
            }
            DiskDone::LocalSnapshotDone { through, core, saved } => {
                self.snapshotting = false;
                if saved && !self.fenced {
                    self.has_snapshot = true;
                    let now = self.now_ts();
                    if let Err(e) = self.replica.compact(now, quepaxa::Slot(through), core) {
                        warn!("node {}: replica.compact failed: {e}", self.cfg.id);
                    }
                    self.drain_actions();
                }
            }
            DiskDone::PeerSnapshotDecoded { through, snap, raw_bytes } => {
                if self.pending_peer_snap.is_some_and(|t| t <= through) {
                    self.pending_peer_snap = None;
                }
                let Some(snap) = snap else {
                    return;
                };
                if self.fenced || snap.through < self.applied {
                    return;
                }
                let now = self.now_ts();
                match self.replica.install_snapshot(now, quepaxa::Slot(snap.through), snap.core) {
                    Ok(true) => {
                        // Persist validated snapshot.bin strictly before drain_actions() can queue
                        // `wal.replace`, ensuring crash recovery never loses both WAL and snapshot.
                        let _ = self.disk_tx.send(DiskJob::SavePeerSnapshot {
                            through: snap.through,
                            bytes: raw_bytes,
                        });
                        self.store = snap.store;
                        self.sync_peer_table_after_reconfig(&[]);
                        self.watch_hub.on_snapshot(&self.store);
                        self.lease_schedule.seed(&self.store.list_leases(), Instant::now());
                        self.applied = snap.through + 1;
                        self.last_snapshot = self.applied;
                        self.has_snapshot = true;
                        self.maybe_broadcast_learner_progress(true);
                        self.drain_actions();
                    }
                    Ok(false) => {
                        debug!(
                            "node {}: peer snapshot at slot {} went stale in transit",
                            self.cfg.id, snap.through
                        );
                    }
                    Err(e) => {
                        warn!("node {}: install_snapshot failed: {e}", self.cfg.id);
                    }
                }
            }
            DiskDone::SnapshotWriteFailed => {
                self.fence_local();
            }
        }
    }

    pub(crate) fn start_read_barrier(&mut self, task: ReadTask) {
        let now = self.now_ts();
        match self.replica.read_barrier(now) {
            Ok(id) => {
                self.pending_reads.insert(id, task);
                self.drain_actions();
            }
            Err(e) => task.send_err(map_quepaxa_err(e)),
        }
    }

    pub(crate) fn handle_peer_frame(&mut self, frame: PeerFrame) {
        match frame {
            PeerFrame::Consensus(bytes) => {
                if !self.fenced {
                    let now = self.now_ts();
                    if let Err(e) = self.replica.handle(now, Input::Message(bytes)) {
                        warn!("node {}: replica.handle(Message) failed: {e}", self.cfg.id);
                    }
                    self.drain_actions();
                }
            }
            PeerFrame::SnapshotRequest { from } => {
                if !self.fenced && self.has_snapshot {
                    let _ = self.snap_tx.send(SnapJob::ServePeer { to: from });
                }
            }
            PeerFrame::SnapshotResponse { data, .. } => {
                if self.fenced {
                    return;
                }
                let Some(through) = crate::wal::peek_node_snapshot_through(&data) else {
                    warn!("node {}: ignoring peer snapshot with invalid header", self.cfg.id);
                    return;
                };
                if through + 1 > self.applied && self.pending_peer_snap.is_none_or(|t| through > t)
                {
                    self.pending_peer_snap = Some(through);
                    let _ = self.snap_tx.send(SnapJob::DecodePeer { through, bytes: data });
                }
            }
            PeerFrame::LearnerProgress { from, applied } => {
                let now = Instant::now();
                self.learner_applied
                    .entry(from)
                    .and_modify(|(prev, ts)| {
                        if applied >= *prev {
                            *prev = applied;
                            *ts = now;
                        }
                    })
                    .or_insert((applied, now));
            }
        }
    }

    pub(crate) fn handle_propose(
        &mut self,
        cmd: Command,
        reply: tokio::sync::oneshot::Sender<Result<pelago_mvcc::Applied, NodeError>>,
    ) {
        if cmd.always_puts() {
            if self.store.has_nospace_alarm() {
                let _ = reply.send(Err(NodeError::NoSpace));
                return;
            }
            if self.cfg.quota_backend_bytes > 0 {
                let projected = (self.store.approx_size_bytes().max(0) as u64)
                    .saturating_add(cmd.estimated_write_bytes());
                if projected > self.cfg.quota_backend_bytes {
                    if self.maybe_trigger_nospace_alarm() {
                        self.drain_actions();
                    }
                    let _ = reply.send(Err(NodeError::NoSpace));
                    return;
                }
            }
        }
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

    pub(crate) fn maybe_trigger_nospace_alarm(&mut self) -> bool {
        if self.fenced
            || self.nospace_alarm_pending
            || self.cfg.quota_backend_bytes == 0
            || self.store.has_nospace_alarm()
            || !self.replica.is_member()
        {
            return false;
        }
        let cmd = Command::AlarmActivate { member_id: wire_member_id(self.cfg.id), alarm: 1 };
        let now = self.now_ts();
        if let Ok(id) = self.replica.propose(now, cmd.encode()) {
            self.nospace_alarm_pending = true;
            self.pending_writes.insert(id, PendingWrite::InternalAlarm);
            return true;
        }
        false
    }

    pub(crate) fn drain_actions(&mut self) {
        let me = self.replica.id();
        let inc = self.replica.incarnation();
        let mut applied_advanced = false;

        loop {
            let mut actions = Vec::new();
            self.replica.poll_actions(&mut actions);
            if actions.is_empty() {
                if self.advance_pending_reconfig() {
                    continue;
                }
                if applied_advanced
                    && self.cfg.quota_backend_bytes > 0
                    && self.store.approx_size_bytes().max(0) as u64 >= self.cfg.quota_backend_bytes
                    && self.maybe_trigger_nospace_alarm()
                {
                    continue;
                }
                break;
            }

            for action in actions {
                match action {
                    Action::Send(outbound) => {
                        self.peers.send_outbound(outbound);
                    }
                    Action::Persist { id, records, then, replace } => {
                        self.queue_persist(id, records, then, replace);
                    }
                    Action::Commit { slot, entries } => {
                        if slot.0 < self.applied {
                            continue;
                        }
                        self.applied = slot.0 + 1;
                        applied_advanced = true;
                        let now_inst = Instant::now();
                        for entry in entries {
                            let res = match Command::decode(&entry.payload) {
                                Ok(cmd) => match self.store.apply(&cmd) {
                                    Ok(applied) => {
                                        self.apply_member_meta_side_effect(&cmd, &applied);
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
                            if entry.origin == me && entry.incarnation == inc {
                                self.resolve_pending_write(entry.id, res);
                            }
                        }
                        let (activated, removed) =
                            self.store.activate_reconfigs_through(self.applied);
                        if activated {
                            self.sync_peer_table_after_reconfig(&removed);
                        }
                    }
                    Action::Committed { id, slot } => match self.pending_writes.remove(&id) {
                        Some(PendingWrite::Command(tx)) => {
                            let _ = tx.send(Err(NodeError::UnknownOutcome));
                        }
                        Some(PendingWrite::MemberAddLearner(tx)) => {
                            let _ = tx.send(Err(NodeError::UnknownOutcome));
                        }
                        Some(PendingWrite::MemberRemoveLearner(tx))
                        | Some(PendingWrite::MemberUpdate(tx)) => {
                            let _ = tx.send(Err(NodeError::UnknownOutcome));
                        }
                        Some(PendingWrite::InternalAlarm) => {
                            self.nospace_alarm_pending = false;
                        }
                        Some(PendingWrite::AutoCompact) => {
                            self.auto_compactor.on_finished();
                        }
                        None => {
                            self.on_reconfig_action_committed(id, slot);
                        }
                    },
                    Action::ReadReady { id, .. } => {
                        if let Some(task) = self.pending_reads.remove(&id) {
                            self.exec_read_task(task);
                        }
                    }
                    Action::SnapshotNeeded { peer, .. } => {
                        self.peers.send_frame(
                            peer.0,
                            PeerFrame::SnapshotRequest { from: self.cfg.id },
                            OutboundClass::Control,
                        );
                    }
                    Action::Dropped { id, reason } => {
                        let err = map_drop_reason(reason);
                        match self.pending_writes.remove(&id) {
                            Some(PendingWrite::Command(tx)) => {
                                let _ = tx.send(Err(err.clone()));
                            }
                            Some(PendingWrite::MemberAddLearner(tx)) => {
                                let _ = tx.send(Err(err.clone()));
                            }
                            Some(PendingWrite::MemberRemoveLearner(tx))
                            | Some(PendingWrite::MemberUpdate(tx)) => {
                                let _ = tx.send(Err(err.clone()));
                            }
                            Some(PendingWrite::InternalAlarm) => {
                                self.nospace_alarm_pending = false;
                            }
                            Some(PendingWrite::AutoCompact) => {
                                self.auto_compactor.on_finished();
                            }
                            None => {
                                self.on_reconfig_dropped(id, reason);
                            }
                        }
                        if let Some(task) = self.pending_reads.remove(&id) {
                            task.send_err(err);
                        }
                    }
                    Action::Reconfigured { epoch, from, members } => {
                        debug!(
                            "node {}: epoch {epoch} at slot {}: {members:?}",
                            self.cfg.id, from.0
                        );
                        self.last_reconfig_from = Some(from.0);
                        if from.0 >= self.applied {
                            let voters: Vec<u32> = members.iter().map(|m| m.0).collect();
                            self.store.schedule_reconfig(from.0, voters);
                            if from.0 == self.applied {
                                let (activated, removed) =
                                    self.store.activate_reconfigs_through(self.applied);
                                if activated {
                                    self.sync_peer_table_after_reconfig(&removed);
                                }
                            }
                        }
                    }
                    Action::Retired { epoch } => {
                        warn!("node {}: retired at epoch {epoch}", self.cfg.id);
                    }
                    _ => {}
                }
            }

            self.advance_pending_reconfig();
        }

        if applied_advanced {
            self.maybe_broadcast_learner_progress(false);
        }

        // Snapshot only after every Commit in `actions` has been applied so `self.applied`
        // matches `self.replica.emitted_index()` and `core_state()` covers `0..=through`.
        if !self.snapshotting
            && self.cfg.snapshot_every > 0
            && self.applied > 0
            && self.applied == self.replica.emitted_index()
            && self.applied >= self.last_snapshot + self.cfg.snapshot_every
        {
            self.schedule_snapshot();
        }
    }

    fn resolve_pending_write(
        &mut self,
        id: quepaxa::ProposalId,
        res: Result<pelago_mvcc::Applied, NodeError>,
    ) {
        match self.pending_writes.remove(&id) {
            Some(PendingWrite::Command(tx)) => {
                let _ = tx.send(res);
            }
            Some(PendingWrite::MemberAddLearner(tx)) => {
                let out = res.and_then(|a| {
                    let Reply::MemberAdd { revision, id: new_id, .. } = a.reply else {
                        return Err(NodeError::Consensus(
                            "unexpected reply for MemberAdd".to_owned(),
                        ));
                    };
                    let members = self.build_member_list();
                    let wire_id = wire_member_id(new_id);
                    let added = members
                        .iter()
                        .find(|m| m.id == wire_id)
                        .cloned()
                        .ok_or(NodeError::MemberNotFound(wire_id))?;
                    Ok((revision, added, members))
                });
                let _ = tx.send(out);
            }
            Some(PendingWrite::MemberRemoveLearner(tx)) | Some(PendingWrite::MemberUpdate(tx)) => {
                let out = res.map(|a| (a.revision, self.build_member_list()));
                let _ = tx.send(out);
            }
            Some(PendingWrite::InternalAlarm) => {
                self.nospace_alarm_pending = false;
            }
            Some(PendingWrite::AutoCompact) => {
                self.auto_compactor.on_finished();
            }
            None => {
                self.on_reconfig_proposal_committed(id, res);
            }
        }
    }

    pub(crate) fn exec_read_task(&self, task: ReadTask) {
        match task {
            ReadTask::Range { req, reply } => {
                let _ = reply.send(self.store.range(&req).map_err(NodeError::Mvcc));
            }
            ReadTask::LeaseTtl { id, include_keys, reply } => {
                let revision = self.store.revision();
                let out = match self.store.lease_info(id, include_keys) {
                    Some(info) => {
                        let remaining_ttl_secs = self
                            .lease_schedule
                            .remaining_ttl_secs(id, Instant::now())
                            .unwrap_or(info.ttl_secs);
                        LeaseTtlReply { revision, info: Some(info), remaining_ttl_secs }
                    }
                    None => LeaseTtlReply { revision, info: None, remaining_ttl_secs: -1 },
                };
                let _ = reply.send(Ok(out));
            }
            ReadTask::LeaseList { reply } => {
                let _ = reply.send(Ok((self.store.revision(), self.store.list_leases())));
            }
            ReadTask::Members { reply } => {
                let _ = reply.send(Ok((self.store.revision(), self.build_member_list())));
            }
            ReadTask::HashKv { revision, reply } => {
                let _ = reply.send(self.store.hash_kv(revision).map_err(NodeError::Mvcc));
            }
            ReadTask::Alarms { reply } => {
                let _ = reply.send(Ok((self.store.revision(), self.current_alarms())));
            }
        }
    }

    pub(crate) fn schedule_snapshot(&mut self) {
        debug_assert_eq!(self.applied, self.replica.emitted_index());
        let through = self.applied - 1;
        let core = self.replica.core_state();
        let snapshot = self.store.snapshot_view();
        self.last_snapshot = self.applied;
        self.snapshotting = true;
        let _ = self.snap_tx.send(SnapJob::SaveLocal { through, core, snapshot });
    }

    pub(crate) fn current_alarms(&self) -> Vec<(u64, u8)> {
        let mut alarms = self.store.alarms();
        if self.fenced {
            let local = (wire_member_id(self.cfg.id), 2);
            if !alarms.contains(&local) {
                alarms.push(local);
            }
        }
        alarms
    }
}

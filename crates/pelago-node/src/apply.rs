//! Consensus action draining, deterministic MVCC/Watch apply, reads, quota checks, and
//! off-loop local snapshotting.

use tokio::time::Instant;

use pelago_mvcc::{Command, Reply};
use quepaxa::{Action, Input, OutboundClass};
use tracing::{debug, warn};

use crate::disk_writer::DiskJob;
use crate::events::{
    DeferredWrite, DiskDone, PendingWrite, ReadTask, map_drop_reason, map_quepaxa_err,
    wire_member_id,
};
use crate::runtime::ReplicaRuntime;
use crate::snapshot_worker::SnapJob;
use crate::sync::Ordering;
use crate::transport::PeerFrame;
use crate::{LeaseTtlReply, NodeError};

impl ReplicaRuntime {
    fn fence_local(&mut self) {
        self.fenced = true;
        self.fenced_flag.store(true, Ordering::Release);
        self.pending_disk = None;
        self.peer_snap_persist = None;
        self.nospace_alarm_pending = false;
        self.watch_hub.fail_all_streams("replica is fenced after a storage failure");
        for (_, pw) in std::mem::take(&mut self.pending_writes) {
            if matches!(pw, PendingWrite::AutoCompact) {
                self.auto_compactor.on_finished();
            }
            pw.fail(NodeError::Fenced);
        }
        for dw in self.deferred_writes.drain(..) {
            if let Some(pw) = dw.pending {
                if matches!(pw, PendingWrite::AutoCompact) {
                    self.auto_compactor.on_finished();
                }
                pw.fail(NodeError::Fenced);
            }
        }
        for (_, task) in std::mem::take(&mut self.pending_reads) {
            task.send_err(NodeError::Fenced);
        }
        for task in self.deferred_reads.drain(..) {
            task.send_err(NodeError::Fenced);
        }
        if let Some(reconfig) = self.pending_reconfig.take() {
            reconfig.fail(NodeError::Fenced);
        }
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
                if ok && !self.fenced && self.peer_snap_persist.is_some_and(|need| id.0 >= need.0) {
                    self.peer_snap_persist = None;
                    for dw in std::mem::take(&mut self.deferred_writes) {
                        self.deliver_pending_write(dw.id, dw.pending, dw.res);
                    }
                    for task in std::mem::take(&mut self.deferred_reads) {
                        self.exec_read_task(task);
                    }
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
                        self.flush_pending_disk();
                        let _ = self.disk_tx.send(DiskJob::SavePeerSnapshot {
                            through: snap.through,
                            bytes: raw_bytes,
                        });
                        self.peer_snap_persist = Some(quepaxa::PersistId(u64::MAX));
                        self.store = snap.store;
                        self.sync_peer_table_after_reconfig(&[]);
                        self.watch_hub.on_snapshot(&self.store);
                        self.lease_schedule.seed(&self.store.list_leases(), Instant::now());
                        self.applied = snap.through + 1;
                        self.last_snapshot = self.applied;
                        self.revs_since_snapshot = 0;
                        self.wal_bytes_since_snapshot = 0;
                        self.last_snapshot_at = Instant::now();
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
                let now = self.now_ts();
                let _ = self.replica.handle(now, Input::StorageFailed(quepaxa::PersistId(0)));
                self.drain_actions();
            }
        }
    }

    pub(crate) fn start_read_barrier(&mut self, task: ReadTask) {
        if self.fenced {
            task.send_err(NodeError::Fenced);
            return;
        }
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
            PeerFrame::Consensus(frame) => {
                if !self.fenced {
                    let now = self.now_ts();
                    if let Err(e) = self.replica.handle(now, Input::Message(frame.into_bytes())) {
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
        if self.fenced {
            let _ = reply.send(Err(NodeError::Fenced));
            return;
        }
        if cmd.always_puts() {
            if self.store.has_nospace_alarm() {
                let _ = reply.send(Err(NodeError::NoSpace));
                return;
            }
            if self.cfg.quota_backend_bytes > 0 {
                let est = cmd.estimated_write_bytes();
                let mut projected =
                    (self.store.approx_size_bytes().max(0) as u64).saturating_add(est);
                if projected > self.cfg.quota_backend_bytes && self.store.has_pending_compaction() {
                    self.flush_compaction_to_worker();
                    projected = (self.store.approx_size_bytes().max(0) as u64).saturating_add(est);
                }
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
            if self.fenced {
                if actions.is_empty() {
                    break;
                }
                continue;
            }
            if actions.is_empty() {
                if self.advance_pending_reconfig() {
                    continue;
                }
                if applied_advanced
                    && !self.store.has_pending_compaction()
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
                        let batch_watch = entries.len() > 1;
                        let mut watch_batch = Vec::new();
                        for entry in entries {
                            self.revs_since_snapshot = self.revs_since_snapshot.saturating_add(1);
                            let res = match Command::decode(&entry.payload) {
                                Ok(cmd) => match self.store.apply_deferred_compact(&cmd) {
                                    Ok(applied) => {
                                        self.flush_compact_garbage();
                                        self.apply_member_meta_side_effect(&cmd, &applied);
                                        if batch_watch {
                                            if !applied.events.is_empty() {
                                                watch_batch.push((
                                                    applied.revision,
                                                    applied.events.clone(),
                                                ));
                                            }
                                            if let Some(cr) = applied.compacted_rev {
                                                if !watch_batch.is_empty() {
                                                    self.watch_hub.on_commit_batch(&watch_batch);
                                                    watch_batch.clear();
                                                } else {
                                                    self.watch_hub.on_commit(applied.revision, &[]);
                                                }
                                                self.watch_hub.on_compact(applied.revision, cr);
                                            }
                                        } else {
                                            self.watch_hub
                                                .on_commit(applied.revision, &applied.events);
                                            if let Some(cr) = applied.compacted_rev {
                                                self.watch_hub.on_compact(applied.revision, cr);
                                            }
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
                        if !watch_batch.is_empty() {
                            self.watch_hub.on_commit_batch(&watch_batch);
                        }
                        let (activated, removed) =
                            self.store.activate_reconfigs_through(self.applied);
                        if activated {
                            self.sync_peer_table_after_reconfig(&removed);
                        }
                    }
                    Action::Committed { id, slot } => {
                        if !self.fail_pending_write(id, NodeError::UnknownOutcome) {
                            self.on_reconfig_action_committed(id, slot);
                        }
                    }
                    Action::ReadReady { id, .. } => {
                        if let Some(task) = self.pending_reads.remove(&id) {
                            if self.peer_snap_persist.is_some() {
                                self.deferred_reads.push(task);
                            } else {
                                self.exec_read_task(task);
                            }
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
                        if !self.fail_pending_write(id, err.clone()) {
                            self.on_reconfig_dropped(id, reason);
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

        self.maybe_schedule_snapshot();
    }

    fn fail_pending_write(&mut self, id: quepaxa::ProposalId, err: NodeError) -> bool {
        let Some(pw) = self.pending_writes.remove(&id) else {
            return false;
        };
        match pw {
            PendingWrite::InternalAlarm => self.nospace_alarm_pending = false,
            PendingWrite::AutoCompact => self.auto_compactor.on_finished(),
            other => other.fail(err),
        }
        true
    }

    pub(crate) fn resolve_pending_write(
        &mut self,
        id: quepaxa::ProposalId,
        res: Result<pelago_mvcc::Applied, NodeError>,
    ) {
        let pending = self.pending_writes.remove(&id);
        if self.peer_snap_persist.is_some() {
            self.deferred_writes.push(DeferredWrite { id, pending, res });
            return;
        }
        self.deliver_pending_write(id, pending, res);
    }

    fn deliver_pending_write(
        &mut self,
        id: quepaxa::ProposalId,
        pending: Option<PendingWrite>,
        res: Result<pelago_mvcc::Applied, NodeError>,
    ) {
        match pending {
            Some(PendingWrite::Command(tx)) => {
                let _ = tx.send(res);
            }
            Some(PendingWrite::MemberAddLearner(tx)) => {
                let _ = tx.send(res.and_then(|a| {
                    let Reply::MemberAdd { revision, id: new_id, .. } = a.reply else {
                        return Err(NodeError::Consensus("unexpected reply for MemberAdd".into()));
                    };
                    let wire_id = wire_member_id(new_id);
                    let members = self.build_member_list();
                    let added = members
                        .iter()
                        .find(|m| m.id == wire_id)
                        .cloned()
                        .ok_or(NodeError::MemberNotFound(wire_id))?;
                    Ok((revision, added, members))
                }));
            }
            Some(PendingWrite::MembersReply(tx)) => {
                let _ = tx.send(res.map(|a| (a.revision, self.build_member_list())));
            }
            Some(PendingWrite::InternalAlarm) => self.nospace_alarm_pending = false,
            Some(PendingWrite::AutoCompact) => self.auto_compactor.on_finished(),
            None => self.on_reconfig_proposal_committed(id, res),
        }
    }

    pub(crate) fn exec_read_task(&mut self, task: ReadTask) {
        let rev = self.store.revision();
        match task {
            ReadTask::Range { req, reply } => {
                let _ = reply.send(self.store.range(&req).map_err(NodeError::Mvcc));
            }
            ReadTask::LeaseTtl { id, include_keys, reply } => {
                let out = match self.store.lease_info(id, include_keys) {
                    Some(info) => LeaseTtlReply {
                        revision: rev,
                        remaining_ttl_secs: self
                            .lease_schedule
                            .remaining_ttl_secs(id, Instant::now())
                            .unwrap_or(info.ttl_secs),
                        info: Some(info),
                    },
                    None => LeaseTtlReply { revision: rev, info: None, remaining_ttl_secs: -1 },
                };
                let _ = reply.send(Ok(out));
            }
            ReadTask::LeaseList { reply } => {
                let _ = reply.send(Ok((rev, self.store.list_leases())));
            }
            ReadTask::Members { reply } => {
                let _ = reply.send(Ok((rev, self.build_member_list())));
            }
            ReadTask::HashKv { revision, reply } => {
                self.flush_compaction_to_worker();
                let _ = reply.send(self.store.hash_kv(revision).map_err(NodeError::Mvcc));
            }
            ReadTask::Alarms { reply } => {
                let _ = reply.send(Ok((rev, self.current_alarms())));
            }
        }
    }
}

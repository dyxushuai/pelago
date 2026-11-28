//! Consensus action draining, deterministic MVCC/Watch apply, reads, and local snapshotting.

use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use pelago_mvcc::Command;
use quepaxa::{Action, Input, Outbound, OutboundClass, PersistId, Slot};
use tracing::{debug, warn};

use crate::disk_writer::DiskJob;
use crate::events::{
    DiskDone, PendingWrite, ReadTask, map_drop_reason, map_quepaxa_err, wire_member_id,
};
use crate::runtime::ReplicaRuntime;
use crate::transport::PeerFrame;
use crate::wal::encode_node_snapshot;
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
        match &mut self.pending_disk {
            Some(pending) => {
                pending.id = id;
                pending.records.extend(records);
                pending.then.extend(then);
            }
            None => {
                self.pending_disk = Some(PendingPersist { id, records, then });
            }
        }
    }

    pub(crate) fn flush_pending_disk(&mut self) {
        if let Some(p) = self.pending_disk.take() {
            let _ = self.disk_tx.send(DiskJob::Persist {
                id: p.id,
                records: p.records,
                then: p.then,
                replace: false,
            });
        }
    }

    pub(crate) fn handle_disk_done(&mut self, done: DiskDone) {
        match done {
            DiskDone::Persisted { id, ok } => {
                let now = self.now_ts();
                let input = if ok {
                    Input::Persisted(id)
                } else {
                    self.fenced = true;
                    self.fenced_flag.store(true, Ordering::Release);
                    self.watch_hub.fail_all_streams("replica is fenced after a storage failure");
                    Input::StorageFailed(id)
                };
                let _ = self.replica.handle(now, input);
                self.drain_actions();
            }
            DiskDone::LocalSnapshotDone { through, core, bytes, saved } => {
                self.snapshotting = false;
                if saved && !self.fenced {
                    if self.own_snapshot.as_ref().is_none_or(|(t, _)| through > *t) {
                        self.own_snapshot = Some((through, bytes));
                    }
                    let now = self.now_ts();
                    if let Err(e) = self.replica.compact(now, Slot(through), core) {
                        warn!("node {}: replica.compact failed: {e}", self.cfg.id);
                    }
                    self.drain_actions();
                }
            }
            DiskDone::PeerSnapshotDone { snap, bytes, saved } => {
                if self.pending_peer_snap.is_some_and(|t| t <= snap.through) {
                    self.pending_peer_snap = None;
                }
                if !saved || self.fenced {
                    return;
                }
                if snap.through + 1 > self.applied {
                    let now = self.now_ts();
                    match self.replica.install_snapshot(now, Slot(snap.through), snap.core) {
                        Ok(true) => {
                            self.store = snap.store;
                            self.peers.sync_from_meta(self.store.member_meta());
                            self.watch_hub.on_snapshot(&self.store);
                            self.lease_schedule.seed(&self.store.list_leases(), Instant::now());
                            self.applied = snap.through + 1;
                            self.last_snapshot = self.applied;
                            if self.own_snapshot.as_ref().is_none_or(|(t, _)| snap.through > *t) {
                                self.own_snapshot = Some((snap.through, bytes));
                            }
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
                    ReadTask::Members { reply } => {
                        let _ = reply.send(Err(err));
                    }
                    ReadTask::HashKv { reply, .. } => {
                        let _ = reply.send(Err(err));
                    }
                    ReadTask::Alarms { reply } => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
        }
    }

    pub(crate) fn drain_actions(&mut self) {
        let me = self.replica.id();
        let inc = self.replica.incarnation();

        loop {
            let mut actions = Vec::new();
            self.replica.poll_actions(&mut actions);
            if actions.is_empty() {
                if self.advance_pending_reconfig() {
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
                        let now_inst = Instant::now();
                        for entry in entries {
                            let res = match Command::decode(&entry.payload) {
                                Ok(cmd) => match self.store.apply(&cmd) {
                                    Ok(applied) => {
                                        self.apply_member_meta_side_effect(&cmd);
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
                                match self.pending_writes.remove(&entry.id) {
                                    Some(PendingWrite::Command(tx)) => {
                                        let _ = tx.send(res);
                                    }
                                    Some(PendingWrite::MemberUpdate(tx)) => {
                                        let out =
                                            res.map(|a| (a.revision, self.build_member_list()));
                                        let _ = tx.send(out);
                                    }
                                    None => {
                                        let reconfig_res = res.map(|_| ());
                                        self.on_reconfig_proposal_committed(entry.id, reconfig_res);
                                    }
                                }
                            }
                        }
                    }
                    Action::Committed { id, slot } => {
                        // Already answered during `Action::Commit` unless resolved via snapshot
                        // install or a `Kind::Reconfigure` proposal.
                        match self.pending_writes.remove(&id) {
                            Some(PendingWrite::Command(tx)) => {
                                let _ = tx.send(Err(NodeError::UnknownOutcome));
                            }
                            Some(PendingWrite::MemberUpdate(tx)) => {
                                let _ = tx.send(Err(NodeError::UnknownOutcome));
                            }
                            None => {
                                self.on_reconfig_action_committed(id, slot);
                            }
                        }
                    }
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
                            Some(PendingWrite::MemberUpdate(tx)) => {
                                let _ = tx.send(Err(err.clone()));
                            }
                            None => {
                                self.on_reconfig_dropped(id, reason);
                            }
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
                                ReadTask::Members { reply } => {
                                    let _ = reply.send(Err(err));
                                }
                                ReadTask::HashKv { reply, .. } => {
                                    let _ = reply.send(Err(err));
                                }
                                ReadTask::Alarms { reply } => {
                                    let _ = reply.send(Err(err));
                                }
                            }
                        }
                    }
                    Action::Reconfigured { epoch, from, members } => {
                        debug!(
                            "node {}: epoch {epoch} at slot {}: {members:?}",
                            self.cfg.id, from.0
                        );
                    }
                    Action::Retired { epoch } => {
                        warn!("node {}: retired at epoch {epoch}", self.cfg.id);
                    }
                    _ => {}
                }
            }

            self.advance_pending_reconfig();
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
            ReadTask::Members { reply } => {
                let rev = self.store.revision();
                let _ = reply.send(Ok((rev, self.build_member_list())));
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
        let bytes = encode_node_snapshot(through, &core, &self.store);
        self.last_snapshot = self.applied;
        self.snapshotting = true;
        self.flush_pending_disk();
        let _ = self.disk_tx.send(DiskJob::SaveLocalSnapshot { through, core, bytes });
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

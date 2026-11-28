//! Consensus action draining, deterministic MVCC/Watch apply, reads, and local snapshotting.

use std::time::Instant;

use pelago_mvcc::Command;
use quepaxa::{Action, OutboundClass};
use tracing::{debug, warn};

use crate::disk_writer::DiskJob;
use crate::events::{ReadTask, map_drop_reason, map_quepaxa_err, wire_member_id};
use crate::runtime::ReplicaRuntime;
use crate::transport::PeerFrame;
use crate::wal::encode_node_snapshot;
use crate::{LeaseTtlReply, MemberInfo, NodeError};

impl ReplicaRuntime {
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
                    debug!("node {}: epoch {epoch} at slot {}: {members:?}", self.cfg.id, from.0);
                }
                Action::Retired { epoch } => {
                    warn!("node {}: retired at epoch {epoch}", self.cfg.id);
                }
                _ => {}
            }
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

    pub(crate) fn build_member_list(&self) -> Vec<MemberInfo> {
        self.replica
            .members()
            .into_iter()
            .map(|m| MemberInfo {
                id: wire_member_id(m.id.0),
                name: format!("node-{}", m.id.0),
                peer_urls: self.cfg.peer_urls.get(&m.id.0).cloned().into_iter().collect(),
                client_urls: self.cfg.client_urls.get(&m.id.0).cloned().into_iter().collect(),
            })
            .collect()
    }
}

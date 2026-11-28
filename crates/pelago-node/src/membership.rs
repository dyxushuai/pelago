//! Dynamic cluster membership (`MemberAdd`, `MemberRemove`, `MemberUpdate`) state machine.

use pelago_mvcc::{Command, MemberMeta};
use quepaxa::{DropReason, NodeId, ProposalId, Slot};
use tokio::sync::oneshot;

use crate::events::{
    MemberAddReply, MembersReply, PendingWrite, map_drop_reason, map_quepaxa_err, wire_member_id,
};
use crate::peer_table::parse_peer_urls;
use crate::runtime::ReplicaRuntime;
use crate::{MemberInfo, NodeError};

pub(crate) enum PendingReconfig {
    AddMeta {
        proposal_id: ProposalId,
        new_id: u32,
        next_members: Vec<NodeId>,
        reply: oneshot::Sender<MemberAddReply>,
    },
    AddReconfig {
        reconfig_id: ProposalId,
        new_id: u32,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MemberAddReply>,
    },
    RemoveReconfig {
        reconfig_id: ProposalId,
        target_id: u32,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MembersReply>,
    },
    RemoveMeta {
        proposal_id: ProposalId,
        reply: oneshot::Sender<MembersReply>,
    },
}

fn wire_to_internal_id(wire_id: u64) -> Result<u32, NodeError> {
    if wire_id == 0 {
        return Err(NodeError::InvalidArgument("member ID cannot be 0".to_owned()));
    }
    u32::try_from(wire_id - 1).map_err(|_| NodeError::MemberNotFound(wire_id))
}

impl ReplicaRuntime {
    pub(crate) fn handle_member_add(
        &mut self,
        name: String,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
        reply: oneshot::Sender<MemberAddReply>,
    ) {
        if self.fenced {
            let _ = reply.send(Err(NodeError::Fenced));
            return;
        }
        if self.pending_reconfig.is_some() {
            let _ = reply.send(Err(NodeError::FailedPrecondition(
                "membership reconfiguration already in progress".to_owned(),
            )));
            return;
        }
        if let Err(e) = parse_peer_urls(&peer_urls) {
            let _ = reply.send(Err(e));
            return;
        }

        let current = self.replica.members();
        let max_member = current.iter().map(|m| m.id.0).max().unwrap_or(0);
        let max_meta = self.store.member_meta().keys().copied().max().unwrap_or(0);
        let Some(new_id) = max_member.max(max_meta).checked_add(1) else {
            let _ = reply.send(Err(NodeError::Consensus("member ID space exhausted".to_owned())));
            return;
        };

        let mut next_members: Vec<NodeId> = current.into_iter().map(|m| m.id).collect();
        next_members.push(NodeId(new_id));

        let final_name = if name.trim().is_empty() { format!("node-{new_id}") } else { name };
        let cmd = Command::MemberMetaUpsert {
            id: new_id,
            meta: MemberMeta { name: final_name, peer_urls, client_urls },
        };
        let now = self.now_ts();
        match self.replica.propose(now, cmd.encode()) {
            Ok(proposal_id) => {
                self.pending_reconfig =
                    Some(PendingReconfig::AddMeta { proposal_id, new_id, next_members, reply });
                self.drain_actions();
            }
            Err(e) => {
                let _ = reply.send(Err(map_quepaxa_err(e)));
            }
        }
    }

    pub(crate) fn handle_member_remove(
        &mut self,
        wire_id: u64,
        reply: oneshot::Sender<MembersReply>,
    ) {
        if self.fenced {
            let _ = reply.send(Err(NodeError::Fenced));
            return;
        }
        if self.pending_reconfig.is_some() {
            let _ = reply.send(Err(NodeError::FailedPrecondition(
                "membership reconfiguration already in progress".to_owned(),
            )));
            return;
        }
        let target_id = match wire_to_internal_id(wire_id) {
            Ok(id) => id,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        let current = self.replica.members();
        if !current.iter().any(|m| m.id.0 == target_id) {
            let _ = reply.send(Err(NodeError::MemberNotFound(wire_id)));
            return;
        }
        if current.len() <= 1 {
            let _ = reply.send(Err(NodeError::FailedPrecondition(
                "cannot remove the last remaining cluster member".to_owned(),
            )));
            return;
        }

        let next_members: Vec<NodeId> =
            current.into_iter().map(|m| m.id).filter(|&id| id.0 != target_id).collect();
        let now = self.now_ts();
        match self.replica.propose_reconfiguration(now, next_members, Vec::new()) {
            Ok(reconfig_id) => {
                self.pending_reconfig = Some(PendingReconfig::RemoveReconfig {
                    reconfig_id,
                    target_id,
                    target_applied: None,
                    reply,
                });
                self.drain_actions();
            }
            Err(e) => {
                let _ = reply.send(Err(map_quepaxa_err(e)));
            }
        }
    }

    pub(crate) fn handle_member_update(
        &mut self,
        wire_id: u64,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
        reply: oneshot::Sender<MembersReply>,
    ) {
        if self.fenced {
            let _ = reply.send(Err(NodeError::Fenced));
            return;
        }
        let target_id = match wire_to_internal_id(wire_id) {
            Ok(id) => id,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        if !self.replica.members().iter().any(|m| m.id.0 == target_id) {
            let _ = reply.send(Err(NodeError::MemberNotFound(wire_id)));
            return;
        }
        if let Err(e) = parse_peer_urls(&peer_urls) {
            let _ = reply.send(Err(e));
            return;
        }

        let existing = self.store.member_meta().get(&target_id);
        let name = existing
            .filter(|m| !m.name.is_empty())
            .map_or_else(|| format!("node-{target_id}"), |m| m.name.clone());
        let final_client_urls = if !client_urls.is_empty() {
            client_urls
        } else {
            existing
                .filter(|m| !m.client_urls.is_empty())
                .map(|m| m.client_urls.clone())
                .unwrap_or_else(|| {
                    self.cfg.client_urls.get(&target_id).cloned().into_iter().collect()
                })
        };

        let cmd = Command::MemberMetaUpsert {
            id: target_id,
            meta: MemberMeta { name, peer_urls, client_urls: final_client_urls },
        };
        let now = self.now_ts();
        match self.replica.propose(now, cmd.encode()) {
            Ok(id) => {
                self.pending_writes.insert(id, PendingWrite::MemberUpdate(reply));
                self.drain_actions();
            }
            Err(e) => {
                let _ = reply.send(Err(map_quepaxa_err(e)));
            }
        }
    }

    pub(crate) fn on_reconfig_proposal_committed(
        &mut self,
        id: ProposalId,
        res: Result<(), NodeError>,
    ) {
        let matches = matches!(
            &self.pending_reconfig,
            Some(PendingReconfig::AddMeta { proposal_id, .. })
                | Some(PendingReconfig::RemoveMeta { proposal_id, .. })
                if *proposal_id == id
        );
        if !matches {
            return;
        }
        let Some(pending) = self.pending_reconfig.take() else {
            return;
        };
        match pending {
            PendingReconfig::AddMeta { new_id, next_members, reply, .. } => {
                if let Err(e) = res {
                    let _ = reply.send(Err(e));
                    return;
                }
                let now = self.now_ts();
                match self.replica.propose_reconfiguration(now, next_members, Vec::new()) {
                    Ok(reconfig_id) => {
                        self.pending_reconfig = Some(PendingReconfig::AddReconfig {
                            reconfig_id,
                            new_id,
                            target_applied: None,
                            reply,
                        });
                    }
                    Err(e) => {
                        let _ = self
                            .replica
                            .propose(now, Command::MemberMetaRemove { id: new_id }.encode());
                        let _ = reply.send(Err(map_quepaxa_err(e)));
                    }
                }
            }
            PendingReconfig::RemoveMeta { reply, .. } => match res {
                Ok(()) => {
                    let _ = reply.send(Ok((self.store.revision(), self.build_member_list())));
                }
                Err(e) => {
                    let _ = reply.send(Err(e));
                }
            },
            other => {
                self.pending_reconfig = Some(other);
            }
        }
    }

    pub(crate) fn on_reconfig_action_committed(&mut self, id: ProposalId, slot: Slot) {
        match &mut self.pending_reconfig {
            Some(PendingReconfig::AddReconfig { reconfig_id, target_applied, .. })
            | Some(PendingReconfig::RemoveReconfig { reconfig_id, target_applied, .. })
                if *reconfig_id == id =>
            {
                *target_applied = Some(slot.0 + 64);
            }
            Some(PendingReconfig::AddMeta { proposal_id, .. }) if *proposal_id == id => {
                if let Some(PendingReconfig::AddMeta { reply, .. }) = self.pending_reconfig.take() {
                    let _ = reply.send(Err(NodeError::UnknownOutcome));
                }
            }
            Some(PendingReconfig::RemoveMeta { proposal_id, .. }) if *proposal_id == id => {
                if let Some(PendingReconfig::RemoveMeta { reply, .. }) =
                    self.pending_reconfig.take()
                {
                    let _ = reply.send(Err(NodeError::UnknownOutcome));
                }
            }
            _ => {}
        }
    }

    pub(crate) fn on_reconfig_dropped(&mut self, id: ProposalId, reason: DropReason) {
        let matches = matches!(
            &self.pending_reconfig,
            Some(PendingReconfig::AddMeta { proposal_id, .. })
                | Some(PendingReconfig::RemoveMeta { proposal_id, .. })
                if *proposal_id == id
        ) || matches!(
            &self.pending_reconfig,
            Some(PendingReconfig::AddReconfig { reconfig_id, .. })
                | Some(PendingReconfig::RemoveReconfig { reconfig_id, .. })
                if *reconfig_id == id
        );
        if !matches {
            return;
        }
        let err = map_drop_reason(reason);
        match self.pending_reconfig.take() {
            Some(PendingReconfig::AddMeta { reply, .. }) => {
                let _ = reply.send(Err(err));
            }
            Some(PendingReconfig::AddReconfig { new_id, reply, .. }) => {
                let now = self.now_ts();
                let _ =
                    self.replica.propose(now, Command::MemberMetaRemove { id: new_id }.encode());
                let _ = reply.send(Err(err));
            }
            Some(PendingReconfig::RemoveReconfig { reply, .. })
            | Some(PendingReconfig::RemoveMeta { reply, .. }) => {
                let _ = reply.send(Err(err));
            }
            None => {}
        }
    }

    pub(crate) fn advance_pending_reconfig(&mut self) -> bool {
        let ready = match &self.pending_reconfig {
            Some(PendingReconfig::AddReconfig { target_applied: Some(t), .. })
            | Some(PendingReconfig::RemoveReconfig { target_applied: Some(t), .. }) => {
                self.applied >= *t && self.replica.commit_index() >= *t
            }
            _ => false,
        };
        if !ready {
            return false;
        }
        match self.pending_reconfig.take() {
            Some(PendingReconfig::AddReconfig { new_id, reply, .. }) => {
                let members = self.build_member_list();
                let wire_id = wire_member_id(new_id);
                if let Some(added) = members.iter().find(|m| m.id == wire_id).cloned() {
                    let _ = reply.send(Ok((self.store.revision(), added, members)));
                } else {
                    let _ = reply.send(Err(NodeError::Consensus(
                        "added member superseded before activation".to_owned(),
                    )));
                }
                false
            }
            Some(PendingReconfig::RemoveReconfig { target_id, reply, .. }) => {
                let now = self.now_ts();
                let cmd = Command::MemberMetaRemove { id: target_id };
                match self.replica.propose(now, cmd.encode()) {
                    Ok(proposal_id) => {
                        self.pending_reconfig =
                            Some(PendingReconfig::RemoveMeta { proposal_id, reply });
                        true
                    }
                    Err(e) => {
                        let _ = reply.send(Err(map_quepaxa_err(e)));
                        false
                    }
                }
            }
            other => {
                self.pending_reconfig = other;
                false
            }
        }
    }

    pub(crate) fn apply_member_meta_side_effect(&self, cmd: &Command) {
        match cmd {
            Command::MemberMetaUpsert { id, meta } => {
                if let Ok(addr) = parse_peer_urls(&meta.peer_urls) {
                    self.peers.upsert(*id, addr);
                }
            }
            Command::MemberMetaRemove { id } => {
                self.peers.remove(*id);
            }
            _ => {}
        }
    }

    pub(crate) fn build_member_list(&self) -> Vec<MemberInfo> {
        self.replica
            .members()
            .into_iter()
            .map(|m| {
                let id = m.id.0;
                let meta = self.store.member_meta().get(&id);
                let name = meta
                    .filter(|mm| !mm.name.is_empty())
                    .map_or_else(|| format!("node-{id}"), |mm| mm.name.clone());
                let peer_urls = meta
                    .filter(|mm| !mm.peer_urls.is_empty())
                    .map(|mm| mm.peer_urls.clone())
                    .unwrap_or_else(|| self.cfg.peer_urls.get(&id).cloned().into_iter().collect());
                let client_urls = meta
                    .filter(|mm| !mm.client_urls.is_empty())
                    .map(|mm| mm.client_urls.clone())
                    .unwrap_or_else(|| {
                        self.cfg.client_urls.get(&id).cloned().into_iter().collect()
                    });
                MemberInfo { id: wire_member_id(id), name, peer_urls, client_urls }
            })
            .collect()
    }
}

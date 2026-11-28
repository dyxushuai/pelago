//! Dynamic cluster membership (`MemberAdd`, `MemberPromote`, `MemberRemove`, `MemberUpdate`)
//! state machine with deterministic cluster-wide ID allocation and non-voting learner/observer
//! support.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use pelago_mvcc::{Applied, Command, MemberMeta, Reply};
use quepaxa::{DropReason, NodeId, OutboundClass, ProposalId, Slot};
use tokio::sync::oneshot;

use crate::events::{
    MemberAddReply, MembersReply, PendingWrite, map_drop_reason, map_quepaxa_err, wire_member_id,
};
use crate::peer_table::parse_peer_urls;
use crate::runtime::ReplicaRuntime;
use crate::transport::PeerFrame;
use crate::{MemberInfo, NodeError};

const LEARNER_PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) enum PendingReconfig {
    AddVoterMeta {
        proposal_id: ProposalId,
        reply: oneshot::Sender<MemberAddReply>,
    },
    AddVoterReconfig {
        reconfig_id: ProposalId,
        new_id: u32,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MemberAddReply>,
    },
    PromoteReconfig {
        reconfig_id: ProposalId,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MembersReply>,
    },
    RemoveReconfig {
        reconfig_id: ProposalId,
        target_applied: Option<u64>,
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
        is_learner: bool,
        reply: oneshot::Sender<MemberAddReply>,
    ) {
        if let Err(e) = self
            .check_membership_preconditions(!is_learner)
            .and_then(|()| parse_peer_urls(&peer_urls).map(|_| ()))
        {
            let _ = reply.send(Err(e));
            return;
        }
        let current = self.replica.members();
        let min_id = current.iter().map(|m| m.id.0).max().unwrap_or(0).saturating_add(1);
        let cmd = Command::MemberAdd {
            min_id,
            meta: MemberMeta { name, peer_urls, client_urls, is_learner: true },
        };
        let now = self.now_ts();
        match self.replica.propose(now, cmd.encode()) {
            Ok(proposal_id) => {
                if is_learner {
                    self.pending_writes.insert(proposal_id, PendingWrite::MemberAddLearner(reply));
                } else {
                    self.pending_reconfig =
                        Some(PendingReconfig::AddVoterMeta { proposal_id, reply });
                }
                self.drain_actions();
            }
            Err(e) => {
                let _ = reply.send(Err(map_quepaxa_err(e)));
            }
        }
    }

    pub(crate) fn handle_member_promote(
        &mut self,
        wire_id: u64,
        reply: oneshot::Sender<MembersReply>,
    ) {
        let target_id = match self
            .check_membership_preconditions(true)
            .and_then(|()| wire_to_internal_id(wire_id))
        {
            Ok(id) => id,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        let current = self.replica.members();
        if current.iter().any(|m| m.id.0 == target_id) {
            let _ = reply.send(Err(NodeError::FailedPrecondition(
                "etcdserver: can only promote a learner member".to_owned(),
            )));
            return;
        }
        if !self.store.member_meta().get(&target_id).is_some_and(|m| m.is_learner) {
            let _ = reply.send(Err(NodeError::MemberNotFound(wire_id)));
            return;
        }
        let required = self.applied.saturating_sub(self.applied / 10);
        if !self.learner_applied.get(&target_id).is_some_and(|&a| a >= required) {
            let _ = reply.send(Err(NodeError::FailedPrecondition(
                "etcdserver: can only promote a learner member which is in sync with leader"
                    .to_owned(),
            )));
            return;
        }
        let mut next_members: Vec<NodeId> = current.into_iter().map(|m| m.id).collect();
        next_members.push(NodeId(target_id));
        let now = self.now_ts();
        match self.replica.propose_reconfiguration(now, next_members, Vec::new()) {
            Ok(reconfig_id) => {
                self.pending_reconfig = Some(PendingReconfig::PromoteReconfig {
                    reconfig_id,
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

    fn check_membership_preconditions(&self, need_reconfig_slot: bool) -> Result<(), NodeError> {
        if self.fenced {
            return Err(NodeError::Fenced);
        }
        if need_reconfig_slot && self.pending_reconfig.is_some() {
            return Err(NodeError::FailedPrecondition(
                "membership reconfiguration already in progress".to_owned(),
            ));
        }
        Ok(())
    }

    pub(crate) fn handle_member_remove(
        &mut self,
        wire_id: u64,
        reply: oneshot::Sender<MembersReply>,
    ) {
        let target_id = match self
            .check_membership_preconditions(false)
            .and_then(|()| wire_to_internal_id(wire_id))
        {
            Ok(id) => id,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        let current = self.replica.members();
        if current.iter().any(|m| m.id.0 == target_id) {
            if let Err(e) = self.check_membership_preconditions(true) {
                let _ = reply.send(Err(e));
                return;
            }
            if current.len() <= 1 {
                let _ = reply.send(Err(NodeError::FailedPrecondition(
                    "cannot remove the last remaining cluster member".to_owned(),
                )));
                return;
            }
            let next: Vec<NodeId> =
                current.into_iter().map(|m| m.id).filter(|&id| id.0 != target_id).collect();
            let now = self.now_ts();
            match self.replica.propose_reconfiguration(now, next, Vec::new()) {
                Ok(reconfig_id) => {
                    self.pending_reconfig = Some(PendingReconfig::RemoveReconfig {
                        reconfig_id,
                        target_applied: None,
                        reply,
                    });
                    self.drain_actions();
                }
                Err(e) => {
                    let _ = reply.send(Err(map_quepaxa_err(e)));
                }
            }
            return;
        }
        if !self.store.member_meta().get(&target_id).is_some_and(|m| m.is_learner) {
            let _ = reply.send(Err(NodeError::MemberNotFound(wire_id)));
            return;
        }
        let now = self.now_ts();
        match self.replica.propose(now, Command::MemberMetaRemove { id: target_id }.encode()) {
            Ok(id) => {
                self.pending_writes.insert(id, PendingWrite::MemberRemoveLearner(reply));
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
        let target_id = match self
            .check_membership_preconditions(false)
            .and_then(|()| wire_to_internal_id(wire_id))
        {
            Ok(id) => id,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        let is_voter = self.replica.members().iter().any(|m| m.id.0 == target_id);
        let existing = self.store.member_meta().get(&target_id);
        let is_learner = !is_voter && existing.is_some_and(|m| m.is_learner);
        if !is_voter && !is_learner {
            let _ = reply.send(Err(NodeError::MemberNotFound(wire_id)));
            return;
        }
        if let Err(e) = parse_peer_urls(&peer_urls) {
            let _ = reply.send(Err(e));
            return;
        }

        let name = existing
            .filter(|m| !m.name.is_empty())
            .map_or_else(|| format!("node-{target_id}"), |m| m.name.clone());
        let final_client_urls = if !client_urls.is_empty() {
            client_urls
        } else {
            existing.filter(|m| !m.client_urls.is_empty()).map_or_else(
                || self.cfg.client_urls.get(&target_id).cloned().into_iter().collect(),
                |m| m.client_urls.clone(),
            )
        };

        let cmd = Command::MemberMetaUpsert {
            id: target_id,
            meta: MemberMeta { name, peer_urls, client_urls: final_client_urls, is_learner },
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
        res: Result<Applied, NodeError>,
    ) {
        if !matches!(
            &self.pending_reconfig,
            Some(PendingReconfig::AddVoterMeta { proposal_id, .. }) if *proposal_id == id
        ) {
            return;
        }
        let Some(PendingReconfig::AddVoterMeta { reply, .. }) = self.pending_reconfig.take() else {
            return;
        };
        let new_id = match res {
            Ok(Applied { reply: Reply::MemberAdd { id, .. }, .. }) => id,
            Ok(_) => {
                let _ = reply
                    .send(Err(NodeError::Consensus("unexpected reply for MemberAdd".to_owned())));
                return;
            }
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        let mut next_members: Vec<NodeId> =
            self.replica.members().into_iter().map(|m| m.id).collect();
        if !next_members.contains(&NodeId(new_id)) {
            next_members.push(NodeId(new_id));
        }
        let now = self.now_ts();
        match self.replica.propose_reconfiguration(now, next_members, Vec::new()) {
            Ok(reconfig_id) => {
                self.pending_reconfig = Some(PendingReconfig::AddVoterReconfig {
                    reconfig_id,
                    new_id,
                    target_applied: None,
                    reply,
                });
            }
            Err(e) => {
                let _ =
                    self.replica.propose(now, Command::MemberMetaRemove { id: new_id }.encode());
                let _ = reply.send(Err(map_quepaxa_err(e)));
            }
        }
    }

    pub(crate) fn on_reconfig_action_committed(&mut self, id: ProposalId, slot: Slot) {
        match &mut self.pending_reconfig {
            Some(PendingReconfig::AddVoterReconfig { reconfig_id, target_applied, .. })
            | Some(PendingReconfig::PromoteReconfig { reconfig_id, target_applied, .. })
            | Some(PendingReconfig::RemoveReconfig { reconfig_id, target_applied, .. })
                if *reconfig_id == id =>
            {
                *target_applied = Some(slot.0 + 64);
            }
            Some(PendingReconfig::AddVoterMeta { proposal_id, .. }) if *proposal_id == id => {
                if let Some(PendingReconfig::AddVoterMeta { reply, .. }) =
                    self.pending_reconfig.take()
                {
                    let _ = reply.send(Err(NodeError::UnknownOutcome));
                }
            }
            _ => {}
        }
    }

    pub(crate) fn on_reconfig_dropped(&mut self, id: ProposalId, reason: DropReason) {
        let matches = match &self.pending_reconfig {
            Some(PendingReconfig::AddVoterMeta { proposal_id, .. }) => *proposal_id == id,
            Some(
                PendingReconfig::AddVoterReconfig { reconfig_id, .. }
                | PendingReconfig::PromoteReconfig { reconfig_id, .. }
                | PendingReconfig::RemoveReconfig { reconfig_id, .. },
            ) => *reconfig_id == id,
            None => false,
        };
        if !matches {
            return;
        }
        let err = map_drop_reason(reason);
        match self.pending_reconfig.take() {
            Some(PendingReconfig::AddVoterMeta { reply, .. }) => {
                let _ = reply.send(Err(err));
            }
            Some(PendingReconfig::AddVoterReconfig { new_id, reply, .. }) => {
                let now = self.now_ts();
                let _ =
                    self.replica.propose(now, Command::MemberMetaRemove { id: new_id }.encode());
                let _ = reply.send(Err(err));
            }
            Some(
                PendingReconfig::PromoteReconfig { reply, .. }
                | PendingReconfig::RemoveReconfig { reply, .. },
            ) => {
                let _ = reply.send(Err(err));
            }
            None => {}
        }
    }

    pub(crate) fn advance_pending_reconfig(&mut self) -> bool {
        let ready = match &self.pending_reconfig {
            Some(PendingReconfig::AddVoterReconfig { target_applied: Some(t), .. })
            | Some(PendingReconfig::PromoteReconfig { target_applied: Some(t), .. })
            | Some(PendingReconfig::RemoveReconfig { target_applied: Some(t), .. }) => {
                self.applied >= *t && self.replica.commit_index() >= *t
            }
            _ => false,
        };
        if !ready {
            return false;
        }
        match self.pending_reconfig.take() {
            Some(PendingReconfig::AddVoterReconfig { new_id, reply, .. }) => {
                let members = self.build_member_list();
                let wire_id = wire_member_id(new_id);
                if let Some(added) = members.iter().find(|m| m.id == wire_id).cloned() {
                    let _ = reply.send(Ok((self.store.revision(), added, members)));
                } else {
                    let _ = reply.send(Err(NodeError::Consensus(
                        "added member superseded before activation".to_owned(),
                    )));
                }
            }
            Some(PendingReconfig::PromoteReconfig { reply, .. })
            | Some(PendingReconfig::RemoveReconfig { reply, .. }) => {
                let _ = reply.send(Ok((self.store.revision(), self.build_member_list())));
            }
            other => {
                self.pending_reconfig = other;
            }
        }
        false
    }

    pub(crate) fn apply_member_meta_side_effect(&mut self, cmd: &Command, applied: &Applied) {
        match (cmd, &applied.reply) {
            (Command::MemberAdd { .. }, Reply::MemberAdd { id, meta, .. })
            | (Command::MemberMetaUpsert { id, meta }, _) => {
                if let Ok(addr) = parse_peer_urls(&meta.peer_urls) {
                    self.peers.upsert(*id, addr);
                }
            }
            (Command::MemberMetaRemove { id }, _) => {
                self.learner_applied.remove(id);
                self.peers.remove(*id);
            }
            _ => {}
        }
    }

    pub(crate) fn sync_peer_table_after_reconfig(&mut self, removed_ids: &[u32]) {
        for id in removed_ids {
            self.learner_applied.remove(id);
        }
        let mut active: HashSet<u32> = self.replica.members().into_iter().map(|m| m.id.0).collect();
        for (&id, meta) in self.store.member_meta() {
            if meta.is_learner {
                active.insert(id);
            }
        }
        self.peers.retain_ids(&active);
        self.peers.sync_from_meta(self.store.member_meta());
    }

    pub(crate) fn maybe_broadcast_learner_progress(&mut self, force: bool) {
        if self.fenced || self.replica.is_member() {
            return;
        }
        let now = Instant::now();
        let (last_applied, last_sent) = self.last_learner_progress;
        if !force
            && self.applied == last_applied
            && now.saturating_duration_since(last_sent) < LEARNER_PROGRESS_INTERVAL
        {
            return;
        }
        self.last_learner_progress = (self.applied, now);
        for m in self.replica.members() {
            if m.id.0 != self.cfg.id {
                self.peers.send_frame(
                    m.id.0,
                    PeerFrame::LearnerProgress { from: self.cfg.id, applied: self.applied },
                    OutboundClass::Control,
                );
            }
        }
    }

    pub(crate) fn build_member_list(&self) -> Vec<MemberInfo> {
        let mut seen = HashSet::new();
        let mut list: Vec<MemberInfo> = self
            .replica
            .members()
            .into_iter()
            .map(|m| {
                let id = m.id.0;
                seen.insert(id);
                self.member_info_for(id, false)
            })
            .collect();
        for (&id, meta) in self.store.member_meta() {
            if meta.is_learner && !seen.contains(&id) {
                list.push(self.member_info_for(id, true));
            }
        }
        list
    }

    fn member_info_for(&self, id: u32, is_learner: bool) -> MemberInfo {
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
            .unwrap_or_else(|| self.cfg.client_urls.get(&id).cloned().into_iter().collect());
        MemberInfo { id: wire_member_id(id), name, peer_urls, client_urls, is_learner }
    }
}

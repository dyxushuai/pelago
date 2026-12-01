//! Point-in-time operational metrics snapshot for Prometheus exposition and diagnostics.

/// Re-exported `quepaxa` consensus counters and gauges.
pub use quepaxa::Metrics as ConsensusMetrics;

/// Point-in-time snapshot of node, MVCC store, watch hub, and consensus metrics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeMetrics {
    /// 64-bit etcd wire cluster ID.
    pub cluster_id: u64,
    /// 64-bit etcd wire member ID of this node.
    pub member_id: u64,
    /// Current preferred leader ID (`0` when fenced).
    pub leader_id: u64,
    /// Whether this node is currently the preferred leader (and not fenced).
    pub is_leader: bool,
    /// Whether this node is currently a non-voting learner/observer.
    pub is_learner: bool,
    /// Whether this node fenced itself after a storage failure.
    pub fenced: bool,
    /// Current voting member count in the active epoch.
    pub member_count: usize,
    /// Current global MVCC revision.
    pub revision: i64,
    /// Highest compacted MVCC revision (`0` if never compacted).
    pub compacted_revision: i64,
    /// Approximate MVCC storage bytes in use.
    pub db_size_bytes: i64,
    /// Configured backend quota in bytes (`0` if disabled).
    pub quota_backend_bytes: u64,
    /// Number of active MVCC leases.
    pub active_leases: usize,
    /// Number of active watch subscriptions across all streams.
    pub active_watches: usize,
    /// Number of active alarms (replicated plus local fencing).
    pub active_alarms: usize,
    /// Whether a `NOSPACE` alarm is currently active.
    pub nospace_alarm: bool,
    /// Number of in-flight write proposals awaiting commit.
    pub pending_writes: usize,
    /// Number of in-flight linearizable read barriers awaiting quorum.
    pub pending_reads: usize,
    /// Consensus commit index (slot count).
    pub commit_index: u64,
    /// Applied slot count.
    pub applied_index: u64,
    /// Underlying `quepaxa::Replica` consensus counters and gauges.
    pub consensus: ConsensusMetrics,
}

impl crate::runtime::ReplicaRuntime {
    pub(crate) fn current_alarms(&self) -> Vec<(u64, u8)> {
        let mut alarms = self.store.alarms();
        if self.fenced {
            let local = (crate::events::wire_member_id(self.cfg.id), 2);
            if !alarms.contains(&local) {
                alarms.push(local);
            }
        }
        alarms
    }

    pub(crate) fn collect_metrics(&self) -> NodeMetrics {
        let members = self.replica.members();
        let (member_id, leader_id, is_leader, is_learner) = self.node_role(&members);
        NodeMetrics {
            cluster_id: crate::events::wire_cluster_id(self.cfg.cluster_id),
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
        }
    }
}

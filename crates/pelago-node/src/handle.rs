//! Cloneable async handle to a running [`crate::ClusterNode`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, HashKvResp, LeaseInfo, RangeReq, RangeResp};
use pelago_watch::{StreamId, WatchSink, WatchSpec};
use tokio::sync::{mpsc, oneshot};

use crate::events::Ev;
use crate::{LeaseTtlReply, MemberInfo, NodeError, StatusInfo};

/// Cloneable async handle to a running [`crate::ClusterNode`].
#[derive(Clone, Debug)]
pub struct NodeHandle {
    pub(crate) events_tx: mpsc::Sender<Ev>,
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    pub(crate) fenced: Arc<AtomicBool>,
}

impl NodeHandle {
    /// Truncated 64-bit cluster ID for etcd v3 response headers.
    #[must_use]
    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    /// Numeric member ID of this node.
    #[must_use]
    pub fn member_id(&self) -> u64 {
        self.member_id
    }

    /// Returns `true` if this replica fenced itself after a storage failure.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    /// Proposes a deterministic [`Command`] through QuePaxa consensus and awaits its applied result.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if consensus rejects the proposal, the command fails MVCC validation,
    /// or the node stops.
    pub async fn propose(&self, cmd: Command) -> Result<Applied, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::Propose { cmd, reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Evaluates a read-only [`RangeReq`], either linearizably (default) or serializably.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure, MVCC error, or shutdown.
    pub async fn range(&self, req: RangeReq, serializable: bool) -> Result<RangeResp, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::Read { req, serializable, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Queries a lease's remaining TTL and optionally its attached keys (linearizable).
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure or shutdown.
    pub async fn lease_ttl(&self, id: i64, include_keys: bool) -> Result<LeaseTtlReply, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::LeaseTtl { id, include_keys, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Lists all active leases along with the linearizable store revision.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure or shutdown.
    pub async fn list_leases(&self) -> Result<(i64, Vec<LeaseInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::LeaseList { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Registers a watcher in [`pelago_watch::WatchHub`] scoped to `stream_id`.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn create_watch(
        &self,
        stream_id: StreamId,
        spec: WatchSpec,
        sink: WatchSink,
    ) -> Result<i64, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::WatchCreate { stream_id, spec, sink, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Cancels a watcher by `(stream_id, watch_id)`.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn cancel_watch(
        &self,
        stream_id: StreamId,
        watch_id: i64,
    ) -> Result<bool, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::WatchCancel { stream_id, watch_id, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Cleans up all watchers and namespace state belonging to a closed gRPC stream.
    pub async fn drop_watch_stream(&self, stream_id: StreamId) {
        let _ = self.events_tx.send(Ev::WatchDropStream { stream_id }).await;
    }

    /// Requests an immediate stream-wide progress notification for `stream_id`.
    pub async fn request_watch_progress(&self, stream_id: StreamId, sink: WatchSink) {
        let _ = self.events_tx.send(Ev::WatchProgress { stream_id, sink }).await;
    }

    /// Returns current node status.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn status(&self) -> Result<StatusInfo, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::Status { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)
    }

    /// Returns current revision and active `(member_id, alarm_type)` alarms (including local fencing).
    ///
    /// When `linearizable` is `true` and this replica is not fenced, routes through a `quepaxa`
    /// read barrier so callers observe committed alarms even from non-leader replicas.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure or shutdown.
    pub async fn alarms(&self, linearizable: bool) -> Result<(i64, Vec<(u64, u8)>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::Alarms { linearizable, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Exports an integrity-checked point-in-time MVCC snapshot and its store revision.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Fenced`] if fenced or [`NodeError::Stopped`] if shutting down.
    pub async fn export_snapshot(&self) -> Result<(i64, Bytes), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::ExportSnapshot { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Lists current cluster members and the store revision when evaluated.
    ///
    /// When `linearizable` is `true`, routes through a `quepaxa` read barrier.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure or shutdown.
    pub async fn members(&self, linearizable: bool) -> Result<(i64, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::Members { linearizable, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Adds a voting member or non-voting learner/observer to the cluster dynamically.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if `peer_urls` are invalid, another reconfiguration is pending, or
    /// consensus rejects the request.
    pub async fn member_add(
        &self,
        name: impl Into<String>,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
        is_learner: bool,
    ) -> Result<(i64, MemberInfo, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::MemberAdd { name: name.into(), peer_urls, client_urls, is_learner, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Promotes a caught-up non-voting learner/observer to a full voting member.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the member does not exist, is already a voter, has not yet caught
    /// up with the cluster log, or consensus rejects the reconfiguration.
    pub async fn member_promote(&self, wire_id: u64) -> Result<(i64, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::MemberPromote { wire_id, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Removes a cluster member by wire member ID.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the member does not exist, is the last member, or consensus fails.
    pub async fn member_remove(&self, wire_id: u64) -> Result<(i64, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::MemberRemove { wire_id, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Updates a cluster member's peer (and optionally client) URLs.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] if the member does not exist, `peer_urls` are invalid, or commit fails.
    pub async fn member_update(
        &self,
        wire_id: u64,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
    ) -> Result<(i64, Vec<MemberInfo>), NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::MemberUpdate { wire_id, peer_urls, client_urls, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Computes a linearizable deterministic `Maintenance.HashKV` over MVCC history up to `revision`.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError`] on read-barrier failure, MVCC revision bounds error, or shutdown.
    pub async fn hash_kv(&self, revision: i64) -> Result<HashKvResp, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx
            .send(Ev::HashKv { revision, reply })
            .await
            .map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }

    /// Triggers a local snapshot & log compaction (`Maintenance.Defragment`).
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Stopped`] if the node is shutting down.
    pub async fn trigger_snapshot(&self) -> Result<i64, NodeError> {
        let (reply, rx) = oneshot::channel();
        self.events_tx.send(Ev::TriggerSnapshot { reply }).await.map_err(|_| NodeError::Stopped)?;
        rx.await.map_err(|_| NodeError::Stopped)?
    }
}

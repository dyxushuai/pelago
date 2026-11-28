//! Idiomatic Rust client for `pelago` (and any etcd v3 server), plus distributed
//! [`LockGuard`] and [`LeaderTicket`] coordination recipes.

mod election;
mod lock;

use pelago_proto::etcdserverpb::cluster_client::ClusterClient;
use pelago_proto::etcdserverpb::kv_client::KvClient;
use pelago_proto::etcdserverpb::lease_client::LeaseClient;
use pelago_proto::etcdserverpb::maintenance_client::MaintenanceClient;
use pelago_proto::etcdserverpb::watch_client::WatchClient;
use pelago_proto::etcdserverpb::{
    CompactionRequest, DeleteRangeRequest, DeleteRangeResponse, LeaseGrantRequest,
    LeaseGrantResponse, LeaseLeasesRequest, LeaseLeasesResponse, LeaseRevokeRequest,
    LeaseTimeToLiveRequest, LeaseTimeToLiveResponse, MemberListRequest, MemberListResponse,
    PutRequest, PutResponse, RangeRequest, RangeResponse, StatusRequest, StatusResponse,
};
use pelago_proto::mvccpb::KeyValue;
use thiserror::Error;
use tonic::transport::Channel;

pub use election::{LeaderTicket, campaign, current_leader};
pub use lock::{LockGuard, acquire_lock};

/// Errors returned by [`PelagoClient`] and coordination recipes.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Endpoint URI could not be parsed.
    #[error("invalid endpoint URI: {0}")]
    InvalidEndpoint(String),
    /// Transport connection error.
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    /// gRPC status error from the server.
    #[error("grpc error: {0}")]
    Grpc(#[from] tonic::Status),
    /// Watch stream ended unexpectedly while waiting for an event.
    #[error("watch stream closed unexpectedly")]
    WatchClosed,
    /// Leadership term was lost before proclaiming.
    #[error("caller is no longer the active leader")]
    NotLeader,
}

/// Cloneable gRPC client wrapping all etcd v3 services exposed by `pelago`.
#[derive(Clone, Debug)]
pub struct PelagoClient {
    kv: KvClient<Channel>,
    watch: WatchClient<Channel>,
    lease: LeaseClient<Channel>,
    cluster: ClusterClient<Channel>,
    maintenance: MaintenanceClient<Channel>,
}

impl PelagoClient {
    /// Connects to a `pelagod` (or etcd v3) gRPC endpoint such as `http://127.0.0.1:2379`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Transport`] if the endpoint is invalid or unreachable.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, ClientError> {
        let channel = Channel::from_shared(endpoint.into())
            .map_err(|e| ClientError::InvalidEndpoint(e.to_string()))?
            .connect()
            .await?;
        Ok(Self::from_channel(channel))
    }

    /// Constructs a client from an existing [`Channel`].
    #[must_use]
    pub fn from_channel(channel: Channel) -> Self {
        Self {
            kv: KvClient::new(channel.clone()),
            watch: WatchClient::new(channel.clone()),
            lease: LeaseClient::new(channel.clone()),
            cluster: ClusterClient::new(channel.clone()),
            maintenance: MaintenanceClient::new(channel),
        }
    }

    /// Mutable access to the raw `KV` gRPC stub.
    pub fn kv_mut(&mut self) -> &mut KvClient<Channel> {
        &mut self.kv
    }

    /// Mutable access to the raw `Watch` gRPC stub.
    pub fn watch_mut(&mut self) -> &mut WatchClient<Channel> {
        &mut self.watch
    }

    /// Mutable access to the raw `Lease` gRPC stub.
    pub fn lease_mut(&mut self) -> &mut LeaseClient<Channel> {
        &mut self.lease
    }

    /// Mutable access to the raw `Maintenance` gRPC stub.
    pub fn maintenance_mut(&mut self) -> &mut MaintenanceClient<Channel> {
        &mut self.maintenance
    }

    /// Puts a key-value pair (optionally attached to `lease_id`).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn put(
        &mut self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        lease_id: i64,
    ) -> Result<PutResponse, ClientError> {
        let resp = self
            .kv
            .put(PutRequest {
                key: key.into(),
                value: value.into(),
                lease: lease_id,
                ..Default::default()
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Reads a single key (linearizable).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn get(&mut self, key: impl Into<Vec<u8>>) -> Result<RangeResponse, ClientError> {
        let resp = self.kv.range(RangeRequest { key: key.into(), ..Default::default() }).await?;
        Ok(resp.into_inner())
    }

    /// Reads all keys sharing `prefix` (linearizable).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn get_prefix(
        &mut self,
        prefix: impl Into<Vec<u8>>,
    ) -> Result<RangeResponse, ClientError> {
        let key = prefix.into();
        let range_end = prefix_end(&key);
        let resp = self.kv.range(RangeRequest { key, range_end, ..Default::default() }).await?;
        Ok(resp.into_inner())
    }

    /// Deletes a single key.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn delete(
        &mut self,
        key: impl Into<Vec<u8>>,
    ) -> Result<DeleteRangeResponse, ClientError> {
        let resp = self
            .kv
            .delete_range(DeleteRangeRequest { key: key.into(), ..Default::default() })
            .await?;
        Ok(resp.into_inner())
    }

    /// Compacts MVCC history up to `revision`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn compact(&mut self, revision: i64) -> Result<(), ClientError> {
        let _ = self.kv.compact(CompactionRequest { revision, physical: true }).await?;
        Ok(())
    }

    /// Grants a lease with `ttl_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn lease_grant(&mut self, ttl_secs: i64) -> Result<LeaseGrantResponse, ClientError> {
        let resp = self.lease.lease_grant(LeaseGrantRequest { ttl: ttl_secs, id: 0 }).await?;
        Ok(resp.into_inner())
    }

    /// Revokes a lease and deletes all attached keys.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn lease_revoke(&mut self, id: i64) -> Result<(), ClientError> {
        let _ = self.lease.lease_revoke(LeaseRevokeRequest { id }).await?;
        Ok(())
    }

    /// Queries a lease's TTL and optionally its attached keys.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn lease_ttl(
        &mut self,
        id: i64,
        keys: bool,
    ) -> Result<LeaseTimeToLiveResponse, ClientError> {
        let resp = self.lease.lease_time_to_live(LeaseTimeToLiveRequest { id, keys }).await?;
        Ok(resp.into_inner())
    }

    /// Lists active leases.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn lease_list(&mut self) -> Result<LeaseLeasesResponse, ClientError> {
        let resp = self.lease.lease_leases(LeaseLeasesRequest {}).await?;
        Ok(resp.into_inner())
    }

    /// Returns endpoint status.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn status(&mut self) -> Result<StatusResponse, ClientError> {
        let resp = self.maintenance.status(StatusRequest {}).await?;
        Ok(resp.into_inner())
    }

    /// Lists cluster members.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Grpc`] on server error.
    pub async fn member_list(&mut self) -> Result<MemberListResponse, ClientError> {
        let resp = self.cluster.member_list(MemberListRequest { linearizable: true }).await?;
        Ok(resp.into_inner())
    }

    /// Acquires a distributed lock under `prefix` bound to `lease_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on failure.
    pub async fn lock(&mut self, prefix: &str, lease_id: i64) -> Result<LockGuard, ClientError> {
        acquire_lock(self, prefix, lease_id).await
    }

    /// Campaigns for leadership under `prefix` with `value` bound to `lease_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on failure.
    pub async fn campaign(
        &mut self,
        prefix: &str,
        value: impl Into<Vec<u8>>,
        lease_id: i64,
    ) -> Result<LeaderTicket, ClientError> {
        campaign(self, prefix, value, lease_id).await
    }

    /// Returns the current leader under `prefix`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on failure.
    pub async fn leader(&mut self, prefix: &str) -> Result<Option<KeyValue>, ClientError> {
        current_leader(self, prefix).await
    }
}

/// Computes the etcd exclusive prefix upper bound.
#[must_use]
pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xff {
            end[i] += 1;
            end.truncate(i + 1);
            return end;
        }
    }
    vec![0]
}

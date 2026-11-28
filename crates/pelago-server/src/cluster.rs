//! `etcdserverpb.Cluster` and `etcdserverpb.Maintenance` gRPC services.

use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::cluster_server::Cluster;
use pelago_proto::etcdserverpb::maintenance_server::Maintenance;
use pelago_proto::etcdserverpb::{
    AlarmMember, AlarmRequest, AlarmResponse, AlarmType, DefragmentRequest, DefragmentResponse,
    HashKvRequest, HashKvResponse, HashRequest, HashResponse, Member, MemberAddRequest,
    MemberAddResponse, MemberListRequest, MemberListResponse, MemberPromoteRequest,
    MemberPromoteResponse, MemberRemoveRequest, MemberRemoveResponse, MemberUpdateRequest,
    MemberUpdateResponse, StatusRequest, StatusResponse,
};
use tonic::{Request, Response, Status};

use crate::convert::{header, node_err};

/// Version advertised in `Maintenance.Status` (compatible with etcd v3 clients & kube-apiserver).
const ETCD_COMPAT_VERSION: &str = "3.5.17-pelago";

#[derive(Clone, Debug)]
pub(crate) struct ClusterService {
    node: NodeHandle,
}

impl ClusterService {
    pub(crate) fn new(node: NodeHandle) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl Cluster for ClusterService {
    async fn member_add(
        &self,
        _request: Request<MemberAddRequest>,
    ) -> Result<Response<MemberAddResponse>, Status> {
        Err(Status::unimplemented("dynamic MemberAdd is not yet enabled"))
    }

    async fn member_remove(
        &self,
        _request: Request<MemberRemoveRequest>,
    ) -> Result<Response<MemberRemoveResponse>, Status> {
        Err(Status::unimplemented("dynamic MemberRemove is not yet enabled"))
    }

    async fn member_update(
        &self,
        _request: Request<MemberUpdateRequest>,
    ) -> Result<Response<MemberUpdateResponse>, Status> {
        Err(Status::unimplemented("dynamic MemberUpdate is not yet enabled"))
    }

    async fn member_list(
        &self,
        request: Request<MemberListRequest>,
    ) -> Result<Response<MemberListResponse>, Status> {
        let linearizable = request.into_inner().linearizable;
        let (revision, list) = self.node.members(linearizable).await.map_err(node_err)?;
        let members = list
            .into_iter()
            .map(|m| Member {
                id: m.id,
                name: m.name,
                peer_ur_ls: m.peer_urls,
                client_ur_ls: m.client_urls,
                is_learner: false,
            })
            .collect();
        Ok(Response::new(MemberListResponse { header: header(&self.node, revision), members }))
    }

    async fn member_promote(
        &self,
        _request: Request<MemberPromoteRequest>,
    ) -> Result<Response<MemberPromoteResponse>, Status> {
        Err(Status::unimplemented("learners are not used in QuePaxa clusters"))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MaintenanceService {
    node: NodeHandle,
}

impl MaintenanceService {
    pub(crate) fn new(node: NodeHandle) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl Maintenance for MaintenanceService {
    async fn alarm(
        &self,
        _request: Request<AlarmRequest>,
    ) -> Result<Response<AlarmResponse>, Status> {
        let status = self.node.status().await.map_err(node_err)?;
        let alarms = if status.fenced {
            vec![AlarmMember { member_id: status.member_id, alarm: AlarmType::Corrupt as i32 }]
        } else {
            Vec::new()
        };
        Ok(Response::new(AlarmResponse { header: header(&self.node, status.revision), alarms }))
    }

    async fn status(
        &self,
        _request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let st = self.node.status().await.map_err(node_err)?;
        let errors = if st.fenced {
            vec!["replica fenced after storage failure".to_owned()]
        } else {
            Vec::new()
        };
        Ok(Response::new(StatusResponse {
            header: header(&self.node, st.revision),
            version: ETCD_COMPAT_VERSION.to_owned(),
            db_size: st.db_size_bytes,
            leader: st.leader_id,
            raft_index: st.commit_index,
            raft_term: 1,
            errors,
            raft_applied_index: st.applied_index,
            db_size_in_use: st.db_size_bytes,
            is_learner: false,
        }))
    }

    async fn defragment(
        &self,
        _request: Request<DefragmentRequest>,
    ) -> Result<Response<DefragmentResponse>, Status> {
        let rev = self.node.trigger_snapshot().await.map_err(node_err)?;
        Ok(Response::new(DefragmentResponse { header: header(&self.node, rev) }))
    }

    async fn hash(&self, _request: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        let res = self.node.hash_kv(0).await.map_err(node_err)?;
        Ok(Response::new(HashResponse { header: header(&self.node, res.revision), hash: res.hash }))
    }

    async fn hash_kv(
        &self,
        request: Request<HashKvRequest>,
    ) -> Result<Response<HashKvResponse>, Status> {
        let rev = request.into_inner().revision;
        let res = self.node.hash_kv(rev).await.map_err(node_err)?;
        Ok(Response::new(HashKvResponse {
            header: header(&self.node, res.revision),
            hash: res.hash,
            compact_revision: res.compact_revision,
        }))
    }
}

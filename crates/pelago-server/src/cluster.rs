//! `etcdserverpb.Cluster` and `etcdserverpb.Maintenance` gRPC services.

use bytes::Bytes;
use pelago_mvcc::{Command, Reply};
use pelago_node::{MemberInfo, NodeHandle};
use pelago_proto::etcdserverpb::cluster_server::Cluster;
use pelago_proto::etcdserverpb::maintenance_server::Maintenance;
use pelago_proto::etcdserverpb::{
    AlarmMember, AlarmRequest, AlarmResponse, AlarmType, DefragmentRequest, DefragmentResponse,
    HashKvRequest, HashKvResponse, HashRequest, HashResponse, Member, MemberAddRequest,
    MemberAddResponse, MemberListRequest, MemberListResponse, MemberPromoteRequest,
    MemberPromoteResponse, MemberRemoveRequest, MemberRemoveResponse, MemberUpdateRequest,
    MemberUpdateResponse, SnapshotRequest, SnapshotResponse, StatusRequest, StatusResponse,
    alarm_request,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::convert::{header, node_err};

/// Version advertised in `Maintenance.Status` (compatible with etcd v3 clients & kube-apiserver).
const ETCD_COMPAT_VERSION: &str = "3.5.17-pelago";
const SNAPSHOT_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct ClusterService {
    node: NodeHandle,
}

impl ClusterService {
    pub(crate) fn new(node: NodeHandle) -> Self {
        Self { node }
    }
}

fn to_proto_member(m: MemberInfo) -> Member {
    Member {
        id: m.id,
        name: m.name,
        peer_ur_ls: m.peer_urls,
        client_ur_ls: m.client_urls,
        is_learner: m.is_learner,
    }
}

#[tonic::async_trait]
impl Cluster for ClusterService {
    async fn member_add(
        &self,
        request: Request<MemberAddRequest>,
    ) -> Result<Response<MemberAddResponse>, Status> {
        let req = request.into_inner();
        if req.peer_ur_ls.is_empty() {
            return Err(Status::invalid_argument("etcdserver: member peerURLs cannot be empty"));
        }
        let (revision, added, list) = self
            .node
            .member_add("", req.peer_ur_ls, Vec::new(), req.is_learner)
            .await
            .map_err(node_err)?;
        Ok(Response::new(MemberAddResponse {
            header: header(&self.node, revision),
            member: Some(to_proto_member(added)),
            members: list.into_iter().map(to_proto_member).collect(),
        }))
    }

    async fn member_remove(
        &self,
        request: Request<MemberRemoveRequest>,
    ) -> Result<Response<MemberRemoveResponse>, Status> {
        let id = request.into_inner().id;
        if id == 0 {
            return Err(Status::invalid_argument("etcdserver: member ID cannot be 0"));
        }
        let (revision, list) = self.node.member_remove(id).await.map_err(node_err)?;
        Ok(Response::new(MemberRemoveResponse {
            header: header(&self.node, revision),
            members: list.into_iter().map(to_proto_member).collect(),
        }))
    }

    async fn member_update(
        &self,
        request: Request<MemberUpdateRequest>,
    ) -> Result<Response<MemberUpdateResponse>, Status> {
        let req = request.into_inner();
        if req.id == 0 {
            return Err(Status::invalid_argument("etcdserver: member ID cannot be 0"));
        }
        if req.peer_ur_ls.is_empty() {
            return Err(Status::invalid_argument("etcdserver: member peerURLs cannot be empty"));
        }
        let (revision, list) =
            self.node.member_update(req.id, req.peer_ur_ls, Vec::new()).await.map_err(node_err)?;
        Ok(Response::new(MemberUpdateResponse {
            header: header(&self.node, revision),
            members: list.into_iter().map(to_proto_member).collect(),
        }))
    }

    async fn member_list(
        &self,
        request: Request<MemberListRequest>,
    ) -> Result<Response<MemberListResponse>, Status> {
        let linearizable = request.into_inner().linearizable;
        let (revision, list) = self.node.members(linearizable).await.map_err(node_err)?;
        let members = list.into_iter().map(to_proto_member).collect();
        Ok(Response::new(MemberListResponse { header: header(&self.node, revision), members }))
    }

    async fn member_promote(
        &self,
        request: Request<MemberPromoteRequest>,
    ) -> Result<Response<MemberPromoteResponse>, Status> {
        let id = request.into_inner().id;
        if id == 0 {
            return Err(Status::invalid_argument("etcdserver: member ID cannot be 0"));
        }
        let (revision, list) = self.node.member_promote(id).await.map_err(node_err)?;
        Ok(Response::new(MemberPromoteResponse {
            header: header(&self.node, revision),
            members: list.into_iter().map(to_proto_member).collect(),
        }))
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
    type SnapshotStream = ReceiverStream<Result<SnapshotResponse, Status>>;

    async fn alarm(
        &self,
        request: Request<AlarmRequest>,
    ) -> Result<Response<AlarmResponse>, Status> {
        let req = request.into_inner();
        let action = alarm_request::AlarmAction::try_from(req.action)
            .map_err(|_| Status::invalid_argument("unknown alarm action"))?;
        let alarm_type = AlarmType::try_from(req.alarm)
            .map_err(|_| Status::invalid_argument("unknown alarm type"))?;
        let alarm_code = alarm_type as u8;

        match action {
            alarm_request::AlarmAction::Get => {
                let (revision, all) = self.node.alarms(true).await.map_err(node_err)?;
                let alarms = all
                    .into_iter()
                    .filter(|&(m, a)| {
                        (req.member_id == 0 || m == req.member_id)
                            && (alarm_code == 0 || a == alarm_code)
                    })
                    .map(|(member_id, alarm)| AlarmMember { member_id, alarm: i32::from(alarm) })
                    .collect();
                Ok(Response::new(AlarmResponse { header: header(&self.node, revision), alarms }))
            }
            alarm_request::AlarmAction::Activate => {
                if alarm_code == 0 {
                    if self.node.is_fenced() {
                        return Err(Status::unavailable(
                            "replica is fenced after a storage failure",
                        ));
                    }
                    let st = self.node.status().await.map_err(node_err)?;
                    return Ok(Response::new(AlarmResponse {
                        header: header(&self.node, st.revision),
                        alarms: Vec::new(),
                    }));
                }
                let target_member =
                    if req.member_id == 0 { self.node.member_id() } else { req.member_id };
                let applied = self
                    .node
                    .propose(Command::AlarmActivate { member_id: target_member, alarm: alarm_code })
                    .await
                    .map_err(node_err)?;
                let Reply::Alarm { revision, alarms } = applied.reply else {
                    return Err(Status::internal("unexpected reply for AlarmActivate"));
                };
                let alarms = alarms
                    .into_iter()
                    .map(|(member_id, alarm)| AlarmMember { member_id, alarm: i32::from(alarm) })
                    .collect();
                Ok(Response::new(AlarmResponse { header: header(&self.node, revision), alarms }))
            }
            alarm_request::AlarmAction::Deactivate => {
                let applied = self
                    .node
                    .propose(Command::AlarmDeactivate {
                        member_id: req.member_id,
                        alarm: alarm_code,
                    })
                    .await
                    .map_err(node_err)?;
                let Reply::Alarm { revision, alarms } = applied.reply else {
                    return Err(Status::internal("unexpected reply for AlarmDeactivate"));
                };
                let alarms = alarms
                    .into_iter()
                    .map(|(member_id, alarm)| AlarmMember { member_id, alarm: i32::from(alarm) })
                    .collect();
                Ok(Response::new(AlarmResponse { header: header(&self.node, revision), alarms }))
            }
        }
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
            is_learner: st.is_learner,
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

    async fn snapshot(
        &self,
        _request: Request<SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let (revision, bytes) = self.node.export_snapshot().await.map_err(node_err)?;
        let hdr = header(&self.node, revision);
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let total = bytes.len();
            if total == 0 {
                let _ = tx
                    .send(Ok(SnapshotResponse {
                        header: hdr,
                        remaining_bytes: 0,
                        blob: Bytes::new(),
                    }))
                    .await;
                return;
            }
            let mut offset = 0;
            let mut first = true;
            while offset < total {
                let end = (offset + SNAPSHOT_CHUNK_BYTES).min(total);
                let remaining = (total - end) as u64;
                let resp = SnapshotResponse {
                    header: if first { hdr } else { None },
                    remaining_bytes: remaining,
                    blob: bytes.slice(offset..end),
                };
                first = false;
                if tx.send(Ok(resp)).await.is_err() {
                    break;
                }
                offset = end;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

//! `etcdserverpb.Lease` gRPC service implementation.

use pelago_mvcc::{Command, Reply};
use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::lease_server::Lease;
use pelago_proto::etcdserverpb::{
    LeaseGrantRequest, LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseLeasesRequest, LeaseLeasesResponse, LeaseRevokeRequest, LeaseRevokeResponse, LeaseStatus,
    LeaseTimeToLiveRequest, LeaseTimeToLiveResponse,
};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::convert::{header, node_err};

#[derive(Clone, Debug)]
pub(crate) struct LeaseService {
    node: NodeHandle,
    shutdown: watch::Receiver<bool>,
}

impl LeaseService {
    pub(crate) fn new(node: NodeHandle, shutdown: watch::Receiver<bool>) -> Self {
        Self { node, shutdown }
    }
}

#[tonic::async_trait]
impl Lease for LeaseService {
    async fn lease_grant(
        &self,
        request: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        let req = request.into_inner();
        let applied = self
            .node
            .propose(Command::LeaseGrant { id: req.id, ttl_secs: req.ttl })
            .await
            .map_err(node_err)?;
        match applied.reply {
            Reply::LeaseGrant { revision, id, ttl_secs, .. } => {
                Ok(Response::new(LeaseGrantResponse {
                    header: header(&self.node, revision),
                    id,
                    ttl: ttl_secs,
                    error: String::new(),
                }))
            }
            _ => Err(Status::internal("unexpected reply for LeaseGrant")),
        }
    }

    async fn lease_revoke(
        &self,
        request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        let req = request.into_inner();
        let applied =
            self.node.propose(Command::LeaseRevoke { id: req.id }).await.map_err(node_err)?;
        match applied.reply {
            Reply::LeaseRevoke { revision } => {
                Ok(Response::new(LeaseRevokeResponse { header: header(&self.node, revision) }))
            }
            _ => Err(Status::internal("unexpected reply for LeaseRevoke")),
        }
    }

    type LeaseKeepAliveStream = ReceiverStream<Result<LeaseKeepAliveResponse, Status>>;

    async fn lease_keep_alive(
        &self,
        request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        let mut inbound = request.into_inner();
        let node = self.node.clone();
        let mut sd = self.shutdown.clone();
        let (tx, rx) = mpsc::channel(64);

        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    _ = sd.changed() => {
                        if *sd.borrow() {
                            break;
                        }
                        continue;
                    }
                    next = inbound.next() => next,
                };
                let Some(Ok(req)) = item else { break };
                match node.propose(Command::LeaseKeepAlive { id: req.id }).await {
                    Ok(applied) => {
                        if let Reply::LeaseKeepAlive { revision, id, ttl_secs, .. } = applied.reply
                        {
                            let resp = LeaseKeepAliveResponse {
                                header: header(&node, revision),
                                id,
                                ttl: ttl_secs,
                            };
                            if tx.send(Ok(resp)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(node_err(e))).await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn lease_time_to_live(
        &self,
        request: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        let req = request.into_inner();
        let ttl = self.node.lease_ttl(req.id, req.keys).await.map_err(node_err)?;
        let resp = match ttl.info {
            Some(li) => LeaseTimeToLiveResponse {
                header: header(&self.node, ttl.revision),
                id: li.id,
                ttl: ttl.remaining_ttl_secs,
                granted_ttl: li.ttl_secs,
                keys: li.keys.into_iter().map(|k| k.to_vec()).collect(),
            },
            None => LeaseTimeToLiveResponse {
                header: header(&self.node, ttl.revision),
                id: req.id,
                ttl: -1,
                granted_ttl: 0,
                keys: Vec::new(),
            },
        };
        Ok(Response::new(resp))
    }

    async fn lease_leases(
        &self,
        _request: Request<LeaseLeasesRequest>,
    ) -> Result<Response<LeaseLeasesResponse>, Status> {
        let (rev, leases) = self.node.list_leases().await.map_err(node_err)?;
        Ok(Response::new(LeaseLeasesResponse {
            header: header(&self.node, rev),
            leases: leases.into_iter().map(|l| LeaseStatus { id: l.id }).collect(),
        }))
    }
}

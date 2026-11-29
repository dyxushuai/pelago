//! `etcdserverpb.KV` gRPC service implementation.

use pelago_mvcc::{Command, CompactReq, Reply};
use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::kv_server::Kv;
use pelago_proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
    PutResponse, RangeRequest, RangeResponse, TxnRequest, TxnResponse,
};
use tonic::{Request, Response, Status};

use crate::convert::{
    from_delete_resp, from_put_resp, from_range_resp, from_txn_resp, header, node_err,
    to_delete_req, to_put_req, to_range_req, to_txn_req,
};

#[derive(Clone, Debug)]
pub(crate) struct KvService {
    node: NodeHandle,
}

impl KvService {
    pub(crate) fn new(node: NodeHandle) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl Kv for KvService {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let proto = request.into_inner();
        let serializable = proto.serializable;
        let req = to_range_req(proto)?;
        let resp = self.node.range(req, serializable).await.map_err(node_err)?;
        Ok(Response::new(from_range_resp(&self.node, resp)))
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let req = to_put_req(request.into_inner())?;
        let applied = self.node.propose(Command::Put(req)).await.map_err(node_err)?;
        match applied.reply {
            Reply::Put(r) => Ok(Response::new(from_put_resp(&self.node, r))),
            _ => Err(Status::internal("unexpected reply for Put")),
        }
    }

    async fn delete_range(
        &self,
        request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        let req = to_delete_req(request.into_inner())?;
        let applied = self.node.propose(Command::DeleteRange(req)).await.map_err(node_err)?;
        match applied.reply {
            Reply::DeleteRange(r) => Ok(Response::new(from_delete_resp(&self.node, r))),
            _ => Err(Status::internal("unexpected reply for DeleteRange")),
        }
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        let req = to_txn_req(request.into_inner())?;
        let applied = self.node.propose(Command::Txn(req)).await.map_err(node_err)?;
        match applied.reply {
            Reply::Txn(r) => Ok(Response::new(from_txn_resp(&self.node, r))),
            _ => Err(Status::internal("unexpected reply for Txn")),
        }
    }

    async fn compact(
        &self,
        request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        let req = request.into_inner();
        let applied = self
            .node
            .propose(Command::Compact(CompactReq { revision: req.revision }))
            .await
            .map_err(node_err)?;
        match applied.reply {
            Reply::Compact { revision } => {
                Ok(Response::new(CompactionResponse { header: header(&self.node, revision) }))
            }
            _ => Err(Status::internal("unexpected reply for Compact")),
        }
    }
}

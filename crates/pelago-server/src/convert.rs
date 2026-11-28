//! Conversions between `pelago-proto` wire types and `pelago-mvcc` domain types, plus
//! etcd-compatible gRPC status code mappings.

use bytes::Bytes;
use pelago_mvcc::{
    Compare, CompareOp, CompareTarget, DeleteRangeReq, DeleteRangeResp, Error as MvccError,
    EventKind, KeyValue, MvccEvent, PutReq, PutResp, RangeReq, RangeResp, SortOrder, SortTarget,
    TxnOp, TxnOpResp, TxnReq, TxnResp,
};
use pelago_node::{NodeError, NodeHandle};
use pelago_proto::etcdserverpb::{
    self as pb, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse, RangeRequest,
    RangeResponse, RequestOp, ResponseHeader, ResponseOp, TxnRequest, TxnResponse, compare,
    range_request, request_op, response_op,
};
use pelago_proto::mvccpb;
use tonic::Status;

pub(crate) fn header(node: &NodeHandle, revision: i64) -> Option<ResponseHeader> {
    Some(ResponseHeader {
        cluster_id: node.cluster_id(),
        member_id: node.member_id(),
        revision,
        raft_term: 1,
    })
}

pub(crate) fn node_err(err: NodeError) -> Status {
    match err {
        NodeError::Mvcc(e) => mvcc_err(e),
        NodeError::Busy => Status::resource_exhausted("etcdserver: too many requests"),
        NodeError::PayloadTooLarge => Status::invalid_argument("etcdserver: request is too large"),
        NodeError::Fenced | NodeError::Stopped => Status::unavailable(err.to_string()),
        NodeError::UnknownOutcome => {
            Status::unavailable("etcdserver: request outcome unknown; verify state")
        }
        NodeError::InvalidArgument(m) => Status::invalid_argument(m),
        NodeError::MemberNotFound(id) => {
            Status::not_found(format!("etcdserver: member not found: {id:#x}"))
        }
        NodeError::FailedPrecondition(m) => Status::failed_precondition(m),
        NodeError::NoSpace => {
            Status::resource_exhausted("etcdserver: mvcc: database space exceeded")
        }
        NodeError::Storage(m) | NodeError::Consensus(m) => Status::internal(m),
    }
}

pub(crate) fn mvcc_err(err: MvccError) -> Status {
    match err {
        MvccError::EmptyKey => Status::invalid_argument("etcdserver: key is not provided"),
        MvccError::Compacted { .. } => {
            Status::out_of_range("etcdserver: mvcc: required revision has been compacted")
        }
        MvccError::FutureRevision { .. } => {
            Status::out_of_range("etcdserver: mvcc: required revision is a future revision")
        }
        MvccError::DuplicateKey => {
            Status::invalid_argument("etcdserver: duplicate key given in txn request")
        }
        MvccError::KeyNotFound => Status::invalid_argument("etcdserver: key not found"),
        MvccError::LeaseNotFound(_) => Status::not_found("etcdserver: requested lease not found"),
        MvccError::LeaseAlreadyExists(_) => {
            Status::failed_precondition("etcdserver: lease already exists")
        }
        MvccError::InvalidTtl(_) => Status::invalid_argument("etcdserver: invalid lease TTL"),
        MvccError::LeaseTtlTooLarge(_) => Status::out_of_range("etcdserver: too large lease TTL"),
        MvccError::NoSpace => {
            Status::resource_exhausted("etcdserver: mvcc: database space exceeded")
        }
        MvccError::InvalidLeaseId(_) => Status::invalid_argument("etcdserver: invalid lease ID"),
        MvccError::TxnTooDeep => {
            Status::invalid_argument("etcdserver: too many operations in txn request")
        }
        MvccError::InvalidCommand(m) => Status::internal(m),
    }
}

pub(crate) fn to_range_req(r: &RangeRequest) -> Result<RangeReq, Status> {
    if r.key.is_empty() {
        return Err(Status::invalid_argument("etcdserver: key is not provided"));
    }
    let sort_order = match range_request::SortOrder::try_from(r.sort_order) {
        Ok(range_request::SortOrder::None) => SortOrder::None,
        Ok(range_request::SortOrder::Ascend) => SortOrder::Ascend,
        Ok(range_request::SortOrder::Descend) => SortOrder::Descend,
        Err(_) => return Err(Status::invalid_argument("invalid sort_order")),
    };
    let sort_target = match range_request::SortTarget::try_from(r.sort_target) {
        Ok(range_request::SortTarget::Key) => SortTarget::Key,
        Ok(range_request::SortTarget::Version) => SortTarget::Version,
        Ok(range_request::SortTarget::Create) => SortTarget::Create,
        Ok(range_request::SortTarget::Mod) => SortTarget::Mod,
        Ok(range_request::SortTarget::Value) => SortTarget::Value,
        Err(_) => return Err(Status::invalid_argument("invalid sort_target")),
    };
    Ok(RangeReq {
        key: Bytes::copy_from_slice(&r.key),
        range_end: Bytes::copy_from_slice(&r.range_end),
        limit: r.limit,
        revision: r.revision,
        sort_order,
        sort_target,
        keys_only: r.keys_only,
        count_only: r.count_only,
        min_mod_revision: r.min_mod_revision,
        max_mod_revision: r.max_mod_revision,
        min_create_revision: r.min_create_revision,
        max_create_revision: r.max_create_revision,
    })
}

pub(crate) fn to_put_req(r: &PutRequest) -> Result<PutReq, Status> {
    if r.key.is_empty() {
        return Err(Status::invalid_argument("etcdserver: key is not provided"));
    }
    if r.ignore_value && !r.value.is_empty() {
        return Err(Status::invalid_argument("etcdserver: value is provided"));
    }
    if r.ignore_lease && r.lease != 0 {
        return Err(Status::invalid_argument("etcdserver: lease is provided"));
    }
    Ok(PutReq {
        key: Bytes::copy_from_slice(&r.key),
        value: Bytes::copy_from_slice(&r.value),
        lease: r.lease,
        prev_kv: r.prev_kv,
        ignore_value: r.ignore_value,
        ignore_lease: r.ignore_lease,
    })
}

pub(crate) fn to_delete_req(r: &DeleteRangeRequest) -> Result<DeleteRangeReq, Status> {
    if r.key.is_empty() {
        return Err(Status::invalid_argument("etcdserver: key is not provided"));
    }
    Ok(DeleteRangeReq {
        key: Bytes::copy_from_slice(&r.key),
        range_end: Bytes::copy_from_slice(&r.range_end),
        prev_kv: r.prev_kv,
    })
}

pub(crate) fn to_compare(c: &pb::Compare) -> Result<Compare, Status> {
    if c.key.is_empty() {
        return Err(Status::invalid_argument("etcdserver: key is not provided"));
    }
    let op = match compare::CompareResult::try_from(c.result) {
        Ok(compare::CompareResult::Equal) => CompareOp::Equal,
        Ok(compare::CompareResult::Greater) => CompareOp::Greater,
        Ok(compare::CompareResult::Less) => CompareOp::Less,
        Ok(compare::CompareResult::NotEqual) => CompareOp::NotEqual,
        Err(_) => return Err(Status::invalid_argument("invalid compare result")),
    };
    let target = match &c.target_union {
        Some(compare::TargetUnion::Version(v)) => CompareTarget::Version(*v),
        Some(compare::TargetUnion::CreateRevision(v)) => CompareTarget::CreateRevision(*v),
        Some(compare::TargetUnion::ModRevision(v)) => CompareTarget::ModRevision(*v),
        Some(compare::TargetUnion::Value(v)) => CompareTarget::Value(Bytes::copy_from_slice(v)),
        Some(compare::TargetUnion::Lease(v)) => CompareTarget::Lease(*v),
        None => match compare::CompareTarget::try_from(c.target) {
            Ok(compare::CompareTarget::Version) => CompareTarget::Version(0),
            Ok(compare::CompareTarget::Create) => CompareTarget::CreateRevision(0),
            Ok(compare::CompareTarget::Mod) => CompareTarget::ModRevision(0),
            Ok(compare::CompareTarget::Value) => CompareTarget::Value(Bytes::new()),
            Ok(compare::CompareTarget::Lease) => CompareTarget::Lease(0),
            Err(_) => return Err(Status::invalid_argument("invalid compare target")),
        },
    };
    Ok(Compare {
        op,
        key: Bytes::copy_from_slice(&c.key),
        range_end: Bytes::copy_from_slice(&c.range_end),
        target,
    })
}

pub(crate) fn to_txn_op(op: &RequestOp) -> Result<TxnOp, Status> {
    match &op.request {
        Some(request_op::Request::RequestRange(r)) => Ok(TxnOp::Range(to_range_req(r)?)),
        Some(request_op::Request::RequestPut(p)) => Ok(TxnOp::Put(to_put_req(p)?)),
        Some(request_op::Request::RequestDeleteRange(d)) => {
            Ok(TxnOp::DeleteRange(to_delete_req(d)?))
        }
        Some(request_op::Request::RequestTxn(t)) => Ok(TxnOp::Txn(to_txn_req(t)?)),
        None => Err(Status::invalid_argument("empty txn request op")),
    }
}

pub(crate) fn to_txn_req(t: &TxnRequest) -> Result<TxnReq, Status> {
    Ok(TxnReq {
        compare: t.compare.iter().map(to_compare).collect::<Result<Vec<_>, _>>()?,
        success: t.success.iter().map(to_txn_op).collect::<Result<Vec<_>, _>>()?,
        failure: t.failure.iter().map(to_txn_op).collect::<Result<Vec<_>, _>>()?,
    })
}

pub(crate) fn from_kv(kv: KeyValue) -> mvccpb::KeyValue {
    mvccpb::KeyValue {
        key: kv.key.to_vec(),
        create_revision: kv.create_revision,
        mod_revision: kv.mod_revision,
        version: kv.version,
        value: kv.value.to_vec(),
        lease: kv.lease,
    }
}

pub(crate) fn from_event(ev: MvccEvent) -> mvccpb::Event {
    let ty = match ev.kind {
        EventKind::Put => mvccpb::event::EventType::Put as i32,
        EventKind::Delete => mvccpb::event::EventType::Delete as i32,
    };
    mvccpb::Event { r#type: ty, kv: Some(from_kv(ev.kv)), prev_kv: ev.prev_kv.map(from_kv) }
}

pub(crate) fn from_range_resp(node: &NodeHandle, r: RangeResp) -> RangeResponse {
    RangeResponse {
        header: header(node, r.revision),
        kvs: r.kvs.into_iter().map(from_kv).collect(),
        more: r.more,
        count: r.count,
    }
}

pub(crate) fn from_put_resp(node: &NodeHandle, r: PutResp) -> PutResponse {
    PutResponse { header: header(node, r.revision), prev_kv: r.prev_kv.map(from_kv) }
}

pub(crate) fn from_delete_resp(node: &NodeHandle, r: DeleteRangeResp) -> DeleteRangeResponse {
    DeleteRangeResponse {
        header: header(node, r.revision),
        deleted: r.deleted,
        prev_kvs: r.prev_kvs.into_iter().map(from_kv).collect(),
    }
}

pub(crate) fn from_txn_op_resp(node: &NodeHandle, r: TxnOpResp) -> ResponseOp {
    let response = match r {
        TxnOpResp::Range(x) => response_op::Response::ResponseRange(from_range_resp(node, x)),
        TxnOpResp::Put(x) => response_op::Response::ResponsePut(from_put_resp(node, x)),
        TxnOpResp::DeleteRange(x) => {
            response_op::Response::ResponseDeleteRange(from_delete_resp(node, x))
        }
        TxnOpResp::Txn(x) => response_op::Response::ResponseTxn(from_txn_resp(node, x)),
    };
    ResponseOp { response: Some(response) }
}

pub(crate) fn from_txn_resp(node: &NodeHandle, r: TxnResp) -> TxnResponse {
    TxnResponse {
        header: header(node, r.revision),
        succeeded: r.succeeded,
        responses: r.responses.into_iter().map(|op| from_txn_op_resp(node, op)).collect(),
    }
}

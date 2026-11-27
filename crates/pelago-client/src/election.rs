//! Distributed Leader Election recipe built on etcd v3 `KV`, `Txn`, `Lease`, and `Watch`.

use pelago_proto::etcdserverpb::{
    Compare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest, compare,
    range_request, request_op, response_op,
};
use pelago_proto::mvccpb::KeyValue;

use crate::lock::wait_for_predecessors;
use crate::{ClientError, PelagoClient, prefix_end};

/// Handle proving leadership under an election prefix.
#[derive(Clone, Debug)]
pub struct LeaderTicket {
    client: PelagoClient,
    key: Vec<u8>,
    create_revision: i64,
    lease_id: i64,
}

impl LeaderTicket {
    /// Election key representing this leader's candidacy.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Creation revision fencing this leadership term.
    #[must_use]
    pub fn create_revision(&self) -> i64 {
        self.create_revision
    }

    /// Updates the leader's proclaimed value only while still holding this term.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::NotLeader`] if leadership was lost, or a gRPC error.
    pub async fn proclaim(&mut self, value: impl Into<Vec<u8>>) -> Result<(), ClientError> {
        let txn = TxnRequest {
            compare: vec![Compare {
                result: compare::CompareResult::Equal as i32,
                target: compare::CompareTarget::Create as i32,
                key: self.key.clone(),
                target_union: Some(compare::TargetUnion::CreateRevision(self.create_revision)),
                range_end: Vec::new(),
            }],
            success: vec![RequestOp {
                request: Some(request_op::Request::RequestPut(PutRequest {
                    key: self.key.clone(),
                    value: value.into(),
                    lease: self.lease_id,
                    prev_kv: false,
                    ignore_value: false,
                    ignore_lease: false,
                })),
            }],
            failure: Vec::new(),
        };
        let resp = self.client.kv_mut().txn(txn).await?.into_inner();
        if !resp.succeeded {
            return Err(ClientError::NotLeader);
        }
        Ok(())
    }

    /// Voluntarily relinquishes leadership so the next contender can win.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on gRPC failure.
    pub async fn resign(mut self) -> Result<(), ClientError> {
        let txn = TxnRequest {
            compare: vec![Compare {
                result: compare::CompareResult::Equal as i32,
                target: compare::CompareTarget::Create as i32,
                key: self.key.clone(),
                target_union: Some(compare::TargetUnion::CreateRevision(self.create_revision)),
                range_end: Vec::new(),
            }],
            success: vec![RequestOp {
                request: Some(request_op::Request::RequestDeleteRange(DeleteRangeRequest {
                    key: self.key,
                    range_end: Vec::new(),
                    prev_kv: false,
                })),
            }],
            failure: Vec::new(),
        };
        let _ = self.client.kv_mut().txn(txn).await?;
        Ok(())
    }
}

/// Campaigns for leadership under `prefix` with `value` backed by `lease_id`.
///
/// Resolves once this candidate has the lowest `create_revision` under `prefix/`.
///
/// # Errors
///
/// Returns [`ClientError`] on gRPC failure or stream disconnect.
pub async fn campaign(
    client: &mut PelagoClient,
    prefix: &str,
    value: impl Into<Vec<u8>>,
    lease_id: i64,
) -> Result<LeaderTicket, ClientError> {
    let norm_prefix = format!("{}/", prefix.trim_end_matches('/'));
    let my_key = format!("{norm_prefix}{lease_id:016x}").into_bytes();
    let val = value.into();

    let txn = TxnRequest {
        compare: vec![Compare {
            result: compare::CompareResult::Equal as i32,
            target: compare::CompareTarget::Create as i32,
            key: my_key.clone(),
            target_union: Some(compare::TargetUnion::CreateRevision(0)),
            range_end: Vec::new(),
        }],
        success: vec![RequestOp {
            request: Some(request_op::Request::RequestPut(PutRequest {
                key: my_key.clone(),
                value: val,
                lease: lease_id,
                prev_kv: false,
                ignore_value: false,
                ignore_lease: false,
            })),
        }],
        failure: vec![RequestOp {
            request: Some(request_op::Request::RequestRange(RangeRequest {
                key: my_key.clone(),
                ..Default::default()
            })),
        }],
    };
    let resp = client.kv_mut().txn(txn).await?.into_inner();
    let header_rev = resp.header.as_ref().map_or(0, |h| h.revision);
    let my_rev = if resp.succeeded {
        header_rev
    } else if let Some(op) = resp.responses.first()
        && let Some(response_op::Response::ResponseRange(r)) = &op.response
        && let Some(kv) = r.kvs.first()
    {
        kv.create_revision
    } else {
        header_rev
    };

    wait_for_predecessors(client, norm_prefix.as_bytes(), my_rev).await?;

    Ok(LeaderTicket { client: client.clone(), key: my_key, create_revision: my_rev, lease_id })
}

/// Returns the current leader entry under `prefix`, or `None` if no leader exists.
///
/// # Errors
///
/// Returns [`ClientError`] on gRPC failure.
pub async fn current_leader(
    client: &mut PelagoClient,
    prefix: &str,
) -> Result<Option<KeyValue>, ClientError> {
    let norm_prefix = format!("{}/", prefix.trim_end_matches('/'));
    let resp = client
        .kv_mut()
        .range(RangeRequest {
            key: norm_prefix.as_bytes().to_vec(),
            range_end: prefix_end(norm_prefix.as_bytes()),
            sort_order: range_request::SortOrder::Ascend as i32,
            sort_target: range_request::SortTarget::Create as i32,
            limit: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    Ok(resp.kvs.into_iter().next())
}

//! Distributed Leader Election recipe built on [`Contender`].

use bytes::Bytes;
use pelago_proto::etcdserverpb::{
    PutRequest, RangeRequest, RequestOp, TxnRequest, range_request, request_op,
};
use pelago_proto::mvccpb::KeyValue;

use crate::lock::Contender;
use crate::{ClientError, PelagoClient, prefix_end};

/// Handle proving leadership under an election prefix.
#[derive(Clone, Debug)]
pub struct LeaderTicket(Contender);

impl LeaderTicket {
    /// Election key holding this term's proclaimed value.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.0.key
    }

    /// Creation revision proving leadership precedence.
    #[must_use]
    pub fn create_revision(&self) -> i64 {
        self.0.create_revision
    }

    /// Updates the leader's proclaimed value only while still holding this term.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::NotLeader`] if leadership was lost, or a gRPC error.
    pub async fn proclaim(&mut self, value: impl Into<Vec<u8>>) -> Result<(), ClientError> {
        let txn = TxnRequest {
            compare: vec![self.0.compare_create_rev()],
            success: vec![RequestOp {
                request: Some(request_op::Request::RequestPut(PutRequest {
                    key: self.0.key.clone(),
                    value: Bytes::from(value.into()),
                    lease: self.0.lease_id,
                    prev_kv: false,
                    ignore_value: false,
                    ignore_lease: false,
                })),
            }],
            failure: Vec::new(),
        };
        let resp = self.0.client.kv_mut().txn(txn).await?.into_inner();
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
    pub async fn resign(self) -> Result<(), ClientError> {
        self.0.release().await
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
    Contender::acquire(client, prefix, Bytes::from(value.into()), lease_id).await.map(LeaderTicket)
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
            key: Bytes::from(norm_prefix.as_bytes().to_vec()),
            range_end: Bytes::from(prefix_end(norm_prefix.as_bytes())),
            sort_order: range_request::SortOrder::Ascend as i32,
            sort_target: range_request::SortTarget::Create as i32,
            limit: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    Ok(resp.kvs.into_iter().next())
}

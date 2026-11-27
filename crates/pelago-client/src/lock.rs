//! Distributed Mutex recipe built on etcd v3 `KV`, `Txn`, `Lease`, and `Watch`.

use pelago_proto::etcdserverpb::{
    Compare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
    WatchCreateRequest, WatchRequest, compare, range_request, request_op, response_op,
    watch_request,
};
use pelago_proto::mvccpb::event::EventType;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{ClientError, PelagoClient, prefix_end};

/// Held distributed lock guard; call [`Self::unlock`] to release explicitly.
#[derive(Clone, Debug)]
pub struct LockGuard {
    client: PelagoClient,
    key: Vec<u8>,
    create_revision: i64,
    lease_id: i64,
}

impl LockGuard {
    /// Lock entry key in the KV store.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Creation revision of this lock acquisition.
    #[must_use]
    pub fn create_revision(&self) -> i64 {
        self.create_revision
    }

    /// Lease backing this lock.
    #[must_use]
    pub fn lease_id(&self) -> i64 {
        self.lease_id
    }

    /// Releases the lock by deleting its key only if its `create_revision` still matches.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] on gRPC failure.
    pub async fn unlock(mut self) -> Result<(), ClientError> {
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

/// Acquires a distributed mutex under `prefix` bound to `lease_id`.
///
/// Follows etcd's `concurrency.Mutex` recipe: atomically creates `{prefix}/{lease_id:016x}`
/// and waits on the immediate predecessor key via `Watch` until no earlier contender remains.
///
/// # Errors
///
/// Returns [`ClientError`] on gRPC failure or stream disconnect.
pub async fn acquire_lock(
    client: &mut PelagoClient,
    prefix: &str,
    lease_id: i64,
) -> Result<LockGuard, ClientError> {
    let norm_prefix = format!("{}/", prefix.trim_end_matches('/'));
    let my_key = format!("{norm_prefix}{lease_id:016x}").into_bytes();

    // Create my_key if it does not yet exist; otherwise read its existing create_revision.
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
                value: Vec::new(),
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

    Ok(LockGuard { client: client.clone(), key: my_key, create_revision: my_rev, lease_id })
}

/// Waits until every key under `prefix` with `create_revision < my_rev` has been deleted.
pub(crate) async fn wait_for_predecessors(
    client: &mut PelagoClient,
    prefix: &[u8],
    my_rev: i64,
) -> Result<(), ClientError> {
    let range_end = prefix_end(prefix);
    loop {
        let range = client
            .kv_mut()
            .range(RangeRequest {
                key: prefix.to_vec(),
                range_end: range_end.clone(),
                sort_order: range_request::SortOrder::Descend as i32,
                sort_target: range_request::SortTarget::Create as i32,
                max_create_revision: my_rev - 1,
                limit: 1,
                ..Default::default()
            })
            .await?
            .into_inner();

        let Some(predecessor) = range.kvs.into_iter().next() else {
            return Ok(());
        };
        let watch_rev = range.header.as_ref().map_or(0, |h| h.revision);
        wait_key_deleted(client, predecessor.key, watch_rev).await?;
    }
}

async fn wait_key_deleted(
    client: &mut PelagoClient,
    key: Vec<u8>,
    start_revision: i64,
) -> Result<(), ClientError> {
    let (tx, rx) = mpsc::channel(4);
    let _ = tx
        .send(WatchRequest {
            request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
                key,
                range_end: Vec::new(),
                start_revision,
                progress_notify: false,
                filters: Vec::new(),
                prev_kv: false,
                watch_id: 0,
                fragment: false,
            })),
        })
        .await;

    let mut stream = client.watch_mut().watch(ReceiverStream::new(rx)).await?.into_inner();
    while let Some(msg) = stream.next().await {
        let resp = msg?;
        if resp.canceled {
            return Ok(());
        }
        if resp.events.iter().any(|ev| ev.r#type == EventType::Delete as i32) {
            return Ok(());
        }
    }
    Err(ClientError::WatchClosed)
}

//! Client operation recorder and convergence helpers for `turmoil` cluster simulations.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pelago_mvcc::{
    Command, Compare, CompareOp, CompareTarget, DeleteRangeReq, DeleteRangeResp, PutReq, RangeReq,
    RangeResp, Reply, TxnOp, TxnReq, TxnResp,
};

use crate::NodeError;
use crate::handle::NodeHandle;
use crate::linearizability::{HistoryEntry, KvOp, KvOutcome};

#[derive(Clone)]
pub(crate) struct SimShared {
    handles: Arc<Mutex<Vec<Option<NodeHandle>>>>,
    history: Arc<Mutex<Vec<HistoryEntry>>>,
    seq: Arc<AtomicU64>,
    next_op_id: Arc<AtomicU64>,
}

impl SimShared {
    pub(crate) fn new(total_nodes: usize) -> Self {
        Self {
            handles: Arc::new(Mutex::new(vec![None; total_nodes])),
            history: Arc::new(Mutex::new(Vec::new())),
            seq: Arc::new(AtomicU64::new(0)),
            next_op_id: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn handle(&self, id: u32) -> Option<NodeHandle> {
        self.handles.lock().expect("handles lock poisoned").get(id as usize).cloned().flatten()
    }

    pub(crate) fn set_handle(&self, id: u32, handle: Option<NodeHandle>) {
        self.handles.lock().expect("handles lock poisoned")[id as usize] = handle;
    }

    pub(crate) fn snapshot_history(&self) -> Vec<HistoryEntry> {
        self.history.lock().expect("history lock poisoned").clone()
    }

    fn stamp_ns(&self) -> u64 {
        let elapsed_ns = turmoil::sim_elapsed().expect("inside turmoil sim").as_nanos() as u64;
        let s = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        debug_assert!(s < (1 << 20), "simulation sequence overflowed 20-bit sub-ns slot");
        (elapsed_ns << 20) | (s & ((1 << 20) - 1))
    }

    pub(crate) async fn put(
        &self,
        node_id: u32,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
        lease: i64,
        prev_kv: bool,
    ) -> Result<i64, NodeError> {
        let key = key.into();
        let value = value.into();
        let op = KvOp::Put { key: key.clone(), value: value.clone(), lease, prev_kv };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle
            .propose(Command::Put(PutReq { key, value, lease, prev_kv, ..Default::default() }))
            .await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(applied) => match &applied.reply {
                Reply::Put(r) => {
                    KvOutcome::Put { revision: r.revision, prev_kv: r.prev_kv.clone() }
                }
                _ => KvOutcome::Indeterminate,
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        res.map(|a| a.revision)
    }

    pub(crate) async fn range(
        &self,
        node_id: u32,
        req: RangeReq,
        serializable: bool,
    ) -> Result<RangeResp, NodeError> {
        let op = KvOp::Range { req: req.clone(), serializable };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.range(req, serializable).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(r) => KvOutcome::Range(r.clone()),
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        res
    }

    pub(crate) async fn delete_range(
        &self,
        node_id: u32,
        key: impl Into<Bytes>,
        range_end: impl Into<Bytes>,
        prev_kv: bool,
    ) -> Result<DeleteRangeResp, NodeError> {
        let key = key.into();
        let range_end = range_end.into();
        let op = KvOp::DeleteRange { key: key.clone(), range_end: range_end.clone(), prev_kv };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res =
            handle.propose(Command::DeleteRange(DeleteRangeReq { key, range_end, prev_kv })).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(a) => match &a.reply {
                Reply::DeleteRange(r) => KvOutcome::DeleteRange(r.clone()),
                _ => KvOutcome::Indeterminate,
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        match res {
            Ok(a) => match a.reply {
                Reply::DeleteRange(r) => Ok(r),
                _ => Err(NodeError::UnknownOutcome),
            },
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn txn(&self, node_id: u32, req: TxnReq) -> Result<TxnResp, NodeError> {
        let op = KvOp::Txn(req.clone());
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.propose(Command::Txn(req)).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(a) => match &a.reply {
                Reply::Txn(r) => KvOutcome::Txn(r.clone()),
                _ => KvOutcome::Indeterminate,
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        match res {
            Ok(a) => match a.reply {
                Reply::Txn(r) => Ok(r),
                _ => Err(NodeError::UnknownOutcome),
            },
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn lease_grant(&self, node_id: u32, ttl_secs: i64) -> Result<i64, NodeError> {
        let op = KvOp::LeaseGrant { id: 0, ttl_secs };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.propose(Command::LeaseGrant { id: 0, ttl_secs }).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(a) => match &a.reply {
                Reply::LeaseGrant { revision, id, ttl_secs, .. } => {
                    KvOutcome::LeaseGrant { revision: *revision, id: *id, ttl_secs: *ttl_secs }
                }
                _ => KvOutcome::Indeterminate,
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        match res {
            Ok(a) => match a.reply {
                Reply::LeaseGrant { id, .. } => Ok(id),
                _ => Err(NodeError::UnknownOutcome),
            },
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn lease_revoke(&self, node_id: u32, id: i64) -> Result<i64, NodeError> {
        let op = KvOp::LeaseRevoke { id };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.propose(Command::LeaseRevoke { id }).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(a) => KvOutcome::LeaseRevoke { revision: a.revision },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        res.map(|a| a.revision)
    }

    pub(crate) async fn lease_keep_alive(
        &self,
        node_id: u32,
        id: i64,
    ) -> Result<(i64, i64), NodeError> {
        let op = KvOp::LeaseKeepAlive { id };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.propose(Command::LeaseKeepAlive { id }).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(a) => match &a.reply {
                Reply::LeaseKeepAlive { revision, ttl_secs, .. } => {
                    KvOutcome::LeaseKeepAlive { revision: *revision, ttl_secs: *ttl_secs }
                }
                _ => KvOutcome::Indeterminate,
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        match res {
            Ok(a) => match a.reply {
                Reply::LeaseKeepAlive { revision, ttl_secs, .. } => Ok((revision, ttl_secs)),
                _ => Err(NodeError::UnknownOutcome),
            },
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn lease_ttl(
        &self,
        node_id: u32,
        id: i64,
        include_keys: bool,
    ) -> Result<bool, NodeError> {
        let op = KvOp::LeaseTtl { id, include_keys };
        let Some(handle) = self.handle(node_id) else {
            return Err(NodeError::Stopped);
        };
        let invoke_ns = self.stamp_ns();
        let res = handle.lease_ttl(id, include_keys).await;
        let ret_ns = self.stamp_ns();
        let outcome = match &res {
            Ok(r) => KvOutcome::LeaseTtl {
                revision: r.revision,
                exists: r.info.is_some(),
                keys: r.info.as_ref().map_or_else(Vec::new, |i| i.keys.clone()),
            },
            Err(NodeError::Mvcc(e)) => KvOutcome::MvccErr(e.clone()),
            Err(_) => KvOutcome::Indeterminate,
        };
        self.push_entry(node_id, op, invoke_ns, ret_ns, outcome);
        res.map(|r| r.info.is_some())
    }

    fn push_entry(&self, node_id: u32, op: KvOp, invoke_ns: u64, ret_ns: u64, outcome: KvOutcome) {
        let id = self.next_op_id.fetch_add(1, Ordering::Relaxed) as usize;
        self.history.lock().expect("history lock poisoned").push(HistoryEntry {
            id,
            node_id,
            op,
            invoke_ns,
            ret_ns,
            outcome,
        });
    }
}

pub(crate) fn key_bytes(idx: usize) -> Bytes {
    Bytes::from(format!("/sim/k{idx}"))
}

pub(crate) fn val_bytes(tag: &str) -> Bytes {
    Bytes::from(tag.as_bytes().to_vec())
}

pub(crate) fn cas_txn(key: Bytes, expected_val: Bytes, new_val: Bytes) -> TxnReq {
    TxnReq {
        compare: vec![Compare {
            op: CompareOp::Equal,
            key: key.clone(),
            range_end: Bytes::new(),
            target: CompareTarget::Value(expected_val),
        }],
        success: vec![TxnOp::Put(PutReq { key, value: new_val, ..Default::default() })],
        failure: vec![],
    }
}

pub(crate) async fn wait_cluster_converged(
    shared: &SimShared,
    nodes: &[u32],
    timeout_sim: Duration,
) {
    let deadline = turmoil::sim_elapsed().unwrap() + timeout_sim;
    loop {
        let mut hashes = Vec::new();
        for &id in nodes {
            if let Some(h) = shared.handle(id)
                && let Ok(Ok(st)) =
                    tokio::time::timeout(Duration::from_millis(500), h.metrics()).await
                && let Ok(Ok(hkv)) =
                    tokio::time::timeout(Duration::from_millis(500), h.hash_kv(0)).await
            {
                hashes.push((id, st.applied_index, hkv.revision, hkv.hash));
            }
        }
        if hashes.len() == nodes.len()
            && hashes.windows(2).all(|w| w[0].2 == w[1].2 && w[0].3 == w[1].3)
        {
            return;
        }
        assert!(
            turmoil::sim_elapsed().unwrap() < deadline,
            "nodes {nodes:?} did not converge before {timeout_sim:?}: {hashes:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

//! Internal event and read-task types routed into the single-owner replica loop.

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, LeaseInfo, RangeReq, RangeResp};
use pelago_watch::{WatchSink, WatchSpec};
use quepaxa::{DropReason, PersistId};
use tokio::sync::oneshot;

use crate::transport::PeerFrame;
use crate::wal::NodeSnapshot;
use crate::{LeaseTtlReply, MemberInfo, NodeError, StatusInfo};

/// Events fed into the single-owner replica loop.
pub(crate) enum Ev {
    Peer(PeerFrame),
    Persisted {
        id: PersistId,
        ok: bool,
    },
    LocalSnapshotDone {
        through: u64,
        core: Bytes,
        bytes: Bytes,
        saved: bool,
    },
    PeerSnapshotDone {
        snap: Box<NodeSnapshot>,
        bytes: Bytes,
        saved: bool,
    },
    Propose {
        cmd: Command,
        reply: oneshot::Sender<Result<Applied, NodeError>>,
    },
    Read {
        req: RangeReq,
        serializable: bool,
        reply: oneshot::Sender<Result<RangeResp, NodeError>>,
    },
    LeaseTtl {
        id: i64,
        include_keys: bool,
        reply: oneshot::Sender<Result<LeaseTtlReply, NodeError>>,
    },
    LeaseList {
        reply: oneshot::Sender<Result<(i64, Vec<LeaseInfo>), NodeError>>,
    },
    WatchCreate {
        spec: WatchSpec,
        sink: WatchSink,
        reply: oneshot::Sender<i64>,
    },
    WatchCancel {
        watch_id: i64,
        reply: oneshot::Sender<bool>,
    },
    WatchDrop {
        watch_ids: Vec<i64>,
    },
    WatchProgress {
        watch_ids: Vec<i64>,
    },
    Status {
        reply: oneshot::Sender<StatusInfo>,
    },
    Members {
        reply: oneshot::Sender<Vec<MemberInfo>>,
    },
    TriggerSnapshot {
        reply: oneshot::Sender<Result<i64, NodeError>>,
    },
    Shutdown,
}

/// Read operation queued behind a `quepaxa::Replica::read_barrier`.
pub(crate) enum ReadTask {
    Range {
        req: RangeReq,
        reply: oneshot::Sender<Result<RangeResp, NodeError>>,
    },
    LeaseTtl {
        id: i64,
        include_keys: bool,
        reply: oneshot::Sender<Result<LeaseTtlReply, NodeError>>,
    },
    LeaseList {
        reply: oneshot::Sender<Result<(i64, Vec<LeaseInfo>), NodeError>>,
    },
}

pub(crate) fn cluster_id_u64(id: [u8; 16]) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&id[..8]);
    u64::from_le_bytes(b)
}

pub(crate) fn map_quepaxa_err(e: quepaxa::Error) -> NodeError {
    match e {
        quepaxa::Error::Busy => NodeError::Busy,
        quepaxa::Error::PayloadTooLarge => NodeError::PayloadTooLarge,
        quepaxa::Error::Fenced => NodeError::Fenced,
        other => NodeError::Consensus(other.to_string()),
    }
}

pub(crate) fn map_drop_reason(reason: DropReason) -> NodeError {
    match reason {
        DropReason::Fenced => NodeError::Fenced,
        _ => NodeError::UnknownOutcome,
    }
}

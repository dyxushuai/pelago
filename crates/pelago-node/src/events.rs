//! Internal event and read-task types routed into the single-owner replica loop.

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, LeaseInfo, RangeReq, RangeResp};
use pelago_watch::{WatchMessage, WatchSpec};
use quepaxa::PersistId;
use tokio::sync::{mpsc, oneshot};

use crate::transport::PeerFrame;
use crate::{LeaseTtlReply, MemberInfo, NodeError, StatusInfo};

/// Events fed into the single-owner replica loop.
pub(crate) enum Ev {
    Peer(PeerFrame),
    Persisted {
        id: PersistId,
        ok: bool,
    },
    SnapshotSaved {
        through: u64,
        core: Bytes,
        bytes: Bytes,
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
        tx: mpsc::Sender<WatchMessage>,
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

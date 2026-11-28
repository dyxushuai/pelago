//! Internal event and read-task types routed into the single-owner replica loop.

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, HashKvResp, LeaseInfo, RangeReq, RangeResp};
use pelago_watch::{StreamId, WatchSink, WatchSpec};
use quepaxa::{DropReason, PersistId};
use tokio::sync::oneshot;

use crate::transport::PeerFrame;
use crate::wal::NodeSnapshot;
use crate::{LeaseTtlReply, MemberInfo, NodeError, StatusInfo};

/// Result returned by [`Ev::Alarms`] and [`ReadTask::Alarms`].
pub(crate) type AlarmsReply = Result<(i64, Vec<(u64, u8)>), NodeError>;

/// Completion events sent back from the dedicated disk writer thread.
pub(crate) enum DiskDone {
    Persisted { id: PersistId, ok: bool },
    LocalSnapshotDone { through: u64, core: Bytes, bytes: Bytes, saved: bool },
    PeerSnapshotDone { snap: Box<NodeSnapshot>, bytes: Bytes, saved: bool },
}

/// Events fed into the single-owner replica loop.
pub(crate) enum Ev {
    Peer(PeerFrame),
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
        stream_id: StreamId,
        spec: WatchSpec,
        sink: WatchSink,
        reply: oneshot::Sender<i64>,
    },
    WatchCancel {
        stream_id: StreamId,
        watch_id: i64,
        reply: oneshot::Sender<bool>,
    },
    WatchDropStream {
        stream_id: StreamId,
    },
    WatchProgress {
        stream_id: StreamId,
        sink: WatchSink,
    },
    Status {
        reply: oneshot::Sender<StatusInfo>,
    },
    Alarms {
        linearizable: bool,
        reply: oneshot::Sender<AlarmsReply>,
    },
    ExportSnapshot {
        reply: oneshot::Sender<Result<(i64, Bytes), NodeError>>,
    },
    Members {
        linearizable: bool,
        reply: oneshot::Sender<Result<(i64, Vec<MemberInfo>), NodeError>>,
    },
    HashKv {
        revision: i64,
        reply: oneshot::Sender<Result<HashKvResp, NodeError>>,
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
    Members {
        reply: oneshot::Sender<Result<(i64, Vec<MemberInfo>), NodeError>>,
    },
    HashKv {
        revision: i64,
        reply: oneshot::Sender<Result<HashKvResp, NodeError>>,
    },
    Alarms {
        reply: oneshot::Sender<AlarmsReply>,
    },
}

/// Maps a 0-based internal consensus node ID to a strictly non-zero etcd v3 wire `member_id`.
///
/// Unmodified etcd v3 clients treat `member_id == 0` and `leader == 0` as unset / no-leader.
#[must_use]
pub const fn wire_member_id(id: u32) -> u64 {
    id as u64 + 1
}

/// Truncates a 16-byte cluster ID to a strictly non-zero `u64` for etcd v3 response headers.
#[must_use]
pub fn wire_cluster_id(id: [u8; 16]) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&id[..8]);
    let v = u64::from_le_bytes(b);
    if v == 0 { 1 } else { v }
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

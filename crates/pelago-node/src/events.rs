//! Internal event and read-task types routed into the single-owner replica loop.

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, HashKvResp, LeaseInfo, RangeReq, RangeResp};
use pelago_watch::{StreamId, WatchSink, WatchSpec};
use quepaxa::{DropReason, PersistId, ProposalId};
use tokio::sync::oneshot;

use crate::transport::PeerFrame;
use crate::wal::NodeSnapshot;
use crate::{LeaseTtlReply, MemberInfo, NodeError, NodeMetrics};

/// Result returned by linearizable or fenced `Alarms` reads.
pub(crate) type AlarmsReply = Result<(i64, Vec<(u64, u8)>), NodeError>;

/// Result returned by [`Ev::MemberAdd`].
pub(crate) type MemberAddReply = Result<(i64, MemberInfo, Vec<MemberInfo>), NodeError>;

/// Result returned by `Ev::Members`, `Ev::MemberRemove`, `Ev::MemberUpdate`, and
/// `Ev::MemberPromote`.
pub(crate) type MembersReply = Result<(i64, Vec<MemberInfo>), NodeError>;

/// Pending consensus proposal waiting for commit notification.
pub(crate) enum PendingWrite {
    Command(oneshot::Sender<Result<Applied, NodeError>>),
    MemberAddLearner(oneshot::Sender<MemberAddReply>),
    MembersReply(oneshot::Sender<MembersReply>),
    InternalAlarm,
    AutoCompact,
}

/// Write resolution deferred while an installed peer snapshot awaits disk persistence.
pub(crate) struct DeferredWrite {
    pub(crate) id: ProposalId,
    pub(crate) pending: Option<PendingWrite>,
    pub(crate) res: Result<Applied, NodeError>,
}

impl PendingWrite {
    pub(crate) fn fail(self, err: NodeError) {
        match self {
            Self::Command(tx) => {
                let _ = tx.send(Err(err));
            }
            Self::MemberAddLearner(tx) => {
                let _ = tx.send(Err(err));
            }
            Self::MembersReply(tx) => {
                let _ = tx.send(Err(err));
            }
            Self::InternalAlarm | Self::AutoCompact => {}
        }
    }
}

/// In-flight two-phase cluster membership reconfiguration state.
pub(crate) enum PendingReconfig {
    AddVoterMeta {
        proposal_id: ProposalId,
        reply: oneshot::Sender<MemberAddReply>,
    },
    AddVoterReconfig {
        reconfig_id: ProposalId,
        new_id: u32,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MemberAddReply>,
    },
    MembersReconfig {
        reconfig_id: ProposalId,
        target_applied: Option<u64>,
        reply: oneshot::Sender<MembersReply>,
    },
}

impl PendingReconfig {
    pub(crate) fn fail(self, err: NodeError) {
        match self {
            Self::AddVoterMeta { reply, .. } | Self::AddVoterReconfig { reply, .. } => {
                let _ = reply.send(Err(err));
            }
            Self::MembersReconfig { reply, .. } => {
                let _ = reply.send(Err(err));
            }
        }
    }
}

/// Completion events sent back from the WAL and snapshot worker threads.
pub(crate) enum DiskDone {
    Persisted { id: PersistId, ok: bool },
    LocalSnapshotDone { through: u64, core: Bytes, saved: bool },
    PeerSnapshotDecoded { through: u64, snap: Option<Box<NodeSnapshot>>, raw_bytes: Bytes },
    SnapshotWriteFailed,
}

/// Events fed into the single-owner replica loop.
pub(crate) enum Ev {
    Peer(PeerFrame),
    Propose {
        cmd: Command,
        reply: oneshot::Sender<Result<Applied, NodeError>>,
    },
    Read {
        task: ReadTask,
        serializable: bool,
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
    Metrics {
        reply: oneshot::Sender<NodeMetrics>,
    },
    ExportSnapshot {
        reply: oneshot::Sender<Result<(i64, Bytes), NodeError>>,
    },
    MemberAdd {
        name: String,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
        is_learner: bool,
        reply: oneshot::Sender<MemberAddReply>,
    },
    MemberPromote {
        wire_id: u64,
        reply: oneshot::Sender<MembersReply>,
    },
    MemberRemove {
        wire_id: u64,
        reply: oneshot::Sender<MembersReply>,
    },
    MemberUpdate {
        wire_id: u64,
        peer_urls: Vec<String>,
        client_urls: Vec<String>,
        reply: oneshot::Sender<MembersReply>,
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

impl ReadTask {
    pub(crate) fn send_err(self, err: NodeError) {
        match self {
            Self::Range { reply, .. } => {
                let _ = reply.send(Err(err));
            }
            Self::LeaseTtl { reply, .. } => {
                let _ = reply.send(Err(err));
            }
            Self::LeaseList { reply } => {
                let _ = reply.send(Err(err));
            }
            Self::Members { reply } => {
                let _ = reply.send(Err(err));
            }
            Self::HashKv { reply, .. } => {
                let _ = reply.send(Err(err));
            }
            Self::Alarms { reply } => {
                let _ = reply.send(Err(err));
            }
        }
    }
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
    if e.is_retryable() {
        return match e {
            quepaxa::Error::Busy => NodeError::Busy,
            _ => NodeError::FailedPrecondition(e.to_string()),
        };
    }
    match e {
        quepaxa::Error::PayloadTooLarge => NodeError::PayloadTooLarge,
        quepaxa::Error::Fenced => NodeError::Fenced,
        quepaxa::Error::InvalidConfig(why) => NodeError::InvalidArgument(why.to_owned()),
        other => NodeError::Consensus(other.to_string()),
    }
}

pub(crate) fn map_drop_reason(reason: DropReason) -> NodeError {
    match reason {
        DropReason::Fenced => NodeError::Fenced,
        DropReason::Superseded => {
            NodeError::FailedPrecondition("membership change superseded; retry".to_owned())
        }
        _ => NodeError::UnknownOutcome,
    }
}

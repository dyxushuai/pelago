//! Deterministic command, query, and reply definitions for [`crate::Store`].

use bytes::Bytes;

use crate::types::{KeyValue, MvccEvent};

/// Sort direction for [`RangeReq`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SortOrder {
    /// Natural ascending key order.
    #[default]
    None,
    /// Ascending by [`SortTarget`].
    Ascend,
    /// Descending by [`SortTarget`].
    Descend,
}

/// Field to sort by for [`RangeReq`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SortTarget {
    /// Key bytes.
    #[default]
    Key,
    /// Key version.
    Version,
    /// Key creation revision.
    Create,
    /// Key modification revision.
    Mod,
    /// Value bytes.
    Value,
}

/// Read query over a key or key range.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeReq {
    /// Start key.
    pub key: Bytes,
    /// Exclusive end key, empty for point lookup, or `[0]` for open-ended.
    pub range_end: Bytes,
    /// Maximum number of keys to return (`<= 0` means unlimited).
    pub limit: i64,
    /// Historical revision (`<= 0` means latest).
    pub revision: i64,
    /// Optional sort order.
    pub sort_order: SortOrder,
    /// Sort target field.
    pub sort_target: SortTarget,
    /// Return only keys (empty values).
    pub keys_only: bool,
    /// Return only the count (empty `kvs`).
    pub count_only: bool,
    /// Filter out keys with `mod_revision < min_mod_revision` when `> 0`.
    pub min_mod_revision: i64,
    /// Filter out keys with `mod_revision > max_mod_revision` when `> 0`.
    pub max_mod_revision: i64,
    /// Filter out keys with `create_revision < min_create_revision` when `> 0`.
    pub min_create_revision: i64,
    /// Filter out keys with `create_revision > max_create_revision` when `> 0`.
    pub max_create_revision: i64,
}

/// Result of a [`RangeReq`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeResp {
    /// Store revision at which the range was evaluated.
    pub revision: i64,
    /// Matching key-value entries.
    pub kvs: Vec<KeyValue>,
    /// Whether additional keys matched beyond `limit`.
    pub more: bool,
    /// Total number of matching keys before `limit`.
    pub count: i64,
}

/// Result of a deterministic `Maintenance.HashKV` computation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HashKvResp {
    /// Current store revision when the hash was computed.
    pub revision: i64,
    /// Deterministic CRC32 hash of MVCC key-value state through the requested revision.
    pub hash: u32,
    /// Current compacted revision of the store.
    pub compact_revision: i64,
}

/// Put mutation request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PutReq {
    /// Target key.
    pub key: Bytes,
    /// New value bytes.
    pub value: Bytes,
    /// Lease ID to attach (`0` for none).
    pub lease: i64,
    /// Return the previous key-value in [`PutResp`].
    pub prev_kv: bool,
    /// Keep the key's existing value (fails if key does not exist).
    pub ignore_value: bool,
    /// Keep the key's existing lease (fails if key does not exist).
    pub ignore_lease: bool,
}

/// Result of a [`PutReq`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResp {
    /// Store revision after applying the put.
    pub revision: i64,
    /// Previous key-value if `prev_kv` was set and the key existed.
    pub prev_kv: Option<KeyValue>,
}

/// Delete mutation request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeleteRangeReq {
    /// Start key.
    pub key: Bytes,
    /// Exclusive end key, empty for single key, or `[0]` for open-ended.
    pub range_end: Bytes,
    /// Return deleted key-value pairs in [`DeleteRangeResp`].
    pub prev_kv: bool,
}

/// Result of a [`DeleteRangeReq`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRangeResp {
    /// Store revision after applying the delete.
    pub revision: i64,
    /// Number of keys deleted.
    pub deleted: i64,
    /// Deleted key-value pairs if `prev_kv` was requested.
    pub prev_kvs: Vec<KeyValue>,
}

/// Comparison operator for [`Compare`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompareOp {
    /// `actual == expected`
    Equal,
    /// `actual > expected`
    Greater,
    /// `actual < expected`
    Less,
    /// `actual != expected`
    NotEqual,
}

/// Field compared in a transaction guard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompareTarget {
    /// Compare key's version.
    Version(i64),
    /// Compare key's create_revision.
    CreateRevision(i64),
    /// Compare key's mod_revision.
    ModRevision(i64),
    /// Compare key's value bytes.
    Value(Bytes),
    /// Compare key's lease ID.
    Lease(i64),
}

/// Single transaction guard predicate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compare {
    /// Comparison operator.
    pub op: CompareOp,
    /// Subject key.
    pub key: Bytes,
    /// Optional exclusive range end (empty for single key).
    pub range_end: Bytes,
    /// Target field and expected value.
    pub target: CompareTarget,
}

/// Single operation inside a transaction branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnOp {
    /// Range read.
    Range(RangeReq),
    /// Key put.
    Put(PutReq),
    /// Key or range delete.
    DeleteRange(DeleteRangeReq),
    /// Nested transaction.
    Txn(TxnReq),
}

/// Atomic compare-and-execute transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TxnReq {
    /// Conjunction of guard predicates.
    pub compare: Vec<Compare>,
    /// Operations executed if all compares succeed.
    pub success: Vec<TxnOp>,
    /// Operations executed if any compare fails.
    pub failure: Vec<TxnOp>,
}

/// Response for a single [`TxnOp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnOpResp {
    /// Response to [`TxnOp::Range`].
    Range(RangeResp),
    /// Response to [`TxnOp::Put`].
    Put(PutResp),
    /// Response to [`TxnOp::DeleteRange`].
    DeleteRange(DeleteRangeResp),
    /// Response to [`TxnOp::Txn`].
    Txn(TxnResp),
}

/// Result of a [`TxnReq`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnResp {
    /// Store revision after applying the transaction.
    pub revision: i64,
    /// Whether the guard evaluated to true.
    pub succeeded: bool,
    /// Responses corresponding to the executed branch.
    pub responses: Vec<TxnOpResp>,
}

/// Request to compact MVCC history up to `revision`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactReq {
    /// Revision to compact through.
    pub revision: i64,
}

/// Replicated cluster member metadata stored deterministically in [`crate::Store`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MemberMeta {
    /// Human-readable member name.
    pub name: String,
    /// Peer consensus transport URLs.
    pub peer_urls: Vec<String>,
    /// Client gRPC URLs.
    pub client_urls: Vec<String>,
    /// Whether this member is currently a non-voting learner/observer.
    pub is_learner: bool,
}

/// Replicated state-machine command committed through consensus.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// Put a single key.
    Put(PutReq),
    /// Delete a key or range.
    DeleteRange(DeleteRangeReq),
    /// Atomic transaction.
    Txn(TxnReq),
    /// Compact historical revisions `< revision`.
    Compact(CompactReq),
    /// Grant a new lease (`id == 0` allocates deterministically).
    LeaseGrant {
        /// Requested lease ID, or `0` to auto-assign.
        id: i64,
        /// Time-to-live in seconds.
        ttl_secs: i64,
    },
    /// Revoke an existing lease and delete its attached keys.
    LeaseRevoke {
        /// Lease ID to revoke.
        id: i64,
    },
    /// Renew an existing lease and bump its fencing epoch.
    LeaseKeepAlive {
        /// Lease ID to renew.
        id: i64,
    },
    /// Expire a lease only if its fencing epoch still matches `expected_epoch`.
    LeaseExpire {
        /// Lease ID to expire.
        id: i64,
        /// Required fencing epoch; stale expirations are deterministic no-ops.
        expected_epoch: u64,
    },
    /// Activate a cluster alarm (`alarm` is the etcd `AlarmType` enum value).
    AlarmActivate {
        /// Target member ID.
        member_id: u64,
        /// Non-zero alarm type (`1 = NOSPACE`, `2 = CORRUPT`).
        alarm: u8,
    },
    /// Deactivate matching cluster alarms (`0` acts as wildcard for either field).
    AlarmDeactivate {
        /// Target member ID (`0` matches all members).
        member_id: u64,
        /// Alarm type (`0` matches all alarm types).
        alarm: u8,
    },
    /// Upsert replicated metadata for cluster member `id`.
    MemberMetaUpsert {
        /// Internal consensus node ID.
        id: u32,
        /// Member metadata.
        meta: MemberMeta,
    },
    /// Remove replicated metadata for cluster member `id`.
    MemberMetaRemove {
        /// Internal consensus node ID.
        id: u32,
    },
    /// Deterministically allocate a monotonic member ID `>= min_id` and register its metadata.
    MemberAdd {
        /// Lower bound for the allocated ID (e.g., `max(current_voters) + 1`).
        min_id: u32,
        /// Member metadata (if `name` is empty, defaults to `node-{allocated_id}`).
        meta: MemberMeta,
    },
}

/// Reply produced by applying a [`Command`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// Reply to [`Command::Put`].
    Put(PutResp),
    /// Reply to [`Command::DeleteRange`].
    DeleteRange(DeleteRangeResp),
    /// Reply to [`Command::Txn`].
    Txn(TxnResp),
    /// Reply to [`Command::Compact`].
    Compact {
        /// Current store revision.
        revision: i64,
    },
    /// Reply to [`Command::LeaseGrant`].
    LeaseGrant {
        /// Current store revision.
        revision: i64,
        /// Granted lease ID.
        id: i64,
        /// Granted TTL in seconds.
        ttl_secs: i64,
        /// Initial fencing epoch (`1`).
        epoch: u64,
    },
    /// Reply to [`Command::LeaseRevoke`].
    LeaseRevoke {
        /// Store revision after revoking the lease.
        revision: i64,
    },
    /// Reply to [`Command::LeaseKeepAlive`].
    LeaseKeepAlive {
        /// Current store revision.
        revision: i64,
        /// Lease ID.
        id: i64,
        /// Granted TTL in seconds (`0` if lease not found / expired).
        ttl_secs: i64,
        /// Updated fencing epoch (`0` if not found).
        epoch: u64,
    },
    /// Reply to [`Command::LeaseExpire`].
    LeaseExpire {
        /// Store revision after processing the expiration.
        revision: i64,
        /// Whether the lease actually expired (false if already gone or renewed).
        expired: bool,
    },
    /// Reply to [`Command::AlarmActivate`] or [`Command::AlarmDeactivate`].
    Alarm {
        /// Current store revision.
        revision: i64,
        /// Alarms activated or deactivated by the command.
        alarms: Vec<(u64, u8)>,
    },
    /// Reply to [`Command::MemberMetaUpsert`] or [`Command::MemberMetaRemove`].
    MemberMeta {
        /// Current store revision.
        revision: i64,
    },
    /// Reply to [`Command::MemberAdd`] carrying the deterministically allocated member ID.
    MemberAdd {
        /// Current store revision.
        revision: i64,
        /// Allocated internal consensus node ID.
        id: u32,
        /// Final stored metadata (with default name populated if omitted).
        meta: MemberMeta,
    },
}

/// Lease lifecycle notification emitted alongside [`Applied`] for the local expiry scheduler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseChange {
    /// Lease created or renewed with a new fencing epoch.
    Active {
        /// Lease ID.
        id: i64,
        /// Advisory TTL in seconds.
        ttl_secs: i64,
        /// Current fencing epoch.
        epoch: u64,
    },
    /// Lease revoked or expired.
    Removed {
        /// Lease ID.
        id: i64,
    },
}

/// Outcome of applying one [`Command`] to [`crate::Store`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    /// Store revision after the command executed.
    pub revision: i64,
    /// Command reply.
    pub reply: Reply,
    /// Mutation events generated at `revision`, in sub-revision order.
    pub events: Vec<MvccEvent>,
    /// Lease lifecycle change, if any.
    pub lease_change: Option<LeaseChange>,
    /// New compacted revision if this command was `Compact`.
    pub compacted_rev: Option<i64>,
}

impl Command {
    /// Encodes this command into deterministic binary wire bytes for consensus replication.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        crate::codec::encode_command(self)
    }

    /// Decodes a command from bytes produced by [`Self::encode`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidCommand`] if the bytes are truncated or malformed.
    pub fn decode(bytes: &[u8]) -> Result<Self, crate::Error> {
        crate::codec::decode_command(bytes)
    }

    /// Returns `true` if this command can grow MVCC storage via a `Put` in any branch.
    #[must_use]
    pub fn is_quota_checked_write(&self) -> bool {
        matches!(self, Self::Put(_)) || matches!(self, Self::Txn(r) if txn_has_put(r))
    }

    /// Returns `true` if this command unconditionally executes a `Put` regardless of MVCC state.
    #[must_use]
    pub fn always_puts(&self) -> bool {
        matches!(self, Self::Put(_)) || matches!(self, Self::Txn(r) if txn_always_puts(r))
    }

    /// Approximate upper bound on additional MVCC storage bytes this command may add.
    #[must_use]
    pub fn estimated_write_bytes(&self) -> u64 {
        match self {
            Self::Put(p) => (p.key.len() + p.value.len() + 48) as u64,
            Self::Txn(t) => estimate_txn_write_bytes(t),
            _ => 0,
        }
    }
}

fn ops_put(ops: &[TxnOp], unconditional: bool) -> bool {
    ops.iter().any(|op| match op {
        TxnOp::Put(_) => true,
        TxnOp::Txn(sub) => {
            if unconditional {
                txn_always_puts(sub)
            } else {
                txn_has_put(sub)
            }
        }
        TxnOp::Range(_) | TxnOp::DeleteRange(_) => false,
    })
}

fn txn_has_put(t: &TxnReq) -> bool {
    ops_put(&t.success, false) || ops_put(&t.failure, false)
}

fn txn_always_puts(t: &TxnReq) -> bool {
    if t.compare.is_empty() {
        ops_put(&t.success, true)
    } else {
        ops_put(&t.success, true) && ops_put(&t.failure, true)
    }
}

fn estimate_txn_write_bytes(t: &TxnReq) -> u64 {
    let branch_bytes = |ops: &[TxnOp]| -> u64 {
        ops.iter().fold(0u64, |acc, op| match op {
            TxnOp::Put(p) => acc.saturating_add((p.key.len() + p.value.len() + 48) as u64),
            TxnOp::Txn(sub) => acc.saturating_add(estimate_txn_write_bytes(sub)),
            TxnOp::Range(_) | TxnOp::DeleteRange(_) => acc,
        })
    };
    branch_bytes(&t.success).max(branch_bytes(&t.failure))
}

//! Pure, synchronous, deterministic MVCC key-value state machine.
//!
//! [`Store`] owns all revision numbers, historical key generations, transactions,
//! compaction state, and epoch-fenced leases without touching wall clocks, randomness,
//! network, or disk. Every replica applying the same committed [`Command`] stream
//! converges to bit-for-bit identical state.

mod codec;
mod command;
mod compact;
mod key_index;
mod lease;
mod membership;
mod range;
mod snapshot;
mod store;
mod txn;
mod types;

pub use command::{
    Applied, Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq,
    DeleteRangeResp, HashKvResp, LeaseChange, MemberMeta, PutReq, PutResp, RangeReq, RangeResp,
    Reply, SortOrder, SortTarget, TxnOp, TxnOpResp, TxnReq, TxnResp,
};
pub use compact::CompactGarbage;
pub use lease::{LeaseInfo, MAX_LEASE_TTL};
pub use snapshot::{
    SNAPSHOT_MAGIC, SnapshotError, StoreSnapshot, decode_snapshot, decode_snapshot_body,
    encode_framed_snapshot, encode_snapshot, encode_snapshot_body_into, encode_snapshot_view,
};
pub use store::Store;
pub use types::{Error, EventKind, KeyRange, KeyValue, MvccEvent, Revision};

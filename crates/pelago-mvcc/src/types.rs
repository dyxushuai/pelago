//! Core domain types for the MVCC store.

use std::ops::Bound;

use bytes::Bytes;
use thiserror::Error;

/// Monotonic two-part MVCC revision matching etcd v3's `(main, sub)` semantics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision {
    /// Global revision incremented once per mutating command.
    pub main: i64,
    /// Sub-revision incremented per individual mutation within a transaction.
    pub sub: i64,
}

impl Revision {
    /// Creates a revision `(main, sub)`.
    #[must_use]
    pub const fn new(main: i64, sub: i64) -> Self {
        Self { main, sub }
    }
}

/// etcd v3 key range specification.
///
/// - Empty `range_end`: single key `key`.
/// - `key == [0]` and `range_end == [0]`: all keys.
/// - `range_end == [0]`: all keys `>= key`.
/// - Otherwise: half-open interval `[key, range_end)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRange {
    /// Lower bound key (or exact key when `range_end` is empty).
    pub key: Bytes,
    /// Exclusive upper bound, empty for single-key, or `[0]` for unbounded upper end.
    pub range_end: Bytes,
}

pub(crate) type KeyBounds<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

impl KeyRange {
    /// Creates a new [`KeyRange`].
    #[must_use]
    pub fn new(key: impl Into<Bytes>, range_end: impl Into<Bytes>) -> Self {
        Self { key: key.into(), range_end: range_end.into() }
    }

    /// Creates a single-key range.
    #[must_use]
    pub fn single(key: impl Into<Bytes>) -> Self {
        Self { key: key.into(), range_end: Bytes::new() }
    }

    /// Creates an all-keys range (`\0` to `\0`).
    #[must_use]
    pub fn all() -> Self {
        Self { key: Bytes::from_static(b"\0"), range_end: Bytes::from_static(b"\0") }
    }

    /// Computes the etcd prefix `range_end` for a non-empty `prefix`, or `[0]` if all `0xff`.
    #[must_use]
    pub fn prefix(prefix: impl Into<Bytes>) -> Self {
        let key: Bytes = prefix.into();
        let end = prefix_end(&key);
        Self { key, range_end: end }
    }

    /// Returns whether `candidate` falls within this range.
    #[must_use]
    pub fn matches(&self, candidate: &[u8]) -> bool {
        if self.range_end.is_empty() {
            return candidate == self.key.as_ref();
        }
        if self.range_end.as_ref() == b"\0" {
            if self.key.as_ref() == b"\0" {
                return true;
            }
            return candidate >= self.key.as_ref();
        }
        candidate >= self.key.as_ref() && candidate < self.range_end.as_ref()
    }

    /// Returns borrowed `BTreeMap::range` bounds equivalent to [`Self::matches`], or `None` if empty.
    pub(crate) fn slice_bounds<'a>(key: &'a [u8], range_end: &'a [u8]) -> Option<KeyBounds<'a>> {
        if range_end.is_empty() {
            return Some((Bound::Included(key), Bound::Included(key)));
        }
        if range_end == b"\0" {
            return Some(if key == b"\0" {
                (Bound::Unbounded, Bound::Unbounded)
            } else {
                (Bound::Included(key), Bound::Unbounded)
            });
        }
        (key < range_end).then_some((Bound::Included(key), Bound::Excluded(range_end)))
    }

    /// Returns `BTreeMap::range` bounds equivalent to [`Self::matches`], or `None` if empty.
    pub(crate) fn btree_bounds(&self) -> Option<KeyBounds<'_>> {
        Self::slice_bounds(&self.key, &self.range_end)
    }
}

/// Computes the exclusive upper bound for all keys starting with `prefix`.
#[must_use]
pub fn prefix_end(prefix: &[u8]) -> Bytes {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xff {
            end[i] += 1;
            end.truncate(i + 1);
            return Bytes::from(end);
        }
    }
    Bytes::from_static(b"\0")
}

/// A versioned key-value entry matching `mvccpb.KeyValue`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyValue {
    /// Key bytes (non-empty).
    pub key: Bytes,
    /// Revision when this key's current generation was created.
    pub create_revision: i64,
    /// Revision of the last modification to this key.
    pub mod_revision: i64,
    /// Monotonic version within the current generation (1 on creation, 0 on tombstone).
    pub version: i64,
    /// Value payload bytes.
    pub value: Bytes,
    /// Attached lease ID, or `0` if none.
    pub lease: i64,
}

/// Kind of MVCC watch event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    /// Key created or updated.
    Put,
    /// Key deleted or expired via lease.
    Delete,
}

/// A single mutation event emitted for watches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvccEvent {
    /// Event kind (`Put` or `Delete`).
    pub kind: EventKind,
    /// Post-mutation key-value (for `Delete`, `mod_revision` is the deletion revision).
    pub kv: KeyValue,
    /// Pre-mutation key-value, if the key existed before this event.
    pub prev_kv: Option<KeyValue>,
}

/// Deterministic errors returned by [`crate::Store`] operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum Error {
    /// Key must not be empty.
    #[error("key is not provided")]
    EmptyKey,
    /// Requested revision has been compacted away.
    #[error("required revision has been compacted (compacted at {compacted_rev})")]
    Compacted {
        /// Current compacted revision.
        compacted_rev: i64,
    },
    /// Requested revision is greater than the store's current revision.
    #[error("required revision is a future revision (current {current_rev})")]
    FutureRevision {
        /// Current store revision.
        current_rev: i64,
    },
    /// Transaction writes the same key more than once.
    #[error("duplicate key given in txn request")]
    DuplicateKey,
    /// `ignore_value` or `ignore_lease` requested on a non-existent key.
    #[error("key not found")]
    KeyNotFound,
    /// Referenced lease does not exist.
    #[error("requested lease not found: {0}")]
    LeaseNotFound(i64),
    /// Requested explicit lease ID already exists.
    #[error("requested lease already exists: {0}")]
    LeaseAlreadyExists(i64),
    /// Lease TTL must be positive.
    #[error("lease TTL must be positive, got {0}")]
    InvalidTtl(i64),
    /// Lease TTL exceeds `MAX_LEASE_TTL` (9_000_000_000s, matching upstream etcd v3).
    #[error("too large lease TTL: {0}")]
    LeaseTtlTooLarge(i64),
    /// Backend storage space quota is exhausted (`NOSPACE` alarm active).
    #[error("mvcc: database space exceeded")]
    NoSpace,
    /// Requested explicit lease ID must be non-negative.
    #[error("invalid lease ID: {0}")]
    InvalidLeaseId(i64),
    /// Nested transaction exceeded maximum nesting depth.
    #[error("transaction nesting depth exceeded")]
    TxnTooDeep,
    /// Encoded command bytes were malformed.
    #[error("invalid command encoding: {0}")]
    InvalidCommand(&'static str),
}

//! Binary snapshot codec for [`Store`] with magic header and CRC32 integrity verification.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;

use crate::codec::Reader;
use crate::command::MemberMeta;
use crate::compact::CompactGarbage;
use crate::key_index::{KeyHistory, RevKeys, VersionEntry};
use crate::lease::{LeaseRecord, LeaseTable, MAX_LEASE_TTL};
use crate::store::Store;
use crate::types::{Error, KeyValue, Revision};

/// Snapshot format magic prefix and version byte (`PLGSNAP` + version `5`).
pub const SNAPSHOT_MAGIC: &[u8; 8] = b"PLGSNAP\x05";

/// Lightweight, `Send`-able point-in-time view of [`Store`] for off-thread snapshot encoding.
#[derive(Clone, Debug)]
pub struct StoreSnapshot {
    pub(crate) revision: i64,
    pub(crate) compacted_rev: i64,
    pub(crate) keys: BTreeMap<Bytes, KeyHistory>,
    pub(crate) leases: LeaseTable,
    pub(crate) alarms: BTreeSet<(u64, u8)>,
    pub(crate) member_meta: BTreeMap<u32, MemberMeta>,
    pub(crate) next_member_id: u32,
    pub(crate) pending_reconfigs: Vec<(u64, Vec<u32>)>,
}

impl Store {
    fn snapshot_view_raw(&self) -> StoreSnapshot {
        StoreSnapshot {
            revision: self.revision,
            compacted_rev: self.compacted_rev,
            keys: self.keys.clone(),
            leases: self.leases.clone(),
            alarms: self.alarms.clone(),
            member_meta: self.member_meta.clone(),
            next_member_id: self.next_member_id,
            pending_reconfigs: self.pending_reconfigs.clone(),
        }
    }

    /// Captures a lightweight point-in-time view of this store for off-thread snapshot encoding.
    ///
    /// Flushes any pending deferred compaction first so unpruned `< compacted_rev` entries can
    /// never leak into snapshots, then shares per-key history buffers via `Arc` (zero value-byte
    /// copying) and omits the transient `rev_index`, which is reconstructed during snapshot decode.
    #[must_use]
    pub fn snapshot_view(&mut self) -> StoreSnapshot {
        self.flush_compaction();
        self.snapshot_view_raw()
    }
}

/// Errors decoding a binary MVCC snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum SnapshotError {
    /// Snapshot header does not match [`SNAPSHOT_MAGIC`].
    #[error("invalid snapshot magic header")]
    BadMagic,
    /// Trailing CRC32 checksum mismatch.
    #[error("snapshot checksum mismatch")]
    BadChecksum,
    /// Unexpected end of buffer or malformed record.
    #[error("corrupt snapshot payload: {0}")]
    Corrupt(&'static str),
}

impl From<Error> for SnapshotError {
    fn from(e: Error) -> Self {
        match e {
            Error::InvalidCommand(msg) => Self::Corrupt(msg),
            _ => Self::Corrupt("malformed snapshot field"),
        }
    }
}

/// Encodes the full MVCC store (history, compaction point, leases, and membership) with a CRC32 trailer.
#[must_use]
pub fn encode_snapshot(store: &Store) -> Bytes {
    if store.has_pending_compaction() {
        let mut flushed = store.clone();
        flushed.flush_compaction();
        encode_snapshot_view(&flushed.snapshot_view_raw())
    } else {
        encode_snapshot_view(&store.snapshot_view_raw())
    }
}

/// Encodes a [`StoreSnapshot`] captured by [`Store::snapshot_view`] with a CRC32 trailer.
#[must_use]
pub fn encode_snapshot_view(snap: &StoreSnapshot) -> Bytes {
    encode_framed_snapshot(&[SNAPSHOT_MAGIC], snap)
}

/// Stream-encodes `prefixes` + unframed [`StoreSnapshot`] body + trailing CRC32 in one
/// exact-sized buffer allocation, then runs a single SIMD CRC32 pass over the contiguous slice.
#[must_use]
pub fn encode_framed_snapshot(prefixes: &[&[u8]], snap: &StoreSnapshot) -> Bytes {
    let prefix_len: usize = prefixes.iter().map(|p| p.len()).sum();
    let total = prefix_len + snapshot_body_encoded_len(snap) + 4;
    let mut buf = BytesMut::with_capacity(total);
    for p in prefixes {
        buf.put_slice(p);
    }
    encode_snapshot_body_into_sized(snap, &mut buf);
    let crc = crc32fast::hash(&buf);
    buf.put_u32_le(crc);
    buf.freeze()
}

/// Appends the unframed [`StoreSnapshot`] body into `buf` for outer-framed callers such as node snapshots.
pub fn encode_snapshot_body_into(snap: &StoreSnapshot, buf: &mut BytesMut) {
    buf.reserve(snapshot_body_encoded_len(snap));
    encode_snapshot_body_into_sized(snap, buf);
}

#[inline]
fn put_snap_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32_le(u32::try_from(b.len()).expect("snapshot field exceeds u32::MAX"));
    buf.put_slice(b);
}

#[inline]
fn put_snap_str_vec(buf: &mut BytesMut, items: &[String]) {
    buf.put_u32_le(u32::try_from(items.len()).expect("too many strings"));
    for s in items {
        put_snap_bytes(buf, s.as_bytes());
    }
}

fn snapshot_body_encoded_len(snap: &StoreSnapshot) -> usize {
    let mut len = 8 + 8 + 8 + 8 + 4; // rev, compacted, next_id, next_epoch, lease_count
    for rec in snap.leases.raw_leases().values() {
        len += 8 + 8 + 8 + 4;
        for k in &rec.keys {
            len += 4 + k.len();
        }
    }
    len += 4; // key_count
    for (key, hist) in &snap.keys {
        len += 4 + key.len() + 4;
        for (_, entry) in hist.iter_entries() {
            len += 16 + 1;
            match entry {
                VersionEntry::Put(kv) => len += 32 + 4 + kv.value.len(),
                VersionEntry::Delete { .. } => len += 8,
            }
        }
    }
    len += 4 + snap.alarms.len() * 9;
    len += 4 + 4; // next_member_id + meta_count
    for meta in snap.member_meta.values() {
        len += 4 + 4 + meta.name.len() + 4 + 4 + 1;
        for u in &meta.peer_urls {
            len += 4 + u.len();
        }
        for u in &meta.client_urls {
            len += 4 + u.len();
        }
    }
    len += 4; // pending_reconfigs
    for (_, voters) in &snap.pending_reconfigs {
        len += 8 + 4 + voters.len() * 4;
    }
    len
}

fn encode_snapshot_body_into_sized(snap: &StoreSnapshot, buf: &mut BytesMut) {
    buf.put_i64_le(snap.revision);
    buf.put_i64_le(snap.compacted_rev);

    // Leases
    buf.put_i64_le(snap.leases.next_id());
    buf.put_u64_le(snap.leases.next_epoch());
    let raw_leases = snap.leases.raw_leases();
    buf.put_u32_le(u32::try_from(raw_leases.len()).expect("too many leases"));
    for rec in raw_leases.values() {
        buf.put_i64_le(rec.id);
        buf.put_i64_le(rec.ttl_secs);
        buf.put_u64_le(rec.epoch);
        buf.put_u32_le(u32::try_from(rec.keys.len()).expect("too many lease keys"));
        for k in &rec.keys {
            put_snap_bytes(buf, k);
        }
    }

    // Keys + MVCC histories
    buf.put_u32_le(u32::try_from(snap.keys.len()).expect("too many keys"));
    for (key, hist) in &snap.keys {
        put_snap_bytes(buf, key);
        buf.put_u32_le(u32::try_from(hist.len()).expect("too many history entries"));
        for (rev, entry) in hist.iter_entries() {
            buf.put_i64_le(rev.main);
            buf.put_i64_le(rev.sub);
            match entry {
                VersionEntry::Put(kv) => {
                    buf.put_u8(1);
                    buf.put_i64_le(kv.create_revision);
                    buf.put_i64_le(kv.mod_revision);
                    buf.put_i64_le(kv.version);
                    buf.put_i64_le(kv.lease);
                    put_snap_bytes(buf, &kv.value);
                }
                VersionEntry::Delete { mod_revision } => {
                    buf.put_u8(2);
                    buf.put_i64_le(*mod_revision);
                }
            }
        }
    }

    // Alarms
    buf.put_u32_le(u32::try_from(snap.alarms.len()).expect("too many alarms"));
    for &(member_id, alarm) in &snap.alarms {
        buf.put_u64_le(member_id);
        buf.put_u8(alarm);
    }

    // Replicated member metadata, monotonic ID allocator, and pending reconfig activations
    buf.put_u32_le(snap.next_member_id);
    buf.put_u32_le(
        u32::try_from(snap.member_meta.len()).expect("too many member metadata entries"),
    );
    for (&id, meta) in &snap.member_meta {
        buf.put_u32_le(id);
        put_snap_bytes(buf, meta.name.as_bytes());
        put_snap_str_vec(buf, &meta.peer_urls);
        put_snap_str_vec(buf, &meta.client_urls);
        buf.put_u8(u8::from(meta.is_learner));
    }
    buf.put_u32_le(
        u32::try_from(snap.pending_reconfigs.len()).expect("too many pending reconfigs"),
    );
    for (from, voters) in &snap.pending_reconfigs {
        buf.put_u64_le(*from);
        buf.put_u32_le(u32::try_from(voters.len()).expect("too many voters"));
        for &id in voters {
            buf.put_u32_le(id);
        }
    }
}

/// Decodes and verifies a snapshot produced by [`encode_snapshot`].
///
/// # Errors
///
/// Returns [`SnapshotError`] if the header, CRC32 checksum, or payload is invalid.
pub fn decode_snapshot(input: &[u8]) -> Result<Store, SnapshotError> {
    if input.len() < SNAPSHOT_MAGIC.len() + 4 {
        return Err(SnapshotError::BadMagic);
    }
    let (body, trailer) = input.split_at(input.len() - 4);
    if &body[..SNAPSHOT_MAGIC.len()] != SNAPSHOT_MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let expected_crc = u32::from_le_bytes(trailer.try_into().expect("4-byte crc"));
    if crc32fast::hash(body) != expected_crc {
        return Err(SnapshotError::BadChecksum);
    }

    decode_snapshot_body(&body[SNAPSHOT_MAGIC.len()..])
}

/// Decodes an unframed [`StoreSnapshot`] body encoded by [`encode_snapshot_body_into`].
///
/// # Errors
///
/// Returns [`SnapshotError::Corrupt`] if the payload is truncated or violates invariants.
pub fn decode_snapshot_body(body: &[u8]) -> Result<Store, SnapshotError> {
    let mut r = Reader::new(body);
    let revision = r.i64()?;
    let compacted_rev = r.i64()?;
    if revision < 1 || compacted_rev < 0 || compacted_rev > revision {
        return Err(SnapshotError::Corrupt("invalid revision or compacted_rev bounds"));
    }

    let next_id = r.i64()?;
    let next_epoch = r.u64()?;
    if next_epoch < 1 {
        return Err(SnapshotError::Corrupt("invalid lease next_epoch"));
    }
    let lease_count = r.u32()? as usize;
    let mut raw_leases = BTreeMap::new();
    for _ in 0..lease_count {
        let id = r.i64()?;
        let ttl_secs = r.i64()?;
        let epoch = r.u64()?;
        if id <= 0 || ttl_secs <= 0 || ttl_secs > MAX_LEASE_TTL {
            return Err(SnapshotError::Corrupt("invalid lease id or ttl"));
        }
        if epoch == 0 || (epoch >= next_epoch && next_epoch < u64::MAX) {
            return Err(SnapshotError::Corrupt("invalid lease epoch"));
        }
        let key_count = r.u32()? as usize;
        let mut keys = BTreeSet::new();
        for _ in 0..key_count {
            keys.insert(r.bytes()?);
        }
        if raw_leases.insert(id, LeaseRecord { id, ttl_secs, epoch, keys }).is_some() {
            return Err(SnapshotError::Corrupt("duplicate lease id in snapshot"));
        }
    }

    let key_count = r.u32()? as usize;
    let mut keys = BTreeMap::new();
    let mut rev_entries: Vec<(Revision, Bytes)> = Vec::with_capacity(key_count.min(4096));
    let mut approx_bytes = 0usize;
    for _ in 0..key_count {
        let key = r.bytes()?;
        if key.is_empty() {
            return Err(SnapshotError::Corrupt("empty key in snapshot"));
        }
        let entry_count = r.u32()? as usize;
        if entry_count == 0 {
            return Err(SnapshotError::Corrupt("empty key history in snapshot"));
        }
        let mut entries = Vec::with_capacity(entry_count.min(64));
        let mut prev_rev: Option<Revision> = None;
        for _ in 0..entry_count {
            let main = r.i64()?;
            let sub = r.i64()?;
            if main <= 0 || main > revision {
                return Err(SnapshotError::Corrupt("entry revision out of bounds"));
            }
            let rev = Revision::new(main, sub);
            if prev_rev.is_some_and(|p| rev <= p) {
                return Err(SnapshotError::Corrupt("non-monotonic key history revisions"));
            }
            prev_rev = Some(rev);
            let tag = r.u8()?;
            let entry = match tag {
                1 => {
                    let create_revision = r.i64()?;
                    let mod_revision = r.i64()?;
                    let version = r.i64()?;
                    let lease = r.i64()?;
                    let value = r.bytes()?;
                    VersionEntry::Put(KeyValue {
                        key: key.clone(),
                        create_revision,
                        mod_revision,
                        version,
                        value,
                        lease,
                    })
                }
                2 => VersionEntry::Delete { mod_revision: r.i64()? },
                _ => return Err(SnapshotError::Corrupt("unknown entry tag")),
            };
            if main >= compacted_rev {
                rev_entries.push((rev, key.clone()));
            }
            entries.push((rev, entry));
        }
        let hist = KeyHistory::from_entries(entries);
        approx_bytes =
            approx_bytes.saturating_add(key.len()).saturating_add(hist.entries_approx_bytes());
        if keys.insert(key, hist).is_some() {
            return Err(SnapshotError::Corrupt("duplicate key in snapshot"));
        }
    }
    let alarm_count = r.u32()? as usize;
    let mut alarms = BTreeSet::new();
    for _ in 0..alarm_count {
        alarms.insert((r.u64()?, r.u8()?));
    }

    let next_member_id = r.u32()?;
    let meta_count = r.u32()? as usize;
    let mut member_meta = BTreeMap::new();
    for _ in 0..meta_count {
        let id = r.u32()?;
        let name = r.str()?;
        let peer_urls = r.str_vec()?;
        let client_urls = r.str_vec()?;
        let is_learner = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(SnapshotError::Corrupt("invalid is_learner bool")),
        };
        if member_meta.insert(id, MemberMeta { name, peer_urls, client_urls, is_learner }).is_some()
        {
            return Err(SnapshotError::Corrupt("duplicate member metadata in snapshot"));
        }
    }

    let pending_count = r.u32()? as usize;
    let mut pending_reconfigs = Vec::with_capacity(pending_count.min(16));
    for _ in 0..pending_count {
        let from = r.u64()?;
        let voter_count = r.u32()? as usize;
        let mut voters = Vec::with_capacity(voter_count.min(64));
        for _ in 0..voter_count {
            voters.push(r.u32()?);
        }
        pending_reconfigs.push((from, voters));
    }

    if !r.is_empty() {
        return Err(SnapshotError::Corrupt("trailing bytes"));
    }

    // Reconstruct rev_index in exact (main, sub) order.
    rev_entries.sort_unstable_by_key(|(rev, _)| *rev);
    let mut rev_index: BTreeMap<i64, RevKeys> = BTreeMap::new();
    for (rev, key) in rev_entries {
        rev_index
            .entry(rev.main)
            .and_modify(|rk| rk.push(key.clone()))
            .or_insert(RevKeys::One(key));
    }

    Ok(Store {
        revision,
        compacted_rev,
        keys,
        rev_index,
        leases: LeaseTable::from_raw(next_id, next_epoch, raw_leases),
        alarms,
        member_meta,
        next_member_id,
        pending_reconfigs,
        approx_bytes,
        pending_compact: None,
        garbage: CompactGarbage::default(),
    })
}

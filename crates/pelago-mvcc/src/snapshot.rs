//! Binary snapshot codec for [`Store`] with magic header and CRC32 integrity verification.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use thiserror::Error;

use crate::command::MemberMeta;
use crate::key_index::{KeyHistory, VersionEntry};
use crate::lease::{LeaseRecord, LeaseTable};
use crate::store::Store;
use crate::types::{KeyValue, Revision};

/// Snapshot format magic prefix and version byte (`PLGSNAP` + version `5`).
pub const SNAPSHOT_MAGIC: &[u8; 8] = b"PLGSNAP\x05";

/// Lightweight, `Send`-able point-in-time view of [`Store`] for off-thread snapshot encoding.
#[derive(Clone, Debug)]
pub struct StoreSnapshot {
    pub(crate) revision: i64,
    pub(crate) compacted_rev: i64,
    pub(crate) keys: BTreeMap<Bytes, Arc<KeyHistory>>,
    pub(crate) leases: LeaseTable,
    pub(crate) alarms: BTreeSet<(u64, u8)>,
    pub(crate) member_meta: BTreeMap<u32, MemberMeta>,
    pub(crate) next_member_id: u32,
    pub(crate) pending_reconfigs: Vec<(u64, Vec<u32>)>,
}

impl Store {
    /// Captures a lightweight point-in-time view of this store for off-thread snapshot encoding.
    ///
    /// Shares per-key history buffers via `Arc` (zero value-byte copying) and omits the
    /// transient `rev_index`, which is reconstructed during snapshot decode.
    #[must_use]
    pub fn snapshot_view(&self) -> StoreSnapshot {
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

/// Encodes the full MVCC store (history, compaction point, leases, and membership) with a CRC32 trailer.
#[must_use]
pub fn encode_snapshot(store: &Store) -> Bytes {
    encode_snapshot_view(&store.snapshot_view())
}

/// Encodes a [`StoreSnapshot`] captured by [`Store::snapshot_view`] with a CRC32 trailer.
#[must_use]
pub fn encode_snapshot_view(snap: &StoreSnapshot) -> Bytes {
    let mut buf = BytesMut::with_capacity(256);
    buf.put_slice(SNAPSHOT_MAGIC);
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
            put_bytes(&mut buf, k);
        }
    }

    // Keys + MVCC histories
    buf.put_u32_le(u32::try_from(snap.keys.len()).expect("too many keys"));
    for (key, hist) in &snap.keys {
        put_bytes(&mut buf, key);
        let entries = hist.entries();
        buf.put_u32_le(u32::try_from(entries.len()).expect("too many history entries"));
        for (rev, entry) in entries {
            buf.put_i64_le(rev.main);
            buf.put_i64_le(rev.sub);
            match entry {
                VersionEntry::Put(kv) => {
                    buf.put_u8(1);
                    buf.put_i64_le(kv.create_revision);
                    buf.put_i64_le(kv.mod_revision);
                    buf.put_i64_le(kv.version);
                    buf.put_i64_le(kv.lease);
                    put_bytes(&mut buf, &kv.value);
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
        put_str(&mut buf, &meta.name);
        put_str_vec(&mut buf, &meta.peer_urls);
        put_str_vec(&mut buf, &meta.client_urls);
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

    let crc = crc32fast::hash(&buf);
    buf.put_u32_le(crc);
    buf.freeze()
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

    let mut r = SnapReader::new(&body[SNAPSHOT_MAGIC.len()..]);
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
        if epoch == 0 || (epoch >= next_epoch && next_epoch < u64::MAX) {
            return Err(SnapshotError::Corrupt("invalid lease epoch"));
        }
        let key_count = r.u32()? as usize;
        let mut keys = BTreeSet::new();
        for _ in 0..key_count {
            keys.insert(r.bytes()?);
        }
        raw_leases.insert(id, LeaseRecord { id, ttl_secs, epoch, keys });
    }

    let key_count = r.u32()? as usize;
    let mut keys = BTreeMap::new();
    let mut rev_entries: BTreeMap<Revision, Bytes> = BTreeMap::new();
    let mut approx_bytes = 0usize;
    for _ in 0..key_count {
        let key = r.bytes()?;
        let entry_count = r.u32()? as usize;
        let mut entries = Vec::with_capacity(entry_count.min(64));
        let mut prev_rev: Option<Revision> = None;
        for _ in 0..entry_count {
            let main = r.i64()?;
            let sub = r.i64()?;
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
                rev_entries.insert(rev, key.clone());
            }
            entries.push((rev, entry));
        }
        let hist = KeyHistory::from_entries(entries);
        approx_bytes =
            approx_bytes.saturating_add(key.len()).saturating_add(hist.entries_approx_bytes());
        keys.insert(key, Arc::new(hist));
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
        member_meta.insert(id, MemberMeta { name, peer_urls, client_urls, is_learner });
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
    let mut rev_index: BTreeMap<i64, Vec<Bytes>> = BTreeMap::new();
    for (rev, key) in rev_entries {
        rev_index.entry(rev.main).or_default().push(key);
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
    })
}

fn put_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32_le(u32::try_from(b.len()).expect("snapshot slice exceeds u32::MAX"));
    buf.put_slice(b);
}

fn put_str(buf: &mut BytesMut, s: &str) {
    put_bytes(buf, s.as_bytes());
}

fn put_str_vec(buf: &mut BytesMut, items: &[String]) {
    buf.put_u32_le(u32::try_from(items.len()).expect("snapshot list exceeds u32::MAX"));
    for item in items {
        put_str(buf, item);
    }
}

struct SnapReader<'a> {
    buf: &'a [u8],
}

impl<'a> SnapReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], SnapshotError> {
        if self.buf.len() < n {
            return Err(SnapshotError::Corrupt("unexpected EOF"));
        }
        let (h, t) = self.buf.split_at(n);
        self.buf = t;
        Ok(h)
    }

    fn u8(&mut self) -> Result<u8, SnapshotError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, SnapshotError> {
        let b: [u8; 4] = self.take(4)?.try_into().expect("4 bytes");
        Ok(u32::from_le_bytes(b))
    }

    fn u64(&mut self) -> Result<u64, SnapshotError> {
        let b: [u8; 8] = self.take(8)?.try_into().expect("8 bytes");
        Ok(u64::from_le_bytes(b))
    }

    fn i64(&mut self) -> Result<i64, SnapshotError> {
        let b: [u8; 8] = self.take(8)?.try_into().expect("8 bytes");
        Ok(i64::from_le_bytes(b))
    }

    fn bytes(&mut self) -> Result<Bytes, SnapshotError> {
        let len = self.u32()? as usize;
        Ok(Bytes::copy_from_slice(self.take(len)?))
    }

    fn str(&mut self) -> Result<String, SnapshotError> {
        let len = self.u32()? as usize;
        let slice = self.take(len)?;
        std::str::from_utf8(slice)
            .map(ToOwned::to_owned)
            .map_err(|_| SnapshotError::Corrupt("invalid utf-8 in snapshot"))
    }

    fn str_vec(&mut self) -> Result<Vec<String>, SnapshotError> {
        let count = self.u32()? as usize;
        let mut out = Vec::with_capacity(count.min(64));
        for _ in 0..count {
            out.push(self.str()?);
        }
        Ok(out)
    }
}

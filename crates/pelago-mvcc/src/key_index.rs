//! Per-key chunked MVCC version history with CoW-free snapshot sealing, O(chunks) compaction,
//! and historical point lookup.

use std::sync::Arc;

use bytes::Bytes;

use crate::types::{EventKind, KeyValue, MvccEvent, Revision};

const CHUNK_SIZE: usize = 32;

pub(crate) type HistoryChunk = Arc<Vec<(Revision, VersionEntry)>>;

/// Compact per-revision key list avoiding a heap `Vec` allocation for single-key revisions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RevKeys {
    One(Bytes),
    Many(Vec<Bytes>),
}

impl RevKeys {
    pub(crate) fn push(&mut self, key: Bytes) {
        match self {
            Self::One(first) => {
                let prev = std::mem::replace(first, Bytes::new());
                *self = Self::Many(vec![prev, key]);
            }
            Self::Many(vec) => vec.push(key),
        }
    }

    pub(crate) fn as_slice(&self) -> &[Bytes] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Many(vec) => vec.as_slice(),
        }
    }
}

/// A single historical state entry for one key at a specific [`Revision`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VersionEntry {
    Put(KeyValue),
    Delete { mod_revision: i64 },
}

#[inline]
fn entry_bytes(e: &VersionEntry) -> usize {
    match e {
        VersionEntry::Put(kv) => 48usize.saturating_add(kv.value.len()),
        VersionEntry::Delete { .. } => 48,
    }
}

/// Ordered revision history for a single key stored as sealed immutable chunks plus an active tail.
///
/// Cloning [`KeyHistory`] during [`crate::Store::snapshot_view`] bumps only `Arc` refcounts. If a
/// subsequent write hits a shared tail chunk, the shared tail is sealed in O(1) without cloning
/// historical entries.
#[derive(Clone, Debug, Default)]
pub(crate) struct KeyHistory {
    /// Non-empty sealed chunks strictly ascending by [`Revision`].
    sealed: Vec<Arc<Vec<(Revision, VersionEntry)>>>,
    /// Active tail chunk (non-empty whenever `sealed` is non-empty).
    tail: Arc<Vec<(Revision, VersionEntry)>>,
    approx_bytes: usize,
    total_entries: usize,
}

impl PartialEq for KeyHistory {
    fn eq(&self, other: &Self) -> bool {
        self.total_entries == other.total_entries
            && self.approx_bytes == other.approx_bytes
            && self.iter_entries().eq(other.iter_entries())
    }
}

impl Eq for KeyHistory {}

impl KeyHistory {
    pub(crate) fn from_entries(entries: Vec<(Revision, VersionEntry)>) -> Self {
        if entries.is_empty() {
            return Self::default();
        }
        let total_entries = entries.len();
        let approx_bytes =
            entries.iter().fold(0usize, |acc, (_, e)| acc.saturating_add(entry_bytes(e)));
        let mut sealed = Vec::with_capacity(entries.len() / CHUNK_SIZE);
        let mut it = entries.into_iter();
        while it.len() > CHUNK_SIZE {
            sealed.push(Arc::new(it.by_ref().take(CHUNK_SIZE).collect()));
        }
        let tail = Arc::new(it.collect());
        Self { sealed, tail, approx_bytes, total_entries }
    }

    pub(crate) fn len(&self) -> usize {
        self.total_entries
    }

    pub(crate) fn iter_entries(&self) -> impl Iterator<Item = &(Revision, VersionEntry)> {
        self.sealed.iter().flat_map(|c| c.iter()).chain(self.tail.iter())
    }

    fn compacted_start(&self, compact_rev: i64) -> (usize, usize) {
        if let Some(&(first, _)) = self.tail.first()
            && first.main < compact_rev
        {
            let split = self.tail.partition_point(|(r, _)| r.main < compact_rev);
            let keep_from = match &self.tail[split - 1].1 {
                VersionEntry::Put(_) => split - 1,
                VersionEntry::Delete { .. } => split,
            };
            return (self.sealed.len(), keep_from);
        }
        let c_split = self.sealed.partition_point(|c| c[0].0.main < compact_rev);
        if c_split == 0 {
            return (0, 0);
        }
        let c_idx = c_split - 1;
        let chunk = &self.sealed[c_idx];
        let split = chunk.partition_point(|(r, _)| r.main < compact_rev);
        let keep_from = match &chunk[split - 1].1 {
            VersionEntry::Put(_) => split - 1,
            VersionEntry::Delete { .. } => split,
        };
        if keep_from >= chunk.len() { (c_idx + 1, 0) } else { (c_idx, keep_from) }
    }

    pub(crate) fn iter_entries_from(
        &self,
        compact_rev: i64,
    ) -> impl Iterator<Item = &(Revision, VersionEntry)> {
        let (first_chunk, first_idx) = self.compacted_start(compact_rev);
        let tail_start = if first_chunk == self.sealed.len() { first_idx } else { 0 };
        let sealed_iter = self.sealed[first_chunk..].iter().enumerate().flat_map(move |(i, c)| {
            let start = if i == 0 { first_idx } else { 0 };
            c[start..].iter()
        });
        sealed_iter.chain(self.tail[tail_start..].iter())
    }

    pub(crate) fn entries_approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    pub(crate) fn is_live(&self) -> bool {
        self.latest().is_some()
    }

    /// Returns the live [`KeyValue`] at the latest revision, if any.
    pub(crate) fn latest(&self) -> Option<&KeyValue> {
        let last = self.tail.last().or_else(|| self.sealed.last().and_then(|c| c.last()))?;
        match &last.1 {
            VersionEntry::Put(kv) => Some(kv),
            VersionEntry::Delete { .. } => None,
        }
    }

    /// Returns the live [`KeyValue`] as of `main_rev` (inclusive), if any.
    pub(crate) fn get_at(&self, main_rev: i64) -> Option<&KeyValue> {
        let chunk = if let Some(&(first, _)) = self.tail.first()
            && main_rev >= first.main
        {
            &self.tail
        } else {
            let c_idx = self.sealed.partition_point(|c| c[0].0.main <= main_rev);
            if c_idx == 0 {
                return None;
            }
            &self.sealed[c_idx - 1]
        };
        let idx = chunk.partition_point(|(r, _)| r.main <= main_rev);
        if idx == 0 {
            return None;
        }
        match &chunk[idx - 1].1 {
            VersionEntry::Put(kv) => Some(kv),
            VersionEntry::Delete { .. } => None,
        }
    }

    fn push_entry(&mut self, rev: Revision, entry: VersionEntry) {
        if self.tail.len() >= CHUNK_SIZE
            || (!self.tail.is_empty() && Arc::get_mut(&mut self.tail).is_none())
        {
            let prev = std::mem::replace(&mut self.tail, Arc::new(Vec::with_capacity(4)));
            if !prev.is_empty() {
                self.sealed.push(prev);
            }
        }
        let added = entry_bytes(&entry);
        let tail = Arc::make_mut(&mut self.tail);
        debug_assert!(
            tail.last()
                .or_else(|| self.sealed.last().and_then(|c| c.last()))
                .is_none_or(|(last, _)| *last < rev),
            "revisions must be strictly increasing"
        );
        tail.push((rev, entry));
        self.total_entries += 1;
        self.approx_bytes = self.approx_bytes.saturating_add(added);
    }

    /// Appends a new `Put` entry at `rev`.
    pub(crate) fn push_put(&mut self, rev: Revision, kv: KeyValue) {
        self.push_entry(rev, VersionEntry::Put(kv));
    }

    /// Appends a `Delete` tombstone at `rev`.
    pub(crate) fn push_delete(&mut self, rev: Revision) {
        self.push_entry(rev, VersionEntry::Delete { mod_revision: rev.main });
    }

    /// Emits all events for this key occurring at `main_rev`, with optional `prev_kv`.
    pub(crate) fn events_at(&self, key: &[u8], main_rev: i64, want_prev: bool) -> Vec<MvccEvent> {
        let first_chunk = self.sealed.partition_point(|c| c[c.len() - 1].0.main < main_rev);
        let mut prev_entry = if want_prev && first_chunk > 0 {
            self.sealed[first_chunk - 1].last().map(|(_, e)| e)
        } else {
            None
        };
        let mut out = Vec::new();
        let tail_opt = (!self.tail.is_empty()).then_some(&self.tail);
        for chunk in self.sealed[first_chunk..].iter().chain(tail_opt) {
            if chunk[0].0.main > main_rev {
                break;
            }
            let start = chunk.partition_point(|(r, _)| r.main < main_rev);
            let end = chunk.partition_point(|(r, _)| r.main <= main_rev);
            out.reserve(end.saturating_sub(start));
            for idx in start..end {
                let prev_kv = if want_prev {
                    let eff_prev = if idx > 0 { Some(&chunk[idx - 1].1) } else { prev_entry };
                    match eff_prev {
                        Some(VersionEntry::Put(kv)) => Some(kv.clone()),
                        _ => None,
                    }
                } else {
                    None
                };
                match &chunk[idx].1 {
                    VersionEntry::Put(kv) => {
                        out.push(MvccEvent { kind: EventKind::Put, kv: kv.clone(), prev_kv });
                    }
                    VersionEntry::Delete { mod_revision } => {
                        out.push(MvccEvent {
                            kind: EventKind::Delete,
                            kv: KeyValue {
                                key: Bytes::copy_from_slice(key),
                                create_revision: 0,
                                mod_revision: *mod_revision,
                                version: 0,
                                value: Bytes::new(),
                                lease: 0,
                            },
                            prev_kv,
                        });
                    }
                }
            }
            if want_prev {
                prev_entry = chunk.last().map(|(_, e)| e);
            }
        }
        out
    }

    pub(crate) fn needs_compact(&self, compact_rev: i64) -> bool {
        self.total_entries == 0 || self.compacted_start(compact_rev) != (0, 0)
    }

    pub(crate) fn compact_for_key(
        &mut self,
        key_len: usize,
        rev: i64,
        reclaimed: &mut usize,
        garbage: &mut Vec<HistoryChunk>,
    ) -> bool {
        if !self.needs_compact(rev) {
            return true;
        }
        let before = self.approx_bytes;
        let empty = self.compact(rev, garbage);
        *reclaimed = reclaimed.saturating_add(before.saturating_sub(self.approx_bytes));
        if empty {
            *reclaimed = reclaimed.saturating_add(key_len);
        }
        !empty
    }

    /// Compacts history strictly below `compact_rev`, moving dropped chunks into `garbage`.
    /// Returns `true` if no entries remain and the key can be removed.
    pub(crate) fn compact(&mut self, compact_rev: i64, garbage: &mut Vec<HistoryChunk>) -> bool {
        if let Some(&(first, _)) = self.tail.first()
            && first.main < compact_rev
        {
            let split = self.tail.partition_point(|(r, _)| r.main < compact_rev);
            let keep_from = match &self.tail[split - 1].1 {
                VersionEntry::Put(_) => split - 1,
                VersionEntry::Delete { .. } => split,
            };
            garbage.append(&mut self.sealed);
            if keep_from >= self.tail.len() {
                if !self.tail.is_empty() {
                    garbage.push(std::mem::take(&mut self.tail));
                }
                self.approx_bytes = 0;
                self.total_entries = 0;
                return true;
            }
            if keep_from > 0 {
                let rem = Arc::new(self.tail[keep_from..].to_vec());
                garbage.push(std::mem::replace(&mut self.tail, rem));
            }
            self.recount();
            return self.total_entries == 0;
        }

        let c_split = self.sealed.partition_point(|c| c[0].0.main < compact_rev);
        if c_split == 0 {
            return self.total_entries == 0;
        }
        let c_idx = c_split - 1;
        let mut drained_bytes = 0usize;
        let mut drained_count = 0usize;
        if c_idx > 0 {
            for c in self.sealed.drain(0..c_idx) {
                drained_count += c.len();
                for (_, e) in c.iter() {
                    drained_bytes = drained_bytes.saturating_add(entry_bytes(e));
                }
                garbage.push(c);
            }
        }
        let chunk = &self.sealed[0];
        let split = chunk.partition_point(|(r, _)| r.main < compact_rev);
        let keep_from = match &chunk[split - 1].1 {
            VersionEntry::Put(_) => split - 1,
            VersionEntry::Delete { .. } => split,
        };
        if keep_from >= chunk.len() {
            let removed = self.sealed.remove(0);
            drained_count += removed.len();
            for (_, e) in removed.iter() {
                drained_bytes = drained_bytes.saturating_add(entry_bytes(e));
            }
            garbage.push(removed);
        } else if keep_from > 0 {
            for (_, e) in &chunk[..keep_from] {
                drained_bytes = drained_bytes.saturating_add(entry_bytes(e));
            }
            drained_count += keep_from;
            Arc::make_mut(&mut self.sealed[0]).drain(0..keep_from);
        }
        self.total_entries = self.total_entries.saturating_sub(drained_count);
        self.approx_bytes = self.approx_bytes.saturating_sub(drained_bytes);
        self.total_entries == 0
    }

    fn recount(&mut self) {
        let mut count = 0usize;
        let mut bytes = 0usize;
        for (_, e) in self.iter_entries() {
            count += 1;
            bytes = bytes.saturating_add(entry_bytes(e));
        }
        self.total_entries = count;
        self.approx_bytes = bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv(rev: i64, ver: i64, val: &'static str) -> KeyValue {
        KeyValue {
            key: Bytes::from_static(b"k"),
            create_revision: 1,
            mod_revision: rev,
            version: ver,
            value: Bytes::from_static(val.as_bytes()),
            lease: 0,
        }
    }

    #[test]
    fn shared_tail_seals_without_cloning_and_preserves_cross_chunk_ops() {
        let mut hist = KeyHistory::default();
        for r in 1..=(CHUNK_SIZE as i64 + 5) {
            hist.push_put(Revision::new(r, 0), kv(r, r, "val"));
        }
        let snap = hist.clone();
        assert_eq!(Arc::strong_count(&hist.tail), 2);
        let tail_ptr = Arc::as_ptr(&hist.tail);

        // Mutating after snapshot_view clone seals the shared tail in-place without realloc/clone.
        hist.push_put(
            Revision::new(CHUNK_SIZE as i64 + 6, 0),
            kv(CHUNK_SIZE as i64 + 6, 99, "new"),
        );
        assert!(hist.sealed.iter().any(|c| Arc::as_ptr(c) == tail_ptr));
        assert_eq!(snap.len(), CHUNK_SIZE + 5);
        assert_eq!(hist.len(), CHUNK_SIZE + 6);

        // Cross-chunk historical get_at and events_at with prev_kv across chunk boundary.
        assert_eq!(hist.get_at(CHUNK_SIZE as i64).unwrap().mod_revision, CHUNK_SIZE as i64);
        assert_eq!(hist.get_at(CHUNK_SIZE as i64 + 1).unwrap().mod_revision, CHUNK_SIZE as i64 + 1);
        let evs = hist.events_at(b"k", CHUNK_SIZE as i64 + 1, true);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].prev_kv.as_ref().unwrap().mod_revision, CHUNK_SIZE as i64);

        // Compaction across sealed chunks keeps the single latest Put below compact_rev.
        let compact_rev = CHUNK_SIZE as i64 + 4;
        let mut garbage = Vec::new();
        assert!(hist.needs_compact(compact_rev));
        assert!(!hist.compact(compact_rev, &mut garbage));
        assert!(!hist.needs_compact(compact_rev));
        assert!(!garbage.is_empty());
        assert_eq!(hist.len(), 4);
        assert!(hist.get_at(compact_rev - 2).is_none());
        assert_eq!(hist.get_at(compact_rev - 1).unwrap().mod_revision, CHUNK_SIZE as i64 + 3);
        assert_eq!(hist.get_at(compact_rev).unwrap().mod_revision, compact_rev);
    }
}

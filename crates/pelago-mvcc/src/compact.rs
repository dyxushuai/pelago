//! Bounded incremental MVCC compaction and off-thread deallocation buffers.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;

use bytes::Bytes;

use crate::key_index::{HistoryChunk, RevKeys};
use crate::store::Store;
use crate::types::Error;

/// Opaque buffer of compacted history chunks and revision-index subtrees to drop off the hot loop.
#[derive(Debug, Default)]
pub struct CompactGarbage {
    evicted_revs: Vec<BTreeMap<i64, RevKeys>>,
    evicted_chunks: Vec<HistoryChunk>,
}

impl CompactGarbage {
    pub(crate) fn is_empty(&self) -> bool {
        self.evicted_revs.is_empty() && self.evicted_chunks.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingCompact {
    target_rev: i64,
    cursor: Option<Bytes>,
    touched: Option<Vec<Bytes>>,
}

impl Store {
    /// Returns `true` while an incremental compaction started via [`Self::apply_deferred_compact`]
    /// has unpruned keys remaining.
    #[must_use]
    pub fn has_pending_compaction(&self) -> bool {
        self.pending_compact.is_some()
    }

    /// Takes any accumulated [`CompactGarbage`] for deallocation on an off-loop worker thread.
    pub fn take_garbage(&mut self) -> Option<CompactGarbage> {
        (!self.garbage.is_empty()).then(|| std::mem::take(&mut self.garbage))
    }

    /// Prunes up to `max_keys` keys for an active deferred compaction.
    ///
    /// Returns `true` if more compaction work still remains.
    pub fn step_compaction(&mut self, max_keys: usize) -> bool {
        let Some(mut pc) = self.pending_compact.take() else {
            return false;
        };
        let rev = pc.target_rev;
        let mut reclaimed = 0usize;

        if let Some(touched) = &mut pc.touched {
            let take_n = touched.len().min(max_keys);
            let start = touched.len() - take_n;
            for key in touched.drain(start..) {
                if let Entry::Occupied(mut e) = self.keys.entry(key) {
                    let klen = e.key().len();
                    if !e.get_mut().compact_for_key(
                        klen,
                        rev,
                        &mut reclaimed,
                        &mut self.garbage.evicted_chunks,
                    ) {
                        e.remove();
                    }
                }
            }
            self.approx_bytes = self.approx_bytes.saturating_sub(reclaimed);
            if !touched.is_empty() {
                self.pending_compact = Some(pc);
                return true;
            }
            return false;
        }

        if max_keys == usize::MAX && pc.cursor.is_none() {
            let garbage = &mut self.garbage.evicted_chunks;
            self.keys.retain(|k, h| h.compact_for_key(k.len(), rev, &mut reclaimed, garbage));
            self.approx_bytes = self.approx_bytes.saturating_sub(reclaimed);
            return false;
        }

        let batch: Vec<Bytes> = match &pc.cursor {
            None => self.keys.keys().take(max_keys).cloned().collect(),
            Some(c) => self
                .keys
                .range::<[u8], _>((Bound::Excluded(c.as_ref()), Bound::Unbounded))
                .take(max_keys)
                .map(|(k, _)| k.clone())
                .collect(),
        };
        let full_batch = batch.len() == max_keys;
        if let Some(last) = batch.last() {
            pc.cursor = Some(last.clone());
        }
        for key in batch {
            if let Entry::Occupied(mut e) = self.keys.entry(key) {
                let klen = e.key().len();
                if !e.get_mut().compact_for_key(
                    klen,
                    rev,
                    &mut reclaimed,
                    &mut self.garbage.evicted_chunks,
                ) {
                    e.remove();
                }
            }
        }
        self.approx_bytes = self.approx_bytes.saturating_sub(reclaimed);
        if full_batch {
            self.pending_compact = Some(pc);
            return true;
        }
        false
    }

    /// Synchronously finishes any in-flight deferred compaction.
    pub fn flush_compaction(&mut self) {
        while self.step_compaction(usize::MAX) {}
    }

    pub(crate) fn compact_cmd(&mut self, rev: i64, sync: bool) -> Result<(), Error> {
        if rev > self.revision {
            return Err(Error::FutureRevision { current_rev: self.revision });
        }
        if rev <= self.compacted_rev {
            return Err(Error::Compacted { compacted_rev: self.compacted_rev });
        }
        self.compacted_rev = rev;
        let kept = self.rev_index.split_off(&rev);
        let evicted = std::mem::replace(&mut self.rev_index, kept);
        let had_pending = self.pending_compact.is_some();

        let touched = if !had_pending && evicted.len() * 2 < self.keys.len() {
            let mut seen = HashSet::new();
            for rk in evicted.values() {
                for k in rk.as_slice() {
                    seen.insert(k.clone());
                }
            }
            Some(seen.into_iter().collect())
        } else {
            None
        };
        self.garbage.evicted_revs.push(evicted);
        self.pending_compact = Some(PendingCompact { target_rev: rev, cursor: None, touched });
        if sync {
            self.flush_compaction();
            self.garbage = CompactGarbage::default();
        }
        Ok(())
    }
}

impl Clone for Store {
    fn clone(&self) -> Self {
        Self {
            revision: self.revision,
            compacted_rev: self.compacted_rev,
            keys: self.keys.clone(),
            rev_index: self.rev_index.clone(),
            leases: self.leases.clone(),
            alarms: self.alarms.clone(),
            member_meta: self.member_meta.clone(),
            next_member_id: self.next_member_id,
            pending_reconfigs: self.pending_reconfigs.clone(),
            approx_bytes: self.approx_bytes,
            pending_compact: self.pending_compact.clone(),
            garbage: CompactGarbage::default(),
        }
    }
}

impl PartialEq for Store {
    fn eq(&self, other: &Self) -> bool {
        self.revision == other.revision
            && self.compacted_rev == other.compacted_rev
            && self.keys == other.keys
            && self.rev_index == other.rev_index
            && self.leases == other.leases
            && self.alarms == other.alarms
            && self.member_meta == other.member_meta
            && self.next_member_id == other.next_member_id
            && self.pending_reconfigs == other.pending_reconfigs
            && self.approx_bytes == other.approx_bytes
            && self.pending_compact == other.pending_compact
    }
}

impl Eq for Store {}

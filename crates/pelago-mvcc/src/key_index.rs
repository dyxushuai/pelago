//! Per-key MVCC version history with compaction and historical point lookup.

use crate::types::{EventKind, KeyValue, MvccEvent, Revision};

/// A single historical state entry for one key at a specific [`Revision`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VersionEntry {
    Put(KeyValue),
    Delete { mod_revision: i64 },
}

/// Ordered revision history for a single key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct KeyHistory {
    /// Strictly ascending by [`Revision`].
    entries: Vec<(Revision, VersionEntry)>,
}

impl KeyHistory {
    pub(crate) fn from_entries(entries: Vec<(Revision, VersionEntry)>) -> Self {
        Self { entries }
    }

    pub(crate) fn entries(&self) -> &[(Revision, VersionEntry)] {
        &self.entries
    }

    pub(crate) fn entries_approx_bytes(&self) -> usize {
        let mut total = 0usize;
        for (_, e) in &self.entries {
            total = total.saturating_add(48);
            if let VersionEntry::Put(kv) = e {
                total = total.saturating_add(kv.value.len());
            }
        }
        total
    }

    pub(crate) fn needs_compact(&self, compact_rev: i64) -> bool {
        let split = self.entries.partition_point(|(r, _)| r.main < compact_rev);
        if split == 0 {
            return self.entries.is_empty();
        }
        let keep_from = match &self.entries[split - 1].1 {
            VersionEntry::Put(_) => split - 1,
            VersionEntry::Delete { .. } => split,
        };
        keep_from > 0 || self.entries.is_empty()
    }

    /// Returns the live [`KeyValue`] at the latest revision, if any.
    pub(crate) fn latest(&self) -> Option<&KeyValue> {
        match self.entries.last()? {
            (_, VersionEntry::Put(kv)) => Some(kv),
            (_, VersionEntry::Delete { .. }) => None,
        }
    }

    /// Returns the live [`KeyValue`] as of `main_rev` (inclusive), if any.
    pub(crate) fn get_at(&self, main_rev: i64) -> Option<&KeyValue> {
        let idx = self.entries.partition_point(|(r, _)| r.main <= main_rev);
        if idx == 0 {
            return None;
        }
        match &self.entries[idx - 1].1 {
            VersionEntry::Put(kv) => Some(kv),
            VersionEntry::Delete { .. } => None,
        }
    }

    /// Appends a new `Put` entry at `rev`.
    pub(crate) fn push_put(&mut self, rev: Revision, kv: KeyValue) {
        debug_assert!(
            self.entries.last().is_none_or(|(last, _)| *last < rev),
            "revisions must be strictly increasing"
        );
        self.entries.push((rev, VersionEntry::Put(kv)));
    }

    /// Appends a `Delete` tombstone at `rev`.
    pub(crate) fn push_delete(&mut self, rev: Revision) {
        debug_assert!(
            self.entries.last().is_none_or(|(last, _)| *last < rev),
            "revisions must be strictly increasing"
        );
        self.entries.push((rev, VersionEntry::Delete { mod_revision: rev.main }));
    }

    /// Emits all events for this key occurring at `main_rev`, with optional `prev_kv`.
    pub(crate) fn events_at(&self, key: &[u8], main_rev: i64, want_prev: bool) -> Vec<MvccEvent> {
        let start = self.entries.partition_point(|(r, _)| r.main < main_rev);
        let end = self.entries.partition_point(|(r, _)| r.main <= main_rev);
        let mut out = Vec::with_capacity(end.saturating_sub(start));
        for idx in start..end {
            let prev_kv = if want_prev && idx > 0 {
                match &self.entries[idx - 1].1 {
                    VersionEntry::Put(kv) => Some(kv.clone()),
                    VersionEntry::Delete { .. } => None,
                }
            } else {
                None
            };
            match &self.entries[idx].1 {
                VersionEntry::Put(kv) => {
                    out.push(MvccEvent { kind: EventKind::Put, kv: kv.clone(), prev_kv });
                }
                VersionEntry::Delete { mod_revision } => {
                    out.push(MvccEvent {
                        kind: EventKind::Delete,
                        kv: KeyValue {
                            key: bytes::Bytes::copy_from_slice(key),
                            create_revision: 0,
                            mod_revision: *mod_revision,
                            version: 0,
                            value: bytes::Bytes::new(),
                            lease: 0,
                        },
                        prev_kv,
                    });
                }
            }
        }
        out
    }

    /// Compacts history strictly below `compact_rev`.
    ///
    /// Preserves all entries with `rev.main >= compact_rev` (so `Range(compact_rev)` and
    /// `Watch(start_revision = compact_rev)` remain exact) plus at most the single latest
    /// `Put` entry strictly below `compact_rev` (so live keys and `prev_kv` at `compact_rev`
    /// remain intact). Returns `true` if no entries remain and the key can be removed.
    pub(crate) fn compact(&mut self, compact_rev: i64) -> bool {
        let split = self.entries.partition_point(|(r, _)| r.main < compact_rev);
        if split == 0 {
            return self.entries.is_empty();
        }
        let keep_from = match &self.entries[split - 1].1 {
            VersionEntry::Put(_) => split - 1,
            VersionEntry::Delete { .. } => split,
        };
        if keep_from > 0 {
            self.entries.drain(0..keep_from);
        }
        self.entries.is_empty()
    }
}

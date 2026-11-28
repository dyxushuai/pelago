//! Per-watcher filtering, historical replay, and per-stream watch ID allocation.

use std::collections::BTreeMap;

use pelago_mvcc::{EventKind, KeyRange, MvccEvent, Store};

use crate::{WatchMessage, WatchSink};

pub(crate) struct Watcher {
    pub(crate) id: i64,
    pub(crate) range: KeyRange,
    pub(crate) next_rev: i64,
    pub(crate) prev_kv: bool,
    pub(crate) progress_notify: bool,
    pub(crate) no_put: bool,
    pub(crate) no_delete: bool,
    pub(crate) sink: WatchSink,
}

impl Watcher {
    pub(crate) fn filter_events(&self, events: &[MvccEvent]) -> Vec<MvccEvent> {
        let mut out = Vec::new();
        for ev in events {
            match ev.kind {
                EventKind::Put if self.no_put => continue,
                EventKind::Delete if self.no_delete => continue,
                _ => {}
            }
            if !self.range.matches(&ev.kv.key) {
                continue;
            }
            out.push(MvccEvent {
                kind: ev.kind,
                kv: ev.kv.clone(),
                prev_kv: if self.prev_kv { ev.prev_kv.clone() } else { None },
            });
        }
        out
    }

    /// Replays `[from_rev, store.revision()]` via control frames (never dropped on full).
    /// Returns `false` if the receiver closed or `from_rev` was compacted.
    pub(crate) fn replay_range(&mut self, store: &Store, from_rev: i64) -> bool {
        let current_rev = store.revision();
        let compacted_rev = store.compacted_revision();
        if from_rev < compacted_rev {
            let _ = self.sink.send_control(WatchMessage::Canceled {
                watch_id: self.id,
                revision: current_rev,
                compact_revision: compacted_rev,
                reason: "mvcc: required revision has been compacted".to_owned(),
            });
            return false;
        }
        match store.events_since(from_rev, &self.range, self.prev_kv) {
            Ok(history) => {
                for (_rev, raw_events) in history {
                    let filtered = self.filter_events(&raw_events);
                    if filtered.is_empty() {
                        continue;
                    }
                    // Header.Revision must stay monotonic at `store.revision()` (matching upstream
                    // etcd v3 `watchable_store.go`), while each event retains its `mod_revision`.
                    if !self.sink.send_control(WatchMessage::Events {
                        watch_id: self.id,
                        revision: current_rev,
                        events: filtered,
                    }) {
                        return false;
                    }
                }
                self.next_rev = current_rev + 1;
                true
            }
            Err(_) => {
                let _ = self.sink.send_control(WatchMessage::Canceled {
                    watch_id: self.id,
                    revision: current_rev,
                    compact_revision: compacted_rev,
                    reason: "mvcc: required revision has been compacted".to_owned(),
                });
                false
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct StreamState {
    next_id: i64,
    pub(crate) sink: Option<WatchSink>,
    pub(crate) watchers: BTreeMap<i64, Watcher>,
}

impl StreamState {
    pub(crate) fn allocate_id(&mut self, requested: Option<i64>) -> Option<i64> {
        if let Some(id) = requested {
            if id < 0 || self.watchers.contains_key(&id) {
                return None;
            }
            if id > 0 {
                if id >= self.next_id {
                    self.next_id = id.saturating_add(1);
                }
                return Some(id);
            }
        }
        while self.watchers.contains_key(&self.next_id) || self.next_id < 0 {
            self.next_id = self.next_id.checked_add(1).unwrap_or(0);
        }
        let id = self.next_id;
        self.next_id = id.saturating_add(1);
        Some(id)
    }
}

//! Per-watcher filtering, historical replay, and per-stream watch ID allocation.

use std::collections::BTreeMap;
use std::sync::Arc;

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
    #[inline]
    pub(crate) fn accepts_kind(&self, kind: EventKind) -> bool {
        match kind {
            EventKind::Put => !self.no_put,
            EventKind::Delete => !self.no_delete,
        }
    }

    pub(crate) fn filter_events(&self, events: &[MvccEvent]) -> Vec<MvccEvent> {
        let mut out = Vec::new();
        for ev in events {
            if !self.accepts_kind(ev.kind) || !self.range.matches(&ev.kv.key) {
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
                        events: Arc::from(filtered),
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
        if let Some(id) = requested.filter(|&id| id != 0) {
            if id < 0 || self.watchers.contains_key(&id) {
                return None;
            }
            if id >= self.next_id {
                self.next_id = id.saturating_add(1);
            }
            return Some(id);
        }
        while self.watchers.contains_key(&self.next_id) || self.next_id < 0 {
            self.next_id = self.next_id.checked_add(1).unwrap_or(0);
        }
        let id = self.next_id;
        self.next_id = id.saturating_add(1);
        Some(id)
    }
}

impl crate::WatchHub {
    /// Reconciles active watchers after installing a peer snapshot into `store`.
    ///
    /// Watchers whose `next_rev` was compacted away are canceled with `compact_revision`;
    /// watchers whose `next_rev <= store.revision()` replay the missed revisions seamlessly.
    pub fn on_snapshot(&mut self, store: &Store) {
        let current_rev = store.revision();
        let prev_committed = self.last_committed_rev;
        self.last_committed_rev = self.last_committed_rev.max(current_rev);
        if self.streams.is_empty() {
            return;
        }
        let compacted_rev = store.compacted_revision();
        let mut unindex = Vec::new();
        for (&stream_id, stream) in &mut self.streams {
            let mut dead = Vec::new();
            for (&id, w) in &mut stream.watchers {
                let effective_next = w.next_rev.max(prev_committed + 1);
                if effective_next < compacted_rev {
                    let _ = w.sink.send_control(WatchMessage::Canceled {
                        watch_id: w.id,
                        revision: current_rev,
                        compact_revision: compacted_rev,
                        reason: "mvcc: required revision has been compacted".to_owned(),
                    });
                    dead.push(id);
                } else if effective_next <= current_rev && !w.replay_range(store, effective_next) {
                    dead.push(id);
                }
            }
            for id in dead {
                if let Some(w) = stream.watchers.remove(&id) {
                    unindex.push((stream_id, id, w.range));
                }
            }
        }
        for (stream_id, id, range) in unindex {
            self.index.remove(stream_id, id, &range);
        }
    }

    /// Cancels any active watcher whose next expected revision fell behind `compacted_rev`.
    pub fn on_compact(&mut self, current_rev: i64, compacted_rev: i64) {
        let mut unindex = Vec::new();
        for (&stream_id, stream) in &mut self.streams {
            let mut stale = Vec::new();
            for (&id, w) in &stream.watchers {
                let effective_next = w.next_rev.max(self.last_committed_rev + 1);
                if effective_next < compacted_rev {
                    stale.push(id);
                }
            }
            for id in stale {
                if let Some(w) = stream.watchers.remove(&id) {
                    let _ = w.sink.send_control(WatchMessage::Canceled {
                        watch_id: w.id,
                        revision: current_rev,
                        compact_revision: compacted_rev,
                        reason: "mvcc: required revision has been compacted".to_owned(),
                    });
                    unindex.push((stream_id, id, w.range));
                }
            }
        }
        for (stream_id, id, range) in unindex {
            self.index.remove(stream_id, id, &range);
        }
    }

    /// Sends a stream-wide progress notification (`watch_id = -1`, matching etcd v3's
    /// `WatchProgressRequest` broadcast semantics) to `sink`.
    pub fn send_stream_progress(
        &mut self,
        _stream_id: crate::StreamId,
        sink: &WatchSink,
        current_rev: i64,
    ) {
        let _ = sink.send_control(WatchMessage::Progress { watch_id: -1, revision: current_rev });
    }

    /// Emits periodic progress notifications to all watchers with `progress_notify = true`.
    pub fn broadcast_progress(&mut self, current_rev: i64) {
        let mut unindex = Vec::new();
        for (&stream_id, stream) in &mut self.streams {
            let mut dead = Vec::new();
            for (&id, w) in &stream.watchers {
                if !w.progress_notify {
                    continue;
                }
                if !w
                    .sink
                    .send_control(WatchMessage::Progress { watch_id: w.id, revision: current_rev })
                {
                    dead.push(id);
                }
            }
            for id in dead {
                if let Some(w) = stream.watchers.remove(&id) {
                    unindex.push((stream_id, id, w.range));
                }
            }
        }
        for (stream_id, id, range) in unindex {
            self.index.remove(stream_id, id, &range);
        }
    }
}

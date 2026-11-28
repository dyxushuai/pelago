//! Gap-free Watch hub over [`pelago_mvcc::Store`].
//!
//! [`WatchHub`] runs synchronously on the apply owner, so live watch delivery sees every
//! committed revision in exact consensus order without locks and without gaps or duplicates
//! across the historical-replay to live-stream boundary or across peer snapshot installation.

mod sink;

use std::collections::BTreeMap;

use pelago_mvcc::{EventKind, KeyRange, MvccEvent, Store};

use crate::sink::SendLiveError;
pub use crate::sink::{WatchReceiver, WatchSink, watch_channel};

/// Opaque identifier isolating each gRPC `Watch` stream's `watch_id` namespace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(pub u64);

/// Server-side event filter matching `WatchCreateRequest.FilterType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchFilter {
    /// Suppress `Put` events.
    NoPut,
    /// Suppress `Delete` events.
    NoDelete,
}

/// Parameters for creating a watcher.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchSpec {
    /// Optional client-requested watch ID (`None` or `Some(0)` allocates automatically).
    pub watch_id: Option<i64>,
    /// Key or range to watch.
    pub range: KeyRange,
    /// Revision to start watching from (`0` means current revision + 1).
    pub start_revision: i64,
    /// Include `prev_kv` on delivered events.
    pub prev_kv: bool,
    /// Emit periodic empty progress notifications.
    pub progress_notify: bool,
    /// Event kinds to suppress.
    pub filters: Vec<WatchFilter>,
}

/// Message delivered from [`WatchHub`] to a gRPC watch stream task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchMessage {
    /// Acknowledges watcher registration.
    Created {
        /// Assigned watch ID.
        watch_id: i64,
        /// Store revision when created.
        revision: i64,
    },
    /// Rejects an invalid `WatchCreateRequest` (e.g. empty key or duplicate `watch_id`).
    Rejected {
        /// Store revision when rejected.
        revision: i64,
        /// Human-readable rejection reason.
        reason: String,
    },
    /// One revision's matching events.
    Events {
        /// Target watch ID.
        watch_id: i64,
        /// Revision of the events.
        revision: i64,
        /// Filtered events in commit order.
        events: Vec<MvccEvent>,
    },
    /// Empty progress notification carrying the latest committed revision.
    Progress {
        /// Target watch ID.
        watch_id: i64,
        /// Current committed store revision.
        revision: i64,
    },
    /// Watcher was canceled by client, compaction, or slow-consumer eviction.
    Canceled {
        /// Target watch ID.
        watch_id: i64,
        /// Store revision at cancellation.
        revision: i64,
        /// Non-zero if canceled because `start_revision < compacted_rev`.
        compact_revision: i64,
        /// Human-readable cancellation reason.
        reason: String,
    },
    /// Fatal stream-level server error (e.g. replica fencing), instructing the gRPC layer
    /// to terminate the Watch stream with `codes.Unavailable` so clients fail over cleanly.
    StreamError {
        /// Human-readable error message.
        reason: String,
    },
}

struct Watcher {
    id: i64,
    range: KeyRange,
    next_rev: i64,
    prev_kv: bool,
    progress_notify: bool,
    no_put: bool,
    no_delete: bool,
    sink: WatchSink,
}

impl Watcher {
    fn filter_events(&self, events: &[MvccEvent]) -> Vec<MvccEvent> {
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
    fn replay_range(&mut self, store: &Store, from_rev: i64) -> bool {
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
struct StreamState {
    next_id: i64,
    sink: Option<WatchSink>,
    watchers: BTreeMap<i64, Watcher>,
}

impl StreamState {
    fn allocate_id(&mut self, requested: Option<i64>) -> Option<i64> {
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

/// Manages active watchers across isolated per-stream namespaces, historical catch-up,
/// live fanout, snapshot catch-up, and progress notifications.
#[derive(Default)]
pub struct WatchHub {
    streams: BTreeMap<StreamId, StreamState>,
}

impl std::fmt::Debug for WatchHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchHub")
            .field("active_streams", &self.streams.len())
            .field("active_watchers", &self.len())
            .finish()
    }
}

impl WatchHub {
    /// Creates an empty [`WatchHub`].
    #[must_use]
    pub fn new() -> Self {
        Self { streams: BTreeMap::new() }
    }

    /// Number of currently active live watchers across all streams.
    #[must_use]
    pub fn len(&self) -> usize {
        self.streams.values().map(|s| s.watchers.len()).sum()
    }

    /// Returns whether there are no active watchers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Registers a new watcher within `stream_id`'s isolated `watch_id` namespace, replaying
    /// any uncompacted historical events before attaching to live updates. Returns the assigned
    /// `watch_id`, or `-1` if rejected.
    pub fn create(
        &mut self,
        store: &Store,
        stream_id: StreamId,
        spec: WatchSpec,
        sink: WatchSink,
    ) -> i64 {
        let current_rev = store.revision();
        let compacted_rev = store.compacted_revision();

        if spec.range.key.is_empty() {
            let _ = sink.send_control(WatchMessage::Rejected {
                revision: current_rev,
                reason: "etcdserver: key is not provided".to_owned(),
            });
            return -1;
        }

        if spec.watch_id.is_some_and(|id| id < 0) {
            let _ = sink.send_control(WatchMessage::Rejected {
                revision: current_rev,
                reason: "etcdserver: invalid watch id".to_owned(),
            });
            return -1;
        }

        let stream = self.streams.entry(stream_id).or_default();
        stream.sink = Some(sink.clone());
        let watch_id = match stream.allocate_id(spec.watch_id) {
            Some(id) => id,
            None => {
                let _ = sink.send_control(WatchMessage::Rejected {
                    revision: current_rev,
                    reason: "etcdserver: duplicate watch id provided".to_owned(),
                });
                return -1;
            }
        };

        if !sink.send_control(WatchMessage::Created { watch_id, revision: current_rev }) {
            return watch_id;
        }

        if spec.start_revision > 0 && spec.start_revision < compacted_rev {
            let _ = sink.send_control(WatchMessage::Canceled {
                watch_id,
                revision: current_rev,
                compact_revision: compacted_rev,
                reason: "mvcc: required revision has been compacted".to_owned(),
            });
            return watch_id;
        }

        let no_put = spec.filters.contains(&WatchFilter::NoPut);
        let no_delete = spec.filters.contains(&WatchFilter::NoDelete);
        let mut watcher = Watcher {
            id: watch_id,
            range: spec.range,
            next_rev: if spec.start_revision > current_rev {
                spec.start_revision
            } else {
                current_rev + 1
            },
            prev_kv: spec.prev_kv,
            progress_notify: spec.progress_notify,
            no_put,
            no_delete,
            sink,
        };

        if spec.start_revision > 0
            && spec.start_revision <= current_rev
            && !watcher.replay_range(store, spec.start_revision)
        {
            return watch_id;
        }

        stream.watchers.insert(watch_id, watcher);
        watch_id
    }

    /// Cancels a watcher by `(stream_id, watch_id)` and emits a `Canceled` message if active.
    pub fn cancel(&mut self, stream_id: StreamId, watch_id: i64, current_rev: i64) -> bool {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return false;
        };
        let Some(w) = stream.watchers.remove(&watch_id) else {
            return false;
        };
        let _ = w.sink.send_control(WatchMessage::Canceled {
            watch_id: w.id,
            revision: current_rev,
            compact_revision: 0,
            reason: String::new(),
        });
        true
    }

    /// Removes all watchers and namespace state belonging to a closed client stream.
    pub fn drop_stream(&mut self, stream_id: StreamId) {
        self.streams.remove(&stream_id);
    }

    /// Sends a stream-level error frame to `sink` without mutating hub state.
    pub fn send_stream_error(sink: &WatchSink, reason: impl Into<String>) {
        let _ = sink.send_control(WatchMessage::StreamError { reason: reason.into() });
    }

    /// Terminates every active watch stream with a stream-level error (e.g. replica fencing),
    /// allowing gRPC clients like Go `client/v3` to reconnect and resume on healthy members.
    pub fn fail_all_streams(&mut self, reason: &str) {
        for (_, stream) in std::mem::take(&mut self.streams) {
            if let Some(sink) = stream.sink {
                let _ = sink.send_control(WatchMessage::StreamError { reason: reason.to_owned() });
            } else if let Some((_, w)) = stream.watchers.into_iter().next() {
                let _ =
                    w.sink.send_control(WatchMessage::StreamError { reason: reason.to_owned() });
            }
        }
    }

    /// Delivers committed events at `revision` to all matching live watchers.
    pub fn on_commit(&mut self, revision: i64, events: &[MvccEvent]) {
        if events.is_empty() || self.streams.is_empty() {
            return;
        }
        for stream in self.streams.values_mut() {
            let mut dead = Vec::new();
            for (&id, w) in &mut stream.watchers {
                if revision < w.next_rev {
                    continue;
                }
                let filtered = w.filter_events(events);
                w.next_rev = revision + 1;
                if filtered.is_empty() {
                    continue;
                }
                match w.sink.send_live(WatchMessage::Events {
                    watch_id: w.id,
                    revision,
                    events: filtered,
                }) {
                    Ok(()) => {}
                    Err(SendLiveError::Closed) => dead.push(id),
                    Err(SendLiveError::SlowConsumer) => {
                        let _ = w.sink.send_control(WatchMessage::Canceled {
                            watch_id: w.id,
                            revision,
                            compact_revision: 0,
                            reason: "watch slow consumer".to_owned(),
                        });
                        dead.push(id);
                    }
                }
            }
            for id in dead {
                stream.watchers.remove(&id);
            }
        }
    }

    /// Reconciles active watchers after installing a peer snapshot into `store`.
    ///
    /// Watchers whose `next_rev` was compacted away are canceled with `compact_revision`;
    /// watchers whose `next_rev <= store.revision()` replay the missed revisions seamlessly.
    pub fn on_snapshot(&mut self, store: &Store) {
        if self.streams.is_empty() {
            return;
        }
        let current_rev = store.revision();
        let compacted_rev = store.compacted_revision();
        for stream in self.streams.values_mut() {
            let mut dead = Vec::new();
            for (&id, w) in &mut stream.watchers {
                if w.next_rev < compacted_rev {
                    let _ = w.sink.send_control(WatchMessage::Canceled {
                        watch_id: w.id,
                        revision: current_rev,
                        compact_revision: compacted_rev,
                        reason: "mvcc: required revision has been compacted".to_owned(),
                    });
                    dead.push(id);
                } else if w.next_rev <= current_rev {
                    let from = w.next_rev;
                    if !w.replay_range(store, from) {
                        dead.push(id);
                    }
                }
            }
            for id in dead {
                stream.watchers.remove(&id);
            }
        }
    }

    /// Cancels any active watcher whose next expected revision fell behind `compacted_rev`.
    pub fn on_compact(&mut self, current_rev: i64, compacted_rev: i64) {
        for stream in self.streams.values_mut() {
            let mut stale = Vec::new();
            for (&id, w) in &stream.watchers {
                if w.next_rev < compacted_rev {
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
                }
            }
        }
    }

    /// Sends a stream-wide progress notification (`watch_id = -1`, matching etcd v3's
    /// `WatchProgressRequest` broadcast semantics) to `sink`.
    pub fn send_stream_progress(
        &mut self,
        _stream_id: StreamId,
        sink: &WatchSink,
        current_rev: i64,
    ) {
        let _ = sink.send_control(WatchMessage::Progress { watch_id: -1, revision: current_rev });
    }

    /// Emits periodic progress notifications to all watchers with `progress_notify = true`.
    pub fn broadcast_progress(&mut self, current_rev: i64) {
        for stream in self.streams.values_mut() {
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
                stream.watchers.remove(&id);
            }
        }
    }
}

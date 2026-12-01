//! Gap-free Watch hub over [`pelago_mvcc::Store`].
//!
//! [`WatchHub`] runs synchronously on the apply owner, so live watch delivery sees every
//! committed revision in exact consensus order without locks and without gaps or duplicates
//! across the historical-replay to live-stream boundary or across peer snapshot installation.

mod index;
mod sink;
mod watcher;

use std::collections::BTreeMap;
use std::sync::Arc;

use pelago_mvcc::{KeyRange, MvccEvent, Store};

use crate::index::WatchIndex;
use crate::sink::SendLiveError;
pub use crate::sink::{WatchReceiver, WatchSink, watch_channel};
use crate::watcher::{StreamState, Watcher};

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
    /// One revision's matching events (shared across matching watchers).
    Events {
        /// Target watch ID.
        watch_id: i64,
        /// Revision of the events.
        revision: i64,
        /// Filtered events in commit order.
        events: Arc<[MvccEvent]>,
    },
    /// Empty progress notification carrying the latest committed revision.
    Progress {
        /// Target watch ID.
        watch_id: i64,
        /// Current committed store revision.
        revision: i64,
    },
    /// Watcher was canceled by client or compaction.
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
    /// Fatal stream-level server error (e.g. replica fencing or slow consumer), instructing
    /// the gRPC layer to terminate the Watch stream with `codes.Unavailable` so clients fail
    /// over or reconnect and resume from their last processed revision without silent cancels.
    StreamError {
        /// Human-readable error message.
        reason: String,
    },
}

/// Manages active watchers across isolated per-stream namespaces, historical catch-up,
/// live fanout, snapshot catch-up, and progress notifications.
#[derive(Default)]
pub struct WatchHub {
    pub(crate) streams: BTreeMap<StreamId, StreamState>,
    pub(crate) last_committed_rev: i64,
    pub(crate) index: WatchIndex,
    pub(crate) scratch: Vec<(StreamId, i64)>,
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
        Self::default()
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

        if sink.is_failed() {
            return -1;
        }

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

        let range = watcher.range.clone();
        stream.watchers.insert(watch_id, watcher);
        self.index.insert(stream_id, watch_id, &range);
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
        self.index.remove(stream_id, watch_id, &w.range);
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
        if let Some(stream) = self.streams.remove(&stream_id) {
            for (&id, w) in &stream.watchers {
                self.index.remove(stream_id, id, &w.range);
            }
        }
    }

    /// Sends a stream-level error frame to `sink` without mutating hub state.
    pub fn send_stream_error(sink: &WatchSink, reason: impl Into<String>) {
        sink.fail(reason.into());
    }

    /// Terminates every active watch stream with a stream-level error (e.g. replica fencing),
    /// allowing gRPC clients like Go `client/v3` to reconnect and resume on healthy members.
    pub fn fail_all_streams(&mut self, reason: &str) {
        self.index.clear();
        for (_, stream) in std::mem::take(&mut self.streams) {
            if let Some(sink) = stream.sink {
                sink.fail(reason.to_owned());
            } else if let Some((_, w)) = stream.watchers.into_iter().next() {
                w.sink.fail(reason.to_owned());
            }
        }
    }

    /// Delivers committed events at `revision` to all matching live watchers.
    pub fn on_commit(&mut self, revision: i64, events: &[MvccEvent]) {
        let prev_committed = self.last_committed_rev;
        self.last_committed_rev = self.last_committed_rev.max(revision);
        if events.is_empty() || self.streams.is_empty() {
            return;
        }
        let mut candidates = std::mem::take(&mut self.scratch);
        candidates.clear();
        for ev in events {
            self.index.collect_matching(&ev.kv.key, &mut candidates);
        }
        if candidates.is_empty() {
            self.scratch = candidates;
            return;
        }
        if candidates.len() > 1 {
            candidates.sort_unstable();
            candidates.dedup();
        }

        // For single-event commits (common Put/Delete), share an Arc<[MvccEvent]> across all
        // matching watchers instead of cloning a Vec + KeyValue per watcher.
        let single_ev = (events.len() == 1).then(|| &events[0]);
        let mut shared_no_prev: Option<Arc<[MvccEvent]>> = None;
        let mut shared_with_prev: Option<Arc<[MvccEvent]>> = None;

        let mut slow_streams = Vec::new();
        let mut dead = Vec::new();
        let mut bad_stream: Option<StreamId> = None;
        for &(stream_id, id) in &candidates {
            if bad_stream == Some(stream_id) {
                continue;
            }
            let Some(stream) = self.streams.get_mut(&stream_id) else {
                continue;
            };
            let Some(w) = stream.watchers.get_mut(&id) else {
                continue;
            };
            let effective_next = w.next_rev.max(prev_committed + 1);
            if revision < effective_next {
                continue;
            }
            w.next_rev = revision + 1;
            let delivered: Arc<[MvccEvent]> = if let Some(ev) = single_ev {
                if !w.accepts_kind(ev.kind) {
                    continue;
                }
                if w.prev_kv {
                    Arc::clone(shared_with_prev.get_or_insert_with(|| Arc::from([ev.clone()])))
                } else {
                    Arc::clone(shared_no_prev.get_or_insert_with(|| {
                        Arc::from([MvccEvent { kind: ev.kind, kv: ev.kv.clone(), prev_kv: None }])
                    }))
                }
            } else {
                let filtered = w.filter_events(events);
                if filtered.is_empty() {
                    continue;
                }
                Arc::from(filtered)
            };
            match w.sink.send_live(WatchMessage::Events {
                watch_id: w.id,
                revision,
                events: delivered,
            }) {
                Ok(()) => {}
                Err(SendLiveError::Closed) => dead.push((stream_id, id)),
                Err(SendLiveError::SlowConsumer) => {
                    bad_stream = Some(stream_id);
                    slow_streams.push(stream_id);
                }
            }
        }
        self.scratch = candidates;
        self.cleanup_failed_watchers(dead, slow_streams);
    }

    /// Delivers a batch of committed `(revision, events)` pairs from one consensus slot,
    /// coalescing matching events per watcher into a single live message.
    pub fn on_commit_batch(&mut self, commits: &[(i64, Vec<MvccEvent>)]) {
        if commits.is_empty() {
            return;
        }
        if commits.len() == 1 {
            self.on_commit(commits[0].0, &commits[0].1);
            return;
        }
        let prev_committed = self.last_committed_rev;
        let Some(max_rev) = commits.iter().map(|(r, _)| *r).max() else {
            return;
        };
        self.last_committed_rev = self.last_committed_rev.max(max_rev);
        if self.streams.is_empty() {
            return;
        }

        let mut candidates = std::mem::take(&mut self.scratch);
        candidates.clear();
        for (_, evs) in commits {
            for ev in evs {
                self.index.collect_matching(&ev.kv.key, &mut candidates);
            }
        }
        if candidates.is_empty() {
            self.scratch = candidates;
            return;
        }
        if candidates.len() > 1 {
            candidates.sort_unstable();
            candidates.dedup();
        }

        let mut slow_streams = Vec::new();
        let mut dead = Vec::new();
        let mut bad_stream: Option<StreamId> = None;
        for &(stream_id, id) in &candidates {
            if bad_stream == Some(stream_id) {
                continue;
            }
            let Some(stream) = self.streams.get_mut(&stream_id) else {
                continue;
            };
            let Some(w) = stream.watchers.get_mut(&id) else {
                continue;
            };
            let mut effective_next = w.next_rev.max(prev_committed + 1);
            let mut merged = Vec::new();
            let mut last_rev = 0i64;
            for (rev, evs) in commits {
                if *rev < effective_next {
                    continue;
                }
                effective_next = *rev + 1;
                last_rev = last_rev.max(*rev);
                merged.extend(w.filter_events(evs));
            }
            if last_rev > 0 {
                w.next_rev = w.next_rev.max(last_rev + 1);
            }
            if merged.is_empty() {
                continue;
            }
            match w.sink.send_live(WatchMessage::Events {
                watch_id: w.id,
                revision: max_rev,
                events: Arc::from(merged),
            }) {
                Ok(()) => {}
                Err(SendLiveError::Closed) => dead.push((stream_id, id)),
                Err(SendLiveError::SlowConsumer) => {
                    bad_stream = Some(stream_id);
                    slow_streams.push(stream_id);
                }
            }
        }
        self.scratch = candidates;
        self.cleanup_failed_watchers(dead, slow_streams);
    }

    pub(crate) fn cleanup_failed_watchers(
        &mut self,
        dead: Vec<(StreamId, i64)>,
        slow_streams: Vec<StreamId>,
    ) {
        for (stream_id, id) in dead {
            if let Some(stream) = self.streams.get_mut(&stream_id)
                && let Some(w) = stream.watchers.remove(&id)
            {
                self.index.remove(stream_id, id, &w.range);
            }
        }
        for stream_id in slow_streams {
            if let Some(stream) = self.streams.remove(&stream_id) {
                for (&id, w) in &stream.watchers {
                    self.index.remove(stream_id, id, &w.range);
                }
                let reason = "watch slow consumer".to_owned();
                if let Some(sink) = stream.sink {
                    sink.fail(reason);
                } else if let Some((_, w)) = stream.watchers.into_iter().next() {
                    w.sink.fail(reason);
                }
            }
        }
    }
}

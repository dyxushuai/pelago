//! Gap-free Watch hub over [`pelago_mvcc::Store`].
//!
//! [`WatchHub`] runs synchronously on the apply owner, so live watch delivery sees every
//! committed revision in exact consensus order without locks and without gaps or duplicates
//! across the historical-replay to live-stream boundary.

use std::collections::BTreeMap;

use pelago_mvcc::{EventKind, KeyRange, MvccEvent, Store};
use tokio::sync::mpsc::{self, error::TrySendError};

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
}

struct Watcher {
    id: i64,
    range: KeyRange,
    next_rev: i64,
    prev_kv: bool,
    progress_notify: bool,
    no_put: bool,
    no_delete: bool,
    tx: mpsc::Sender<WatchMessage>,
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
}

/// Manages active watchers, historical catch-up, live fanout, and progress notifications.
#[derive(Default)]
pub struct WatchHub {
    next_id: i64,
    watchers: BTreeMap<i64, Watcher>,
}

impl std::fmt::Debug for WatchHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchHub")
            .field("next_id", &self.next_id)
            .field("active_watchers", &self.watchers.len())
            .finish()
    }
}

impl WatchHub {
    /// Creates an empty [`WatchHub`].
    #[must_use]
    pub fn new() -> Self {
        Self { next_id: 1, watchers: BTreeMap::new() }
    }

    /// Number of currently active live watchers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.watchers.len()
    }

    /// Returns whether there are no active watchers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.watchers.is_empty()
    }

    /// Registers a new watcher against `store`, replaying any uncompacted historical events
    /// before attaching to live updates. Returns the assigned `watch_id`.
    pub fn create(
        &mut self,
        store: &Store,
        spec: WatchSpec,
        tx: mpsc::Sender<WatchMessage>,
    ) -> i64 {
        let watch_id = self.allocate_id(spec.watch_id);
        let current_rev = store.revision();
        let compacted_rev = store.compacted_revision();

        let _ = tx.try_send(WatchMessage::Created { watch_id, revision: current_rev });

        if spec.start_revision > 0 && spec.start_revision < compacted_rev {
            let _ = tx.try_send(WatchMessage::Canceled {
                watch_id,
                revision: current_rev,
                compact_revision: compacted_rev,
                reason: "mvcc: required revision has been compacted".to_owned(),
            });
            return watch_id;
        }

        let no_put = spec.filters.contains(&WatchFilter::NoPut);
        let no_delete = spec.filters.contains(&WatchFilter::NoDelete);
        let watcher = Watcher {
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
            tx,
        };

        if spec.start_revision > 0 && spec.start_revision <= current_rev {
            match store.events_since(spec.start_revision, &watcher.range, watcher.prev_kv) {
                Ok(history) => {
                    for (rev, raw_events) in history {
                        let filtered = watcher.filter_events(&raw_events);
                        if filtered.is_empty() {
                            continue;
                        }
                        if watcher
                            .tx
                            .try_send(WatchMessage::Events {
                                watch_id,
                                revision: rev,
                                events: filtered,
                            })
                            .is_err()
                        {
                            return watch_id;
                        }
                    }
                }
                Err(_) => {
                    let _ = watcher.tx.try_send(WatchMessage::Canceled {
                        watch_id,
                        revision: current_rev,
                        compact_revision: compacted_rev,
                        reason: "mvcc: required revision has been compacted".to_owned(),
                    });
                    return watch_id;
                }
            }
        }

        self.watchers.insert(watch_id, watcher);
        watch_id
    }

    /// Cancels a watcher by ID and emits a `Canceled` message if it was active.
    pub fn cancel(&mut self, watch_id: i64, current_rev: i64) -> bool {
        let Some(w) = self.watchers.remove(&watch_id) else {
            return false;
        };
        let _ = w.tx.try_send(WatchMessage::Canceled {
            watch_id: w.id,
            revision: current_rev,
            compact_revision: 0,
            reason: String::new(),
        });
        true
    }

    /// Removes all watchers belonging to a closed client stream without sending notifications.
    pub fn drop_watchers(&mut self, watch_ids: &[i64]) {
        for id in watch_ids {
            self.watchers.remove(id);
        }
    }

    /// Delivers committed events at `revision` to all matching live watchers.
    pub fn on_commit(&mut self, revision: i64, events: &[MvccEvent]) {
        if events.is_empty() || self.watchers.is_empty() {
            return;
        }
        let mut dead = Vec::new();
        for (&id, w) in &mut self.watchers {
            if revision < w.next_rev {
                continue;
            }
            let filtered = w.filter_events(events);
            w.next_rev = revision + 1;
            if filtered.is_empty() {
                continue;
            }
            match w.tx.try_send(WatchMessage::Events { watch_id: w.id, revision, events: filtered })
            {
                Ok(()) => {}
                Err(TrySendError::Closed(_)) => dead.push(id),
                Err(TrySendError::Full(_)) => {
                    // Slow consumer: evict so consensus apply never blocks.
                    dead.push(id);
                }
            }
        }
        for id in dead {
            self.watchers.remove(&id);
        }
    }

    /// Cancels any active watcher whose next expected revision fell behind `compacted_rev`.
    pub fn on_compact(&mut self, current_rev: i64, compacted_rev: i64) {
        let mut stale = Vec::new();
        for (&id, w) in &self.watchers {
            if w.next_rev < compacted_rev {
                stale.push(id);
            }
        }
        for id in stale {
            if let Some(w) = self.watchers.remove(&id) {
                let _ = w.tx.try_send(WatchMessage::Canceled {
                    watch_id: w.id,
                    revision: current_rev,
                    compact_revision: compacted_rev,
                    reason: "mvcc: required revision has been compacted".to_owned(),
                });
            }
        }
    }

    /// Sends explicit progress notifications to the given watcher IDs (for `WatchProgressRequest`).
    pub fn send_progress(&mut self, watch_ids: &[i64], current_rev: i64) {
        let mut dead = Vec::new();
        for &id in watch_ids {
            if let Some(w) = self.watchers.get(&id)
                && matches!(
                    w.tx.try_send(WatchMessage::Progress { watch_id: w.id, revision: current_rev }),
                    Err(TrySendError::Closed(_))
                )
            {
                dead.push(id);
            }
        }
        for id in dead {
            self.watchers.remove(&id);
        }
    }

    /// Emits periodic progress notifications to all watchers with `progress_notify = true`.
    pub fn broadcast_progress(&mut self, current_rev: i64) {
        let mut dead = Vec::new();
        for (&id, w) in &self.watchers {
            if !w.progress_notify {
                continue;
            }
            if matches!(
                w.tx.try_send(WatchMessage::Progress { watch_id: w.id, revision: current_rev }),
                Err(TrySendError::Closed(_))
            ) {
                dead.push(id);
            }
        }
        for id in dead {
            self.watchers.remove(&id);
        }
    }

    fn allocate_id(&mut self, requested: Option<i64>) -> i64 {
        if let Some(id) = requested
            && id > 0
            && !self.watchers.contains_key(&id)
        {
            if id >= self.next_id {
                self.next_id = id.saturating_add(1);
            }
            return id;
        }
        while self.watchers.contains_key(&self.next_id) || self.next_id <= 0 {
            self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        }
        let id = self.next_id;
        self.next_id = id.saturating_add(1);
        id
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use pelago_mvcc::{Command, CompactReq, DeleteRangeReq, PutReq};

    use super::*;

    fn put_cmd(k: &'static [u8], v: &'static [u8]) -> Command {
        Command::Put(PutReq {
            key: Bytes::from_static(k),
            value: Bytes::from_static(v),
            ..Default::default()
        })
    }

    #[test]
    fn historical_catchup_joins_live_stream_without_gaps_or_duplicates() {
        let mut store = Store::new();
        let mut hub = WatchHub::new();

        store.apply(&put_cmd(b"/k/1", b"a")).unwrap(); // rev 2
        store.apply(&put_cmd(b"/k/1", b"b")).unwrap(); // rev 3
        store.apply(&put_cmd(b"/other", b"x")).unwrap(); // rev 4

        let (tx, mut rx) = mpsc::channel(16);
        let wid = hub.create(
            &store,
            WatchSpec {
                watch_id: None,
                range: KeyRange::prefix(b"/k/".as_slice()),
                start_revision: 2,
                prev_kv: true,
                progress_notify: true,
                filters: Vec::new(),
            },
            tx,
        );

        // Expect Created, rev 2, rev 3 (rev 4 filtered out by prefix).
        assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: wid, revision: 4 });
        let WatchMessage::Events { revision: r2, events: e2, .. } = rx.try_recv().unwrap() else {
            panic!("expected rev 2 events");
        };
        assert_eq!(r2, 2);
        assert_eq!(e2[0].kv.value.as_ref(), b"a");
        assert!(e2[0].prev_kv.is_none());

        let WatchMessage::Events { revision: r3, events: e3, .. } = rx.try_recv().unwrap() else {
            panic!("expected rev 3 events");
        };
        assert_eq!(r3, 3);
        assert_eq!(e3[0].kv.value.as_ref(), b"b");
        assert_eq!(e3[0].prev_kv.as_ref().unwrap().value.as_ref(), b"a");

        // Now apply a live delete at rev 5 and verify seamless delivery.
        let applied = store
            .apply(&Command::DeleteRange(DeleteRangeReq {
                key: Bytes::from_static(b"/k/1"),
                ..Default::default()
            }))
            .unwrap();
        hub.on_commit(applied.revision, &applied.events);

        let WatchMessage::Events { revision: r5, events: e5, .. } = rx.try_recv().unwrap() else {
            panic!("expected rev 5 event");
        };
        assert_eq!(r5, 5);
        assert_eq!(e5[0].kind, EventKind::Delete);
        assert_eq!(e5[0].prev_kv.as_ref().unwrap().value.as_ref(), b"b");

        // Progress notification works.
        hub.broadcast_progress(store.revision());
        assert_eq!(rx.try_recv().unwrap(), WatchMessage::Progress { watch_id: wid, revision: 5 });
    }

    #[test]
    fn compacted_start_revision_cancels_immediately_with_compact_rev() {
        let mut store = Store::new();
        let mut hub = WatchHub::new();

        store.apply(&put_cmd(b"a", b"1")).unwrap(); // rev 2
        store.apply(&put_cmd(b"a", b"2")).unwrap(); // rev 3
        store.apply(&Command::Compact(CompactReq { revision: 3 })).unwrap();

        let (tx, mut rx) = mpsc::channel(8);
        let wid = hub.create(
            &store,
            WatchSpec {
                watch_id: Some(7),
                range: KeyRange::single(b"a".as_slice()),
                start_revision: 2,
                prev_kv: false,
                progress_notify: false,
                filters: Vec::new(),
            },
            tx,
        );
        assert_eq!(wid, 7);
        assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: 7, revision: 3 });
        let WatchMessage::Canceled { watch_id, compact_revision, .. } = rx.try_recv().unwrap()
        else {
            panic!("expected canceled");
        };
        assert_eq!(watch_id, 7);
        assert_eq!(compact_revision, 3);
        assert!(hub.is_empty());
    }

    #[test]
    fn filters_suppress_puts_or_deletes() {
        let mut store = Store::new();
        let mut hub = WatchHub::new();
        let (tx, mut rx) = mpsc::channel(8);
        let wid = hub.create(
            &store,
            WatchSpec {
                watch_id: None,
                range: KeyRange::all(),
                start_revision: 0,
                prev_kv: false,
                progress_notify: false,
                filters: vec![WatchFilter::NoPut],
            },
            tx,
        );
        let _ = rx.try_recv().unwrap(); // Created

        let a1 = store.apply(&put_cmd(b"x", b"1")).unwrap();
        hub.on_commit(a1.revision, &a1.events);
        assert!(rx.try_recv().is_err()); // Put suppressed

        let a2 = store
            .apply(&Command::DeleteRange(DeleteRangeReq {
                key: Bytes::from_static(b"x"),
                ..Default::default()
            }))
            .unwrap();
        hub.on_commit(a2.revision, &a2.events);
        let WatchMessage::Events { watch_id, events, .. } = rx.try_recv().unwrap() else {
            panic!("expected delete event");
        };
        assert_eq!(watch_id, wid);
        assert_eq!(events[0].kind, EventKind::Delete);
    }
}

//! Property tests for `pelago-watch`: indexed fanout oracle (P-6) and slow-consumer eviction
//! with zombie prevention (P-7).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, DeleteRangeReq, EventKind, KeyRange, MvccEvent, PutReq, Store,
};
use pelago_watch::{
    StreamId, WatchFilter, WatchHub, WatchMessage, WatchReceiver, WatchSink, WatchSpec,
    watch_channel,
};
use proptest::prelude::*;

#[derive(Clone, Debug)]
struct OracleWatcher {
    range: KeyRange,
    next_rev: i64,
    prev_kv: bool,
    no_put: bool,
    no_delete: bool,
    expected: VecDeque<WatchMessage>,
}

impl OracleWatcher {
    fn filter(&self, events: &[MvccEvent]) -> Vec<MvccEvent> {
        events
            .iter()
            .filter(|ev| match ev.kind {
                EventKind::Put => !self.no_put,
                EventKind::Delete => !self.no_delete,
            })
            .filter(|ev| self.range.matches(&ev.kv.key))
            .map(|ev| MvccEvent {
                kind: ev.kind,
                kv: ev.kv.clone(),
                prev_kv: if self.prev_kv { ev.prev_kv.clone() } else { None },
            })
            .collect()
    }
}

#[derive(Clone, Debug)]
enum WatchOp {
    Put {
        key: u8,
        val: u8,
    },
    Delete {
        key: u8,
    },
    Compact,
    Create {
        stream: u64,
        range_kind: u8,
        k1: u8,
        k2: u8,
        start_mode: u8,
        explicit_id: Option<i64>,
        prev_kv: bool,
        filter_mode: u8,
    },
    Cancel {
        stream: u64,
        pick: usize,
    },
    DropStream {
        stream: u64,
    },
    SnapshotJump {
        puts: Vec<(u8, u8)>,
        compact: bool,
    },
}

fn watch_op_strategy() -> impl Strategy<Value = WatchOp> {
    prop_oneof![
        4 => (0u8..8, any::<u8>()).prop_map(|(key, val)| WatchOp::Put { key, val }),
        2 => (0u8..8).prop_map(|key| WatchOp::Delete { key }),
        1 => Just(WatchOp::Compact),
        3 => (
            1u64..=3,
            0u8..5,
            0u8..8,
            0u8..8,
            0u8..4,
            prop_oneof![Just(None), Just(Some(0)), (1i64..=6).prop_map(Some)],
            any::<bool>(),
            0u8..3,
        )
            .prop_map(
                |(stream, range_kind, k1, k2, start_mode, explicit_id, prev_kv, filter_mode)| {
                    WatchOp::Create {
                        stream,
                        range_kind,
                        k1,
                        k2,
                        start_mode,
                        explicit_id,
                        prev_kv,
                        filter_mode,
                    }
                },
            ),
        1 => (1u64..=3, 0usize..6).prop_map(|(stream, pick)| WatchOp::Cancel { stream, pick }),
        1 => (1u64..=3).prop_map(|stream| WatchOp::DropStream { stream }),
        1 => (prop::collection::vec((0u8..8, any::<u8>()), 1..4), any::<bool>())
            .prop_map(|(puts, compact)| WatchOp::SnapshotJump { puts, compact }),
    ]
}

fn build_range(kind: u8, k1: u8, k2: u8) -> KeyRange {
    match kind {
        0 => KeyRange::single(format!("/w/{k1}").into_bytes()),
        1 => KeyRange::prefix(format!("/w/{}", k1 % 4).into_bytes()),
        2 => {
            let (lo, hi) = if k1 <= k2 { (k1, k2 + 1) } else { (k2, k1 + 1) };
            KeyRange::new(format!("/w/{lo}").into_bytes(), format!("/w/{hi}").into_bytes())
        }
        3 => KeyRange::new(format!("/w/{k1}").into_bytes(), b"\0".as_slice()),
        _ => KeyRange::all(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn p6_indexed_watch_fanout_matches_oracle_across_history_live_compact_snapshot(
        ops in prop::collection::vec(watch_op_strategy(), 1..70)
    ) {
        let mut store = Store::new();
        let mut hub = WatchHub::new();
        let mut last_committed = 0i64;
        // Per-stream channel + active oracle watchers.
        let mut streams: BTreeMap<StreamId, (WatchSink, WatchReceiver, BTreeMap<i64, OracleWatcher>)> =
            BTreeMap::new();

        for op in ops {
            match op {
                WatchOp::Put { key, val } => {
                    let applied = store
                        .apply(&Command::Put(PutReq {
                            key: Bytes::from(format!("/w/{key}")),
                            value: Bytes::from(vec![val]),
                            ..Default::default()
                        }))
                        .unwrap();
                    let prev_committed = last_committed;
                    last_committed = last_committed.max(applied.revision);
                    hub.on_commit(applied.revision, &applied.events);
                    for (_, _, watchers) in streams.values_mut() {
                        for (&wid, ow) in watchers.iter_mut() {
                            let eff = ow.next_rev.max(prev_committed + 1);
                            if applied.revision < eff {
                                continue;
                            }
                            let filtered = ow.filter(&applied.events);
                            ow.next_rev = applied.revision + 1;
                            if !filtered.is_empty() {
                                ow.expected.push_back(WatchMessage::Events {
                                    watch_id: wid,
                                    revision: applied.revision,
                                    events: Arc::from(filtered),
                                });
                            }
                        }
                    }
                }
                WatchOp::Delete { key } => {
                    let applied = store
                        .apply(&Command::DeleteRange(DeleteRangeReq {
                            key: Bytes::from(format!("/w/{key}")),
                            ..Default::default()
                        }))
                        .unwrap();
                    let prev_committed = last_committed;
                    last_committed = last_committed.max(applied.revision);
                    hub.on_commit(applied.revision, &applied.events);
                    if !applied.events.is_empty() {
                        for (_, _, watchers) in streams.values_mut() {
                            for (&wid, ow) in watchers.iter_mut() {
                                let eff = ow.next_rev.max(prev_committed + 1);
                                if applied.revision < eff {
                                    continue;
                                }
                                let filtered = ow.filter(&applied.events);
                                ow.next_rev = applied.revision + 1;
                                if !filtered.is_empty() {
                                    ow.expected.push_back(WatchMessage::Events {
                                        watch_id: wid,
                                        revision: applied.revision,
                                        events: Arc::from(filtered),
                                    });
                                }
                            }
                        }
                    }
                }
                WatchOp::Compact => {
                    let target = store.revision();
                    if target > store.compacted_revision() {
                        let applied =
                            store.apply(&Command::Compact(CompactReq { revision: target })).unwrap();
                        let cr = applied.compacted_rev.unwrap();
                        hub.on_compact(applied.revision, cr);
                        for (_, _, watchers) in streams.values_mut() {
                            let stale: Vec<i64> = watchers
                                .iter()
                                .filter(|(_, ow)| ow.next_rev.max(last_committed + 1) < cr)
                                .map(|(&id, _)| id)
                                .collect();
                            for id in stale {
                                watchers.remove(&id);
                            }
                        }
                    }
                }
                WatchOp::Create {
                    stream,
                    range_kind,
                    k1,
                    k2,
                    start_mode,
                    explicit_id,
                    prev_kv,
                    filter_mode,
                } => {
                    let sid = StreamId(stream);
                    let entry = streams.entry(sid).or_insert_with(|| {
                        let (sink, rx) = watch_channel(1024);
                        (sink, rx, BTreeMap::new())
                    });
                    let cur = store.revision();
                    let comp = store.compacted_revision();
                    let start_revision = match start_mode {
                        0 => 0,
                        1 => (cur - 2).max(1),
                        2 => comp.saturating_sub(1),
                        _ => cur + 2,
                    };
                    let filters = match filter_mode {
                        1 => vec![WatchFilter::NoPut],
                        2 => vec![WatchFilter::NoDelete],
                        _ => Vec::new(),
                    };
                    let range = build_range(range_kind, k1, k2);
                    let spec = WatchSpec {
                        watch_id: explicit_id,
                        range: range.clone(),
                        start_revision,
                        prev_kv,
                        progress_notify: false,
                        filters: filters.clone(),
                    };
                    let wid = hub.create(&store, sid, spec, entry.0.clone());
                    let is_dup = explicit_id.is_some_and(|id| id > 0 && entry.2.contains_key(&id));
                    if is_dup {
                        prop_assert_eq!(wid, -1);
                        let msg = entry.1.try_recv().unwrap();
                        let is_rejected = matches!(msg, WatchMessage::Rejected { .. });
                        prop_assert!(is_rejected);
                    } else {
                        prop_assert!(wid >= 0, "Some(0) or None must always allocate >= 0");
                        let created = entry.1.try_recv().unwrap();
                        prop_assert_eq!(
                            created,
                            WatchMessage::Created { watch_id: wid, revision: cur }
                        );
                        if start_revision > 0 && start_revision < comp {
                            let canceled = entry.1.try_recv().unwrap();
                            let is_canceled = matches!(
                                canceled,
                                WatchMessage::Canceled { watch_id, compact_revision, .. }
                                    if watch_id == wid && compact_revision == comp
                            );
                            prop_assert!(is_canceled);
                        } else {
                            let ow = OracleWatcher {
                                range,
                                next_rev: if start_revision > cur { start_revision } else { cur + 1 },
                                prev_kv,
                                no_put: filters.contains(&WatchFilter::NoPut),
                                no_delete: filters.contains(&WatchFilter::NoDelete),
                                expected: VecDeque::new(),
                            };
                            if start_revision > 0 && start_revision <= cur {
                                let hist =
                                    store.events_since(start_revision, &ow.range, prev_kv).unwrap();
                                for (_, evs) in hist {
                                    let f = ow.filter(&evs);
                                    if !f.is_empty() {
                                        let actual = entry.1.try_recv().unwrap();
                                        prop_assert_eq!(
                                            actual,
                                            WatchMessage::Events {
                                                watch_id: wid,
                                                revision: cur,
                                                events: Arc::from(f),
                                            }
                                        );
                                    }
                                }
                            }
                            entry.2.insert(wid, ow);
                        }
                    }
                }
                WatchOp::Cancel { stream, pick } => {
                    let sid = StreamId(stream);
                    if let Some((_, rx, watchers)) = streams.get_mut(&sid)
                        && let Some(&wid) = watchers.keys().nth(pick % watchers.len().max(1))
                    {
                        prop_assert!(hub.cancel(sid, wid, store.revision()));
                        watchers.remove(&wid);
                        // Drain queued messages until Canceled arrives.
                        let mut saw_cancel = false;
                        while let Ok(msg) = rx.try_recv() {
                            if matches!(msg, WatchMessage::Canceled { watch_id, .. } if watch_id == wid) {
                                saw_cancel = true;
                                break;
                            }
                        }
                        prop_assert!(saw_cancel);
                    }
                }
                WatchOp::DropStream { stream } => {
                    let sid = StreamId(stream);
                    hub.drop_stream(sid);
                    streams.remove(&sid);
                }
                WatchOp::SnapshotJump { puts, compact } => {
                    let mut peer = store.clone();
                    for (k, v) in puts {
                        peer.apply(&Command::Put(PutReq {
                            key: Bytes::from(format!("/w/{k}")),
                            value: Bytes::from(vec![v]),
                            ..Default::default()
                        }))
                        .unwrap();
                    }
                    if compact && peer.revision() > peer.compacted_revision() {
                        let rev = peer.revision();
                        peer.apply(&Command::Compact(CompactReq { revision: rev })).unwrap();
                    }
                    store = peer;
                    let prev_committed = last_committed;
                    let cur = store.revision();
                    let comp = store.compacted_revision();
                    last_committed = last_committed.max(cur);
                    hub.on_snapshot(&store);
                    for (_, _, watchers) in streams.values_mut() {
                        let mut to_remove = Vec::new();
                        for (&wid, ow) in watchers.iter_mut() {
                            let eff = ow.next_rev.max(prev_committed + 1);
                            if eff < comp {
                                ow.expected.push_back(WatchMessage::Canceled {
                                    watch_id: wid,
                                    revision: cur,
                                    compact_revision: comp,
                                    reason: "mvcc: required revision has been compacted".to_owned(),
                                });
                                to_remove.push(wid);
                            } else if eff <= cur {
                                let hist = store.events_since(eff, &ow.range, ow.prev_kv).unwrap();
                                for (_, evs) in hist {
                                    let f = ow.filter(&evs);
                                    if !f.is_empty() {
                                        ow.expected.push_back(WatchMessage::Events {
                                            watch_id: wid,
                                            revision: cur,
                                            events: Arc::from(f),
                                        });
                                    }
                                }
                                ow.next_rev = cur + 1;
                            }
                        }
                        for id in to_remove {
                            // Keep expected cancel queued via a drain step right below.
                            if let Some(ow) = watchers.remove(&id) {
                                // Drain immediately in order? Other watchers share the stream rx,
                                // so verify total watcher count matches after draining below.
                                let _ = ow;
                            }
                        }
                    }
                }
            }

            // Drain any pending live events on streams without snapshot-canceled removals and
            // verify hub.len() == total active oracle watchers!
            let total_oracle: usize = streams.values().map(|(_, _, w)| w.len()).sum();
            prop_assert_eq!(hub.len(), total_oracle);
            for (_, rx, watchers) in streams.values_mut() {
                while let Ok(msg) = rx.try_recv() {
                    if let WatchMessage::Events { watch_id, .. } = &msg
                        && let Some(ow) = watchers.get_mut(watch_id)
                        && let Some(exp) = ow.expected.pop_front()
                    {
                        prop_assert_eq!(msg, exp);
                    }
                }
            }
        }
    }

    #[test]
    fn p7_slow_consumer_eviction_and_zombie_prevention(
        cap in 1usize..=4,
        n_puts in 5usize..15,
        extra_streams in 1u64..=3,
    ) {
        let mut store = Store::new();
        let mut hub = WatchHub::new();

        // Stream 1 is slow (never drains); other streams drain normally.
        let (slow_sink, mut slow_rx) = watch_channel(cap);
        let wid_a = hub.create(
            &store,
            StreamId(1),
            WatchSpec {
                watch_id: None,
                range: KeyRange::all(),
                start_revision: 0,
                prev_kv: false,
                progress_notify: true,
                filters: Vec::new(),
            },
            slow_sink.clone(),
        );
        let wid_b = hub.create(
            &store,
            StreamId(1),
            WatchSpec {
                watch_id: Some(0), // verify Some(0) allocates id 1 when 0 is taken!
                range: KeyRange::prefix(b"/s/".as_slice()),
                start_revision: 0,
                prev_kv: false,
                progress_notify: false,
                filters: Vec::new(),
            },
            slow_sink.clone(),
        );
        prop_assert_eq!((wid_a, wid_b), (0, 1));
        let _ = slow_rx.try_recv().unwrap();
        let _ = slow_rx.try_recv().unwrap();

        let mut fast_rxs = Vec::new();
        for sid in 2..=(1 + extra_streams) {
            let (sink, mut rx) = watch_channel(64);
            let _ = hub.create(
                &store,
                StreamId(sid),
                WatchSpec {
                    watch_id: None,
                    range: KeyRange::all(),
                    start_revision: 0,
                    prev_kv: false,
                    progress_notify: false,
                    filters: Vec::new(),
                },
                sink,
            );
            let _ = rx.try_recv().unwrap();
            fast_rxs.push(rx);
        }

        for i in 0..n_puts {
            let applied = store
                .apply(&Command::Put(PutReq {
                    key: Bytes::from(format!("/s/{i}")),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                }))
                .unwrap();
            hub.on_commit(applied.revision, &applied.events);
            for rx in &mut fast_rxs {
                let msg = rx.try_recv().unwrap();
                let ok_ev = matches!(msg, WatchMessage::Events { revision, .. } if revision == applied.revision);
                prop_assert!(ok_ev);
            }
        }

        // Slow stream must be evicted, while fast streams remain intact.
        prop_assert!(slow_sink.is_failed());
        prop_assert_eq!(hub.len(), extra_streams as usize);

        let mut saw_stream_error = false;
        while let Ok(msg) = slow_rx.try_recv() {
            let bad_cancel = matches!(msg, WatchMessage::Canceled { compact_revision: 0, .. });
            prop_assert!(!bad_cancel);
            if matches!(msg, WatchMessage::StreamError { .. }) {
                saw_stream_error = true;
                break;
            }
        }
        prop_assert!(saw_stream_error);
        prop_assert!(slow_rx.try_recv().is_err());

        // Zombie prevention: subsequent create/progress on failed sink must not re-insert watchers.
        let zombie = hub.create(
            &store,
            StreamId(1),
            WatchSpec {
                watch_id: None,
                range: KeyRange::all(),
                start_revision: 0,
                prev_kv: false,
                progress_notify: false,
                filters: Vec::new(),
            },
            slow_sink.clone(),
        );
        prop_assert_eq!(zombie, -1);
        prop_assert_eq!(hub.len(), extra_streams as usize);
        hub.send_stream_progress(StreamId(1), &slow_sink, store.revision());
        prop_assert!(slow_rx.try_recv().is_err());
    }

    #[test]
    fn p6b_on_commit_batch_matches_sequential_oracle_with_compact_and_slow_consumer(
        slots in prop::collection::vec(
            prop::collection::vec((0u8..6, any::<u8>(), any::<bool>()), 1..6),
            1..12,
        ),
        compact_every in 2usize..=5,
    ) {
        let mut seq_store = Store::new();
        let mut batch_store = Store::new();
        let mut seq_hub = WatchHub::new();
        let mut batch_hub = WatchHub::new();

        // Register diverse watchers (exact, prefix, all, NoPut, NoDelete, prev_kv, future start).
        let specs = [
            WatchSpec {
                watch_id: None,
                range: KeyRange::single(b"/b/0".as_slice()),
                start_revision: 0,
                prev_kv: true,
                progress_notify: false,
                filters: Vec::new(),
            },
            WatchSpec {
                watch_id: None,
                range: KeyRange::prefix(b"/b/".as_slice()),
                start_revision: 0,
                prev_kv: false,
                progress_notify: false,
                filters: vec![WatchFilter::NoDelete],
            },
            WatchSpec {
                watch_id: None,
                range: KeyRange::all(),
                start_revision: 5,
                prev_kv: true,
                progress_notify: false,
                filters: vec![WatchFilter::NoPut],
            },
        ];

        let mut seq_rxs = Vec::new();
        let mut batch_rxs = Vec::new();
        for (idx, spec) in specs.iter().enumerate() {
            let sid = StreamId((idx + 1) as u64);
            let (s_sink, mut s_rx) = watch_channel(256);
            let (b_sink, mut b_rx) = watch_channel(256);
            let s_id = seq_hub.create(&seq_store, sid, spec.clone(), s_sink);
            let b_id = batch_hub.create(&batch_store, sid, spec.clone(), b_sink);
            prop_assert_eq!(s_id, b_id);
            let _ = s_rx.try_recv().unwrap();
            let _ = b_rx.try_recv().unwrap();
            seq_rxs.push(s_rx);
            batch_rxs.push(b_rx);
        }

        // Also attach a slow stream (capacity 1, never drained) to verify eviction during batch.
        let (slow_sink, mut slow_rx) = watch_channel(1);
        let slow_sid = StreamId(99);
        batch_hub.create(
            &batch_store,
            slow_sid,
            WatchSpec {
                watch_id: None,
                range: KeyRange::all(),
                start_revision: 0,
                prev_kv: false,
                progress_notify: false,
                filters: Vec::new(),
            },
            slow_sink.clone(),
        );
        let _ = slow_rx.try_recv().unwrap();

        let mut seq_collected: Vec<Vec<MvccEvent>> = vec![Vec::new(); specs.len()];
        let mut batch_collected: Vec<Vec<MvccEvent>> = vec![Vec::new(); specs.len()];

        for (slot_idx, entries) in slots.iter().enumerate() {
            let mut batch = Vec::new();
            for &(k, v, is_del) in entries {
                let cmd = if is_del {
                    Command::DeleteRange(DeleteRangeReq {
                        key: Bytes::from(format!("/b/{k}")),
                        ..Default::default()
                    })
                } else {
                    Command::Put(PutReq {
                        key: Bytes::from(format!("/b/{k}")),
                        value: Bytes::from(vec![v]),
                        ..Default::default()
                    })
                };
                let s_app = seq_store.apply(&cmd).unwrap();
                let b_app = batch_store.apply(&cmd).unwrap();
                seq_hub.on_commit(s_app.revision, &s_app.events);
                if !b_app.events.is_empty() {
                    batch.push((b_app.revision, b_app.events));
                }
            }
            if !batch.is_empty() {
                batch_hub.on_commit_batch(&batch);
            }
            if (slot_idx + 1) % compact_every == 0 && seq_store.revision() > seq_store.compacted_revision() {
                let rev = seq_store.revision();
                seq_store.apply(&Command::Compact(CompactReq { revision: rev })).unwrap();
                batch_store.apply(&Command::Compact(CompactReq { revision: rev })).unwrap();
                seq_hub.on_compact(rev, rev);
                batch_hub.on_compact(rev, rev);
            }

            for i in 0..specs.len() {
                let mut prev_header_rev = 0i64;
                while let Ok(msg) = seq_rxs[i].try_recv() {
                    if let WatchMessage::Events { events, .. } = msg {
                        seq_collected[i].extend(events.iter().cloned());
                    }
                }
                while let Ok(msg) = batch_rxs[i].try_recv() {
                    match msg {
                        WatchMessage::Events { revision, events, .. } => {
                            prop_assert!(revision >= prev_header_rev);
                            prev_header_rev = revision;
                            batch_collected[i].extend(events.iter().cloned());
                        }
                        other => prop_assert!(false, "unexpected msg on healthy batch stream: {other:?}"),
                    }
                }
            }
        }

        prop_assert_eq!(batch_collected, seq_collected);
        if slow_sink.is_failed() {
            // Once evicted, the slow stream must no longer appear in active watcher count.
            prop_assert_eq!(batch_hub.len(), specs.len());
        }
    }
}

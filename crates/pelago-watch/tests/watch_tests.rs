//! Unit and regression tests for `pelago-watch`.

use bytes::Bytes;
use pelago_mvcc::{Command, CompactReq, DeleteRangeReq, EventKind, KeyRange, PutReq, Store};
use pelago_watch::{StreamId, WatchFilter, WatchHub, WatchMessage, WatchSpec, watch_channel};

const S1: StreamId = StreamId(1);
const S2: StreamId = StreamId(2);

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

    let (sink, mut rx) = watch_channel(16);
    let wid = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::prefix(b"/k/".as_slice()),
            start_revision: 2,
            prev_kv: true,
            progress_notify: true,
            filters: Vec::new(),
        },
        sink,
    );

    assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: wid, revision: 4 });
    let WatchMessage::Events { revision: r2, events: e2, .. } = rx.try_recv().unwrap() else {
        panic!("expected rev 2 events");
    };
    assert_eq!(r2, 4, "Header.Revision must remain monotonic at store.revision() during replay");
    assert_eq!(e2[0].kv.mod_revision, 2);
    assert_eq!(e2[0].kv.value.as_ref(), b"a");
    assert!(e2[0].prev_kv.is_none());

    let WatchMessage::Events { revision: r3, events: e3, .. } = rx.try_recv().unwrap() else {
        panic!("expected rev 3 events");
    };
    assert_eq!(r3, 4, "Header.Revision must remain monotonic at store.revision() during replay");
    assert_eq!(e3[0].kv.mod_revision, 3);
    assert_eq!(e3[0].kv.value.as_ref(), b"b");
    assert_eq!(e3[0].prev_kv.as_ref().unwrap().value.as_ref(), b"a");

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

    let (sink, mut rx) = watch_channel(8);
    let wid = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: Some(7),
            range: KeyRange::single(b"a".as_slice()),
            start_revision: 2,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink,
    );
    assert_eq!(wid, 7);
    assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: 7, revision: 3 });
    let WatchMessage::Canceled { watch_id, compact_revision, .. } = rx.try_recv().unwrap() else {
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
    let (sink, mut rx) = watch_channel(8);
    let wid = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::all(),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: vec![WatchFilter::NoPut],
        },
        sink,
    );
    let _ = rx.try_recv().unwrap();

    let a1 = store.apply(&put_cmd(b"x", b"1")).unwrap();
    hub.on_commit(a1.revision, &a1.events);
    assert!(rx.try_recv().is_err());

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

#[test]
fn slow_consumer_terminates_stream_with_error_not_zero_compact_cancel() {
    let mut store = Store::new();
    let mut hub = WatchHub::new();
    let (sink, mut rx) = watch_channel(2);
    let wid1 = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::all(),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink.clone(),
    );
    let wid2 = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::prefix(b"other/".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink,
    );
    assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: wid1, revision: 1 });
    assert_eq!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: wid2, revision: 1 });

    // Deliver 3 live events without draining -> 3rd triggers slow-consumer eviction with
    // StreamError (never Canceled { compact_revision: 0 }) and evicts the entire stream.
    for i in 0..3 {
        let a = store
            .apply(&Command::Put(PutReq {
                key: Bytes::from(format!("k{i}")),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            }))
            .unwrap();
        hub.on_commit(a.revision, &a.events);
    }
    assert!(hub.is_empty());

    assert!(matches!(rx.try_recv().unwrap(), WatchMessage::Events { revision: 2, .. }));
    assert!(matches!(rx.try_recv().unwrap(), WatchMessage::Events { revision: 3, .. }));
    let WatchMessage::StreamError { reason } = rx.try_recv().unwrap() else {
        panic!("expected StreamError on slow consumer eviction, never Canceled");
    };
    assert!(reason.contains("slow"));
    assert!(rx.try_recv().is_err(), "no trailing frames after StreamError");
}

#[test]
fn evicted_stream_rejects_subsequent_creates_and_progress_without_zombie_reinsertion() {
    let mut store = Store::new();
    let mut hub = WatchHub::new();
    let (sink, mut rx) = watch_channel(1);

    let wid = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::all(),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink.clone(),
    );
    assert_eq!(wid, 0);
    assert!(matches!(rx.try_recv().unwrap(), WatchMessage::Created { watch_id: 0, .. }));

    // Trigger slow-consumer eviction on S1.
    for i in 0..2 {
        let a = store
            .apply(&Command::Put(PutReq {
                key: Bytes::from(format!("z{i}")),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            }))
            .unwrap();
        hub.on_commit(a.revision, &a.events);
    }
    assert!(hub.is_empty());
    assert!(sink.is_failed());

    // Subsequent WatchCreate / WatchProgress on the evicted sink must be ignored (no zombie stream).
    let zombie = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::all(),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink.clone(),
    );
    assert_eq!(zombie, -1);
    hub.send_stream_progress(S1, &sink, store.revision());
    assert!(hub.is_empty());

    assert!(matches!(rx.try_recv().unwrap(), WatchMessage::Events { revision: 2, .. }));
    assert!(matches!(rx.try_recv().unwrap(), WatchMessage::StreamError { .. }));
    assert!(rx.try_recv().is_err(), "evicted sink must emit no frames after StreamError");
}

#[test]
fn snapshot_reconciles_uncompacted_replay_and_compacted_cancel() {
    let mut lagging_store = Store::new();
    let mut hub = WatchHub::new();

    // Watcher A starts at rev 2 on lagging node (current rev 1).
    let (sink_a, mut rx_a) = watch_channel(8);
    let wid_a = hub.create(
        &lagging_store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::prefix(b"/a/".as_slice()),
            start_revision: 0,
            prev_kv: true,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink_a,
    );
    let _ = rx_a.try_recv().unwrap();

    // Build peer snapshot with 3 uncompacted revisions.
    let mut peer_store = Store::new();
    peer_store.apply(&put_cmd(b"/a/1", b"v1")).unwrap(); // rev 2
    peer_store.apply(&put_cmd(b"/a/2", b"v2")).unwrap(); // rev 3

    lagging_store = peer_store.clone();
    hub.on_snapshot(&lagging_store);

    let WatchMessage::Events { watch_id, revision, events: ev2 } = rx_a.try_recv().unwrap() else {
        panic!("expected replayed rev 2");
    };
    assert_eq!((watch_id, revision, ev2[0].kv.mod_revision), (wid_a, 3, 2));
    let WatchMessage::Events { revision: r3, events: ev3, .. } = rx_a.try_recv().unwrap() else {
        panic!("expected replayed rev 3");
    };
    assert_eq!((r3, ev3[0].kv.mod_revision), (3, 3));
    assert_eq!(hub.len(), 1);

    // Now install a compacted peer snapshot past watcher A's next_rev (4) -> must cancel!
    peer_store.apply(&put_cmd(b"/a/3", b"v3")).unwrap(); // rev 4
    peer_store.apply(&put_cmd(b"/a/4", b"v4")).unwrap(); // rev 5
    peer_store.apply(&Command::Compact(CompactReq { revision: 5 })).unwrap();
    hub.on_snapshot(&peer_store);

    let WatchMessage::Canceled { watch_id, compact_revision, .. } = rx_a.try_recv().unwrap() else {
        panic!("expected cancel on compacted snapshot");
    };
    assert_eq!((watch_id, compact_revision), (wid_a, 5));
    assert!(hub.is_empty());
}

#[test]
fn empty_key_and_duplicate_watch_id_are_rejected() {
    let store = Store::new();
    let mut hub = WatchHub::new();

    let (sink1, mut rx1) = watch_channel(8);
    let bad_empty = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::single(Bytes::new()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink1,
    );
    assert_eq!(bad_empty, -1);
    assert!(matches!(rx1.try_recv().unwrap(), WatchMessage::Rejected { .. }));

    let (sink2, _rx2) = watch_channel(8);
    let ok_id = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: Some(42),
            range: KeyRange::single(b"k".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink2,
    );
    assert_eq!(ok_id, 42);

    // Duplicate watch_id on the SAME stream is rejected.
    let (sink3, mut rx3) = watch_channel(8);
    let dup = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: Some(42),
            range: KeyRange::single(b"k2".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink3,
    );
    assert_eq!(dup, -1);
    assert!(matches!(rx3.try_recv().unwrap(), WatchMessage::Rejected { .. }));

    // Same explicit watch_id (42) on a DIFFERENT stream succeeds independently.
    let (sink4, mut rx4) = watch_channel(8);
    let other_stream_id = hub.create(
        &store,
        S2,
        WatchSpec {
            watch_id: Some(42),
            range: KeyRange::single(b"k2".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        sink4,
    );
    assert_eq!(other_stream_id, 42);
    assert_eq!(rx4.try_recv().unwrap(), WatchMessage::Created { watch_id: 42, revision: 1 });
    assert_eq!(hub.len(), 2);

    // Canceling watch 42 on S2 leaves S1's watch 42 untouched.
    assert!(hub.cancel(S2, 42, 1));
    assert_eq!(hub.len(), 1);
    assert!(matches!(rx4.try_recv().unwrap(), WatchMessage::Canceled { watch_id: 42, .. }));
}

#[test]
fn per_stream_zero_indexed_auto_ids_and_cancel_all() {
    let store = Store::new();
    let mut hub = WatchHub::new();

    let (s1_sink, mut s1_rx) = watch_channel(8);
    let (s2_sink, mut s2_rx) = watch_channel(8);

    let a0 = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::single(b"a".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        s1_sink.clone(),
    );
    let a1 = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: None,
            range: KeyRange::single(b"b".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        s1_sink,
    );
    let b0 = hub.create(
        &store,
        S2,
        WatchSpec {
            watch_id: None,
            range: KeyRange::single(b"a".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        s2_sink,
    );
    assert_eq!((a0, a1, b0), (0, 1, 0));
    let _ = s1_rx.try_recv().unwrap();
    let _ = s1_rx.try_recv().unwrap();
    let _ = s2_rx.try_recv().unwrap();

    hub.fail_all_streams("replica fenced");
    assert!(hub.is_empty());
    assert!(matches!(s1_rx.try_recv().unwrap(), WatchMessage::StreamError { .. }));
    assert!(s1_rx.try_recv().is_err(), "each stream should receive exactly one StreamError");
    assert!(matches!(s2_rx.try_recv().unwrap(), WatchMessage::StreamError { .. }));

    // Negative explicit watch_id must be rejected with an invalid watch id reason.
    let (neg_sink, mut neg_rx) = watch_channel(4);
    let neg_id = hub.create(
        &store,
        S1,
        WatchSpec {
            watch_id: Some(-7),
            range: KeyRange::single(b"a".as_slice()),
            start_revision: 0,
            prev_kv: false,
            progress_notify: false,
            filters: Vec::new(),
        },
        neg_sink,
    );
    assert_eq!(neg_id, -1);
    let WatchMessage::Rejected { reason, .. } = neg_rx.try_recv().unwrap() else {
        panic!("expected rejection for negative watch_id");
    };
    assert!(reason.contains("invalid watch id"), "got reason: {reason}");
}

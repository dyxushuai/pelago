//! Repeatable release microbenchmark for `WatchHub::on_commit`.

use std::time::Instant;

use bytes::Bytes;
use pelago_mvcc::{EventKind, KeyRange, KeyValue, MvccEvent, Store};
use pelago_watch::{StreamId, WatchHub, WatchSpec, watch_channel};

#[test]
#[ignore]
fn bench_watch_hub_on_commit() {
    let store = Store::new();
    let mut hub = WatchHub::new();
    let mut rxs = Vec::with_capacity(1_100);

    // 1,000 exact-key watchers + 100 prefix watchers.
    for i in 0..1_000u64 {
        let (sink, rx) = watch_channel(1024);
        rxs.push(rx);
        hub.create(
            &store,
            StreamId(i + 1),
            WatchSpec {
                range: KeyRange::new(Bytes::from(format!("/k/{i:04}")), Bytes::new()),
                start_revision: 0,
                progress_notify: false,
                filters: Vec::new(),
                prev_kv: false,
                watch_id: None,
            },
            sink,
        );
    }
    for i in 0..100u64 {
        let (sink, rx) = watch_channel(1024);
        rxs.push(rx);
        hub.create(
            &store,
            StreamId(2_000 + i),
            WatchSpec {
                range: KeyRange::new(
                    Bytes::from(format!("/p/{i:03}/")),
                    Bytes::from(format!("/p/{i:03}0")),
                ),
                start_revision: 0,
                progress_notify: false,
                filters: Vec::new(),
                prev_kv: false,
                watch_id: None,
            },
            sink,
        );
    }

    let ev = vec![MvccEvent {
        kind: EventKind::Put,
        kv: KeyValue {
            key: Bytes::from_static(b"/k/0042"),
            create_revision: 2,
            mod_revision: 2,
            version: 1,
            value: Bytes::from_static(b"v"),
            lease: 0,
        },
        prev_kv: None,
    }];

    // Drain rx channels periodically inside batches so SlowConsumer does not trigger.
    let iters = 5_000usize;
    let mut rev = 2i64;
    let start = Instant::now();
    for batch in 0..(iters / 100) {
        for _ in 0..100 {
            hub.on_commit(rev, &ev);
            rev += 1;
        }
        let _ = batch;
        while rxs[42].try_recv().is_ok() {}
    }
    let ns_per_commit = start.elapsed().as_nanos() / iters as u128;
    println!("BENCH_WATCH on_commit_1100w_ns={ns_per_commit}");
}

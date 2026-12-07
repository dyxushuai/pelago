//! Repeatable release microbenchmarks for `pelago-node` (`LeaseSchedule`, snapshots, `Wal::open`).

use tokio::time::Instant;

use bytes::Bytes;
use pelago_mvcc::{Command, LeaseChange, LeaseInfo, PutReq, Store};

use crate::lease_schedule::LeaseSchedule;
use crate::wal::{Wal, decode_node_snapshot, encode_node_snapshot_view};

#[test]
#[ignore]
fn bench_node_hot_paths() {
    // 1. LeaseSchedule next_deadline + due_expirations across 5,000 active leases.
    let base = Instant::now();
    let leases: Vec<LeaseInfo> = (1..=5_000)
        .map(|i| LeaseInfo { id: i, ttl_secs: 60 + (i % 300), epoch: 1, keys: Vec::new() })
        .collect();
    let mut sched = LeaseSchedule::default();
    sched.seed(&leases, base);
    sched.on_change(LeaseChange::Active { id: 1, ttl_secs: 30, epoch: 2 }, base);

    let t0 = Instant::now();
    for _ in 0..5_000 {
        std::hint::black_box(sched.next_deadline(base));
    }
    let next_deadline_us = t0.elapsed().as_nanos() / 5_000;

    let t1 = Instant::now();
    for _ in 0..500 {
        std::hint::black_box(sched.due_expirations(base));
    }
    let due_expirations_ns = t1.elapsed().as_nanos() / 500;

    // 2. encode_node_snapshot_view + decode_node_snapshot across 5,000 keys.
    let mut store = Store::new();
    for i in 0..5_000u32 {
        store
            .apply(&Command::Put(PutReq {
                key: Bytes::from(format!("/node/snap/{i:05}")),
                value: Bytes::from_static(b"payload-value-0123456789"),
                ..Default::default()
            }))
            .unwrap();
    }
    let view = store.snapshot_view();
    let core = Bytes::from(vec![0x42u8; 4096]);
    let t2 = Instant::now();
    for _ in 0..10 {
        let enc = encode_node_snapshot_view(1000, &core, &view);
        let dec = decode_node_snapshot(&enc).unwrap();
        std::hint::black_box(dec.through);
    }
    let node_snap_ms = t2.elapsed().as_secs_f64() * 1000.0 / 10.0;

    // 3. Wal::open over 2,000 records.
    let tmp = tempfile::tempdir().unwrap();
    {
        let (mut wal, _) = Wal::open(tmp.path()).unwrap();
        let recs: Vec<quepaxa::Frame> = (0..2_000)
            .map(|i| quepaxa::Frame::from_bytes(Bytes::from(vec![(i % 251) as u8; 128])))
            .collect();
        wal.append(&recs).unwrap();
    }
    let t3 = Instant::now();
    for _ in 0..20 {
        let (_, recs) = Wal::open(tmp.path()).unwrap();
        std::hint::black_box(recs.len());
    }
    let wal_open_us = t3.elapsed().as_micros() / 20;

    println!(
        "BENCH_NODE next_deadline_ns={next_deadline_us} due_expirations_ns={due_expirations_ns} node_snap_5k_ms={node_snap_ms:.3} wal_open_2k_us={wal_open_us}"
    );
}

//! Repeatable release microbenchmarks for `pelago-mvcc` hot paths.

use std::time::Instant;

use bytes::Bytes;
use pelago_mvcc::{Command, CompactReq, PutReq, RangeReq, Store, decode_snapshot, encode_snapshot};

#[test]
#[ignore]
fn bench_mvcc_hot_paths() {
    // Build a 10,000-key store where 100 keys get overwritten once later.
    let mut store = Store::new();
    let keys: Vec<Bytes> = (0..10_000).map(|i| Bytes::from(format!("/bench/key/{i:05}"))).collect();
    for k in &keys {
        store
            .apply(&Command::Put(PutReq {
                key: k.clone(),
                value: Bytes::from_static(b"value-payload-0123456789abcdef0123456789"),
                ..Default::default()
            }))
            .unwrap();
    }
    for k in &keys[..100] {
        store
            .apply(&Command::Put(PutReq {
                key: k.clone(),
                value: Bytes::from_static(b"value-updated-0123456789abcdef0123456789"),
                ..Default::default()
            }))
            .unwrap();
    }
    let rev_after_updates = store.revision();

    // 1. Point get (20,000 iterations).
    let point_req = RangeReq { key: keys[5000].clone(), ..Default::default() };
    let t0 = Instant::now();
    for _ in 0..20_000 {
        let r = store.range(&point_req).unwrap();
        std::hint::black_box(r.kvs.len());
    }
    let point_ns = t0.elapsed().as_nanos() / 20_000;

    // 2. count_only over 10k keys (500 iterations).
    let count_req = RangeReq {
        key: Bytes::from_static(b"/bench/"),
        range_end: Bytes::from_static(b"/bencj"),
        count_only: true,
        ..Default::default()
    };
    let t1 = Instant::now();
    for _ in 0..500 {
        let r = store.range(&count_req).unwrap();
        std::hint::black_box(r.count);
    }
    let count_only_us = t1.elapsed().as_micros() / 500;

    // 3. limit=10 over 10k keys (500 iterations).
    let limit_req = RangeReq {
        key: Bytes::from_static(b"/bench/"),
        range_end: Bytes::from_static(b"/bencj"),
        limit: 10,
        ..Default::default()
    };
    let t2 = Instant::now();
    for _ in 0..500 {
        let r = store.range(&limit_req).unwrap();
        std::hint::black_box(r.kvs.len());
    }
    let limit_10_us = t2.elapsed().as_micros() / 500;

    // 4. snapshot encode + decode over 5,000 keys (10 iterations).
    let mut store5k = Store::new();
    for k in &keys[..5_000] {
        store5k
            .apply(&Command::Put(PutReq {
                key: k.clone(),
                value: Bytes::from_static(b"snap-val-0123456789"),
                ..Default::default()
            }))
            .unwrap();
    }
    let t3 = Instant::now();
    let mut snap_len = 0usize;
    for _ in 0..10 {
        let b = encode_snapshot(&store5k);
        snap_len = b.len();
        let dec = decode_snapshot(&b).unwrap();
        std::hint::black_box(dec.revision());
    }
    let snap_ms = t3.elapsed().as_secs_f64() * 1000.0 / 10.0;

    // 5. Store::compact touching only 100 revisions in a 10k-key store (measure 100 sequential single-step compactions vs bulk).
    // Reset updates on 100 keys + compact one step at a time across the last 100 revisions:
    let base = rev_after_updates - 99;
    let t4 = Instant::now();
    for r in base..=rev_after_updates {
        store.apply(&Command::Compact(CompactReq { revision: r })).unwrap();
    }
    let compact_100x_ms = t4.elapsed().as_secs_f64() * 1000.0;

    println!(
        "BENCH_MVCC point_get_ns={point_ns} count_only_10k_us={count_only_us} limit10_10k_us={limit_10_us} snap_5k_roundtrip_ms={snap_ms:.3} snap_bytes={snap_len} compact_100_revs_10k_ms={compact_100x_ms:.3}"
    );
}

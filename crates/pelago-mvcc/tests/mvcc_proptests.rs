//! Stateful property tests for `pelago-mvcc` lease epoch monotonicity (P1) and MVCC model equivalence.

use std::collections::BTreeMap;

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq, Error, KeyRange,
    KeyValue, MAX_LEASE_TTL, MemberMeta, PutReq, RangeReq, Reply, SnapshotError, SortOrder,
    SortTarget, Store, TxnOp, TxnReq, decode_snapshot, decode_snapshot_body, encode_snapshot,
};
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum LeaseOp {
    GrantExplicit { id: i64, ttl: i64 },
    GrantAuto { ttl: i64 },
    KeepAlive { slot: usize },
    Revoke { slot: usize },
    PutKey { key_idx: u8, slot: usize },
    Expire { id: i64, epoch_pick: usize },
    SnapshotRoundTrip,
}

fn lease_op_strategy() -> impl Strategy<Value = LeaseOp> {
    prop_oneof![
        (1i64..=4, 1i64..=60).prop_map(|(id, ttl)| LeaseOp::GrantExplicit { id, ttl }),
        (1i64..=60).prop_map(|ttl| LeaseOp::GrantAuto { ttl }),
        (0usize..8).prop_map(|slot| LeaseOp::KeepAlive { slot }),
        (0usize..8).prop_map(|slot| LeaseOp::Revoke { slot }),
        (0u8..6, 0usize..8).prop_map(|(key_idx, slot)| LeaseOp::PutKey { key_idx, slot }),
        (1i64..=8, 0usize..16).prop_map(|(id, epoch_pick)| LeaseOp::Expire { id, epoch_pick }),
        Just(LeaseOp::SnapshotRoundTrip),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn p1_lease_epoch_never_reused_across_revoke_regrant_and_snapshots(
        ops in prop::collection::vec(lease_op_strategy(), 1..80)
    ) {
        let mut store = Store::new();
        let mut active: BTreeMap<i64, u64> = BTreeMap::new();
        let mut retired: Vec<(i64, u64)> = Vec::new();
        let mut max_epoch = 0u64;

        for op in ops {
            match op {
                LeaseOp::GrantExplicit { id, ttl } => {
                    let res = store.apply(&Command::LeaseGrant { id, ttl_secs: ttl });
                    if active.contains_key(&id) {
                        prop_assert_eq!(res.unwrap_err(), Error::LeaseAlreadyExists(id));
                    } else {
                        let applied = res.unwrap();
                        if let Reply::LeaseGrant { id: assigned, epoch, .. } = applied.reply {
                            prop_assert_eq!(assigned, id);
                            prop_assert!(epoch > max_epoch, "epoch {epoch} reused <= {max_epoch}");
                            max_epoch = epoch;
                            active.insert(assigned, epoch);
                        } else {
                            panic!("unexpected reply");
                        }
                    }
                }
                LeaseOp::GrantAuto { ttl } => {
                    let applied = store.apply(&Command::LeaseGrant { id: 0, ttl_secs: ttl }).unwrap();
                    if let Reply::LeaseGrant { id, epoch, .. } = applied.reply {
                        prop_assert!(!active.contains_key(&id));
                        prop_assert!(epoch > max_epoch, "epoch {epoch} reused <= {max_epoch}");
                        max_epoch = epoch;
                        active.insert(id, epoch);
                    } else {
                        panic!("unexpected reply");
                    }
                }
                LeaseOp::KeepAlive { slot } => {
                    if let Some((&id, &old_ep)) = active.iter().nth(slot % active.len().max(1)) {
                        let applied = store.apply(&Command::LeaseKeepAlive { id }).unwrap();
                        if let Reply::LeaseKeepAlive { epoch, .. } = applied.reply {
                            prop_assert!(epoch > max_epoch, "keep_alive epoch {epoch} <= {max_epoch}");
                            retired.push((id, old_ep));
                            max_epoch = epoch;
                            active.insert(id, epoch);
                        } else {
                            panic!("unexpected reply");
                        }
                    }
                }
                LeaseOp::Revoke { slot } => {
                    if let Some((&id, &old_ep)) = active.iter().nth(slot % active.len().max(1)) {
                        store.apply(&Command::LeaseRevoke { id }).unwrap();
                        active.remove(&id);
                        retired.push((id, old_ep));
                    }
                }
                LeaseOp::PutKey { key_idx, slot } => {
                    if let Some((&id, _)) = active.iter().nth(slot % active.len().max(1)) {
                        let key = Bytes::from(format!("/lease/{key_idx}"));
                        store.apply(&Command::Put(PutReq {
                            key,
                            value: Bytes::from_static(b"v"),
                            lease: id,
                            ..Default::default()
                        })).unwrap();
                    }
                }
                LeaseOp::Expire { id, epoch_pick } => {
                    // Explicitly exercise retired (stale) epochs for `id`, including epoch 1 after ABA revoke+regrant.
                    let stale_for_id: Vec<u64> =
                        retired.iter().filter(|&&(rid, _)| rid == id).map(|&(_, ep)| ep).collect();
                    let target_epoch = if !stale_for_id.is_empty() {
                        stale_for_id[epoch_pick % stale_for_id.len()]
                    } else if epoch_pick % 3 == 0 {
                        1
                    } else {
                        *active.get(&id).unwrap_or(&9999)
                    };
                    let was_current = active.get(&id).copied() == Some(target_epoch);
                    let applied = store.apply(&Command::LeaseExpire { id, expected_epoch: target_epoch }).unwrap();
                    if was_current {
                        let ep = active.remove(&id).unwrap();
                        retired.push((id, ep));
                        prop_assert!(store.lease_info(id, false).is_none());
                    } else {
                        prop_assert_eq!(applied.lease_change, None);
                        if let Some(&cur_ep) = active.get(&id) {
                            prop_assert_eq!(store.lease_info(id, false).map(|l| l.epoch), Some(cur_ep));
                        }
                    }
                }
                LeaseOp::SnapshotRoundTrip => {
                    let bytes = encode_snapshot(&store);
                    store = decode_snapshot(&bytes).unwrap();
                    for (&id, &ep) in &active {
                        prop_assert_eq!(store.lease_info(id, false).map(|l| l.epoch), Some(ep));
                    }
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
enum KvOp {
    Put { k: u8, v: u8 },
    DelRange { a: u8, b: u8 },
    TxnCas { k: u8, expected_mod: Option<i64>, v_then: u8, del_else: bool },
    Compact,
    Snapshot,
}

fn key_bytes(idx: u8) -> Bytes {
    Bytes::from(format!("k{idx:02}"))
}

fn kv_op_strategy() -> impl Strategy<Value = KvOp> {
    prop_oneof![
        (0u8..8, 0u8..20).prop_map(|(k, v)| KvOp::Put { k, v }),
        (0u8..8, 0u8..=8).prop_map(|(a, b)| KvOp::DelRange { a: a.min(b), b: a.max(b) }),
        (0u8..8, prop::option::of(0i64..20), 0u8..20, any::<bool>()).prop_map(
            |(k, expected_mod, v_then, del_else)| KvOp::TxnCas {
                k,
                expected_mod,
                v_then,
                del_else
            }
        ),
        Just(KvOp::Compact),
        Just(KvOp::Snapshot),
    ]
}

#[derive(Default)]
struct RefModel {
    revision: i64,
    compacted_rev: i64,
    // Ordered list of (revision, Option<KeyValue>) per key
    hist: BTreeMap<Bytes, Vec<(i64, Option<KeyValue>)>>,
}

impl RefModel {
    fn new() -> Self {
        Self { revision: 1, compacted_rev: 0, hist: BTreeMap::new() }
    }

    fn latest(&self, key: &[u8]) -> Option<&KeyValue> {
        self.hist.get(key).and_then(|v| v.last()).and_then(|(_, kv)| kv.as_ref())
    }

    fn kv_at(&self, key: &[u8], rev: i64) -> Option<KeyValue> {
        let h = self.hist.get(key)?;
        h.iter().rfind(|(r, _)| *r <= rev).and_then(|(_, kv)| kv.clone())
    }

    fn put(&mut self, key: Bytes, val: Vec<u8>, rev: i64) {
        let prev = self.latest(&key).cloned();
        let (create_revision, version) = match prev {
            Some(p) => (p.create_revision, p.version + 1),
            None => (rev, 1),
        };
        let kv = KeyValue {
            key: key.clone(),
            create_revision,
            mod_revision: rev,
            version,
            value: Bytes::from(val),
            lease: 0,
        };
        self.hist.entry(key).or_default().push((rev, Some(kv)));
    }

    fn delete_range(&mut self, start: &Bytes, end: &Bytes, rev: i64) -> bool {
        let range = KeyRange::new(start.clone(), end.clone());
        let live_keys: Vec<Bytes> = self
            .hist
            .keys()
            .filter(|k| range.matches(k) && self.latest(k).is_some())
            .cloned()
            .collect();
        if live_keys.is_empty() {
            return false;
        }
        for k in live_keys {
            self.hist.entry(k).or_default().push((rev, None));
        }
        true
    }

    fn range(&self, req: &RangeReq) -> Vec<KeyValue> {
        let target = if req.revision <= 0 { self.revision } else { req.revision };
        let range = KeyRange::new(req.key.clone(), req.range_end.clone());
        let mut out = Vec::new();
        for k in self.hist.keys() {
            if !range.matches(k) {
                continue;
            }
            if let Some(kv) = self.kv_at(k, target) {
                out.push(kv);
            }
        }
        out
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn mvcc_model_equivalence_with_snapshots_and_compaction(
        ops in prop::collection::vec(kv_op_strategy(), 1..70)
    ) {
        let mut store = Store::new();
        let mut model = RefModel::new();
        let mut historical_revs = vec![1i64];

        for op in ops {
            match op {
                KvOp::Put { k, v } => {
                    let key = key_bytes(k);
                    let val = vec![v; usize::from(k + 1)];
                    store.apply(&Command::Put(PutReq {
                        key: key.clone(),
                        value: Bytes::from(val.clone()),
                        ..Default::default()
                    })).unwrap();
                    model.revision += 1;
                    model.put(key, val, model.revision);
                    historical_revs.push(model.revision);
                }
                KvOp::DelRange { a, b } => {
                    let start = key_bytes(a);
                    let end = if b == 8 { Bytes::from_static(b"k99") } else { key_bytes(b) };
                    let next_rev = model.revision + 1;
                    let changed = model.delete_range(&start, &end, next_rev);
                    let applied = store.apply(&Command::DeleteRange(DeleteRangeReq {
                        key: start,
                        range_end: end,
                        prev_kv: false,
                    })).unwrap();
                    if changed {
                        model.revision = next_rev;
                        historical_revs.push(model.revision);
                    }
                    prop_assert_eq!(applied.revision, model.revision);
                }
                KvOp::TxnCas { k, expected_mod, v_then, del_else } => {
                    let key = key_bytes(k);
                    let exp = expected_mod.unwrap_or_else(|| model.latest(&key).map_or(0, |kv| kv.mod_revision));
                    let cmp = Compare {
                        op: CompareOp::Equal,
                        key: key.clone(),
                        range_end: Bytes::new(),
                        target: CompareTarget::ModRevision(exp),
                    };
                    let success = vec![TxnOp::Put(PutReq {
                        key: key.clone(),
                        value: Bytes::from(vec![v_then; 3]),
                        ..Default::default()
                    })];
                    let failure = if del_else {
                        vec![TxnOp::DeleteRange(DeleteRangeReq {
                            key: key.clone(),
                            range_end: Bytes::new(),
                            prev_kv: false,
                        })]
                    } else {
                        vec![]
                    };
                    let matched = model.latest(&key).map_or(0, |kv| kv.mod_revision) == exp;
                    store.apply(&Command::Txn(TxnReq {
                        compare: vec![cmp],
                        success,
                        failure,
                    })).unwrap();
                    if matched {
                        model.revision += 1;
                        model.put(key, vec![v_then; 3], model.revision);
                        historical_revs.push(model.revision);
                    } else if del_else {
                        let next_rev = model.revision + 1;
                        if model.delete_range(&key, &Bytes::new(), next_rev) {
                            model.revision = next_rev;
                            historical_revs.push(model.revision);
                        }
                    }
                    prop_assert_eq!(store.revision(), model.revision);
                }
                KvOp::Compact => {
                    if model.revision > model.compacted_rev {
                        let target = (model.compacted_rev + model.revision + 1) / 2;
                        if target <= model.revision && target > model.compacted_rev {
                            store.apply(&Command::Compact(CompactReq { revision: target })).unwrap();
                            model.compacted_rev = target;
                            prop_assert_eq!(store.compacted_revision(), target);
                        }
                    }
                }
                KvOp::Snapshot => {
                    let snap = encode_snapshot(&store);
                    store = decode_snapshot(&snap).unwrap();
                }
            }

            prop_assert_eq!(store.revision(), model.revision);
            prop_assert_eq!(store.compacted_revision(), model.compacted_rev);

            // Check latest full range matches reference model identically.
            let full_req = RangeReq {
                key: Bytes::from_static(b"\0"),
                range_end: Bytes::from_static(b"\0"),
                ..Default::default()
            };
            let got = store.range(&full_req).unwrap();
            prop_assert_eq!(got.kvs, model.range(&full_req));

            // Check any surviving historical revisions match reference model identically.
            for &r in historical_revs.iter().rev().take(3) {
                if r >= model.compacted_rev {
                    let req = RangeReq {
                        key: Bytes::from_static(b"\0"),
                        range_end: Bytes::from_static(b"\0"),
                        revision: r,
                        ..Default::default()
                    };
                    let got_h = store.range(&req).unwrap();
                    prop_assert_eq!(got_h.kvs, model.range(&req));
                }
            }
        }
    }
}

// ---------- P-1: Deferred compaction + chunked KeyHistory snapshot sealing ----------

#[derive(Clone, Debug)]
enum DeferredOp {
    Put { key: u8, val: Vec<u8> },
    Delete { key: u8 },
    Compact,
    StepCompact(usize),
    FlushCompact,
    SnapshotViewAndSeal,
    SnapshotRoundTrip,
}

fn deferred_op_strategy() -> impl Strategy<Value = DeferredOp> {
    prop_oneof![
        4 => (0u8..6, prop::collection::vec(any::<u8>(), 0..24))
            .prop_map(|(key, val)| DeferredOp::Put { key, val }),
        2 => (0u8..6).prop_map(|key| DeferredOp::Delete { key }),
        2 => Just(DeferredOp::Compact),
        3 => (1usize..=8).prop_map(DeferredOp::StepCompact),
        1 => Just(DeferredOp::FlushCompact),
        2 => Just(DeferredOp::SnapshotViewAndSeal),
        1 => Just(DeferredOp::SnapshotRoundTrip),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn p1_deferred_compact_and_chunked_snapshot_sealing_matches_sync(
        ops in prop::collection::vec(deferred_op_strategy(), 1..140)
    ) {
        let mut sync_store = Store::new();
        let mut def_store = Store::new();
        let mut held_views = Vec::new();
        let all_req = RangeReq {
            key: Bytes::from_static(b"\0"),
            range_end: Bytes::from_static(b"\0"),
            ..Default::default()
        };

        for op in ops {
            match op {
                DeferredOp::Put { key, val } => {
                    let cmd = Command::Put(PutReq {
                        key: Bytes::from(format!("/p1/{key}")),
                        value: Bytes::from(val),
                        ..Default::default()
                    });
                    let r1 = sync_store.apply(&cmd);
                    let r2 = def_store.apply_deferred_compact(&cmd);
                    prop_assert_eq!(r1, r2);
                }
                DeferredOp::Delete { key } => {
                    let cmd = Command::DeleteRange(DeleteRangeReq {
                        key: Bytes::from(format!("/p1/{key}")),
                        ..Default::default()
                    });
                    let r1 = sync_store.apply(&cmd);
                    let r2 = def_store.apply_deferred_compact(&cmd);
                    prop_assert_eq!(r1, r2);
                }
                DeferredOp::Compact => {
                    let target = sync_store.revision();
                    if target > sync_store.compacted_revision() {
                        let cmd = Command::Compact(CompactReq { revision: target });
                        prop_assert_eq!(
                            sync_store.apply(&cmd),
                            def_store.apply_deferred_compact(&cmd)
                        );
                    }
                }
                DeferredOp::StepCompact(n) => {
                    def_store.step_compaction(n);
                    let _ = def_store.take_garbage();
                }
                DeferredOp::FlushCompact => {
                    def_store.flush_compaction();
                    let _ = def_store.take_garbage();
                }
                DeferredOp::SnapshotViewAndSeal => {
                    // Capturing snapshot_view must flush pending compaction and share chunks via Arc.
                    let view = def_store.snapshot_view();
                    prop_assert!(!def_store.has_pending_compaction());
                    prop_assert_eq!(def_store.approx_size_bytes(), sync_store.approx_size_bytes());
                    let encoded = pelago_mvcc::encode_snapshot_view(&view);
                    let decoded = decode_snapshot(&encoded).unwrap();
                    prop_assert_eq!(decoded.approx_size_bytes(), sync_store.approx_size_bytes());
                    prop_assert_eq!(decoded.hash_kv(0).unwrap(), sync_store.hash_kv(0).unwrap());
                    // Keep the last 2 views alive across subsequent writes to force tail sealing.
                    if held_views.len() >= 2 {
                        held_views.remove(0);
                    }
                    held_views.push(view);
                }
                DeferredOp::SnapshotRoundTrip => {
                    let enc_sync = encode_snapshot(&sync_store);
                    let enc_def = encode_snapshot(&def_store);
                    let dec_sync = decode_snapshot(&enc_sync).unwrap();
                    let dec_def = decode_snapshot(&enc_def).unwrap();
                    prop_assert_eq!(dec_def.hash_kv(0).unwrap(), dec_sync.hash_kv(0).unwrap());
                    prop_assert_eq!(dec_def.approx_size_bytes(), dec_sync.approx_size_bytes());
                    def_store = dec_def;
                }
            }

            // HashKV and Range must agree even mid-deferred-compaction.
            prop_assert_eq!(def_store.hash_kv(0).unwrap(), sync_store.hash_kv(0).unwrap());
            prop_assert_eq!(def_store.range(&all_req).unwrap(), sync_store.range(&all_req).unwrap());
            if !def_store.has_pending_compaction() {
                prop_assert_eq!(def_store.approx_size_bytes(), sync_store.approx_size_bytes());
            }
        }

        def_store.flush_compaction();
        prop_assert_eq!(def_store.approx_size_bytes(), sync_store.approx_size_bytes());
        prop_assert_eq!(def_store.hash_kv(0).unwrap(), sync_store.hash_kv(0).unwrap());
    }
}

// ---------- P-2: Nested Txn isolation, duplicate keys, and atomic rollback ----------

#[derive(Clone, Debug)]
enum TxnLeaf {
    Put { key: u8, val: u8 },
    PutBadEmptyKey,
    PutBadLease,
    PutIgnoreValMissing,
    Delete { key: u8 },
    Range { key: u8 },
}

fn txn_leaf_strategy() -> impl Strategy<Value = TxnLeaf> {
    prop_oneof![
        5 => (0u8..5, any::<u8>()).prop_map(|(key, val)| TxnLeaf::Put { key, val }),
        1 => Just(TxnLeaf::PutBadEmptyKey),
        1 => Just(TxnLeaf::PutBadLease),
        1 => Just(TxnLeaf::PutIgnoreValMissing),
        2 => (0u8..5).prop_map(|key| TxnLeaf::Delete { key }),
        2 => (0u8..5).prop_map(|key| TxnLeaf::Range { key }),
    ]
}

fn leaf_to_op(leaf: &TxnLeaf) -> TxnOp {
    match leaf {
        TxnLeaf::Put { key, val } => TxnOp::Put(PutReq {
            key: Bytes::from(format!("/txn/{key}")),
            value: Bytes::from(vec![*val]),
            prev_kv: true,
            ..Default::default()
        }),
        TxnLeaf::PutBadEmptyKey => TxnOp::Put(PutReq { key: Bytes::new(), ..Default::default() }),
        TxnLeaf::PutBadLease => TxnOp::Put(PutReq {
            key: Bytes::from_static(b"/txn/0"),
            lease: 999_999,
            ..Default::default()
        }),
        TxnLeaf::PutIgnoreValMissing => TxnOp::Put(PutReq {
            key: Bytes::from_static(b"/txn/never-exists"),
            ignore_value: true,
            ..Default::default()
        }),
        TxnLeaf::Delete { key } => TxnOp::DeleteRange(DeleteRangeReq {
            key: Bytes::from(format!("/txn/{key}")),
            prev_kv: true,
            ..Default::default()
        }),
        TxnLeaf::Range { key } => {
            TxnOp::Range(RangeReq { key: Bytes::from(format!("/txn/{key}")), ..Default::default() })
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn p2_nested_txn_isolation_dup_key_and_atomic_rollback(
        seed_puts in prop::collection::vec((0u8..5, any::<u8>()), 0..10),
        cmp_key in 0u8..5,
        cmp_op_idx in 0u8..4,
        cmp_target_idx in 0u8..5,
        cmp_val in 0i64..4,
        outer_ok in prop::collection::vec(txn_leaf_strategy(), 1..5),
        inner_ok in prop::collection::vec(txn_leaf_strategy(), 0..3),
        outer_fail in prop::collection::vec(txn_leaf_strategy(), 1..4),
    ) {
        let mut store = Store::new();
        for (k, v) in seed_puts {
            store
                .apply(&Command::Put(PutReq {
                    key: Bytes::from(format!("/txn/{k}")),
                    value: Bytes::from(vec![v]),
                    ..Default::default()
                }))
                .unwrap();
        }
        let before_store = store.clone();
        let before_rev = store.revision();
        let before_hash = store.hash_kv(0).unwrap();
        let before_bytes = store.approx_size_bytes();

        let op = match cmp_op_idx {
            0 => CompareOp::Equal,
            1 => CompareOp::NotEqual,
            2 => CompareOp::Greater,
            _ => CompareOp::Less,
        };
        let target = match cmp_target_idx {
            0 => CompareTarget::Version(cmp_val),
            1 => CompareTarget::CreateRevision(cmp_val),
            2 => CompareTarget::ModRevision(cmp_val),
            3 => CompareTarget::Value(Bytes::from(vec![cmp_val as u8])),
            _ => CompareTarget::Lease(cmp_val),
        };
        let mut success_ops: Vec<TxnOp> = outer_ok.iter().map(leaf_to_op).collect();
        if !inner_ok.is_empty() {
            success_ops.push(TxnOp::Txn(TxnReq {
                compare: vec![Compare {
                    key: Bytes::from(format!("/txn/{cmp_key}")),
                    range_end: Bytes::new(),
                    op: CompareOp::Greater,
                    target: CompareTarget::Version(0),
                }],
                success: inner_ok.iter().map(leaf_to_op).collect(),
                failure: vec![TxnOp::Put(PutReq {
                    key: Bytes::from_static(b"/txn/inner-else"),
                    value: Bytes::from_static(b"x"),
                    ..Default::default()
                })],
            }));
        }
        let failure_ops: Vec<TxnOp> = outer_fail.iter().map(leaf_to_op).collect();
        let txn = TxnReq {
            compare: vec![Compare {
                key: Bytes::from(format!("/txn/{cmp_key}")),
                range_end: Bytes::new(),
                op,
                target,
            }],
            success: success_ops,
            failure: failure_ops,
        };

        match store.apply(&Command::Txn(txn.clone())) {
            Err(_) => {
                // Failed Txn must leave Store bit-for-bit unchanged (atomic rollback).
                prop_assert_eq!(store.revision(), before_rev);
                prop_assert_eq!(store.hash_kv(0).unwrap(), before_hash);
                prop_assert_eq!(store.approx_size_bytes(), before_bytes);
            }
            Ok(applied) => {
                // Successful Txn advances revision by at most 1, and snapshot round-trips cleanly.
                prop_assert!(
                    store.revision() == before_rev || store.revision() == before_rev + 1
                );
                if !applied.events.is_empty() {
                    prop_assert_eq!(store.revision(), before_rev + 1);
                }
                if let Reply::Txn(txn_resp) = &applied.reply {
                    assert_txn_ranges_read_pre_txn_snapshot(
                        &before_store,
                        &txn,
                        txn_resp,
                        store.revision(),
                    );
                }
                let round = decode_snapshot(&encode_snapshot(&store)).unwrap();
                prop_assert_eq!(round.hash_kv(0).unwrap(), store.hash_kv(0).unwrap());
                prop_assert_eq!(round.approx_size_bytes(), store.approx_size_bytes());
            }
        }
    }
}

fn assert_txn_ranges_read_pre_txn_snapshot(
    before: &Store,
    req: &TxnReq,
    resp: &pelago_mvcc::TxnResp,
    final_rev: i64,
) {
    let branch = if resp.succeeded { &req.success } else { &req.failure };
    assert_eq!(branch.len(), resp.responses.len());
    for (op, op_resp) in branch.iter().zip(&resp.responses) {
        match (op, op_resp) {
            (TxnOp::Range(r), pelago_mvcc::TxnOpResp::Range(got)) => {
                let mut expected = before.range(r).expect("pre-txn range must succeed");
                expected.revision = final_rev;
                assert_eq!(got, &expected, "TxnOp::Range must read pre-txn snapshot: {r:?}");
            }
            (TxnOp::Txn(sub_req), pelago_mvcc::TxnOpResp::Txn(sub_resp)) => {
                assert_txn_ranges_read_pre_txn_snapshot(before, sub_req, sub_resp, final_rev);
            }
            _ => {}
        }
    }
}

#[test]
fn txn_range_reads_pre_txn_snapshot_across_all_fast_paths() {
    let mut store = Store::new();
    store
        .apply(&Command::Put(PutReq {
            key: Bytes::from_static(b"/iso/a"),
            value: Bytes::from_static(b"old-a"),
            ..Default::default()
        }))
        .unwrap();
    store
        .apply(&Command::Put(PutReq {
            key: Bytes::from_static(b"/iso/c"),
            value: Bytes::from_static(b"old-c"),
            ..Default::default()
        }))
        .unwrap();
    let before = store.clone();

    let txn = TxnReq {
        compare: Vec::new(),
        success: vec![
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"/iso/a"),
                value: Bytes::from_static(b"new-a"),
                ..Default::default()
            }),
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"/iso/b"),
                value: Bytes::from_static(b"new-b"),
                ..Default::default()
            }),
            TxnOp::DeleteRange(DeleteRangeReq {
                key: Bytes::from_static(b"/iso/c"),
                ..Default::default()
            }),
            // Point lookup after Put
            TxnOp::Range(RangeReq { key: Bytes::from_static(b"/iso/a"), ..Default::default() }),
            // Point lookup after Delete
            TxnOp::Range(RangeReq { key: Bytes::from_static(b"/iso/c"), ..Default::default() }),
            // count_only fast path
            TxnOp::Range(RangeReq {
                key: Bytes::from_static(b"/iso/"),
                range_end: Bytes::from_static(b"/iso0"),
                count_only: true,
                ..Default::default()
            }),
            // streaming limit fast path
            TxnOp::Range(RangeReq {
                key: Bytes::from_static(b"/iso/"),
                range_end: Bytes::from_static(b"/iso0"),
                limit: 2,
                ..Default::default()
            }),
            // general sorted scan
            TxnOp::Range(RangeReq {
                key: Bytes::from_static(b"/iso/"),
                range_end: Bytes::from_static(b"/iso0"),
                sort_order: SortOrder::Descend,
                sort_target: SortTarget::Value,
                ..Default::default()
            }),
        ],
        failure: Vec::new(),
    };

    let applied = store.apply(&Command::Txn(txn.clone())).unwrap();
    let Reply::Txn(resp) = applied.reply else { panic!("expected Txn reply") };
    assert_txn_ranges_read_pre_txn_snapshot(&before, &txn, &resp, store.revision());
}

// ---------- P-3: NOSPACE alarm enforcement and recovery ----------

#[derive(Clone, Debug)]
enum QuotaOp {
    Put(u8),
    TxnWithPut(u8),
    TxnReadOnly(u8),
    Delete(u8),
    Compact,
    ActivateAlarm(u64, u8),
    DeactivateAlarm(u64, u8),
}

fn quota_op_strategy() -> impl Strategy<Value = QuotaOp> {
    prop_oneof![
        3 => (0u8..4).prop_map(QuotaOp::Put),
        2 => (0u8..4).prop_map(QuotaOp::TxnWithPut),
        1 => (0u8..4).prop_map(QuotaOp::TxnReadOnly),
        2 => (0u8..4).prop_map(QuotaOp::Delete),
        1 => Just(QuotaOp::Compact),
        2 => (1u64..=3, 1u8..=2).prop_map(|(m, a)| QuotaOp::ActivateAlarm(m, a)),
        2 => (0u64..=3, 0u8..=2).prop_map(|(m, a)| QuotaOp::DeactivateAlarm(m, a)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn p3_nospace_alarm_enforcement_and_recovery(
        ops in prop::collection::vec(quota_op_strategy(), 1..80)
    ) {
        let mut store = Store::new();
        for op in ops {
            let nospace = store.has_nospace_alarm();
            let rev_before = store.revision();
            match op {
                QuotaOp::Put(k) => {
                    let res = store.apply(&Command::Put(PutReq {
                        key: Bytes::from(format!("/q/{k}")),
                        value: Bytes::from_static(b"v"),
                        ..Default::default()
                    }));
                    if nospace {
                        prop_assert_eq!(res.unwrap_err(), Error::NoSpace);
                        prop_assert_eq!(store.revision(), rev_before);
                    } else {
                        prop_assert!(res.is_ok());
                    }
                }
                QuotaOp::TxnWithPut(k) => {
                    let res = store.apply(&Command::Txn(TxnReq {
                        compare: Vec::new(),
                        success: vec![TxnOp::Put(PutReq {
                            key: Bytes::from(format!("/q/{k}")),
                            value: Bytes::from_static(b"v"),
                            ..Default::default()
                        })],
                        failure: Vec::new(),
                    }));
                    if nospace {
                        prop_assert_eq!(res.unwrap_err(), Error::NoSpace);
                        prop_assert_eq!(store.revision(), rev_before);
                    } else {
                        prop_assert!(res.is_ok());
                    }
                }
                QuotaOp::TxnReadOnly(k) => {
                    let res = store.apply(&Command::Txn(TxnReq {
                        compare: Vec::new(),
                        success: vec![TxnOp::Range(RangeReq {
                            key: Bytes::from(format!("/q/{k}")),
                            ..Default::default()
                        })],
                        failure: Vec::new(),
                    }));
                    prop_assert!(res.is_ok());
                }
                QuotaOp::Delete(k) => {
                    let res = store.apply(&Command::DeleteRange(DeleteRangeReq {
                        key: Bytes::from(format!("/q/{k}")),
                        ..Default::default()
                    }));
                    prop_assert!(res.is_ok());
                }
                QuotaOp::Compact => {
                    let target = store.revision();
                    if target > store.compacted_revision() {
                        let ok =
                            store.apply(&Command::Compact(CompactReq { revision: target })).is_ok();
                        prop_assert!(ok);
                    }
                }
                QuotaOp::ActivateAlarm(member_id, alarm) => {
                    store.apply(&Command::AlarmActivate { member_id, alarm }).unwrap();
                }
                QuotaOp::DeactivateAlarm(member_id, alarm) => {
                    store.apply(&Command::AlarmDeactivate { member_id, alarm }).unwrap();
                }
            }
        }
    }
}

// ---------- P-4: Range fast paths vs brute-force oracle ----------

fn naive_range_oracle(
    all_kvs_at_rev: &[KeyValue],
    req: &RangeReq,
    store_rev: i64,
) -> pelago_mvcc::RangeResp {
    let range = KeyRange::new(req.key.clone(), req.range_end.clone());
    let mut matched: Vec<KeyValue> = all_kvs_at_rev
        .iter()
        .filter(|kv| range.matches(&kv.key))
        .filter(|kv| req.min_mod_revision <= 0 || kv.mod_revision >= req.min_mod_revision)
        .filter(|kv| req.max_mod_revision <= 0 || kv.mod_revision <= req.max_mod_revision)
        .filter(|kv| req.min_create_revision <= 0 || kv.create_revision >= req.min_create_revision)
        .filter(|kv| req.max_create_revision <= 0 || kv.create_revision <= req.max_create_revision)
        .cloned()
        .collect();
    let count = matched.len() as i64;
    if req.count_only {
        return pelago_mvcc::RangeResp { revision: store_rev, kvs: Vec::new(), more: false, count };
    }
    match req.sort_order {
        SortOrder::None => {}
        SortOrder::Ascend => matched.sort_by(|a, b| match req.sort_target {
            SortTarget::Key => a.key.cmp(&b.key),
            SortTarget::Version => a.version.cmp(&b.version).then_with(|| a.key.cmp(&b.key)),
            SortTarget::Create => {
                a.create_revision.cmp(&b.create_revision).then_with(|| a.key.cmp(&b.key))
            }
            SortTarget::Mod => a.mod_revision.cmp(&b.mod_revision).then_with(|| a.key.cmp(&b.key)),
            SortTarget::Value => a.value.cmp(&b.value).then_with(|| a.key.cmp(&b.key)),
        }),
        SortOrder::Descend => matched.sort_by(|a, b| match req.sort_target {
            SortTarget::Key => b.key.cmp(&a.key),
            SortTarget::Version => b.version.cmp(&a.version).then_with(|| b.key.cmp(&a.key)),
            SortTarget::Create => {
                b.create_revision.cmp(&a.create_revision).then_with(|| b.key.cmp(&a.key))
            }
            SortTarget::Mod => b.mod_revision.cmp(&a.mod_revision).then_with(|| b.key.cmp(&a.key)),
            SortTarget::Value => b.value.cmp(&a.value).then_with(|| b.key.cmp(&a.key)),
        }),
    }
    let more = if req.limit > 0 && (matched.len() as i64) > req.limit {
        matched.truncate(req.limit as usize);
        true
    } else {
        false
    };
    if req.keys_only {
        for kv in &mut matched {
            kv.value = Bytes::new();
        }
    }
    pelago_mvcc::RangeResp { revision: store_rev, kvs: matched, more, count }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn p4_range_fast_paths_match_naive_oracle(
        mutations in prop::collection::vec((0u8..16, prop::option::of(0u8..8)), 1..40),
        queries in prop::collection::vec(
            (0u8..5, 0u8..16, 0u8..16, 0i64..10, any::<bool>(), 0u8..3, 0u8..5, any::<bool>(), any::<bool>(), 0i64..6, 0i64..6),
            1..20
        ),
    ) {
        let mut store = Store::new();
        let mut snapshots_by_rev: BTreeMap<i64, Vec<KeyValue>> = BTreeMap::new();
        let full = RangeReq {
            key: Bytes::from_static(b"\0"),
            range_end: Bytes::from_static(b"\0"),
            ..Default::default()
        };
        snapshots_by_rev.insert(1, Vec::new());

        for (k, v_opt) in mutations {
            let key = Bytes::from(format!("/r/{k:02}"));
            match v_opt {
                Some(v) => {
                    store
                        .apply(&Command::Put(PutReq {
                            key,
                            value: Bytes::from(vec![v; (v as usize % 4) + 1]),
                            ..Default::default()
                        }))
                        .unwrap();
                }
                None => {
                    store
                        .apply(&Command::DeleteRange(DeleteRangeReq { key, ..Default::default() }))
                        .unwrap();
                }
            }
            snapshots_by_rev.insert(store.revision(), store.range(&full).unwrap().kvs);
        }

        let cur_rev = store.revision();
        for (kind, k1, k2, limit, hist_flag, order_i, target_i, keys_only, count_only, min_m, max_m) in queries {
            let (key, range_end) = match kind {
                0 => (Bytes::from(format!("/r/{k1:02}")), Bytes::new()),
                1 => (Bytes::from(format!("/r/{k1:02}")), Bytes::from(format!("/r/{k2:02}"))),
                2 => (Bytes::from(format!("/r/{k1:02}")), Bytes::from_static(b"\0")),
                3 => (Bytes::from_static(b"\0"), Bytes::from_static(b"\0")),
                _ => (Bytes::from_static(b"/r/0"), Bytes::from_static(b"/r/1")),
            };
            let target_rev = if hist_flag && cur_rev > 1 {
                1 + (k1 as i64 % cur_rev)
            } else {
                0
            };
            let req = RangeReq {
                key,
                range_end,
                limit,
                revision: target_rev,
                sort_order: match order_i {
                    0 => SortOrder::None,
                    1 => SortOrder::Ascend,
                    _ => SortOrder::Descend,
                },
                sort_target: match target_i {
                    0 => SortTarget::Key,
                    1 => SortTarget::Version,
                    2 => SortTarget::Create,
                    3 => SortTarget::Mod,
                    _ => SortTarget::Value,
                },
                keys_only,
                count_only,
                min_mod_revision: if min_m > 2 { min_m } else { 0 },
                max_mod_revision: if max_m > 3 { max_m + 4 } else { 0 },
                min_create_revision: 0,
                max_create_revision: 0,
            };
            let lookup_rev = if target_rev <= 0 { cur_rev } else { target_rev };
            let oracle_kvs = snapshots_by_rev
                .range(..=lookup_rev)
                .next_back()
                .map(|(_, v)| v.as_slice())
                .unwrap_or(&[]);
            let expected = naive_range_oracle(oracle_kvs, &req, cur_rev);
            let actual = store.range(&req).unwrap();
            prop_assert_eq!(actual, expected);
        }
    }
}

// ---------- P-5: Full Command/Snapshot fuzz & lease bounds ----------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn p5_command_and_snapshot_decoders_never_panic_on_arbitrary_bytes(
        raw in prop::collection::vec(any::<u8>(), 0..512)
    ) {
        let _ = Command::decode(&raw);
        let _ = decode_snapshot(&raw);
        let _ = decode_snapshot_body(&raw);
    }

    #[test]
    fn p5_command_all_variants_roundtrip(
        key in prop::collection::vec(any::<u8>(), 1..16),
        val in prop::collection::vec(any::<u8>(), 0..16),
        id in 0i64..1000,
        ttl in 1i64..1000,
        epoch in 1u64..1000,
        node_id in 0u32..100,
        is_learner in any::<bool>(),
    ) {
        let cmds = vec![
            Command::Put(PutReq {
                key: Bytes::from(key.clone()),
                value: Bytes::from(val.clone()),
                lease: id,
                prev_kv: is_learner,
                ignore_value: !is_learner,
                ignore_lease: is_learner,
            }),
            Command::DeleteRange(DeleteRangeReq {
                key: Bytes::from(key.clone()),
                range_end: Bytes::from(val.clone()),
                prev_kv: is_learner,
            }),
            Command::Txn(TxnReq {
                compare: vec![Compare {
                    key: Bytes::from(key.clone()),
                    range_end: Bytes::new(),
                    op: CompareOp::Equal,
                    target: CompareTarget::Value(Bytes::from(val.clone())),
                }],
                success: vec![TxnOp::Put(PutReq {
                    key: Bytes::from(key.clone()),
                    value: Bytes::from(val),
                    ..Default::default()
                })],
                failure: vec![TxnOp::Range(RangeReq {
                    key: Bytes::from(key),
                    ..Default::default()
                })],
            }),
            Command::Compact(CompactReq { revision: id + 1 }),
            Command::LeaseGrant { id, ttl_secs: ttl },
            Command::LeaseRevoke { id: id + 1 },
            Command::LeaseKeepAlive { id: id + 1 },
            Command::LeaseExpire { id: id + 1, expected_epoch: epoch },
            Command::AlarmActivate { member_id: epoch, alarm: 1 },
            Command::AlarmDeactivate { member_id: epoch, alarm: 1 },
            Command::MemberMetaUpsert {
                id: node_id,
                meta: MemberMeta {
                    name: format!("n{node_id}"),
                    peer_urls: vec!["http://127.0.0.1:2380".into()],
                    client_urls: vec!["http://127.0.0.1:2379".into()],
                    is_learner,
                },
            },
            Command::MemberMetaRemove { id: node_id },
            Command::MemberAdd {
                min_id: node_id,
                meta: MemberMeta {
                    name: format!("m{node_id}"),
                    peer_urls: vec!["http://127.0.0.1:2381".into()],
                    client_urls: Vec::new(),
                    is_learner,
                },
            },
        ];
        for cmd in cmds {
            let encoded = cmd.encode();
            let decoded = Command::decode(&encoded).unwrap();
            prop_assert_eq!(decoded, cmd);
        }
    }

    #[test]
    fn p5_lease_bounds_enforced(
        bad_ttl in prop_oneof![i64::MIN..=0i64, (MAX_LEASE_TTL + 1)..=i64::MAX],
        bad_id in i64::MIN..=-1i64,
    ) {
        let mut store = Store::new();
        let err = store.apply(&Command::LeaseGrant { id: 0, ttl_secs: bad_ttl }).unwrap_err();
        if bad_ttl <= 0 {
            prop_assert_eq!(err, Error::InvalidTtl(bad_ttl));
        } else {
            prop_assert_eq!(err, Error::LeaseTtlTooLarge(bad_ttl));
        }
        let id_err = store.apply(&Command::LeaseGrant { id: bad_id, ttl_secs: 10 }).unwrap_err();
        prop_assert_eq!(id_err, Error::InvalidLeaseId(bad_id));
    }
}

#[test]
fn p5_decode_snapshot_body_rejects_duplicate_keys_and_empty_histories() {
    use bytes::{BufMut, BytesMut};

    // Helper to build a minimal snapshot body with custom key section.
    let build_body = |entries_fn: &dyn Fn(&mut BytesMut)| -> BytesMut {
        let mut b = BytesMut::new();
        b.put_i64_le(2); // revision
        b.put_i64_le(0); // compacted_rev
        b.put_i64_le(1); // lease next_id
        b.put_u64_le(1); // lease next_epoch
        b.put_u32_le(0); // 0 leases
        entries_fn(&mut b);
        b.put_u32_le(0); // 0 alarms
        b.put_u32_le(0); // next_member_id
        b.put_u32_le(0); // 0 member_meta
        b.put_u32_le(0); // 0 pending_reconfigs
        b
    };

    // 1. Empty key history (entry_count == 0).
    let empty_hist = build_body(&|b| {
        b.put_u32_le(1); // 1 key
        b.put_u32_le(1);
        b.put_slice(b"k");
        b.put_u32_le(0); // 0 entries -> must be rejected!
    });
    assert!(matches!(decode_snapshot_body(&empty_hist), Err(SnapshotError::Corrupt(_))));

    // 2. Duplicate key in snapshot.
    let dup_key = build_body(&|b| {
        b.put_u32_le(2); // 2 keys with same name "k"
        for rev in [1i64, 2i64] {
            b.put_u32_le(1);
            b.put_slice(b"k");
            b.put_u32_le(1); // 1 entry
            b.put_i64_le(rev);
            b.put_i64_le(0);
            b.put_u8(2); // Delete
            b.put_i64_le(rev);
        }
    });
    assert!(matches!(decode_snapshot_body(&dup_key), Err(SnapshotError::Corrupt(_))));

    // 3. Empty key bytes.
    let empty_key = build_body(&|b| {
        b.put_u32_le(1);
        b.put_u32_le(0); // empty key
        b.put_u32_le(1);
        b.put_i64_le(2);
        b.put_i64_le(0);
        b.put_u8(2);
        b.put_i64_le(2);
    });
    assert!(matches!(decode_snapshot_body(&empty_key), Err(SnapshotError::Corrupt(_))));
}

// ---------- P-12a: Membership & pending reconfigs across snapshots ----------

#[derive(Clone, Debug)]
enum MemberOp {
    Add { min_id: u32, learner: bool },
    Remove { idx: usize },
    ScheduleReconfig { slot: u64, voters: Vec<u32> },
    ActivateThrough { applied: u64 },
    Snapshot,
}

fn member_op_strategy() -> impl Strategy<Value = MemberOp> {
    prop_oneof![
        3 => (0u32..5, any::<bool>()).prop_map(|(min_id, learner)| MemberOp::Add { min_id, learner }),
        2 => (0usize..6).prop_map(|idx| MemberOp::Remove { idx }),
        2 => (1u64..20, prop::collection::vec(0u32..8, 1..5))
            .prop_map(|(slot, voters)| MemberOp::ScheduleReconfig { slot, voters }),
        2 => (1u64..25).prop_map(|applied| MemberOp::ActivateThrough { applied }),
        2 => Just(MemberOp::Snapshot),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn p12a_membership_and_reconfig_persist_across_snapshots(
        ops in prop::collection::vec(member_op_strategy(), 1..60)
    ) {
        let mut store = Store::new();
        let mut allocated_ids = std::collections::BTreeSet::new();
        let mut max_id: Option<u32> = None;

        for op in ops {
            match op {
                MemberOp::Add { min_id, learner } => {
                    let applied = store
                        .apply(&Command::MemberAdd {
                            min_id,
                            meta: MemberMeta {
                                name: format!("m-{min_id}"),
                                peer_urls: vec!["http://127.0.0.1:2380".into()],
                                client_urls: Vec::new(),
                                is_learner: learner,
                            },
                        })
                        .unwrap();
                    let Reply::MemberAdd { id, .. } = applied.reply else {
                        panic!("expected MemberAdd reply");
                    };
                    prop_assert!(id >= min_id);
                    prop_assert!(allocated_ids.insert(id), "member id {id} was reused");
                    if let Some(prev) = max_id {
                        prop_assert!(id > prev, "member id {id} not monotonic after {prev}");
                    }
                    max_id = Some(id);
                }
                MemberOp::Remove { idx } => {
                    let ids: Vec<u32> = store.member_meta().keys().copied().collect();
                    if !ids.is_empty() {
                        let target = ids[idx % ids.len()];
                        store.apply(&Command::MemberMetaRemove { id: target }).unwrap();
                        prop_assert!(!store.member_meta().contains_key(&target));
                    }
                }
                MemberOp::ScheduleReconfig { slot, voters } => {
                    store.schedule_reconfig(slot, voters.clone());
                    for v in voters {
                        prop_assert!(store.is_pending_voter(v));
                    }
                }
                MemberOp::ActivateThrough { applied } => {
                    let _ = store.activate_reconfigs_through(applied);
                }
                MemberOp::Snapshot => {
                    let meta_before = store.member_meta().clone();
                    let pending_check: Vec<(u32, bool)> =
                        (0u32..10).map(|id| (id, store.is_pending_voter(id))).collect();
                    let snap = encode_snapshot(&store);
                    store = decode_snapshot(&snap).unwrap();
                    prop_assert_eq!(store.member_meta(), &meta_before);
                    for (id, was_pending) in pending_check {
                        prop_assert_eq!(store.is_pending_voter(id), was_pending);
                    }
                }
            }
        }
    }
}

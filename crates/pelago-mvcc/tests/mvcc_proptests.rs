//! Stateful property tests for `pelago-mvcc` lease epoch monotonicity (P1) and MVCC model equivalence.

use std::collections::BTreeMap;

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq, Error, KeyRange,
    KeyValue, PutReq, RangeReq, Reply, Store, TxnOp, TxnReq, decode_snapshot, encode_snapshot,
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

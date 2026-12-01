//! Integration and property tests for `pelago-mvcc`.

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq, Error, EventKind,
    KeyRange, LeaseChange, MemberMeta, PutReq, RangeReq, Reply, SnapshotError, SortOrder,
    SortTarget, Store, TxnOp, TxnOpResp, TxnReq, decode_snapshot, encode_snapshot,
};
use proptest::prelude::*;

fn put(key: &'static [u8], value: &'static [u8]) -> Command {
    Command::Put(PutReq {
        key: Bytes::from_static(key),
        value: Bytes::from_static(value),
        ..Default::default()
    })
}

#[test]
fn put_range_history_and_compaction() {
    let mut store = Store::new();
    assert_eq!(store.revision(), 1);

    let a1 = store.apply(&put(b"/a", b"v1")).unwrap();
    assert_eq!(a1.revision, 2);
    let a2 = store.apply(&put(b"/a", b"v2")).unwrap();
    assert_eq!(a2.revision, 3);
    let a3 = store.apply(&put(b"/b", b"vb")).unwrap();
    assert_eq!(a3.revision, 4);

    // Historical read at rev 2 sees v1 and no /b.
    let r2 = store
        .range(&RangeReq {
            key: Bytes::from_static(b"\0"),
            range_end: Bytes::from_static(b"\0"),
            revision: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(r2.kvs.len(), 1);
    assert_eq!(r2.kvs[0].key.as_ref(), b"/a");
    assert_eq!(r2.kvs[0].value.as_ref(), b"v1");
    assert_eq!(r2.kvs[0].create_revision, 2);
    assert_eq!(r2.kvs[0].mod_revision, 2);
    assert_eq!(r2.kvs[0].version, 1);

    // Latest read sees /a=v2 (version 2, create_rev 2, mod_rev 3) and /b=vb.
    let r_latest = store
        .range(&RangeReq {
            key: Bytes::from_static(b"/"),
            range_end: Bytes::from_static(b"0"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(r_latest.kvs.len(), 2);
    assert_eq!(r_latest.kvs[0].version, 2);
    assert_eq!(r_latest.kvs[0].create_revision, 2);
    assert_eq!(r_latest.kvs[0].mod_revision, 3);

    // Compact at rev 3: rev 2 fails with Compacted, rev 3 succeeds with v2!
    store.apply(&Command::Compact(CompactReq { revision: 3 })).unwrap();
    assert_eq!(
        store.range(&RangeReq {
            key: Bytes::from_static(b"/a"),
            revision: 2,
            ..Default::default()
        }),
        Err(Error::Compacted { compacted_rev: 3 })
    );
    let r3 = store
        .range(&RangeReq { key: Bytes::from_static(b"/a"), revision: 3, ..Default::default() })
        .unwrap();
    assert_eq!(r3.kvs.len(), 1);
    assert_eq!(r3.kvs[0].value.as_ref(), b"v2");

    // Events since compact_rev (3) still include rev 3 with prev_kv=v1!
    let evs = store.events_since(3, &KeyRange::all(), true).unwrap();
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].0, 3);
    assert_eq!(evs[0].1[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v1");
    assert_eq!(evs[1].0, 4);

    // Future revision is rejected.
    assert_eq!(
        store.range(&RangeReq {
            key: Bytes::from_static(b"/a"),
            revision: 99,
            ..Default::default()
        }),
        Err(Error::FutureRevision { current_rev: 4 })
    );
}

#[test]
fn range_pagination_sorting_and_filters() {
    let mut store = Store::new();
    for (k, v) in [(b"k1", b"z"), (b"k2", b"a"), (b"k3", b"m"), (b"k4", b"b")] {
        store.apply(&put(k, v)).unwrap();
    }

    // Limit + more + total count (kube-apiserver paginated LIST contract).
    let page = store
        .range(&RangeReq {
            key: Bytes::from_static(b"k"),
            range_end: Bytes::from_static(b"l"),
            limit: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.count, 4);
    assert!(page.more);
    assert_eq!(page.kvs.len(), 2);
    assert_eq!(page.kvs[0].key.as_ref(), b"k1");
    assert_eq!(page.kvs[1].key.as_ref(), b"k2");

    // Sort by value descending + keys_only.
    let sorted = store
        .range(&RangeReq {
            key: Bytes::from_static(b"k"),
            range_end: Bytes::from_static(b"l"),
            sort_order: SortOrder::Descend,
            sort_target: SortTarget::Value,
            keys_only: true,
            ..Default::default()
        })
        .unwrap();
    let keys: Vec<&[u8]> = sorted.kvs.iter().map(|kv| kv.key.as_ref()).collect();
    assert_eq!(keys, vec![b"k1", b"k3", b"k4", b"k2"]);
    assert!(sorted.kvs.iter().all(|kv| kv.value.is_empty()));

    // Count only returns empty kvs with accurate count.
    let cnt = store
        .range(&RangeReq {
            key: Bytes::from_static(b"k"),
            range_end: Bytes::from_static(b"l"),
            count_only: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(cnt.count, 4);
    assert!(cnt.kvs.is_empty());
    assert!(!cnt.more);
}

#[test]
fn delete_noop_does_not_bump_revision_and_generation_resets_version() {
    let mut store = Store::new();
    let d0 = store
        .apply(&Command::DeleteRange(DeleteRangeReq {
            key: Bytes::from_static(b"missing"),
            ..Default::default()
        }))
        .unwrap();
    assert_eq!(d0.revision, 1);
    assert!(d0.events.is_empty());

    store.apply(&put(b"k", b"v1")).unwrap();
    store.apply(&put(b"k", b"v2")).unwrap();
    let del = store
        .apply(&Command::DeleteRange(DeleteRangeReq {
            key: Bytes::from_static(b"k"),
            prev_kv: true,
            ..Default::default()
        }))
        .unwrap();
    assert_eq!(del.revision, 4);
    assert_eq!(del.events.len(), 1);
    assert_eq!(del.events[0].kind, EventKind::Delete);
    assert_eq!(del.events[0].kv.mod_revision, 4);
    assert_eq!(del.events[0].prev_kv.as_ref().unwrap().value.as_ref(), b"v2");

    // Recreating resets version to 1 and sets new create_revision.
    store.apply(&put(b"k", b"v3")).unwrap();
    let r = store.range(&RangeReq { key: Bytes::from_static(b"k"), ..Default::default() }).unwrap();
    assert_eq!(r.kvs[0].version, 1);
    assert_eq!(r.kvs[0].create_revision, 5);
    assert_eq!(r.kvs[0].mod_revision, 5);
}

#[test]
fn txn_cas_range_compare_and_atomicity() {
    let mut store = Store::new();

    // CAS create (create_revision == 0): succeeds first time, fails second time.
    let cas = Command::Txn(TxnReq {
        compare: vec![Compare {
            op: CompareOp::Equal,
            key: Bytes::from_static(b"lock"),
            range_end: Bytes::new(),
            target: CompareTarget::CreateRevision(0),
        }],
        success: vec![TxnOp::Put(PutReq {
            key: Bytes::from_static(b"lock"),
            value: Bytes::from_static(b"owner-1"),
            ..Default::default()
        })],
        failure: vec![TxnOp::Range(RangeReq {
            key: Bytes::from_static(b"lock"),
            ..Default::default()
        })],
    });

    let r1 = store.apply(&cas).unwrap();
    assert_eq!(r1.revision, 2);
    let Reply::Txn(t1) = r1.reply else { panic!("expected txn reply") };
    assert!(t1.succeeded);

    let r2 = store.apply(&cas).unwrap();
    // Failure branch is read-only -> revision does NOT bump!
    assert_eq!(r2.revision, 2);
    let Reply::Txn(t2) = r2.reply else { panic!("expected txn reply") };
    assert!(!t2.succeeded);
    let TxnOpResp::Range(ref got) = t2.responses[0] else { panic!("expected range resp") };
    assert_eq!(got.kvs[0].value.as_ref(), b"owner-1");

    // Duplicate key write in same branch is rejected.
    let dup = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"x"),
                value: Bytes::from_static(b"1"),
                ..Default::default()
            }),
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"x"),
                value: Bytes::from_static(b"2"),
                ..Default::default()
            }),
        ],
        failure: vec![],
    });
    assert_eq!(store.apply(&dup), Err(Error::DuplicateKey));

    // Atomicity: if 2nd op references missing lease, 1st op is NOT committed.
    let partial_fail = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"a1"),
                value: Bytes::from_static(b"ok"),
                ..Default::default()
            }),
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"a2"),
                value: Bytes::from_static(b"bad"),
                lease: 999,
                ..Default::default()
            }),
        ],
        failure: vec![],
    });
    assert_eq!(store.apply(&partial_fail), Err(Error::LeaseNotFound(999)));
    assert_eq!(store.revision(), 2);
    assert!(
        store
            .range(&RangeReq { key: Bytes::from_static(b"a1"), ..Default::default() })
            .unwrap()
            .kvs
            .is_empty()
    );
}

#[test]
fn deterministic_leases_and_epoch_fenced_expiration() {
    let mut store = Store::new();
    let granted = store.apply(&Command::LeaseGrant { id: 0, ttl_secs: 10 }).unwrap();
    let Reply::LeaseGrant { id, epoch, .. } = granted.reply else { panic!("expected grant") };
    assert_eq!(id, 1);
    assert_eq!(epoch, 1);
    assert_eq!(granted.lease_change, Some(LeaseChange::Active { id: 1, ttl_secs: 10, epoch: 1 }));

    // Attach two keys to lease 1.
    store
        .apply(&Command::Put(PutReq {
            key: Bytes::from_static(b"/svc/a"),
            value: Bytes::from_static(b"1"),
            lease: id,
            ..Default::default()
        }))
        .unwrap();
    store
        .apply(&Command::Put(PutReq {
            key: Bytes::from_static(b"/svc/b"),
            value: Bytes::from_static(b"2"),
            lease: id,
            ..Default::default()
        }))
        .unwrap();

    // KeepAlive bumps epoch to 2.
    let ka = store.apply(&Command::LeaseKeepAlive { id }).unwrap();
    let Reply::LeaseKeepAlive { epoch: ep2, ttl_secs, .. } = ka.reply else {
        panic!("expected ka")
    };
    assert_eq!(ep2, 2);
    assert_eq!(ttl_secs, 10);

    // Stale expiration for epoch 1 is a deterministic no-op!
    let stale = store.apply(&Command::LeaseExpire { id, expected_epoch: 1 }).unwrap();
    assert_eq!(stale.reply, Reply::LeaseExpire { revision: store.revision(), expired: false });
    assert!(stale.events.is_empty());
    assert_eq!(store.lease_info(id, true).unwrap().keys.len(), 2);

    // Current-epoch expiration revokes lease and deletes attached keys in one revision.
    let expired = store.apply(&Command::LeaseExpire { id, expected_epoch: 2 }).unwrap();
    assert_eq!(expired.reply, Reply::LeaseExpire { revision: 4, expired: true });
    assert_eq!(expired.events.len(), 2);
    assert_eq!(expired.lease_change, Some(LeaseChange::Removed { id }));
    assert!(store.lease_info(id, true).is_none());
    assert!(
        store
            .range(&RangeReq {
                key: Bytes::from_static(b"/svc/"),
                range_end: Bytes::from_static(b"/svc0"),
                ..Default::default()
            })
            .unwrap()
            .kvs
            .is_empty()
    );
}

#[test]
fn command_codec_and_snapshot_round_trip() {
    let mut store = Store::new();
    let cmds = vec![
        Command::LeaseGrant { id: 0, ttl_secs: 30 },
        Command::Put(PutReq {
            key: Bytes::from_static(b"k1"),
            value: Bytes::from_static(b"v1"),
            lease: 1,
            prev_kv: true,
            ..Default::default()
        }),
        Command::Put(PutReq {
            key: Bytes::from_static(b"k1"),
            value: Bytes::from_static(b"v2"),
            ignore_lease: true,
            ..Default::default()
        }),
        Command::Put(PutReq {
            key: Bytes::from_static(b"k2"),
            value: Bytes::from_static(b"v2"),
            ..Default::default()
        }),
        Command::DeleteRange(DeleteRangeReq {
            key: Bytes::from_static(b"k2"),
            range_end: Bytes::new(),
            prev_kv: true,
        }),
        Command::Compact(CompactReq { revision: 3 }),
    ];

    for cmd in &cmds {
        let wire = cmd.encode();
        let decoded = Command::decode(&wire).unwrap();
        assert_eq!(&decoded, cmd);
        store.apply(&decoded).unwrap();
    }

    let snap = encode_snapshot(&store);
    let restored = decode_snapshot(&snap).unwrap();
    assert_eq!(restored, store);

    // Corrupted byte fails CRC check.
    let mut bad = snap.to_vec();
    bad[10] ^= 0xff;
    assert_eq!(decode_snapshot(&bad), Err(SnapshotError::BadChecksum));
}

proptest! {
    #[test]
    fn snapshot_preserves_store_and_codec_never_panics(
        ops in prop::collection::vec((0u8..4, prop::collection::vec(1u8..6, 1..4), prop::collection::vec(0u8..255, 0..8)), 1..40)
    ) {
        let mut s1 = Store::new();
        let mut s2 = Store::new();
        for (kind, k, v) in ops {
            let cmd = match kind {
                0 => Command::Put(PutReq { key: Bytes::from(k), value: Bytes::from(v), ..Default::default() }),
                1 => Command::DeleteRange(DeleteRangeReq { key: Bytes::from(k), ..Default::default() }),
                2 => Command::LeaseGrant { id: 0, ttl_secs: 5 },
                _ => Command::Compact(CompactReq { revision: s1.revision() }),
            };
            let wire = cmd.encode();
            let dec = Command::decode(&wire).unwrap();
            let r1 = s1.apply(&cmd);
            let r2 = s2.apply(&dec);
            prop_assert_eq!(r1, r2);
        }
        let snap = encode_snapshot(&s1);
        let restored = decode_snapshot(&snap).unwrap();
        prop_assert_eq!(restored, s1);
    }
}

#[test]
fn inverted_and_equal_key_range_does_not_panic() {
    let mut store = Store::new();
    store.apply(&put(b"a", b"1")).unwrap();
    store.apply(&put(b"m", b"2")).unwrap();
    store.apply(&put(b"z", b"3")).unwrap();

    // Inverted range [z, a) and empty range [m, m) must return empty, never panic.
    let inv = store
        .range(&RangeReq {
            key: Bytes::from_static(b"z"),
            range_end: Bytes::from_static(b"a"),
            ..Default::default()
        })
        .unwrap();
    assert!(inv.kvs.is_empty());
    assert_eq!(inv.count, 0);

    let eq = store
        .range(&RangeReq {
            key: Bytes::from_static(b"m"),
            range_end: Bytes::from_static(b"m"),
            ..Default::default()
        })
        .unwrap();
    assert!(eq.kvs.is_empty());

    let del = store
        .apply(&Command::DeleteRange(DeleteRangeReq {
            key: Bytes::from_static(b"z"),
            range_end: Bytes::from_static(b"a"),
            prev_kv: true,
        }))
        .unwrap();
    assert_eq!(del.revision, 4);
    assert!(del.events.is_empty());

    let txn = store
        .apply(&Command::Txn(TxnReq {
            compare: vec![Compare {
                op: CompareOp::Equal,
                key: Bytes::from_static(b"z"),
                range_end: Bytes::from_static(b"a"),
                target: CompareTarget::Version(0),
            }],
            success: vec![],
            failure: vec![],
        }))
        .unwrap();
    let Reply::Txn(t) = txn.reply else { panic!("expected txn") };
    assert!(t.succeeded);
}

#[test]
fn member_meta_commands_codec_and_snapshot_roundtrip() {
    let mut store = Store::new();
    let upsert = Command::MemberMetaUpsert {
        id: 3,
        meta: MemberMeta {
            name: "node-3".to_owned(),
            peer_urls: vec!["tcp://127.0.0.1:2383".to_owned()],
            client_urls: vec!["http://127.0.0.1:2373".to_owned()],
            is_learner: true,
        },
    };
    let wire = upsert.encode();
    assert_eq!(Command::decode(&wire).unwrap(), upsert);
    let applied = store.apply(&upsert).unwrap();
    assert_eq!(applied.revision, 1);
    assert_eq!(store.member_meta().len(), 1);
    assert!(store.member_meta()[&3].is_learner);

    let add = Command::MemberAdd {
        min_id: 3,
        meta: MemberMeta {
            name: String::new(),
            peer_urls: vec!["tcp://127.0.0.1:2384".to_owned()],
            client_urls: Vec::new(),
            is_learner: true,
        },
    };
    assert_eq!(Command::decode(&add.encode()).unwrap(), add);
    let added = store.apply(&add).unwrap();
    let Reply::MemberAdd { id, meta, .. } = added.reply else { panic!("expected MemberAdd") };
    assert_eq!(id, 4);
    assert_eq!(meta.name, "node-4");
    assert_eq!(store.next_member_id(), 5);

    store.schedule_reconfig(100, vec![0, 1, 2, 4]);
    let snap = encode_snapshot(&store);
    let restored = decode_snapshot(&snap).unwrap();
    assert_eq!(restored, store);

    let mut promoted = restored;
    let (activated, removed) = promoted.activate_reconfigs_through(100);
    assert!(activated);
    assert!(removed.is_empty());
    assert!(!promoted.member_meta()[&4].is_learner);
    // Unpromoted learner 3 stays a learner.
    assert!(promoted.member_meta()[&3].is_learner);

    // Removing voter 4 via reconfiguration deterministically removes its metadata and never reuses ID 4.
    promoted.schedule_reconfig(200, vec![0, 1, 2]);
    let (activated2, removed2) = promoted.activate_reconfigs_through(200);
    assert!(activated2);
    assert_eq!(removed2, vec![4]);
    assert!(!promoted.member_meta().contains_key(&4));
    // Removing a bootstrap voter (not in member_meta) still reports activated=true so PeerTable prunes it.
    promoted.schedule_reconfig(300, vec![0, 1]);
    let (activated3, removed3) = promoted.activate_reconfigs_through(300);
    assert!(activated3);
    assert!(removed3.is_empty());
    let add2 = promoted.apply(&add).unwrap();
    let Reply::MemberAdd { id: id2, .. } = add2.reply else { panic!("expected MemberAdd") };
    assert_eq!(id2, 5);

    let remove = Command::MemberMetaRemove { id: 3 };
    let wire_rm = remove.encode();
    assert_eq!(Command::decode(&wire_rm).unwrap(), remove);
    store.apply(&remove).unwrap();
    assert!(!store.member_meta().contains_key(&3));
}

#[test]
fn nospace_alarm_is_enforced_deterministically_in_store_apply() {
    let mut store = Store::new();
    store.apply(&put(b"k", b"v")).unwrap();
    assert_eq!(store.revision(), 2);

    store.apply(&Command::AlarmActivate { member_id: 1, alarm: 1 }).unwrap();
    assert!(store.has_nospace_alarm());

    // Direct Put fails deterministically without bumping revision.
    assert_eq!(store.apply(&put(b"k2", b"v2")), Err(Error::NoSpace));
    assert_eq!(store.revision(), 2);

    // Conditional Txn taking a read-only success branch succeeds even if failure has Put.
    let read_branch_txn = Command::Txn(TxnReq {
        compare: vec![Compare {
            key: Bytes::from_static(b"k"),
            range_end: Bytes::new(),
            op: CompareOp::Equal,
            target: CompareTarget::Value(Bytes::from_static(b"v")),
        }],
        success: vec![TxnOp::Range(RangeReq {
            key: Bytes::from_static(b"k"),
            ..Default::default()
        })],
        failure: vec![TxnOp::Put(PutReq {
            key: Bytes::from_static(b"k2"),
            value: Bytes::from_static(b"x"),
            ..Default::default()
        })],
    });
    assert!(!read_branch_txn.always_puts());
    let ok = store.apply(&read_branch_txn).unwrap();
    assert_eq!(ok.revision, 2);

    // Conditional Txn taking the failure Put branch fails with Error::NoSpace.
    let put_branch_txn = Command::Txn(TxnReq {
        compare: vec![Compare {
            key: Bytes::from_static(b"k"),
            range_end: Bytes::new(),
            op: CompareOp::Equal,
            target: CompareTarget::Value(Bytes::from_static(b"other")),
        }],
        success: vec![TxnOp::Range(RangeReq {
            key: Bytes::from_static(b"k"),
            ..Default::default()
        })],
        failure: vec![TxnOp::Put(PutReq {
            key: Bytes::from_static(b"k2"),
            value: Bytes::from_static(b"x"),
            ..Default::default()
        })],
    });
    assert_eq!(store.apply(&put_branch_txn), Err(Error::NoSpace));
    assert_eq!(store.revision(), 2);

    // DeleteRange, Compact, and AlarmDeactivate remain allowed to recover space.
    store
        .apply(&Command::DeleteRange(DeleteRangeReq {
            key: Bytes::from_static(b"k"),
            ..Default::default()
        }))
        .unwrap();
    let rev = store.revision();
    store.apply(&Command::Compact(CompactReq { revision: rev })).unwrap();
    store.apply(&Command::AlarmDeactivate { member_id: 0, alarm: 1 }).unwrap();
    assert!(!store.has_nospace_alarm());
    store.apply(&put(b"k2", b"v2")).unwrap();
}

#[test]
fn deferred_incremental_compaction_converges_with_synchronous_apply() {
    let mut sync_store = Store::new();
    let mut def_store = Store::new();
    let keys: Vec<Bytes> = (0..12).map(|i| Bytes::from(format!("/k/{i:02}"))).collect();

    for round in 0..8 {
        for (i, k) in keys.iter().enumerate() {
            let cmd = if round == 7 && i % 2 == 0 {
                Command::DeleteRange(DeleteRangeReq { key: k.clone(), ..Default::default() })
            } else {
                Command::Put(PutReq {
                    key: k.clone(),
                    value: Bytes::from(format!("v-{round}-{i}")),
                    ..Default::default()
                })
            };
            sync_store.apply(&cmd).unwrap();
            def_store.apply_deferred_compact(&cmd).unwrap();
        }
    }

    let mid = sync_store.revision() / 2;
    let end = sync_store.revision();
    sync_store.apply(&Command::Compact(CompactReq { revision: mid })).unwrap();
    def_store.apply_deferred_compact(&Command::Compact(CompactReq { revision: mid })).unwrap();
    // Run one small slice (2 keys) before issuing an overlapping compaction.
    assert!(def_store.step_compaction(2));
    assert!(def_store.has_pending_compaction());

    sync_store.apply(&Command::Compact(CompactReq { revision: end })).unwrap();
    def_store.apply_deferred_compact(&Command::Compact(CompactReq { revision: end })).unwrap();
    while def_store.step_compaction(2) {}
    assert!(!def_store.has_pending_compaction());
    assert!(def_store.take_garbage().is_some());

    assert_eq!(def_store.approx_size_bytes(), sync_store.approx_size_bytes());
    assert_eq!(def_store.hash_kv(0).unwrap(), sync_store.hash_kv(0).unwrap());
    assert_eq!(def_store, sync_store);
}

//! Integration and property tests for `pelago-mvcc`.

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq, Error, EventKind,
    KeyRange, LeaseChange, MAX_LEASE_TTL, PutReq, RangeReq, Reply, SnapshotError, SortOrder,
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
fn nested_txn_atomicity_and_cross_level_duplicate_key() {
    let mut store = Store::new();

    // Nested compare must evaluate against pre-txn state, NOT earlier uncommitted Put in same txn.
    let txn_ok = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"new"),
                ..Default::default()
            }),
            TxnOp::Txn(TxnReq {
                compare: vec![Compare {
                    op: CompareOp::Equal,
                    key: Bytes::from_static(b"k"),
                    range_end: Bytes::new(),
                    target: CompareTarget::Value(Bytes::from_static(b"new")),
                }],
                success: vec![TxnOp::Put(PutReq {
                    key: Bytes::from_static(b"k2"),
                    value: Bytes::from_static(b"bad"),
                    lease: 999,
                    ..Default::default()
                })],
                failure: vec![],
            }),
        ],
        failure: vec![],
    });
    let res = store.apply(&txn_ok).unwrap();
    assert_eq!(res.revision, 2);
    // Subsequent write must succeed without any revision invariant panic.
    let r2 = store.apply(&put(b"k", b"v2")).unwrap();
    assert_eq!(r2.revision, 3);

    // Cross-level duplicate key (outer Put + nested Put on same key) must be rejected.
    let dup_nested = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"dup"),
                value: Bytes::from_static(b"1"),
                ..Default::default()
            }),
            TxnOp::Txn(TxnReq {
                compare: vec![],
                success: vec![TxnOp::Put(PutReq {
                    key: Bytes::from_static(b"dup"),
                    value: Bytes::from_static(b"2"),
                    ..Default::default()
                })],
                failure: vec![],
            }),
        ],
        failure: vec![],
    });
    assert_eq!(store.apply(&dup_nested), Err(Error::DuplicateKey));

    // Sibling after nested txn writing same key must also be rejected.
    let dup_after_nested = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![
            TxnOp::Txn(TxnReq {
                compare: vec![],
                success: vec![TxnOp::Put(PutReq {
                    key: Bytes::from_static(b"dup2"),
                    value: Bytes::from_static(b"1"),
                    ..Default::default()
                })],
                failure: vec![],
            }),
            TxnOp::Put(PutReq {
                key: Bytes::from_static(b"dup2"),
                value: Bytes::from_static(b"2"),
                ..Default::default()
            }),
        ],
        failure: vec![],
    });
    assert_eq!(store.apply(&dup_after_nested), Err(Error::DuplicateKey));

    // Mutually exclusive success/failure branches of a nested txn MAY write the same key.
    let exclusive_ok = Command::Txn(TxnReq {
        compare: vec![],
        success: vec![TxnOp::Txn(TxnReq {
            compare: vec![Compare {
                op: CompareOp::Equal,
                key: Bytes::from_static(b"excl"),
                range_end: Bytes::new(),
                target: CompareTarget::Version(0),
            }],
            success: vec![TxnOp::Put(PutReq {
                key: Bytes::from_static(b"excl"),
                value: Bytes::from_static(b"a"),
                ..Default::default()
            })],
            failure: vec![TxnOp::Put(PutReq {
                key: Bytes::from_static(b"excl"),
                value: Bytes::from_static(b"b"),
                ..Default::default()
            })],
        })],
        failure: vec![],
    });
    assert!(store.apply(&exclusive_ok).is_ok());
}

#[test]
fn lease_negative_id_double_compact_and_malformed_codecs_rejected() {
    let mut store = Store::new();
    assert_eq!(
        store.apply(&Command::LeaseGrant { id: -5, ttl_secs: 10 }),
        Err(Error::InvalidLeaseId(-5))
    );

    store.apply(&put(b"a", b"1")).unwrap(); // rev 2
    store.apply(&put(b"a", b"2")).unwrap(); // rev 3
    store.apply(&Command::Compact(CompactReq { revision: 3 })).unwrap();
    // Repeating compaction at or below compacted_rev returns Compacted (matching etcd v3).
    assert_eq!(
        store.apply(&Command::Compact(CompactReq { revision: 3 })),
        Err(Error::Compacted { compacted_rev: 3 })
    );
    assert_eq!(
        store.apply(&Command::Compact(CompactReq { revision: -1 })),
        Err(Error::Compacted { compacted_rev: 3 })
    );

    // Malformed command bytes must return Err, never panic.
    assert!(Command::decode(&[]).is_err());
    assert!(Command::decode(&[99, 1]).is_err());
    assert!(Command::decode(&[1, 255]).is_err());
    let mut valid_with_trailing = put(b"k", b"v").encode().to_vec();
    valid_with_trailing.push(0xaa);
    assert!(Command::decode(&valid_with_trailing).is_err());

    // Snapshot with valid CRC but invalid revision bounds (revision = 0) must be rejected.
    let mut snap = encode_snapshot(&store).to_vec();
    snap[8..16].copy_from_slice(&0i64.to_le_bytes());
    let len = snap.len();
    let crc = crc32fast::hash(&snap[..len - 4]);
    snap[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(decode_snapshot(&snap), Err(SnapshotError::Corrupt(_))));

    // Oversized Lease TTL must be rejected cleanly (preventing Instant overflow panics).
    assert_eq!(
        store.apply(&Command::LeaseGrant { id: 0, ttl_secs: MAX_LEASE_TTL + 1 }),
        Err(Error::LeaseTtlTooLarge(MAX_LEASE_TTL + 1))
    );
    assert_eq!(
        store.apply(&Command::LeaseGrant { id: 0, ttl_secs: i64::MAX }),
        Err(Error::LeaseTtlTooLarge(i64::MAX))
    );

    // Deterministic HashKV: equal stores hash identically, compacted/future revs return errors.
    let h_cur = store.hash_kv(0).unwrap();
    assert_eq!(h_cur, store.hash_kv(store.revision()).unwrap());
    assert_eq!(h_cur.compact_revision, 3);
    assert_eq!(store.hash_kv(2), Err(Error::Compacted { compacted_rev: 3 }));
    assert_eq!(
        store.hash_kv(store.revision() + 1),
        Err(Error::FutureRevision { current_rev: store.revision() })
    );
}

//! Edge-case tests for nested txns, malformed codecs, alarms, and snapshot bounds.

use bytes::Bytes;
use pelago_mvcc::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, Error, MAX_LEASE_TTL, PutReq, Reply,
    SnapshotError, Store, TxnOp, TxnReq, decode_snapshot, encode_snapshot,
};

fn put(key: &'static [u8], value: &'static [u8]) -> Command {
    Command::Put(PutReq {
        key: Bytes::from_static(key),
        value: Bytes::from_static(value),
        ..Default::default()
    })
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
    assert_eq!(
        store.apply(&Command::Compact(CompactReq { revision: 3 })),
        Err(Error::Compacted { compacted_rev: 3 })
    );
    assert_eq!(
        store.apply(&Command::Compact(CompactReq { revision: -1 })),
        Err(Error::Compacted { compacted_rev: 3 })
    );

    assert!(Command::decode(&[]).is_err());
    assert!(Command::decode(&[99, 1]).is_err());
    assert!(Command::decode(&[1, 255]).is_err());
    let mut valid_with_trailing = put(b"k", b"v").encode().to_vec();
    valid_with_trailing.push(0xaa);
    assert!(Command::decode(&valid_with_trailing).is_err());

    let mut snap = encode_snapshot(&store).to_vec();
    snap[8..16].copy_from_slice(&0i64.to_le_bytes());
    let len = snap.len();
    let crc = crc32fast::hash(&snap[..len - 4]);
    snap[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(decode_snapshot(&snap), Err(SnapshotError::Corrupt(_))));

    assert_eq!(
        store.apply(&Command::LeaseGrant { id: 0, ttl_secs: MAX_LEASE_TTL + 1 }),
        Err(Error::LeaseTtlTooLarge(MAX_LEASE_TTL + 1))
    );
    assert_eq!(
        store.apply(&Command::LeaseGrant { id: 0, ttl_secs: i64::MAX }),
        Err(Error::LeaseTtlTooLarge(i64::MAX))
    );

    let h_cur = store.hash_kv(0).unwrap();
    assert_eq!(h_cur, store.hash_kv(store.revision()).unwrap());
    assert_eq!(h_cur.compact_revision, 3);
    assert_eq!(store.hash_kv(2), Err(Error::Compacted { compacted_rev: 3 }));
    assert_eq!(
        store.hash_kv(store.revision() + 1),
        Err(Error::FutureRevision { current_rev: store.revision() })
    );
}

#[test]
fn alarm_commands_codec_and_snapshot_round_trip() {
    let mut store = Store::new();
    let act1 = Command::AlarmActivate { member_id: 1, alarm: 1 };
    assert_eq!(Command::decode(&act1.encode()).unwrap(), act1);
    let r1 = store.apply(&act1).unwrap();
    assert_eq!(r1.reply, Reply::Alarm { revision: 1, alarms: vec![(1, 1)] });

    store.apply(&Command::AlarmActivate { member_id: 2, alarm: 2 }).unwrap();
    assert_eq!(store.alarms(), vec![(1, 1), (2, 2)]);

    let snap = encode_snapshot(&store);
    let restored = decode_snapshot(&snap).unwrap();
    assert_eq!(restored, store);

    let deact = Command::AlarmDeactivate { member_id: 1, alarm: 0 };
    assert_eq!(Command::decode(&deact.encode()).unwrap(), deact);
    let r2 = store.apply(&deact).unwrap();
    assert_eq!(r2.reply, Reply::Alarm { revision: 1, alarms: vec![(1, 1)] });
    assert_eq!(store.alarms(), vec![(2, 2)]);
}

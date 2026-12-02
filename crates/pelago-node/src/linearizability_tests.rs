//! Unit and negative-injection tests for the KV linearizability and serializable prefix checker.

use super::*;
use pelago_mvcc::{Compare, CompareOp, CompareTarget, PutResp, TxnOp, TxnOpResp};

fn k(s: &str) -> Bytes {
    Bytes::from(s.as_bytes().to_vec())
}

fn put_op(id: usize, key: &str, val: &str, inv: u64, ret: u64, rev: i64) -> HistoryEntry {
    HistoryEntry {
        id,
        node_id: 0,
        op: KvOp::Put { key: k(key), value: k(val), lease: 0, prev_kv: false },
        invoke_ns: inv,
        ret_ns: ret,
        outcome: KvOutcome::Put { revision: rev, prev_kv: None },
    }
}

fn get_op(
    id: usize,
    node: u32,
    key: &str,
    val: Option<&str>,
    create_rev: i64,
    mod_rev: i64,
    resp_rev: i64,
    inv: u64,
    ret: u64,
    serializable: bool,
) -> HistoryEntry {
    let kvs = val
        .map(|v| {
            vec![KeyValue {
                key: k(key),
                create_revision: create_rev,
                mod_revision: mod_rev,
                version: 1,
                value: k(v),
                lease: 0,
            }]
        })
        .unwrap_or_default();
    let count = kvs.len() as i64;
    HistoryEntry {
        id,
        node_id: node,
        op: KvOp::Range { req: RangeReq { key: k(key), ..Default::default() }, serializable },
        invoke_ns: inv,
        ret_ns: ret,
        outcome: KvOutcome::Range(RangeResp { revision: resp_rev, kvs, count, more: false }),
    }
}

#[test]
fn accepts_concurrent_linearizable_history_and_serializable_reads() {
    let history = vec![
        put_op(0, "a", "v1", 10, 30, 2),
        put_op(1, "b", "v2", 15, 25, 3),
        get_op(2, 1, "a", Some("v1"), 2, 2, 3, 35, 40, false),
        get_op(3, 2, "b", None, 0, 0, 2, 35, 45, true),
    ];
    check_linearizability(&history, CheckerConfig::strict()).expect("valid history");
}

#[test]
fn accepts_indeterminate_write_that_committed_or_aborted() {
    // Indeterminate write at rev 2 committed because later completed put got rev 3 and read saw it.
    let committed = vec![
        HistoryEntry {
            id: 0,
            node_id: 0,
            op: KvOp::Put { key: k("a"), value: k("v1"), lease: 0, prev_kv: false },
            invoke_ns: 10,
            ret_ns: u64::MAX,
            outcome: KvOutcome::Indeterminate,
        },
        put_op(1, "b", "v2", 12, 30, 3),
        get_op(2, 1, "a", Some("v1"), 2, 2, 3, 35, 40, false),
    ];
    check_linearizability(&committed, CheckerConfig::strict())
        .expect("committed indeterminate write must linearize");

    // Indeterminate write that never committed must also linearize when skipped.
    let aborted = vec![
        HistoryEntry {
            id: 0,
            node_id: 0,
            op: KvOp::Put { key: k("a"), value: k("ghost"), lease: 0, prev_kv: false },
            invoke_ns: 10,
            ret_ns: u64::MAX,
            outcome: KvOutcome::Indeterminate,
        },
        put_op(1, "b", "v2", 12, 30, 2),
        get_op(2, 1, "a", None, 0, 0, 2, 35, 40, false),
    ];
    check_linearizability(&aborted, CheckerConfig::strict())
        .expect("aborted indeterminate write must linearize");
}

#[test]
fn rejects_stale_linearizable_read_lost_write_and_broken_cas() {
    let stale =
        vec![put_op(0, "a", "v1", 10, 20, 2), get_op(1, 1, "a", None, 0, 0, 1, 25, 30, false)];
    assert!(check_linearizability(&stale, CheckerConfig::strict()).is_err());

    // Lost committed write: put(a=v1) at rev 2 followed by read at rev 2 seeing None.
    let lost =
        vec![put_op(0, "a", "v1", 10, 20, 2), get_op(1, 1, "a", None, 0, 0, 2, 25, 30, false)];
    assert!(check_linearizability(&lost, CheckerConfig::strict()).is_err());

    // Broken CAS: Txn claims succeeded=true when key value didn't match.
    let broken_cas = vec![
        put_op(0, "a", "v1", 10, 20, 2),
        HistoryEntry {
            id: 1,
            node_id: 0,
            op: KvOp::Txn(TxnReq {
                compare: vec![Compare {
                    op: CompareOp::Equal,
                    key: k("a"),
                    range_end: Bytes::new(),
                    target: CompareTarget::Value(k("wrong")),
                }],
                success: vec![TxnOp::Put(PutReq {
                    key: k("a"),
                    value: k("v2"),
                    ..Default::default()
                })],
                failure: vec![],
            }),
            invoke_ns: 25,
            ret_ns: 35,
            outcome: KvOutcome::Txn(TxnResp {
                revision: 3,
                succeeded: true,
                responses: vec![TxnOpResp::Put(PutResp { revision: 3, prev_kv: None })],
            }),
        },
    ];
    assert!(check_linearizability(&broken_cas, CheckerConfig::strict()).is_err());
}

#[test]
fn rejects_non_monotonic_serializable_read_and_premature_lease_expiry() {
    let regressed = vec![
        put_op(0, "a", "v1", 10, 20, 2),
        get_op(1, 2, "a", Some("v1"), 2, 2, 2, 25, 30, true),
        get_op(2, 2, "a", None, 0, 0, 1, 35, 40, true),
    ];
    assert!(check_linearizability(&regressed, CheckerConfig::strict()).is_err());

    // Lease granted for 10s at 1s cannot expire at 2s.
    let early_expire = vec![
        HistoryEntry {
            id: 0,
            node_id: 0,
            op: KvOp::LeaseGrant { id: 0, ttl_secs: 10 },
            invoke_ns: 1_000_000_000,
            ret_ns: 1_100_000_000,
            outcome: KvOutcome::LeaseGrant { revision: 1, id: 1, ttl_secs: 10 },
        },
        HistoryEntry {
            id: 1,
            node_id: 0,
            op: KvOp::LeaseTtl { id: 1, include_keys: false },
            invoke_ns: 2_000_000_000,
            ret_ns: 2_100_000_000,
            outcome: KvOutcome::LeaseTtl { revision: 1, exists: false, keys: vec![] },
        },
    ];
    assert!(check_linearizability(&early_expire, CheckerConfig::with_lease_expiry()).is_err());
}

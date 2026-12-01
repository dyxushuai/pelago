use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use proptest::prelude::*;
use quepaxa::{
    Action, Config as QuepaxaConfig, DropReason, NodeId, ProposalId, Replica, Timestamp,
};
use tokio::sync::{mpsc, oneshot};

use crate::events::{DiskDone, PendingReconfig};
use crate::fault::FaultState;
use crate::peer_table::PeerTable;
use crate::runtime::{ReplicaRuntime, RuntimeConfig};
use crate::wal::{SnapshotStore, Wal};

fn test_runtime(
    dir: &std::path::Path,
    members: Vec<NodeId>,
) -> (ReplicaRuntime, std::thread::JoinHandle<()>, std::thread::JoinHandle<()>) {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _guard = rt.enter();
    let qcfg = QuepaxaConfig::new([0x11; 16], NodeId(0), members, [0x22; 32]);
    let mut replica = Replica::new(qcfg, Vec::new(), Timestamp(0)).unwrap();
    let mut drain = Vec::new();
    replica.poll_actions(&mut drain);

    let (wal, _) = Wal::open(dir).unwrap();
    let snapshots = SnapshotStore::new(dir);
    let addr: SocketAddr = "127.0.0.1:19999".parse().unwrap();
    let peers_map = HashMap::from([(0u32, addr)]);
    let peers = PeerTable::new(0, &peers_map, None, FaultState::default(), rt.handle().clone());
    let (disk_done_tx, _disk_done_rx) = mpsc::unbounded_channel::<DiskDone>();
    let cfg = RuntimeConfig {
        cluster_id: [0x11; 16],
        id: 0,
        peer_urls: HashMap::new(),
        client_urls: HashMap::new(),
        snapshot_every: 10_000,
        snapshot_wal_bytes: 0,
        snapshot_min_interval: std::time::Duration::ZERO,
        progress_notify_interval: std::time::Duration::from_secs(60),
        quota_backend_bytes: 0,
        auto_compaction: None,
    };
    ReplicaRuntime::new(
        cfg,
        replica,
        wal,
        snapshots,
        peers,
        disk_done_tx,
        FaultState::default(),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

fn drop_reason_strategy() -> impl Strategy<Value = DropReason> {
    prop_oneof![
        Just(DropReason::Unresolved),
        Just(DropReason::Fenced),
        Just(DropReason::Superseded),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn p2_on_reconfig_dropped_preserves_active_and_pending_voters(
        reason in drop_reason_strategy(),
        already_active in any::<bool>(),
        pending_voter in any::<bool>(),
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let new_id = if already_active { 0 } else { 7 };
        let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);
        if pending_voter && new_id != 0 {
            rt.store.schedule_reconfig(100, vec![0, new_id]);
        }
        let (tx, mut rx) = oneshot::channel();
        rt.pending_reconfig = Some(PendingReconfig::AddVoterReconfig {
            new_id,
            reconfig_id: ProposalId(42),
            target_applied: None,
            reply: tx,
        });
        rt.on_reconfig_dropped(ProposalId(42), reason);

        let mut actions = Vec::new();
        rt.replica.poll_actions(&mut actions);
        let proposed_remove = actions.iter().any(|a| matches!(a, Action::Persist { .. }));

        let should_remove = !matches!(reason, DropReason::Unresolved | DropReason::Fenced)
            && !already_active
            && !pending_voter;
        prop_assert_eq!(proposed_remove, should_remove);
        prop_assert!(rx.try_recv().is_ok());

        rt.stop_workers();
        let _ = w.join();
        let _ = s.join();
    }

    #[test]
    fn p12c_node_role_invariants_across_fenced_and_member_sets(
        self_id in 0u32..5,
        fenced in any::<bool>(),
        members_raw in prop::collection::vec(0u32..5, 0..5),
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let mut uniq = Vec::new();
        for id in members_raw {
            if !uniq.contains(&id) {
                uniq.push(id);
            }
        }
        let init_members = if uniq.is_empty() {
            vec![NodeId(0)]
        } else {
            uniq.iter().map(|&id| NodeId(id)).collect()
        };
        let (mut rt, w, s) = test_runtime(tmp.path(), init_members);
        rt.cfg.id = self_id;
        rt.fenced = fenced;
        let members = rt.replica.members();
        let (member_id, leader_id, is_leader, is_learner) = rt.node_role(&members);
        prop_assert_eq!(member_id, crate::events::wire_member_id(self_id));
        if fenced {
            prop_assert_eq!(leader_id, 0);
            prop_assert!(!is_leader);
        }
        if is_learner {
            prop_assert!(!is_leader);
        }
        rt.stop_workers();
        let _ = w.join();
        let _ = s.join();
    }
}

#[test]
fn p1_trigger_snapshot_flushes_pending_compaction() {
    use pelago_mvcc::{Command, CompactReq, PutReq};

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);
    let mut sync_store = pelago_mvcc::Store::new();

    for i in 0..8u8 {
        let cmd = Command::Put(PutReq {
            key: bytes::Bytes::from(format!("/k/{}", i % 2)),
            value: bytes::Bytes::from(vec![i; 64]),
            ..Default::default()
        });
        sync_store.apply(&cmd).unwrap();
        rt.store.apply_deferred_compact(&cmd).unwrap();
    }
    let compact = Command::Compact(CompactReq { revision: rt.store.revision() });
    sync_store.apply(&compact).unwrap();
    rt.store.apply_deferred_compact(&compact).unwrap();
    assert!(rt.store.has_pending_compaction());

    // Calling flush_compaction_to_worker / schedule_snapshot (as Ev::TriggerSnapshot does)
    // must flush pending_compact so approx_size_bytes and hash_kv match sync_store identically.
    rt.flush_compaction_to_worker();
    assert!(!rt.store.has_pending_compaction());
    assert_eq!(rt.store.approx_size_bytes(), sync_store.approx_size_bytes());
    assert_eq!(rt.store.hash_kv(0).unwrap(), sync_store.hash_kv(0).unwrap());

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

#[test]
fn p2_handle_propose_flushes_pending_compact_before_quota_and_step_rechecks_quota() {
    use pelago_mvcc::{Command, CompactReq, PutReq};

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);

    // Write 10 overwrites of 100 bytes on one key (~1500 bytes total history), set quota to 600 bytes.
    for i in 0..10u8 {
        let cmd = Command::Put(PutReq {
            key: bytes::Bytes::from_static(b"/quota/k"),
            value: bytes::Bytes::from(vec![i; 100]),
            ..Default::default()
        });
        rt.store.apply_deferred_compact(&cmd).unwrap();
    }
    let rev = rt.store.revision();
    rt.store.apply_deferred_compact(&Command::Compact(CompactReq { revision: rev })).unwrap();
    assert!(rt.store.has_pending_compaction());
    rt.cfg.quota_backend_bytes = 600;

    // Proposing a 100-byte Put right after Compact must flush pending_compact first and NOT
    // trigger spurious NOSPACE!
    let (tx, mut rx) = oneshot::channel();
    rt.handle_propose(
        Command::Put(PutReq {
            key: bytes::Bytes::from_static(b"/quota/k"),
            value: bytes::Bytes::from(vec![0xAA; 100]),
            ..Default::default()
        }),
        tx,
    );
    assert!(!rt.store.has_pending_compaction());
    assert!(!rt.nospace_alarm_pending);
    assert!(rx.try_recv().is_err(), "proposal should be in flight, not rejected with NoSpace");

    // Now set quota below current size, start another deferred compaction, and finish it via
    // step_background_compaction -> must re-check quota and trigger NOSPACE!
    rt.store
        .apply_deferred_compact(&Command::Put(PutReq {
            key: bytes::Bytes::from_static(b"/quota/k2"),
            value: bytes::Bytes::from(vec![0xBB; 200]),
            ..Default::default()
        }))
        .unwrap();
    let rev2 = rt.store.revision();
    rt.store.apply_deferred_compact(&Command::Compact(CompactReq { revision: rev2 })).unwrap();
    rt.cfg.quota_backend_bytes = 100;
    while rt.store.has_pending_compaction() {
        rt.step_background_compaction();
    }
    assert!(
        rt.nospace_alarm_pending,
        "completing compaction while still >= quota must raise NOSPACE"
    );

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

#[test]
fn p3_snapshot_write_failed_fences_replica_and_fails_all_pending_work() {
    use crate::NodeError;
    use crate::events::{PendingWrite, ReadTask};

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);

    let (wtx, mut wrx) = oneshot::channel();
    let (rtx, mut rrx) = oneshot::channel();
    let (dtx, mut drx) = oneshot::channel();
    let (mrx_tx, mut mrx) = oneshot::channel();
    rt.pending_writes.insert(ProposalId(1), PendingWrite::Command(wtx));
    rt.pending_reads.insert(ProposalId(2), ReadTask::LeaseList { reply: rtx });
    rt.deferred_reads.push(ReadTask::LeaseList { reply: dtx });
    rt.pending_reconfig = Some(PendingReconfig::MembersReconfig {
        reconfig_id: ProposalId(3),
        target_applied: None,
        reply: mrx_tx,
    });

    rt.handle_disk_done(DiskDone::SnapshotWriteFailed);

    assert!(rt.fenced);
    assert!(matches!(wrx.try_recv().unwrap(), Err(NodeError::Fenced)));
    assert!(matches!(rrx.try_recv().unwrap(), Err(NodeError::Fenced)));
    assert!(matches!(drx.try_recv().unwrap(), Err(NodeError::Fenced)));
    assert!(matches!(mrx.try_recv().unwrap(), Err(NodeError::Fenced)));

    // Underlying quepaxa::Replica must also be fenced (propose returns Error::Fenced).
    let now = rt.now_ts();
    assert!(matches!(
        rt.replica.propose(now, bytes::Bytes::from_static(b"x")),
        Err(quepaxa::Error::Fenced)
    ));

    // Subsequent proposals and read barriers fail Fenced immediately.
    let (tx2, mut rx2) = oneshot::channel();
    rt.handle_propose(pelago_mvcc::Command::Compact(pelago_mvcc::CompactReq { revision: 1 }), tx2);
    assert!(matches!(rx2.try_recv().unwrap(), Err(NodeError::Fenced)));

    let (rtx2, mut rrx2) = oneshot::channel();
    rt.start_read_barrier(ReadTask::LeaseList { reply: rtx2 });
    assert!(matches!(rrx2.try_recv().unwrap(), Err(NodeError::Fenced)));

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

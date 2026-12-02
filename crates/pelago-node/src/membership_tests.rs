use std::collections::HashMap;
use std::net::SocketAddr;

use proptest::prelude::*;
use quepaxa::{
    Action, Config as QuepaxaConfig, DropReason, NodeId, ProposalId, Replica, Timestamp,
};
use tokio::sync::oneshot;

use crate::events::{DiskDone, PendingReconfig};
use crate::fault::FaultState;
use crate::peer_table::PeerTable;
use crate::runtime::{ReplicaRuntime, RuntimeConfig};
use crate::sync::{Arc, AtomicBool, disk_done_channel, unbounded_job_channel};
use crate::wal::{SnapshotStore, Wal};

fn test_runtime(
    dir: &std::path::Path,
    members: Vec<NodeId>,
) -> (ReplicaRuntime, crate::sync::thread::JoinHandle<()>, crate::sync::thread::JoinHandle<()>) {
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
    let (disk_done_tx, _disk_done_rx) = disk_done_channel();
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
    ReplicaRuntime::with_storage(
        cfg,
        replica,
        wal,
        snapshots,
        peers,
        unbounded_job_channel(),
        unbounded_job_channel(),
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

#[test]
fn snapshot_wal_bytes_and_min_interval_trigger_without_busy_spin() {
    use std::time::Duration;
    use tokio::time::Instant;

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);
    rt.cfg.snapshot_every = 10_000;
    rt.cfg.snapshot_wal_bytes = 1024;
    rt.cfg.snapshot_min_interval = Duration::from_millis(60);
    rt.last_snapshot_at = Instant::now();

    // 1. WAL-byte threshold reached before any slot is applied must NOT busy-spin.
    rt.applied = 0;
    rt.wal_bytes_since_snapshot = 4096;
    assert!(!rt.snapshot_eligible());
    assert!(rt.next_sleep_duration() > Duration::ZERO);

    // 2. Once a slot is applied (emitted_index == applied), snapshot is eligible but gated by floor.
    let now = rt.now_ts();
    let cmd = pelago_mvcc::Command::Put(pelago_mvcc::PutReq {
        key: bytes::Bytes::from_static(b"/snap/k"),
        value: bytes::Bytes::from_static(b"v"),
        ..Default::default()
    });
    rt.replica.propose(now, cmd.encode()).unwrap();
    rt.drain_actions();
    rt.flush_pending_disk();
    let mut actions_done = false;
    for pid in 1u64..=8 {
        rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(pid), ok: true });
        if rt.applied > 0 {
            actions_done = true;
            break;
        }
    }
    assert!(actions_done);
    rt.wal_bytes_since_snapshot = 4096;
    rt.last_snapshot_at = Instant::now();
    assert!(rt.snapshot_eligible());
    let wait = rt.next_sleep_duration();
    assert!(wait <= Duration::from_millis(60));
    rt.maybe_schedule_snapshot();
    assert!(!rt.snapshotting, "floor interval must hold off snapshot");

    // 3. Once the floor expires, maybe_schedule_snapshot fires and sets snapshotting=true.
    rt.last_snapshot_at = Instant::now() - Duration::from_millis(120);
    assert_eq!(rt.next_sleep_duration(), Duration::ZERO);
    rt.maybe_schedule_snapshot();
    assert!(rt.snapshotting);

    // 4. While snapshotting is in flight, even if threshold is hit again with 0 floor, NO busy-spin.
    rt.wal_bytes_since_snapshot = 4096;
    rt.cfg.snapshot_min_interval = Duration::ZERO;
    assert!(!rt.snapshot_eligible());
    assert!(rt.next_sleep_duration() > Duration::ZERO);

    // 5. Fenced runtime with pending compaction and expired timers must NEVER busy-spin.
    rt.snapshotting = false;
    rt.store
        .apply_deferred_compact(&pelago_mvcc::Command::Compact(pelago_mvcc::CompactReq {
            revision: rt.store.revision(),
        }))
        .unwrap();
    assert!(rt.store.has_pending_compaction());
    rt.handle_disk_done(DiskDone::SnapshotWriteFailed);
    assert!(rt.fenced);
    assert!(rt.next_sleep_duration() >= Duration::from_millis(100));

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

#[test]
fn peer_snapshot_defers_linearizable_read_ready_until_persisted() {
    use crate::events::ReadTask;

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);
    // Commit slot 0 so subsequent single-node read barriers emit `Action::ReadReady` immediately.
    let now = rt.now_ts();
    let cmd = pelago_mvcc::Command::Put(pelago_mvcc::PutReq {
        key: bytes::Bytes::from_static(b"/rr/init"),
        value: bytes::Bytes::from_static(b"1"),
        ..Default::default()
    });
    rt.replica.propose(now, cmd.encode()).unwrap();
    rt.drain_actions();
    for pid in 0u64..=8 {
        rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(pid), ok: true });
        if rt.applied > 0 {
            break;
        }
    }
    assert!(rt.applied > 0);
    rt.pending_disk = None;

    // Simulate an in-flight peer snapshot persist at id=42 while a linearizable read_barrier
    // emits `Action::ReadReady`.
    rt.peer_snap_persist = Some(quepaxa::PersistId(42));
    let (rtx, mut rrx) = oneshot::channel();
    rt.start_read_barrier(ReadTask::LeaseList { reply: rtx });
    assert!(rrx.try_recv().is_err(), "ReadReady must wait for peer snapshot persistence");
    assert_eq!(rt.deferred_reads.len(), 1);

    // Persisting an earlier id must not release the deferred read.
    rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(41), ok: true });
    assert!(rrx.try_recv().is_err());

    // Persisting id >= 42 releases the deferred read.
    rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(42), ok: true });
    assert!(rrx.try_recv().unwrap().is_ok());
    assert!(rt.peer_snap_persist.is_none());

    // If snapshot write fails while ReadReady is deferred, the deferred read fails Fenced.
    rt.peer_snap_persist = Some(quepaxa::PersistId(99));
    let (rtx2, mut rrx2) = oneshot::channel();
    rt.start_read_barrier(ReadTask::LeaseList { reply: rtx2 });
    assert_eq!(rt.deferred_reads.len(), 1);
    rt.handle_disk_done(DiskDone::SnapshotWriteFailed);
    assert!(matches!(rrx2.try_recv().unwrap(), Err(crate::NodeError::Fenced)));

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

#[test]
fn peer_snapshot_defers_pending_write_replies_until_persisted() {
    use crate::events::PendingWrite;

    let tmp = tempfile::tempdir().unwrap();
    let (mut rt, w, s) = test_runtime(tmp.path(), vec![NodeId(0)]);
    let mk_applied = || pelago_mvcc::Applied {
        revision: 2,
        reply: pelago_mvcc::Reply::Put(pelago_mvcc::PutResp { revision: 2, prev_kv: None }),
        events: Vec::new(),
        lease_change: None,
        compacted_rev: None,
    };

    rt.peer_snap_persist = Some(quepaxa::PersistId(42));
    let (wtx, mut wrx) = oneshot::channel();
    rt.pending_writes.insert(ProposalId(1), PendingWrite::Command(wtx));
    rt.resolve_pending_write(ProposalId(1), Ok(mk_applied()));
    assert!(wrx.try_recv().is_err(), "write reply must wait for peer snapshot persistence");
    assert_eq!(rt.deferred_writes.len(), 1);

    rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(41), ok: true });
    assert!(wrx.try_recv().is_err(), "earlier PersistId must not release deferred write");

    rt.handle_disk_done(DiskDone::Persisted { id: quepaxa::PersistId(42), ok: true });
    assert!(wrx.try_recv().unwrap().is_ok());
    assert!(rt.deferred_writes.is_empty());
    assert!(rt.peer_snap_persist.is_none());

    // Snapshot persistence failure must fence the node and reject deferred write replies.
    rt.peer_snap_persist = Some(quepaxa::PersistId(99));
    let (wtx2, mut wrx2) = oneshot::channel();
    rt.pending_writes.insert(ProposalId(2), PendingWrite::Command(wtx2));
    rt.resolve_pending_write(ProposalId(2), Ok(mk_applied()));
    assert_eq!(rt.deferred_writes.len(), 1);
    rt.handle_disk_done(DiskDone::SnapshotWriteFailed);
    assert!(matches!(wrx2.try_recv().unwrap(), Err(crate::NodeError::Fenced)));
    assert!(rt.deferred_writes.is_empty());

    rt.stop_workers();
    let _ = w.join();
    let _ = s.join();
}

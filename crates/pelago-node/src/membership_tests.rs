use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use proptest::prelude::*;
use quepaxa::{
    Action, Config as QuepaxaConfig, DropReason, NodeId, ProposalId, Replica, Timestamp,
};
use tokio::sync::{mpsc, oneshot};

use super::PendingReconfig;
use crate::events::DiskDone;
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
}

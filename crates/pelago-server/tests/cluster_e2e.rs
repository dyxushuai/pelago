//! End-to-end 3-node consensus, MVCC, Watch, Lease, Lock, Election, and crash-recovery tests.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::time::Duration;

use pelago_client::{PelagoClient, prefix_end};
use pelago_node::{ClusterNode, NodeConfig};
use pelago_proto::etcdserverpb::{
    LeaseKeepAliveRequest, RangeRequest, WatchCreateRequest, WatchProgressRequest, WatchRequest,
    watch_request,
};
use pelago_proto::mvccpb::event::EventType;
use pelago_server::PelagoServer;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

struct RunningMember {
    node: ClusterNode,
    client_addr: SocketAddr,
    grpc_shutdown: Option<oneshot::Sender<()>>,
    grpc_task: Option<JoinHandle<()>>,
}

impl RunningMember {
    async fn stop(mut self) {
        if let Some(tx) = self.grpc_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.grpc_task.take() {
            let _ = t.await;
        }
        self.node.shutdown().await;
    }

    async fn client(&self) -> PelagoClient {
        PelagoClient::connect(format!("http://{}", self.client_addr))
            .await
            .expect("connect to test pelago server")
    }
}

struct TestCluster {
    cluster_id: [u8; 16],
    peer_addrs: HashMap<u32, SocketAddr>,
    dirs: HashMap<u32, TempDir>,
    members: Vec<Option<RunningMember>>,
    snapshot_every: u64,
}

fn pick_free_port() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr")
}

impl TestCluster {
    async fn start(size: u32, snapshot_every: u64) -> Self {
        let cluster_id = [0x42; 16];
        let mut peer_addrs = HashMap::new();
        let mut dirs = HashMap::new();
        for id in 0..size {
            peer_addrs.insert(id, pick_free_port());
            dirs.insert(id, tempfile::tempdir().expect("tempdir"));
        }

        let mut cluster = Self {
            cluster_id,
            peer_addrs,
            dirs,
            members: (0..size).map(|_| None).collect(),
            snapshot_every,
        };
        for id in 0..size {
            cluster.start_member(id).await;
        }
        // Allow TCP peer mesh connections to establish before tests begin.
        tokio::time::sleep(Duration::from_millis(150)).await;
        cluster
    }

    async fn start_member(&mut self, id: u32) {
        let peer_addr = self.peer_addrs[&id];
        let data_dir: PathBuf = self.dirs[&id].path().to_path_buf();
        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind grpc port");
        let client_addr = grpc_listener.local_addr().expect("grpc local addr");

        let mut cfg =
            NodeConfig::new(self.cluster_id, id, peer_addr, self.peer_addrs.clone(), data_dir);
        cfg.snapshot_every = self.snapshot_every;
        cfg.progress_notify_interval = Duration::from_millis(300);
        cfg.client_urls.insert(id, format!("http://{client_addr}"));

        let node =
            ClusterNode::start(cfg, tokio::runtime::Handle::current()).expect("start cluster node");
        let server = PelagoServer::new(node.handle());
        let (tx, rx) = oneshot::channel();
        let grpc_task = tokio::spawn(async move {
            let _ = server
                .serve_incoming(grpc_listener, async move {
                    let _ = rx.await;
                })
                .await;
        });

        self.members[id as usize] = Some(RunningMember {
            node,
            client_addr,
            grpc_shutdown: Some(tx),
            grpc_task: Some(grpc_task),
        });
    }

    async fn stop_member(&mut self, id: u32) {
        if let Some(m) = self.members[id as usize].take() {
            m.stop().await;
        }
    }

    async fn client(&self, id: u32) -> PelagoClient {
        self.members[id as usize].as_ref().expect("member running").client().await
    }

    async fn shutdown(mut self) {
        for slot in &mut self.members {
            if let Some(m) = slot.take() {
                m.stop().await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_linearizable_kv_history_and_compaction() {
    let cluster = TestCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    let p1 = c0.put(b"/app/config", b"v1", 0).await.unwrap();
    let rev1 = p1.header.unwrap().revision;
    let p2 = c0.put(b"/app/config", b"v2", 0).await.unwrap();
    let rev2 = p2.header.unwrap().revision;
    assert_eq!(rev2, rev1 + 1);

    // Linearizable reads on followers immediately see latest revision.
    let g1 = c1.get(b"/app/config").await.unwrap();
    assert_eq!(g1.kvs[0].value, b"v2");
    assert_eq!(g1.kvs[0].create_revision, rev1);
    assert_eq!(g1.kvs[0].mod_revision, rev2);
    assert_eq!(g1.kvs[0].version, 2);

    // Historical read at rev1 on node 2 returns v1.
    let hist = c2
        .kv_mut()
        .range(RangeRequest { key: b"/app/config".to_vec(), revision: rev1, ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hist.kvs[0].value, b"v1");

    // Compact at rev2 on node 1 -> reading rev1 on node 0 fails with OutOfRange.
    c1.compact(rev2).await.unwrap();
    let err = c0
        .kv_mut()
        .range(RangeRequest { key: b"/app/config".to_vec(), revision: rev1, ..Default::default() })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);

    // Reading at rev2 still succeeds.
    let at_compact = c0
        .kv_mut()
        .range(RangeRequest { key: b"/app/config".to_vec(), revision: rev2, ..Default::default() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(at_compact.kvs[0].value, b"v2");

    // Status and MemberList reflect all 3 members.
    let st = c2.status().await.unwrap();
    assert!(st.version.contains("pelago"));
    let members = c2.member_list().await.unwrap();
    assert_eq!(members.members.len(), 3);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kube_apiserver_list_watch_and_progress_notify() {
    let cluster = TestCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c2 = cluster.client(2).await;

    c0.put(b"/registry/pods/a", b"pod-a", 0).await.unwrap();
    c0.put(b"/registry/pods/b", b"pod-b", 0).await.unwrap();
    let p3 = c0.put(b"/registry/pods/c", b"pod-c", 0).await.unwrap();
    let list_rev = p3.header.unwrap().revision;

    // Paginated LIST with limit=2 reports more=true and total count=3.
    let page = c2
        .kv_mut()
        .range(RangeRequest {
            key: b"/registry/pods/".to_vec(),
            range_end: prefix_end(b"/registry/pods/"),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(page.more);
    assert_eq!(page.count, 3);
    assert_eq!(page.kvs.len(), 2);

    // Open Watch on node 2 starting at list_rev + 1 with prev_kv and progress_notify.
    let (wtx, wrx) = mpsc::channel(8);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/registry/pods/".to_vec(),
            range_end: prefix_end(b"/registry/pods/"),
            start_revision: list_rev + 1,
            progress_notify: true,
            filters: Vec::new(),
            prev_kv: true,
            watch_id: 0,
            fragment: false,
        })),
    })
    .await
    .unwrap();

    let mut stream = c2.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let created = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(created.created);

    // Mutate and delete on node 0 -> observe both events in order on node 2.
    c0.put(b"/registry/pods/a", b"pod-a-v2", 0).await.unwrap();
    c0.delete(b"/registry/pods/b").await.unwrap();

    let mut seen_put = false;
    let mut seen_del = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(seen_put && seen_del) {
        let msg = tokio::time::timeout_at(deadline, stream.next())
            .await
            .expect("watch timed out")
            .unwrap()
            .unwrap();
        for ev in msg.events {
            if ev.r#type == EventType::Put as i32
                && ev.kv.as_ref().unwrap().key == b"/registry/pods/a"
            {
                assert_eq!(ev.kv.as_ref().unwrap().value, b"pod-a-v2");
                assert_eq!(ev.prev_kv.as_ref().unwrap().value, b"pod-a");
                seen_put = true;
            }
            if ev.r#type == EventType::Delete as i32
                && ev.kv.as_ref().unwrap().key == b"/registry/pods/b"
            {
                assert_eq!(ev.prev_kv.as_ref().unwrap().value, b"pod-b");
                seen_del = true;
            }
        }
    }

    // Explicit WatchProgressRequest returns an empty progress response with current revision.
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::ProgressRequest(WatchProgressRequest {})),
    })
    .await
    .unwrap();
    let prog = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(prog.events.is_empty());
    assert!(prog.header.unwrap().revision >= list_rev + 2);

    drop(wtx);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deterministic_lease_keepalive_and_cross_node_expiry() {
    let cluster = TestCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    let grant = c0.lease_grant(1).await.unwrap();
    let lease_id = grant.id;
    c0.put(b"/ephemeral/svc", b"alive", lease_id).await.unwrap();

    // Verify attached key via LeaseTimeToLive on node 1.
    let ttl = c1.lease_ttl(lease_id, true).await.unwrap();
    assert_eq!(ttl.granted_ttl, 1);
    assert_eq!(ttl.keys, vec![b"/ephemeral/svc".to_vec()]);

    // Renew once over LeaseKeepAlive stream.
    let (ka_tx, ka_rx) = mpsc::channel(4);
    ka_tx.send(LeaseKeepAliveRequest { id: lease_id }).await.unwrap();
    let mut ka_stream =
        c1.lease_mut().lease_keep_alive(ReceiverStream::new(ka_rx)).await.unwrap().into_inner();
    let ka_resp = ka_stream.next().await.unwrap().unwrap();
    assert_eq!(ka_resp.id, lease_id);
    assert_eq!(ka_resp.ttl, 1);
    drop(ka_tx);

    // Watch on node 2 and wait for automatic deterministic expiry without further renewals.
    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/ephemeral/svc".to_vec(),
            range_end: Vec::new(),
            start_revision: 0,
            progress_notify: false,
            filters: Vec::new(),
            prev_kv: true,
            watch_id: 0,
            fragment: false,
        })),
    })
    .await
    .unwrap();
    let mut stream = c2.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let _created = stream.next().await.unwrap().unwrap();

    let expired_msg = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("lease did not expire in time")
        .unwrap()
        .unwrap();
    assert_eq!(expired_msg.events.len(), 1);
    assert_eq!(expired_msg.events[0].r#type, EventType::Delete as i32);

    // Key is gone on all nodes and TTL reports -1.
    assert!(c0.get(b"/ephemeral/svc").await.unwrap().kvs.is_empty());
    assert_eq!(c0.lease_ttl(lease_id, false).await.unwrap().ttl, -1);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_lock_and_election_recipes() {
    let cluster = TestCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    // 1. Distributed Lock mutual exclusion + handoff on unlock.
    let l1 = c0.lease_grant(10).await.unwrap().id;
    let l2 = c1.lease_grant(1).await.unwrap().id;
    let l3 = c2.lease_grant(10).await.unwrap().id;

    let guard1 = c0.lock("/locks/deploy", l1).await.unwrap();

    let mut c1_bg = c1.clone();
    let lock2_task = tokio::spawn(async move { c1_bg.lock("/locks/deploy", l2).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!lock2_task.is_finished(), "second contender must block while lock is held");

    guard1.unlock().await.unwrap();
    let _guard2 = tokio::time::timeout(Duration::from_secs(3), lock2_task)
        .await
        .expect("contender 2 should acquire after unlock")
        .unwrap();

    // Contender 3 waits for guard2's 1s lease to expire automatically without unlock!
    let guard3 = tokio::time::timeout(Duration::from_secs(5), c2.lock("/locks/deploy", l3))
        .await
        .expect("contender 3 should acquire after lease expiry")
        .unwrap();
    guard3.unlock().await.unwrap();

    // 2. Distributed Election: Campaign, Proclaim, Leader, Resign -> successor wins.
    let e1 = c0.lease_grant(10).await.unwrap().id;
    let e2 = c1.lease_grant(10).await.unwrap().id;

    let mut ticket1 = c0.campaign("/elect/ctrl", b"node-0", e1).await.unwrap();
    assert_eq!(c2.leader("/elect/ctrl").await.unwrap().unwrap().value, b"node-0");

    ticket1.proclaim(b"node-0-v2").await.unwrap();
    assert_eq!(c1.leader("/elect/ctrl").await.unwrap().unwrap().value, b"node-0-v2");

    let mut c1_elec = c1.clone();
    let elec2_task =
        tokio::spawn(async move { c1_elec.campaign("/elect/ctrl", b"node-1", e2).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!elec2_task.is_finished(), "second candidate must wait for leader resign");

    ticket1.resign().await.unwrap();
    let ticket2 = tokio::time::timeout(Duration::from_secs(3), elec2_task)
        .await
        .expect("candidate 2 should win after resign")
        .unwrap();
    assert_eq!(c0.leader("/elect/ctrl").await.unwrap().unwrap().value, b"node-1");
    ticket2.resign().await.unwrap();

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_restart_recovery_with_wal_and_snapshot() {
    // snapshot_every = 4 exercises snapshot creation + quepaxa log compaction + peer catch-up.
    let mut cluster = TestCluster::start(3, 4).await;
    let mut c0 = cluster.client(0).await;

    let lease_id = c0.lease_grant(60).await.unwrap().id;
    for i in 0..8 {
        c0.put(format!("/item/{i:02}"), format!("val-{i}"), if i == 0 { lease_id } else { 0 })
            .await
            .unwrap();
    }

    // Stop node 2, continue writing with quorum of 2/3.
    cluster.stop_member(2).await;
    for i in 8..14 {
        c0.put(format!("/item/{i:02}"), format!("val-{i}"), 0).await.unwrap();
    }

    // Restart node 2 from its existing data_dir and verify it catches up completely.
    cluster.start_member(2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut c2 = cluster.client(2).await;
    let all = c2.get_prefix(b"/item/").await.unwrap();
    assert_eq!(all.kvs.len(), 14);
    assert_eq!(all.kvs[0].lease, lease_id);
    assert_eq!(all.kvs[13].value, b"val-13");

    let ttl = c2.lease_ttl(lease_id, true).await.unwrap();
    assert_eq!(ttl.keys, vec![b"/item/00".to_vec()]);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_snapshot_transfer_and_concurrent_burst_snapshot_restart() {
    // snapshot_every = 3 forces repeated snapshots + quepaxa log compaction.
    let mut cluster = TestCluster::start(3, 3).await;
    let mut c0 = cluster.client(0).await;

    // 1. Stop node 1, commit 8 sequential slots on nodes 0 & 2 (no compaction past 0 yet? Actually
    //    we want node 1 to receive multiple Commit actions in one catch-up batch, then restart it).
    cluster.stop_member(1).await;
    for i in 0..8 {
        c0.put(format!("/catchup/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }
    // Restart node 1 -> catches up slots 0..=7 in a multi-commit batch (exercises snapshot_every),
    // wait for snapshot.bin to flush, then stop & restart node 1 AGAIN to verify snapshot.bin is valid!
    cluster.start_member(1).await;
    let mut c1 = cluster.client(1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(r) = c1.get_prefix(b"/catchup/").await
            && r.kvs.len() == 8
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 1 failed initial catch-up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        cluster.dirs[&1].path().join("snapshot.bin").exists(),
        "node 1 should have written snapshot.bin"
    );
    cluster.stop_member(1).await;
    cluster.start_member(1).await;
    let mut c1_re = cluster.client(1).await;
    assert_eq!(c1_re.get_prefix(b"/catchup/").await.unwrap().kvs.len(), 8);

    // 2. Stop node 2 and wipe its data_dir, then commit 10 more sequential slots on nodes 0 & 1
    //    so both compacted well past slot 0 -> forces Action::SnapshotNeeded -> peer SnapshotResponse!
    cluster.stop_member(2).await;
    cluster.dirs.insert(2, tempfile::tempdir().expect("fresh tempdir for lagging node"));
    for i in 8..18 {
        c0.put(format!("/catchup/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        cluster.dirs[&0].path().join("snapshot.bin").exists(),
        "node 0 must have compacted snapshot.bin"
    );

    // Start wiped node 2 -> MUST install peer snapshot from node 0/1 and save snapshot.bin locally!
    cluster.start_member(2).await;
    c0.put(b"/catchup/18", b"v-18", 0).await.unwrap();

    let mut c2 = cluster.client(2).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = c2.get_prefix(b"/catchup/").await
            && resp.kvs.len() == 19
            && cluster.dirs[&2].path().join("snapshot.bin").exists()
        {
            assert_eq!(resp.kvs[0].value, b"v-0");
            assert_eq!(resp.kvs[18].value, b"v-18");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "lagging node 2 failed to catch up via peer snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Restart node 2 again from its peer-installed snapshot.bin to prove restart durability!
    cluster.stop_member(2).await;
    cluster.start_member(2).await;
    let mut c2_re = cluster.client(2).await;
    assert_eq!(c2_re.get_prefix(b"/catchup/").await.unwrap().kvs.len(), 19);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_commit_catchup_snapshot_is_restartable() {
    // Nodes 0 & 2 keep full log (snapshot_every = 1000); node 1 snapshots every 3 slots.
    // Stopping node 1 while 8 slots commit forces node 1 to receive multiple Action::Commit
    // entries in a single poll_actions batch crossing snapshot_every.
    let mut cluster = TestCluster::start(3, 1000).await;
    let mut c0 = cluster.client(0).await;

    cluster.stop_member(1).await;
    for i in 0..8 {
        c0.put(format!("/burst/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }

    cluster.snapshot_every = 3;
    cluster.start_member(1).await;
    let mut c1 = cluster.client(1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(r) = c1.get_prefix(b"/burst/").await
            && r.kvs.len() == 8
            && cluster.dirs[&1].path().join("snapshot.bin").exists()
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 1 failed to catch up & snapshot");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Restart node 1 from its newly written snapshot.bin: if schedule_snapshot ran mid-loop
    // with `through + 1 != core.next`, startup fails with InvalidCoreState!
    cluster.stop_member(1).await;
    cluster.start_member(1).await;
    let mut c1_re = cluster.client(1).await;
    assert_eq!(c1_re.get_prefix(b"/burst/").await.unwrap().kvs.len(), 8);

    cluster.shutdown().await;
}

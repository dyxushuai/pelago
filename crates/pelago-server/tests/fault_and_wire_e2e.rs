//! Phase 2 wire-compatibility, `StorageFailed` fencing, and network-partition chaos tests.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::time::Duration;

use pelago_client::PelagoClient;
use pelago_node::{ClusterNode, FaultController, NodeConfig, wire_member_id};
use pelago_proto::etcdserverpb::{
    AlarmRequest, AlarmType, CompactionRequest, DefragmentRequest, MemberListRequest, PutRequest,
    RangeRequest, WatchCancelRequest, WatchCreateRequest, WatchRequest, alarm_request,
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

    fn fault(&self) -> FaultController {
        self.node.fault_controller()
    }

    async fn client(&self) -> PelagoClient {
        PelagoClient::connect(format!("http://{}", self.client_addr))
            .await
            .expect("connect to test pelago server")
    }
}

struct ChaosCluster {
    cluster_id: [u8; 16],
    peer_addrs: HashMap<u32, SocketAddr>,
    client_addrs: HashMap<u32, SocketAddr>,
    dirs: HashMap<u32, TempDir>,
    members: Vec<Option<RunningMember>>,
    snapshot_every: u64,
}

fn pick_free_port() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr")
}

impl ChaosCluster {
    async fn start(size: u32, snapshot_every: u64) -> Self {
        let cluster_id = [0x99; 16];
        let mut peer_addrs = HashMap::new();
        let mut client_addrs = HashMap::new();
        let mut dirs = HashMap::new();
        for id in 0..size {
            peer_addrs.insert(id, pick_free_port());
            client_addrs.insert(id, pick_free_port());
            dirs.insert(id, tempfile::tempdir().expect("tempdir"));
        }

        let mut cluster = Self {
            cluster_id,
            peer_addrs,
            client_addrs,
            dirs,
            members: (0..size).map(|_| None).collect(),
            snapshot_every,
        };
        for id in 0..size {
            cluster.start_member(id).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        cluster
    }

    async fn start_member(&mut self, id: u32) {
        let peer_addr = self.peer_addrs[&id];
        let client_addr = self.client_addrs[&id];
        let data_dir: PathBuf = self.dirs[&id].path().to_path_buf();
        let grpc_listener = TcpListener::bind(client_addr).await.expect("bind grpc port");

        let mut cfg =
            NodeConfig::new(self.cluster_id, id, peer_addr, self.peer_addrs.clone(), data_dir);
        cfg.snapshot_every = self.snapshot_every;
        cfg.progress_notify_interval = Duration::from_secs(5);
        for (&mid, &addr) in &self.client_addrs {
            cfg.client_urls.insert(mid, format!("http://{addr}"));
        }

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

    fn fault(&self, id: u32) -> FaultController {
        self.members[id as usize].as_ref().expect("member running").fault()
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
async fn nonzero_member_id_leader_and_per_stream_watch_namespaces() {
    let cluster = ChaosCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    // 1. Non-zero cluster_id, member_id, leader across all nodes including node 0.
    let members = c0.member_list().await.unwrap();
    let hdr = members.header.as_ref().unwrap();
    assert_ne!(hdr.cluster_id, 0);
    assert_eq!(hdr.member_id, wire_member_id(0));
    assert_eq!(members.members.len(), 3);
    let member_ids: Vec<u64> = members.members.iter().map(|m| m.id).collect();
    for id in 0..3u32 {
        assert!(member_ids.contains(&wire_member_id(id)));
        assert_ne!(wire_member_id(id), 0);
    }
    for m in &members.members {
        assert!(!m.client_ur_ls.is_empty(), "member {} missing client URLs", m.id);
        assert!(!m.peer_ur_ls.is_empty(), "member {} missing peer URLs", m.id);
    }

    for (idx, client) in [&mut c0, &mut c1, &mut c2].into_iter().enumerate() {
        let st = client.status().await.unwrap();
        let sh = st.header.as_ref().unwrap();
        assert_eq!(sh.member_id, wire_member_id(idx as u32));
        assert_ne!(st.leader, 0, "leader must be non-zero on healthy node {idx}");
        assert!(member_ids.contains(&st.leader), "leader {} not in member list", st.leader);
        assert!(st.errors.is_empty());
    }

    // 2. Per-gRPC-stream watch_id isolation: two streams BOTH claim watch_id = 77 and auto id 0.
    let (tx_a, rx_a) = mpsc::channel(8);
    let (tx_b, rx_b) = mpsc::channel(8);
    let mut stream_a = c0.watch_mut().watch(ReceiverStream::new(rx_a)).await.unwrap().into_inner();
    let mut stream_b = c0.watch_mut().watch(ReceiverStream::new(rx_b)).await.unwrap().into_inner();

    let create_req = |key: &[u8], watch_id: i64| WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: key.to_vec(),
            range_end: Vec::new(),
            start_revision: 0,
            progress_notify: false,
            filters: Vec::new(),
            prev_kv: false,
            watch_id,
            fragment: false,
        })),
    };

    tx_a.send(create_req(b"/ns/a", 77)).await.unwrap();
    tx_b.send(create_req(b"/ns/b", 77)).await.unwrap();

    let ca = tokio::time::timeout(Duration::from_secs(2), stream_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let cb = tokio::time::timeout(Duration::from_secs(2), stream_b.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ca.created && !ca.canceled && ca.watch_id == 77);
    assert!(cb.created && !cb.canceled && cb.watch_id == 77);

    // Duplicate watch_id = 77 on Stream A MUST be rejected.
    tx_a.send(create_req(b"/ns/dup", 77)).await.unwrap();
    let dup = tokio::time::timeout(Duration::from_secs(2), stream_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(dup.canceled && dup.watch_id == -1);

    // Auto-allocated watch_id on Stream A and Stream B are independent (both get 78).
    tx_a.send(create_req(b"/ns/a2", 0)).await.unwrap();
    tx_b.send(create_req(b"/ns/b2", 0)).await.unwrap();
    let ca2 = tokio::time::timeout(Duration::from_secs(2), stream_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let cb2 = tokio::time::timeout(Duration::from_secs(2), stream_b.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(ca2.created && !ca2.canceled && ca2.watch_id == 78);
    assert!(cb2.created && !cb2.canceled && cb2.watch_id == 78);

    // Cancel watch_id = 77 on Stream B -> Stream B gets Canceled; Stream A's watch 77 stays live!
    tx_b.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CancelRequest(WatchCancelRequest {
            watch_id: 77,
        })),
    })
    .await
    .unwrap();
    let b_canceled = tokio::time::timeout(Duration::from_secs(2), stream_b.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(b_canceled.canceled && b_canceled.watch_id == 77);

    c1.put(b"/ns/a", b"still-watched", 0).await.unwrap();
    let a_ev = tokio::time::timeout(Duration::from_secs(2), stream_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(a_ev.watch_id, 77);
    assert_eq!(a_ev.events[0].r#type, EventType::Put as i32);
    assert_eq!(a_ev.events[0].kv.as_ref().unwrap().value, b"still-watched");

    // 3. etcd v3 Put ignore_value/ignore_lease validation & Compact(0) validation.
    let err_val = c0
        .kv_mut()
        .put(PutRequest {
            key: b"/ns/a".to_vec(),
            value: b"nonempty".to_vec(),
            ignore_value: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err_val.code(), Code::InvalidArgument);
    assert_eq!(err_val.message(), "etcdserver: value is provided");

    let err_lease = c0
        .kv_mut()
        .put(PutRequest {
            key: b"/ns/a".to_vec(),
            lease: 123,
            ignore_lease: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err_lease.code(), Code::InvalidArgument);
    assert_eq!(err_lease.message(), "etcdserver: lease is provided");

    let err_compact0 =
        c0.kv_mut().compact(CompactionRequest { revision: 0, physical: false }).await.unwrap_err();
    assert_eq!(err_compact0.code(), Code::OutOfRange);

    drop(tx_a);
    drop(tx_b);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_failed_fencing_cancels_watches_reports_alarm_and_surviving_quorum_continues() {
    let mut cluster = ChaosCluster::start(3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    c0.put(b"/fence/init", b"v0", 0).await.unwrap();
    assert_eq!(c2.get(b"/fence/init").await.unwrap().kvs[0].value, b"v0");

    // Open an active Watch on node 2 before injecting WAL failure.
    let (wtx, wrx) = mpsc::channel(8);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/fence/".to_vec(),
            range_end: pelago_client::prefix_end(b"/fence/"),
            start_revision: 0,
            progress_notify: false,
            filters: Vec::new(),
            prev_kv: false,
            watch_id: 0,
            fragment: false,
        })),
    })
    .await
    .unwrap();
    let mut wstream = c2.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let created = tokio::time::timeout(Duration::from_secs(2), wstream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(created.created);

    // Inject WAL persistence failure on node 2 and trigger a WAL write on node 2.
    // The trigger write may either fail immediately or commit via surviving quorum {0, 1}
    // before node 2's disk writer reports StorageFailed; either way, node 2 must fence.
    cluster.fault(2).fail_next_wal_persist();
    let _ = c2.put(b"/fence/trigger", b"boom", 0).await;

    // Existing Watch stream on node 2 must terminate with gRPC Unavailable so multi-endpoint
    // clients (like Go client/v3) transparently fail over and resume on healthy members.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let watch_err = loop {
        match tokio::time::timeout_at(deadline, wstream.next())
            .await
            .expect("watch stream error timed out on fenced node")
            .expect("watch stream ended without error")
        {
            Ok(_) => continue,
            Err(status) => break status,
        }
    };
    assert_eq!(watch_err.code(), Code::Unavailable);
    assert!(watch_err.message().contains("fenced"));
    drop(wtx);

    // Once fenced, subsequent writes and new Watch streams on node 2 must fail Unavailable.
    let write_err = c2.put(b"/fence/rejected", b"no", 0).await.unwrap_err();
    let pelago_client::ClientError::Grpc(st) = write_err else {
        panic!("expected gRPC error on fenced write");
    };
    assert_eq!(st.code(), Code::Unavailable);

    let (_new_wtx, new_wrx) = mpsc::channel::<WatchRequest>(1);
    let new_watch_err = c2.watch_mut().watch(ReceiverStream::new(new_wrx)).await.unwrap_err();
    assert_eq!(new_watch_err.code(), Code::Unavailable);

    // Status and Alarm on node 2 report fencing clearly (leader == 0, CORRUPT alarm).
    let status2 = c2.status().await.unwrap();
    assert_eq!(status2.leader, 0);
    assert!(status2.errors.iter().any(|e| e.contains("fenced")));

    let mut maint2 = pelago_proto::etcdserverpb::maintenance_client::MaintenanceClient::connect(
        format!("http://{}", cluster.client_addrs[&2]),
    )
    .await
    .unwrap();
    let alarm_resp = maint2
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(alarm_resp.alarms.len(), 1);
    assert_eq!(alarm_resp.alarms[0].member_id, wire_member_id(2));
    assert_eq!(alarm_resp.alarms[0].alarm, AlarmType::Corrupt as i32);

    // Serializable read, linearizable read, linearizable MemberList, and Defragment all fail Unavailable.
    let ser_err = c2
        .kv_mut()
        .range(RangeRequest {
            key: b"/fence/init".to_vec(),
            serializable: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(ser_err.code(), Code::Unavailable);

    let mut cluster2 = pelago_proto::etcdserverpb::cluster_client::ClusterClient::connect(format!(
        "http://{}",
        cluster.client_addrs[&2]
    ))
    .await
    .unwrap();
    let ml_err = cluster2.member_list(MemberListRequest { linearizable: true }).await.unwrap_err();
    assert_eq!(ml_err.code(), Code::Unavailable);

    let defrag_err = maint2.defragment(DefragmentRequest {}).await.unwrap_err();
    assert_eq!(defrag_err.code(), Code::Unavailable);

    // Surviving quorum (nodes 0 & 1) continues committing writes and serving linearizable reads!
    for i in 0..5 {
        c0.put(format!("/fence/post/{i}"), format!("ok-{i}"), 0).await.unwrap();
    }
    assert_eq!(c1.get_prefix(b"/fence/post/").await.unwrap().kvs.len(), 5);

    // Restart node 2 with healthy storage -> fencing clears and node 2 catches up completely.
    cluster.stop_member(2).await;
    cluster.start_member(2).await;
    let mut c2_re = cluster.client(2).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(r) = c2_re.get_prefix(b"/fence/post/").await
            && r.kvs.len() == 5
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "restarted node 2 failed to catch up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let st_re = c2_re.status().await.unwrap();
    assert_ne!(st_re.leader, 0);
    assert!(st_re.errors.is_empty());

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_partition_minority_isolation_quorum_failover_and_heal_catchup() {
    // snapshot_every = 5 forces log compaction on the majority during the partition so
    // healing exercises both WAL catch-up and peer snapshot transfer.
    let cluster = ChaosCluster::start(3, 5).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    c0.put(b"/part/pre", b"before", 0).await.unwrap();
    assert_eq!(c1.get(b"/part/pre").await.unwrap().kvs[0].value, b"before");

    // Partition node 0 (preferred leader!) away from majority {1, 2}.
    cluster.fault(0).isolate_all();
    cluster.fault(1).isolate_peer(0);
    cluster.fault(2).isolate_peer(0);

    // Majority {1, 2} must continue committing writes & linearizable reads without node 0!
    for i in 0..12 {
        let target = if i % 2 == 0 { &mut c1 } else { &mut c2 };
        tokio::time::timeout(
            Duration::from_secs(5),
            target.put(format!("/part/during/{i:02}"), format!("v-{i}"), 0),
        )
        .await
        .expect("majority write timed out during partition")
        .unwrap();
    }
    assert_eq!(c2.get_prefix(b"/part/during/").await.unwrap().kvs.len(), 12);

    // Isolated minority node 0 MUST NOT be able to commit writes or complete linearizable reads.
    let min_write =
        tokio::time::timeout(Duration::from_millis(400), c0.put(b"/part/minority", b"bad", 0))
            .await;
    assert!(min_write.is_err(), "isolated minority must not commit writes");

    let min_read = tokio::time::timeout(Duration::from_millis(400), c0.get(b"/part/pre")).await;
    assert!(min_read.is_err(), "isolated minority must not complete linearizable reads");

    // Heal partition -> node 0 catches up completely and resumes committing writes.
    cluster.fault(0).heal_all();
    cluster.fault(1).heal_peer(0);
    cluster.fault(2).heal_peer(0);

    // Trigger one more write on majority so snapshot/catch-up messages flow promptly.
    c1.put(b"/part/after", b"healed", 0).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(Ok(r)) =
            tokio::time::timeout(Duration::from_secs(2), c0.get_prefix(b"/part/during/")).await
            && r.kvs.len() == 12
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 0 failed to catch up after heal");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert_eq!(c0.get(b"/part/after").await.unwrap().kvs[0].value, b"healed");
    c0.put(b"/part/from0", b"back-online", 0).await.unwrap();
    assert_eq!(c2.get(b"/part/from0").await.unwrap().kvs[0].value, b"back-online");

    cluster.shutdown().await;
}

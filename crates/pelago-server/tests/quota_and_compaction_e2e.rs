//! End-to-end tests for `--quota-backend-bytes` automatic `NOSPACE` alarm enforcement,
//! automatic periodic & revision compaction, and off-loop snapshot exports.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::time::Duration;

use pelago_client::{ClientError, PelagoClient};
use pelago_mvcc::{SNAPSHOT_MAGIC, decode_snapshot};
use pelago_node::{AutoCompaction, ClusterNode, NodeConfig};
use pelago_proto::etcdserverpb::{
    AlarmRequest, AlarmType, Compare, PutRequest, RangeRequest, RequestOp, TxnRequest,
    alarm_request, compare, request_op,
};
use pelago_server::PelagoServer;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;

struct RunningNode {
    node: ClusterNode,
    client_addr: SocketAddr,
    _dir: TempDir,
    grpc_shutdown: Option<oneshot::Sender<()>>,
    grpc_task: Option<JoinHandle<()>>,
}

impl RunningNode {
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

fn pick_free_port() -> SocketAddr {
    StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port").local_addr().unwrap()
}

async fn start_cluster(
    cluster_id: [u8; 16],
    size: u32,
    quota_backend_bytes: u64,
    auto_compaction: Option<AutoCompaction>,
) -> Vec<RunningNode> {
    let mut peer_addrs = HashMap::new();
    for id in 0..size {
        peer_addrs.insert(id, pick_free_port());
    }
    let mut out = Vec::with_capacity(size as usize);
    for id in 0..size {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir: PathBuf = dir.path().to_path_buf();
        let peer_addr = peer_addrs[&id];
        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind grpc port");
        let client_addr = grpc_listener.local_addr().expect("grpc local addr");

        let mut cfg = NodeConfig::new(cluster_id, id, peer_addr, peer_addrs.clone(), data_dir);
        cfg.snapshot_every = 200;
        cfg.quota_backend_bytes = quota_backend_bytes;
        cfg.auto_compaction = auto_compaction;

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
        out.push(RunningNode {
            node,
            client_addr,
            _dir: dir,
            grpc_shutdown: Some(tx),
            grpc_task: Some(grpc_task),
        });
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_backend_bytes_trips_nospace_rejects_writes_and_recovers_after_compact_and_disarm() {
    let nodes = start_cluster([0x61; 16], 3, 4 * 1024, None).await;
    let mut c0 = nodes[0].client().await;
    let mut c1 = nodes[1].client().await;

    // Write 1 KiB values until quota (4 KiB) is exceeded.
    let val = vec![b'x'; 1024];
    let mut hit_nospace = false;
    for i in 0..10 {
        match c0.put(format!("/quota/{i:02}"), val.clone(), 0).await {
            Ok(_) => {}
            Err(ClientError::Grpc(status)) => {
                assert_eq!(status.code(), Code::ResourceExhausted, "unexpected status: {status:?}");
                assert!(status.message().contains("database space exceeded"), "{status:?}");
                hit_nospace = true;
                break;
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    assert!(hit_nospace, "writes should have triggered NOSPACE under 4 KiB quota");

    // Replicated NOSPACE alarm must be visible on another node via linearizable Alarm(GET).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let alarms = c1
            .maintenance_mut()
            .alarm(AlarmRequest {
                action: alarm_request::AlarmAction::Get as i32,
                member_id: 0,
                alarm: AlarmType::Nospace as i32,
            })
            .await
            .unwrap()
            .into_inner()
            .alarms;
        if !alarms.is_empty() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "NOSPACE alarm never replicated");
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Subsequent writes on any node are rejected while NOSPACE is active.
    let err = c1.put(b"/quota/blocked", b"small", 0).await.unwrap_err();
    match err {
        ClientError::Grpc(s) => assert_eq!(s.code(), Code::ResourceExhausted),
        other => panic!("expected ResourceExhausted, got {other:?}"),
    }

    // Delete + Compact + Disarm still work while NOSPACE is active and restore writability.
    for i in 0..10 {
        c0.delete(format!("/quota/{i:02}")).await.expect("delete allowed under NOSPACE");
    }
    let rev = c0.status().await.unwrap().header.unwrap().revision;
    c0.compact(rev).await.expect("compact allowed under NOSPACE");
    c0.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Deactivate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .expect("disarm NOSPACE");

    // Writes succeed again after reclaiming space and disarming NOSPACE.
    c1.put(b"/quota/recovered", b"ok", 0).await.expect("write after recovery");
    assert_eq!(c0.get(b"/quota/recovered").await.unwrap().kvs[0].value, b"ok");

    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_compaction_revision_and_periodic_compact_automatically() {
    // 1. Revision mode: keep last 3 revisions.
    let rev_nodes = start_cluster(
        [0x62; 16],
        3,
        64 * 1024 * 1024,
        Some(AutoCompaction::Revision { keep_revisions: 3 }),
    )
    .await;
    let mut c0 = rev_nodes[0].client().await;
    for i in 0..8 {
        c0.put(b"/auto/k", format!("v{i}"), 0).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let res = c0
            .kv_mut()
            .range(RangeRequest { key: b"/auto/k".to_vec(), revision: 2, ..Default::default() })
            .await;
        if let Err(s) = res
            && s.code() == Code::OutOfRange
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "revision auto-compaction never fired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(c0.get(b"/auto/k").await.unwrap().kvs[0].value, b"v7");
    for n in rev_nodes {
        n.stop().await;
    }

    // 2. Periodic mode: 150ms retention window.
    let per_nodes = start_cluster(
        [0x63; 16],
        1,
        64 * 1024 * 1024,
        Some(AutoCompaction::Periodic { retention: Duration::from_millis(150) }),
    )
    .await;
    let mut pc = per_nodes[0].client().await;
    for i in 0..5 {
        pc.put(b"/periodic/k", format!("p{i}"), 0).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let res = pc
            .kv_mut()
            .range(RangeRequest { key: b"/periodic/k".to_vec(), revision: 2, ..Default::default() })
            .await;
        if let Err(s) = res
            && s.code() == Code::OutOfRange
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "periodic auto-compaction never fired");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(pc.get(b"/periodic/k").await.unwrap().kvs[0].value, b"p4");
    for n in per_nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn off_loop_snapshot_export_produces_valid_v4_snapshot() {
    let nodes = start_cluster([0x64; 16], 1, 64 * 1024 * 1024, None).await;
    let mut c0 = nodes[0].client().await;
    for i in 0..20 {
        c0.put(format!("/snap/{i:02}"), vec![b'a'; 1024], 0).await.unwrap();
    }
    let raw = c0.snapshot().await.expect("export snapshot");
    assert!(raw.starts_with(SNAPSHOT_MAGIC), "expected PLGSNAP v5 header");
    let store = decode_snapshot(&raw).expect("decode v5 snapshot");
    assert_eq!(store.revision(), 21);
    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_burst_crossing_quota_does_not_wedge_and_enforces_conditional_txn() {
    let nodes = start_cluster([0x65; 16], 3, 4 * 1024, None).await;
    let mut c0 = nodes[0].client().await;
    c0.put(b"/seed", b"ok", 0).await.expect("seed write");

    // Blast 12 concurrent 1 KiB puts across all 3 nodes so writes cross the 4 KiB quota in flight
    // and exercise post-apply NOSPACE alarm draining + deterministic Store::apply enforcement.
    let mut tasks = Vec::new();
    for i in 0..12usize {
        let mut cli = nodes[i % 3].client().await;
        tasks.push(tokio::spawn(async move {
            cli.put(format!("/burst/{i:02}"), vec![b'z'; 1024], 0).await
        }));
    }
    let mut ok_count = 0usize;
    let mut exhausted_count = 0usize;
    for t in tasks {
        match t.await.expect("join burst task") {
            Ok(_) => ok_count += 1,
            Err(ClientError::Grpc(s)) if s.code() == Code::ResourceExhausted => {
                exhausted_count += 1;
            }
            Err(other) => panic!("unexpected burst write error: {other:?}"),
        }
    }
    assert!(ok_count >= 1, "at least one write should commit before quota trips");
    assert!(exhausted_count >= 1 || ok_count == 12);

    // Wait for NOSPACE alarm to replicate and verify cluster is healthy (not wedged by NotDrained).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let alarms = c0
            .maintenance_mut()
            .alarm(AlarmRequest {
                action: alarm_request::AlarmAction::Get as i32,
                member_id: 0,
                alarm: AlarmType::None as i32,
            })
            .await
            .expect("alarm list while under nospace")
            .into_inner();
        if alarms.alarms.iter().any(|a| a.alarm == AlarmType::Nospace as i32) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "NOSPACE alarm never activated after burst"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Conditional Txn taking the read-only success branch MUST still succeed under NOSPACE.
    let read_txn = c0
        .kv_mut()
        .txn(TxnRequest {
            compare: vec![Compare {
                result: compare::CompareResult::Equal as i32,
                target: compare::CompareTarget::Value as i32,
                key: b"/seed".to_vec(),
                target_union: Some(compare::TargetUnion::Value(b"ok".to_vec())),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(request_op::Request::RequestRange(RangeRequest {
                    key: b"/seed".to_vec(),
                    ..Default::default()
                })),
            }],
            failure: vec![RequestOp {
                request: Some(request_op::Request::RequestPut(PutRequest {
                    key: b"/nope".to_vec(),
                    value: b"x".to_vec(),
                    ..Default::default()
                })),
            }],
        })
        .await
        .expect("read-branch txn should succeed under NOSPACE")
        .into_inner();
    assert!(read_txn.succeeded);

    // Conditional Txn taking the failure Put branch MUST fail with RESOURCE_EXHAUSTED.
    let put_branch_err = c0
        .kv_mut()
        .txn(TxnRequest {
            compare: vec![Compare {
                result: compare::CompareResult::Equal as i32,
                target: compare::CompareTarget::Value as i32,
                key: b"/seed".to_vec(),
                target_union: Some(compare::TargetUnion::Value(b"wrong".to_vec())),
                ..Default::default()
            }],
            success: vec![RequestOp {
                request: Some(request_op::Request::RequestRange(RangeRequest {
                    key: b"/seed".to_vec(),
                    ..Default::default()
                })),
            }],
            failure: vec![RequestOp {
                request: Some(request_op::Request::RequestPut(PutRequest {
                    key: b"/nope".to_vec(),
                    value: b"x".to_vec(),
                    ..Default::default()
                })),
            }],
        })
        .await
        .expect_err("put-branch txn must fail with RESOURCE_EXHAUSTED under NOSPACE");
    assert_eq!(put_branch_err.code(), Code::ResourceExhausted);

    for n in nodes {
        n.stop().await;
    }
}

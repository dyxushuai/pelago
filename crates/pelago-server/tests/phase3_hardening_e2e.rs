//! Phase 3 hardening regression tests: fragmented HTTP health requests, HEAD Content-Length,
//! alarm-aware /health & /readyz, slow-consumer shutdown responsiveness, and linearizable Alarm(GET).

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::time::Duration;

use pelago_client::PelagoClient;
use pelago_node::{ClusterNode, NodeConfig};
use pelago_proto::etcdserverpb::{
    AlarmRequest, AlarmType, WatchCreateRequest, WatchRequest, alarm_request, watch_request,
};
use pelago_server::{PelagoServer, serve_health_incoming};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

fn pick_free_port() -> SocketAddr {
    StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port").local_addr().unwrap()
}

struct TestNode {
    node: ClusterNode,
    client_addr: SocketAddr,
    health_addr: SocketAddr,
    sd_tx: oneshot::Sender<()>,
    health_sd_tx: oneshot::Sender<()>,
    grpc_task: JoinHandle<()>,
    health_task: JoinHandle<()>,
}

impl TestNode {
    async fn stop(self) {
        let _ = self.sd_tx.send(());
        let _ = self.health_sd_tx.send(());
        let _ = self.grpc_task.await;
        let _ = self.health_task.await;
        self.node.shutdown().await;
    }
}

async fn start_nodes(size: u32, max_live_watch_queue: usize) -> (Vec<TestNode>, Vec<TempDir>) {
    let cluster_id = [0xC3; 16];
    let mut peer_addrs = HashMap::new();
    let mut dirs = Vec::new();
    for id in 0..size {
        peer_addrs.insert(id, pick_free_port());
        dirs.push(tempfile::tempdir().unwrap());
    }

    let mut nodes = Vec::new();
    for id in 0..size {
        let grpc_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = grpc_ln.local_addr().unwrap();
        let health_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let health_addr = health_ln.local_addr().unwrap();

        let cfg = NodeConfig::new(
            cluster_id,
            id,
            peer_addrs[&id],
            peer_addrs.clone(),
            dirs[id as usize].path().to_path_buf(),
        );
        let node = ClusterNode::start(cfg, tokio::runtime::Handle::current()).unwrap();
        let server =
            PelagoServer::new(node.handle()).with_max_live_watch_queue(max_live_watch_queue);

        let (sd_tx, sd_rx) = oneshot::channel();
        let grpc_task = tokio::spawn(async move {
            let _ = server
                .serve_incoming(grpc_ln, async move {
                    let _ = sd_rx.await;
                })
                .await;
        });

        let (health_sd_tx, health_sd_rx) = oneshot::channel();
        let h_handle = node.handle();
        let health_task = tokio::spawn(async move {
            let _ = serve_health_incoming(health_ln, h_handle, async move {
                let _ = health_sd_rx.await;
            })
            .await;
        });

        nodes.push(TestNode {
            node,
            client_addr,
            health_addr,
            sd_tx,
            health_sd_tx,
            grpc_task,
            health_task,
        });
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    (nodes, dirs)
}

async fn http_chunked_request(addr: SocketAddr, chunks: &[&[u8]]) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    for (idx, chunk) in chunks.iter().enumerate() {
        stream.write_all(chunk).await.unwrap();
        stream.flush().await.unwrap();
        if idx + 1 < chunks.len() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    let mut out = Vec::new();
    let mut chunk_buf = [0u8; 1024];
    loop {
        match stream.read(&mut chunk_buf).await {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&chunk_buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset && !out.is_empty() => break,
            Err(e) => panic!("health read error: {e}"),
        }
    }
    String::from_utf8(out).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_server_handles_fragmented_reads_head_content_length_and_alarms() {
    let (nodes, _dirs) = start_nodes(1, 64).await;
    let h_addr = nodes[0].health_addr;
    let mut cli = PelagoClient::connect(format!("http://{}", nodes[0].client_addr)).await.unwrap();

    // 1. Fragmented TCP segments for GET /health must still return 200 OK.
    let frag = http_chunked_request(
        h_addr,
        &[b"GET ", b"/health", b" HTTP/1.1\r\nHost: ", b"localhost\r\n\r\n"],
    )
    .await;
    assert!(frag.starts_with("HTTP/1.1 200 OK"), "unexpected fragmented response: {frag:?}");
    assert!(frag.contains(r#"{"health":"true","reason":""}"#));

    // 2. HEAD /health must advertise GET's Content-Length (29 bytes) with an empty body.
    let head = http_chunked_request(h_addr, &[b"HEAD /health HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "unexpected HEAD response: {head:?}");
    let (hdrs, body) = head.split_once("\r\n\r\n").unwrap();
    assert!(body.is_empty(), "HEAD response must have empty body, got {body:?}");
    let expected_len = format!("Content-Length: {}", r#"{"health":"true","reason":""}"#.len());
    assert!(hdrs.contains(&expected_len), "HEAD missing GET Content-Length: {hdrs:?}");

    // 3. Malformed request line -> 400 Bad Request; oversized headers -> 431.
    let bad = http_chunked_request(h_addr, &[b"GARBAGE\r\n\r\n"]).await;
    assert!(bad.starts_with("HTTP/1.1 400 Bad Request"), "got: {bad:?}");
    let huge = vec![b'A'; 9000];
    let too_large = http_chunked_request(h_addr, &[&huge]).await;
    assert!(too_large.starts_with("HTTP/1.1 431"), "got: {too_large:?}");

    // 4. Active NOSPACE alarm makes /health & /readyz return 503 unless excluded.
    cli.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Activate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap();

    let un = http_chunked_request(h_addr, &[b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(un.starts_with("HTTP/1.1 503"), "expected 503 on NOSPACE: {un:?}");
    assert!(un.contains("ALARM NOSPACE"));

    let excl =
        http_chunked_request(h_addr, &[b"GET /health?exclude=NOSPACE HTTP/1.1\r\nHost: x\r\n\r\n"])
            .await;
    assert!(excl.starts_with("HTTP/1.1 200 OK"), "expected 200 when NOSPACE excluded: {excl:?}");

    let rdz = http_chunked_request(h_addr, &[b"GET /readyz HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(rdz.starts_with("HTTP/1.1 503"), "expected /readyz 503 on NOSPACE: {rdz:?}");

    // Disarm -> /health and /readyz return 200 OK again.
    cli.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Deactivate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap();
    let ok = http_chunked_request(h_addr, &[b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(ok.starts_with("HTTP/1.1 200 OK"), "expected 200 after disarm: {ok:?}");

    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_watch_consumer_does_not_hang_server_shutdown() {
    let (mut nodes, _dirs) = start_nodes(1, 2).await;
    let node = nodes.pop().unwrap();
    let mut cli = PelagoClient::connect(format!("http://{}", node.client_addr)).await.unwrap();

    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/hang/".to_vec(),
            range_end: pelago_client::prefix_end(b"/hang/"),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut stream = cli.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let created = stream.next().await.unwrap().unwrap();
    assert!(created.created);

    // Saturate the HTTP/2 + watch queue without reading from `stream`.
    let payload = vec![b'z'; 32_768];
    for i in 0..80 {
        cli.put(format!("/hang/{i:04}"), payload.clone(), 0).await.unwrap();
    }

    // Trigger server shutdown while the slow client has saturated grpc_tx + HTTP/2 window.
    // WatchService forwarder must abort its blocked send on shutdown so draining `stream`
    // terminates promptly and the server shuts down cleanly without hanging.
    let _ = node.sd_tx.send(());
    let _ = node.health_sd_tx.send(());
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while let Ok(Some(_)) = tokio::time::timeout_at(drain_deadline, stream.next()).await {}
    drop(stream);
    drop(wtx);
    drop(cli);

    tokio::time::timeout(Duration::from_secs(5), async {
        let _ = node.grpc_task.await;
        let _ = node.health_task.await;
        node.node.shutdown().await;
    })
    .await
    .expect("server shutdown hung after stalled slow watch consumer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linearizable_alarm_get_blocks_on_partitioned_minority_and_sees_quorum_writes() {
    let (nodes, _dirs) = start_nodes(3, 64).await;
    let mut c0 = PelagoClient::connect(format!("http://{}", nodes[0].client_addr)).await.unwrap();
    let mut c1 = PelagoClient::connect(format!("http://{}", nodes[1].client_addr)).await.unwrap();
    let mut c2 = PelagoClient::connect(format!("http://{}", nodes[2].client_addr)).await.unwrap();

    // Isolate node 0 into a minority partition.
    nodes[0].node.fault_controller().isolate_all();
    nodes[1].node.fault_controller().isolate_peer(0);
    nodes[2].node.fault_controller().isolate_peer(0);

    // Activate NOSPACE alarm on majority (node 1).
    c1.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Activate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap();

    // Node 2 (majority) immediately observes the alarm via linearizable Alarm(GET).
    let on_c2 = c2
        .maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(on_c2.alarms.len(), 1);
    assert_eq!(on_c2.alarms[0].alarm, AlarmType::Nospace as i32);

    // Isolated minority node 0 MUST NOT return stale empty alarms; linearizable Alarm(GET) blocks.
    let stale_get = tokio::time::timeout(
        Duration::from_millis(400),
        c0.maintenance_mut().alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        }),
    )
    .await;
    assert!(stale_get.is_err(), "isolated minority node must not serve stale Alarm(GET)");

    // Heal partition -> node 0 linearizable Alarm(GET) immediately observes the NOSPACE alarm!
    nodes[0].node.fault_controller().heal_all();
    nodes[1].node.fault_controller().heal_peer(0);
    nodes[2].node.fault_controller().heal_peer(0);

    let on_c0 = tokio::time::timeout(
        Duration::from_secs(5),
        c0.maintenance_mut().alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        }),
    )
    .await
    .expect("healed Alarm(GET) timed out")
    .unwrap()
    .into_inner();
    assert_eq!(on_c0.alarms.len(), 1);
    assert_eq!(on_c0.alarms[0].alarm, AlarmType::Nospace as i32);

    for n in nodes {
        n.stop().await;
    }
}

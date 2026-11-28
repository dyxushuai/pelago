//! Phase 3 e2e tests: partition chaos, TLS/mTLS (client + peer), Maintenance.Alarm,
//! Maintenance.Snapshot, slow-consumer StreamError, and HTTP /health /livez /readyz.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::time::Duration;

use pelago_client::{ClientTlsOptions, PelagoClient};
use pelago_mvcc::{RangeReq, decode_snapshot};
use pelago_node::{
    ClusterNode, FaultController, NodeConfig, NodeError, PeerTlsConfig, wire_member_id,
};
use pelago_proto::etcdserverpb::{
    AlarmRequest, AlarmType, SnapshotRequest, WatchCreateRequest, WatchRequest, alarm_request,
    watch_request,
};
use pelago_server::{PelagoServer, ServerTlsOptions, serve_health_incoming};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, SanType};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

fn pick_free_port() -> SocketAddr {
    StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port").local_addr().unwrap()
}

struct TestCerts {
    ca_pem: Vec<u8>,
    server_cert: Vec<u8>,
    server_key: Vec<u8>,
    client_cert: Vec<u8>,
    client_key: Vec<u8>,
    untrusted_cert: Vec<u8>,
    untrusted_key: Vec<u8>,
}

fn generate_certs() -> TestCerts {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.distinguished_name.push(DnType::CommonName, "pelago-e2e-ca");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let sign_leaf = |cn: &str, issuer: &Issuer<'_, KeyPair>| -> (Vec<u8>, Vec<u8>) {
        let mut p = CertificateParams::default();
        p.distinguished_name.push(DnType::CommonName, cn);
        p.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        p.subject_alt_names.push(SanType::DnsName("localhost".try_into().unwrap()));
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, issuer).unwrap();
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    };

    let (server_cert, server_key) = sign_leaf("pelago-server", &ca_issuer);
    let (client_cert, client_key) = sign_leaf("pelago-client", &ca_issuer);

    let mut bad_ca_params = CertificateParams::default();
    bad_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let bad_ca_key = KeyPair::generate().unwrap();
    let bad_issuer = Issuer::new(bad_ca_params, bad_ca_key);
    let (untrusted_cert, untrusted_key) = sign_leaf("untrusted", &bad_issuer);

    TestCerts {
        ca_pem: ca_cert.pem().into_bytes(),
        server_cert,
        server_key,
        client_cert,
        client_key,
        untrusted_cert,
        untrusted_key,
    }
}

async fn http_request(addr: SocketAddr, req: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect health port");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).await.unwrap();
    String::from_utf8(out).unwrap()
}

struct MiniNode {
    node: ClusterNode,
    client_addr: SocketAddr,
    health_addr: SocketAddr,
    sd_tx: oneshot::Sender<()>,
    health_sd_tx: oneshot::Sender<()>,
    grpc_task: JoinHandle<()>,
    health_task: JoinHandle<()>,
}

impl MiniNode {
    async fn stop(self) {
        let _ = self.sd_tx.send(());
        let _ = self.health_sd_tx.send(());
        let _ = self.grpc_task.await;
        let _ = self.health_task.await;
        self.node.shutdown().await;
    }

    fn fault(&self) -> FaultController {
        self.node.fault_controller()
    }
}

async fn start_cluster(
    size: u32,
    snapshot_every: u64,
    client_tls: Option<ServerTlsOptions>,
    peer_tls: Option<PeerTlsConfig>,
    max_live_watch_queue: usize,
) -> (Vec<MiniNode>, Vec<TempDir>) {
    let cluster_id = [0xA5; 16];
    for attempt in 0..5 {
        let mut peer_addrs = HashMap::new();
        let mut dirs = Vec::new();
        for id in 0..size {
            peer_addrs.insert(id, pick_free_port());
            dirs.push(tempfile::tempdir().unwrap());
        }

        let mut nodes = Vec::new();
        let mut retry_addr = false;
        for id in 0..size {
            let grpc_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client_addr = grpc_ln.local_addr().unwrap();
            let health_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let health_addr = health_ln.local_addr().unwrap();

            let mut cfg = NodeConfig::new(
                cluster_id,
                id,
                peer_addrs[&id],
                peer_addrs.clone(),
                dirs[id as usize].path().to_path_buf(),
            );
            cfg.snapshot_every = snapshot_every;
            cfg.peer_tls = peer_tls.clone();

            let node = match ClusterNode::start(cfg, tokio::runtime::Handle::current()) {
                Ok(n) => n,
                Err(NodeError::Storage(msg))
                    if msg.contains("Address already in use") && attempt < 4 =>
                {
                    retry_addr = true;
                    break;
                }
                Err(e) => panic!("start cluster node {id}: {e}"),
            };
            let mut server =
                PelagoServer::new(node.handle()).with_max_live_watch_queue(max_live_watch_queue);
            if let Some(tls) = client_tls.clone() {
                server = server.with_tls(tls);
            }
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

            nodes.push(MiniNode {
                node,
                client_addr,
                health_addr,
                sd_tx,
                health_sd_tx,
                grpc_task,
                health_task,
            });
        }
        if retry_addr {
            for n in nodes {
                n.stop().await;
            }
            continue;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        return (nodes, dirs);
    }
    unreachable!("exhausted start_cluster retries")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mtls_three_node_cluster_alarm_snapshot_and_health_endpoints() {
    let certs = generate_certs();
    let server_tls = ServerTlsOptions {
        cert_pem: certs.server_cert.clone(),
        key_pem: certs.server_key.clone(),
        client_ca_pem: Some(certs.ca_pem.clone()),
    };
    let peer_tls = PeerTlsConfig {
        cert_pem: certs.server_cert.clone(),
        key_pem: certs.server_key.clone(),
        ca_pem: certs.ca_pem.clone(),
        client_cert_auth: true,
        server_name: None,
    };

    let (nodes, _dirs) = start_cluster(3, 500, Some(server_tls), Some(peer_tls), 1024).await;

    // 1. mTLS rejects client without valid certificate or with untrusted cert.
    let no_cert_tls = ClientTlsOptions {
        ca_pem: Some(certs.ca_pem.clone()),
        cert_pem: None,
        key_pem: None,
        domain_name: Some("localhost".to_owned()),
    };
    let mut bad_client =
        PelagoClient::connect_with_tls(format!("https://{}", nodes[0].client_addr), &no_cert_tls)
            .await;
    if let Ok(ref mut cli) = bad_client {
        assert!(cli.status().await.is_err(), "mTLS must reject client without cert");
    }

    let untrusted_tls = ClientTlsOptions {
        ca_pem: Some(certs.ca_pem.clone()),
        cert_pem: Some(certs.untrusted_cert.clone()),
        key_pem: Some(certs.untrusted_key.clone()),
        domain_name: Some("localhost".to_owned()),
    };
    let mut bad_client2 =
        PelagoClient::connect_with_tls(format!("https://{}", nodes[0].client_addr), &untrusted_tls)
            .await;
    if let Ok(ref mut cli) = bad_client2 {
        assert!(cli.status().await.is_err(), "mTLS must reject untrusted client cert");
    }

    // 2. Valid mTLS client connects across all 3 peer-mTLS nodes.
    let good_tls = ClientTlsOptions {
        ca_pem: Some(certs.ca_pem.clone()),
        cert_pem: Some(certs.client_cert.clone()),
        key_pem: Some(certs.client_key.clone()),
        domain_name: Some("localhost".to_owned()),
    };
    let mut c0 =
        PelagoClient::connect_with_tls(format!("https://{}", nodes[0].client_addr), &good_tls)
            .await
            .unwrap();
    let mut c1 =
        PelagoClient::connect_with_tls(format!("https://{}", nodes[1].client_addr), &good_tls)
            .await
            .unwrap();

    // Write > 100 KiB of values to force multi-chunk Maintenance.Snapshot streaming.
    let big_val = vec![0x42u8; 40_000];
    for i in 0..4 {
        c0.put(format!("/snap/key-{i}"), big_val.clone(), 0).await.unwrap();
    }
    assert_eq!(c1.get(b"/snap/key-3").await.unwrap().kvs[0].value, big_val);

    // 3. Maintenance.Snapshot streams multiple chunks with decreasing remaining_bytes to 0.
    let mut snap_stream =
        c1.maintenance_mut().snapshot(SnapshotRequest {}).await.unwrap().into_inner();
    let mut chunks = 0usize;
    let mut prev_rem = u64::MAX;
    let mut full_bytes = Vec::new();
    while let Some(msg) = snap_stream.next().await {
        let msg = msg.unwrap();
        if chunks == 0 {
            assert!(msg.header.is_some());
        }
        assert!(msg.remaining_bytes < prev_rem);
        prev_rem = msg.remaining_bytes;
        full_bytes.extend_from_slice(&msg.blob);
        chunks += 1;
    }
    assert!(chunks >= 2, "expected multi-chunk snapshot stream, got {chunks}");
    assert_eq!(prev_rem, 0);
    let decoded = decode_snapshot(&full_bytes).expect("decode streamed snapshot");
    let restored = decoded
        .range(&RangeReq { key: bytes::Bytes::from_static(b"/snap/key-2"), ..Default::default() })
        .unwrap();
    assert_eq!(restored.kvs[0].value.as_ref(), big_val.as_slice());

    // 4. Maintenance.Alarm ACTIVATE / GET / DEACTIVATE replicates across nodes.
    let act = c0
        .maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Activate as i32,
            member_id: wire_member_id(1),
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(act.alarms.len(), 1);
    assert_eq!(act.alarms[0].member_id, wire_member_id(1));
    assert_eq!(act.alarms[0].alarm, AlarmType::Nospace as i32);

    let listed = c1
        .maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.alarms.len(), 1);
    assert_eq!(listed.alarms[0].alarm, AlarmType::Nospace as i32);

    let disarmed = c1
        .maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Deactivate as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(disarmed.alarms.len(), 1);

    let after = c0
        .maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Get as i32,
            member_id: 0,
            alarm: AlarmType::None as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(after.alarms.is_empty());

    // Invalid Alarm action rejected with InvalidArgument.
    let bad_act = c0
        .maintenance_mut()
        .alarm(AlarmRequest { action: 99, member_id: 0, alarm: 0 })
        .await
        .unwrap_err();
    assert_eq!(bad_act.code(), Code::InvalidArgument);

    // 5. HTTP /health, /livez, /readyz endpoints.
    let h_addr = nodes[0].health_addr;
    let h = http_request(h_addr, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(h.starts_with("HTTP/1.1 200 OK") && h.contains(r#"{"health":"true","reason":""}"#));
    let l = http_request(h_addr, "GET /livez HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(l.starts_with("HTTP/1.1 200 OK"));
    let r = http_request(h_addr, "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(r.starts_with("HTTP/1.1 200 OK"));
    let nf = http_request(h_addr, "GET /nope HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(nf.starts_with("HTTP/1.1 404 Not Found"));
    let ma = http_request(h_addr, "POST /health HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(ma.starts_with("HTTP/1.1 405 Method Not Allowed"));

    // Fencing node 2 makes its /health, /livez, /readyz return 503 Service Unavailable!
    nodes[2].fault().fail_next_wal_persist();
    let mut c2 =
        PelagoClient::connect_with_tls(format!("https://{}", nodes[2].client_addr), &good_tls)
            .await
            .unwrap();
    let _ = c2.put(b"/fence/health", b"1", 0).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let resp = http_request(
            nodes[2].health_addr,
            "GET /health?serializable=true HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        if resp.starts_with("HTTP/1.1 503") {
            assert!(resp.contains(r#""health":"false""#));
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "fenced node health never returned 503");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_consumer_watch_stream_returns_unavailable_never_zero_compact_cancel() {
    let (nodes, _dirs) = start_cluster(1, 500, None, None, 4).await;
    let mut c0 = PelagoClient::connect(format!("http://{}", nodes[0].client_addr)).await.unwrap();

    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/slow/".to_vec(),
            range_end: pelago_client::prefix_end(b"/slow/"),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut stream = c0.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let created = stream.next().await.unwrap().unwrap();
    assert!(created.created);

    // Do NOT read from `stream` while writing enough payload bytes to saturate the HTTP/2
    // stream window (8 MiB) + server watch queue so WatchHub triggers slow-consumer eviction.
    let payload = vec![b'x'; 65_536];
    for i in 0..220 {
        c0.put(format!("/slow/{i:04}"), payload.clone(), 0).await.unwrap();
    }

    // Drain stream: we MUST terminate with Code::Unavailable and NEVER see Canceled { compact_revision: 0 }.
    let mut saw_unavailable = false;
    while let Some(item) =
        tokio::time::timeout(Duration::from_secs(3), stream.next()).await.unwrap()
    {
        match item {
            Ok(resp) => {
                assert!(
                    !(resp.canceled && resp.compact_revision == 0),
                    "slow consumer must NEVER emit Canceled with compact_revision == 0"
                );
            }
            Err(status) => {
                assert_eq!(status.code(), Code::Unavailable);
                assert!(status.message().contains("slow"));
                saw_unavailable = true;
                break;
            }
        }
    }
    assert!(saw_unavailable, "slow watch stream must terminate with Status::unavailable");

    drop(wtx);
    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_partition_minority_isolation_quorum_failover_and_heal_catchup() {
    let (nodes, _dirs) = start_cluster(3, 5, None, None, 1024).await;
    let mut c0 = PelagoClient::connect(format!("http://{}", nodes[0].client_addr)).await.unwrap();
    let mut c1 = PelagoClient::connect(format!("http://{}", nodes[1].client_addr)).await.unwrap();
    let mut c2 = PelagoClient::connect(format!("http://{}", nodes[2].client_addr)).await.unwrap();

    c0.put(b"/part/pre", b"before", 0).await.unwrap();
    assert_eq!(c1.get(b"/part/pre").await.unwrap().kvs[0].value, b"before");

    nodes[0].fault().isolate_all();
    nodes[1].fault().isolate_peer(0);
    nodes[2].fault().isolate_peer(0);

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

    let min_write =
        tokio::time::timeout(Duration::from_millis(400), c0.put(b"/part/minority", b"bad", 0))
            .await;
    assert!(min_write.is_err(), "isolated minority must not commit writes");

    let min_read = tokio::time::timeout(Duration::from_millis(400), c0.get(b"/part/pre")).await;
    assert!(min_read.is_err(), "isolated minority must not complete linearizable reads");

    nodes[0].fault().heal_all();
    nodes[1].fault().heal_peer(0);
    nodes[2].fault().heal_peer(0);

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

    for n in nodes {
        n.stop().await;
    }
}

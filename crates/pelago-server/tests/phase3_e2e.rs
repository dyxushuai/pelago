//! Phase 3 e2e tests: partition chaos, TLS/mTLS (client + peer), Maintenance.Alarm,
//! Maintenance.Snapshot, slow-consumer StreamError, and HTTP /health /livez /readyz.

mod common;

use std::time::Duration;

use common::{ClusterOpts, TestCluster, generate_certs, http_chunked_request, watch_req};
use pelago_client::{ClientTlsOptions, PelagoClient};
use pelago_mvcc::{RangeReq, decode_snapshot};
use pelago_node::{PeerTlsConfig, wire_member_id};
use pelago_proto::etcdserverpb::{AlarmRequest, AlarmType, SnapshotRequest, alarm_request};
use pelago_server::ServerTlsOptions;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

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

    let cluster = TestCluster::start_with(
        [0xA5; 16],
        3,
        ClusterOpts {
            snapshot_every: 500,
            max_live_watch_queue: 1024,
            with_health: true,
            client_tls: Some(server_tls),
            peer_tls: Some(peer_tls),
            ..Default::default()
        },
        |_, _| {},
    )
    .await;

    // 1. mTLS rejects client without valid certificate or with untrusted cert.
    let no_cert_tls = ClientTlsOptions {
        ca_pem: Some(certs.ca_pem.clone()),
        cert_pem: None,
        key_pem: None,
        domain_name: Some("localhost".to_owned()),
    };
    let mut bad_client = PelagoClient::connect_with_tls(
        format!("https://{}", cluster.member(0).client_addr),
        &no_cert_tls,
    )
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
    let mut bad_client2 = PelagoClient::connect_with_tls(
        format!("https://{}", cluster.member(0).client_addr),
        &untrusted_tls,
    )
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
    let mut c0 = PelagoClient::connect_with_tls(
        format!("https://{}", cluster.member(0).client_addr),
        &good_tls,
    )
    .await
    .unwrap();
    let mut c1 = PelagoClient::connect_with_tls(
        format!("https://{}", cluster.member(1).client_addr),
        &good_tls,
    )
    .await
    .unwrap();

    // Write > 100 KiB of values to force multi-chunk Maintenance.Snapshot streaming.
    let big_val = vec![0x42u8; 40_000];
    for i in 0..4 {
        c0.put(format!("/snap/key-{i}"), big_val.clone(), 0).await.unwrap();
    }
    assert_eq!(c1.get(b"/snap/key-3").await.unwrap().kvs[0].value.as_ref(), big_val.as_slice());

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
    let h_addr = cluster.member(0).health_addr.unwrap();
    let h =
        http_chunked_request(h_addr, &[b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
    assert!(h.starts_with("HTTP/1.1 200 OK") && h.contains(r#"{"health":"true","reason":""}"#));
    let l =
        http_chunked_request(h_addr, &[b"GET /livez HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
    assert!(l.starts_with("HTTP/1.1 200 OK"));
    let r =
        http_chunked_request(h_addr, &[b"GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
    assert!(r.starts_with("HTTP/1.1 200 OK"));
    let nf =
        http_chunked_request(h_addr, &[b"GET /nope HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
    assert!(nf.starts_with("HTTP/1.1 404 Not Found"));
    let ma =
        http_chunked_request(h_addr, &[b"POST /health HTTP/1.1\r\nHost: localhost\r\n\r\n"]).await;
    assert!(ma.starts_with("HTTP/1.1 405 Method Not Allowed"));

    // Fencing node 2 makes its /health, /livez, /readyz return 503 Service Unavailable!
    cluster.fault(2).fail_next_wal_persist();
    let mut c2 = PelagoClient::connect_with_tls(
        format!("https://{}", cluster.member(2).client_addr),
        &good_tls,
    )
    .await
    .unwrap();
    let _ = c2.put(b"/fence/health", b"1", 0).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let resp = http_chunked_request(
            cluster.member(2).health_addr.unwrap(),
            &[b"GET /health?serializable=true HTTP/1.1\r\nHost: localhost\r\n\r\n"],
        )
        .await;
        if resp.starts_with("HTTP/1.1 503") {
            assert!(resp.contains(r#""health":"false""#));
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "fenced node health never returned 503");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_consumer_watch_stream_returns_unavailable_never_zero_compact_cancel() {
    let cluster = TestCluster::start_with(
        [0xA5; 16],
        1,
        ClusterOpts { snapshot_every: 500, max_live_watch_queue: 4, ..Default::default() },
        |_, _| {},
    )
    .await;
    let mut c0 = cluster.client(0).await;

    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(watch_req(
        b"/slow/".as_slice(),
        pelago_client::prefix_end(b"/slow/"),
        0,
        false,
        false,
        0,
    ))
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
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_partition_minority_isolation_quorum_failover_and_heal_catchup() {
    let cluster = TestCluster::start([0xA5; 16], 3, 5).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    c0.put(b"/part/pre", b"before", 0).await.unwrap();
    assert_eq!(c1.get(b"/part/pre").await.unwrap().kvs[0].value.as_ref(), b"before");

    cluster.fault(0).isolate_all();
    cluster.fault(1).isolate_peer(0);
    cluster.fault(2).isolate_peer(0);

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

    cluster.fault(0).heal_all();
    cluster.fault(1).heal_peer(0);
    cluster.fault(2).heal_peer(0);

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

    assert_eq!(c0.get(b"/part/after").await.unwrap().kvs[0].value.as_ref(), b"healed");
    c0.put(b"/part/from0", b"back-online", 0).await.unwrap();
    assert_eq!(c2.get(b"/part/from0").await.unwrap().kvs[0].value.as_ref(), b"back-online");

    cluster.shutdown().await;
}

//! Phase 3 hardening regression tests: fragmented HTTP health requests, HEAD Content-Length,
//! alarm-aware /health & /readyz, slow-consumer shutdown responsiveness, and linearizable Alarm(GET).

mod common;

use std::time::Duration;

use common::{ClusterOpts, TestCluster, http_chunked_request, watch_req};
use pelago_proto::etcdserverpb::{AlarmRequest, AlarmType, alarm_request};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_server_handles_fragmented_reads_head_content_length_and_alarms() {
    let cluster = TestCluster::start_with(
        [0xC3; 16],
        1,
        ClusterOpts {
            snapshot_every: 500,
            max_live_watch_queue: 64,
            with_health: true,
            ..Default::default()
        },
        |_, _| {},
    )
    .await;
    let h_addr = cluster.member(0).health_addr.unwrap();
    let mut cli = cluster.client(0).await;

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

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_watch_consumer_does_not_hang_server_shutdown() {
    let mut cluster = TestCluster::start_with(
        [0xC3; 16],
        1,
        ClusterOpts {
            snapshot_every: 500,
            max_live_watch_queue: 2,
            with_health: true,
            ..Default::default()
        },
        |_, _| {},
    )
    .await;
    let mut node = cluster.members[0].take().unwrap();
    let mut cli = node.client().await;

    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(watch_req(
        b"/hang/".as_slice(),
        pelago_client::prefix_end(b"/hang/"),
        0,
        false,
        false,
        0,
    ))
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

    // Trigger server shutdown while the slow client has saturated the HTTP/2 window.
    node.signal_shutdown();
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while let Ok(Some(_)) = tokio::time::timeout_at(drain_deadline, stream.next()).await {}
    drop(stream);
    drop(wtx);
    drop(cli);

    tokio::time::timeout(Duration::from_secs(5), node.stop())
        .await
        .expect("server shutdown hung after stalled slow watch consumer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linearizable_alarm_get_blocks_on_partitioned_minority_and_sees_quorum_writes() {
    let cluster = TestCluster::start_with(
        [0xC3; 16],
        3,
        ClusterOpts {
            snapshot_every: 500,
            max_live_watch_queue: 64,
            with_health: true,
            ..Default::default()
        },
        |_, _| {},
    )
    .await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    // Isolate node 0 into a minority partition.
    cluster.fault(0).isolate_all();
    cluster.fault(1).isolate_peer(0);
    cluster.fault(2).isolate_peer(0);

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
    cluster.fault(0).heal_all();
    cluster.fault(1).heal_peer(0);
    cluster.fault(2).heal_peer(0);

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

    cluster.shutdown().await;
}

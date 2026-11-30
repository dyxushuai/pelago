//! End-to-end tests for Prometheus `/metrics` exposition over `pelago-server`.

mod common;

use std::time::Duration;

use common::{ClusterOpts, TestCluster, http_chunked_request, watch_req};
use pelago_proto::etcdserverpb::{AlarmRequest, AlarmType, alarm_request};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

fn parse_metric(body: &str, metric: &str) -> i64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(metric)
            && let Some(val) = rest.strip_prefix(' ')
        {
            return val.trim().parse::<i64>().expect("numeric metric value");
        }
    }
    panic!("metric {metric:?} not found in:\n{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_endpoint_exposes_live_mvcc_watch_lease_alarm_and_fenced_state() {
    let cluster = TestCluster::start_with(
        [0xD4; 16],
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

    let h_addr = cluster.member(0).health_addr.unwrap();
    let mut cli = cluster.client(0).await;

    // 1. Initial GET /metrics returns 200 OK with Prometheus text exposition 0.0.4 headers.
    let resp0 = http_chunked_request(h_addr, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(resp0.starts_with("HTTP/1.1 200 OK"), "unexpected status: {resp0:?}");
    let (hdrs0, body0) = resp0.split_once("\r\n\r\n").unwrap();
    assert!(
        hdrs0.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
        "unexpected content-type: {hdrs0:?}"
    );
    assert!(body0.contains("# TYPE pelago_node_info gauge"));
    assert_eq!(parse_metric(body0, "pelago_node_members"), 3);
    assert_eq!(parse_metric(body0, "pelago_node_fenced"), 0);
    assert_eq!(parse_metric(body0, "pelago_node_is_learner"), 0);
    assert_eq!(parse_metric(body0, "pelago_mvcc_active_leases"), 0);
    assert_eq!(parse_metric(body0, "pelago_watch_active_watchers"), 0);
    let rev0 = parse_metric(body0, "pelago_mvcc_revision");
    let decided0 = parse_metric(body0, "pelago_consensus_slots_decided_total");

    // 2. Write + LeaseGrant + Watch reflect live counters and gauges.
    let lease_id = cli.lease_grant(30).await.unwrap().id;
    cli.put(b"/metrics/k1", b"v1", lease_id).await.unwrap();

    let (w_tx, w_rx) = mpsc::channel(8);
    w_tx.send(watch_req(
        b"/metrics/".as_slice(),
        pelago_client::prefix_end(b"/metrics/"),
        0,
        false,
        false,
        0,
    ))
    .await
    .unwrap();
    let mut w_stream = cli.watch_mut().watch(ReceiverStream::new(w_rx)).await.unwrap().into_inner();
    let created = tokio::time::timeout(Duration::from_secs(2), w_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(created.created);

    let resp1 = http_chunked_request(h_addr, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    let (_, body1) = resp1.split_once("\r\n\r\n").unwrap();
    assert!(parse_metric(body1, "pelago_mvcc_revision") > rev0);
    assert!(parse_metric(body1, "pelago_consensus_slots_decided_total") > decided0);
    assert_eq!(parse_metric(body1, "pelago_mvcc_active_leases"), 1);
    assert_eq!(parse_metric(body1, "pelago_watch_active_watchers"), 1);
    assert!(parse_metric(body1, "pelago_mvcc_db_size_bytes") > 0);
    assert!(parse_metric(body1, "pelago_consensus_applied_index") > 0);

    // 3. HEAD /metrics returns matching Content-Length with an empty body; POST returns 405.
    let head = http_chunked_request(h_addr, &[b"HEAD /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "HEAD failed: {head:?}");
    let (head_hdrs, head_body) = head.split_once("\r\n\r\n").unwrap();
    assert!(head_body.is_empty(), "HEAD body must be empty");
    assert!(head_hdrs.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert!(head_hdrs.contains("Content-Length: "));

    let post = http_chunked_request(h_addr, &[b"POST /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(post.starts_with("HTTP/1.1 405 Method Not Allowed"), "POST got: {post:?}");

    // 4. Closing watch + revoking lease returns gauges to 0; NOSPACE alarm flips alarm gauges.
    drop(w_tx);
    drop(w_stream);
    cli.lease_revoke(lease_id).await.unwrap();
    cli.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Activate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let resp2 =
            http_chunked_request(h_addr, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
        let (_, body2) = resp2.split_once("\r\n\r\n").unwrap();
        if parse_metric(body2, "pelago_watch_active_watchers") == 0
            && parse_metric(body2, "pelago_mvcc_active_leases") == 0
            && parse_metric(body2, "pelago_mvcc_nospace_alarm") == 1
            && parse_metric(body2, "pelago_mvcc_active_alarms") >= 1
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "metrics did not settle:\n{body2}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Deactivate NOSPACE alarm before step 5 so writes can reach WAL persistence.
    cli.maintenance_mut()
        .alarm(AlarmRequest {
            action: alarm_request::AlarmAction::Deactivate as i32,
            member_id: 0,
            alarm: AlarmType::Nospace as i32,
        })
        .await
        .unwrap();
    let resp_clear =
        http_chunked_request(h_addr, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    let (_, body_clear) = resp_clear.split_once("\r\n\r\n").unwrap();
    assert_eq!(parse_metric(body_clear, "pelago_mvcc_nospace_alarm"), 0);

    // 5. Fencing node 2 leaves /metrics scrapeable (200 OK) with pelago_node_fenced == 1.
    let h_addr2 = cluster.member(2).health_addr.unwrap();
    cluster.member(2).node.fault_controller().fail_next_wal_persist();
    let mut cli2 = cluster.client(2).await;
    let _ = cli2.put(b"/metrics/fence", b"1", 0).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let resp_fenced =
            http_chunked_request(h_addr2, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
        assert!(
            resp_fenced.starts_with("HTTP/1.1 200 OK"),
            "fenced /metrics should remain scrapeable: {resp_fenced:?}"
        );
        let (_, body_f) = resp_fenced.split_once("\r\n\r\n").unwrap();
        if parse_metric(body_f, "pelago_node_fenced") == 1
            && parse_metric(body_f, "pelago_node_is_leader") == 0
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fenced node never reported pelago_node_fenced 1:\n{body_f}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    cluster.shutdown().await;
}

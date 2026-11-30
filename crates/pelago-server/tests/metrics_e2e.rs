//! End-to-end tests for Prometheus `/metrics` exposition over `pelago-server`.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::{
    ClusterOpts, TestCluster, http_chunked_request, pick_free_port, start_member_node, watch_req,
};
use pelago_node::NodeConfig;
use pelago_proto::etcdserverpb::{AlarmRequest, AlarmType, alarm_request};
use pelago_server::serve_health_incoming;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

fn find_metric_line<'a>(body: &'a str, prefix: &str) -> &'a str {
    body.lines()
        .find(|line| line.starts_with(prefix))
        .unwrap_or_else(|| panic!("metric line {prefix:?} not found in:\n{body}"))
}

fn content_length(headers: &str) -> usize {
    for line in headers.lines() {
        if let Some(val) = line.strip_prefix("Content-Length: ") {
            return val.trim().parse::<usize>().expect("numeric Content-Length");
        }
    }
    panic!("Content-Length header missing in:\n{headers}");
}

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
    assert!(body0.contains("# TYPE pelago_node_leader_info gauge"));
    let info_line0 = find_metric_line(body0, "pelago_node_info{");
    assert!(
        !info_line0.contains("leader_id="),
        "pelago_node_info must stay static without leader_id: {info_line0}"
    );
    let leader_line0 = find_metric_line(body0, "pelago_node_leader_info{");
    assert!(
        !leader_line0.contains("leader_id=\"0000000000000000\""),
        "healthy node should report non-zero leader_id: {leader_line0}"
    );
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

    // 3. Query string works, HEAD /metrics returns positive Content-Length with empty body,
    //    and POST returns 405 with RFC 9110 Allow header.
    let qs =
        http_chunked_request(h_addr, &[b"GET /metrics?scrape=1 HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(qs.starts_with("HTTP/1.1 200 OK"), "query-string GET failed: {qs:?}");

    let head = http_chunked_request(h_addr, &[b"HEAD /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "HEAD failed: {head:?}");
    let (head_hdrs, head_body) = head.split_once("\r\n\r\n").unwrap();
    assert!(head_body.is_empty(), "HEAD body must be empty");
    assert!(head_hdrs.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert!(content_length(head_hdrs) > 1000, "unexpected HEAD Content-Length: {head_hdrs:?}");

    let post = http_chunked_request(h_addr, &[b"POST /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(post.starts_with("HTTP/1.1 405 Method Not Allowed"), "POST got: {post:?}");
    assert!(post.contains("Allow: GET, HEAD\r\n"), "405 missing Allow header: {post:?}");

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

    // 5. Fencing node 2 leaves /metrics scrapeable (200 OK) with pelago_node_fenced == 1,
    //    active_alarms >= 1, zeroed leader_id, and unchanged static pelago_node_info labels.
    let h_addr2 = cluster.member(2).health_addr.unwrap();
    let pre_fence =
        http_chunked_request(h_addr2, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    let (_, pre_fence_body) = pre_fence.split_once("\r\n\r\n").unwrap();
    let pre_fence_info = find_metric_line(pre_fence_body, "pelago_node_info{").to_owned();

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
            && parse_metric(body_f, "pelago_mvcc_active_alarms") >= 1
        {
            assert_eq!(
                find_metric_line(body_f, "pelago_node_info{"),
                pre_fence_info,
                "pelago_node_info labelset must not churn when fenced"
            );
            assert!(
                body_f.contains("pelago_node_leader_info{leader_id=\"0000000000000000\"} 1\n"),
                "fenced node must report zeroed leader_id:\n{body_f}"
            );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_endpoint_reports_learner_role_and_returns_503_when_node_stops() {
    let cluster_id = [0xD5; 16];
    let mut peers = HashMap::new();
    for id in 0..3u32 {
        peers.insert(id, pick_free_port());
    }
    let mut members = Vec::new();
    let mut dirs = Vec::new();
    for id in 0..3u32 {
        let dir = TempDir::new().unwrap();
        let mut cfg =
            NodeConfig::new(cluster_id, id, peers[&id], peers.clone(), dir.path().to_path_buf());
        cfg.snapshot_every = 500;
        members.push(start_member_node(cfg, None, 64, None, false).await.unwrap());
        dirs.push(dir);
    }
    tokio::time::sleep(Duration::from_millis(150)).await;

    let learner_peer = pick_free_port();
    let mut c0 = members[0].client().await;
    c0.member_add(vec![format!("tcp://{learner_peer}")], true).await.expect("add learner");

    let mut learner_peers = peers.clone();
    learner_peers.insert(3, learner_peer);
    let learner_dir = TempDir::new().unwrap();
    let mut learner_cfg = NodeConfig::new(
        cluster_id,
        3,
        learner_peer,
        learner_peers,
        learner_dir.path().to_path_buf(),
    );
    learner_cfg.initial_members = Some(vec![0, 1, 2]);
    learner_cfg.snapshot_every = 500;
    let learner = start_member_node(learner_cfg, None, 64, None, true).await.unwrap();
    let learner_health = learner.health_addr.unwrap();

    // Verify learner metrics: is_learner == 1, is_leader == 0, member_count == 3.
    let resp =
        http_chunked_request(learner_health, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(resp.starts_with("HTTP/1.1 200 OK"), "learner /metrics failed: {resp:?}");
    let (_, body) = resp.split_once("\r\n\r\n").unwrap();
    assert_eq!(parse_metric(body, "pelago_node_is_learner"), 1);
    assert_eq!(parse_metric(body, "pelago_node_is_leader"), 0);
    assert_eq!(parse_metric(body, "pelago_node_members"), 3);

    // Verify 503 Service Unavailable when the underlying node loop has stopped.
    let stopped_handle = learner.node.handle();
    learner.stop().await;
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = ln.local_addr().unwrap();
    let (sd_tx, sd_rx) = oneshot::channel();
    let h_task = tokio::spawn(async move {
        let _ = serve_health_incoming(ln, stopped_handle, async move {
            let _ = sd_rx.await;
        })
        .await;
    });
    let dead_resp =
        http_chunked_request(dead_addr, &[b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"]).await;
    assert!(
        dead_resp.starts_with("HTTP/1.1 503 Service Unavailable"),
        "expected 503 for stopped node: {dead_resp:?}"
    );
    let _ = sd_tx.send(());
    let _ = h_task.await;

    for m in members {
        m.stop().await;
    }
}

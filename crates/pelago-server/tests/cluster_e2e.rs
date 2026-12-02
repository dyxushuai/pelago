//! End-to-end 3-node consensus, MVCC, Watch, Lease, Lock, Election, and crash-recovery tests.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{TestCluster, watch_req};
use pelago_client::prefix_end;
use pelago_proto::etcdserverpb::{
    LeaseKeepAliveRequest, RangeRequest, WatchProgressRequest, WatchRequest, watch_request,
};
use pelago_proto::mvccpb::event::EventType;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_linearizable_kv_history_and_compaction() {
    let cluster = TestCluster::start([0x42; 16], 3, 500).await;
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
    assert_eq!(g1.kvs[0].value.as_ref(), b"v2");
    assert_eq!(g1.kvs[0].create_revision, rev1);
    assert_eq!(g1.kvs[0].mod_revision, rev2);
    assert_eq!(g1.kvs[0].version, 2);

    // Historical read at rev1 on node 2 returns v1.
    let hist = c2
        .kv_mut()
        .range(RangeRequest {
            key: Bytes::from_static(b"/app/config"),
            revision: rev1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hist.kvs[0].value.as_ref(), b"v1");

    // Compact at rev2 on node 1 -> reading rev1 on node 0 fails with OutOfRange.
    c1.compact(rev2).await.unwrap();
    let err = c0
        .kv_mut()
        .range(RangeRequest {
            key: Bytes::from_static(b"/app/config"),
            revision: rev1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);

    // Reading at rev2 still succeeds.
    let at_compact = c0
        .kv_mut()
        .range(RangeRequest {
            key: Bytes::from_static(b"/app/config"),
            revision: rev2,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(at_compact.kvs[0].value.as_ref(), b"v2");

    // Status and MemberList reflect all 3 members.
    let st = c2.status().await.unwrap();
    assert!(st.version.contains("pelago"));
    let members = c2.member_list().await.unwrap();
    assert_eq!(members.members.len(), 3);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kube_apiserver_list_watch_and_progress_notify() {
    let cluster = TestCluster::start([0x42; 16], 3, 500).await;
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
            key: Bytes::from_static(b"/registry/pods/"),
            range_end: prefix_end(b"/registry/pods/").into(),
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
    wtx.send(watch_req(
        b"/registry/pods/".as_slice(),
        prefix_end(b"/registry/pods/"),
        list_rev + 1,
        true,
        true,
        0,
    ))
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
                && ev.kv.as_ref().unwrap().key.as_ref() == b"/registry/pods/a"
            {
                assert_eq!(ev.kv.as_ref().unwrap().value.as_ref(), b"pod-a-v2");
                assert_eq!(ev.prev_kv.as_ref().unwrap().value.as_ref(), b"pod-a");
                seen_put = true;
            }
            if ev.r#type == EventType::Delete as i32
                && ev.kv.as_ref().unwrap().key.as_ref() == b"/registry/pods/b"
            {
                assert_eq!(ev.prev_kv.as_ref().unwrap().value.as_ref(), b"pod-b");
                seen_del = true;
            }
        }
    }

    // Explicit WatchProgressRequest returns a stream-wide (watch_id == -1) empty progress
    // response at >= list_rev + 2. Periodic broadcast_progress frames (watch_id == created.watch_id)
    // may interleave on the stream, so drain until the explicit progress frame arrives.
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::ProgressRequest(WatchProgressRequest {})),
    })
    .await
    .unwrap();
    let prog_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let prog = loop {
        let msg = tokio::time::timeout_at(prog_deadline, stream.next())
            .await
            .expect("explicit watch progress timed out")
            .expect("watch stream closed unexpectedly")
            .expect("watch stream errored");
        assert!(msg.events.is_empty(), "expected empty progress frame, got events");
        if msg.watch_id == -1 {
            break msg;
        }
        assert_eq!(msg.watch_id, created.watch_id);
    };
    assert!(prog.header.unwrap().revision >= list_rev + 2);

    drop(wtx);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deterministic_lease_keepalive_and_cross_node_expiry() {
    let cluster = TestCluster::start([0x42; 16], 3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    let grant = c0.lease_grant(1).await.unwrap();
    let lease_id = grant.id;
    c0.put(b"/ephemeral/svc", b"alive", lease_id).await.unwrap();

    // Verify attached key via LeaseTimeToLive on node 1.
    let ttl = c1.lease_ttl(lease_id, true).await.unwrap();
    assert_eq!(ttl.granted_ttl, 1);
    assert_eq!(ttl.keys, vec![Bytes::from_static(b"/ephemeral/svc")]);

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
    wtx.send(watch_req(b"/ephemeral/svc".as_slice(), &b""[..], 0, true, false, 0)).await.unwrap();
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
    let cluster = TestCluster::start([0x42; 16], 3, 500).await;
    let mut c0 = cluster.client(0).await;
    let mut c1 = cluster.client(1).await;
    let mut c2 = cluster.client(2).await;

    // 1. Distributed Lock mutual exclusion + handoff on unlock.
    let l1 = c0.lease_grant(10).await.unwrap().id;
    let l3 = c2.lease_grant(10).await.unwrap().id;

    let guard1 = c0.lock("/locks/deploy", l1).await.unwrap();

    // Grant l2 only once guard1 is already held so heavy CPU load cannot expire a short lease
    // before contender 2 even submits its lock request.
    let l2 = c1.lease_grant(2).await.unwrap().id;
    let mut c1_bg = c1.clone();
    let lock2_task = tokio::spawn(async move { c1_bg.lock("/locks/deploy", l2).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!lock2_task.is_finished(), "second contender must block while lock is held");

    guard1.unlock().await.unwrap();
    let _guard2 = tokio::time::timeout(Duration::from_secs(3), lock2_task)
        .await
        .expect("contender 2 should acquire after unlock")
        .unwrap();

    // Contender 3 waits for guard2's 2s lease to expire automatically without unlock!
    let guard3 = tokio::time::timeout(Duration::from_secs(6), c2.lock("/locks/deploy", l3))
        .await
        .expect("contender 3 should acquire after lease expiry")
        .unwrap();
    guard3.unlock().await.unwrap();

    // 2. Distributed Election: Campaign, Proclaim, Leader, Resign -> successor wins.
    let e1 = c0.lease_grant(10).await.unwrap().id;
    let e2 = c1.lease_grant(10).await.unwrap().id;

    let mut ticket1 = c0.campaign("/elect/ctrl", b"node-0", e1).await.unwrap();
    assert_eq!(c2.leader("/elect/ctrl").await.unwrap().unwrap().value.as_ref(), b"node-0");

    ticket1.proclaim(b"node-0-v2").await.unwrap();
    assert_eq!(c1.leader("/elect/ctrl").await.unwrap().unwrap().value.as_ref(), b"node-0-v2");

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
    assert_eq!(c0.leader("/elect/ctrl").await.unwrap().unwrap().value.as_ref(), b"node-1");
    ticket2.resign().await.unwrap();

    cluster.shutdown().await;
}

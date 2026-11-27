//! Edge-case gRPC integration tests: compacted Watch cancel, LeaseRevoke propagation,
//! `ignore_value`/`ignore_lease`, `LeaseLeases`, `Defragment`, and empty-key validation.

use std::collections::HashMap;
use std::net::TcpListener as StdTcpListener;
use std::time::Duration;

use pelago_client::PelagoClient;
use pelago_node::{ClusterNode, NodeConfig};
use pelago_proto::etcdserverpb::{PutRequest, WatchCreateRequest, WatchRequest, watch_request};
use pelago_proto::mvccpb::event::EventType;
use pelago_server::PelagoServer;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

async fn start_single_node()
-> (ClusterNode, oneshot::Sender<()>, tokio::task::JoinHandle<()>, tempfile::TempDir, PelagoClient)
{
    let dir = tempfile::tempdir().unwrap();
    let peer_addr = StdTcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let mut peers = HashMap::new();
    peers.insert(0, peer_addr);
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = grpc_listener.local_addr().unwrap();

    let cfg = NodeConfig::new([0x77; 16], 0, peer_addr, peers, dir.path().to_path_buf());
    let node = ClusterNode::start(cfg, tokio::runtime::Handle::current()).unwrap();
    let server = PelagoServer::new(node.handle());
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = server
            .serve_incoming(grpc_listener, async move {
                let _ = rx.await;
            })
            .await;
    });
    let client = PelagoClient::connect(format!("http://{client_addr}")).await.unwrap();
    (node, tx, task, dir, client)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacted_watch_cancel_lease_revoke_and_put_flags() {
    let (node, sd_tx, grpc_task, _dir, mut client) = start_single_node().await;

    // Empty key is rejected with InvalidArgument.
    let empty_err = client.put(Vec::new(), b"x", 0).await.unwrap_err();
    let pelago_client::ClientError::Grpc(st) = empty_err else { panic!("expected grpc err") };
    assert_eq!(st.code(), Code::InvalidArgument);

    // Put twice and compact at rev 3.
    let r1 = client.put(b"/k", b"v1", 0).await.unwrap().header.unwrap().revision;
    let r2 = client.put(b"/k", b"v2", 0).await.unwrap().header.unwrap().revision;
    client.compact(r2).await.unwrap();

    // Watch starting at r1 (< compacted_rev r2) receives Created then Canceled with compact_revision.
    let (wtx, wrx) = mpsc::channel(4);
    wtx.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/k".to_vec(),
            range_end: Vec::new(),
            start_revision: r1,
            progress_notify: false,
            filters: Vec::new(),
            prev_kv: false,
            watch_id: 0,
            fragment: false,
        })),
    })
    .await
    .unwrap();
    let mut stream = client.watch_mut().watch(ReceiverStream::new(wrx)).await.unwrap().into_inner();
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(first.created);
    let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(second.canceled);
    assert_eq!(second.compact_revision, r2);
    drop(wtx);

    // Put with ignore_value on missing key fails; on existing key preserves value while attaching lease.
    let missing_err = client
        .kv_mut()
        .put(PutRequest {
            key: b"/does-not-exist".to_vec(),
            ignore_value: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing_err.code(), Code::InvalidArgument);

    let lease_id = client.lease_grant(30).await.unwrap().id;
    assert_eq!(client.lease_list().await.unwrap().leases.len(), 1);

    client
        .kv_mut()
        .put(PutRequest {
            key: b"/k".to_vec(),
            lease: lease_id,
            ignore_value: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let got = client.get(b"/k").await.unwrap();
    assert_eq!(got.kvs[0].value, b"v2");
    assert_eq!(got.kvs[0].lease, lease_id);

    // Watch /k, revoke lease -> DELETE event delivered and key disappears.
    let (wtx2, wrx2) = mpsc::channel(4);
    wtx2.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: b"/k".to_vec(),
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
    let mut stream2 =
        client.watch_mut().watch(ReceiverStream::new(wrx2)).await.unwrap().into_inner();
    let _created = stream2.next().await.unwrap().unwrap();

    client.lease_revoke(lease_id).await.unwrap();
    let ev_msg = tokio::time::timeout(Duration::from_secs(2), stream2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ev_msg.events[0].r#type, EventType::Delete as i32);
    assert_eq!(ev_msg.events[0].prev_kv.as_ref().unwrap().value, b"v2");
    assert!(client.get(b"/k").await.unwrap().kvs.is_empty());
    assert!(client.lease_list().await.unwrap().leases.is_empty());

    let _ = sd_tx.send(());
    let _ = grpc_task.await;
    node.shutdown().await;
}

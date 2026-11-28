//! End-to-end dynamic cluster membership (`MemberAdd`, `MemberRemove`, `MemberUpdate`) tests.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::time::Duration;

use pelago_client::{ClientError, PelagoClient};
use pelago_node::{ClusterNode, NodeConfig, wire_member_id};
use pelago_server::PelagoServer;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;

struct RunningMember {
    node: ClusterNode,
    client_addr: SocketAddr,
    _dir: TempDir,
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

    async fn client(&self) -> PelagoClient {
        PelagoClient::connect(format!("http://{}", self.client_addr))
            .await
            .expect("connect to test pelago server")
    }
}

fn pick_free_port() -> SocketAddr {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr")
}

async fn start_member(
    cluster_id: [u8; 16],
    id: u32,
    peer_addrs: HashMap<u32, SocketAddr>,
    initial_members: Option<Vec<u32>>,
) -> RunningMember {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_dir: PathBuf = dir.path().to_path_buf();
    let peer_addr = peer_addrs[&id];
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind grpc port");
    let client_addr = grpc_listener.local_addr().expect("grpc local addr");

    let mut cfg = NodeConfig::new(cluster_id, id, peer_addr, peer_addrs, data_dir);
    cfg.snapshot_every = 500;
    cfg.progress_notify_interval = Duration::from_millis(300);
    cfg.client_urls.insert(id, format!("http://{client_addr}"));
    cfg.initial_members = initial_members;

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

    RunningMember {
        node,
        client_addr,
        _dir: dir,
        grpc_shutdown: Some(tx),
        grpc_task: Some(grpc_task),
    }
}

fn assert_grpc_code<T: std::fmt::Debug>(res: Result<T, ClientError>, code: Code) {
    match res {
        Err(ClientError::Grpc(status)) => {
            assert_eq!(status.code(), code, "unexpected gRPC status: {status:?}")
        }
        other => panic!("expected gRPC {code:?}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_membership_add_update_remove_and_errors() {
    let cluster_id = [0x55; 16];
    let mut initial_peers = HashMap::new();
    for id in 0..3u32 {
        initial_peers.insert(id, pick_free_port());
    }

    let mut m0 = Some(start_member(cluster_id, 0, initial_peers.clone(), None).await);
    let mut m1 = Some(start_member(cluster_id, 1, initial_peers.clone(), None).await);
    let mut m2 = Some(start_member(cluster_id, 2, initial_peers.clone(), None).await);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let mut c0 = m0.as_ref().unwrap().client().await;
    c0.put(b"/dyn/before", b"v1", 0).await.expect("write /dyn/before");

    // Start joining node 3 outside the initial voting quorum {0, 1, 2}.
    let node3_peer = pick_free_port();
    let mut join_peers = initial_peers.clone();
    join_peers.insert(3, node3_peer);
    let m3 = Some(start_member(cluster_id, 3, join_peers, Some(vec![0, 1, 2])).await);
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Error paths before mutating membership.
    assert_grpc_code(
        c0.member_add(vec![format!("http://{node3_peer}")], true).await,
        Code::Unimplemented,
    );
    assert_grpc_code(
        c0.member_add(vec!["not-a-valid-url".to_owned()], false).await,
        Code::InvalidArgument,
    );
    assert_grpc_code(c0.member_add(Vec::new(), false).await, Code::InvalidArgument);
    assert_grpc_code(c0.member_remove(0).await, Code::InvalidArgument);
    assert_grpc_code(c0.member_remove(999).await, Code::NotFound);
    assert_grpc_code(
        c0.member_update(999, vec![format!("http://{node3_peer}")]).await,
        Code::NotFound,
    );
    assert_grpc_code(c0.member_update(wire_member_id(0), Vec::new()).await, Code::InvalidArgument);

    // Add joining node 3 as a voting member.
    let add_resp =
        c0.member_add(vec![format!("tcp://{node3_peer}")], false).await.expect("member_add node 3");
    let added = add_resp.member.expect("added member");
    assert_eq!(added.id, wire_member_id(3));
    assert_eq!(add_resp.members.len(), 4);

    let listed = c0.member_list().await.expect("member_list after add");
    assert_eq!(listed.members.len(), 4);
    assert!(listed.members.iter().any(|m| m.id == wire_member_id(3)));

    // Write after join via node 0, then linearizable read from node 3 sees both keys.
    c0.put(b"/dyn/after", b"v2", 0).await.expect("write /dyn/after");
    let mut c3 = m3.as_ref().unwrap().client().await;
    let g_before = c3.get(b"/dyn/before").await.expect("node 3 read /dyn/before");
    assert_eq!(g_before.kvs[0].value, b"v1");
    let g_after = c3.get(b"/dyn/after").await.expect("node 3 read /dyn/after");
    assert_eq!(g_after.kvs[0].value, b"v2");

    // Update node 3's peer URL and verify MemberList reflects the update.
    let updated_peer_url = format!("http://{node3_peer}");
    let upd_resp = c0
        .member_update(wire_member_id(3), vec![updated_peer_url.clone()])
        .await
        .expect("member_update node 3");
    assert_eq!(upd_resp.members.len(), 4);
    let m3_meta = upd_resp
        .members
        .iter()
        .find(|m| m.id == wire_member_id(3))
        .expect("node 3 in updated member list");
    assert_eq!(m3_meta.peer_ur_ls, vec![updated_peer_url]);

    // Remove node 2, then stop node 2 and verify {0, 1, 3} commits and serves reads/writes.
    let rem_resp = c0.member_remove(wire_member_id(2)).await.expect("member_remove node 2");
    assert_eq!(rem_resp.members.len(), 3);
    assert!(!rem_resp.members.iter().any(|m| m.id == wire_member_id(2)));

    if let Some(node2) = m2.take() {
        node2.stop().await;
    }

    c3.put(b"/dyn/post-remove", b"v3", 0).await.expect("write on {0,1,3} after node 2 stopped");
    let mut c1 = m1.as_ref().unwrap().client().await;
    let g_post = c1.get(b"/dyn/post-remove").await.expect("read /dyn/post-remove from node 1");
    assert_eq!(g_post.kvs[0].value, b"v3");

    if let Some(node3) = m3 {
        node3.stop().await;
    }
    if let Some(node1) = m1.take() {
        node1.stop().await;
    }
    if let Some(node0) = m0.take() {
        node0.stop().await;
    }
}

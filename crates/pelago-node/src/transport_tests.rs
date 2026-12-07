//! Unit tests for reliable latest-wins peer snapshot delivery and peer TLS/mTLS.

use std::collections::HashMap;
use std::net::TcpListener as StdTcpListener;
use std::time::Duration;

use bytes::Bytes;
use pelago_mvcc::{Command, PutReq, RangeReq};
use quepaxa::{Frame, OutboundClass};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, SanType};
use tokio::sync::{mpsc, watch};

use crate::fault::FaultState;
use crate::tls::{PeerTlsConfig, PeerTlsState};
use crate::transport::{PeerFrame, PeerLink, PeerMesh, PeerTransport};
use crate::{ClusterNode, NodeConfig, NodeError};

fn pick_free_port() -> std::net::SocketAddr {
    StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral").local_addr().expect("local addr")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_snapshot_delivered_under_bulk_saturation_and_delayed_peer() {
    let target_addr = pick_free_port();
    let (sd_tx, sd_rx) = watch::channel(false);
    let link = PeerLink::spawn(
        1,
        target_addr,
        None,
        sd_rx.clone(),
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    );

    // Flood the Bulk channel past CHANNEL_CAP before the peer listener even starts.
    let burst_payload = Bytes::from(vec![0xAB; 4096]);
    for _ in 0..2048 {
        link.send_frame(
            PeerFrame::Consensus(Frame::from_bytes(burst_payload.clone())),
            OutboundClass::Bulk,
        );
    }

    // Queue a 4 MiB snapshot while peer is still down and Bulk is saturated.
    let large_snap = Bytes::from(vec![0x5A; 4 << 20]);
    link.send_frame(
        PeerFrame::SnapshotResponse { from: 0, data: large_snap.clone() },
        OutboundClass::Bulk,
    );

    // Start the peer listener AFTER the snapshot was queued -> retry loop must deliver it intact!
    tokio::time::sleep(Duration::from_millis(150)).await;
    let (in_tx, mut in_rx) = mpsc::channel(4096);
    let _mesh = PeerMesh::start(
        target_addr,
        None,
        in_tx,
        sd_rx,
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    )
    .expect("start target peer mesh");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let frame = tokio::time::timeout_at(deadline, in_rx.recv())
            .await
            .expect("timed out waiting for large snapshot")
            .expect("inbound channel closed");
        if let PeerFrame::SnapshotResponse { from, data } = frame {
            assert_eq!(from, 0);
            assert_eq!(data.len(), large_snap.len());
            assert_eq!(data, large_snap);
            break;
        }
    }

    let _ = sd_tx.send(true);
}

fn generate_mtls_bundle(cn: &str) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.distinguished_name.push(DnType::CommonName, "pelago-test-ca");
    let ca_key = KeyPair::generate().expect("ca key");
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let mut leaf_params = CertificateParams::default();
    leaf_params.distinguished_name.push(DnType::CommonName, cn);
    leaf_params.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
    leaf_params.subject_alt_names.push(SanType::DnsName("localhost".try_into().unwrap()));
    let leaf_key = KeyPair::generate().expect("leaf key");
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_issuer).expect("leaf cert");

    (
        ca_cert.pem().into_bytes(),
        leaf_cert.pem().into_bytes(),
        leaf_key.serialize_pem().into_bytes(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_mesh_mtls_delivers_frames_and_rejects_untrusted_peer() {
    let (ca_pem, cert_pem, key_pem) = generate_mtls_bundle("peer-valid");
    let (bad_ca_pem, bad_cert_pem, bad_key_pem) = generate_mtls_bundle("peer-untrusted");

    let valid_tls = PeerTlsState::build(&PeerTlsConfig {
        cert_pem: cert_pem.clone(),
        key_pem: key_pem.clone(),
        ca_pem: ca_pem.clone(),
        client_cert_auth: true,
        server_name: None,
    })
    .expect("build valid peer mTLS");

    let untrusted_tls = PeerTlsState::build(&PeerTlsConfig {
        cert_pem: bad_cert_pem,
        key_pem: bad_key_pem,
        ca_pem,
        client_cert_auth: true,
        server_name: None,
    })
    .expect("build untrusted client mTLS");
    let _ = bad_ca_pem;

    let (sd_tx, sd_rx) = watch::channel(false);
    let (in_tx, mut in_rx) = mpsc::channel(64);
    let mesh = PeerMesh::start(
        pick_free_port(),
        Some(valid_tls.clone()),
        in_tx,
        sd_rx.clone(),
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    )
    .expect("start mTLS peer mesh");

    // 1. Untrusted peer cert must be rejected by mTLS server.
    let bad_link = PeerLink::spawn(
        1,
        mesh.listen_addr,
        Some(untrusted_tls),
        sd_rx.clone(),
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    );
    bad_link.send_frame(
        PeerFrame::Consensus(Frame::from_bytes(Bytes::from_static(b"evil"))),
        OutboundClass::Control,
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(in_rx.try_recv().is_err(), "untrusted mTLS peer must not deliver frames");

    // 2. Trusted peer cert delivers consensus & snapshot frames cleanly over mTLS.
    let good_link = PeerLink::spawn(
        1,
        mesh.listen_addr,
        Some(valid_tls),
        sd_rx,
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    );
    good_link.send_frame(
        PeerFrame::Consensus(Frame::from_bytes(Bytes::from_static(b"hello-mtls"))),
        OutboundClass::Control,
    );
    good_link.send_frame(
        PeerFrame::SnapshotResponse { from: 0, data: Bytes::from_static(b"snap-mtls") },
        OutboundClass::Bulk,
    );

    let mut got_consensus = false;
    let mut got_snap = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !(got_consensus && got_snap) {
        let frame = tokio::time::timeout_at(deadline, in_rx.recv())
            .await
            .expect("mTLS peer recv timed out")
            .expect("inbound closed");
        match frame {
            PeerFrame::Consensus(f)
                if f.as_slices() == (b"hello-mtls".as_slice(), b"".as_slice()) =>
            {
                got_consensus = true
            }
            PeerFrame::SnapshotResponse { from: 0, data } if data.as_ref() == b"snap-mtls" => {
                got_snap = true;
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    let _ = sd_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_slot_coalesces_latest_wins_and_recovers_from_partition() {
    let target_addr = pick_free_port();
    let (sd_tx, sd_rx) = watch::channel(false);
    let (in_tx, mut in_rx) = mpsc::channel(64);
    let _mesh = PeerMesh::start(
        target_addr,
        None,
        in_tx,
        sd_rx.clone(),
        FaultState::default(),
        &tokio::runtime::Handle::current(),
    )
    .expect("start target mesh");

    let fault = FaultState::default();
    fault.isolate_peer(1);
    let link = PeerLink::spawn(
        1,
        target_addr,
        None,
        sd_rx,
        fault.clone(),
        &tokio::runtime::Handle::current(),
    );

    // Queue stale snapshot v1 while partitioned, then supersede with v2.
    link.send_frame(
        PeerFrame::SnapshotResponse { from: 0, data: Bytes::from_static(b"snap-v1-stale") },
        OutboundClass::Bulk,
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    link.send_frame(
        PeerFrame::SnapshotResponse { from: 0, data: Bytes::from_static(b"snap-v2-latest") },
        OutboundClass::Bulk,
    );

    // Nothing arrives while partitioned.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(in_rx.try_recv().is_err());

    // Heal partition -> only latest v2 snapshot is delivered.
    fault.heal_peer(1);
    let frame = tokio::time::timeout(Duration::from_secs(3), in_rx.recv())
        .await
        .expect("timed out waiting for healed snapshot")
        .expect("inbound closed");
    match frame {
        PeerFrame::SnapshotResponse { from: 0, data } => {
            assert_eq!(data.as_ref(), b"snap-v2-latest");
        }
        other => panic!("expected latest snapshot v2, got {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(in_rx.try_recv().is_err(), "stale snapshot v1 must not be delivered");

    let _ = sd_tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_transport_requires_peer_tls() {
    let tmp = tempfile::tempdir().unwrap();
    let addr = pick_free_port();
    let mut cfg =
        NodeConfig::new([0x55; 16], 0, addr, HashMap::from([(0, addr)]), tmp.path().to_path_buf());
    cfg.peer_transport = PeerTransport::Quic;
    let err = ClusterNode::start(cfg, tokio::runtime::Handle::current()).unwrap_err();
    assert!(matches!(err, NodeError::InvalidArgument(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_three_node_quic_cluster_commits_reads_and_recovers_restart() {
    let (ca_pem, cert_pem, key_pem) = generate_mtls_bundle("quic-peer");
    let peer_tls =
        PeerTlsConfig { cert_pem, key_pem, ca_pem, client_cert_auth: true, server_name: None };

    // Reserve three loopback UDP ports sequentially and start all 3 QUIC ClusterNodes.
    let addrs: [std::net::SocketAddr; 3] = std::array::from_fn(|_| {
        let sock = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.local_addr().unwrap()
    });
    let peers: HashMap<u32, std::net::SocketAddr> =
        addrs.iter().enumerate().map(|(i, &a)| (i as u32, a)).collect();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();

    let mk_cfg = |id: usize| {
        let mut cfg = NodeConfig::new(
            [0x66; 16],
            id as u32,
            addrs[id],
            peers.clone(),
            dirs[id].path().to_path_buf(),
        );
        cfg.peer_tls = Some(peer_tls.clone());
        cfg.peer_transport = PeerTransport::Quic;
        cfg.snapshot_every = 4;
        cfg.snapshot_min_interval = Duration::ZERO;
        cfg
    };

    let rt = tokio::runtime::Handle::current();
    let mut nodes: Vec<Option<ClusterNode>> =
        (0..3).map(|i| Some(ClusterNode::start(mk_cfg(i), rt.clone()).unwrap())).collect();

    for i in 0..5u32 {
        let applied = nodes[0]
            .as_ref()
            .unwrap()
            .handle()
            .propose(Command::Put(PutReq {
                key: Bytes::from(format!("/quic/k{i}")),
                value: Bytes::from(format!("v{i}")),
                ..Default::default()
            }))
            .await
            .expect("QUIC put must commit");
        assert!(applied.revision > 0);
    }

    // Bounce node 2, write one more key, restart node 2 with QUIC, and verify linearizable read.
    nodes[2].take().unwrap().shutdown().await;
    nodes[1]
        .as_ref()
        .unwrap()
        .handle()
        .propose(Command::Put(PutReq {
            key: Bytes::from_static(b"/quic/after-down"),
            value: Bytes::from_static(b"ok"),
            ..Default::default()
        }))
        .await
        .expect("majority QUIC write must succeed with 1 node down");

    nodes[2] = Some(ClusterNode::start(mk_cfg(2), rt).unwrap());
    let resp = nodes[2]
        .as_ref()
        .unwrap()
        .handle()
        .range(
            RangeReq { key: Bytes::from_static(b"/quic/after-down"), ..Default::default() },
            false,
        )
        .await
        .expect("restarted QUIC node must serve linearizable read");
    assert_eq!(resp.kvs.len(), 1);
    assert_eq!(resp.kvs[0].value.as_ref(), b"ok");

    for node in nodes.into_iter().flatten() {
        node.shutdown().await;
    }
}

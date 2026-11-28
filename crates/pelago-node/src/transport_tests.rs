//! Unit tests for reliable latest-wins peer snapshot delivery and peer TLS/mTLS.

use std::collections::HashMap;
use std::net::TcpListener as StdTcpListener;
use std::time::Duration;

use bytes::Bytes;
use quepaxa::OutboundClass;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, SanType};
use tokio::sync::{mpsc, watch};

use crate::fault::FaultState;
use crate::tls::{PeerTlsConfig, PeerTlsState};
use crate::transport::{PeerFrame, PeerLink, PeerMesh};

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
        link.send_frame(PeerFrame::Consensus(burst_payload.clone()), OutboundClass::Bulk);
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
    let peers = HashMap::new();
    let _mesh = PeerMesh::start(
        1,
        target_addr,
        &peers,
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
        1,
        pick_free_port(),
        &HashMap::new(),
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
    bad_link.send_frame(PeerFrame::Consensus(Bytes::from_static(b"evil")), OutboundClass::Control);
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
        PeerFrame::Consensus(Bytes::from_static(b"hello-mtls")),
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
            PeerFrame::Consensus(b) if b.as_ref() == b"hello-mtls" => got_consensus = true,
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
        1,
        target_addr,
        &HashMap::new(),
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

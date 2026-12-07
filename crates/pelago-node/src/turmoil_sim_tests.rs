//! Deterministic `turmoil` fault-injection, slow-link, torn-WAL crash-restart, dynamic
//! membership, epoch-fenced lease expiry, and KV linearizability simulation tests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pelago_mvcc::{Command, CompactReq, RangeReq};
use quepaxa::OutboundClass;
use tokio::sync::{mpsc, watch};

use crate::fault::FaultState;
use crate::linearizability::{CheckerConfig, check_linearizability};
use crate::sim_net::TurmoilNetConfig;
use crate::transport::{PeerDialer, PeerFrame, PeerLink, PeerMesh};
use crate::turmoil_sim_client::{cas_txn, key_bytes, val_bytes, wait_cluster_converged};
use crate::turmoil_sim_harness::{
    SIM_PEER_PORT, SimCluster, SimClusterConfig, SimRng, TornWalKind,
};

#[test]
fn redial_watchdog_recovers_held_and_partitioned_peer_links() -> turmoil::Result {
    let mut sim = turmoil::Builder::new()
        .rng_seed(11)
        .simulation_duration(Duration::from_secs(30))
        .tcp_capacity(8)
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(2))
        .build();

    let receiver_ip = sim.lookup("receiver");
    let receiver_addr = std::net::SocketAddr::new(receiver_ip, SIM_PEER_PORT);
    let arrived: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let marker = Bytes::from_static(b"after-repair-marker");

    let arrived_rx = Arc::clone(&arrived);
    let marker_rx = marker.clone();
    sim.host("receiver", move || {
        let arrived_rx = Arc::clone(&arrived_rx);
        let marker_rx = marker_rx.clone();
        async move {
            let (_sd_tx, sd_rx) = watch::channel(false);
            let (in_tx, mut in_rx) = mpsc::channel(4096);
            let _mesh =
                PeerMesh::start_turmoil(SIM_PEER_PORT, None, in_tx, sd_rx, FaultState::default())
                    .await?;
            while let Some(frame) = in_rx.recv().await {
                if let PeerFrame::Consensus(f) = frame
                    && f.into_bytes() == marker_rx
                {
                    arrived_rx.lock().unwrap().push(turmoil::sim_elapsed().unwrap());
                }
            }
            Ok(())
        }
    });

    let arrived_drv = Arc::clone(&arrived);
    sim.client("sender", async move {
        let (_sd_tx, sd_rx) = watch::channel(false);
        let link = PeerLink::spawn_with_dialer(
            1,
            receiver_addr,
            None,
            sd_rx,
            FaultState::default(),
            PeerDialer::Turmoil(TurmoilNetConfig::default()),
            &tokio::runtime::Handle::current(),
        );
        // 1. Hold link while streaming frames, then release: redial watchdog recovers.
        let feed = link.clone();
        tokio::spawn(async move {
            loop {
                feed.send_frame(
                    PeerFrame::Consensus(quepaxa::Frame::from_bytes(Bytes::from(vec![0x11; 1024]))),
                    OutboundClass::Consensus,
                );
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        turmoil::hold("sender", "receiver");
        tokio::time::sleep(Duration::from_secs(3)).await;
        turmoil::release("sender", "receiver");
        tokio::time::sleep(Duration::from_millis(200)).await;
        link.send_frame(
            PeerFrame::Consensus(quepaxa::Frame::from_bytes(marker.clone())),
            OutboundClass::Consensus,
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(arrived_drv.lock().unwrap().len(), 1, "marker must arrive after release");

        // 2. Partition link for 6s while streaming, then repair: must redial promptly.
        turmoil::partition("sender", "receiver");
        tokio::time::sleep(Duration::from_secs(6)).await;
        turmoil::repair("sender", "receiver");
        let repaired_at = turmoil::sim_elapsed().unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        link.send_frame(
            PeerFrame::Consensus(quepaxa::Frame::from_bytes(marker)),
            OutboundClass::Consensus,
        );
        tokio::time::sleep(Duration::from_secs(3)).await;
        let log = arrived_drv.lock().unwrap();
        assert_eq!(log.len(), 2, "second marker must arrive after partition repair");
        assert!(
            log[1] - repaired_at <= Duration::from_secs(3),
            "redial after repair took too long: {:?}",
            log[1] - repaired_at
        );
        Ok(())
    });

    sim.run()
}

#[test]
fn slow_link_snapshot_transfer_does_not_abort_or_starve_consensus() -> turmoil::Result {
    let cfg = SimClusterConfig {
        seed: 23,
        initial_voters: 3,
        snapshot_every: 4,
        retransmit_ms: 80,
        link_rate_bytes_per_sec: Some(1 << 20), // 1 MiB/s throttled link
        disk_delay_max_ms: 0,
        tcp_capacity: 8,
        tick_duration: Duration::from_millis(5),
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    };
    let mut cluster = SimCluster::new(cfg);
    let shared = cluster.shared.clone();
    let done = Arc::new(Mutex::new(false));
    let done_c = Arc::clone(&done);
    let phase = Arc::new(Mutex::new(0u8));
    let phase_c = Arc::clone(&phase);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Write 6 large values (~512 KiB each = ~3 MiB snapshot, >2.5s on 1 MiB/s slow link!).
        let big = Bytes::from(vec![0x5Au8; 512 << 10]);
        for i in 0..6 {
            shared.put(0, format!("/big/{i}"), big.clone(), 0, false).await.expect("seed big");
        }
        *phase_c.lock().unwrap() = 1; // Crash node 2 and write past snapshot floor
        while *phase_c.lock().unwrap() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for i in 6..12 {
            shared
                .put(0, format!("/big/{i}"), Bytes::from_static(b"after"), 0, false)
                .await
                .expect("post-crash write");
        }
        // Compact compacted_rev on surviving quorum so node 2 must catch up via snapshot.
        let h0 = shared.handle(0).unwrap();
        let st = h0.metrics().await.unwrap();
        h0.propose(Command::Compact(CompactReq { revision: st.revision })).await.unwrap();
        *phase_c.lock().unwrap() = 3; // Bounce node 2 while continuing steady consensus writes

        for i in 0..20 {
            shared
                .put(0, format!("/steady/{i}"), Bytes::from_static(b"ok"), 0, false)
                .await
                .expect("steady write during slow snapshot");
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        wait_cluster_converged(&shared, &[0, 1, 2], Duration::from_secs(20)).await;
        *done_c.lock().unwrap() = true;
        Ok(())
    });

    let mut crashed = false;
    let mut bounced = false;
    while !cluster.sim.step()? {
        let p = *phase.lock().unwrap();
        if p == 1 && !crashed {
            crashed = true;
            cluster.crash_node(2);
            *phase.lock().unwrap() = 2;
        } else if p == 3 && !bounced {
            bounced = true;
            cluster.bounce_node(2);
        }
    }
    assert!(*done.lock().unwrap());
    let history = cluster.shared.snapshot_history();
    check_linearizability(&history, CheckerConfig::strict()).expect("slow link linearizable");
    Ok(())
}

#[test]
fn symmetric_and_asymmetric_partitions_preserve_linearizability() -> turmoil::Result {
    let mut cluster = SimCluster::new(SimClusterConfig {
        seed: 42,
        initial_voters: 3,
        snapshot_every: 10,
        retransmit_ms: 60,
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    });
    let shared = cluster.shared.clone();
    let step_phase = Arc::new(Mutex::new(0u8));
    let phase_c = Arc::clone(&step_phase);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        for i in 0..3 {
            shared.put(0, key_bytes(i), val_bytes("init"), 0, false).await.unwrap();
        }
        let lease_id = shared.lease_grant(0, 300).await.unwrap();
        shared.put(1, key_bytes(9), val_bytes("leased"), lease_id, true).await.unwrap();

        // Spawn 3 concurrent workers across nodes 0, 1, 2 during partitions.
        let mut tasks = Vec::new();
        for wid in 0..3u32 {
            let s = shared.clone();
            tasks.push(tokio::spawn(async move {
                let mut rng = SimRng::new(900 + u64::from(wid));
                for round in 0..25usize {
                    let target = (wid + round as u32) % 3;
                    let key = key_bytes(rng.gen_range(4));
                    match rng.gen_range(5) {
                        0 => {
                            let _ = s
                                .put(target, key, val_bytes(&format!("w{wid}-{round}")), 0, true)
                                .await;
                        }
                        1 => {
                            let _ = s
                                .range(
                                    target,
                                    RangeReq { key, ..Default::default() },
                                    rng.gen_bool(1, 3),
                                )
                                .await;
                        }
                        2 => {
                            let _ = s
                                .txn(target, cas_txn(key, val_bytes("init"), val_bytes("cas")))
                                .await;
                        }
                        3 => {
                            let _ = s.delete_range(target, key, Bytes::new(), true).await;
                        }
                        _ => {
                            let _ = s.lease_ttl(target, lease_id, true).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }));
        }

        tokio::time::sleep(Duration::from_millis(120)).await;
        *phase_c.lock().unwrap() = 1; // symmetric isolate node 0
        tokio::time::sleep(Duration::from_millis(600)).await;
        *phase_c.lock().unwrap() = 2; // repair + asymmetric oneway partition
        tokio::time::sleep(Duration::from_millis(700)).await;
        *phase_c.lock().unwrap() = 3; // full repair

        for t in tasks {
            let _ = t.await;
        }
        shared.lease_revoke(1, lease_id).await.unwrap();
        wait_cluster_converged(&shared, &[0, 1, 2], Duration::from_secs(15)).await;
        Ok(())
    });

    let mut applied_phase = 0u8;
    while !cluster.sim.step()? {
        let p = *step_phase.lock().unwrap();
        if p != applied_phase {
            applied_phase = p;
            match p {
                1 => {
                    cluster.sim.partition("n0", "n1");
                    cluster.sim.partition("n0", "n2");
                }
                2 => {
                    cluster.sim.repair("n0", "n1");
                    cluster.sim.repair("n0", "n2");
                    cluster.sim.partition_oneway("n1", "n2");
                    cluster.sim.partition_oneway("n2", "n0");
                }
                3 => {
                    cluster.sim.repair_oneway("n1", "n2");
                    cluster.sim.repair_oneway("n2", "n0");
                }
                _ => {}
            }
        }
    }

    let history = cluster.shared.snapshot_history();
    check_linearizability(&history, CheckerConfig::strict())
        .expect("partitioned cluster history must be strictly linearizable");
    Ok(())
}

#[test]
fn leader_crash_torn_wal_and_compacted_snapshot_catchup() -> turmoil::Result {
    let mut cluster = SimCluster::new(SimClusterConfig {
        seed: 77,
        initial_voters: 3,
        snapshot_every: 4,
        snapshot_min_interval: Duration::ZERO,
        retransmit_ms: 60,
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    });
    let shared = cluster.shared.clone();
    let phase = Arc::new(Mutex::new(0u8));
    let phase_c = Arc::clone(&phase);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        for i in 0..4 {
            shared.put(0, key_bytes(i), val_bytes(&format!("v{i}")), 0, false).await.unwrap();
        }

        // Crash leader n0 with torn WAL tail.
        *phase_c.lock().unwrap() = 1;
        while *phase_c.lock().unwrap() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Surviving quorum {1, 2} commits > 10 entries and compacts past n0's WAL.
        for i in 0..10 {
            let _ = shared.put(1, key_bytes(i % 4), val_bytes(&format!("q-{i}")), 0, false).await;
        }
        let h1 = shared.handle(1).unwrap();
        let st = h1.metrics().await.unwrap();
        h1.propose(Command::Compact(CompactReq { revision: st.revision })).await.unwrap();

        // Bounce n0 (recovers torn WAL + installs snapshot across compacted logs).
        *phase_c.lock().unwrap() = 3;
        tokio::time::sleep(Duration::from_millis(800)).await;

        // Now crash n1 with a zeroed sector tail and bounce it while writing.
        *phase_c.lock().unwrap() = 4;
        tokio::time::sleep(Duration::from_millis(300)).await;
        *phase_c.lock().unwrap() = 5;

        for i in 0..6 {
            let node = if i % 2 == 0 { 0 } else { 2 };
            let _ =
                shared.txn(node, cas_txn(key_bytes(0), val_bytes("q-8"), val_bytes("final"))).await;
            let _ = shared
                .range(node, RangeReq { key: key_bytes(0), ..Default::default() }, false)
                .await;
        }
        wait_cluster_converged(&shared, &[0, 1, 2], Duration::from_secs(15)).await;
        Ok(())
    });

    let mut did = 0u8;
    while !cluster.sim.step()? {
        let p = *phase.lock().unwrap();
        if p != did {
            did = p;
            match p {
                1 => {
                    assert!(
                        cluster.crash_with_torn_wal(0, TornWalKind::TruncatedPayload),
                        "expected wal file on n0"
                    );
                    *phase.lock().unwrap() = 2;
                }
                3 => cluster.bounce_node(0),
                4 => {
                    assert!(
                        cluster.crash_with_torn_wal(1, TornWalKind::ZeroedSector),
                        "expected wal file on n1"
                    );
                }
                5 => cluster.bounce_node(1),
                _ => {}
            }
        }
    }

    let history = cluster.shared.snapshot_history();
    check_linearizability(&history, CheckerConfig::strict())
        .expect("crash/torn-wal/snapshot history must be linearizable");
    Ok(())
}

#[test]
fn epoch_fenced_lease_keepalive_and_expiry_linearizability() -> turmoil::Result {
    let mut cluster = SimCluster::new(SimClusterConfig {
        seed: 99,
        initial_voters: 3,
        snapshot_every: 20,
        retransmit_ms: 60,
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    });
    let shared = cluster.shared.clone();
    let phase = Arc::new(Mutex::new(0u8));
    let phase_c = Arc::clone(&phase);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let lease_id = shared.lease_grant(0, 2).await.unwrap();
        shared.put(0, key_bytes(0), val_bytes("leased-v1"), lease_id, false).await.unwrap();

        // Keep renewing every 900ms past the initial 2s TTL while crashing & bouncing node 0.
        tokio::time::sleep(Duration::from_millis(900)).await;
        let (_, ttl) = shared.lease_keep_alive(1, lease_id).await.unwrap();
        assert_eq!(ttl, 2);
        *phase_c.lock().unwrap() = 1; // crash leader n0
        tokio::time::sleep(Duration::from_millis(900)).await;
        let (_, ttl2) = shared.lease_keep_alive(1, lease_id).await.unwrap();
        assert_eq!(ttl2, 2);
        *phase_c.lock().unwrap() = 2; // bounce n0
        tokio::time::sleep(Duration::from_millis(900)).await;
        let (_, ttl3) = shared.lease_keep_alive(2, lease_id).await.unwrap();
        assert_eq!(ttl3, 2);

        // Key MUST still exist across all nodes after 2.7s (> initial 2s TTL)!
        let r = shared
            .range(2, RangeReq { key: key_bytes(0), ..Default::default() }, false)
            .await
            .unwrap();
        assert_eq!(r.kvs.len(), 1, "kept-alive lease must not expire early");

        // Stop renewing and advance simulated clock past 2s TTL -> must expire deterministically.
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let exists = shared.lease_ttl(1, lease_id, false).await.unwrap();
        assert!(!exists, "lease must expire after TTL without keepalive");
        let after = shared
            .range(0, RangeReq { key: key_bytes(0), ..Default::default() }, false)
            .await
            .unwrap();
        assert!(after.kvs.is_empty(), "attached key must be deleted upon lease expiry");
        wait_cluster_converged(&shared, &[0, 1, 2], Duration::from_secs(10)).await;
        Ok(())
    });

    let mut did = 0u8;
    while !cluster.sim.step()? {
        let p = *phase.lock().unwrap();
        if p != did {
            did = p;
            match p {
                1 => cluster.crash_node(0),
                2 => cluster.bounce_node(0),
                _ => {}
            }
        }
    }

    let history = cluster.shared.snapshot_history();
    check_linearizability(&history, CheckerConfig::with_lease_expiry())
        .expect("lease keepalive/expiry history must be linearizable");
    Ok(())
}

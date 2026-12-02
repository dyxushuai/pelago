//! Dynamic membership fault tests and seeded multi-fault chaos linearizability sweep.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pelago_mvcc::RangeReq;

use crate::linearizability::{CheckerConfig, KvOutcome, check_linearizability};
use crate::turmoil_sim_client::{cas_txn, key_bytes, val_bytes, wait_cluster_converged};
use crate::turmoil_sim_harness::{SimCluster, SimClusterConfig, SimRng, TornWalKind};
use crate::wire_member_id;

#[test]
fn dynamic_membership_with_faults_and_concurrent_writes() -> turmoil::Result {
    let mut cluster = SimCluster::new(SimClusterConfig {
        seed: 123,
        initial_voters: 3,
        extra_nodes: 1,
        snapshot_every: 6,
        snapshot_min_interval: Duration::ZERO,
        retransmit_ms: 60,
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    });
    let shared = cluster.shared.clone();
    let n3_url = cluster.peer_url(3);
    let phase = Arc::new(Mutex::new(0u8));
    let phase_c = Arc::clone(&phase);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        for i in 0..5 {
            shared.put(0, key_bytes(i), val_bytes("pre"), 0, false).await.unwrap();
        }
        let lease_id = shared.lease_grant(0, 300).await.unwrap();
        shared.put(1, key_bytes(10), val_bytes("lease-k"), lease_id, false).await.unwrap();

        let h0 = shared.handle(0).unwrap();
        let (_, added, _) =
            h0.member_add("n3".to_owned(), vec![n3_url.clone()], vec![], true).await.unwrap();
        assert_eq!(added.id, wire_member_id(3));
        assert!(added.is_learner);

        *phase_c.lock().unwrap() = 1; // bounce n3
        while shared.handle(3).is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let deadline = turmoil::sim_elapsed().unwrap() + Duration::from_secs(10);
        loop {
            match h0.member_promote(wire_member_id(3)).await {
                Ok(_) => break,
                Err(_) if turmoil::sim_elapsed().unwrap() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("failed to promote learner 3: {e}"),
            }
        }

        // Isolate n0 while writes continue on {1, 2, 3}.
        *phase_c.lock().unwrap() = 2;
        for i in 0..6 {
            let _ = shared.put(3, key_bytes(i % 3), val_bytes(&format!("p3-{i}")), 0, false).await;
            let _ =
                shared.range(2, RangeReq { key: key_bytes(10), ..Default::default() }, false).await;
        }

        // Heal n0, remove n0 from cluster, update n3 metadata, and continue writes.
        *phase_c.lock().unwrap() = 3;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let h1 = shared.handle(1).unwrap();
        h1.member_remove(wire_member_id(0)).await.unwrap();
        h1.member_update(wire_member_id(3), vec![n3_url], vec!["http://n3:2379".to_owned()])
            .await
            .unwrap();
        shared.put(3, key_bytes(0), val_bytes("post-remove"), 0, false).await.unwrap();
        shared.lease_revoke(2, lease_id).await.unwrap();
        wait_cluster_converged(&shared, &[1, 2, 3], Duration::from_secs(15)).await;
        Ok(())
    });

    let mut did = 0u8;
    while !cluster.sim.step()? {
        let p = *phase.lock().unwrap();
        if p != did {
            did = p;
            match p {
                1 => cluster.bounce_node(3),
                2 => {
                    cluster.sim.partition("n0", "n1");
                    cluster.sim.partition("n0", "n2");
                    cluster.sim.partition("n0", "n3");
                }
                3 => {
                    cluster.sim.repair("n0", "n1");
                    cluster.sim.repair("n0", "n2");
                    cluster.sim.repair("n0", "n3");
                }
                _ => {}
            }
        }
    }

    let history = cluster.shared.snapshot_history();
    check_linearizability(&history, CheckerConfig::strict())
        .expect("dynamic membership + fault history must be linearizable");
    Ok(())
}

fn run_chaos_seed(
    seed: u64,
) -> turmoil::Result<(Vec<(i64, u32)>, Vec<(usize, u32, u64, u64, bool)>)> {
    let mut cluster = SimCluster::new(SimClusterConfig {
        seed,
        initial_voters: 3,
        snapshot_every: 6,
        snapshot_min_interval: Duration::ZERO,
        retransmit_ms: 60,
        sim_duration: Duration::from_secs(60),
        ..Default::default()
    });
    let shared = cluster.shared.clone();
    let done = Arc::new(Mutex::new(false));
    let done_c = Arc::clone(&done);
    let final_hashes_arc: Arc<Mutex<Vec<(i64, u32)>>> = Arc::new(Mutex::new(Vec::new()));
    let hashes_c = Arc::clone(&final_hashes_arc);

    cluster.sim.client("driver", async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let lease_id = shared.lease_grant(0, 300).await.unwrap();
        for i in 0..3 {
            shared.put(0, key_bytes(i), val_bytes("seed"), 0, false).await.unwrap();
        }
        shared.put(1, key_bytes(3), val_bytes("leased"), lease_id, false).await.unwrap();

        let mut workers = Vec::new();
        for wid in 0..3u32 {
            let s = shared.clone();
            workers.push(tokio::spawn(async move {
                let mut rng = SimRng::new(seed ^ (u64::from(wid) + 1).wrapping_mul(0xA24B_AED4));
                for round in 0..20usize {
                    let node = (wid + round as u32) % 3;
                    let key = key_bytes(rng.gen_range(4));
                    match rng.gen_range(5) {
                        0 => {
                            let _ = s
                                .put(node, key, val_bytes(&format!("s{wid}-{round}")), 0, true)
                                .await;
                        }
                        1 => {
                            let _ = s
                                .range(
                                    node,
                                    RangeReq { key, ..Default::default() },
                                    rng.gen_bool(1, 3),
                                )
                                .await;
                        }
                        2 => {
                            let _ = s
                                .txn(node, cas_txn(key, val_bytes("seed"), val_bytes("cas")))
                                .await;
                        }
                        3 => {
                            let _ = s.delete_range(node, key, Bytes::new(), false).await;
                        }
                        _ => {
                            let _ = s.lease_ttl(node, lease_id, false).await;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            }));
        }
        for w in workers {
            let _ = w.await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        for id in 0..3 {
            if shared.handle(id).is_some() {
                let _ = shared.lease_revoke(id, lease_id).await;
                break;
            }
        }
        wait_cluster_converged(&shared, &[0, 1, 2], Duration::from_secs(20)).await;
        let mut hashes = Vec::new();
        for id in 0..3 {
            let h = shared.handle(id).expect("node running");
            let hkv = h.hash_kv(0).await.expect("hash_kv");
            hashes.push((hkv.revision, hkv.hash));
        }
        *hashes_c.lock().unwrap() = hashes;
        *done_c.lock().unwrap() = true;
        Ok(())
    });

    let mut chaos_rng = SimRng::new(seed ^ 0xCAFE_BABE_1234_5678);
    let mut crashed: Option<u32> = None;
    let mut partitioned: Option<(u32, u32)> = None;
    let torn_kinds = [
        TornWalKind::TruncatedHeader,
        TornWalKind::TruncatedPayload,
        TornWalKind::ZeroedSector,
        TornWalKind::CorruptTailCrc,
        TornWalKind::CutLastRecord,
    ];

    let mut ticks = 0usize;
    while !cluster.sim.step()? {
        ticks += 1;
        if ticks == 35 || ticks == 110 {
            let a = chaos_rng.gen_range(3) as u32;
            let b = (a + 1 + chaos_rng.gen_range(2) as u32) % 3;
            cluster.sim.partition(format!("n{a}"), format!("n{b}"));
            partitioned = Some((a, b));
        } else if ticks == 75 || ticks == 150 {
            if let Some((a, b)) = partitioned.take() {
                cluster.sim.repair(format!("n{a}"), format!("n{b}"));
            }
        } else if ticks == 90 {
            let victim = chaos_rng.gen_range(3) as u32;
            let kind = torn_kinds[chaos_rng.gen_range(torn_kinds.len())];
            cluster.crash_with_torn_wal(victim, kind);
            crashed = Some(victim);
        } else if ticks == 135 {
            if let Some(v) = crashed.take() {
                cluster.bounce_node(v);
            }
        } else if ticks == 180 {
            if let Some((a, b)) = partitioned.take() {
                cluster.sim.repair(format!("n{a}"), format!("n{b}"));
            }
            if let Some(v) = crashed.take() {
                cluster.bounce_node(v);
            }
        }
    }
    assert!(*done.lock().unwrap(), "[turmoil_seed = 0x{seed:016x}] workload did not complete");

    let history = cluster.shared.snapshot_history();
    if let Err(err) = check_linearizability(&history, CheckerConfig::strict()) {
        panic!("[turmoil_seed = 0x{seed:016x}] linearizability violation: {err}");
    }

    let final_hashes = final_hashes_arc.lock().unwrap().clone();
    let summary: Vec<(usize, u32, u64, u64, bool)> = history
        .iter()
        .map(|e| {
            (
                e.id,
                e.node_id,
                e.invoke_ns >> 20,
                e.ret_ns >> 20,
                !matches!(e.outcome, KvOutcome::Indeterminate),
            )
        })
        .collect();
    Ok((final_hashes, summary))
}

#[test]
fn seeded_chaos_linearizability_and_determinism() -> turmoil::Result {
    let seeds = [
        0x5EED_0001u64,
        0x5EED_0002,
        0x5EED_0003,
        0x5EED_0004,
        0x5EED_0005,
        0x5EED_0006,
        0x5EED_0007,
        0x5EED_0008,
    ];
    let first = run_chaos_seed(seeds[0])?;
    let replay = run_chaos_seed(seeds[0])?;
    if first != replay {
        for (a, b) in first.1.iter().zip(&replay.1) {
            if a != b {
                eprintln!("DIFF first={a:?} replay={b:?}");
            }
        }
    }
    assert_eq!(first, replay, "same turmoil seed must reproduce bit-for-bit identically");

    for &seed in &seeds[1..] {
        let _ = run_chaos_seed(seed)?;
    }
    Ok(())
}

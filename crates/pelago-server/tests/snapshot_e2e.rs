//! WAL crash-recovery, peer snapshot transfer, and multi-commit catch-up e2e tests.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use common::{TestCluster, pick_free_port};
use pelago_node::restore_bootstrap_snapshot;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_restart_recovery_with_wal_and_snapshot() {
    let mut cluster = TestCluster::start([0x43; 16], 3, 4).await;
    let mut c0 = cluster.client(0).await;

    let lease_id = c0.lease_grant(60).await.unwrap().id;
    for i in 0..8 {
        c0.put(format!("/item/{i:02}"), format!("val-{i}"), if i == 0 { lease_id } else { 0 })
            .await
            .unwrap();
    }

    cluster.stop_member(2).await;
    for i in 8..14 {
        c0.put(format!("/item/{i:02}"), format!("val-{i}"), 0).await.unwrap();
    }

    cluster.start_member(2, |_| {}).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut c2 = cluster.client(2).await;
    let all = c2.get_prefix(b"/item/").await.unwrap();
    assert_eq!(all.kvs.len(), 14);
    assert_eq!(all.kvs[0].lease, lease_id);
    assert_eq!(all.kvs[13].value.as_ref(), b"val-13");

    let ttl = c2.lease_ttl(lease_id, true).await.unwrap();
    assert_eq!(ttl.keys, vec![Bytes::from_static(b"/item/00")]);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_snapshot_transfer_and_concurrent_burst_snapshot_restart() {
    let mut cluster = TestCluster::start([0x43; 16], 3, 3).await;
    let mut c0 = cluster.client(0).await;

    cluster.stop_member(1).await;
    for i in 0..8 {
        c0.put(format!("/catchup/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }
    cluster.start_member(1, |_| {}).await;
    let mut c1 = cluster.client(1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(r) = c1.get_prefix(b"/catchup/").await
            && r.kvs.len() == 8
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 1 failed initial catch-up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(cluster.dirs[&1].path().join("snapshot.bin").exists());
    cluster.stop_member(1).await;
    cluster.start_member(1, |_| {}).await;
    let mut c1_re = cluster.client(1).await;
    assert_eq!(c1_re.get_prefix(b"/catchup/").await.unwrap().kvs.len(), 8);

    cluster.stop_member(2).await;
    cluster.dirs.insert(2, tempfile::tempdir().expect("fresh tempdir for lagging node"));
    for i in 8..18 {
        c0.put(format!("/catchup/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(cluster.dirs[&0].path().join("snapshot.bin").exists());

    cluster.start_member(2, |_| {}).await;
    c0.put(b"/catchup/18", b"v-18", 0).await.unwrap();

    let mut c2 = cluster.client(2).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = c2.get_prefix(b"/catchup/").await
            && resp.kvs.len() == 19
            && cluster.dirs[&2].path().join("snapshot.bin").exists()
        {
            assert_eq!(resp.kvs[0].value.as_ref(), b"v-0");
            assert_eq!(resp.kvs[18].value.as_ref(), b"v-18");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "lagging node 2 failed to catch up via peer snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    cluster.stop_member(2).await;
    cluster.start_member(2, |_| {}).await;
    let mut c2_re = cluster.client(2).await;
    assert_eq!(c2_re.get_prefix(b"/catchup/").await.unwrap().kvs.len(), 19);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_commit_catchup_snapshot_is_restartable() {
    let mut cluster = TestCluster::start([0x43; 16], 3, 1000).await;
    let mut c0 = cluster.client(0).await;

    cluster.stop_member(1).await;
    for i in 0..8 {
        c0.put(format!("/burst/{i:02}"), format!("v-{i}"), 0).await.unwrap();
    }

    cluster.opts.snapshot_every = 3;
    cluster.start_member(1, |_| {}).await;
    let mut c1 = cluster.client(1).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(r) = c1.get_prefix(b"/burst/").await
            && r.kvs.len() == 8
            && cluster.dirs[&1].path().join("snapshot.bin").exists()
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 1 failed to catch up & snapshot");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cluster.stop_member(1).await;
    cluster.start_member(1, |_| {}).await;
    let mut c1_re = cluster.client(1).await;
    assert_eq!(c1_re.get_prefix(b"/burst/").await.unwrap().kvs.len(), 8);

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_bootstrap_snapshot_seeds_fresh_cluster_and_survives_writes() {
    let cluster = TestCluster::start([0x43; 16], 3, 1000).await;
    let mut c0 = cluster.client(0).await;

    let lease = c0.lease_grant(60).await.unwrap().id;
    c0.put(b"/restore/alpha", b"v1", 0).await.unwrap();
    c0.put(b"/restore/leased", b"v2", lease).await.unwrap();
    let snap_bytes = c0.snapshot().await.unwrap();
    let saved_rev = c0.get(b"/restore/alpha").await.unwrap().header.unwrap().revision;
    cluster.shutdown().await;

    let mut fresh_dirs = HashMap::new();
    let mut peer_addrs = HashMap::new();
    for id in 0..3u32 {
        let dir = tempfile::tempdir().expect("tempdir");
        let rev = restore_bootstrap_snapshot(&snap_bytes, dir.path(), false).unwrap();
        assert_eq!(rev, saved_rev);
        // Existing bootstrap.snap must not be overwritten unless force=true.
        assert!(restore_bootstrap_snapshot(&snap_bytes, dir.path(), false).is_err());
        assert_eq!(restore_bootstrap_snapshot(&snap_bytes, dir.path(), true).unwrap(), saved_rev);
        fresh_dirs.insert(id, dir);
        peer_addrs.insert(id, pick_free_port());
    }

    let mut restored = TestCluster::start_from_dirs([0x44; 16], peer_addrs, fresh_dirs, 1000).await;

    let mut rc1 = restored.client(1).await;
    let g1 = rc1.get(b"/restore/alpha").await.unwrap();
    assert_eq!(g1.kvs[0].value.as_ref(), b"v1");
    assert_eq!(rc1.get(b"/restore/leased").await.unwrap().kvs[0].value.as_ref(), b"v2");

    // Writes on top of bootstrap.snap persist to WAL and survive node restart before compaction.
    rc1.put(b"/restore/beta", b"v3", 0).await.unwrap();
    restored.stop_member(2).await;
    restored.start_member(2, |_| {}).await;
    let mut rc2 = restored.client(2).await;
    assert_eq!(rc2.get(b"/restore/alpha").await.unwrap().kvs[0].value.as_ref(), b"v1");
    assert_eq!(rc2.get(b"/restore/beta").await.unwrap().kvs[0].value.as_ref(), b"v3");

    restored.shutdown().await;
}

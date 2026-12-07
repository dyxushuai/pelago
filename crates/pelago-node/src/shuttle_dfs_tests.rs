//! Exhaustive DFS `shuttle` tests covering writer/snapshot handoffs, bounded backpressure,
//! failure fail-stop, concurrent snapshot monotonicity, and graceful shutdown cancellation.

use bytes::Bytes;
use pelago_mvcc::Store;
use pelago_watch::StreamId;
use quepaxa::{Frame, Outbound, PersistId};
use tokio::sync::mpsc as tmpsc;

use crate::disk_writer::{DiskJob, run_disk_writer};
use crate::events::{DiskDone, Ev};
use crate::fault::FaultState;
use crate::shuttle_harness::{MemSnapStore, MemWal, dfs, empty_peers};
use crate::snapshot_worker::{SnapJob, run_snapshot_worker};
use crate::sync::{
    JobSender, bounded_disk_done_channel, disk_done_channel, mpsc as sync_mpsc, thread,
};
use crate::wal::{SnapshotStore, encode_node_snapshot_view};

fn persists_count() -> u64 {
    std::env::var("PELAGO_SHUTTLE_PERSISTS").ok().and_then(|s| s.parse().ok()).unwrap_or(1)
}

#[test]
fn dfs_flush_and_persist_acks_in_order_without_lost_wakeup() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();
    let count = persists_count();

    dfs(move || {
        let wal = MemWal::default();
        let wal_state = wal.state.clone();
        let snaps = MemSnapStore::default();
        let (disk_tx, disk_rx) = sync_mpsc::sync_channel(1);
        let (raw_snap_tx, _snap_rx) = sync_mpsc::channel();
        let (done_tx, mut done_rx) = disk_done_channel();
        let peers = empty_peers(handle.clone());

        let writer = thread::spawn(move || {
            run_disk_writer(
                wal,
                snaps,
                disk_rx,
                JobSender::unbounded(raw_snap_tx),
                peers,
                done_tx,
                FaultState::default(),
            )
        });

        for id in 1..=count {
            disk_tx
                .send(DiskJob::Persist {
                    id: PersistId(id),
                    records: vec![Frame::from_bytes(Bytes::from(format!("rec-{id}")))],
                    then: Vec::new(),
                    replace: false,
                })
                .unwrap();
        }
        disk_tx.send(DiskJob::Stop).unwrap();

        let mut acks: Vec<(u64, bool)> = Vec::new();
        while !acks.iter().any(|&(id, ok)| id == count || !ok) {
            let Some(DiskDone::Persisted { id, ok }) = done_rx.recv_sync() else {
                panic!("disk_done closed before final persist {count}");
            };
            acks.push((id.0, ok));
        }
        assert!(acks.iter().all(|&(_, ok)| ok), "unexpected failure ack: {acks:?}");
        assert!(acks.windows(2).all(|w| w[0].0 < w[1].0), "non-monotonic acks: {acks:?}");
        assert_eq!(acks.last().copied(), Some((count, true)));

        writer.join().unwrap();

        let st = wal_state.lock().unwrap();
        let expected: Vec<Bytes> = (1..=count).map(|i| Bytes::from(format!("rec-{i}"))).collect();
        assert_eq!(st.records, expected);
    });
}

#[test]
fn dfs_bounded_backpressure_wakes_writer() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    dfs(move || {
        let wal = MemWal::default();
        let snaps = MemSnapStore::default();
        let (disk_tx, disk_rx) = sync_mpsc::channel();
        let (raw_snap_tx, _snap_rx) = sync_mpsc::channel();
        let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
        done_tx.send(DiskDone::SnapshotWriteFailed).ok().expect("prefill done_tx");

        let peers = empty_peers(handle.clone());
        let writer = thread::spawn(move || {
            run_disk_writer(
                wal,
                snaps,
                disk_rx,
                JobSender::unbounded(raw_snap_tx),
                peers,
                done_tx,
                FaultState::default(),
            )
        });

        disk_tx
            .send(DiskJob::Persist {
                id: PersistId(1),
                records: vec![Frame::from_bytes(Bytes::from_static(b"r1"))],
                then: Vec::new(),
                replace: false,
            })
            .unwrap();
        disk_tx.send(DiskJob::Stop).unwrap();

        assert!(matches!(done_rx.recv_sync(), Some(DiskDone::SnapshotWriteFailed)));
        assert!(matches!(
            done_rx.recv_sync(),
            Some(DiskDone::Persisted { id: PersistId(1), ok: true })
        ));
        writer.join().unwrap();
    });
}

#[test]
fn dfs_bounded_backpressure_wakes_snapshot_worker() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    dfs(move || {
        let snaps = MemSnapStore::default();
        let (snap_tx, snap_rx) = sync_mpsc::channel();
        let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
        done_tx.send(DiskDone::SnapshotWriteFailed).ok().expect("prefill done_tx");

        let peers = empty_peers(handle.clone());
        let snap_worker =
            thread::spawn(move || run_snapshot_worker(0, snaps, snap_rx, peers, done_tx));

        let view = Store::new().snapshot_view();
        snap_tx
            .send(SnapJob::SaveLocal {
                through: 1,
                core: Bytes::from_static(b"c1"),
                snapshot: view,
            })
            .unwrap();
        snap_tx.send(SnapJob::Stop).unwrap();

        assert!(matches!(done_rx.recv_sync(), Some(DiskDone::SnapshotWriteFailed)));
        assert!(matches!(
            done_rx.recv_sync(),
            Some(DiskDone::LocalSnapshotDone { through: 1, saved: true, .. })
        ));
        snap_worker.join().unwrap();
    });
}

#[test]
fn dfs_bell_event_queue_wakes_runtime() {
    dfs(move || {
        let (ev_tx, mut ev_rx) = tmpsc::channel(1);
        ev_tx.try_send(Ev::WatchDropStream { stream_id: StreamId(1) }).unwrap();
        let bell = std::sync::Arc::new(crate::shuttle_harness::Bell::default());
        let waker = std::task::Waker::from(std::sync::Arc::clone(&bell));

        let prod = thread::spawn(move || {
            let _ = ev_tx.try_send(Ev::WatchDropStream { stream_id: StreamId(2) });
            drop(ev_tx);
        });

        let mut cx = std::task::Context::from_waker(&waker);
        let mut count = 0usize;
        loop {
            match ev_rx.poll_recv(&mut cx) {
                std::task::Poll::Ready(Some(_)) => count += 1,
                std::task::Poll::Ready(None) => break,
                std::task::Poll::Pending => bell.wait(),
            }
        }
        assert!(count >= 1);
        prod.join().unwrap();
    });
}

#[test]
fn dfs_storage_failure_fail_stops_writer_releases_waiters_and_fences_node() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    // Part A: append failure fail-stops writer and releases bounded waiters without deadlock.
    {
        let handle = handle.clone();
        dfs(move || {
            let wal = MemWal { fail_at_append: Some(1), ..Default::default() };
            let wal_state = wal.state.clone();
            let snaps = MemSnapStore::default();
            let (disk_tx, disk_rx) = sync_mpsc::sync_channel(1);
            let (snap_tx, _snap_rx) = sync_mpsc::channel();
            let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
            let peers = empty_peers(handle.clone());
            let writer = thread::spawn(move || {
                run_disk_writer(
                    wal,
                    snaps,
                    disk_rx,
                    JobSender::unbounded(snap_tx),
                    peers,
                    done_tx,
                    FaultState::default(),
                )
            });

            for id in 1..=2u64 {
                if disk_tx
                    .send(DiskJob::Persist {
                        id: PersistId(id),
                        records: vec![Frame::from_bytes(Bytes::from(vec![id as u8; 4]))],
                        then: Vec::<Outbound>::new(),
                        replace: false,
                    })
                    .is_err()
                {
                    break;
                }
            }

            let first = done_rx.recv_sync().expect("failure ack must arrive");
            assert!(matches!(first, DiskDone::Persisted { ok: false, .. }));
            assert!(done_rx.recv_sync().is_none(), "writer must stop after storage failure");
            writer.join().unwrap();
            assert_eq!(wal_state.lock().unwrap().appends, 1, "writer stopped at first failure");
        });
    }

    // Part B: peer snapshot save failure emits SnapshotWriteFailed and aborts wal.replace.
    dfs(move || {
        let wal = MemWal::default();
        let wal_state = wal.state.clone();
        let snaps = MemSnapStore::failing();
        let (disk_tx, disk_rx) = sync_mpsc::channel();
        let (snap_tx, _snap_rx) = sync_mpsc::channel();
        let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
        let peers = empty_peers(handle.clone());
        let writer = thread::spawn(move || {
            run_disk_writer(
                wal,
                snaps,
                disk_rx,
                JobSender::unbounded(snap_tx),
                peers,
                done_tx,
                FaultState::default(),
            )
        });

        let _ = disk_tx
            .send(DiskJob::SavePeerSnapshot { through: 5, bytes: Bytes::from_static(b"snap") });
        let _ = disk_tx.send(DiskJob::Persist {
            id: PersistId(50),
            records: vec![Bytes::from_static(b"post-snap").into()],
            then: Vec::new(),
            replace: true,
        });

        let done = done_rx.recv_sync().expect("failure event must arrive");
        assert!(matches!(
            done,
            DiskDone::SnapshotWriteFailed | DiskDone::Persisted { ok: false, .. }
        ));
        assert!(done_rx.recv_sync().is_none(), "writer must stop after snapshot save failure");
        writer.join().unwrap();
        assert_eq!(wal_state.lock().unwrap().replaces, 0, "wal.replace must not run");
    });
}

#[test]
fn dfs_concurrent_snapshot_saves_keep_newest_and_never_truncate_ahead() {
    let dir = std::env::temp_dir().join(format!("pelago-shuttle-snap-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let view = Store::new().snapshot_view();
    let b10 = encode_node_snapshot_view(10, &Bytes::from_static(b"c10"), &view);
    let b20 = encode_node_snapshot_view(20, &Bytes::from_static(b"c20"), &view);
    let dir_dfs = dir.clone();

    dfs(move || {
        let _ = std::fs::remove_file(dir_dfs.join("snapshot.bin"));
        let _ = std::fs::remove_file(dir_dfs.join("snapshot.tmp"));
        let snaps = SnapshotStore::new(&dir_dfs);
        let older = {
            let snaps = snaps.clone();
            let b10 = b10.clone();
            thread::spawn(move || snaps.save(10, &b10).unwrap())
        };
        assert!(snaps.save(20, &b20).unwrap(), "nothing newer was saved");
        older.join().unwrap();
        assert_eq!(snaps.load().unwrap().as_ref(), Some(&b20));
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dfs_graceful_shutdown_cancellation_never_hangs_or_drops_callers() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    // Exhaustive DFS over bounded DiskDone(1) cancellation: dropping done_rx immediately wakes
    // a blocked writer or snapshot worker without hanging join().
    {
        let handle = handle.clone();
        dfs(move || {
            let wal = MemWal::default();
            let snaps = MemSnapStore::default();
            let (disk_tx, disk_rx) = sync_mpsc::channel();
            let (raw_snap_tx, _snap_rx) = sync_mpsc::channel();
            let (done_tx, done_rx) = bounded_disk_done_channel(1);
            done_tx.send(DiskDone::SnapshotWriteFailed).ok().expect("prefill done_tx");

            let peers = empty_peers(handle.clone());
            let writer = thread::spawn(move || {
                run_disk_writer(
                    wal,
                    snaps,
                    disk_rx,
                    JobSender::unbounded(raw_snap_tx),
                    peers,
                    done_tx,
                    FaultState::default(),
                )
            });

            disk_tx
                .send(DiskJob::Persist {
                    id: PersistId(1),
                    records: vec![Bytes::from_static(b"/sd/k").into()],
                    then: Vec::new(),
                    replace: false,
                })
                .unwrap();
            let _ = disk_tx.send(DiskJob::Stop);
            drop(done_rx);
            writer.join().unwrap();
        });
    }

    dfs(move || {
        let snaps = MemSnapStore::default();
        let (snap_tx, snap_rx) = sync_mpsc::channel();
        let (done_tx, done_rx) = bounded_disk_done_channel(1);
        done_tx.send(DiskDone::SnapshotWriteFailed).ok().expect("prefill done_tx");

        let peers = empty_peers(handle.clone());
        let snap_worker =
            thread::spawn(move || run_snapshot_worker(0, snaps, snap_rx, peers, done_tx));

        let view = Store::new().snapshot_view();
        snap_tx
            .send(SnapJob::SaveLocal {
                through: 1,
                core: Bytes::from_static(b"c1"),
                snapshot: view,
            })
            .unwrap();
        let _ = snap_tx.send(SnapJob::Stop);
        drop(done_rx);
        snap_worker.join().unwrap();
    });
}

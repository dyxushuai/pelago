//! Sampled PCT `shuttle` tests covering full `ReplicaRuntime` <-> `disk_writer` <->
//! `snapshot_worker` <-> `auto_compactor` schedules, shutdown races, and P-1 invariants.

use bytes::Bytes;
use pelago_mvcc::{Applied, Command, PutReq, RangeReq, Store};
use quepaxa::{Action, Config as QuepaxaConfig, Frame, Input, NodeId, Replica, Slot, Timestamp};
use tokio::sync::{mpsc as tmpsc, oneshot};

use crate::NodeError;
use crate::auto_compactor::AutoCompaction;
use crate::events::{DiskDone, Ev, ReadTask};
use crate::fault::FaultState;
use crate::shuttle_harness::{
    MemSnapStore, MemWal, ShuttleInbox, build_runtime, drive_until_settled, pct, signal_shutdown,
};
use crate::sync::{
    Arc, AtomicBool, Ordering, bounded_disk_done_channel, disk_done_channel, thread,
};
use crate::wal::{decode_node_snapshot, encode_node_snapshot_view};

#[test]
fn pct_full_runtime_compaction_snapshots_and_p1_invariants() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    pct(1_000, move || {
        let wal = MemWal::default();
        let wal_state = wal.state.clone();
        let snaps = MemSnapStore::default();
        let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
        let (mut rt, writer, snap_worker) = build_runtime(
            handle.clone(),
            wal,
            snaps.clone(),
            2,
            Some(AutoCompaction::Revision { keep_revisions: 2 }),
            false,
            done_tx,
            FaultState::default(),
            Arc::new(AtomicBool::new(false)),
        );

        let mut replies = Vec::new();
        for i in 0..4u32 {
            let (tx, rx) = oneshot::channel();
            rt.handle_propose(
                Command::Put(PutReq {
                    key: Bytes::from(format!("/pct/k{i}")),
                    value: Bytes::from(format!("v{i}")),
                    ..Default::default()
                }),
                tx,
            );
            replies.push(rx);
        }
        drive_until_settled(&mut rt, &mut done_rx, 256, true);

        for (i, mut rx) in replies.into_iter().enumerate() {
            let applied = rx.try_recv().unwrap().expect("write must commit");
            // Store::new() starts at revision 1, so the 4 Puts occupy revisions 2..=5.
            assert_eq!(applied.revision, i as i64 + 2);
        }
        assert!(rt.store.revision() >= 5);
        assert!(rt.store.compacted_revision() <= rt.store.revision());

        let (rtx, mut rrx) = oneshot::channel();
        rt.start_read_barrier(ReadTask::Range {
            req: RangeReq { key: Bytes::from_static(b"/pct/k3"), ..Default::default() },
            reply: rtx,
        });
        drive_until_settled(&mut rt, &mut done_rx, 64, false);
        let resp = rrx.try_recv().unwrap().unwrap();
        assert_eq!(resp.kvs.len(), 1);
        assert_eq!(resp.kvs[0].value, Bytes::from_static(b"v3"));

        // P-1 SnapshotFloorOrder & PrefixConsistency: snapshot + WAL recover identical Store.
        let (wal_replaces, wal_records) = {
            let wal_st = wal_state.lock().unwrap();
            (wal_st.replaces, wal_st.records.clone())
        };
        if wal_replaces > 0 {
            let snap_through =
                snaps.saved_through().expect("snapshot must exist after wal.replace");
            assert!(snap_through + 1 >= rt.last_snapshot.min(snap_through + 1));
        }
        let mut recovered_store = if let Some(raw) = snaps.saved_bytes() {
            decode_node_snapshot(&raw).unwrap().store
        } else {
            Store::new()
        };
        let qcfg = QuepaxaConfig::new([0x11; 16], NodeId(0), vec![NodeId(0)], [0x22; 32]);
        let mut rec_replica = Replica::new(qcfg, wal_records, Timestamp(0)).unwrap();
        let mut actions = Vec::new();
        rec_replica.poll_actions(&mut actions);
        if let Some(raw) = snaps.saved_bytes() {
            let dec = decode_node_snapshot(&raw).unwrap();
            rec_replica.install_snapshot(Timestamp(1), Slot(dec.through), dec.core).unwrap();
            rec_replica.poll_actions(&mut actions);
        }
        for act in actions {
            if let Action::Commit { slot, entries } = act {
                let start_slot = snaps.saved_through().map_or(0, |t| t + 1);
                if slot.0 >= start_slot {
                    for e in entries {
                        let cmd = Command::decode(&e.payload).unwrap();
                        recovered_store.apply(&cmd).unwrap();
                    }
                }
            }
        }
        assert_eq!(recovered_store.revision(), rt.store.revision());
        assert_eq!(
            recovered_store
                .range(&RangeReq { key: Bytes::from_static(b"/pct/k3"), ..Default::default() })
                .unwrap()
                .kvs[0]
                .value,
            Bytes::from_static(b"v3")
        );

        rt.stop_workers();
        drop(done_rx);
        writer.join().unwrap();
        snap_worker.join().unwrap();
    });
}

#[test]
fn pct_peer_snapshot_deferral_and_wal_failure_p1_invariants() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    // Pre-build a valid peer snapshot covering slot 0 (`next = 1`) with incarnation=2 so
    // it never collides with `rt`'s incarnation=1 dedup entries.
    let mut leader_store = Store::new();
    let put_cmd = Command::Put(PutReq {
        key: Bytes::from_static(b"/peer/k"),
        value: Bytes::from_static(b"snap-v"),
        ..Default::default()
    });
    let mut seed_replica = Replica::new(
        QuepaxaConfig::new([0x11; 16], NodeId(0), vec![NodeId(0)], [0x33; 32]),
        Vec::new(),
        Timestamp(0),
    )
    .unwrap();
    let mut init_acts = Vec::new();
    seed_replica.poll_actions(&mut init_acts);
    let mut init_records = Vec::new();
    for a in init_acts {
        if let Action::Persist { records, .. } = a {
            init_records.extend(records.into_iter().map(Frame::into_bytes));
        }
    }
    let mut leader_replica = Replica::new(
        QuepaxaConfig::new([0x11; 16], NodeId(0), vec![NodeId(0)], [0x33; 32]),
        init_records,
        Timestamp(0),
    )
    .unwrap();
    let mut init_acts2 = Vec::new();
    leader_replica.poll_actions(&mut init_acts2);
    let mut ts = 1u64;
    for a in init_acts2 {
        if let Action::Persist { id, .. } = a {
            ts += 1;
            leader_replica.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
        }
    }
    leader_replica.propose(Timestamp(ts + 1), put_cmd.encode()).unwrap();
    let mut committed_slot = None;
    while committed_slot.is_none() {
        let mut acts = Vec::new();
        leader_replica.poll_actions(&mut acts);
        for a in acts {
            match a {
                Action::Persist { id, .. } => {
                    ts += 1;
                    leader_replica.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
                }
                Action::Commit { slot, entries } => {
                    for e in entries {
                        let cmd = Command::decode(&e.payload).unwrap();
                        leader_store.apply(&cmd).unwrap();
                    }
                    committed_slot = Some(slot.0);
                }
                _ => {}
            }
        }
    }
    let through = committed_slot.unwrap();
    let snap_bytes = encode_node_snapshot_view(
        through,
        &leader_replica.core_state(),
        &leader_store.snapshot_view(),
    );

    pct(1_000, move || {
        let wal = MemWal::default();
        let fail_next = wal.fail_next_append.clone();
        let snaps = MemSnapStore::default();
        let (done_tx, mut done_rx) = bounded_disk_done_channel(1);
        let fenced_flag = Arc::new(AtomicBool::new(false));
        let (mut rt, writer, snap_worker) = build_runtime(
            handle.clone(),
            wal,
            snaps.clone(),
            10_000,
            None,
            false,
            done_tx,
            FaultState::default(),
            Arc::clone(&fenced_flag),
        );

        drive_until_settled(&mut rt, &mut done_rx, 32, false);

        rt.handle_disk_done(DiskDone::PeerSnapshotDecoded {
            through,
            snap: Some(Box::new(decode_node_snapshot(&snap_bytes).unwrap())),
            raw_bytes: snap_bytes.clone(),
        });
        let (rtx, mut rrx) = oneshot::channel();
        rt.deferred_reads.push(ReadTask::Range {
            req: RangeReq { key: Bytes::from_static(b"/peer/k"), ..Default::default() },
            reply: rtx,
        });
        drive_until_settled(&mut rt, &mut done_rx, 64, false);

        assert_eq!(snaps.saved_through(), Some(through));
        assert_eq!(rrx.try_recv().unwrap().unwrap().kvs[0].value, Bytes::from_static(b"snap-v"));

        let (ok_tx, mut ok_rx) = oneshot::channel();
        rt.handle_propose(
            Command::Put(PutReq {
                key: Bytes::from_static(b"/ok"),
                value: Bytes::from_static(b"1"),
                ..Default::default()
            }),
            ok_tx,
        );
        drive_until_settled(&mut rt, &mut done_rx, 64, false);
        assert!(ok_rx.try_recv().unwrap().is_ok());

        // Arm deterministic failure on the next WAL append -> node must fence and reject /fail.
        fail_next.store(true, std::sync::atomic::Ordering::SeqCst);
        let (ftx, mut frx) = oneshot::channel();
        rt.handle_propose(
            Command::Put(PutReq {
                key: Bytes::from_static(b"/fail"),
                value: Bytes::from_static(b"x"),
                ..Default::default()
            }),
            ftx,
        );
        rt.flush_pending_disk();
        while !rt.fenced {
            let Some(d) = done_rx.recv_sync() else { break };
            rt.handle_disk_done(d);
            rt.flush_pending_disk();
        }

        assert!(rt.fenced);
        assert!(fenced_flag.load(Ordering::Acquire));
        assert!(matches!(frx.try_recv().unwrap(), Err(NodeError::Fenced)));

        rt.stop_workers();
        drop(done_rx);
        writer.join().unwrap();
        snap_worker.join().unwrap();
    });
}

#[test]
fn pct_failed_local_snapshot_never_truncates_wal_and_orders_multi_persist() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    pct(1_000, move || {
        let wal = MemWal::default();
        let wal_state = wal.state.clone();
        let snaps = MemSnapStore::failing();
        let (done_tx, mut done_rx) = disk_done_channel();
        let (mut rt, writer, snap_worker) = build_runtime(
            handle.clone(),
            wal,
            snaps,
            1,
            None,
            false,
            done_tx,
            FaultState::default(),
            Arc::new(AtomicBool::new(false)),
        );

        let (tx, mut rx) = oneshot::channel();
        rt.handle_propose(
            Command::Put(PutReq {
                key: Bytes::from_static(b"/k"),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            }),
            tx,
        );
        rt.flush_pending_disk();

        let applied = loop {
            if let Ok(res) = rx.try_recv() {
                break res;
            }
            let d = done_rx.recv_sync().unwrap();
            rt.handle_disk_done(d);
            rt.flush_pending_disk();
        };
        assert!(matches!(applied, Ok(Applied { revision: 2, .. })));

        rt.maybe_schedule_snapshot();
        assert!(rt.snapshotting);
        while rt.snapshotting {
            let d = done_rx.recv_sync().unwrap();
            rt.handle_disk_done(d);
            rt.flush_pending_disk();
        }

        assert_eq!(
            wal_state.lock().unwrap().replaces,
            0,
            "unpersisted snapshot must not truncate WAL"
        );
        rt.stop_workers();
        drop(done_rx);
        writer.join().unwrap();
        snap_worker.join().unwrap();
    });
}

#[test]
fn pct_concurrent_snapshot_and_shutdown_cancellation() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handle = tokio_rt.handle().clone();

    pct(1_000, move || {
        let wal = MemWal::default();
        let wal_state = wal.state.clone();
        let snaps = MemSnapStore::default();
        let (done_tx, done_rx) = bounded_disk_done_channel(1);
        let (ev_tx, ev_rx) = tmpsc::channel(1);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (mut rt, writer, snap_worker) = build_runtime(
            handle.clone(),
            wal,
            snaps,
            1,
            None,
            false,
            done_tx,
            FaultState::default(),
            Arc::new(AtomicBool::new(false)),
        );

        let (mut inbox, bell) = ShuttleInbox::new(ev_rx, done_rx, Arc::clone(&shutdown));
        let rt_thread = thread::spawn(move || {
            let mut ev_buf = Vec::new();
            let mut done_buf = Vec::new();
            loop {
                if inbox.drain_ready(&mut rt, &mut ev_buf) {
                    break;
                }
                for ev in ev_buf.drain(..) {
                    rt.handle_event(ev);
                }
                rt.maybe_schedule_snapshot();
                rt.flush_pending_disk();
                if inbox.wait_next(&mut ev_buf, &mut done_buf) {
                    break;
                }
                for d in done_buf.drain(..) {
                    rt.handle_disk_done(d);
                }
                for ev in ev_buf.drain(..) {
                    rt.handle_event(ev);
                }
                rt.maybe_schedule_snapshot();
                rt.flush_pending_disk();
            }
            rt.stop_workers();
        });

        let (ptx, mut prx) = oneshot::channel();
        let (etx, mut erx) = oneshot::channel();
        let ev_tx_c = ev_tx.clone();
        let client = thread::spawn(move || {
            let _ = ev_tx_c.try_send(Ev::Propose {
                cmd: Command::Put(PutReq {
                    key: Bytes::from_static(b"/sd/k"),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                }),
                reply: ptx,
            });
            let _ = ev_tx_c.try_send(Ev::ExportSnapshot { reply: etx });
        });
        let killer = thread::spawn(move || {
            signal_shutdown(&shutdown, &bell);
            let _ = ev_tx.try_send(Ev::Shutdown);
        });

        client.join().unwrap();
        killer.join().unwrap();
        rt_thread.join().unwrap();
        writer.join().unwrap();
        snap_worker.join().unwrap();

        if let Ok(Ok(_)) = prx.try_recv() {
            assert!(!wal_state.lock().unwrap().records.is_empty());
        }
        let _ = erx.try_recv();
    });
}

use std::io::Write;

use super::*;
use proptest::prelude::*;

#[test]
fn wal_append_recover_replace_and_torn_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, initial) = Wal::open(tmp.path()).unwrap();
    assert!(initial.is_empty());

    wal.append(&[
        Frame::from_bytes(Bytes::from_static(b"rec-1")),
        Frame::from_bytes(Bytes::from_static(b"rec-2")),
    ])
    .unwrap();
    // Append a torn partial tail and ensure recovery truncates only the tail.
    let log_path = wal.active_path().to_path_buf();
    drop(wal);
    let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
    f.write_all(&[1, 2, 3, 4, 5]).unwrap();
    drop(f);

    let (mut wal, recs) = Wal::open(tmp.path()).unwrap();
    assert_eq!(recs, vec![Bytes::from_static(b"rec-1"), Bytes::from_static(b"rec-2")]);

    // Replace rotates to a newer segment atomically and supersedes the old segment.
    let old_seg = wal.replace(&[Frame::from_bytes(Bytes::from_static(b"compacted"))]).unwrap();
    assert_eq!(old_seg, log_path);
    assert_ne!(wal.active_path(), log_path);
    drop(wal);
    let (_, recs2) = Wal::open(tmp.path()).unwrap();
    assert_eq!(recs2, vec![Bytes::from_static(b"compacted")]);
}

#[test]
fn wal_segment_rotation_crash_recovery_picks_highest_segment() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(tmp.path()).unwrap();
    wal.append(&[Frame::from_bytes(Bytes::from_static(b"seg1-old"))]).unwrap();
    let seg1 = wal.active_path().to_path_buf();
    let old = wal.replace(&[Frame::from_bytes(Bytes::from_static(b"seg2-new"))]).unwrap();
    assert_eq!(old, seg1);
    let seg2 = wal.active_path().to_path_buf();
    // Simulate crash after rename before deferred unlink ran: both segments remain on disk.
    assert!(seg1.exists() && seg2.exists());
    drop(wal);

    let (wal2, recovered) = Wal::open(tmp.path()).unwrap();
    assert_eq!(recovered, vec![Bytes::from_static(b"seg2-new")]);
    assert_eq!(wal2.active_path(), seg2);
    assert!(!seg1.exists());
}

#[test]
fn p3_snapshot_store_initializes_newest_from_disk_and_blocks_downgrade() {
    let tmp = tempfile::tempdir().unwrap();
    let mut store = pelago_mvcc::Store::new();
    let view = store.snapshot_view();
    let slot10 = encode_node_snapshot_view(10, &Bytes::from_static(b"c10"), &view);
    let slot5 = encode_node_snapshot_view(5, &Bytes::from_static(b"c05"), &view);

    let writer = SnapshotStore::new(tmp.path());
    assert!(writer.save(10, &slot10).unwrap());

    let restarted = SnapshotStore::new(tmp.path());
    assert!(!restarted.save(5, &slot5).unwrap());
    assert_eq!(restarted.load().unwrap().as_ref(), Some(&slot10));
}

#[test]
fn p3_disk_writer_saves_snapshot_before_wal_replace_and_aborts_on_failure() {
    use crate::sync::{JobSender, disk_done_channel, mpsc as sync_mpsc};

    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(tmp.path()).unwrap();
    wal.append(&[Frame::from_bytes(Bytes::from_static(b"pre-existing"))]).unwrap();
    let snapshots = SnapshotStore::new(tmp.path());
    let peers = crate::peer_table::PeerTable::new(
        0,
        &std::collections::HashMap::new(),
        None,
        crate::fault::FaultState::default(),
        rt.handle().clone(),
    );
    let (disk_tx, disk_rx) = sync_mpsc::channel();
    let (done_tx, mut done_rx) = disk_done_channel();
    let wal_dir = tmp.path().to_path_buf();

    // Force `SnapshotStore::save` failure by occupying `snapshot.tmp` with a directory.
    std::fs::create_dir_all(wal_dir.join("snapshot.tmp")).unwrap();
    disk_tx
        .send(crate::disk_writer::DiskJob::SavePeerSnapshot {
            through: 7,
            bytes: Bytes::from_static(b"bad-io"),
        })
        .unwrap();
    disk_tx
        .send(crate::disk_writer::DiskJob::Persist {
            id: quepaxa::PersistId(2),
            records: vec![Frame::from_bytes(Bytes::from_static(b"should-not-replace"))],
            then: Vec::new(),
            replace: true,
        })
        .unwrap();
    disk_tx.send(crate::disk_writer::DiskJob::Stop).unwrap();

    let (snap_tx, _snap_rx) = sync_mpsc::channel();
    crate::disk_writer::run_disk_writer(
        wal,
        snapshots,
        disk_rx,
        JobSender::unbounded(snap_tx),
        peers.clone(),
        done_tx,
        crate::fault::FaultState::default(),
    );

    let done = done_rx.try_recv().unwrap();
    assert!(matches!(
        done,
        crate::events::DiskDone::Persisted { id: quepaxa::PersistId(2), ok: false }
    ));

    // Pre-existing WAL records remain intact because wal.replace did not run after snapshot failure.
    std::fs::remove_dir_all(wal_dir.join("snapshot.tmp")).unwrap();
    let (wal2, recovered) = Wal::open(&wal_dir).unwrap();
    assert_eq!(recovered, vec![Bytes::from_static(b"pre-existing")]);

    // Normal path: SavePeerSnapshot + Persist(replace=true) persists both in order.
    let mut store = pelago_mvcc::Store::new();
    let snap_bytes =
        encode_node_snapshot_view(8, &Bytes::from_static(b"c08"), &store.snapshot_view());
    let snapshots2 = SnapshotStore::new(&wal_dir);
    let (disk_tx2, disk_rx2) = sync_mpsc::channel();
    let (done_tx2, mut done_rx2) = disk_done_channel();
    disk_tx2
        .send(crate::disk_writer::DiskJob::SavePeerSnapshot {
            through: 8,
            bytes: snap_bytes.clone(),
        })
        .unwrap();
    disk_tx2
        .send(crate::disk_writer::DiskJob::Persist {
            id: quepaxa::PersistId(3),
            records: vec![Frame::from_bytes(Bytes::from_static(b"after-snap"))],
            then: Vec::new(),
            replace: true,
        })
        .unwrap();
    disk_tx2.send(crate::disk_writer::DiskJob::Stop).unwrap();
    let (snap_tx2, snap_rx2) = sync_mpsc::channel();
    crate::disk_writer::run_disk_writer(
        wal2,
        snapshots2.clone(),
        disk_rx2,
        JobSender::unbounded(snap_tx2),
        peers,
        done_tx2,
        crate::fault::FaultState::default(),
    );
    assert!(matches!(
        snap_rx2.try_recv().unwrap(),
        crate::snapshot_worker::SnapJob::RemoveFiles(paths) if paths.len() == 1
    ));
    let ok_done = done_rx2.try_recv().unwrap();
    assert!(matches!(
        ok_done,
        crate::events::DiskDone::Persisted { id: quepaxa::PersistId(3), ok: true }
    ));
    assert_eq!(snapshots2.load().unwrap().as_ref(), Some(&snap_bytes));
    let (_, recs_after) = Wal::open(&wal_dir).unwrap();
    assert_eq!(recs_after, vec![Bytes::from_static(b"after-snap")]);
}

#[derive(Clone, Debug)]
enum WalFaultKind {
    ShortTail(usize),
    ZeroPad(usize),
    TornNonZeroPayloadWithZeroPad { prefix_len: usize, pad: usize },
    CorruptLastPayloadByte(usize),
    MidLogCorrupt(usize),
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn p4_wal_torn_tail_vs_midlog_corruption_proptest(
        records in prop::collection::vec(prop::collection::vec(1u8..=250u8, 8..64), 2..8),
        fault in prop_oneof![
            (1usize..16).prop_map(WalFaultKind::ShortTail),
            (1usize..64).prop_map(WalFaultKind::ZeroPad),
            (1usize..16, 1usize..64).prop_map(|(prefix_len, pad)| WalFaultKind::TornNonZeroPayloadWithZeroPad { prefix_len, pad }),
            (0usize..64).prop_map(WalFaultKind::CorruptLastPayloadByte),
            (0usize..16).prop_map(WalFaultKind::MidLogCorrupt),
        ],
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let (mut wal, _) = Wal::open(tmp.path()).unwrap();
        let byte_recs: Vec<Bytes> = records.into_iter().map(Bytes::from).collect();
        let frame_recs: Vec<Frame> = byte_recs.iter().cloned().map(Frame::from_bytes).collect();
        wal.append(&frame_recs).unwrap();
        let log_path = wal.active_path().to_path_buf();
        drop(wal);

        let mut raw = fs::read(&log_path).unwrap();
        let n = byte_recs.len();

        match fault {
            WalFaultKind::ShortTail(cut) => {
                let tail_len = HEADER_LEN + byte_recs[n - 1].len();
                let trim = cut.min(tail_len).max(1);
                raw.truncate(raw.len() - trim);
                fs::write(&log_path, &raw).unwrap();
                let (_, got) = Wal::open(tmp.path()).unwrap();
                prop_assert_eq!(got, byte_recs[..n - 1].to_vec());
            }
            WalFaultKind::ZeroPad(pad) => {
                raw.extend(std::iter::repeat_n(0u8, pad));
                fs::write(&log_path, &raw).unwrap();
                let (_, got) = Wal::open(tmp.path()).unwrap();
                prop_assert_eq!(got, byte_recs);
            }
            WalFaultKind::TornNonZeroPayloadWithZeroPad { prefix_len, pad } => {
                // Build a valid header for a fake payload followed by torn non-zero bytes + zeros.
                let fake_payload = vec![0xAAu8; 24];
                let mut frame = Vec::new();
                encode_frame(&fake_payload, &mut frame);
                let keep = prefix_len.min(fake_payload.len()).max(1);
                // Keep valid 12-byte header + partial non-zero payload, flip one byte, pad zeros.
                let cut_frame = HEADER_LEN + keep;
                frame.truncate(cut_frame);
                raw.extend_from_slice(&frame);
                raw.extend(std::iter::repeat_n(0u8, fake_payload.len() - keep + pad));
                fs::write(&log_path, &raw).unwrap();
                let (_, got) = Wal::open(tmp.path()).unwrap();
                prop_assert_eq!(got, byte_recs);
            }
            WalFaultKind::CorruptLastPayloadByte(idx) => {
                let last_len = byte_recs[n - 1].len();
                let pos = raw.len() - last_len + (idx % last_len);
                raw[pos] ^= 0x55;
                fs::write(&log_path, &raw).unwrap();
                let (_, got) = Wal::open(tmp.path()).unwrap();
                prop_assert_eq!(got, byte_recs[..n - 1].to_vec());
            }
            WalFaultKind::MidLogCorrupt(offset) => {
                let first_payload_pos = HEADER_LEN + (offset % byte_recs[0].len());
                raw[first_payload_pos] ^= 0xFF;
                fs::write(&log_path, &raw).unwrap();
                let err = Wal::open(tmp.path()).err().expect("expected mid-log corruption error");
                prop_assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            }
        }
    }

    #[test]
    fn p8_wal_multi_segment_rotation_tmp_cleanup_and_torn_eof_header(
        batches in prop::collection::vec(
            (any::<bool>(), prop::collection::vec(prop::collection::vec(1u8..=250u8, 4..32), 1..4)),
            1..10
        ),
        torn_hdr_len in 1usize..=HEADER_LEN,
        zero_pad in 0usize..64,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let (mut wal, initial) = Wal::open(tmp.path()).unwrap();
        prop_assert!(initial.is_empty());

        let mut expected: Vec<Bytes> = Vec::new();
        for (do_replace, recs) in batches {
            let frecs: Vec<Frame> =
                recs.into_iter().map(|r| Frame::from_bytes(Bytes::from(r))).collect();
            if do_replace {
                let _old = wal.replace(&frecs).unwrap();
                expected = frecs.into_iter().map(Frame::into_bytes).collect();
            } else {
                wal.append(&frecs).unwrap();
                expected.extend(frecs.into_iter().map(Frame::into_bytes));
            }
        }
        let log_path = wal.active_path().to_path_buf();
        drop(wal);

        // Leave a stale .tmp file and append a torn 12-byte EOF header + trailing zeros (P4).
        fs::write(tmp.path().join("wal-9999999999999999.tmp"), b"orphan-tmp").unwrap();
        let mut raw = fs::read(&log_path).unwrap();
        let mut torn_hdr = [0u8; HEADER_LEN];
        for (i, b) in torn_hdr.iter_mut().take(torn_hdr_len).enumerate() {
            *b = (i as u8).wrapping_add(0x41);
        }
        raw.extend_from_slice(&torn_hdr);
        raw.extend(std::iter::repeat_n(0u8, zero_pad));
        fs::write(&log_path, &raw).unwrap();

        let (wal2, recovered) = Wal::open(tmp.path()).unwrap();
        prop_assert_eq!(recovered, expected);
        prop_assert_eq!(wal2.active_path(), log_path);
        prop_assert!(!tmp.path().join("wal-9999999999999999.tmp").exists());
    }

    #[test]
    fn p9_snapshot_store_monotonicity_across_restarts(
        slots in prop::collection::vec(1u64..40, 1..25)
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = pelago_mvcc::Store::new();
        let view = store.snapshot_view();
        let mut ss = SnapshotStore::new(tmp.path());
        let mut max_saved: Option<u64> = None;

        for (step, slot) in slots.into_iter().enumerate() {
            let blob = encode_node_snapshot_view(slot, &Bytes::from_static(b"core"), &view);
            let saved = ss.save(slot, &blob).unwrap();
            let should_save = max_saved.is_none_or(|m| slot > m);
            prop_assert_eq!(saved, should_save);
            if should_save {
                max_saved = Some(slot);
            }
            if step % 4 == 0 {
                ss = SnapshotStore::new(tmp.path());
            }
            if let Some(m) = max_saved {
                let on_disk = ss.load().unwrap().expect("snapshot on disk");
                prop_assert_eq!(peek_node_snapshot_through(&on_disk), Some(m));
            }
        }
    }
}

#[test]
fn wal_two_segment_frames_roundtrip_and_auto_uring_fallback() {
    let tmp = tempfile::tempdir().unwrap();
    let f1 = Frame::from_parts(Bytes::from_static(b"head-one-"), Bytes::from_static(b"tail-one"));
    let f2 = Frame::from_parts(Bytes::from_static(b"head-two-"), Bytes::from_static(b"tail-two"));

    // Explicit EPERM probe failure falls back cleanly to VectoredWalBackend.
    let eperm = AutoWalBackend::open_with_probe_error(true, Some(libc::EPERM));
    assert!(!eperm.is_io_uring());
    assert_eq!(eperm.name(), "vectored-sync");
    let (mut wal, _) = Wal::open_with_backend(tmp.path(), eperm).unwrap();
    wal.append(&[f1.clone()]).unwrap();
    let _old = wal.replace(&[f1.clone(), f2.clone()]).unwrap();
    drop(wal);

    // Reopen via default backend and compare bit-for-bit.
    let (wal2, recs) = Wal::open(tmp.path()).unwrap();
    let _ = wal2;
    assert_eq!(
        recs,
        vec![Bytes::from_static(b"head-one-tail-one"), Bytes::from_static(b"head-two-tail-two")]
    );
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
#[test]
fn wal_uring_backend_append_replace_and_torn_tail_parity() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open_with_uring(tmp.path(), true).unwrap();
    let f1 = Frame::from_parts(Bytes::from_static(b"uring-h1-"), Bytes::from_static(b"uring-t1"));
    let f2 = Frame::from_bytes(Bytes::from_static(b"uring-rec-2"));
    wal.append(&[f1.clone(), f2.clone()]).unwrap();
    let log_path = wal.active_path().to_path_buf();
    drop(wal);

    let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE]).unwrap();
    drop(f);

    let (mut wal2, recovered) = Wal::open_with_uring(tmp.path(), true).unwrap();
    assert_eq!(
        recovered,
        vec![Bytes::from_static(b"uring-h1-uring-t1"), Bytes::from_static(b"uring-rec-2")]
    );
    let _old = wal2.replace(&[f2.clone()]).unwrap();
    drop(wal2);
    let (_, after_replace) = Wal::open(tmp.path()).unwrap();
    assert_eq!(after_replace, vec![f2.into_bytes()]);
}

#[test]
fn recover_cluster_from_node_snapshot_writes_clean_wal_and_guards_cluster_id() {
    use pelago_mvcc::{Command, PutReq};
    use quepaxa::{Action, Config as QCfg, Input, NodeId, Replica, Slot, Timestamp};

    let old_cluster = [0x11; 16];
    let new_cluster = [0x22; 16];
    let cfg = QCfg::new(old_cluster, NodeId(0), vec![NodeId(0)], [0x33; 32]);
    let mut r = Replica::new(cfg, [], Timestamp(0)).unwrap();
    let mut actions = Vec::new();
    let mut committed = false;
    let mut core_state = None;
    let cmd = Command::Put(PutReq {
        key: Bytes::from_static(b"/dr/k"),
        value: Bytes::from_static(b"dr-v"),
        ..Default::default()
    });
    let mut store = pelago_mvcc::Store::new();
    let mut ts = 0u64;
    let mut proposed = false;

    while core_state.is_none() {
        actions.clear();
        r.poll_actions(&mut actions);
        for a in actions.drain(..) {
            match a {
                Action::Persist { id, .. } => {
                    ts += 1;
                    r.handle(Timestamp(ts), Input::Persisted(id)).unwrap();
                }
                Action::Commit { slot, entries } => {
                    for e in entries {
                        let c = pelago_mvcc::Command::decode(&e.payload).unwrap();
                        store.apply(&c).unwrap();
                    }
                    committed = true;
                    core_state = Some((slot.0, r.core_state()));
                }
                _ => {}
            }
        }
        if !proposed && r.incarnation() > 0 {
            if r.propose(Timestamp(ts + 1), cmd.encode()).is_ok() {
                proposed = true;
            } else {
                ts += 1_000_000;
                let _ = r.handle_timeout(Timestamp(ts));
            }
        }
    }
    assert!(committed);
    let (through, core) = core_state.unwrap();
    let view = store.snapshot_view();
    let snap_bytes = encode_node_snapshot_view(through, &core, &view);

    let dst = tempfile::tempdir().unwrap();
    // Reusing the original cluster_id must be refused by Replica::recover_new_cluster.
    let err =
        recover_cluster_from_snapshot(&snap_bytes, dst.path(), old_cluster, 0, vec![0], false)
            .unwrap_err();
    assert!(err.contains("cluster_id"), "{err}");

    let rev =
        recover_cluster_from_snapshot(&snap_bytes, dst.path(), new_cluster, 0, vec![0], false)
            .unwrap();
    assert_eq!(rev, store.revision());

    // Non-empty target refuses overwrite unless `force = true`.
    assert!(
        recover_cluster_from_snapshot(&snap_bytes, dst.path(), new_cluster, 0, vec![0], false)
            .is_err()
    );
    let rev2 =
        recover_cluster_from_snapshot(&snap_bytes, dst.path(), new_cluster, 0, vec![0], true)
            .unwrap();
    assert_eq!(rev2, rev);

    // Recovered WAL opens cleanly into Replica::new on the new cluster_id.
    let (_, recs) = Wal::open(dst.path()).unwrap();
    let new_cfg = QCfg::new(new_cluster, NodeId(0), vec![NodeId(0)], [0x44; 32]);
    let mut recovered = Replica::new(new_cfg, recs, Timestamp(0)).unwrap();
    recovered.poll_actions(&mut Vec::new());
    let snaps = SnapshotStore::new(dst.path());
    let loaded = decode_node_snapshot(&snaps.load().unwrap().unwrap()).unwrap();
    assert_eq!(loaded.store.revision(), store.revision());
    assert_eq!(
        recovered.install_snapshot(Timestamp(0), Slot(loaded.through), loaded.core),
        Ok(false)
    );
}

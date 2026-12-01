use super::*;
use proptest::prelude::*;

#[test]
fn wal_append_recover_replace_and_torn_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, initial) = Wal::open(tmp.path()).unwrap();
    assert!(initial.is_empty());

    wal.append(&[Bytes::from_static(b"rec-1"), Bytes::from_static(b"rec-2")]).unwrap();
    // Append a torn partial tail and ensure recovery truncates only the tail.
    let log_path = wal.active_path().to_path_buf();
    drop(wal);
    let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
    f.write_all(&[1, 2, 3, 4, 5]).unwrap();
    drop(f);

    let (mut wal, recs) = Wal::open(tmp.path()).unwrap();
    assert_eq!(recs, vec![Bytes::from_static(b"rec-1"), Bytes::from_static(b"rec-2")]);

    // Replace rotates to a newer segment atomically and supersedes the old segment.
    let old_seg = wal.replace(&[Bytes::from_static(b"compacted")]).unwrap();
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
    wal.append(&[Bytes::from_static(b"seg1-old")]).unwrap();
    let seg1 = wal.active_path().to_path_buf();
    let old = wal.replace(&[Bytes::from_static(b"seg2-new")]).unwrap();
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
    let store = pelago_mvcc::Store::new();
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
    use std::sync::mpsc as std_mpsc;
    use tokio::sync::mpsc;

    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let (mut wal, _) = Wal::open(tmp.path()).unwrap();
    wal.append(&[Bytes::from_static(b"pre-existing")]).unwrap();
    let snapshots = SnapshotStore::new(tmp.path());
    let peers = crate::peer_table::PeerTable::new(
        0,
        &std::collections::HashMap::new(),
        None,
        crate::fault::FaultState::default(),
        rt.handle().clone(),
    );
    let (disk_tx, disk_rx) = std_mpsc::channel();
    let (done_tx, mut done_rx) = mpsc::unbounded_channel();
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
            records: vec![Bytes::from_static(b"should-not-replace")],
            then: Vec::new(),
            replace: true,
        })
        .unwrap();
    disk_tx.send(crate::disk_writer::DiskJob::Stop).unwrap();

    let (snap_tx, _snap_rx) = std_mpsc::channel();
    crate::disk_writer::run_disk_writer(
        wal,
        snapshots,
        disk_rx,
        snap_tx,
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
    let store = pelago_mvcc::Store::new();
    let snap_bytes =
        encode_node_snapshot_view(8, &Bytes::from_static(b"c08"), &store.snapshot_view());
    let snapshots2 = SnapshotStore::new(&wal_dir);
    let (disk_tx2, disk_rx2) = std_mpsc::channel();
    let (done_tx2, mut done_rx2) = mpsc::unbounded_channel();
    disk_tx2
        .send(crate::disk_writer::DiskJob::SavePeerSnapshot {
            through: 8,
            bytes: snap_bytes.clone(),
        })
        .unwrap();
    disk_tx2
        .send(crate::disk_writer::DiskJob::Persist {
            id: quepaxa::PersistId(3),
            records: vec![Bytes::from_static(b"after-snap")],
            then: Vec::new(),
            replace: true,
        })
        .unwrap();
    disk_tx2.send(crate::disk_writer::DiskJob::Stop).unwrap();
    let (snap_tx2, snap_rx2) = std_mpsc::channel();
    crate::disk_writer::run_disk_writer(
        wal2,
        snapshots2.clone(),
        disk_rx2,
        snap_tx2,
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
        wal.append(&byte_recs).unwrap();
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
}

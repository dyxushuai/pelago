//! Durable CRC32-framed record log (WAL) and atomic application snapshot storage.
//!
//! Record frame format (little-endian): `[len u32][crc32(len) u32][crc32(payload) u32][payload]`.
//! On recovery, a genuine torn tail (short frame or trailing zeroed sector) is truncated;
//! mid-log checksum failures return an error rather than silently discarding committed state.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::{BufMut, Bytes, BytesMut};
use pelago_mvcc::{Store, StoreSnapshot, decode_snapshot, encode_snapshot_view};

const NODE_SNAP_MAGIC: &[u8; 8] = b"PLGNSNP1";
const HEADER_LEN: usize = 12;

/// Decoded node snapshot bundling `quepaxa` core state and `pelago-mvcc` store state.
#[derive(Clone, Debug)]
pub(crate) struct NodeSnapshot {
    pub(crate) through: u64,
    pub(crate) core: Bytes,
    pub(crate) store: Store,
}

/// Peeks the `through` slot from a raw node snapshot header without decoding or hashing it.
pub(crate) fn peek_node_snapshot_through(raw: &[u8]) -> Option<u64> {
    if raw.len() < 16 || &raw[..8] != NODE_SNAP_MAGIC {
        return None;
    }
    Some(u64::from_le_bytes(raw[8..16].try_into().ok()?))
}

/// Encodes `(through, core, store_snap)` into a single CRC32-verified node snapshot blob.
pub(crate) fn encode_node_snapshot_view(
    through: u64,
    core: &Bytes,
    snapshot: &StoreSnapshot,
) -> Bytes {
    let store_bytes = encode_snapshot_view(snapshot);
    let mut buf = BytesMut::with_capacity(8 + 8 + 4 + core.len() + 4 + store_bytes.len() + 4);
    buf.put_slice(NODE_SNAP_MAGIC);
    buf.put_u64_le(through);
    buf.put_u32_le(u32::try_from(core.len()).expect("core state exceeds u32::MAX"));
    buf.put_slice(core);
    buf.put_u32_le(u32::try_from(store_bytes.len()).expect("store snapshot exceeds u32::MAX"));
    buf.put_slice(&store_bytes);
    let crc = crc32fast::hash(&buf);
    buf.put_u32_le(crc);
    buf.freeze()
}

/// Decodes a node snapshot produced by [`encode_node_snapshot`].
pub(crate) fn decode_node_snapshot(raw: &[u8]) -> Result<NodeSnapshot, String> {
    if raw.len() < 8 + 8 + 4 + 4 + 4 {
        return Err("snapshot too short".to_owned());
    }
    let (body, trailer) = raw.split_at(raw.len() - 4);
    if &body[..8] != NODE_SNAP_MAGIC {
        return Err("bad node snapshot magic".to_owned());
    }
    let expected = u32::from_le_bytes(trailer.try_into().expect("4 bytes"));
    if crc32fast::hash(body) != expected {
        return Err("node snapshot crc mismatch".to_owned());
    }
    let mut rest = &body[8..];
    let through = u64::from_le_bytes(rest[..8].try_into().expect("8 bytes"));
    rest = &rest[8..];
    let core_len = u32::from_le_bytes(rest[..4].try_into().expect("4 bytes")) as usize;
    rest = &rest[4..];
    if rest.len() < core_len + 4 {
        return Err("truncated core_state in snapshot".to_owned());
    }
    let core = Bytes::copy_from_slice(&rest[..core_len]);
    rest = &rest[core_len..];
    let store_len = u32::from_le_bytes(rest[..4].try_into().expect("4 bytes")) as usize;
    rest = &rest[4..];
    if rest.len() != store_len {
        return Err("truncated or trailing store bytes in snapshot".to_owned());
    }
    let store = decode_snapshot(rest).map_err(|e| format!("store snapshot decode: {e}"))?;
    Ok(NodeSnapshot { through, core, store })
}

/// Append-only WAL backed by `records.log` in `dir`.
pub(crate) struct Wal {
    dir: PathBuf,
    file: File,
}

impl Wal {
    /// Directory path of this WAL.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Opens or creates the data directory and loads all valid WAL records, truncating any
    /// genuine torn tail.
    pub(crate) fn open(dir: &Path) -> io::Result<(Self, Vec<Bytes>)> {
        fs::create_dir_all(dir)?;
        let path = dir.join("records.log");
        let mut file =
            OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&path)?;
        let records = read_and_recover_log(&mut file)?;
        file.seek(SeekFrom::End(0))?;
        Ok((Self { dir: dir.to_path_buf(), file }, records))
    }

    /// Appends `records` and flushes data blocks (`sync_data`) to the WAL.
    pub(crate) fn append(&mut self, records: &[Bytes]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(records.iter().map(|r| HEADER_LEN + r.len()).sum());
        for rec in records {
            encode_frame(rec, &mut buf);
        }
        self.file.write_all(&buf)?;
        self.file.sync_data()
    }

    /// Atomically replaces `records.log` with `records` (used after `quepaxa` compaction).
    pub(crate) fn replace(&mut self, records: &[Bytes]) -> io::Result<()> {
        let tmp = self.dir.join("records.tmp");
        let mut f = File::create(&tmp)?;
        let mut buf = Vec::with_capacity(records.iter().map(|r| HEADER_LEN + r.len()).sum());
        for rec in records {
            encode_frame(rec, &mut buf);
        }
        if !buf.is_empty() {
            f.write_all(&buf)?;
        }
        f.sync_all()?;
        drop(f);

        let dst = self.dir.join("records.log");
        fs::rename(&tmp, &dst)?;
        sync_dir(&self.dir)?;
        let mut reopened = OpenOptions::new().read(true).write(true).open(&dst)?;
        reopened.seek(SeekFrom::End(0))?;
        self.file = reopened;
        Ok(())
    }
}

/// Monotonic atomic snapshot persistence (`snapshot.bin`).
#[derive(Clone, Debug)]
pub(crate) struct SnapshotStore {
    dir: PathBuf,
    newest: Arc<Mutex<Option<u64>>>,
}

impl SnapshotStore {
    pub(crate) fn new(dir: &Path) -> Self {
        let newest = fs::read(dir.join("snapshot.bin"))
            .ok()
            .and_then(|raw| peek_node_snapshot_through(&raw));
        Self { dir: dir.to_path_buf(), newest: Arc::new(Mutex::new(newest)) }
    }

    pub(crate) fn load(&self) -> io::Result<Option<Bytes>> {
        let path = self.dir.join("snapshot.bin");
        match fs::read(&path) {
            Ok(b) => Ok(Some(Bytes::from(b))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Saves `bytes` atomically unless a snapshot at least as new (`>= through`) is already saved.
    pub(crate) fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool> {
        let mut guard = self.newest.lock().expect("snapshot lock poisoned");
        if guard.is_some_and(|n| n >= through) {
            return Ok(false);
        }
        let tmp = self.dir.join("snapshot.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, self.dir.join("snapshot.bin"))?;
        sync_dir(&self.dir)?;
        *guard = Some(through);
        Ok(true)
    }

    pub(crate) fn mark_loaded(&self, through: u64) {
        let mut guard = self.newest.lock().expect("snapshot lock poisoned");
        *guard = Some(guard.map_or(through, |n| n.max(through)));
    }
}

/// Validates a `Maintenance.Snapshot` (`PLGSNAP` v5) blob and atomically writes it as the
/// initial `bootstrap.snap` seed in `data_dir`, returning the restored MVCC revision.
///
/// # Errors
///
/// Returns an error if `snap_bytes` fails CRC/invariant validation, existing state in
/// `data_dir` would be overwritten without `force`, or filesystem I/O fails.
pub fn restore_bootstrap_snapshot(
    snap_bytes: &[u8],
    data_dir: &Path,
    force: bool,
) -> Result<i64, String> {
    let store = decode_snapshot(snap_bytes).map_err(|e| format!("invalid snapshot: {e}"))?;
    let rev = store.revision();
    fs::create_dir_all(data_dir).map_err(|e| format!("create data dir: {e}"))?;

    let wal_path = data_dir.join("records.log");
    let snap_path = data_dir.join("snapshot.bin");
    let boot_path = data_dir.join("bootstrap.snap");
    if !force && (wal_path.exists() || snap_path.exists() || boot_path.exists()) {
        return Err(format!(
            "data directory {} already contains pelago state (pass --force to overwrite)",
            data_dir.display()
        ));
    }
    if force {
        for p in [&wal_path, &snap_path] {
            if let Err(e) = fs::remove_file(p)
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(format!("remove {}: {e}", p.display()));
            }
        }
    }

    let tmp = data_dir.join("bootstrap.tmp");
    let mut f = File::create(&tmp).map_err(|e| format!("create bootstrap tmp: {e}"))?;
    f.write_all(snap_bytes).map_err(|e| format!("write bootstrap tmp: {e}"))?;
    f.sync_all().map_err(|e| format!("fsync bootstrap tmp: {e}"))?;
    drop(f);
    fs::rename(&tmp, &boot_path).map_err(|e| format!("rename bootstrap.snap: {e}"))?;
    sync_dir(data_dir).map_err(|e| format!("fsync data dir: {e}"))?;
    Ok(rev)
}

pub(crate) fn load_bootstrap_store(dir: &Path) -> Result<Option<Store>, String> {
    let path = dir.join("bootstrap.snap");
    match fs::read(&path) {
        Ok(raw) => {
            decode_snapshot(&raw).map(Some).map_err(|e| format!("corrupt bootstrap.snap: {e}"))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("read bootstrap.snap: {e}")),
    }
}

fn encode_frame(record: &[u8], out: &mut Vec<u8>) {
    let len = u32::try_from(record.len()).expect("WAL record exceeds u32::MAX");
    let len_bytes = len.to_le_bytes();
    out.extend_from_slice(&len_bytes);
    out.extend_from_slice(&crc32fast::hash(&len_bytes).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(record).to_le_bytes());
    out.extend_from_slice(record);
}

fn read_and_recover_log(file: &mut File) -> io::Result<Vec<Bytes>> {
    let mut raw = Vec::new();
    file.seek(SeekFrom::Start(0))?;
    file.read_to_end(&mut raw)?;

    let mut records = Vec::new();
    let mut pos = 0usize;
    let mut truncate_at: Option<usize> = None;

    while pos < raw.len() {
        let rem = &raw[pos..];
        if rem.len() < HEADER_LEN {
            truncate_at = Some(pos);
            break;
        }
        if rem.iter().all(|&b| b == 0) {
            truncate_at = Some(pos);
            break;
        }
        let len_bytes: [u8; 4] = rem[0..4].try_into().expect("4 bytes");
        let len_crc = u32::from_le_bytes(rem[4..8].try_into().expect("4 bytes"));
        let data_crc = u32::from_le_bytes(rem[8..12].try_into().expect("4 bytes"));
        if crc32fast::hash(&len_bytes) != len_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt WAL header checksum at byte {pos}"),
            ));
        }
        let len = u32::from_le_bytes(len_bytes) as usize;
        if rem.len() < HEADER_LEN + len {
            truncate_at = Some(pos);
            break;
        }
        let payload = &rem[HEADER_LEN..HEADER_LEN + len];
        if crc32fast::hash(payload) != data_crc {
            // If no non-zero data follows this frame, treat it as a torn tail write (partial
            // sector flush or zero-padded trailing block) rather than mid-log corruption.
            let after = &raw[pos + HEADER_LEN + len..];
            if after.is_empty() || after.iter().all(|&b| b == 0) {
                truncate_at = Some(pos);
                break;
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt WAL payload checksum at byte {pos}"),
            ));
        }
        records.push(Bytes::copy_from_slice(payload));
        pos += HEADER_LEN + len;
    }

    if let Some(cut) = truncate_at {
        file.set_len(cut as u64)?;
        file.sync_all()?;
    }
    Ok(records)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    let d = File::open(dir)?;
    d.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn wal_append_recover_replace_and_torn_tail() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut wal, initial) = Wal::open(tmp.path()).unwrap();
        assert!(initial.is_empty());

        wal.append(&[Bytes::from_static(b"rec-1"), Bytes::from_static(b"rec-2")]).unwrap();
        drop(wal);

        // Append a torn partial tail and ensure recovery truncates only the tail.
        let log_path = tmp.path().join("records.log");
        let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
        f.write_all(&[1, 2, 3, 4, 5]).unwrap();
        drop(f);

        let (mut wal, recs) = Wal::open(tmp.path()).unwrap();
        assert_eq!(recs, vec![Bytes::from_static(b"rec-1"), Bytes::from_static(b"rec-2")]);

        // Replace compacts WAL atomically.
        wal.replace(&[Bytes::from_static(b"compacted")]).unwrap();
        drop(wal);
        let (_, recs2) = Wal::open(tmp.path()).unwrap();
        assert_eq!(recs2, vec![Bytes::from_static(b"compacted")]);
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

        crate::disk_writer::run_disk_writer(
            wal,
            snapshots,
            disk_rx,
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
        crate::disk_writer::run_disk_writer(
            wal2,
            snapshots2.clone(),
            disk_rx2,
            peers,
            done_tx2,
            crate::fault::FaultState::default(),
        );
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
            drop(wal);

            let log_path = tmp.path().join("records.log");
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
}

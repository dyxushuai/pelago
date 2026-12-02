//! Durable CRC32-framed record log (WAL) and atomic application snapshot storage.
//!
//! Record frame format (little-endian): `[len u32][crc32(len) u32][crc32(payload) u32][payload]`.
//! On recovery, a genuine torn tail (short frame or trailing zeroed sector) is truncated;
//! mid-log checksum failures return an error rather than silently discarding committed state.

use crate::sync::{Arc, Mutex};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use pelago_mvcc::{
    Store, StoreSnapshot, decode_snapshot, decode_snapshot_body, encode_framed_snapshot,
};

const NODE_SNAP_MAGIC: &[u8; 8] = b"PLGNSNP2";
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

/// Encodes `(through, core, store_snap)` into a single CRC32-verified node snapshot blob
/// using one exact-sized buffer allocation and a single running CRC32 pass.
pub(crate) fn encode_node_snapshot_view(
    through: u64,
    core: &Bytes,
    snapshot: &StoreSnapshot,
) -> Bytes {
    let mut hdr = [0u8; 20];
    hdr[..8].copy_from_slice(NODE_SNAP_MAGIC);
    hdr[8..16].copy_from_slice(&through.to_le_bytes());
    hdr[16..20].copy_from_slice(
        &u32::try_from(core.len()).expect("core state exceeds u32::MAX").to_le_bytes(),
    );
    encode_framed_snapshot(&[&hdr, core.as_ref()], snapshot)
}

/// Decodes a node snapshot produced by [`encode_node_snapshot_view`].
pub(crate) fn decode_node_snapshot(raw: &[u8]) -> Result<NodeSnapshot, String> {
    if raw.len() < 8 + 8 + 4 + 4 {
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
    if rest.len() < core_len {
        return Err("truncated core_state in snapshot".to_owned());
    }
    let core = Bytes::copy_from_slice(&rest[..core_len]);
    let store = decode_snapshot_body(&rest[core_len..])
        .map_err(|e| format!("store snapshot decode: {e}"))?;
    Ok(NodeSnapshot { through, core, store })
}

/// Append-only WAL backed by numbered segment files (`wal-{seq:016}.log`) with atomic
/// rotation on snapshot compaction.
pub(crate) struct Wal {
    dir: PathBuf,
    active_path: PathBuf,
    seq: u64,
    file: File,
    scratch: Vec<u8>,
}

struct WalDirScan {
    segments: Vec<(u64, PathBuf)>,
    tmps: Vec<PathBuf>,
}

fn scan_wal_dir(dir: &Path) -> io::Result<WalDirScan> {
    let mut segments = Vec::new();
    let mut tmps = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if s.starts_with("wal-") && s.ends_with(".tmp") {
            tmps.push(entry.path());
        } else if let Some(mid) = s.strip_prefix("wal-").and_then(|rest| rest.strip_suffix(".log"))
            && !mid.is_empty()
            && let Ok(seq) = mid.parse::<u64>()
        {
            segments.push((seq, entry.path()));
        }
    }
    segments.sort_by_key(|(seq, _)| *seq);
    Ok(WalDirScan { segments, tmps })
}

impl Wal {
    /// Directory path of this WAL.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Active WAL segment file path (for tests verifying on-disk framing).
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) fn active_path(&self) -> &Path {
        &self.active_path
    }

    /// Opens or creates the data directory and loads all valid WAL records from the newest segment,
    /// cleaning up stale pre-crash segments and truncating any genuine torn tail.
    pub(crate) fn open(dir: &Path) -> io::Result<(Self, Vec<Bytes>)> {
        fs::create_dir_all(dir)?;
        let WalDirScan { mut segments, tmps } = scan_wal_dir(dir)?;
        for tmp in tmps {
            let _ = fs::remove_file(tmp);
        }
        let (seq, active_path, created_new) = if let Some(latest) = segments.pop() {
            for (_, old) in segments {
                let _ = fs::remove_file(old);
            }
            (latest.0, latest.1, false)
        } else {
            (1, dir.join("wal-0000000000000001.log"), true)
        };
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&active_path)?;
        if created_new {
            sync_dir(dir)?;
        }
        let records = read_and_recover_log(&mut file)?;
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                dir: dir.to_path_buf(),
                active_path,
                seq,
                file,
                scratch: Vec::with_capacity(64 << 10),
            },
            records,
        ))
    }

    fn fill_scratch(&mut self, records: &[Bytes]) {
        self.scratch.clear();
        let needed: usize = records.iter().map(|r| HEADER_LEN + r.len()).sum();
        self.scratch.reserve(needed);
        for rec in records {
            encode_frame(rec, &mut self.scratch);
        }
    }

    fn trim_scratch(&mut self) {
        if self.scratch.capacity() > (4 << 20) {
            self.scratch.clear();
            self.scratch.shrink_to(64 << 10);
        }
    }

    /// Appends `records` and flushes data blocks (`sync_data`) to the active WAL segment.
    pub(crate) fn append(&mut self, records: &[Bytes]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.fill_scratch(records);
        let res = self.file.write_all(&self.scratch).and_then(|()| self.file.sync_data());
        self.trim_scratch();
        res
    }

    /// Atomically rotates the WAL to a brand-new segment containing `records`, returning the
    /// superseded segment path so the caller can unlink it off the persistence critical path.
    pub(crate) fn replace(&mut self, records: &[Bytes]) -> io::Result<PathBuf> {
        let next_seq = self.seq + 1;
        self.fill_scratch(records);
        let dst = write_file_atomic(
            &self.dir,
            &format!("wal-{next_seq:016}.tmp"),
            &format!("wal-{next_seq:016}.log"),
            &self.scratch,
        );
        self.trim_scratch();
        let dst = dst?;
        let mut reopened = OpenOptions::new().read(true).write(true).open(&dst)?;
        reopened.seek(SeekFrom::End(0))?;
        self.file = reopened;
        self.seq = next_seq;
        Ok(std::mem::replace(&mut self.active_path, dst))
    }
}

fn write_file_atomic(
    dir: &Path,
    tmp_name: &str,
    final_name: &str,
    bytes: &[u8],
) -> io::Result<PathBuf> {
    let tmp = dir.join(tmp_name);
    let mut f = File::create(&tmp)?;
    if !bytes.is_empty() {
        f.write_all(bytes)?;
    }
    f.sync_all()?;
    drop(f);
    let dst = dir.join(final_name);
    fs::rename(&tmp, &dst)?;
    sync_dir(dir)?;
    Ok(dst)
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
        write_file_atomic(&self.dir, "snapshot.tmp", "snapshot.bin", bytes)?;
        *guard = Some(through);
        Ok(true)
    }

    pub(crate) fn mark_loaded(&self, through: u64) {
        let mut guard = self.newest.lock().expect("snapshot lock poisoned");
        *guard = Some(guard.map_or(through, |n| n.max(through)));
    }
}

/// Storage abstraction for WAL append and atomic segment rotation (`Wal` in production,
/// deterministic in-memory logs in `shuttle` tests).
pub(crate) trait WalStorage {
    fn append(&mut self, records: &[Bytes]) -> io::Result<()>;
    fn replace(&mut self, records: &[Bytes]) -> io::Result<PathBuf>;
    fn load_bootstrap_store(&self) -> Result<Option<Store>, String>;
}

/// Storage abstraction for monotonic atomic snapshot persistence.
pub(crate) trait SnapStorage: Clone {
    fn load(&self) -> io::Result<Option<Bytes>>;
    fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool>;
    fn mark_loaded(&self, through: u64);
}

impl WalStorage for Wal {
    fn append(&mut self, records: &[Bytes]) -> io::Result<()> {
        Wal::append(self, records)
    }

    fn replace(&mut self, records: &[Bytes]) -> io::Result<PathBuf> {
        Wal::replace(self, records)
    }

    fn load_bootstrap_store(&self) -> Result<Option<Store>, String> {
        load_bootstrap_store(self.dir())
    }
}

impl SnapStorage for SnapshotStore {
    fn load(&self) -> io::Result<Option<Bytes>> {
        SnapshotStore::load(self)
    }

    fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool> {
        SnapshotStore::save(self, through, bytes)
    }

    fn mark_loaded(&self, through: u64) {
        SnapshotStore::mark_loaded(self, through);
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

    let snap_path = data_dir.join("snapshot.bin");
    let boot_path = data_dir.join("bootstrap.snap");
    let WalDirScan { segments, tmps } =
        scan_wal_dir(data_dir).map_err(|e| format!("scan wal dir: {e}"))?;
    if !force && (!segments.is_empty() || snap_path.exists() || boot_path.exists()) {
        return Err(format!(
            "data directory {} already contains pelago state (pass --force to overwrite)",
            data_dir.display()
        ));
    }
    if force {
        let stale =
            std::iter::once(snap_path).chain(segments.into_iter().map(|(_, p)| p)).chain(tmps);
        for p in stale {
            if let Err(e) = fs::remove_file(&p)
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(format!("remove {}: {e}", p.display()));
            }
        }
    }

    write_file_atomic(data_dir, "bootstrap.tmp", "bootstrap.snap", snap_bytes)
        .map_err(|e| format!("write bootstrap.snap: {e}"))?;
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
    let mut raw_vec = Vec::new();
    file.seek(SeekFrom::Start(0))?;
    file.read_to_end(&mut raw_vec)?;
    let raw = Bytes::from(raw_vec);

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
            // A torn EOF 12-byte header (optionally followed by zero-padded trailing blocks)
            // is truncated safely; non-zero bytes after a corrupt header indicate mid-log damage.
            let after_hdr = &rem[HEADER_LEN..];
            if after_hdr.is_empty() || after_hdr.iter().all(|&b| b == 0) {
                truncate_at = Some(pos);
                break;
            }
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
        let start = pos + HEADER_LEN;
        let end = start + len;
        let payload = &raw[start..end];
        if crc32fast::hash(payload) != data_crc {
            // If no non-zero data follows this frame, treat it as a torn tail write (partial
            // sector flush or zero-padded trailing block) rather than mid-log corruption.
            let after = &raw[end..];
            if after.is_empty() || after.iter().all(|&b| b == 0) {
                truncate_at = Some(pos);
                break;
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt WAL payload checksum at byte {pos}"),
            ));
        }
        records.push(raw.slice(start..end));
        pos = end;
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

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "wal_tests.rs"]
mod tests;

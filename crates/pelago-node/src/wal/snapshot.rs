//! Node snapshot framing (`PLGNSNP2`), atomic `SnapshotStore`, bootstrap restore, and
//! disaster-recovery cluster re-initialization via `Replica::recover_new_cluster`.

use std::fs::{self, File};
use std::io::{self, IoSlice, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use pelago_mvcc::{
    Store, StoreSnapshot, decode_snapshot, decode_snapshot_body, encode_framed_snapshot,
};
use quepaxa::{Action, Config as QuepaxaConfig, Frame, NodeId, Replica, Slot, Timestamp};

use super::scan_wal_dir;
use crate::sync::{Arc, Mutex};

const NODE_SNAP_MAGIC: &[u8; 8] = b"PLGNSNP2";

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

/// Storage abstraction for monotonic atomic snapshot persistence.
pub(crate) trait SnapStorage: Clone {
    fn load(&self) -> io::Result<Option<Bytes>>;
    fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool>;
    fn mark_loaded(&self, through: u64);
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
    prepare_restore_dir(data_dir, force)?;
    write_file_atomic(data_dir, "bootstrap.tmp", "bootstrap.snap", snap_bytes)
        .map_err(|e| format!("write bootstrap.snap: {e}"))?;
    Ok(rev)
}

/// Re-initializes a node's `data_dir` into a new cluster (with `cluster_id`, `id`, and
/// `members`) from an existing node snapshot (`PLGNSNP2`) via [`Replica::recover_new_cluster`].
///
/// Writes `snapshot.bin` and an atomic compacted WAL (`wal-0000000000000001.log`), returning the
/// recovered MVCC revision.
///
/// # Errors
///
/// Returns an error if `snap_bytes` fails validation, `Replica::recover_new_cluster` rejects the
/// new cluster configuration (for instance, reusing the old `cluster_id`), `data_dir` already
/// holds state without `force`, or filesystem I/O fails.
pub fn recover_cluster_from_snapshot(
    snap_bytes: &[u8],
    data_dir: &Path,
    cluster_id: [u8; 16],
    id: u32,
    members: Vec<u32>,
    force: bool,
) -> Result<i64, String> {
    let snap = decode_node_snapshot(snap_bytes).map_err(|e| format!("invalid snapshot: {e}"))?;
    let rev = snap.store.revision();
    if members.is_empty() {
        return Err("members must not be empty".to_owned());
    }
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).map_err(|e| format!("seed rng: {e}"))?;
    let member_ids: Vec<NodeId> = members.into_iter().map(NodeId).collect();
    let cfg = QuepaxaConfig::new(cluster_id, NodeId(id), member_ids, seed);
    let mut replica =
        Replica::recover_new_cluster(cfg, Slot(snap.through), snap.core, Timestamp(0))
            .map_err(|e| format!("recover_new_cluster failed: {e}"))?;

    let mut actions = Vec::new();
    replica.poll_actions(&mut actions);
    let records: Vec<Frame> = actions
        .into_iter()
        .filter_map(|a| match a {
            Action::Persist { records, replace: true, .. } => Some(records),
            _ => None,
        })
        .flatten()
        .collect();
    if records.is_empty() {
        return Err("recover_new_cluster emitted no replacement WAL records".to_owned());
    }

    prepare_restore_dir(data_dir, force)?;
    let new_core = replica.core_state();
    let mut store = snap.store;
    let new_snap_bytes = encode_node_snapshot_view(snap.through, &new_core, &store.snapshot_view());
    write_file_atomic(data_dir, "snapshot.tmp", "snapshot.bin", &new_snap_bytes)
        .map_err(|e| format!("write snapshot.bin: {e}"))?;
    let (mut wal, _) = super::Wal::open(data_dir).map_err(|e| format!("open wal: {e}"))?;
    let old_seg = wal.replace(&records).map_err(|e| format!("write wal: {e}"))?;
    drop(wal);
    if old_seg.exists() {
        let _ = fs::remove_file(old_seg);
    }
    Ok(rev)
}

fn prepare_restore_dir(data_dir: &Path, force: bool) -> Result<(), String> {
    fs::create_dir_all(data_dir).map_err(|e| format!("create data dir: {e}"))?;
    let snap_path = data_dir.join("snapshot.bin");
    let boot_path = data_dir.join("bootstrap.snap");
    let scan = scan_wal_dir(data_dir).map_err(|e| format!("scan wal dir: {e}"))?;
    if !force && (!scan.segments.is_empty() || snap_path.exists() || boot_path.exists()) {
        return Err(format!(
            "data directory {} already contains pelago state (pass --force to overwrite)",
            data_dir.display()
        ));
    }
    if force {
        let stale = std::iter::once(snap_path)
            .chain(std::iter::once(boot_path))
            .chain(scan.segments.into_iter().map(|(_, p)| p))
            .chain(scan.tmps);
        for p in stale {
            if let Err(e) = fs::remove_file(&p)
                && e.kind() != io::ErrorKind::NotFound
            {
                return Err(format!("remove {}: {e}", p.display()));
            }
        }
    }
    Ok(())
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

pub(crate) fn write_file_atomic(
    dir: &Path,
    tmp_name: &str,
    final_name: &str,
    bytes: &[u8],
) -> io::Result<PathBuf> {
    let mut slices = [IoSlice::new(bytes)];
    write_slices_atomic(dir, tmp_name, final_name, &mut slices)
}

pub(crate) fn write_slices_atomic(
    dir: &Path,
    tmp_name: &str,
    final_name: &str,
    mut cur: &mut [IoSlice<'_>],
) -> io::Result<PathBuf> {
    let tmp = dir.join(tmp_name);
    let mut f = File::create(&tmp)?;
    while !cur.is_empty() {
        while cur.first().is_some_and(|s| s.is_empty()) {
            cur = &mut cur[1..];
        }
        if cur.is_empty() {
            break;
        }
        match f.write_vectored(cur) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "write_vectored wrote zero bytes",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut cur, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    f.sync_all()?;
    drop(f);
    let dst = dir.join(final_name);
    fs::rename(&tmp, &dst)?;
    sync_dir(dir)?;
    Ok(dst)
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    {
        let d = File::open(dir)?;
        d.sync_all()
    }
    #[cfg(windows)]
    {
        let _ = dir;
        Ok(())
    }
}

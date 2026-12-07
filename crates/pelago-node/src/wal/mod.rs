//! Durable CRC32-framed record log (WAL) and atomic application snapshot storage.
//!
//! Record frame format (little-endian): `[len u32][crc32(len) u32][crc32(head||tail) u32][head][tail]`.
//! Writes stream directly from 2-segment [`quepaxa::Frame`]s via vectored I/O (`pwritev` or Linux
//! `io_uring` fixed-buffer linked writes) without flattening frame payloads. On recovery, a genuine
//! torn tail (short frame or trailing zeroed sector) is truncated; mid-log checksum failures return
//! an error rather than silently discarding committed state.

pub(crate) mod snapshot;
pub(crate) mod uring;
pub(crate) mod vectored;

use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use pelago_mvcc::Store;
use quepaxa::Frame;

pub(crate) use snapshot::{
    NodeSnapshot, SnapStorage, SnapshotStore, decode_node_snapshot, encode_node_snapshot_view,
    load_bootstrap_store, peek_node_snapshot_through, sync_dir, write_slices_atomic,
};
pub use snapshot::{recover_cluster_from_snapshot, restore_bootstrap_snapshot};
use uring::AutoWalBackend;
use vectored::WalBackend;

const HEADER_LEN: usize = 12;

/// Append-only WAL backed by numbered segment files (`wal-{seq:016}.log`) with atomic
/// rotation on snapshot compaction.
pub(crate) struct Wal {
    dir: PathBuf,
    active_path: PathBuf,
    seq: u64,
    file: File,
    offset: u64,
    backend: AutoWalBackend,
}

pub(crate) struct WalDirScan {
    pub(crate) segments: Vec<(u64, PathBuf)>,
    pub(crate) tmps: Vec<PathBuf>,
}

pub(crate) fn scan_wal_dir(dir: &Path) -> io::Result<WalDirScan> {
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
        let prefer_uring = cfg!(all(target_os = "linux", feature = "io-uring"));
        Self::open_with_backend(dir, AutoWalBackend::open(prefer_uring))
    }

    #[cfg(all(test, not(feature = "shuttle"), target_os = "linux", feature = "io-uring"))]
    pub(crate) fn open_with_uring(
        dir: &Path,
        prefer_uring: bool,
    ) -> io::Result<(Self, Vec<Bytes>)> {
        Self::open_with_backend(dir, AutoWalBackend::open(prefer_uring))
    }

    pub(crate) fn open_with_backend(
        dir: &Path,
        mut backend: AutoWalBackend,
    ) -> io::Result<(Self, Vec<Bytes>)> {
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
        let (records, valid_end) = read_and_recover_log(&mut file)?;
        file.seek(SeekFrom::End(0))?;
        backend.register_segment(&file)?;
        Ok((
            Self {
                dir: dir.to_path_buf(),
                active_path,
                seq,
                file,
                offset: valid_end as u64,
                backend,
            },
            records,
        ))
    }

    /// Appends `records` and flushes data blocks (`fdatasync`) to the active WAL segment.
    pub(crate) fn append(&mut self, records: &[Frame]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let headers: Vec<[u8; HEADER_LEN]> = records.iter().map(frame_header).collect();
        let mut slices = Vec::with_capacity(records.len() * 3);
        for (hdr, frame) in headers.iter().zip(records.iter()) {
            slices.push(IoSlice::new(hdr));
            let (head, tail) = frame.as_slices();
            if !head.is_empty() {
                slices.push(IoSlice::new(head));
            }
            if !tail.is_empty() {
                slices.push(IoSlice::new(tail));
            }
        }
        let written = self.backend.write_batch_and_sync(&self.file, self.offset, &slices)?;
        self.offset += written as u64;
        Ok(())
    }

    /// Atomically rotates the WAL to a brand-new segment containing `records`, returning the
    /// superseded segment path so the caller can unlink it off the persistence critical path.
    pub(crate) fn replace(&mut self, records: &[Frame]) -> io::Result<PathBuf> {
        let next_seq = self.seq + 1;
        let headers: Vec<[u8; HEADER_LEN]> = records.iter().map(frame_header).collect();
        let mut slices = Vec::with_capacity(records.len() * 3);
        let mut new_offset = 0u64;
        for (hdr, frame) in headers.iter().zip(records.iter()) {
            slices.push(IoSlice::new(hdr));
            new_offset += hdr.len() as u64;
            let (head, tail) = frame.as_slices();
            if !head.is_empty() {
                slices.push(IoSlice::new(head));
                new_offset += head.len() as u64;
            }
            if !tail.is_empty() {
                slices.push(IoSlice::new(tail));
                new_offset += tail.len() as u64;
            }
        }
        let dst = write_slices_atomic(
            &self.dir,
            &format!("wal-{next_seq:016}.tmp"),
            &format!("wal-{next_seq:016}.log"),
            &mut slices,
        )?;
        let mut reopened = OpenOptions::new().read(true).write(true).open(&dst)?;
        reopened.seek(SeekFrom::End(0))?;
        self.backend.register_segment(&reopened)?;
        self.file = reopened;
        self.seq = next_seq;
        self.offset = new_offset;
        Ok(std::mem::replace(&mut self.active_path, dst))
    }
}

/// Storage abstraction for WAL append and atomic segment rotation (`Wal` in production,
/// deterministic in-memory logs in `shuttle` tests).
pub(crate) trait WalStorage {
    fn append(&mut self, records: &[Frame]) -> io::Result<()>;
    fn replace(&mut self, records: &[Frame]) -> io::Result<PathBuf>;
    fn load_bootstrap_store(&self) -> Result<Option<Store>, String>;
}

impl WalStorage for Wal {
    fn append(&mut self, records: &[Frame]) -> io::Result<()> {
        Wal::append(self, records)
    }

    fn replace(&mut self, records: &[Frame]) -> io::Result<PathBuf> {
        Wal::replace(self, records)
    }

    fn load_bootstrap_store(&self) -> Result<Option<Store>, String> {
        load_bootstrap_store(self.dir())
    }
}

fn frame_header(frame: &Frame) -> [u8; HEADER_LEN] {
    let len = u32::try_from(frame.len()).expect("WAL record exceeds u32::MAX");
    let len_bytes = len.to_le_bytes();
    let mut h = crc32fast::Hasher::new();
    let (head, tail) = frame.as_slices();
    h.update(head);
    h.update(tail);
    let data_crc = h.finalize();

    let mut hdr = [0u8; HEADER_LEN];
    hdr[0..4].copy_from_slice(&len_bytes);
    hdr[4..8].copy_from_slice(&crc32fast::hash(&len_bytes).to_le_bytes());
    hdr[8..12].copy_from_slice(&data_crc.to_le_bytes());
    hdr
}

#[cfg(all(test, not(feature = "shuttle")))]
fn encode_frame(record: &[u8], out: &mut Vec<u8>) {
    let hdr = frame_header(&Frame::from_bytes(Bytes::copy_from_slice(record)));
    out.extend_from_slice(&hdr);
    out.extend_from_slice(record);
}

fn read_and_recover_log(file: &mut File) -> io::Result<(Vec<Bytes>, usize)> {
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
        Ok((records, cut))
    } else {
        Ok((records, raw.len()))
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "../wal_tests.rs"]
mod tests;

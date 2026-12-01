//! Dedicated off-loop snapshot worker thread for encoding, decoding, atomic disk persistence,
//! on-demand peer snapshot serving, and `Maintenance.Snapshot` exports.
//!
//! Runs on its own OS thread (`pelago-snap-{id}`), completely decoupled from both the
//! single-threaded replica event loop and the hot-path WAL `fdatasync` thread.

use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;

use bytes::Bytes;
use pelago_mvcc::{CompactGarbage, StoreSnapshot, encode_snapshot_view};
use quepaxa::OutboundClass;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

use crate::NodeError;
use crate::events::DiskDone;
use crate::peer_table::PeerTable;
use crate::transport::PeerFrame;
use crate::wal::{SnapshotStore, decode_node_snapshot, encode_node_snapshot_view};

pub(crate) enum SnapJob {
    SaveLocal {
        through: u64,
        core: Bytes,
        snapshot: StoreSnapshot,
    },
    DecodePeer {
        through: u64,
        bytes: Bytes,
    },
    ServePeer {
        to: u32,
    },
    Export {
        revision: i64,
        snapshot: StoreSnapshot,
        reply: oneshot::Sender<Result<(i64, Bytes), NodeError>>,
    },
    RemoveFiles(Vec<PathBuf>),
    DropGarbage(CompactGarbage),
    Stop,
}

pub(crate) fn run_snapshot_worker(
    self_id: u32,
    snapshots: SnapshotStore,
    rx: std_mpsc::Receiver<SnapJob>,
    peers: PeerTable,
    disk_done_tx: mpsc::UnboundedSender<DiskDone>,
) {
    while let Ok(job) = rx.recv() {
        match job {
            SnapJob::SaveLocal { through, core, snapshot } => {
                let bytes = encode_node_snapshot_view(through, &core, &snapshot);
                let saved = match snapshots.save(through, &bytes) {
                    Ok(s) => s,
                    Err(e) => {
                        warn!("node {self_id}: local snapshot save failed: {e}");
                        false
                    }
                };
                if disk_done_tx.send(DiskDone::LocalSnapshotDone { through, core, saved }).is_err()
                {
                    return;
                }
            }
            SnapJob::DecodePeer { through, bytes } => {
                let snap = match decode_node_snapshot(&bytes) {
                    Ok(snap) if snap.through != through => {
                        warn!(
                            "node {self_id}: peer snapshot header through {through} != payload {}",
                            snap.through
                        );
                        None
                    }
                    Ok(snap) => Some(Box::new(snap)),
                    Err(e) => {
                        warn!("node {self_id}: ignoring invalid peer snapshot: {e}");
                        None
                    }
                };
                if disk_done_tx
                    .send(DiskDone::PeerSnapshotDecoded { through, snap, raw_bytes: bytes })
                    .is_err()
                {
                    return;
                }
            }
            SnapJob::ServePeer { to } => match snapshots.load() {
                Ok(Some(data)) => {
                    peers.send_frame(
                        to,
                        PeerFrame::SnapshotResponse { from: self_id, data },
                        OutboundClass::Bulk,
                    );
                }
                Ok(None) => {}
                Err(e) => warn!("node {self_id}: failed to load snapshot.bin for peer {to}: {e}"),
            },
            SnapJob::Export { revision, snapshot, reply } => {
                let bytes = encode_snapshot_view(&snapshot);
                let _ = reply.send(Ok((revision, bytes)));
            }
            SnapJob::RemoveFiles(paths) => {
                for path in paths {
                    if let Err(e) = std::fs::remove_file(&path)
                        && e.kind() != std::io::ErrorKind::NotFound
                    {
                        warn!("node {self_id}: failed to remove stale {}: {e}", path.display());
                    }
                }
            }
            SnapJob::DropGarbage(garbage) => drop(garbage),
            SnapJob::Stop => return,
        }
    }
}

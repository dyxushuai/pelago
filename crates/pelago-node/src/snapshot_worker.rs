//! Dedicated off-loop snapshot worker thread for encoding, decoding, atomic disk persistence,
//! on-demand peer snapshot serving, and `Maintenance.Snapshot` exports.
//!
//! Runs on its own OS thread (`pelago-snap-{id}`), completely decoupled from both the
//! single-threaded replica event loop and the hot-path WAL `fdatasync` thread.

use std::path::PathBuf;

use bytes::Bytes;
use pelago_mvcc::{CompactGarbage, StoreSnapshot, encode_snapshot_view};
use quepaxa::OutboundClass;
use tokio::sync::oneshot;
use tracing::warn;

use crate::NodeError;
use crate::events::DiskDone;
use crate::peer_table::PeerTable;
use crate::sync::{DiskDoneTx, mpsc as sync_mpsc};
use crate::transport::PeerFrame;
use crate::wal::{SnapStorage, decode_node_snapshot, encode_node_snapshot_view};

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

pub(crate) fn run_snapshot_worker<S: SnapStorage>(
    self_id: u32,
    snapshots: S,
    rx: sync_mpsc::Receiver<SnapJob>,
    peers: PeerTable,
    disk_done_tx: DiskDoneTx,
) {
    while let Ok(job) = rx.recv() {
        if !process_snap_job(self_id, &snapshots, job, &peers, &disk_done_tx) {
            return;
        }
    }
}

pub(crate) fn process_snap_job<S: SnapStorage>(
    self_id: u32,
    snapshots: &S,
    job: SnapJob,
    peers: &PeerTable,
    disk_done_tx: &DiskDoneTx,
) -> bool {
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
            if disk_done_tx.send(DiskDone::LocalSnapshotDone { through, core, saved }).is_err() {
                return false;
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
                return false;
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
        SnapJob::Stop => return false,
    }
    true
}

impl crate::runtime::ReplicaRuntime {
    pub(crate) fn flush_compact_garbage(&mut self) {
        if let Some(garbage) = self.store.take_garbage() {
            let _ = self.snap_tx.send(SnapJob::DropGarbage(garbage));
        }
    }

    pub(crate) fn step_background_compaction(&mut self) {
        if !self.store.has_pending_compaction() {
            return;
        }
        let still_running = self.store.step_compaction(64);
        self.flush_compact_garbage();
        if !still_running {
            if self.cfg.quota_backend_bytes > 0
                && self.store.approx_size_bytes().max(0) as u64 >= self.cfg.quota_backend_bytes
                && self.maybe_trigger_nospace_alarm()
            {
                self.drain_actions();
            }
            self.maybe_schedule_snapshot();
        }
    }

    pub(crate) fn flush_compaction_to_worker(&mut self) {
        if self.store.has_pending_compaction() {
            self.store.flush_compaction();
            self.flush_compact_garbage();
        }
    }

    pub(crate) fn effective_snapshot_min_interval(&self) -> std::time::Duration {
        if self.cfg.snapshot_every > 0 && self.cfg.snapshot_every < 100 {
            std::time::Duration::ZERO
        } else {
            self.cfg.snapshot_min_interval
        }
    }

    pub(crate) fn snapshot_threshold_reached(&self) -> bool {
        let rev_hit =
            self.cfg.snapshot_every > 0 && self.revs_since_snapshot >= self.cfg.snapshot_every;
        let wal_hit = self.cfg.snapshot_wal_bytes > 0
            && self.wal_bytes_since_snapshot >= self.cfg.snapshot_wal_bytes;
        rev_hit || wal_hit
    }

    pub(crate) fn snapshot_eligible(&self) -> bool {
        !self.snapshotting
            && !self.fenced
            && !self.store.has_pending_compaction()
            && self.applied > 0
            && self.applied == self.replica.emitted_index()
            && self.snapshot_threshold_reached()
    }

    pub(crate) fn maybe_schedule_snapshot(&mut self) {
        // Snapshot only after every Commit in `actions` has been applied and no background
        // compaction is mid-flight so `snapshot_view()` is minimal and consistent with `emitted_index`.
        if self.snapshot_eligible()
            && self.last_snapshot_at.elapsed() >= self.effective_snapshot_min_interval()
        {
            self.schedule_snapshot();
        }
    }

    pub(crate) fn schedule_snapshot(&mut self) {
        debug_assert_eq!(self.applied, self.replica.emitted_index());
        self.flush_compaction_to_worker();
        let through = self.applied - 1;
        let core = self.replica.core_state();
        let snapshot = self.store.snapshot_view();
        self.last_snapshot = self.applied;
        self.revs_since_snapshot = 0;
        self.wal_bytes_since_snapshot = 0;
        self.last_snapshot_at = tokio::time::Instant::now();
        self.snapshotting = true;
        let _ = self.snap_tx.send(SnapJob::SaveLocal { through, core, snapshot });
    }
}

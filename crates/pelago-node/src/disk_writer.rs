//! Dedicated WAL writer thread upholding structural persist-before-send, isolated from
//! background snapshot encoding and disk I/O.

use std::path::PathBuf;

use bytes::Bytes;
use quepaxa::{Frame, Outbound, PersistId};
use tracing::error;

use crate::events::DiskDone;
use crate::fault::FaultState;
use crate::peer_table::PeerTable;
use crate::runtime::ReplicaRuntime;
use crate::snapshot_worker::SnapJob;
use crate::sync::{DiskDoneTx, JobSender, mpsc as sync_mpsc};
use crate::wal::{SnapStorage, WalStorage};

pub(crate) struct PendingPersist {
    pub(crate) id: PersistId,
    pub(crate) records: Vec<Frame>,
    pub(crate) then: Vec<Outbound>,
}

impl ReplicaRuntime {
    pub(crate) fn queue_persist(
        &mut self,
        id: PersistId,
        records: Vec<Frame>,
        then: Vec<Outbound>,
        replace: bool,
    ) {
        if replace {
            self.flush_pending_disk();
            self.wal_bytes_since_snapshot = 0;
            if self.peer_snap_persist.is_some() {
                self.peer_snap_persist = Some(id);
            }
            let _ = self.disk_tx.send(DiskJob::Persist { id, records, then, replace: true });
            return;
        }
        let added: u64 = records.iter().map(|r| 12u64 + r.len() as u64).sum();
        self.wal_bytes_since_snapshot = self.wal_bytes_since_snapshot.saturating_add(added);
        if let Some(pending) = &mut self.pending_disk {
            pending.id = id;
            pending.records.extend(records);
            pending.then.extend(then);
        } else {
            self.pending_disk = Some(PendingPersist { id, records, then });
        }
    }

    pub(crate) fn flush_pending_disk(&mut self) {
        if let Some(PendingPersist { id, records, then }) = self.pending_disk.take() {
            let _ = self.disk_tx.send(DiskJob::Persist { id, records, then, replace: false });
        }
    }
}

pub(crate) enum DiskJob {
    SavePeerSnapshot { through: u64, bytes: Bytes },
    Persist { id: PersistId, records: Vec<Frame>, then: Vec<Outbound>, replace: bool },
    Stop,
}

/// Persists WAL batches with group commit and releases gated outbound messages strictly after
/// `sync_data()` on a dedicated OS thread without ever waiting on snapshot I/O.
pub(crate) fn run_disk_writer<W: WalStorage, S: SnapStorage>(
    mut wal: W,
    snapshots: S,
    rx: sync_mpsc::Receiver<DiskJob>,
    snap_tx: JobSender<SnapJob>,
    peers: PeerTable,
    disk_done_tx: DiskDoneTx,
    fault: FaultState,
) {
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }
        if !process_disk_batch(&mut wal, &snapshots, batch, &snap_tx, &peers, &disk_done_tx, &fault)
        {
            return;
        }
    }
}

pub(crate) fn process_disk_batch<W: WalStorage, S: SnapStorage>(
    wal: &mut W,
    snapshots: &S,
    batch: Vec<DiskJob>,
    snap_tx: &JobSender<SnapJob>,
    peers: &PeerTable,
    disk_done_tx: &DiskDoneTx,
    fault: &FaultState,
) -> bool {
    let mut appends: Vec<Frame> = Vec::new();
    let mut then_msgs: Vec<Outbound> = Vec::new();
    let mut last_persist: Option<PersistId> = None;
    let has_disk_write = batch
        .iter()
        .any(|j| matches!(j, DiskJob::Persist { .. } | DiskJob::SavePeerSnapshot { .. }));
    let mut ok = !(has_disk_write && fault.take_wal_failure());
    let mut saw_snap_save = false;
    let mut stale_wals: Vec<PathBuf> = Vec::new();
    let mut stop = false;

    for job in batch {
        match job {
            DiskJob::SavePeerSnapshot { through, bytes } => {
                saw_snap_save = true;
                if ok && let Err(e) = snapshots.save(through, &bytes) {
                    error!("peer snapshot save failed at slot {through}: {e}");
                    ok = false;
                }
            }
            DiskJob::Persist { id, records, then, replace } => {
                if ok {
                    if replace {
                        appends.clear();
                        match wal.replace(&records) {
                            Ok(old_path) => stale_wals.push(old_path),
                            Err(_) => ok = false,
                        }
                    } else {
                        appends.extend(records);
                    }
                }
                then_msgs.extend(then);
                last_persist = Some(id);
            }
            DiskJob::Stop => stop = true,
        }
    }

    if let Some(id) = last_persist {
        ok = ok && (appends.is_empty() || wal.append(&appends).is_ok());
        if ok {
            // Structural persist-before-send: gated messages leave only after fsync.
            for outbound in then_msgs {
                peers.send_outbound(outbound);
            }
        } else {
            error!("WAL persistence failed at persist id {}", id.0);
        }
        if disk_done_tx.send(DiskDone::Persisted { id, ok }).is_err() || !ok {
            return false;
        }
    } else if saw_snap_save && !ok {
        let _ = disk_done_tx.send(DiskDone::SnapshotWriteFailed);
        return false;
    }

    if !stale_wals.is_empty()
        && let Err(sync_mpsc::SendError(SnapJob::RemoveFiles(paths))) =
            snap_tx.send(SnapJob::RemoveFiles(stale_wals))
    {
        for path in paths {
            let _ = std::fs::remove_file(path);
        }
    }
    !stop
}

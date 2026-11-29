//! Dedicated WAL writer thread upholding structural persist-before-send, isolated from
//! background snapshot encoding and disk I/O.

use std::sync::mpsc as std_mpsc;

use bytes::Bytes;
use quepaxa::{Outbound, PersistId};
use tokio::sync::mpsc;
use tracing::error;

use crate::events::DiskDone;
use crate::fault::FaultState;
use crate::peer_table::PeerTable;
use crate::wal::{SnapshotStore, Wal};

pub(crate) enum DiskJob {
    SavePeerSnapshot { through: u64, bytes: Bytes },
    Persist { id: PersistId, records: Vec<Bytes>, then: Vec<Outbound>, replace: bool },
    Stop,
}

/// Persists WAL batches with group commit and releases gated outbound messages strictly after
/// `sync_data()` on a dedicated OS thread without ever waiting on snapshot I/O.
pub(crate) fn run_disk_writer(
    mut wal: Wal,
    snapshots: SnapshotStore,
    rx: std_mpsc::Receiver<DiskJob>,
    peers: PeerTable,
    disk_done_tx: mpsc::UnboundedSender<DiskDone>,
    fault: FaultState,
) {
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }

        let mut appends: Vec<Bytes> = Vec::new();
        let mut then_msgs: Vec<Outbound> = Vec::new();
        let mut last_persist: Option<PersistId> = None;
        let has_disk_write = batch
            .iter()
            .any(|j| matches!(j, DiskJob::Persist { .. } | DiskJob::SavePeerSnapshot { .. }));
        let mut ok = !(has_disk_write && fault.take_wal_failure());
        let mut saw_snap_save = false;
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
                            ok = wal.replace(&records).is_ok();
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
                return;
            }
        } else if saw_snap_save && !ok {
            let _ = disk_done_tx.send(DiskDone::SnapshotWriteFailed);
            return;
        }

        if stop {
            return;
        }
    }
}

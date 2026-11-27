//! Dedicated WAL & snapshot writer thread upholding structural persist-before-send.

use std::collections::HashMap;
use std::sync::mpsc as std_mpsc;

use bytes::Bytes;
use quepaxa::{Outbound, PersistId};
use tokio::sync::mpsc;
use tracing::{error, warn};

use crate::events::Ev;
use crate::transport::PeerLink;
use crate::wal::{SnapshotStore, Wal};

pub(crate) enum DiskJob {
    Persist { id: PersistId, records: Vec<Bytes>, then: Vec<Outbound>, replace: bool },
    SaveSnapshot { through: u64, core: Bytes, bytes: Bytes },
    Stop,
}

/// Persists WAL batches with group commit, releases gated outbound messages strictly after
/// `sync_all()`, and writes atomic snapshots on a dedicated OS thread.
pub(crate) fn run_disk_writer(
    mut wal: Wal,
    snapshots: SnapshotStore,
    rx: std_mpsc::Receiver<DiskJob>,
    peers: HashMap<u32, PeerLink>,
    events_tx: mpsc::Sender<Ev>,
) {
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }

        let mut appends: Vec<Bytes> = Vec::new();
        let mut then_msgs: Vec<Outbound> = Vec::new();
        let mut last_persist: Option<PersistId> = None;
        let mut ok = true;
        let mut stop = false;
        let mut snap_jobs: Vec<(u64, Bytes, Bytes)> = Vec::new();

        for job in batch {
            match job {
                DiskJob::Persist { id, records, then, replace } => {
                    if replace {
                        appends.clear();
                        ok = ok && wal.replace(&records).is_ok();
                    } else {
                        appends.extend(records);
                    }
                    then_msgs.extend(then);
                    last_persist = Some(id);
                }
                DiskJob::SaveSnapshot { through, core, bytes } => {
                    snap_jobs.push((through, core, bytes));
                }
                DiskJob::Stop => stop = true,
            }
        }

        if let Some(id) = last_persist {
            ok = ok && (appends.is_empty() || wal.append(&appends).is_ok());
            if ok {
                // Structural persist-before-send: gated messages leave only after fsync.
                for outbound in then_msgs {
                    if let Some(link) = peers.get(&outbound.to.0) {
                        link.send_outbound(outbound);
                    }
                }
            } else {
                error!("WAL persistence failed at persist id {}", id.0);
            }
            if events_tx.blocking_send(Ev::Persisted { id, ok }).is_err() || !ok {
                return;
            }
        }

        for (through, core, bytes) in snap_jobs {
            match snapshots.save(through, &bytes) {
                Ok(true) => {
                    let _ = events_tx.blocking_send(Ev::SnapshotSaved { through, core, bytes });
                }
                Ok(false) => {}
                Err(e) => warn!("snapshot save failed: {e}"),
            }
        }

        if stop {
            return;
        }
    }
}

//! Dedicated WAL & snapshot writer thread upholding structural persist-before-send.

use std::collections::HashMap;
use std::sync::mpsc as std_mpsc;

use bytes::Bytes;
use quepaxa::{Outbound, PersistId};
use tokio::sync::mpsc;
use tracing::{error, warn};

use crate::events::DiskDone;
use crate::fault::FaultState;
use crate::transport::PeerLink;
use crate::wal::{NodeSnapshot, SnapshotStore, Wal};

pub(crate) enum DiskJob {
    Persist { id: PersistId, records: Vec<Bytes>, then: Vec<Outbound>, replace: bool },
    SaveLocalSnapshot { through: u64, core: Bytes, bytes: Bytes },
    SavePeerSnapshot { snap: Box<NodeSnapshot>, bytes: Bytes },
    Stop,
}

enum SnapJob {
    Local { through: u64, core: Bytes, bytes: Bytes },
    Peer { snap: Box<NodeSnapshot>, bytes: Bytes },
}

/// Persists WAL batches with group commit, releases gated outbound messages strictly after
/// `sync_data()`, and writes atomic snapshots on a dedicated OS thread.
pub(crate) fn run_disk_writer(
    mut wal: Wal,
    snapshots: SnapshotStore,
    rx: std_mpsc::Receiver<DiskJob>,
    peers: HashMap<u32, PeerLink>,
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
        let has_persist = batch.iter().any(|j| matches!(j, DiskJob::Persist { .. }));
        let mut ok = !(has_persist && fault.take_wal_failure());
        let mut stop = false;
        let mut snap_jobs: Vec<SnapJob> = Vec::new();

        for job in batch {
            match job {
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
                DiskJob::SaveLocalSnapshot { through, core, bytes } => {
                    snap_jobs.push(SnapJob::Local { through, core, bytes });
                }
                DiskJob::SavePeerSnapshot { snap, bytes } => {
                    snap_jobs.push(SnapJob::Peer { snap, bytes });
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
            if disk_done_tx.send(DiskDone::Persisted { id, ok }).is_err() || !ok {
                return;
            }
        }

        for snap_job in snap_jobs {
            match snap_job {
                SnapJob::Local { through, core, bytes } => {
                    let saved = match snapshots.save(through, &bytes) {
                        Ok(s) => s,
                        Err(e) => {
                            warn!("local snapshot save failed: {e}");
                            false
                        }
                    };
                    // Always notify runtime so `snapshotting` is never permanently stuck.
                    if disk_done_tx
                        .send(DiskDone::LocalSnapshotDone { through, core, bytes, saved })
                        .is_err()
                    {
                        return;
                    }
                }
                SnapJob::Peer { snap, bytes } => {
                    let saved = match snapshots.save(snap.through, &bytes) {
                        Ok(_) => true,
                        Err(e) => {
                            error!(
                                "peer snapshot save failed at slot {}; refusing to install: {e}",
                                snap.through
                            );
                            false
                        }
                    };
                    // Always notify runtime so `pending_peer_snap` is cleared on failure too.
                    if disk_done_tx.send(DiskDone::PeerSnapshotDone { snap, bytes, saved }).is_err()
                    {
                        return;
                    }
                }
            }
        }

        if stop {
            return;
        }
    }
}

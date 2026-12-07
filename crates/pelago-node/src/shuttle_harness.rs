//! Shared deterministic `shuttle` harness: schedulers, in-memory storage doubles,
//! `Bell`-backed event inbox, and runtime settling helper.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::time::Instant;

use bytes::Bytes;
use pelago_mvcc::{Command, CompactReq, Store};
use quepaxa::{Config as QuepaxaConfig, Frame, NodeId, Replica, Timestamp};
use tokio::sync::mpsc as tmpsc;

use crate::auto_compactor::AutoCompaction;
use crate::events::{DiskDone, Ev, PendingWrite};
use crate::fault::FaultState;
use crate::peer_table::PeerTable;
use crate::runtime::{ReplicaRuntime, RuntimeConfig};
use crate::sync::{
    Arc, AtomicBool, Condvar, DiskDoneRx, DiskDoneTx, JobSender, Mutex, mpsc as sync_mpsc, thread,
};
use crate::wal::{SnapStorage, WalStorage};

pub(crate) fn dfs(f: impl Fn() + Send + Sync + 'static) {
    runner(shuttle::scheduler::DfsScheduler::new(None, false)).run(f);
}

pub(crate) fn pct(iterations: usize, f: impl Fn() + Send + Sync + 'static) {
    runner(shuttle::scheduler::PctScheduler::new_from_seed(7, 3, iterations)).run(f);
}

fn runner<S: shuttle::scheduler::Scheduler + 'static>(scheduler: S) -> shuttle::Runner<S> {
    let mut config = shuttle::Config::new();
    config.stack_size = 1 << 20;
    shuttle::Runner::new(scheduler, config)
}

#[derive(Default)]
pub(crate) struct MemWalState {
    pub(crate) records: Vec<Bytes>,
    pub(crate) appends: usize,
    pub(crate) replaces: usize,
}

#[derive(Clone, Default)]
pub(crate) struct MemWal {
    pub(crate) state: std::sync::Arc<std::sync::Mutex<MemWalState>>,
    pub(crate) fail_at_append: Option<usize>,
    pub(crate) fail_at_replace: Option<usize>,
    pub(crate) fail_next_append: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl WalStorage for MemWal {
    fn append(&mut self, records: &[Frame]) -> io::Result<()> {
        let mut st = self.state.lock().unwrap();
        st.appends += 1;
        if self.fail_at_append == Some(st.appends)
            || self.fail_next_append.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(io::Error::other("injected wal append failure"));
        }
        st.records.extend(records.iter().map(Frame::to_bytes));
        Ok(())
    }

    fn replace(&mut self, records: &[Frame]) -> io::Result<PathBuf> {
        let mut st = self.state.lock().unwrap();
        st.replaces += 1;
        if self.fail_at_replace == Some(st.replaces) {
            return Err(io::Error::other("injected wal replace failure"));
        }
        st.records = records.iter().map(Frame::to_bytes).collect();
        Ok(PathBuf::from(format!("mem-wal-{}.log", st.replaces)))
    }

    fn load_bootstrap_store(&self) -> Result<Option<Store>, String> {
        Ok(None)
    }
}

#[derive(Default)]
pub(crate) struct MemSnapDisk {
    pub(crate) data: Option<(u64, Bytes)>,
    pub(crate) saves: usize,
    pub(crate) fail_all: bool,
}

#[derive(Clone, Default)]
pub(crate) struct MemSnapStore {
    pub(crate) newest: Arc<Mutex<Option<u64>>>,
    pub(crate) disk: std::sync::Arc<std::sync::Mutex<MemSnapDisk>>,
}

impl MemSnapStore {
    pub(crate) fn failing() -> Self {
        Self {
            newest: Arc::new(Mutex::new(None)),
            disk: std::sync::Arc::new(std::sync::Mutex::new(MemSnapDisk {
                fail_all: true,
                ..Default::default()
            })),
        }
    }

    pub(crate) fn saved_through(&self) -> Option<u64> {
        self.disk.lock().unwrap().data.as_ref().map(|(t, _)| *t)
    }

    pub(crate) fn saved_bytes(&self) -> Option<Bytes> {
        self.disk.lock().unwrap().data.as_ref().map(|(_, b)| b.clone())
    }
}

impl SnapStorage for MemSnapStore {
    fn load(&self) -> io::Result<Option<Bytes>> {
        Ok(self.disk.lock().unwrap().data.as_ref().map(|(_, b)| b.clone()))
    }

    fn save(&self, through: u64, bytes: &[u8]) -> io::Result<bool> {
        let mut newest = self.newest.lock().expect("snap lock poisoned");
        if newest.is_some_and(|n| n >= through) {
            return Ok(false);
        }
        let mut disk = self.disk.lock().unwrap();
        if disk.fail_all {
            return Err(io::Error::other("injected snapshot save failure"));
        }
        disk.saves += 1;
        disk.data = Some((through, Bytes::copy_from_slice(bytes)));
        *newest = Some(through);
        Ok(true)
    }

    fn mark_loaded(&self, through: u64) {
        let mut newest = self.newest.lock().expect("snap lock poisoned");
        *newest = Some(newest.map_or(through, |n| n.max(through)));
    }
}

#[derive(Default)]
pub(crate) struct BellState {
    rung: bool,
    waiting: bool,
}

#[derive(Default)]
pub(crate) struct Bell {
    state: Mutex<BellState>,
    cond: Condvar,
}

impl Wake for Bell {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let waiting = {
            let mut st = self.state.lock().expect("bell lock poisoned");
            st.rung = true;
            st.waiting
        };
        if waiting {
            self.cond.notify_one();
        }
    }
}

impl Bell {
    pub(crate) fn wait(&self) {
        let mut st = self.state.lock().expect("bell lock poisoned");
        st.waiting = true;
        while !st.rung {
            st = self.cond.wait(st).expect("bell lock poisoned");
        }
        *st = BellState::default();
    }
}

pub(crate) struct ShuttleInbox {
    events_rx: tmpsc::Receiver<Ev>,
    disk_done_rx: DiskDoneRx,
    shutdown: Arc<AtomicBool>,
    bell: std::sync::Arc<Bell>,
    waker: Waker,
    disk_done_open: bool,
}

impl ShuttleInbox {
    pub(crate) fn new(
        events_rx: tmpsc::Receiver<Ev>,
        disk_done_rx: DiskDoneRx,
        shutdown: Arc<AtomicBool>,
    ) -> (Self, std::sync::Arc<Bell>) {
        let bell = std::sync::Arc::new(Bell::default());
        let waker = Waker::from(std::sync::Arc::clone(&bell));
        (
            Self {
                events_rx,
                disk_done_rx,
                shutdown,
                bell: std::sync::Arc::clone(&bell),
                waker,
                disk_done_open: true,
            },
            bell,
        )
    }

    pub(crate) fn drain_ready(&mut self, rt: &mut ReplicaRuntime, events: &mut Vec<Ev>) -> bool {
        if self.shutdown.load(crate::sync::Ordering::Acquire) {
            return true;
        }
        let mut saw_shutdown = false;
        while let Ok(done) = self.disk_done_rx.try_recv() {
            rt.handle_disk_done(done);
        }
        while let Ok(ev) = self.events_rx.try_recv() {
            if matches!(ev, Ev::Shutdown) {
                saw_shutdown = true;
                break;
            }
            events.push(ev);
        }
        saw_shutdown
    }

    pub(crate) fn wait_next(&mut self, events: &mut Vec<Ev>, done_buf: &mut Vec<DiskDone>) -> bool {
        let mut cx = Context::from_waker(&self.waker);
        loop {
            if self.shutdown.load(crate::sync::Ordering::Acquire) {
                return true;
            }
            while let Ok(ev) = self.events_rx.try_recv() {
                if matches!(ev, Ev::Shutdown) {
                    return true;
                }
                events.push(ev);
            }
            if !events.is_empty() {
                return false;
            }
            if self.disk_done_open {
                let poll_done = {
                    let fut = self.disk_done_rx.recv();
                    std::pin::pin!(fut).poll(&mut cx)
                };
                match poll_done {
                    Poll::Ready(Some(done)) => {
                        done_buf.push(done);
                        while let Ok(more) = self.disk_done_rx.try_recv() {
                            done_buf.push(more);
                        }
                        return false;
                    }
                    Poll::Ready(None) => self.disk_done_open = false,
                    Poll::Pending => {}
                }
            }
            match self.events_rx.poll_recv(&mut cx) {
                Poll::Ready(Some(Ev::Shutdown) | None) => return true,
                Poll::Ready(Some(ev)) => {
                    events.push(ev);
                    return false;
                }
                Poll::Pending => {
                    if self.shutdown.load(crate::sync::Ordering::Acquire)
                        || (!self.disk_done_open && self.events_rx.is_closed())
                    {
                        return true;
                    }
                    self.bell.wait();
                }
            }
        }
    }
}

pub(crate) fn signal_shutdown(shutdown: &AtomicBool, bell: &std::sync::Arc<Bell>) {
    shutdown.store(true, crate::sync::Ordering::Release);
    bell.wake_by_ref();
}

pub(crate) fn empty_peers(tokio_handle: tokio::runtime::Handle) -> PeerTable {
    PeerTable::new(0, &HashMap::new(), None, FaultState::default(), tokio_handle)
}

fn runtime_cfg(snapshot_every: u64, auto_compaction: Option<AutoCompaction>) -> RuntimeConfig {
    RuntimeConfig {
        cluster_id: [0x11; 16],
        id: 0,
        peer_urls: HashMap::new(),
        client_urls: HashMap::new(),
        snapshot_every,
        snapshot_wal_bytes: 0,
        snapshot_min_interval: Duration::ZERO,
        progress_notify_interval: Duration::from_secs(60),
        quota_backend_bytes: 0,
        auto_compaction,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_runtime(
    tokio_handle: tokio::runtime::Handle,
    wal: MemWal,
    snaps: MemSnapStore,
    snapshot_every: u64,
    auto_compaction: Option<AutoCompaction>,
    bounded_disk_tx: bool,
    disk_done_tx: DiskDoneTx,
    fault: FaultState,
    fenced_flag: Arc<AtomicBool>,
) -> (ReplicaRuntime, thread::JoinHandle<()>, thread::JoinHandle<()>) {
    let qcfg = QuepaxaConfig::new([0x11; 16], NodeId(0), vec![NodeId(0)], [0x22; 32]);
    let replica = Replica::new(qcfg, Vec::new(), Timestamp(0)).unwrap();
    let (disk_tx, disk_rx) = if bounded_disk_tx {
        let (tx, rx) = sync_mpsc::sync_channel(1);
        (JobSender::bounded(tx), rx)
    } else {
        let (tx, rx) = sync_mpsc::channel();
        (JobSender::unbounded(tx), rx)
    };
    let (raw_snap_tx, snap_rx) = sync_mpsc::channel();
    ReplicaRuntime::with_storage(
        runtime_cfg(snapshot_every, auto_compaction),
        replica,
        wal,
        snaps,
        empty_peers(tokio_handle),
        (disk_tx, disk_rx),
        (JobSender::unbounded(raw_snap_tx), snap_rx),
        disk_done_tx,
        fault,
        fenced_flag,
    )
    .unwrap()
}

pub(crate) fn drive_until_settled(
    rt: &mut ReplicaRuntime,
    done_rx: &mut DiskDoneRx,
    max_steps: usize,
    tick_compactor: bool,
) {
    for _ in 0..max_steps {
        while let Ok(d) = done_rx.try_recv() {
            rt.handle_disk_done(d);
        }
        rt.step_background_compaction();
        if tick_compactor {
            let now_inst = Instant::now() + Duration::from_millis(250);
            if let Some(target_rev) = rt.auto_compactor.tick(
                now_inst,
                rt.store.revision(),
                rt.store.compacted_revision(),
                true,
            ) {
                let now = rt.now_ts();
                match rt
                    .replica
                    .propose(now, Command::Compact(CompactReq { revision: target_rev }).encode())
                {
                    Ok(id) => {
                        rt.pending_writes.insert(id, PendingWrite::AutoCompact);
                        rt.drain_actions();
                    }
                    Err(_) => rt.auto_compactor.on_finished(),
                }
            }
        }
        rt.maybe_schedule_snapshot();
        rt.flush_pending_disk();

        let idle = rt.pending_writes.is_empty()
            && rt.deferred_writes.is_empty()
            && rt.pending_reads.is_empty()
            && rt.deferred_reads.is_empty()
            && rt.pending_disk.is_none()
            && !rt.store.has_pending_compaction()
            && !rt.snapshotting;
        if idle {
            return;
        }
        if let Some(d) = done_rx.recv_sync() {
            rt.handle_disk_done(d);
        } else {
            return;
        }
    }
    panic!("shuttle runtime did not settle within {max_steps} steps");
}

//! TCP peer mesh transport with traffic-class separation (`Control`, `Consensus`, `Bulk`),
//! optional TLS/mTLS, and dedicated reliable latest-wins peer snapshot delivery.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{Outbound, OutboundClass};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{debug, warn};

use crate::fault::FaultState;
pub(crate) use crate::peer_frame::PeerFrame;
use crate::peer_frame::{OutboundConn, WireFrame, sleep_or_shutdown, wait_shutdown};
#[cfg(all(test, not(feature = "shuttle")))]
use crate::sim_net::{SimStream, TurmoilNetConfig};
use crate::tls::PeerTlsState;

/// Maximum framed peer message size (64 MiB).
pub(crate) const MAX_FRAME_LEN: usize = 64 << 20;

const CHANNEL_CAP: usize = 1024;
const RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
const SNAPSHOT_MAX_BACKOFF: Duration = Duration::from_secs(1);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Selects the underlying TCP transport used by [`PeerLink`] and [`PeerTable`].
#[derive(Clone, Default)]
pub(crate) enum PeerDialer {
    #[default]
    Tokio,
    #[cfg(all(test, not(feature = "shuttle")))]
    Turmoil(TurmoilNetConfig),
}

/// Latest-wins pending snapshot buffer so large snapshots are never dropped by burst traffic
/// and never queue unbounded copies in memory.
struct SnapshotSlot {
    seq: AtomicU64,
    pending: Mutex<Option<(u64, WireFrame)>>,
    notify: Notify,
}

impl SnapshotSlot {
    fn new() -> Self {
        Self { seq: AtomicU64::new(0), pending: Mutex::new(None), notify: Notify::new() }
    }

    fn push(&self, encoded: WireFrame) {
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        *self.pending.lock().expect("snapshot slot lock poisoned") = Some((seq, encoded));
        self.notify.notify_one();
    }

    fn peek(&self) -> Option<(u64, WireFrame)> {
        self.pending.lock().expect("snapshot slot lock poisoned").clone()
    }

    fn clear_if_seq(&self, seq: u64) {
        let mut guard = self.pending.lock().expect("snapshot slot lock poisoned");
        if guard.as_ref().is_some_and(|(s, _)| *s == seq) {
            *guard = None;
        }
    }
}

/// Non-blocking outbound sender to one peer, split by traffic class plus a dedicated reliable
/// latest-wins lane for bulk snapshot responses.
#[derive(Clone)]
pub(crate) struct PeerLink {
    peer_id: u32,
    control: mpsc::Sender<WireFrame>,
    consensus: mpsc::Sender<WireFrame>,
    bulk: mpsc::Sender<WireFrame>,
    snapshot: Arc<SnapshotSlot>,
    fault: FaultState,
}

impl PeerLink {
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) fn spawn(
        peer_id: u32,
        addr: SocketAddr,
        tls: Option<PeerTlsState>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> Self {
        Self::spawn_with_dialer(peer_id, addr, tls, shutdown, fault, PeerDialer::Tokio, rt)
    }

    pub(crate) fn spawn_with_dialer(
        peer_id: u32,
        addr: SocketAddr,
        tls: Option<PeerTlsState>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        dialer: PeerDialer,
        rt: &tokio::runtime::Handle,
    ) -> Self {
        let (c_tx, c_rx) = mpsc::channel(CHANNEL_CAP);
        let (m_tx, m_rx) = mpsc::channel(CHANNEL_CAP);
        let (b_tx, b_rx) = mpsc::channel(CHANNEL_CAP);
        let snapshot = Arc::new(SnapshotSlot::new());

        match dialer {
            PeerDialer::Tokio => {
                let dial = move || async move {
                    let s = TcpStream::connect(addr).await?;
                    let _ = s.set_nodelay(true);
                    Ok(s)
                };
                rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, c_rx, shutdown.clone()));
                rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, m_rx, shutdown.clone()));
                rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, b_rx, shutdown.clone()));
                rt.spawn(snapshot_writer_loop(
                    peer_id,
                    addr,
                    tls,
                    dial,
                    Arc::clone(&snapshot),
                    fault.clone(),
                    shutdown,
                ));
            }
            #[cfg(all(test, not(feature = "shuttle")))]
            PeerDialer::Turmoil(cfg) => {
                let free = Arc::new(Mutex::new(tokio::time::Instant::now()));
                let dial = move || {
                    let free = Arc::clone(&free);
                    let rate = cfg.link_rate_bytes_per_sec;
                    async move {
                        let s = turmoil::net::TcpStream::connect(addr).await?;
                        let _ = s.set_nodelay(true);
                        Ok(SimStream::new(s, rate, free))
                    }
                };
                rt.spawn(writer_loop(
                    peer_id,
                    addr,
                    tls.clone(),
                    dial.clone(),
                    c_rx,
                    shutdown.clone(),
                ));
                rt.spawn(writer_loop(
                    peer_id,
                    addr,
                    tls.clone(),
                    dial.clone(),
                    m_rx,
                    shutdown.clone(),
                ));
                rt.spawn(writer_loop(
                    peer_id,
                    addr,
                    tls.clone(),
                    dial.clone(),
                    b_rx,
                    shutdown.clone(),
                ));
                rt.spawn(snapshot_writer_loop(
                    peer_id,
                    addr,
                    tls,
                    dial,
                    Arc::clone(&snapshot),
                    fault.clone(),
                    shutdown,
                ));
            }
        }
        Self { peer_id, control: c_tx, consensus: m_tx, bulk: b_tx, snapshot, fault }
    }

    pub(crate) fn send_outbound(&self, outbound: Outbound) {
        let class = outbound.class();
        self.send_raw(PeerFrame::Consensus(outbound.bytes).into_wire(), class);
    }

    pub(crate) fn send_frame(&self, frame: PeerFrame, class: OutboundClass) {
        let is_snap = matches!(frame, PeerFrame::SnapshotResponse { .. });
        let wire = frame.into_wire();
        if wire.body_len() > MAX_FRAME_LEN {
            warn!(
                "peer {} dropping oversized frame ({} bytes > MAX_FRAME_LEN)",
                self.peer_id,
                wire.body_len()
            );
            return;
        }
        if is_snap {
            self.snapshot.push(wire);
        } else {
            self.send_raw(wire, class);
        }
    }

    fn send_raw(&self, encoded: WireFrame, class: OutboundClass) {
        if self.fault.is_peer_blocked(self.peer_id) {
            return;
        }
        let tx = match class {
            OutboundClass::Control => &self.control,
            OutboundClass::Bulk => &self.bulk,
            _ => &self.consensus,
        };
        if let Err(mpsc::error::TrySendError::Full(_)) = tx.try_send(encoded) {
            debug!("peer {} outbound queue {:?} full; dropping frame", self.peer_id, class);
        }
    }
}

/// Manages the inbound TCP/TLS peer listener.
pub(crate) struct PeerMesh {
    pub(crate) listen_addr: SocketAddr,
}

impl PeerMesh {
    /// Binds `listen_addr` synchronously on `rt` and spawns the inbound peer accept loop.
    pub(crate) fn start(
        listen_addr: SocketAddr,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> std::io::Result<Self> {
        let std_listener = std::net::TcpListener::bind(listen_addr)?;
        std_listener.set_nonblocking(true)?;
        let actual_addr = std_listener.local_addr()?;

        let accept_shutdown = shutdown;
        let accept_fault = fault;
        rt.spawn(async move {
            let listener = match TcpListener::from_std(std_listener) {
                Ok(l) => l,
                Err(e) => {
                    warn!("peer listener failed: {e}");
                    return;
                }
            };
            let mut sd = accept_shutdown;
            loop {
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut sd) => break,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            let _ = stream.set_nodelay(true);
                            spawn_inbound_reader(
                                stream,
                                inbound_tx.clone(),
                                sd.clone(),
                                accept_fault.clone(),
                                tls.clone(),
                            );
                        }
                        Err(e) => {
                            debug!("peer accept error: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    },
                }
            }
        });

        Ok(Self { listen_addr: actual_addr })
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) async fn start_turmoil(
        port: u16,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        mut shutdown: watch::Receiver<bool>,
        fault: FaultState,
    ) -> std::io::Result<Self> {
        let listener = turmoil::net::TcpListener::bind(("0.0.0.0", port)).await?;
        let listen_addr = listener.local_addr()?;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut shutdown) => break,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            let _ = stream.set_nodelay(true);
                            spawn_inbound_reader(
                                stream,
                                inbound_tx.clone(),
                                shutdown.clone(),
                                fault.clone(),
                                tls.clone(),
                            );
                        }
                        Err(e) => {
                            debug!("turmoil peer accept error: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    },
                }
            }
        });
        Ok(Self { listen_addr })
    }
}

fn spawn_inbound_reader<S: AsyncRead + AsyncWrite + Send + Unpin + 'static>(
    stream: S,
    tx: mpsc::Sender<PeerFrame>,
    conn_sd: watch::Receiver<bool>,
    conn_fault: FaultState,
    conn_tls: Option<PeerTlsState>,
) {
    tokio::spawn(async move {
        if let Some(tls_state) = conn_tls {
            match tokio::time::timeout(Duration::from_secs(5), tls_state.acceptor.accept(stream))
                .await
            {
                Ok(Ok(s)) => reader_loop(s, tx, conn_sd, conn_fault).await,
                Ok(Err(e)) => debug!("peer TLS accept error: {e}"),
                Err(_) => debug!("peer TLS accept timed out"),
            }
        } else {
            reader_loop(stream, tx, conn_sd, conn_fault).await;
        }
    });
}

async fn writer_loop<S, F, Fut>(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    dial: F,
    mut rx: mpsc::Receiver<WireFrame>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
    F: Fn() -> Fut,
    Fut: Future<Output = std::io::Result<S>>,
{
    let mut conn: Option<OutboundConn<S>> = None;
    let mut tls_scratch = Vec::new();
    let mut batch = Vec::with_capacity(64);
    loop {
        let first = tokio::select! {
            biased;
            _ = shutdown.wait_for(|v| *v) => return,
            msg = rx.recv() => match msg {
                Some(m) => m,
                None => return,
            }
        };

        batch.clear();
        batch.push(first);
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(m) => batch.push(m),
                Err(_) => break,
            }
        }

        if conn.is_none() {
            match OutboundConn::connect(addr, tls.as_ref(), &dial).await {
                Ok(s) => conn = Some(s),
                Err(e) => {
                    debug!("peer {peer_id} connect error: {e}");
                    if sleep_or_shutdown(&mut shutdown, RECONNECT_BACKOFF).await {
                        return;
                    }
                    continue;
                }
            }
        }

        if let Some(stream) = conn.as_mut() {
            let res = tokio::select! {
                biased;
                _ = shutdown.wait_for(|v| *v) => return,
                r = stream.write_batch_timed(&batch, &mut tls_scratch, WRITE_TIMEOUT) => r,
            };
            if let Err(e) = res {
                debug!("peer {peer_id} write error: {e}");
                conn = None;
            }
        }
    }
}

async fn snapshot_writer_loop<S, F, Fut>(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    dial: F,
    slot: Arc<SnapshotSlot>,
    fault: FaultState,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
    F: Fn() -> Fut,
    Fut: Future<Output = std::io::Result<S>>,
{
    let mut conn: Option<OutboundConn<S>> = None;
    let mut backoff = RECONNECT_BACKOFF;
    loop {
        if *shutdown.borrow() {
            return;
        }
        let Some((seq, frame)) = slot.peek() else {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|v| *v) => return,
                () = slot.notify.notified() => {}
            }
            continue;
        };

        if fault.is_peer_blocked(peer_id) {
            conn = None;
            if sleep_or_shutdown(&mut shutdown, backoff).await {
                return;
            }
            backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
            continue;
        }

        if conn.is_none() {
            match OutboundConn::connect(addr, tls.as_ref(), &dial).await {
                Ok(s) => {
                    conn = Some(s);
                    backoff = RECONNECT_BACKOFF;
                }
                Err(e) => {
                    debug!("peer {peer_id} snapshot connect error: {e}");
                    if sleep_or_shutdown(&mut shutdown, backoff).await {
                        return;
                    }
                    backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
                    continue;
                }
            }
        }

        if let Some(stream) = conn.as_mut() {
            let mut pace_sd = shutdown.clone();
            let write_res = tokio::select! {
                biased;
                _ = shutdown.wait_for(|v| *v) => return,
                r = stream.write_snapshot_paced(&frame, WRITE_TIMEOUT, &mut pace_sd) => r,
            };
            match write_res {
                Ok(true) => {
                    slot.clear_if_seq(seq);
                    backoff = RECONNECT_BACKOFF;
                }
                Ok(false) => return,
                Err(e) => {
                    debug!("peer {peer_id} snapshot write error: {e}");
                    conn = None;
                    if sleep_or_shutdown(&mut shutdown, backoff).await {
                        return;
                    }
                    backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
                }
            }
        }
    }
}

async fn reader_loop<S: AsyncRead + Unpin>(
    stream: S,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    let mut stream = BufReader::with_capacity(64 * 1024, stream);
    let mut len_buf = [0u8; 4];
    loop {
        let read_res = tokio::select! {
            biased;
            _ = shutdown.wait_for(|v| *v) => return,
            r = stream.read_exact(&mut len_buf) => r,
        };
        if read_res.is_err() {
            return;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_FRAME_LEN {
            return;
        }
        let mut payload = vec![0u8; len];
        let body_ok = tokio::select! {
            biased;
            _ = shutdown.wait_for(|v| *v) => return,
            r = stream.read_exact(&mut payload) => r.is_ok(),
        };
        if !body_ok {
            return;
        }
        let Some(frame) = PeerFrame::decode(Bytes::from(payload)) else {
            return;
        };
        if fault.is_isolated() {
            continue;
        }
        if tx.send(frame).await.is_err() {
            return;
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "transport_tests.rs"]
mod tests;

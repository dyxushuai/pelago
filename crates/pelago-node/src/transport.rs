//! TCP peer mesh transport with traffic-class separation (`Control`, `Consensus`, `Bulk`),
//! optional TLS/mTLS, and dedicated reliable latest-wins peer snapshot delivery.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use quepaxa::{Outbound, OutboundClass};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, watch};
use tokio_rustls::client::TlsStream as ClientTlsStream;
use tracing::{debug, warn};

use crate::fault::FaultState;
use crate::tls::PeerTlsState;

/// Maximum framed peer message size (64 MiB).
pub(crate) const MAX_FRAME_LEN: usize = 64 << 20;

const CHANNEL_CAP: usize = 1024;
const RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
const SNAPSHOT_MAX_BACKOFF: Duration = Duration::from_secs(1);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Wire frame exchanged between pelago peer nodes over TCP (or TLS).
#[derive(Clone, Debug)]
pub(crate) enum PeerFrame {
    /// QuePaxa consensus protocol message.
    Consensus(Bytes),
    /// Request the peer's latest node snapshot (`from` is the requester's node ID).
    SnapshotRequest { from: u32 },
    /// Response carrying an encoded node snapshot (`from` is the sender's node ID).
    SnapshotResponse { from: u32, data: Bytes },
}

impl PeerFrame {
    fn encode(&self) -> Bytes {
        let (tag, from, payload): (u8, Option<u32>, &[u8]) = match self {
            Self::Consensus(b) => (1, None, b),
            Self::SnapshotRequest { from } => (2, Some(*from), &[]),
            Self::SnapshotResponse { from, data } => (3, Some(*from), data),
        };
        let extra = if from.is_some() { 4 } else { 0 };
        let body_len = 1 + extra + payload.len();
        let mut buf = BytesMut::with_capacity(4 + body_len);
        buf.put_u32_le(u32::try_from(body_len).expect("frame exceeds u32::MAX"));
        buf.put_u8(tag);
        if let Some(id) = from {
            buf.put_u32_le(id);
        }
        buf.put_slice(payload);
        buf.freeze()
    }

    fn decode(raw: Bytes) -> Option<Self> {
        let (&tag, rest) = raw.split_first()?;
        match tag {
            1 => Some(Self::Consensus(raw.slice(1..))),
            2 if rest.len() == 4 => {
                let from = u32::from_le_bytes(rest.try_into().ok()?);
                Some(Self::SnapshotRequest { from })
            }
            3 if rest.len() >= 4 => {
                let from = u32::from_le_bytes(rest[..4].try_into().ok()?);
                Some(Self::SnapshotResponse { from, data: raw.slice(5..) })
            }
            _ => None,
        }
    }
}

/// Latest-wins pending snapshot buffer so large snapshots are never dropped by burst traffic
/// and never queue unbounded copies in memory.
struct SnapshotSlot {
    seq: AtomicU64,
    pending: Mutex<Option<(u64, Bytes)>>,
    notify: Notify,
}

impl SnapshotSlot {
    fn new() -> Self {
        Self { seq: AtomicU64::new(0), pending: Mutex::new(None), notify: Notify::new() }
    }

    fn push(&self, encoded: Bytes) {
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        *self.pending.lock().expect("snapshot slot lock poisoned") = Some((seq, encoded));
        self.notify.notify_one();
    }

    fn peek(&self) -> Option<(u64, Bytes)> {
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
    control: mpsc::Sender<Bytes>,
    consensus: mpsc::Sender<Bytes>,
    bulk: mpsc::Sender<Bytes>,
    snapshot: Arc<SnapshotSlot>,
    fault: FaultState,
}

impl PeerLink {
    pub(crate) fn spawn(
        peer_id: u32,
        addr: SocketAddr,
        tls: Option<PeerTlsState>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> Self {
        let (c_tx, c_rx) = mpsc::channel(CHANNEL_CAP);
        let (m_tx, m_rx) = mpsc::channel(CHANNEL_CAP);
        let (b_tx, b_rx) = mpsc::channel(CHANNEL_CAP);
        let snapshot = Arc::new(SnapshotSlot::new());

        rt.spawn(writer_loop(peer_id, addr, tls.clone(), c_rx, shutdown.clone()));
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), m_rx, shutdown.clone()));
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), b_rx, shutdown.clone()));
        rt.spawn(snapshot_writer_loop(
            peer_id,
            addr,
            tls,
            Arc::clone(&snapshot),
            fault.clone(),
            shutdown,
        ));
        Self { peer_id, control: c_tx, consensus: m_tx, bulk: b_tx, snapshot, fault }
    }

    pub(crate) fn send_outbound(&self, outbound: Outbound) {
        let class = outbound.class();
        let encoded = PeerFrame::Consensus(outbound.bytes).encode();
        self.send_raw(encoded, class);
    }

    pub(crate) fn send_frame(&self, frame: PeerFrame, class: OutboundClass) {
        let encoded = frame.encode();
        if encoded.len() > 4 + MAX_FRAME_LEN {
            warn!(
                "peer {} dropping oversized frame ({} bytes > MAX_FRAME_LEN)",
                self.peer_id,
                encoded.len() - 4
            );
            return;
        }
        if matches!(frame, PeerFrame::SnapshotResponse { .. }) {
            self.snapshot.push(encoded);
        } else {
            self.send_raw(encoded, class);
        }
    }

    fn send_raw(&self, encoded: Bytes, class: OutboundClass) {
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

/// Manages the inbound TCP/TLS listener and outbound links to every peer.
pub(crate) struct PeerMesh {
    #[allow(dead_code)]
    pub(crate) links: HashMap<u32, PeerLink>,
    pub(crate) listen_addr: SocketAddr,
}

impl PeerMesh {
    /// Binds `listen_addr` synchronously on `rt` and spawns inbound + outbound peer tasks.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        me: u32,
        listen_addr: SocketAddr,
        peers: &HashMap<u32, SocketAddr>,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> std::io::Result<Self> {
        let std_listener = std::net::TcpListener::bind(listen_addr)?;
        std_listener.set_nonblocking(true)?;
        let actual_addr = std_listener.local_addr()?;

        let mut links = HashMap::with_capacity(peers.len());
        for (&id, &addr) in peers {
            if id != me {
                links.insert(
                    id,
                    PeerLink::spawn(id, addr, tls.clone(), shutdown.clone(), fault.clone(), rt),
                );
            }
        }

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
                    () = wait_shutdown(&mut sd) => break,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            let _ = stream.set_nodelay(true);
                            let (tx, conn_sd, conn_fault, conn_tls) =
                                (inbound_tx.clone(), sd.clone(), accept_fault.clone(), tls.clone());
                            tokio::spawn(async move {
                                if let Some(tls_state) = conn_tls {
                                    match tokio::time::timeout(
                                        Duration::from_secs(5),
                                        tls_state.acceptor.accept(stream),
                                    )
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
                        Err(e) => {
                            debug!("peer accept error: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    },
                }
            }
        });

        Ok(Self { links, listen_addr: actual_addr })
    }
}

enum OutboundConn {
    Plain(TcpStream),
    Tls(Box<ClientTlsStream<TcpStream>>),
}

impl OutboundConn {
    async fn connect(addr: SocketAddr, tls: Option<&PeerTlsState>) -> std::io::Result<Self> {
        let stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
        let _ = stream.set_nodelay(true);
        if let Some(tls_state) = tls {
            let server_name = tls_state.server_name_for(addr);
            let tls_stream = tokio::time::timeout(
                Duration::from_secs(5),
                tls_state.connector.connect(server_name, stream),
            )
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS timeout"))??;
            Ok(Self::Tls(Box::new(tls_stream)))
        } else {
            Ok(Self::Plain(stream))
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.write_all(buf).await,
            Self::Tls(s) => s.write_all(buf).await,
        }
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush().await,
            Self::Tls(s) => s.flush().await,
        }
    }
    async fn write_batch_timed(
        &mut self,
        frames: &[Bytes],
        timeout: Duration,
    ) -> std::io::Result<()> {
        tokio::time::timeout(timeout, async {
            for f in frames {
                self.write_all(f).await?;
            }
            self.flush().await
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "peer write timeout"))?
    }
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|v| *v).await;
}

async fn sleep_or_shutdown(shutdown: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    tokio::select! {
        () = wait_shutdown(shutdown) => true,
        () = tokio::time::sleep(dur) => false,
    }
}

async fn writer_loop(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    mut rx: mpsc::Receiver<Bytes>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut conn: Option<OutboundConn> = None;
    loop {
        let first = tokio::select! {
            _ = shutdown.wait_for(|v| *v) => return,
            msg = rx.recv() => match msg {
                Some(m) => m,
                None => return,
            }
        };

        let mut batch = vec![first];
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(m) => batch.push(m),
                Err(_) => break,
            }
        }

        if conn.is_none() {
            match OutboundConn::connect(addr, tls.as_ref()).await {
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
                _ = shutdown.wait_for(|v| *v) => return,
                r = stream.write_batch_timed(&batch, WRITE_TIMEOUT) => r,
            };
            if let Err(e) = res {
                debug!("peer {peer_id} write error: {e}");
                conn = None;
            }
        }
    }
}

async fn snapshot_writer_loop(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    slot: Arc<SnapshotSlot>,
    fault: FaultState,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut conn: Option<OutboundConn> = None;
    let mut backoff = RECONNECT_BACKOFF;
    loop {
        if *shutdown.borrow() {
            return;
        }
        let Some((seq, frame)) = slot.peek() else {
            tokio::select! {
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
            match OutboundConn::connect(addr, tls.as_ref()).await {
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
            let write_res = tokio::select! {
                _ = shutdown.wait_for(|v| *v) => return,
                r = stream.write_batch_timed(std::slice::from_ref(&frame), SNAPSHOT_WRITE_TIMEOUT) => r,
            };
            match write_res {
                Ok(()) => {
                    slot.clear_if_seq(seq);
                    backoff = RECONNECT_BACKOFF;
                }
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
    mut stream: S,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    let mut len_buf = [0u8; 4];
    loop {
        let read_res = tokio::select! {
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

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;

//! TCP peer mesh transport with traffic-class separation (`Control`, `Consensus`, `Bulk`)
//! and peer snapshot transfer.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use quepaxa::{Outbound, OutboundClass};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use crate::fault::FaultState;

/// Maximum framed peer message size (64 MiB).
pub(crate) const MAX_FRAME_LEN: usize = 64 << 20;

const CHANNEL_CAP: usize = 1024;
const RECONNECT_BACKOFF: Duration = Duration::from_millis(100);

/// Wire frame exchanged between pelago peer nodes over TCP.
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

/// Non-blocking outbound sender to one peer, split by traffic class to avoid head-of-line blocking.
#[derive(Clone)]
pub(crate) struct PeerLink {
    peer_id: u32,
    control: mpsc::Sender<Bytes>,
    consensus: mpsc::Sender<Bytes>,
    bulk: mpsc::Sender<Bytes>,
    fault: FaultState,
}

impl PeerLink {
    pub(crate) fn spawn(
        peer_id: u32,
        addr: SocketAddr,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> Self {
        let (c_tx, c_rx) = mpsc::channel(CHANNEL_CAP);
        let (m_tx, m_rx) = mpsc::channel(CHANNEL_CAP);
        let (b_tx, b_rx) = mpsc::channel(CHANNEL_CAP);
        rt.spawn(writer_loop(peer_id, addr, c_rx, shutdown.clone()));
        rt.spawn(writer_loop(peer_id, addr, m_rx, shutdown.clone()));
        rt.spawn(writer_loop(peer_id, addr, b_rx, shutdown));
        Self { peer_id, control: c_tx, consensus: m_tx, bulk: b_tx, fault }
    }

    pub(crate) fn send_outbound(&self, outbound: Outbound) {
        let class = outbound.class();
        let encoded = PeerFrame::Consensus(outbound.bytes).encode();
        self.send_raw(encoded, class);
    }

    pub(crate) fn send_frame(&self, frame: PeerFrame, class: OutboundClass) {
        self.send_raw(frame.encode(), class);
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
        let _ = tx.try_send(encoded);
    }
}

/// Manages the inbound TCP listener and outbound links to every peer.
pub(crate) struct PeerMesh {
    pub(crate) links: HashMap<u32, PeerLink>,
    pub(crate) listen_addr: SocketAddr,
}

impl PeerMesh {
    /// Binds `listen_addr` synchronously on `rt` and spawns inbound + outbound peer tasks.
    pub(crate) fn start(
        me: u32,
        listen_addr: SocketAddr,
        peers: &HashMap<u32, SocketAddr>,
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
                links.insert(id, PeerLink::spawn(id, addr, shutdown.clone(), fault.clone(), rt));
            }
        }

        let accept_shutdown = shutdown.clone();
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
                    _ = sd.changed() => {
                        if *sd.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let _ = stream.set_nodelay(true);
                                let tx = inbound_tx.clone();
                                let conn_sd = sd.clone();
                                let conn_fault = accept_fault.clone();
                                tokio::spawn(reader_loop(stream, tx, conn_sd, conn_fault));
                            }
                            Err(e) => {
                                debug!("peer accept error: {e}");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self { links, listen_addr: actual_addr })
    }
}

async fn writer_loop(
    peer_id: u32,
    addr: SocketAddr,
    mut rx: mpsc::Receiver<Bytes>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut conn: Option<TcpStream> = None;
    loop {
        let first = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
                continue;
            }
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
            match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    conn = Some(s);
                }
                _ => {
                    tokio::time::sleep(RECONNECT_BACKOFF).await;
                    continue;
                }
            }
        }

        if let Some(stream) = conn.as_mut() {
            for frame in batch {
                if let Err(e) = stream.write_all(&frame).await {
                    debug!("peer {peer_id} write error: {e}");
                    conn = None;
                    break;
                }
            }
        }
    }
}

async fn reader_loop(
    mut stream: TcpStream,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    let mut len_buf = [0u8; 4];
    loop {
        let read_res = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return;
                }
                continue;
            }
            res = stream.read_exact(&mut len_buf) => res,
        };
        if read_res.is_err() {
            return;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_FRAME_LEN {
            return;
        }
        let mut payload = vec![0u8; len];
        if stream.read_exact(&mut payload).await.is_err() {
            return;
        }
        if fault.is_isolated() {
            continue;
        }
        if let Some(frame) = PeerFrame::decode(Bytes::from(payload))
            && tx.send(frame).await.is_err()
        {
            return;
        }
    }
}

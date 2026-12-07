//! QUIC peer mesh (`quinn`, TLS 1.3 mTLS): one connection per peer with four isolated
//! unidirectional streams (`Control`, `Consensus`, `Bulk`, `Snapshot`), zero-copy
//! `write_chunks`, and bounded length-prefixed reads.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{
    ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig, TransportConfig,
};
use tokio::sync::{Mutex, mpsc, watch};
use tracing::debug;

use super::{
    MAX_FRAME_LEN, PeerFrame, RECONNECT_BACKOFF, SNAPSHOT_MAX_BACKOFF, SnapshotSlot, WRITE_TIMEOUT,
};
use crate::NodeError;
use crate::fault::FaultState;
use crate::peer_frame::{SNAPSHOT_CHUNK, WireFrame, sleep_or_shutdown, wait_shutdown};
use crate::tls::PeerTlsState;

pub(super) struct QuicEndpoint {
    endpoint: Endpoint,
    accept_task: Option<tokio::task::JoinHandle<()>>,
}

impl QuicEndpoint {
    pub(super) async fn shutdown(mut self) {
        self.endpoint.close(0u32.into(), b"shutdown");
        if let Some(task) = self.accept_task.take() {
            task.abort();
            let _ = task.await;
        }
        let _ = tokio::time::timeout(Duration::from_millis(500), self.endpoint.wait_idle()).await;
        drop(self);
        tokio::task::yield_now().await;
    }
}

impl Drop for QuicEndpoint {
    fn drop(&mut self) {
        self.endpoint.close(0u32.into(), b"shutdown");
        if let Some(task) = self.accept_task.take() {
            task.abort();
        }
    }
}

#[derive(Clone)]
pub(crate) struct QuicPeerDialer {
    endpoint: Endpoint,
    client_cfg: ClientConfig,
    tls: PeerTlsState,
}

#[derive(Default)]
struct ConnState {
    conn: Option<(u64, Connection)>,
    next_gen: u64,
}

struct PeerConn {
    dialer: QuicPeerDialer,
    addr: SocketAddr,
    state: Mutex<ConnState>,
}

impl PeerConn {
    async fn get_or_connect(&self) -> io::Result<(u64, Connection)> {
        {
            let guard = self.state.lock().await;
            if let Some((gen_id, ref c)) = guard.conn
                && c.close_reason().is_none()
            {
                return Ok((gen_id, c.clone()));
            }
        }
        let server_name = match self.dialer.tls.server_name_for(self.addr) {
            rustls_pki_types::ServerName::DnsName(d) => d.as_ref().to_owned(),
            rustls_pki_types::ServerName::IpAddress(ip) => std::net::IpAddr::from(ip).to_string(),
            _ => self.addr.ip().to_string(),
        };
        let connecting = self
            .dialer
            .endpoint
            .connect_with(self.dialer.client_cfg.clone(), self.addr, &server_name)
            .map_err(|e| io::Error::other(format!("QUIC connect: {e}")))?;
        let conn = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC handshake timeout"))?
            .map_err(|e| io::Error::other(format!("QUIC handshake: {e}")))?;

        let mut guard = self.state.lock().await;
        if let Some((gen_id, ref existing)) = guard.conn
            && existing.close_reason().is_none()
        {
            conn.close(0u32.into(), b"superseded");
            return Ok((gen_id, existing.clone()));
        }
        guard.next_gen += 1;
        let gen_id = guard.next_gen;
        guard.conn = Some((gen_id, conn.clone()));
        Ok((gen_id, conn))
    }

    async fn invalidate(&self, gen_id: u64) {
        let mut guard = self.state.lock().await;
        if guard.conn.as_ref().is_some_and(|(g, _)| *g == gen_id) {
            guard.conn = None;
        }
    }
}

fn transport_config() -> TransportConfig {
    let mut cfg = TransportConfig::default();
    cfg.keep_alive_interval(Some(Duration::from_secs(5)));
    if let Ok(idle) = Duration::from_secs(30).try_into() {
        cfg.max_idle_timeout(Some(idle));
    }
    cfg
}

pub(super) fn start_quic_mesh(
    listen_addr: SocketAddr,
    tls: PeerTlsState,
    inbound_tx: mpsc::Sender<PeerFrame>,
    shutdown: watch::Receiver<bool>,
    fault: FaultState,
    rt: &tokio::runtime::Handle,
) -> Result<(QuicEndpoint, QuicPeerDialer, SocketAddr), NodeError> {
    let quic_server = QuicServerConfig::try_from((*tls.server_config).clone())
        .map_err(|e| NodeError::Storage(format!("QUIC server TLS config: {e}")))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_server));
    server_cfg.transport_config(Arc::new(transport_config()));

    let quic_client = QuicClientConfig::try_from((*tls.client_config).clone())
        .map_err(|e| NodeError::Storage(format!("QUIC client TLS config: {e}")))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_client));
    client_cfg.transport_config(Arc::new(transport_config()));

    let _guard = rt.enter();
    let endpoint = Endpoint::server(server_cfg, listen_addr)
        .map_err(|e| NodeError::Storage(format!("bind peer QUIC {listen_addr}: {e}")))?;
    let bound =
        endpoint.local_addr().map_err(|e| NodeError::Storage(format!("QUIC local_addr: {e}")))?;

    let accept_task = rt.spawn(accept_loop(endpoint.clone(), inbound_tx, shutdown, fault));
    let dialer = QuicPeerDialer { endpoint: endpoint.clone(), client_cfg, tls };
    Ok((QuicEndpoint { endpoint, accept_task: Some(accept_task) }, dialer, bound))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_quic_writers(
    peer_id: u32,
    addr: SocketAddr,
    dialer: QuicPeerDialer,
    c_rx: mpsc::Receiver<WireFrame>,
    m_rx: mpsc::Receiver<WireFrame>,
    b_rx: mpsc::Receiver<WireFrame>,
    snapshot: Arc<SnapshotSlot>,
    fault: FaultState,
    shutdown: watch::Receiver<bool>,
    rt: &tokio::runtime::Handle,
) -> Vec<tokio::task::JoinHandle<()>> {
    let peer = Arc::new(PeerConn { dialer, addr, state: Mutex::new(ConnState::default()) });
    vec![
        rt.spawn(lane_writer(peer_id, 1, Arc::clone(&peer), c_rx, shutdown.clone())),
        rt.spawn(lane_writer(peer_id, 2, Arc::clone(&peer), m_rx, shutdown.clone())),
        rt.spawn(lane_writer(peer_id, 3, Arc::clone(&peer), b_rx, shutdown.clone())),
        rt.spawn(snapshot_lane_writer(peer_id, 4, peer, snapshot, fault, shutdown)),
    ]
}

async fn open_lane(conn: &Connection, lane: u8) -> io::Result<SendStream> {
    let mut send = tokio::time::timeout(WRITE_TIMEOUT, conn.open_uni())
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC open_uni timeout"))?
        .map_err(|e| io::Error::other(format!("QUIC open_uni: {e}")))?;
    tokio::time::timeout(WRITE_TIMEOUT, send.write_all(&[lane]))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC lane preface timeout"))?
        .map_err(|e| io::Error::other(format!("QUIC lane preface: {e}")))?;
    Ok(send)
}

async fn write_chunks_timed(send: &mut SendStream, mut chunks: &mut [Bytes]) -> io::Result<()> {
    while !chunks.is_empty() {
        while chunks.first().is_some_and(Bytes::is_empty) {
            chunks = &mut chunks[1..];
        }
        if chunks.is_empty() {
            return Ok(());
        }
        let written = tokio::time::timeout(WRITE_TIMEOUT, send.write_chunks(chunks))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC write timeout"))?
            .map_err(|e| io::Error::other(format!("QUIC write_chunks: {e}")))?;
        chunks = &mut chunks[written.chunks..];
    }
    Ok(())
}

async fn send_wire_frame(send: &mut SendStream, frame: &WireFrame) -> io::Result<()> {
    let hdr = Bytes::copy_from_slice(frame.header());
    write_chunks_timed(send, &mut [hdr, frame.head.clone(), frame.tail.clone()]).await
}

async fn send_snapshot_paced(
    send: &mut SendStream,
    frame: &WireFrame,
    shutdown: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    let hdr = Bytes::copy_from_slice(frame.header());
    write_chunks_timed(send, &mut [hdr]).await?;
    let mut off = 0;
    while off < frame.head.len() {
        let end = (off + SNAPSHOT_CHUNK).min(frame.head.len());
        let chunk = frame.head.slice(off..end);
        let started = tokio::time::Instant::now();
        write_chunks_timed(send, &mut [chunk]).await?;
        let elapsed = started.elapsed();
        if elapsed >= Duration::from_millis(1) && sleep_or_shutdown(shutdown, elapsed).await {
            return Ok(false);
        }
        off = end;
    }
    Ok(true)
}

async fn lane_writer(
    peer_id: u32,
    lane: u8,
    peer: Arc<PeerConn>,
    mut rx: mpsc::Receiver<WireFrame>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut active: Option<(u64, SendStream)> = None;
    let mut batch = Vec::with_capacity(64);
    loop {
        let first = tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => return,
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

        let (gen_id, stream) = match active.take() {
            Some(pair) => pair,
            None => {
                let Ok((g, conn)) = peer.get_or_connect().await else {
                    continue;
                };
                let Ok(s) = open_lane(&conn, lane).await else {
                    peer.invalidate(g).await;
                    continue;
                };
                (g, s)
            }
        };

        let mut stream = stream;
        let mut ok = true;
        for frame in &batch {
            if let Err(e) = send_wire_frame(&mut stream, frame).await {
                debug!("peer {peer_id} QUIC lane {lane} write error: {e}");
                ok = false;
                break;
            }
        }
        if ok {
            active = Some((gen_id, stream));
        } else {
            peer.invalidate(gen_id).await;
        }
    }
}

async fn snapshot_lane_writer(
    peer_id: u32,
    lane: u8,
    peer: Arc<PeerConn>,
    slot: Arc<SnapshotSlot>,
    fault: FaultState,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut active: Option<(u64, SendStream)> = None;
    let mut backoff = RECONNECT_BACKOFF;
    loop {
        if *shutdown.borrow() {
            return;
        }
        let Some((seq, encoded)) = slot.peek() else {
            tokio::select! {
                biased;
                () = wait_shutdown(&mut shutdown) => return,
                () = slot.notify.notified() => continue,
            }
        };

        if fault.is_peer_blocked(peer_id) {
            if sleep_or_shutdown(&mut shutdown, Duration::from_millis(50)).await {
                return;
            }
            continue;
        }

        let (gen_id, mut stream) = match active.take() {
            Some(pair) => pair,
            None => {
                let Ok((g, conn)) = peer.get_or_connect().await else {
                    if sleep_or_shutdown(&mut shutdown, backoff).await {
                        return;
                    }
                    backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
                    continue;
                };
                let Ok(s) = open_lane(&conn, lane).await else {
                    peer.invalidate(g).await;
                    if sleep_or_shutdown(&mut shutdown, backoff).await {
                        return;
                    }
                    backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
                    continue;
                };
                backoff = RECONNECT_BACKOFF;
                (g, s)
            }
        };

        match send_snapshot_paced(&mut stream, &encoded, &mut shutdown).await {
            Ok(true) => {
                slot.clear_if_seq(seq);
                active = Some((gen_id, stream));
                backoff = RECONNECT_BACKOFF;
            }
            Ok(false) => return,
            Err(e) => {
                debug!("peer {peer_id} QUIC snapshot write error: {e}");
                peer.invalidate(gen_id).await;
                if sleep_or_shutdown(&mut shutdown, backoff).await {
                    return;
                }
                backoff = (backoff * 2).min(SNAPSHOT_MAX_BACKOFF);
            }
        }
    }
}

async fn accept_loop(
    endpoint: Endpoint,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    loop {
        let incoming = tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => return,
            inc = endpoint.accept() => match inc {
                Some(i) => i,
                None => return,
            }
        };
        let tx = tx.clone();
        let mut conn_sd = shutdown.clone();
        let conn_fault = fault.clone();
        tokio::spawn(async move {
            let conn = tokio::select! {
                biased;
                () = wait_shutdown(&mut conn_sd) => return,
                res = incoming => match res {
                    Ok(c) => c,
                    Err(e) => {
                        debug!("QUIC accept handshake error: {e}");
                        return;
                    }
                },
            };
            loop {
                let recv = tokio::select! {
                    biased;
                    () = wait_shutdown(&mut conn_sd) => return,
                    r = conn.accept_uni() => match r {
                        Ok(s) => s,
                        Err(_) => return,
                    }
                };
                let stream_tx = tx.clone();
                let stream_sd = conn_sd.clone();
                let stream_fault = conn_fault.clone();
                tokio::spawn(read_lane(recv, stream_tx, stream_sd, stream_fault));
            }
        });
    }
}

async fn read_lane(
    mut recv: RecvStream,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    let mut preface = [0u8; 1];
    if !read_exact_quic(&mut recv, &mut preface, &mut shutdown).await {
        return;
    }
    if !(1..=4).contains(&preface[0]) {
        return;
    }
    loop {
        let mut len_buf = [0u8; 4];
        if !read_exact_quic(&mut recv, &mut len_buf, &mut shutdown).await {
            return;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_FRAME_LEN {
            return;
        }
        let mut body = vec![0u8; len];
        if !read_exact_quic(&mut recv, &mut body, &mut shutdown).await {
            return;
        }
        if fault.is_isolated() {
            continue;
        }
        if let Some(frame) = PeerFrame::decode(Bytes::from(body))
            && tx.send(frame).await.is_err()
        {
            return;
        }
    }
}

async fn read_exact_quic(
    recv: &mut RecvStream,
    buf: &mut [u8],
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => false,
        res = recv.read_exact(buf) => res.is_ok(),
    }
}

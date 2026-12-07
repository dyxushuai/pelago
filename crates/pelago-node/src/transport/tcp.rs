//! TCP peer mesh writers, bounded inbound readers, and Turmoil simulation support.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tracing::debug;

use super::{
    MAX_FRAME_LEN, PeerFrame, RECONNECT_BACKOFF, SNAPSHOT_MAX_BACKOFF, SnapshotSlot, WRITE_TIMEOUT,
};
use crate::fault::FaultState;
use crate::peer_frame::{OutboundConn, WireFrame, sleep_or_shutdown, wait_shutdown};
#[cfg(all(test, not(feature = "shuttle")))]
use crate::sim_net::{SimStream, TurmoilNetConfig};
use crate::tls::PeerTlsState;

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_tokio_writers(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    c_rx: mpsc::Receiver<WireFrame>,
    m_rx: mpsc::Receiver<WireFrame>,
    b_rx: mpsc::Receiver<WireFrame>,
    snapshot: Arc<SnapshotSlot>,
    fault: FaultState,
    shutdown: watch::Receiver<bool>,
    rt: &tokio::runtime::Handle,
) -> Vec<tokio::task::JoinHandle<()>> {
    let dial = move || async move {
        let s = TcpStream::connect(addr).await?;
        let _ = s.set_nodelay(true);
        Ok(s)
    };
    vec![
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, c_rx, shutdown.clone())),
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, m_rx, shutdown.clone())),
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial, b_rx, shutdown.clone())),
        rt.spawn(snapshot_writer_loop(peer_id, addr, tls, dial, snapshot, fault, shutdown)),
    ]
}

#[cfg(all(test, not(feature = "shuttle")))]
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_turmoil_writers(
    peer_id: u32,
    addr: SocketAddr,
    tls: Option<PeerTlsState>,
    sim_cfg: TurmoilNetConfig,
    c_rx: mpsc::Receiver<WireFrame>,
    m_rx: mpsc::Receiver<WireFrame>,
    b_rx: mpsc::Receiver<WireFrame>,
    snapshot: Arc<SnapshotSlot>,
    fault: FaultState,
    shutdown: watch::Receiver<bool>,
    rt: &tokio::runtime::Handle,
) -> Vec<tokio::task::JoinHandle<()>> {
    let free = Arc::new(std::sync::Mutex::new(tokio::time::Instant::now()));
    let dial = move || {
        let free = Arc::clone(&free);
        let rate = sim_cfg.link_rate_bytes_per_sec;
        async move {
            let s = turmoil::net::TcpStream::connect(addr).await?;
            let _ = s.set_nodelay(true);
            Ok(SimStream::new(s, rate, free))
        }
    };
    vec![
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial.clone(), c_rx, shutdown.clone())),
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial.clone(), m_rx, shutdown.clone())),
        rt.spawn(writer_loop(peer_id, addr, tls.clone(), dial.clone(), b_rx, shutdown.clone())),
        rt.spawn(snapshot_writer_loop(peer_id, addr, tls, dial, snapshot, fault, shutdown)),
    ]
}

pub(super) fn start_tcp_mesh(
    listen_addr: SocketAddr,
    tls: Option<PeerTlsState>,
    inbound_tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
    rt: &tokio::runtime::Handle,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let std_listener = std::net::TcpListener::bind(listen_addr)?;
    std_listener.set_nonblocking(true)?;
    let bound = std_listener.local_addr()?;
    let _guard = rt.enter();
    let listener = TcpListener::from_std(std_listener)?;
    let task = rt.spawn(async move {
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
                        debug!("peer accept error: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                },
            }
        }
    });
    Ok((bound, task))
}

#[cfg(all(test, not(feature = "shuttle")))]
pub(super) async fn start_turmoil_mesh(
    port: u16,
    tls: Option<PeerTlsState>,
    inbound_tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) -> std::io::Result<SocketAddr> {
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
    Ok(listen_addr)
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

        if conn.is_none() {
            match OutboundConn::connect(addr, tls.as_ref(), &dial).await {
                Ok(s) => conn = Some(s),
                Err(e) => {
                    debug!("peer {peer_id} connect error: {e}");
                    continue;
                }
            }
        }

        let Some(ref mut c) = conn else { continue };
        if let Err(e) = c.write_batch_timed(&batch, &mut tls_scratch, WRITE_TIMEOUT).await {
            debug!("peer {peer_id} write error: {e}");
            conn = None;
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

        let Some(ref mut c) = conn else { continue };
        match c.write_snapshot_paced(&encoded, WRITE_TIMEOUT, &mut shutdown).await {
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

async fn reader_loop<S: AsyncRead + Unpin>(
    stream: S,
    tx: mpsc::Sender<PeerFrame>,
    mut shutdown: watch::Receiver<bool>,
    fault: FaultState,
) {
    let mut reader = BufReader::with_capacity(64 * 1024, stream);
    loop {
        let mut len_buf = [0u8; 4];
        if !read_exact_or_eof(&mut reader, &mut len_buf, &mut shutdown).await {
            return;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_FRAME_LEN {
            return;
        }
        let mut body = vec![0u8; len];
        if !read_exact_or_eof(&mut reader, &mut body, &mut shutdown).await {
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

async fn read_exact_or_eof<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => false,
        res = reader.read_exact(buf) => res.is_ok(),
    }
}

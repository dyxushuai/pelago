//! Dual peer mesh transport (TCP/mTLS and QUIC 4-lane QoS) with traffic-class separation
//! (`Control`, `Consensus`, `Bulk`) and dedicated reliable latest-wins peer snapshot delivery.

pub(crate) mod quic;
pub(crate) mod tcp;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quepaxa::{Outbound, OutboundClass};
use tokio::sync::{Notify, mpsc, watch};
use tracing::warn;

use self::quic::{QuicEndpoint, QuicPeerDialer};
use crate::NodeError;
use crate::fault::FaultState;
pub(crate) use crate::peer_frame::PeerFrame;
use crate::peer_frame::WireFrame;
#[cfg(all(test, not(feature = "shuttle")))]
use crate::sim_net::TurmoilNetConfig;
use crate::tls::PeerTlsState;

/// Maximum framed peer message size (64 MiB).
pub(crate) const MAX_FRAME_LEN: usize = 64 << 20;

pub(super) const CHANNEL_CAP: usize = 1024;
pub(super) const RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
pub(super) const SNAPSHOT_MAX_BACKOFF: Duration = Duration::from_secs(1);
pub(super) const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Wire transport protocol used for peer-to-peer consensus and snapshot links.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerTransport {
    /// Length-prefixed TCP streams (with optional rustls TLS/mTLS).
    #[default]
    Tcp,
    /// QUIC (`quinn`, TLS 1.3 mTLS) with 4 isolated unidirectional streams per peer.
    Quic,
}

/// Selects the underlying transport dialer used by [`PeerLink`] and `PeerTable`.
#[derive(Clone, Default)]
pub(crate) enum PeerDialer {
    #[default]
    Tokio,
    Quic(Box<QuicPeerDialer>),
    #[cfg(all(test, not(feature = "shuttle")))]
    Turmoil(TurmoilNetConfig),
}

/// Latest-wins pending snapshot buffer so large snapshots are never dropped by burst traffic
/// and never queue unbounded copies in memory.
pub(super) struct SnapshotSlot {
    seq: AtomicU64,
    pending: Mutex<Option<(u64, WireFrame)>>,
    pub(super) notify: Notify,
}

impl SnapshotSlot {
    pub(super) fn new() -> Self {
        Self { seq: AtomicU64::new(0), pending: Mutex::new(None), notify: Notify::new() }
    }

    pub(super) fn push(&self, encoded: WireFrame) {
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        *self.pending.lock().expect("snapshot slot lock poisoned") = Some((seq, encoded));
        self.notify.notify_one();
    }

    pub(super) fn peek(&self) -> Option<(u64, WireFrame)> {
        self.pending.lock().expect("snapshot slot lock poisoned").clone()
    }

    pub(super) fn clear_if_seq(&self, seq: u64) {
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
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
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

        let tasks = match dialer {
            PeerDialer::Tokio => tcp::spawn_tokio_writers(
                peer_id,
                addr,
                tls,
                c_rx,
                m_rx,
                b_rx,
                Arc::clone(&snapshot),
                fault.clone(),
                shutdown,
                rt,
            ),
            PeerDialer::Quic(quic_dialer) => quic::spawn_quic_writers(
                peer_id,
                addr,
                *quic_dialer,
                c_rx,
                m_rx,
                b_rx,
                Arc::clone(&snapshot),
                fault.clone(),
                shutdown,
                rt,
            ),
            #[cfg(all(test, not(feature = "shuttle")))]
            PeerDialer::Turmoil(sim_cfg) => tcp::spawn_turmoil_writers(
                peer_id,
                addr,
                tls,
                sim_cfg,
                c_rx,
                m_rx,
                b_rx,
                Arc::clone(&snapshot),
                fault.clone(),
                shutdown,
                rt,
            ),
        };
        Self {
            peer_id,
            control: c_tx,
            consensus: m_tx,
            bulk: b_tx,
            snapshot,
            fault,
            tasks: Arc::new(Mutex::new(tasks)),
        }
    }

    pub(crate) async fn shutdown_and_wait(&self) {
        let tasks: Vec<_> = {
            let mut guard = self.tasks.lock().expect("peer link task lock poisoned");
            std::mem::take(&mut *guard)
        };
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
    }

    pub(crate) fn send_outbound(&self, outbound: Outbound) {
        let class = outbound.class();
        self.send_raw(PeerFrame::Consensus(outbound.frame).into_wire(), class);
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
        let _ = tx.try_send(encoded);
    }
}

/// Active peer transport listener (`TcpListener` or `quinn::Endpoint`).
pub(crate) struct PeerMesh {
    pub(crate) listen_addr: SocketAddr,
    accept_task: Option<tokio::task::JoinHandle<()>>,
    quic_endpoint: Option<QuicEndpoint>,
}

impl PeerMesh {
    pub(crate) async fn shutdown(&mut self) {
        if let Some(task) = self.accept_task.take() {
            task.abort();
            let _ = task.await;
        }
        if let Some(endpoint) = self.quic_endpoint.take() {
            endpoint.shutdown().await;
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) fn start(
        listen_addr: SocketAddr,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> std::io::Result<Self> {
        let (mesh, dialer) = Self::start_tcp_or_quic(
            listen_addr,
            PeerTransport::Tcp,
            tls,
            inbound_tx,
            shutdown,
            fault,
            rt,
        )
        .map_err(|e| std::io::Error::other(e.to_string()))?;
        let _ = dialer;
        Ok(mesh)
    }

    pub(crate) fn start_tcp_or_quic(
        listen_addr: SocketAddr,
        transport: PeerTransport,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
        rt: &tokio::runtime::Handle,
    ) -> Result<(Self, PeerDialer), NodeError> {
        match transport {
            PeerTransport::Tcp => {
                let (bound, task) =
                    tcp::start_tcp_mesh(listen_addr, tls, inbound_tx, shutdown, fault, rt)
                        .map_err(|e| {
                            NodeError::Storage(format!("bind peer TCP listener {listen_addr}: {e}"))
                        })?;
                Ok((
                    Self { listen_addr: bound, accept_task: Some(task), quic_endpoint: None },
                    PeerDialer::Tokio,
                ))
            }
            PeerTransport::Quic => {
                let tls_state = tls.ok_or_else(|| {
                    NodeError::InvalidArgument(
                        "QUIC peer transport requires --peer-tls / PeerTlsConfig".to_owned(),
                    )
                })?;
                let (endpoint, dialer, bound) =
                    quic::start_quic_mesh(listen_addr, tls_state, inbound_tx, shutdown, fault, rt)?;
                Ok((
                    Self { listen_addr: bound, accept_task: None, quic_endpoint: Some(endpoint) },
                    PeerDialer::Quic(Box::new(dialer)),
                ))
            }
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) async fn start_turmoil(
        port: u16,
        tls: Option<PeerTlsState>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown: watch::Receiver<bool>,
        fault: FaultState,
    ) -> std::io::Result<Self> {
        let bound = tcp::start_turmoil_mesh(port, tls, inbound_tx, shutdown, fault).await?;
        Ok(Self { listen_addr: bound, accept_task: None, quic_endpoint: None })
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "../transport_tests.rs"]
mod tests;

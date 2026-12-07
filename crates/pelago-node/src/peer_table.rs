//! Peer URL parsing and shared dynamic [`PeerTable`] for live peer writer management.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{SocketAddr, ToSocketAddrs};

use pelago_mvcc::MemberMeta;
use quepaxa::{Outbound, OutboundClass};
use tokio::sync::watch;

use crate::NodeError;
use crate::fault::FaultState;
use crate::sync::{Arc, RwLock};
use crate::tls::PeerTlsState;
use crate::transport::{PeerDialer, PeerFrame, PeerLink};

/// Parses a single peer URL (`http://host:port`, `https://host:port`, `tcp://host:port`, or
/// `host:port`) into a dialable [`SocketAddr`].
pub(crate) fn parse_peer_url(url: &str) -> Result<SocketAddr, NodeError> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return Err(NodeError::InvalidArgument("peer URL cannot be empty".to_owned()));
    }
    let host_port = if let Some((scheme, rest)) = trimmed.split_once("://") {
        if !(scheme.eq_ignore_ascii_case("http")
            || scheme.eq_ignore_ascii_case("https")
            || scheme.eq_ignore_ascii_case("tcp"))
        {
            return Err(NodeError::InvalidArgument(format!(
                "unsupported peer URL scheme '{scheme}' in '{url}'"
            )));
        }
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() || rest.contains('/') {
            return Err(NodeError::InvalidArgument(format!("invalid peer URL '{url}'")));
        }
        rest
    } else {
        if trimmed.contains('/') {
            return Err(NodeError::InvalidArgument(format!("invalid peer URL '{url}'")));
        }
        trimmed
    };

    let addr = if let Ok(addr) = host_port.parse::<SocketAddr>() {
        addr
    } else {
        let mut resolved = host_port
            .to_socket_addrs()
            .map_err(|e| NodeError::InvalidArgument(format!("invalid peer URL '{url}': {e}")))?;
        resolved.next().ok_or_else(|| {
            NodeError::InvalidArgument(format!("peer URL '{url}' resolved to no addresses"))
        })?
    };

    if addr.port() == 0 {
        return Err(NodeError::InvalidArgument(format!(
            "peer URL '{url}' must specify a non-zero port"
        )));
    }
    Ok(addr)
}

/// Validates every URL in `urls` and returns the first resolved [`SocketAddr`].
pub(crate) fn parse_peer_urls(urls: &[String]) -> Result<SocketAddr, NodeError> {
    if urls.is_empty() {
        return Err(NodeError::InvalidArgument("peer URLs cannot be empty".to_owned()));
    }
    let mut first = None;
    for url in urls {
        let addr = parse_peer_url(url)?;
        if first.is_none() {
            first = Some(addr);
        }
    }
    Ok(first.expect("non-empty peer URLs"))
}

struct ManagedPeer {
    link: PeerLink,
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
}

struct PeerTableInner {
    me: u32,
    peers: RwLock<HashMap<u32, ManagedPeer>>,
    tls: Option<PeerTlsState>,
    fault: FaultState,
    dialer: RwLock<PeerDialer>,
    rt: tokio::runtime::Handle,
}

/// Thread-safe, dynamically updated peer outbound table shared by [`ReplicaRuntime`] and the
/// dedicated `disk_writer` thread.
#[derive(Clone)]
pub(crate) struct PeerTable {
    inner: Arc<PeerTableInner>,
}

impl PeerTable {
    #[cfg(test)]
    pub(crate) fn new(
        me: u32,
        initial: &HashMap<u32, SocketAddr>,
        tls: Option<PeerTlsState>,
        fault: FaultState,
        rt: tokio::runtime::Handle,
    ) -> Self {
        Self::new_with_dialer(me, initial, tls, fault, PeerDialer::Tokio, rt)
    }

    pub(crate) fn new_with_dialer(
        me: u32,
        initial: &HashMap<u32, SocketAddr>,
        tls: Option<PeerTlsState>,
        fault: FaultState,
        dialer: PeerDialer,
        rt: tokio::runtime::Handle,
    ) -> Self {
        let table = Self {
            inner: Arc::new(PeerTableInner {
                me,
                peers: RwLock::new(HashMap::with_capacity(initial.len())),
                tls,
                fault,
                dialer: RwLock::new(dialer),
                rt,
            }),
        };
        let mut ordered: Vec<(u32, SocketAddr)> =
            initial.iter().map(|(&id, &addr)| (id, addr)).collect();
        ordered.sort_unstable_by_key(|(id, _)| *id);
        for (id, addr) in ordered {
            table.upsert(id, addr);
        }
        table
    }

    pub(crate) fn upsert(&self, id: u32, addr: SocketAddr) {
        if id == self.inner.me {
            return;
        }
        {
            let guard = self.inner.peers.read().expect("peer table lock poisoned");
            if guard.get(&id).is_some_and(|p| p.addr == addr) {
                return;
            }
        }
        let mut guard = self.inner.peers.write().expect("peer table lock poisoned");
        if guard.get(&id).is_some_and(|p| p.addr == addr) {
            return;
        }
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let dialer = self.inner.dialer.read().expect("peer dialer lock poisoned").clone();
        let link = PeerLink::spawn_with_dialer(
            id,
            addr,
            self.inner.tls.clone(),
            shutdown_rx,
            self.inner.fault.clone(),
            dialer,
            &self.inner.rt,
        );
        if let Some(old) = guard.insert(id, ManagedPeer { link, addr, shutdown_tx }) {
            let _ = old.shutdown_tx.send(true);
        }
    }

    pub(crate) fn remove(&self, id: u32) {
        let mut guard = self.inner.peers.write().expect("peer table lock poisoned");
        if let Some(old) = guard.remove(&id) {
            let _ = old.shutdown_tx.send(true);
        }
    }

    pub(crate) fn retain_ids(&self, keep: &HashSet<u32>) {
        let mut guard = self.inner.peers.write().expect("peer table lock poisoned");
        let mut drop_ids: Vec<u32> =
            guard.keys().copied().filter(|id| !keep.contains(id)).collect();
        drop_ids.sort_unstable();
        for id in drop_ids {
            if let Some(old) = guard.remove(&id) {
                let _ = old.shutdown_tx.send(true);
            }
        }
    }

    pub(crate) fn send_outbound(&self, outbound: Outbound) {
        let guard = self.inner.peers.read().expect("peer table lock poisoned");
        if let Some(peer) = guard.get(&outbound.to.0) {
            peer.link.send_outbound(outbound);
        }
    }

    pub(crate) fn send_frame(&self, peer_id: u32, frame: PeerFrame, class: OutboundClass) {
        let guard = self.inner.peers.read().expect("peer table lock poisoned");
        if let Some(peer) = guard.get(&peer_id) {
            peer.link.send_frame(frame, class);
        }
    }

    pub(crate) fn sync_from_meta(&self, meta: &BTreeMap<u32, MemberMeta>) {
        for (&id, m) in meta {
            if let Ok(addr) = parse_peer_urls(&m.peer_urls) {
                self.upsert(id, addr);
            }
        }
    }

    pub(crate) fn shutdown_all(&self) {
        *self.inner.dialer.write().expect("peer dialer lock poisoned") = PeerDialer::Tokio;
        let mut guard = self.inner.peers.write().expect("peer table lock poisoned");
        for (_, peer) in guard.drain() {
            let _ = peer.shutdown_tx.send(true);
        }
    }

    pub(crate) async fn shutdown_and_wait(&self) {
        *self.inner.dialer.write().expect("peer dialer lock poisoned") = PeerDialer::Tokio;
        let drained: Vec<_> = {
            let mut guard = self.inner.peers.write().expect("peer table lock poisoned");
            guard.drain().map(|(_, p)| p).collect()
        };
        for peer in drained {
            let _ = peer.shutdown_tx.send(true);
            peer.link.shutdown_and_wait().await;
        }
    }
}

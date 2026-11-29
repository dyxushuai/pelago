#![allow(dead_code)]
//! Shared cluster, node, TLS, health, and watch test harness helpers for `pelago-server` E2E tests.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use pelago_client::PelagoClient;
use pelago_node::{ClusterNode, FaultController, NodeConfig, NodeError, PeerTlsConfig};
use pelago_proto::etcdserverpb::{WatchCreateRequest, WatchRequest, watch_request};
use pelago_server::{PelagoServer, ServerTlsOptions, serve_health_incoming};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, SanType};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub fn pick_free_port() -> SocketAddr {
    StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port").local_addr().unwrap()
}

pub fn watch_req(
    key: impl Into<Bytes>,
    range_end: impl Into<Bytes>,
    start_revision: i64,
    prev_kv: bool,
    progress_notify: bool,
    watch_id: i64,
) -> WatchRequest {
    WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(WatchCreateRequest {
            key: key.into(),
            range_end: range_end.into(),
            start_revision,
            progress_notify,
            filters: Vec::new(),
            prev_kv,
            watch_id,
            fragment: false,
        })),
    }
}

pub struct RunningMember {
    pub node: ClusterNode,
    pub client_addr: SocketAddr,
    pub health_addr: Option<SocketAddr>,
    grpc_shutdown: Option<oneshot::Sender<()>>,
    health_shutdown: Option<oneshot::Sender<()>>,
    grpc_task: Option<JoinHandle<()>>,
    health_task: Option<JoinHandle<()>>,
}

impl RunningMember {
    pub fn signal_shutdown(&mut self) {
        if let Some(tx) = self.grpc_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(tx) = self.health_shutdown.take() {
            let _ = tx.send(());
        }
    }

    pub async fn stop(mut self) {
        self.signal_shutdown();
        if let Some(t) = self.grpc_task.take() {
            let _ = t.await;
        }
        if let Some(t) = self.health_task.take() {
            let _ = t.await;
        }
        self.node.shutdown().await;
    }

    pub fn fault(&self) -> FaultController {
        self.node.fault_controller()
    }

    pub async fn client(&self) -> PelagoClient {
        PelagoClient::connect(format!("http://{}", self.client_addr))
            .await
            .expect("connect to test pelago server")
    }
}

pub async fn start_member_node(
    mut cfg: NodeConfig,
    client_tls: Option<ServerTlsOptions>,
    max_live_watch_queue: usize,
    bind_client_addr: Option<SocketAddr>,
    with_health: bool,
) -> Result<RunningMember, NodeError> {
    let grpc_ln = match bind_client_addr {
        Some(addr) => {
            TcpListener::bind(addr).await.map_err(|e| NodeError::Storage(e.to_string()))?
        }
        None => {
            TcpListener::bind("127.0.0.1:0").await.map_err(|e| NodeError::Storage(e.to_string()))?
        }
    };
    let client_addr = grpc_ln.local_addr().expect("grpc local addr");
    let scheme = if client_tls.is_some() { "https" } else { "http" };
    cfg.client_urls.entry(cfg.id).or_insert_with(|| format!("{scheme}://{client_addr}"));

    let node = ClusterNode::start(cfg, tokio::runtime::Handle::current())?;
    let mut server =
        PelagoServer::new(node.handle()).with_max_live_watch_queue(max_live_watch_queue);
    if let Some(tls) = client_tls {
        server = server.with_tls(tls);
    }
    let (tx, rx) = oneshot::channel();
    let grpc_task = tokio::spawn(async move {
        let _ = server
            .serve_incoming(grpc_ln, async move {
                let _ = rx.await;
            })
            .await;
    });

    let (health_addr, health_shutdown, health_task) = if with_health {
        let health_ln = TcpListener::bind("127.0.0.1:0").await.expect("bind health port");
        let addr = health_ln.local_addr().unwrap();
        let (htx, hrx) = oneshot::channel();
        let h_handle = node.handle();
        let task = tokio::spawn(async move {
            let _ = serve_health_incoming(health_ln, h_handle, async move {
                let _ = hrx.await;
            })
            .await;
        });
        (Some(addr), Some(htx), Some(task))
    } else {
        (None, None, None)
    };

    Ok(RunningMember {
        node,
        client_addr,
        health_addr,
        grpc_shutdown: Some(tx),
        health_shutdown,
        grpc_task: Some(grpc_task),
        health_task,
    })
}

pub struct ClusterOpts {
    pub snapshot_every: u64,
    pub max_live_watch_queue: usize,
    pub fixed_client_ports: bool,
    pub with_health: bool,
    pub client_tls: Option<ServerTlsOptions>,
    pub peer_tls: Option<PeerTlsConfig>,
}

impl Default for ClusterOpts {
    fn default() -> Self {
        Self {
            snapshot_every: 500,
            max_live_watch_queue: 1024,
            fixed_client_ports: false,
            with_health: false,
            client_tls: None,
            peer_tls: None,
        }
    }
}

pub struct TestCluster {
    pub cluster_id: [u8; 16],
    pub peer_addrs: HashMap<u32, SocketAddr>,
    pub client_addrs: HashMap<u32, SocketAddr>,
    pub dirs: HashMap<u32, TempDir>,
    pub members: Vec<Option<RunningMember>>,
    pub opts: ClusterOpts,
}

impl TestCluster {
    pub async fn start(cluster_id: [u8; 16], size: u32, snapshot_every: u64) -> Self {
        Self::start_with(
            cluster_id,
            size,
            ClusterOpts { snapshot_every, ..Default::default() },
            |_, _| {},
        )
        .await
    }

    pub async fn start_from_dirs(
        cluster_id: [u8; 16],
        peer_addrs: HashMap<u32, SocketAddr>,
        dirs: HashMap<u32, TempDir>,
        snapshot_every: u64,
    ) -> Self {
        let size = peer_addrs.len() as u32;
        let mut cluster = Self {
            cluster_id,
            peer_addrs,
            client_addrs: HashMap::new(),
            dirs,
            members: (0..size).map(|_| None).collect(),
            opts: ClusterOpts { snapshot_every, ..Default::default() },
        };
        for id in 0..size {
            cluster.start_member(id, |_| {}).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        cluster
    }

    pub async fn start_with(
        cluster_id: [u8; 16],
        size: u32,
        opts: ClusterOpts,
        mut configure: impl FnMut(u32, &mut NodeConfig),
    ) -> Self {
        for attempt in 0..5 {
            let mut peer_addrs = HashMap::new();
            let mut client_addrs = HashMap::new();
            let mut dirs = HashMap::new();
            for id in 0..size {
                peer_addrs.insert(id, pick_free_port());
                if opts.fixed_client_ports {
                    client_addrs.insert(id, pick_free_port());
                }
                dirs.insert(id, tempfile::tempdir().expect("tempdir"));
            }

            let mut cluster = Self {
                cluster_id,
                peer_addrs,
                client_addrs,
                dirs,
                members: (0..size).map(|_| None).collect(),
                opts: ClusterOpts {
                    snapshot_every: opts.snapshot_every,
                    max_live_watch_queue: opts.max_live_watch_queue,
                    fixed_client_ports: opts.fixed_client_ports,
                    with_health: opts.with_health,
                    client_tls: opts.client_tls.clone(),
                    peer_tls: opts.peer_tls.clone(),
                },
            };
            let mut retry = false;
            for id in 0..size {
                match cluster.try_start_member(id, |cfg| configure(id, cfg)).await {
                    Ok(()) => {}
                    Err(NodeError::Storage(msg))
                        if msg.contains("Address already in use") && attempt < 4 =>
                    {
                        retry = true;
                        break;
                    }
                    Err(e) => panic!("start cluster member {id}: {e}"),
                }
            }
            if retry {
                cluster.shutdown().await;
                continue;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
            return cluster;
        }
        unreachable!("exhausted TestCluster start retries")
    }

    async fn try_start_member(
        &mut self,
        id: u32,
        configure: impl FnOnce(&mut NodeConfig),
    ) -> Result<(), NodeError> {
        let peer_addr = self.peer_addrs[&id];
        let data_dir: PathBuf = self.dirs[&id].path().to_path_buf();
        let mut cfg =
            NodeConfig::new(self.cluster_id, id, peer_addr, self.peer_addrs.clone(), data_dir);
        cfg.snapshot_every = self.opts.snapshot_every;
        cfg.progress_notify_interval = Duration::from_millis(300);
        cfg.peer_tls = self.opts.peer_tls.clone();
        let scheme = if self.opts.client_tls.is_some() { "https" } else { "http" };
        for (&mid, &addr) in &self.client_addrs {
            cfg.client_urls.insert(mid, format!("{scheme}://{addr}"));
        }
        configure(&mut cfg);

        let bind_client = self.client_addrs.get(&id).copied();
        let member = start_member_node(
            cfg,
            self.opts.client_tls.clone(),
            self.opts.max_live_watch_queue,
            bind_client,
            self.opts.with_health,
        )
        .await?;
        self.members[id as usize] = Some(member);
        Ok(())
    }

    pub async fn start_member(&mut self, id: u32, configure: impl FnOnce(&mut NodeConfig)) {
        self.try_start_member(id, configure).await.expect("start cluster member");
    }

    pub async fn stop_member(&mut self, id: u32) {
        if let Some(m) = self.members[id as usize].take() {
            m.stop().await;
        }
    }

    pub fn member(&self, id: u32) -> &RunningMember {
        self.members[id as usize].as_ref().expect("member running")
    }

    pub fn fault(&self, id: u32) -> FaultController {
        self.member(id).fault()
    }

    pub async fn client(&self, id: u32) -> PelagoClient {
        self.member(id).client().await
    }

    pub async fn shutdown(mut self) {
        for slot in &mut self.members {
            if let Some(m) = slot.take() {
                m.stop().await;
            }
        }
    }
}

pub struct TestCerts {
    pub ca_pem: Vec<u8>,
    pub server_cert: Vec<u8>,
    pub server_key: Vec<u8>,
    pub client_cert: Vec<u8>,
    pub client_key: Vec<u8>,
    pub untrusted_cert: Vec<u8>,
    pub untrusted_key: Vec<u8>,
}

pub fn generate_certs() -> TestCerts {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.distinguished_name.push(DnType::CommonName, "pelago-e2e-ca");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let sign_leaf = |cn: &str, issuer: &Issuer<'_, KeyPair>| -> (Vec<u8>, Vec<u8>) {
        let mut p = CertificateParams::default();
        p.distinguished_name.push(DnType::CommonName, cn);
        p.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
        p.subject_alt_names.push(SanType::DnsName("localhost".try_into().unwrap()));
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, issuer).unwrap();
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    };

    let (server_cert, server_key) = sign_leaf("pelago-server", &ca_issuer);
    let (client_cert, client_key) = sign_leaf("pelago-client", &ca_issuer);

    let mut bad_ca_params = CertificateParams::default();
    bad_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let bad_ca_key = KeyPair::generate().unwrap();
    let bad_issuer = Issuer::new(bad_ca_params, bad_ca_key);
    let (untrusted_cert, untrusted_key) = sign_leaf("untrusted", &bad_issuer);

    TestCerts {
        ca_pem: ca_cert.pem().into_bytes(),
        server_cert,
        server_key,
        client_cert,
        client_key,
        untrusted_cert,
        untrusted_key,
    }
}

pub async fn http_chunked_request(addr: SocketAddr, chunks: &[&[u8]]) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect health port");
    for chunk in chunks {
        stream.write_all(chunk).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let _ = stream.shutdown().await;
    let mut out = Vec::new();
    let mut chunk_buf = [0u8; 1024];
    loop {
        match stream.read(&mut chunk_buf).await {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&chunk_buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset && !out.is_empty() => break,
            Err(e) => panic!("health read error: {e}"),
        }
    }
    String::from_utf8(out).unwrap()
}

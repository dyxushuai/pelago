//! `pelagod` — cross-region strongly consistent etcd v3 coordination KV server built on QuePaxa.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use pelago_node::{ClusterNode, NodeConfig};
use pelago_server::PelagoServer;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Parser)]
#[command(name = "pelagod", about = "Cross-region consistent coordination KV server")]
struct Args {
    /// Numeric node ID in this cluster.
    #[arg(long)]
    id: u32,

    /// Cluster name/identifier (hashed into a 16-byte cluster ID).
    #[arg(long, default_value = "pelago-default")]
    cluster: String,

    /// Client etcd v3 gRPC listen address.
    #[arg(long, default_value = "127.0.0.1:2379")]
    listen_client: SocketAddr,

    /// Peer QuePaxa consensus TCP listen address.
    #[arg(long, default_value = "127.0.0.1:2380")]
    listen_peer: SocketAddr,

    /// Cluster peers as comma-separated `id=host:port` pairs (defaults to single-node self).
    #[arg(long, default_value = "")]
    peers: String,

    /// Advertised client gRPC URLs as comma-separated `id=http://host:port` pairs.
    #[arg(long, default_value = "")]
    client_urls: String,

    /// Directory for WAL (`records.log`) and snapshots (`snapshot.bin`).
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    /// Snapshot and compact consensus log every N slots (`0` disables auto-snapshot).
    #[arg(long, default_value_t = 2_000)]
    snapshot_every: u64,

    /// Watch `ProgressNotify` broadcast interval in seconds.
    #[arg(long, default_value_t = 10)]
    progress_notify_secs: u64,
}

fn parse_peers(
    spec: &str,
    self_id: u32,
    self_peer: SocketAddr,
) -> Result<HashMap<u32, SocketAddr>> {
    let mut map = HashMap::new();
    if spec.trim().is_empty() {
        map.insert(self_id, self_peer);
        return Ok(map);
    }
    for item in spec.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let Some((id_s, addr_s)) = item.split_once('=') else {
            bail!("invalid peer entry '{item}'; expected id=host:port");
        };
        let id: u32 = id_s.parse().with_context(|| format!("invalid peer id '{id_s}'"))?;
        let addr: SocketAddr =
            addr_s.parse().with_context(|| format!("invalid peer addr '{addr_s}'"))?;
        map.insert(id, addr);
    }
    map.entry(self_id).or_insert(self_peer);
    Ok(map)
}

fn parse_client_urls(
    spec: &str,
    self_id: u32,
    self_client: SocketAddr,
) -> Result<HashMap<u32, String>> {
    let mut map = HashMap::new();
    for item in spec.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let Some((id_s, url_s)) = item.split_once('=') else {
            bail!("invalid client-urls entry '{item}'; expected id=http://host:port");
        };
        let id: u32 = id_s.parse().with_context(|| format!("invalid client-urls id '{id_s}'"))?;
        map.insert(id, url_s.trim().to_owned());
    }
    map.entry(self_id).or_insert_with(|| format!("http://{self_client}"));
    Ok(map)
}

fn derive_cluster_id(name: &str) -> [u8; 16] {
    // Stable FNV-1a 128-bit hash of the cluster name.
    let mut h: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for &b in name.as_bytes() {
        h ^= u128::from(b);
        h = h.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    h.to_le_bytes()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let peers = parse_peers(&args.peers, args.id, args.listen_peer)?;
    let client_urls = parse_client_urls(&args.client_urls, args.id, args.listen_client)?;
    let cluster_id = derive_cluster_id(&args.cluster);

    let mut cfg = NodeConfig::new(cluster_id, args.id, args.listen_peer, peers, args.data_dir);
    cfg.snapshot_every = args.snapshot_every;
    cfg.progress_notify_interval = Duration::from_secs(args.progress_notify_secs.max(1));
    cfg.client_urls = client_urls;

    let node = ClusterNode::start(cfg, tokio::runtime::Handle::current())
        .context("failed to start pelago consensus node")?;
    let server = PelagoServer::new(node.handle());

    eprintln!(
        "pelagod: node {} listening client={} peer={}",
        args.id,
        args.listen_client,
        node.peer_addr()
    );

    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("pelagod: shutting down...");
    };

    server.serve(args.listen_client, shutdown).await.context("gRPC server error")?;
    node.shutdown().await;
    Ok(())
}

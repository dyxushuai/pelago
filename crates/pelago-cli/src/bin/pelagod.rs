//! `pelagod` — cross-region strongly consistent etcd v3 coordination KV server built on QuePaxa.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use pelago_node::{
    AutoCompaction, ClusterNode, DEFAULT_QUOTA_BACKEND_BYTES, NodeConfig, PeerTlsConfig,
    PeerTransport, derive_cluster_id,
};
use pelago_server::{PelagoServer, ServerTlsOptions, serve_health_incoming};
use tokio::net::TcpListener;
use tokio::sync::watch;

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

    /// Optional HTTP health & metrics listen address (`/health`, `/livez`, `/readyz`, `/metrics`).
    #[arg(long)]
    listen_health: Option<SocketAddr>,

    /// Cluster peers as comma-separated `id=host:port` pairs (defaults to single-node self).
    #[arg(long, default_value = "")]
    peers: String,

    /// Advertised client gRPC URLs as comma-separated `id=http(s)://host:port` pairs.
    #[arg(long, default_value = "")]
    client_urls: String,

    /// Directory for WAL segments (`wal-*.log`) and snapshots (`snapshot.bin`).
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    /// Snapshot and compact consensus log every N slots (`0` disables auto-snapshot).
    #[arg(long, default_value_t = 2_000)]
    snapshot_every: u64,

    /// Watch `ProgressNotify` broadcast interval in seconds.
    #[arg(long, default_value_t = 10)]
    progress_notify_secs: u64,

    /// Max queued live watch events per gRPC Watch stream before slow-consumer eviction.
    #[arg(long, default_value_t = 1_024)]
    max_live_watch_queue: usize,

    /// Path to client gRPC server TLS certificate PEM.
    #[arg(long)]
    cert_file: Option<PathBuf>,

    /// Path to client gRPC server TLS private key PEM.
    #[arg(long)]
    key_file: Option<PathBuf>,

    /// Path to trusted CA PEM for client mTLS authentication.
    #[arg(long)]
    trusted_ca_file: Option<PathBuf>,

    /// Require client TLS certificates signed by `--trusted-ca-file` (mTLS).
    #[arg(long)]
    client_cert_auth: bool,

    /// Path to peer TCP TLS certificate PEM.
    #[arg(long)]
    peer_cert_file: Option<PathBuf>,

    /// Path to peer TCP TLS private key PEM.
    #[arg(long)]
    peer_key_file: Option<PathBuf>,

    /// Path to peer CA PEM for verifying peer certificates.
    #[arg(long)]
    peer_trusted_ca_file: Option<PathBuf>,

    /// Require peer mTLS client certificate authentication.
    #[arg(long)]
    peer_client_cert_auth: bool,

    /// Optional TLS server name override for outbound peer certificate verification.
    #[arg(long)]
    peer_server_name: Option<String>,

    /// Preferred leader order as comma-separated numeric node IDs.
    #[arg(long)]
    leader_order: Option<String>,

    /// Retransmit floor in milliseconds (`quepaxa::Config::retransmit_interval`).
    #[arg(long)]
    retransmit_ms: Option<u64>,

    /// Minimum adaptive hedge delay in milliseconds (`quepaxa::Config::hedge_min`).
    #[arg(long)]
    hedge_min_ms: Option<u64>,

    /// Maximum adaptive hedge delay in milliseconds (`quepaxa::Config::hedge_max`).
    #[arg(long)]
    hedge_max_ms: Option<u64>,

    /// Maximum concurrent slots per replica (`quepaxa::Config::max_in_flight_slots`).
    #[arg(long)]
    max_in_flight_slots: Option<u32>,

    /// Online `in_flight_slots` tuning (`on`/`off` or `true`/`false`).
    #[arg(long, value_parser = parse_on_off)]
    tune_in_flight_slots: Option<bool>,

    /// Adaptive leader placement (`on`/`off` or `true`/`false`).
    #[arg(long, value_parser = parse_on_off)]
    placement: Option<bool>,

    /// Placement sustain,hold periods in milliseconds (e.g. `30000,120000`).
    #[arg(long)]
    placement_periods: Option<String>,

    /// Initial voting member IDs (comma-separated) for a joining node outside the initial quorum.
    #[arg(long)]
    initial_members: Option<String>,

    /// Backend storage quota in bytes (`0` disables automatic `NOSPACE` alarm enforcement).
    #[arg(long, default_value_t = DEFAULT_QUOTA_BACKEND_BYTES)]
    quota_backend_bytes: u64,

    /// Automatic MVCC compaction mode (`periodic` or `revision`).
    #[arg(long, default_value = "periodic")]
    auto_compaction_mode: String,

    /// Peer-to-peer consensus transport (`tcp` or `quic`).
    #[arg(long, default_value = "tcp", value_parser = parse_peer_transport)]
    peer_transport: PeerTransport,

    /// Automatic MVCC compaction retention (`0` disables; e.g. `1h`, `30m`, `5s` or revision count).
    #[arg(long, default_value = "0")]
    auto_compaction_retention: String,
}

fn parse_peer_transport(spec: &str) -> std::result::Result<PeerTransport, String> {
    match spec.trim().to_ascii_lowercase().as_str() {
        "tcp" => Ok(PeerTransport::Tcp),
        "quic" => Ok(PeerTransport::Quic),
        other => Err(format!("invalid --peer-transport '{other}'; expected tcp or quic")),
    }
}

fn parse_on_off(spec: &str) -> std::result::Result<bool, String> {
    match spec.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "1" => Ok(true),
        "off" | "false" | "0" => Ok(false),
        other => Err(format!("invalid boolean '{other}'; expected on/off or true/false")),
    }
}

fn parse_node_id_list(flag: &str, spec: &str) -> Result<Vec<u32>> {
    spec.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u32>().with_context(|| format!("invalid {flag} id '{s}'")))
        .collect()
}

fn parse_placement_periods(spec: &str) -> Result<(u64, u64)> {
    let Some((s_ms, h_ms)) = spec.split_once(',') else {
        bail!("invalid --placement-periods '{spec}'; expected sustain_ms,hold_ms");
    };
    let sustain = s_ms.trim().parse::<u64>().context("invalid sustain_ms")?;
    let hold = h_ms.trim().parse::<u64>().context("invalid hold_ms")?;
    Ok((sustain, hold))
}

fn parse_auto_compaction(mode: &str, retention: &str) -> Result<Option<AutoCompaction>> {
    let raw = retention.trim();
    if raw.is_empty() || raw == "0" {
        return Ok(None);
    }
    match mode.trim().to_ascii_lowercase().as_str() {
        "periodic" => {
            let dur = parse_go_like_duration(raw)?;
            if dur.is_zero() {
                Ok(None)
            } else {
                Ok(Some(AutoCompaction::Periodic { retention: dur }))
            }
        }
        "revision" => {
            let keep: i64 = raw.parse().with_context(|| {
                format!("invalid --auto-compaction-retention '{raw}' for revision mode")
            })?;
            if keep <= 0 {
                Ok(None)
            } else {
                Ok(Some(AutoCompaction::Revision { keep_revisions: keep }))
            }
        }
        other => {
            bail!("invalid --auto-compaction-mode '{other}'; expected 'periodic' or 'revision'")
        }
    }
}

fn parse_go_like_duration(raw: &str) -> Result<Duration> {
    if let Ok(hours) = raw.parse::<u64>() {
        return Ok(Duration::from_secs(hours.saturating_mul(3600)));
    }
    let mut rest = raw;
    let mut total_ns: f64 = 0.0;
    let mut saw_part = false;
    while !rest.is_empty() {
        let num_end = rest.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(rest.len());
        if num_end == 0 {
            bail!("invalid duration '{raw}'");
        }
        let val: f64 =
            rest[..num_end].parse().with_context(|| format!("invalid duration '{raw}'"))?;
        rest = &rest[num_end..];
        let unit_end = rest.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let mult_ns: f64 = match unit {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60.0 * 1e9,
            "h" => 3600.0 * 1e9,
            _ => bail!("invalid duration unit '{unit}' in '{raw}'"),
        };
        total_ns += val * mult_ns;
        saw_part = true;
    }
    if !saw_part || !total_ns.is_finite() || total_ns < 0.0 {
        bail!("invalid duration '{raw}'");
    }
    Ok(Duration::from_nanos(total_ns.round().min(u64::MAX as f64) as u64))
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
    tls_enabled: bool,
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
    let scheme = if tls_enabled { "https" } else { "http" };
    map.entry(self_id).or_insert_with(|| format!("{scheme}://{self_client}"));
    Ok(map)
}

fn build_client_tls(args: &Args) -> Result<Option<ServerTlsOptions>> {
    match (&args.cert_file, &args.key_file) {
        (Some(cert), Some(key)) => {
            if args.client_cert_auth && args.trusted_ca_file.is_none() {
                bail!("--client-cert-auth requires --trusted-ca-file");
            }
            let ca = if args.client_cert_auth { args.trusted_ca_file.as_deref() } else { None };
            let opts = ServerTlsOptions::from_files(cert, key, ca)
                .context("failed to load client TLS files")?;
            Ok(Some(opts))
        }
        (None, None) => {
            if args.client_cert_auth || args.trusted_ca_file.is_some() {
                bail!("--client-cert-auth / --trusted-ca-file require --cert-file and --key-file");
            }
            Ok(None)
        }
        _ => bail!("--cert-file and --key-file must both be specified"),
    }
}

fn build_peer_tls(args: &Args) -> Result<Option<PeerTlsConfig>> {
    match (&args.peer_cert_file, &args.peer_key_file, &args.peer_trusted_ca_file) {
        (Some(cert), Some(key), Some(ca)) => {
            let cfg = PeerTlsConfig::from_files(
                cert,
                key,
                ca,
                args.peer_client_cert_auth,
                args.peer_server_name.clone(),
            )
            .context("failed to load peer TLS files")?;
            Ok(Some(cfg))
        }
        (None, None, None) => {
            if args.peer_client_cert_auth || args.peer_server_name.is_some() {
                bail!(
                    "--peer-client-cert-auth / --peer-server-name require --peer-cert-file, --peer-key-file, and --peer-trusted-ca-file"
                );
            }
            Ok(None)
        }
        _ => bail!(
            "--peer-cert-file, --peer-key-file, and --peer-trusted-ca-file must all be specified together"
        ),
    }
}

async fn wait_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client_tls = build_client_tls(&args)?;
    let peer_tls = build_peer_tls(&args)?;
    let peers = parse_peers(&args.peers, args.id, args.listen_peer)?;
    let client_urls =
        parse_client_urls(&args.client_urls, args.id, args.listen_client, client_tls.is_some())?;
    let cluster_id = derive_cluster_id(&args.cluster);

    let mut cfg = NodeConfig::new(cluster_id, args.id, args.listen_peer, peers, args.data_dir);
    cfg.snapshot_every = args.snapshot_every;
    cfg.progress_notify_interval = Duration::from_secs(args.progress_notify_secs.max(1));
    cfg.client_urls = client_urls;
    cfg.peer_tls = peer_tls;
    cfg.peer_transport = args.peer_transport;
    cfg.leader_order =
        args.leader_order.as_deref().map(|s| parse_node_id_list("leader-order", s)).transpose()?;
    cfg.initial_members = args
        .initial_members
        .as_deref()
        .map(|s| parse_node_id_list("initial-members", s))
        .transpose()?;
    cfg.retransmit_ms = args.retransmit_ms;
    cfg.hedge_min_ms = args.hedge_min_ms;
    cfg.hedge_max_ms = args.hedge_max_ms;
    cfg.max_in_flight_slots = args.max_in_flight_slots;
    cfg.tune_in_flight_slots = args.tune_in_flight_slots;
    cfg.placement = args.placement;
    cfg.placement_periods_ms =
        args.placement_periods.as_deref().map(parse_placement_periods).transpose()?;
    cfg.quota_backend_bytes = args.quota_backend_bytes;
    cfg.auto_compaction =
        parse_auto_compaction(&args.auto_compaction_mode, &args.auto_compaction_retention)?;

    let node = ClusterNode::start(cfg, tokio::runtime::Handle::current())
        .context("failed to start pelago consensus node")?;

    let mut server =
        PelagoServer::new(node.handle()).with_max_live_watch_queue(args.max_live_watch_queue);
    if let Some(tls) = client_tls {
        server = server.with_tls(tls);
    }

    let (sd_tx, mut sd_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_shutdown_signal().await;
        eprintln!("pelagod: shutting down...");
        let _ = sd_tx.send(true);
    });

    let (health_addr_bound, health_task) = if let Some(health_addr) = args.listen_health {
        let listener = TcpListener::bind(health_addr)
            .await
            .with_context(|| format!("failed to bind health server on {health_addr}"))?;
        let actual_addr = listener.local_addr().unwrap_or(health_addr);
        let mut h_sd = sd_rx.clone();
        let h_node = node.handle();
        let task = tokio::spawn(async move {
            let sig = async move {
                let _ = h_sd.wait_for(|v| *v).await;
            };
            if let Err(e) = serve_health_incoming(listener, h_node, sig).await {
                eprintln!("pelagod: health server error on {actual_addr}: {e}");
            }
        });
        (Some(actual_addr), Some(task))
    } else {
        (None, None)
    };

    eprintln!(
        "pelagod: node {} listening client={} peer={}{}",
        args.id,
        args.listen_client,
        node.peer_addr(),
        health_addr_bound.map_or_else(String::new, |a| format!(" health={a}"))
    );

    let mut grpc_sd = sd_rx.clone();
    let grpc_sig = async move {
        let _ = grpc_sd.wait_for(|v| *v).await;
    };
    let mut serve_fut = std::pin::pin!(server.serve(args.listen_client, grpc_sig));
    let serve_res = tokio::select! {
        res = &mut serve_fut => res,
        _ = sd_rx.wait_for(|v| *v) => {
            match tokio::time::timeout(Duration::from_secs(5), &mut serve_fut).await {
                Ok(res) => res,
                Err(_) => {
                    eprintln!("pelagod: gRPC graceful shutdown timed out after 5s; forcing close");
                    Ok(())
                }
            }
        }
    };
    serve_res.context("gRPC server error")?;
    if let Some(t) = health_task {
        let _ = t.await;
    }
    node.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_go_like_auto_compaction_flags() {
        assert_eq!(parse_auto_compaction("periodic", "0").unwrap(), None);
        assert_eq!(
            parse_auto_compaction("periodic", "1").unwrap(),
            Some(AutoCompaction::Periodic { retention: Duration::from_secs(3600) })
        );
        assert_eq!(
            parse_auto_compaction("periodic", "1h30m").unwrap(),
            Some(AutoCompaction::Periodic { retention: Duration::from_secs(5400) })
        );
        assert_eq!(
            parse_auto_compaction("periodic", "1.5s").unwrap(),
            Some(AutoCompaction::Periodic { retention: Duration::from_millis(1500) })
        );
        assert_eq!(
            parse_auto_compaction("revision", "1000").unwrap(),
            Some(AutoCompaction::Revision { keep_revisions: 1000 })
        );
        assert!(parse_auto_compaction("bogus", "1h").is_err());
        assert!(parse_auto_compaction("periodic", "5d").is_err());
    }
}

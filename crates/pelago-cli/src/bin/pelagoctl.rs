//! `pelagoctl` — command-line etcd v3 client for `pelagod`.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use pelago_client::{ClientTlsOptions, PelagoClient, prefix_end};
use pelago_proto::etcdserverpb::{WatchCreateRequest, WatchRequest, watch_request};
use pelago_proto::mvccpb::event::EventType;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

#[derive(Debug, Parser)]
#[command(name = "pelagoctl", about = "CLI client for pelago etcd v3 server")]
struct Args {
    /// gRPC endpoint URL (`http://...` or `https://...`).
    #[arg(long, default_value = "http://127.0.0.1:2379")]
    endpoint: String,

    /// Path to CA certificate PEM for verifying TLS server certificates.
    #[arg(long)]
    cacert: Option<PathBuf>,

    /// Path to client certificate PEM for mTLS.
    #[arg(long)]
    cert: Option<PathBuf>,

    /// Path to client private key PEM for mTLS.
    #[arg(long)]
    key: Option<PathBuf>,

    /// Optional TLS server domain name override.
    #[arg(long)]
    tls_domain: Option<String>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Put a key-value pair.
    Put {
        key: String,
        value: String,
        #[arg(long, default_value_t = 0)]
        lease: i64,
    },
    /// Get a key or prefix.
    Get {
        key: String,
        #[arg(long)]
        prefix: bool,
    },
    /// Delete a key.
    Del { key: String },
    /// Compact MVCC history up to a revision.
    Compact { revision: i64 },
    /// Watch a key or prefix.
    Watch {
        key: String,
        #[arg(long)]
        prefix: bool,
        #[arg(long, default_value_t = 0)]
        rev: i64,
    },
    /// Grant a new lease with TTL in seconds.
    LeaseGrant { ttl: i64 },
    /// Revoke an existing lease.
    LeaseRevoke { id: i64 },
    /// Inspect a lease's TTL and attached keys.
    LeaseTtl {
        id: i64,
        #[arg(long)]
        keys: bool,
    },
    /// Show endpoint status.
    Status,
    /// List cluster members.
    MemberList,
    /// Add a voting member or non-voting learner/observer to the cluster.
    MemberAdd {
        /// Peer transport URLs (comma-separated or repeated).
        #[arg(long = "peer-urls", value_delimiter = ',', required = true)]
        peer_urls: Vec<String>,
        /// Add as a non-voting learner/observer that catches up before promotion.
        #[arg(long)]
        learner: bool,
    },
    /// Promote a caught-up learner/observer to a full voting member.
    MemberPromote { id: String },
    /// Remove a member from the cluster by wire ID.
    MemberRemove { id: String },
    /// Update a member's peer transport URLs.
    MemberUpdate {
        id: String,
        /// New peer transport URLs (comma-separated or repeated).
        #[arg(long = "peer-urls", value_delimiter = ',', required = true)]
        peer_urls: Vec<String>,
    },
    /// Save a point-in-time MVCC snapshot to a file.
    Snapshot { output: PathBuf },
    /// Restore a saved snapshot (`PLGSNAP` v5) into an offline node's data directory.
    SnapshotRestore {
        input: PathBuf,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Re-initialize an offline node's data directory into a new cluster from a `snapshot.bin`
    /// (`PLGNSNP2`) file via QuePaxa disaster recovery (`recover_new_cluster`).
    RecoverCluster {
        /// Path to a saved `snapshot.bin` (`PLGNSNP2`) file.
        input: PathBuf,
        #[arg(long)]
        data_dir: PathBuf,
        /// New cluster name (must differ from the snapshot's original cluster).
        #[arg(long)]
        cluster_name: String,
        /// Numeric node ID of this recovered member.
        #[arg(long)]
        id: u32,
        /// Comma-separated new cluster member IDs (accepts `0,1,2` or `0=host:port,...`).
        #[arg(long)]
        peers: String,
        #[arg(long)]
        force: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    match args.cmd {
        Cmd::SnapshotRestore { input, data_dir, force } => {
            let bytes = std::fs::read(&input)
                .with_context(|| format!("read snapshot {}", input.display()))?;
            let rev = pelago_node::restore_bootstrap_snapshot(&bytes, &data_dir, force)
                .map_err(anyhow::Error::msg)?;
            println!("restored {} bytes to {} (revision={rev})", bytes.len(), data_dir.display());
            return Ok(());
        }
        Cmd::RecoverCluster { input, data_dir, cluster_name, id, peers, force } => {
            let bytes = std::fs::read(&input)
                .with_context(|| format!("read snapshot {}", input.display()))?;
            let cluster_id = pelago_node::derive_cluster_id(&cluster_name);
            let members = parse_peer_id_list(&peers)?;
            let rev = pelago_node::recover_cluster_from_snapshot(
                &bytes, &data_dir, cluster_id, id, members, force,
            )
            .map_err(anyhow::Error::msg)?;
            println!(
                "recovered cluster '{}' ({} bytes) to {} (revision={rev})",
                cluster_name,
                bytes.len(),
                data_dir.display()
            );
            return Ok(());
        }
        _ => {}
    }
    let tls_flags_set = args.cacert.is_some()
        || args.cert.is_some()
        || args.key.is_some()
        || args.tls_domain.is_some();
    if tls_flags_set && args.endpoint.starts_with("http://") {
        bail!("TLS flags require an https:// --endpoint URL");
    }
    let use_tls = args.endpoint.starts_with("https://") || tls_flags_set;
    let mut client = if use_tls {
        if args.cert.is_some() != args.key.is_some() {
            bail!("--cert and --key must both be specified for mTLS");
        }
        let tls = ClientTlsOptions::from_files(
            args.cacert.as_deref(),
            args.cert.as_deref(),
            args.key.as_deref(),
            args.tls_domain,
        )
        .context("failed to load client TLS files")?;
        PelagoClient::connect_with_tls(args.endpoint, &tls).await?
    } else {
        PelagoClient::connect(args.endpoint).await?
    };

    match args.cmd {
        Cmd::Put { key, value, lease } => {
            let resp = client.put(key.into_bytes(), value.into_bytes(), lease).await?;
            println!("OK (revision={})", resp.header.map_or(0, |h| h.revision));
        }
        Cmd::Get { key, prefix } => {
            let resp = if prefix {
                client.get_prefix(key.into_bytes()).await?
            } else {
                client.get(key.into_bytes()).await?
            };
            for kv in resp.kvs {
                println!(
                    "{}\n{}",
                    String::from_utf8_lossy(&kv.key),
                    String::from_utf8_lossy(&kv.value)
                );
            }
        }
        Cmd::Del { key } => {
            let resp = client.delete(key.into_bytes()).await?;
            println!("{}", resp.deleted);
        }
        Cmd::Compact { revision } => {
            client.compact(revision).await?;
            println!("compacted revision {revision}");
        }
        Cmd::Watch { key, prefix, rev } => {
            let key_bytes = key.into_bytes();
            let range_end = if prefix { prefix_end(&key_bytes) } else { Vec::new() };
            let (tx, rx) = mpsc::channel(4);
            let _ = tx
                .send(WatchRequest {
                    request_union: Some(watch_request::RequestUnion::CreateRequest(
                        WatchCreateRequest {
                            key: key_bytes.into(),
                            range_end: range_end.into(),
                            start_revision: rev,
                            progress_notify: true,
                            filters: Vec::new(),
                            prev_kv: true,
                            watch_id: 0,
                            fragment: false,
                        },
                    )),
                })
                .await;
            let mut stream = client.watch_mut().watch(ReceiverStream::new(rx)).await?.into_inner();
            while let Some(msg) = stream.next().await {
                let resp = msg?;
                if resp.canceled {
                    eprintln!(
                        "watch canceled: {} (compact_rev={})",
                        resp.cancel_reason, resp.compact_revision
                    );
                    break;
                }
                for ev in resp.events {
                    let kind = if ev.r#type == EventType::Delete as i32 { "DELETE" } else { "PUT" };
                    if let Some(kv) = ev.kv {
                        println!(
                            "{kind} {} = {} (rev={})",
                            String::from_utf8_lossy(&kv.key),
                            String::from_utf8_lossy(&kv.value),
                            kv.mod_revision
                        );
                    }
                }
            }
        }
        Cmd::LeaseGrant { ttl } => {
            let resp = client.lease_grant(ttl).await?;
            println!("lease {} granted with TTL({}s)", resp.id, resp.ttl);
        }
        Cmd::LeaseRevoke { id } => {
            client.lease_revoke(id).await?;
            println!("lease {id} revoked");
        }
        Cmd::LeaseTtl { id, keys } => {
            let resp = client.lease_ttl(id, keys).await?;
            println!(
                "lease {} granted({}s), remaining({}s), keys={}",
                resp.id,
                resp.granted_ttl,
                resp.ttl,
                resp.keys.len()
            );
        }
        Cmd::Status => {
            let st = client.status().await?;
            println!(
                "version={} leader={} revision={} commit={} applied={} db_size={}",
                st.version,
                st.leader,
                st.header.map_or(0, |h| h.revision),
                st.raft_index,
                st.raft_applied_index,
                st.db_size
            );
        }
        Cmd::MemberList => {
            let list = client.member_list().await?;
            for m in list.members {
                println!(
                    "id={} name={} learner={} peers={:?} clients={:?}",
                    m.id, m.name, m.is_learner, m.peer_ur_ls, m.client_ur_ls
                );
            }
        }
        Cmd::MemberAdd { peer_urls, learner } => {
            let resp = client.member_add(peer_urls, learner).await?;
            if let Some(m) = resp.member {
                println!(
                    "added member id={} name={} learner={} peers={:?}",
                    m.id, m.name, m.is_learner, m.peer_ur_ls
                );
            }
        }
        Cmd::MemberPromote { id } => {
            let wire_id = parse_member_id(&id)?;
            let resp = client.member_promote(wire_id).await?;
            println!("promoted member {wire_id}; members={}", resp.members.len());
        }
        Cmd::MemberRemove { id } => {
            let wire_id = parse_member_id(&id)?;
            let resp = client.member_remove(wire_id).await?;
            println!("removed member {wire_id}; remaining={}", resp.members.len());
        }
        Cmd::MemberUpdate { id, peer_urls } => {
            let wire_id = parse_member_id(&id)?;
            let resp = client.member_update(wire_id, peer_urls).await?;
            println!("updated member {wire_id}; members={}", resp.members.len());
        }
        Cmd::Snapshot { output } => {
            let bytes = client.snapshot().await?;
            std::fs::write(&output, &bytes)
                .with_context(|| format!("write snapshot to {}", output.display()))?;
            println!("saved {} bytes to {}", bytes.len(), output.display());
        }
        Cmd::SnapshotRestore { .. } | Cmd::RecoverCluster { .. } => {
            unreachable!("handled offline above")
        }
    }
    Ok(())
}

fn parse_peer_id_list(spec: &str) -> Result<Vec<u32>> {
    let mut ids = Vec::new();
    for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let id_str = item.split_once('=').map_or(item, |(id, _)| id).trim();
        let id = id_str.parse::<u32>().with_context(|| format!("invalid peer id '{item}'"))?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    if ids.is_empty() {
        bail!("--peers must contain at least one member ID");
    }
    Ok(ids)
}

fn parse_member_id(raw: &str) -> Result<u64> {
    let s = raw.trim();
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u64::from_str_radix(hex, 16).with_context(|| format!("invalid hex member id '{raw}'"))
    } else {
        s.parse::<u64>().with_context(|| format!("invalid member id '{raw}'"))
    }
}

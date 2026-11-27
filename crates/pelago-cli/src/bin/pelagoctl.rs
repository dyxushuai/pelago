//! `pelagoctl` — command-line etcd v3 client for `pelagod`.

use anyhow::Result;
use clap::{Parser, Subcommand};
use pelago_client::{PelagoClient, prefix_end};
use pelago_proto::etcdserverpb::{WatchCreateRequest, WatchRequest, watch_request};
use pelago_proto::mvccpb::event::EventType;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

#[derive(Debug, Parser)]
#[command(name = "pelagoctl", about = "CLI client for pelago etcd v3 server")]
struct Args {
    /// gRPC endpoint URL.
    #[arg(long, default_value = "http://127.0.0.1:2379")]
    endpoint: String,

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
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut client = PelagoClient::connect(args.endpoint).await?;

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
                            key: key_bytes,
                            range_end,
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
                    "id={} name={} peers={:?} clients={:?}",
                    m.id, m.name, m.peer_ur_ls, m.client_ur_ls
                );
            }
        }
    }
    Ok(())
}

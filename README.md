# pelago

Cross-region strongly consistent coordination KV service built on
[`quepaxa`](https://github.com/dyxushuai/quepaxa) consensus, implementing an etcd v3
wire-compatible API subset designed for Kubernetes (`kube-apiserver`) and service
discovery / registry workloads.

> **Status:** Private development. See `AGENTS.md` for visibility and release gate criteria.

## Workspace Layout

- `crates/pelago-proto` — Vendored etcd v3.7.2 protobuf definitions (`KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`).
- `crates/pelago-mvcc` — Pure, deterministic MVCC state machine (history, compaction, transactions, epoch-fenced leases, CRC32 snapshots).
- `crates/pelago-watch` — Watch hub with historical revision catch-up, live fanout, filtering, `prev_kv`, and `ProgressNotify`.
- `crates/pelago-node` — `quepaxa::Replica` runtime with CRC32-framed WAL, atomic snapshots, TCP peer mesh, and lease-expiry scheduler.
- `crates/pelago-server` — etcd v3 gRPC server built on `tonic`.
- `crates/pelago-client` — Rust etcd v3 client plus distributed `Lock` and `Election` recipes.
- `crates/pelago-cli` — `pelagod` daemon and `pelagoctl` CLI.
- `tests/etcd-compat` — Unmodified Go `go.etcd.io/etcd/client/v3` (`KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`, `concurrency`, `naming/endpoints`), Kubernetes `kube-apiserver`/Kine patterns, mTLS, slow-consumer Watch recovery, process-kill failover, and `etcdctl` CLI compatibility suite.
- `tests/kube-apiserver` — Real upstream Kubernetes `v1.32.2` `kube-apiserver` integration suite against a live 3-node mTLS `pelagod` cluster (see `docs/kube-apiserver.md`).
- `bench/` — Reproducible 3-node LAN benchmark harness comparing `pelagod` against `etcd v3.7.2` on host `ext4` `fsync` (see `docs/benchmarks.md`).

## Quick Start

```sh
scripts/check.sh
scripts/check-etcd-compat.sh
scripts/check-kube-apiserver.sh
bench/run-lan.sh --smoke

# Single-node local server
cargo run --bin pelagod -- \
  --id 0 \
  --listen-client 127.0.0.1:2379 \
  --listen-peer 127.0.0.1:2380 \
  --data-dir /tmp/pelago-node-0

# Client operations
cargo run --bin pelagoctl -- --endpoint http://127.0.0.1:2379 put /hello world
cargo run --bin pelagoctl -- --endpoint http://127.0.0.1:2379 get /hello
```

# pelago

Cross-region strongly consistent coordination KV service built on
[`quepaxa`](https://github.com/dyxushuai/quepaxa) consensus, implementing an etcd v3
wire-compatible API subset designed for Kubernetes (`kube-apiserver`), CoreDNS,
and distributed service discovery / coordination workloads.

> Verified against upstream Kubernetes `kube-apiserver v1.32.2`, CoreDNS `1.12.0`, unmodified Go `client/v3` + `etcdctl v3.5.17`, and 3-node LAN / 5-region emulated WAN benchmarks vs `etcd v3.7.2` (see `docs/benchmarks.md`).

## Workspace Layout

- `crates/pelago-proto` — Vendored etcd v3.7.2 protobuf definitions (`KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`).
- `crates/pelago-mvcc` — Pure, deterministic MVCC state machine (history, compaction, transactions, epoch-fenced leases, CRC32 snapshots).
- `crates/pelago-watch` — Watch hub with historical revision catch-up, live fanout, filtering, `prev_kv`, and `ProgressNotify`.
- `crates/pelago-node` — `quepaxa::Replica` runtime with CRC32-framed WAL (`fdatasync` group commit), atomic snapshots, prioritized event loop (`DiskDone` / `Peer` / client ingress), TCP/mTLS peer mesh, and lease-expiry scheduler.
- `crates/pelago-server` — etcd v3 gRPC server built on `tonic` with `/health`, `/livez`, `/readyz`, client TLS/mTLS, and Prometheus `/metrics`.
- `crates/pelago-client` — Rust etcd v3 client plus distributed `Lock` and `Election` recipes.
- `crates/pelago-cli` — `pelagod` daemon (with consensus tuning flags such as `--leader-order`, `--retransmit-ms`, `--hedge-min-ms`, `--hedge-max-ms`, `--max-in-flight-slots`, `--tune-in-flight-slots`, `--placement`, `--placement-periods`) and `pelagoctl` CLI (including `snapshot` and offline `snapshot-restore`).
- `tests/etcd-compat` — Unmodified Go `go.etcd.io/etcd/client/v3` (`KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`, `concurrency`, `naming/endpoints`), Kubernetes `kube-apiserver`/Kine patterns, mTLS, slow-consumer Watch recovery, process-kill failover, and `etcdctl` CLI compatibility suite.
- `tests/kube-apiserver` — Real upstream Kubernetes `v1.32.2` `kube-apiserver` integration suite against a live 3-node mTLS `pelagod` cluster (see `docs/kube-apiserver.md`).
- `tests/coredns` — Real upstream CoreDNS `1.12.0` (`etcd` plugin) integration suite verifying A, SRV, TXT, live delete propagation, and node `SIGKILL` failover against a 3-node `pelagod` cluster.
- `bench/` — Reproducible 3-node LAN (`bench/run-lan.sh`) and 5-region `tc netem` WAN (`bench/run-wan.sh`) harnesses comparing `pelagod` against `etcd v3.7.2` and `etcd-tuned` on host `ext4` `fsync` (see `docs/benchmarks.md`).

## Quick Start

```sh
# Fast lane & compatibility suites
scripts/check.sh
scripts/check-etcd-compat.sh
scripts/check-coredns.sh
scripts/check-kube-apiserver.sh

# LAN & 5-region WAN benchmarks vs etcd v3.7.2
bench/run-lan.sh --smoke
bench/run-wan.sh --smoke
bench/run-lan.sh
bench/run-wan.sh

# Single-node local server
cargo run --bin pelagod -- \
  --id 0 \
  --listen-client 127.0.0.1:2379 \
  --listen-peer 127.0.0.1:2380 \
  --data-dir /tmp/pelago-node-0

# Client operations, snapshot backup, and offline restore
cargo run --bin pelagoctl -- --endpoint http://127.0.0.1:2379 put /hello world
cargo run --bin pelagoctl -- --endpoint http://127.0.0.1:2379 get /hello
cargo run --bin pelagoctl -- --endpoint http://127.0.0.1:2379 snapshot /tmp/cluster.snap
cargo run --bin pelagoctl -- snapshot-restore /tmp/cluster.snap --data-dir /tmp/pelago-node-0 --force
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).

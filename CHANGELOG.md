# Changelog

All notable changes to this project will be documented in this file.

## [0.1.0] - 2026-11-29

### Added

- Multi-crate workspace (`pelago-proto`, `pelago-mvcc`, `pelago-watch`, `pelago-node`, `pelago-server`, `pelago-client`, `pelago-cli`) delivering an etcd v3 wire-compatible strongly consistent KV service on `quepaxa = "0.9.0"`.
- CRC32-framed WAL with `fdatasync` group commit, atomic snapshots (`--snapshot-every`), offline `pelagoctl snapshot-restore`, prioritized event loop, TCP/mTLS peer mesh, dynamic membership (`member_add` / `member_remove` / `member_promote`), and leader placement controls.
- Watch hub with historical revision catch-up, live fanout, `prev_kv`, filters, and `ProgressNotify`, plus epoch-fenced leases with keepalive, revoke, and automated expiry.
- Compatibility & verification suites covering upstream `kube-apiserver v1.32.2`, CoreDNS `1.12.0` (`etcd` plugin), `go.etcd.io/etcd/client/v3` + `etcdctl v3.5.17`, and a Docker-isolated 3-node LAN & 5-region WAN benchmark harness (`tmpfs` & `disk` profiles, `4 KiB` prefilled + cold RTO, `watch-fanout`, `lease-churn`, `large-wan`, symmetric disk measurement, and `disk-asym` detection).

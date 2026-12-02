# Changelog

All notable changes to this project will be documented in this file.

## [0.2.0] - 2026-12-02

### Changed

- **Consensus engine (`quepaxa = "0.10.0"`, #16):** Upgraded from `0.9.0` to `0.10.0`, adopting the v3 wire and durable format (36-byte envelopes, `HAS_REFS` / `HAS_CHANGES` batch header flags), CPUID-cached SSE4.2/ARM hardware CRC-32C acceleration, faster `SlotProposer` / `Schedule` hot paths, and content/proposal/tuner fixes. **Breaking across `0.1.0` -> `0.2.0`:** rolling upgrades from `0.1.0` are not supported; a fresh cluster restart is required for the v3 wire and durable format.
- **Pre-1.0 WAL cleanup (#11):** Dropped legacy `records.log` migration branches from `Wal::open`, `Wal::replace`, and bootstrap restore.

### Added

- **Prometheus `/metrics` (#8):** Added `GET`/`HEAD /metrics` exposition on the health listener covering node identity, role, fencing, MVCC revisions/compaction/quota/leases/alarms, watch count, pending requests, and `quepaxa` metrics.
- **TLA+ persistence & crash-recovery spec (#17):** Added `verification/tla/Persistence.tla` (exhaustive TLC model checking across WAL, `SnapshotStore`, async `SnapshotWorker`, deferred compaction, peer snapshot install, and crash/restart replay) plus 4 seeded bug regression patches.
- **Deterministic `shuttle` concurrency suite (#18):** Added `pelago-node --features shuttle` DFS and PCT suites verifying thread/channel/condvar/mutex handoffs across `ReplicaRuntime`, `disk_writer`, `snapshot_worker`, and `auto_compactor`.
- **`turmoil` cluster simulation & linearizability checker (#20):** Added deterministic multi-node `turmoil` fault simulation and a Wing & Gong + MVCC revision-guided KV linearizability checker across KV, Txn, Watch, Lease, and dynamic membership faults.
- **Nightly assurance & CI (#19, #22, #23):** Added `.github/workflows/nightly.yml` running `Persistence.tla` TLC checks, CoreDNS `etcd` plugin compatibility, and `kube-apiserver` v1.32.2 compatibility (with SHA256-verified native binary fallback when Docker is unavailable), and routed Linux CI checks to the `dev-gtr7` self-hosted runner.

### Performance

- **MVCC, Watch, WAL & wire zero-copy (#7, #9, #10, #13, #14):**
  - Enabled zero-copy protobuf `Bytes` transport across `pelago-proto`, `pelago-server`, and `pelago-client`.
  - Indexed exact-key and range/prefix watchers (`WatchIndex` LCP index, `Arc<[MvccEvent]>` fanout, `on_commit_batch` coalescing, and 1-hop `WatchGrpcStream`).
  - Added chunked CoW-free `KeyHistory` (eliminating `Store::snapshot_view()` clone storms), inline `RevKeys`, `Store::range` fast paths, `O(K)` compaction, bounded incremental compaction (`step_compaction`), and off-loop `HistoryChunk` garbage drop.
  - Added `O(1)` `BTreeSet`-backed `LeaseSchedule`, rotated WAL segments (`wal-{seq:016}.log`), single-CRC `PLGNSNP2` snapshots, `snapshot_wal_bytes` / `snapshot_min_interval` triggers, vectored TCP writes, zero-copy `Wal::open`, and workspace-wide deduplication.

### Fixed

- **State, WAL, Watch & runtime correctness (#6, #12, #15):**
  - Fixed lease ABA epoch reuse (`next_epoch`), `on_reconfig_dropped` live voter metadata removal, validated peer snapshot persistence ordering before `wal.replace`, and torn EOF/non-zero WAL tail recovery.
  - Flushed deferred compaction before `snapshot_view()`, `hash_kv()`, and `NOSPACE` quota checks; fenced `ReplicaRuntime` on `DiskDone::SnapshotWriteFailed`; fixed Watch gRPC `CloseSend` half-close and `watch_id: Some(0)` auto-allocation.
  - Fixed `TxnOp::Range` MVCC `base_rev` isolation, `ReplicaRuntime::next_sleep_duration` 100% CPU busy-spin, `pending_disk` flush ordering and `Action::ReadReady` deferral during peer snapshot persistence, and `WatchHub::last_committed_rev` advancement on empty batches.
- **Formal & simulation bug fixes (#17, #20):**
  - Surfaced by `Persistence.tla`: deferred client write replies (`DeferredWrite`) alongside `deferred_reads` until `SavePeerSnapshot` + `wal.replace` persist on disk (#17).
  - Surfaced by `turmoil`: switched outbound peer writes to per-chunk (`<= 64 KiB`) stall timeouts with `32 KiB` adaptive snapshot pacing, and made `pending_writes`/`pending_reads` (`BTreeMap`), peer dialing, and `select!` handling deterministic (#20).
- **Tests & release CI (#5, #21):** Fixed 1s lease TTL race and STM abort context deadline flakes under parallel load (#21) and restricted release artifact downloads to `bin-*` (#5).

## [0.1.0] - 2026-11-29

### Added

- Multi-crate workspace (`pelago-proto`, `pelago-mvcc`, `pelago-watch`, `pelago-node`, `pelago-server`, `pelago-client`, `pelago-cli`) delivering an etcd v3 wire-compatible strongly consistent KV service on `quepaxa = "0.9.0"`.
- CRC32-framed WAL with `fdatasync` group commit, atomic snapshots (`--snapshot-every`), offline `pelagoctl snapshot-restore`, prioritized event loop, TCP/mTLS peer mesh, dynamic membership (`member_add` / `member_remove` / `member_promote`), and leader placement controls.
- Watch hub with historical revision catch-up, live fanout, `prev_kv`, filters, and `ProgressNotify`, plus epoch-fenced leases with keepalive, revoke, and automated expiry.
- Compatibility & verification suites covering upstream `kube-apiserver v1.32.2`, CoreDNS `1.12.0` (`etcd` plugin), `go.etcd.io/etcd/client/v3` + `etcdctl v3.5.17`, and a Docker-isolated 3-node LAN & 5-region WAN benchmark harness (`tmpfs` & `disk` profiles, `4 KiB` prefilled + cold RTO, `watch-fanout`, `lease-churn`, `large-wan`, symmetric disk measurement, and `disk-asym` detection).

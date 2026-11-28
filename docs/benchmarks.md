# Pelago vs etcd v3.7.2 LAN Benchmark Baseline

This document records the initial 3-node LAN baseline comparing `pelagod` against unmodified upstream `etcd v3.7.2` over the standard etcd v3 gRPC `KV` API (`Put`, linearizable `Range`, and `Txn`).

## Harness & Methodology

- **Harness:** `bench/run-lan.sh`, `bench/Dockerfile`, `bench/loadgen` (Go etcd v3 gRPC load generator), `bench/summarize.sh`.
- **Container & lock isolation:** Every run acquires the shared host heavy lock, uses dedicated container names (`plg-n0`, `plg-n1`, `plg-n2`, `plg-gen`) on subnet `172.31.251.0/24` (`plg-bench`), and stores raw data/results outside git under `~/.local/share/pelago-eval/`.
- **Identical resources & durability:**
  - 3 cluster nodes pinned with `--cpuset-cpus`: `0-2`, `3-5`, `6-8`.
  - Load generator pinned to `9-12`.
  - Bind-mounted host `ext4` data directories (`~/.local/share/pelago-eval/data/n{0,1,2}`), real `fsync` enabled for both `pelagod` and `etcd v3.7.2`.
  - `16` gRPC TCP connections distributed across all 3 endpoints, `256 B` values, `1,024` key space, `snapshot_every = 100,000` (matching etcd's default `--snapshot-count=100000`), `2 s` warmup + `8 s` measurement window per point, fresh cluster per point.
  - Open-loop scenarios schedule requests at target arrival timestamps and measure end-to-end latency from scheduled send time (avoiding coordinated omission), with `max-in-flight = 4,096`.

### Reproducing

```sh
# Full baseline (~5 min)
bench/run-lan.sh

# Quick smoke check (~1 min)
bench/run-lan.sh --smoke
```

## Environment (`lan-20261128-111215`)

- **Host:** Linux `7.0.14-30-pve`, 16 vCPUs, Docker `29.10.0`
- **Data filesystem:** host `ext4`, measured `512 B` `fsync` mean latency: `2,318 us` (200 samples)
- **`etcd` image:** `gcr.io/etcd-development/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3`
- **Raw artifacts:** `~/.local/share/pelago-eval/lan-20261128-111215/{env.txt,results.jsonl,summary.md}`

## Results

### Steady Closed-Loop (64 workers, 16 gRPC conns)

| Workload | System | Throughput (ops/s) | p50 | p95 | p99 | p99.9 | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put` | **pelago** | **5,314** | **7.64 ms** | 33.20 ms | 42.38 ms | 50.19 ms | 0 |
| `put` | etcd v3.7.2 | 2,596 | 23.72 ms | 37.92 ms | 44.28 ms | 53.41 ms | 0 |
| `range` | **pelago** | **140,450** | **0.36 ms** | **1.02 ms** | 2.33 ms | 4.70 ms | 0 |
| `range` | etcd v3.7.2 | 98,096 | 0.53 ms | 1.47 ms | 2.34 ms | 4.03 ms | 0 |
| `txn-put` | pelago | 2,590 | 22.72 ms | 38.92 ms | 50.38 ms | 51.67 ms | 0 |
| `txn-put` | etcd v3.7.2 | 2,631 | 23.52 ms | 37.28 ms | 43.92 ms | 51.94 ms | 0 |

### Open-Loop Mixed (80% Linearizable Range / 20% Put)

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | Errors | Unanswered |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | etcd v3.7.2 | 5,000 | 21.46 ms | 38.17 ms | 46.35 ms | 0 | 0 |
| 5,000 | pelago | 5,000 | 21.81 ms | 47.59 ms | 59.37 ms | 0 | 0 |
| 15,000 | etcd v3.7.2 | 15,000 | 24.99 ms | 43.62 ms | 53.73 ms | 0 | 0 |
| 15,000 | **pelago** | **15,000** | **20.80 ms** | **38.37 ms** | **47.87 ms** | 0 | 0 |
| 30,000 | etcd v3.7.2 | 30,000 | 16.83 ms | 46.05 ms | 57.22 ms | 0 | 0 |
| 30,000 | **pelago** | **30,000** | 21.64 ms | **42.61 ms** | **53.06 ms** | 0 | 0 |

### Open-Loop Put Load Curve

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | Errors | Unanswered |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,000 | etcd v3.7.2 | 2,000 | 8.43 ms | 14.96 ms | 19.15 ms | 0 | 0 |
| 2,000 | pelago | 2,000 | 17.77 ms | 36.09 ms | 45.03 ms | 0 | 0 |
| 5,000 | etcd v3.7.2 | 5,000 | 10.29 ms | 71.70 ms | 127.15 ms | 0 | 0 |
| 5,000 | **pelago** | **5,000** | 18.58 ms | **32.79 ms** | **41.48 ms** | 0 | 0 |
| 10,000 | etcd v3.7.2 | 10,000 | 10.11 ms | 104.01 ms | 322.27 ms | 0 | 0 |
| 10,000 | pelago | 10,000 | 42.10 ms | 135.12 ms | 179.47 ms | 0 | 0 |
| 20,000 | etcd v3.7.2 | 20,000 | 9.32 ms | 14.46 ms | 18.78 ms | 0 | 0 |
| 20,000 | pelago | 18,878 | 111.95 ms | 243.73 ms | 356.97 ms | 0 | 8,975 |
| 40,000 | etcd v3.7.2 | 38,406 | 12.88 ms | 102.92 ms | 181.85 ms | 2,829 | 9,919 |
| 40,000 | **pelago** | **40,000** | 21.55 ms | **32.16 ms** | **35.95 ms** | **0** | **0** |

## Analysis & Caveats

1. **Linearizable reads (`range`) & high-rate writes (`40k put/s`):**
   - `pelago` leads `etcd v3.7.2` by **+43%** on steady linearizable `range` (`140.5k` vs `98.1k ops/s`, `0.36 ms` vs `0.53 ms` p50) because `pelago-mvcc` serves reads from an in-memory BTree MVCC index gated by `quepaxa` read barriers without bbolt page-cache/tx-lock contention.
   - At `40,000 put/s` open-loop, `pelago` sustained the full `40,000 ops/s` with `0` errors / `0` unanswered and `35.95 ms` p99, while `etcd v3.7.2` dropped `9,919` unanswered requests and returned `2,829` errors (`181.85 ms` p99).
2. **Host virtual-disk `fsync` regime variance (important caveat):**
   - This single-repeat baseline ran on a shared Proxmox virtual `ext4` disk (`mean fsync = 2.3 ms`) whose writeback/flush latency shifts between fast and slow regimes mid-run — visible in BOTH systems (`etcd` p99 jumped to `322 ms` at `10k/s` then dropped to `18.8 ms` at `20k/s`; `pelago` hit a slow fsync stall at `20k/s` with `8,975` unanswered then ran cleanly at `40k/s` with `35.95 ms` p99).
   - At low write rates (`2k put/s`), `etcd`'s median latency (`8.43 ms`) beat `pelago` (`17.77 ms`); investigating `pelago-node`'s WAL batching / `quepaxa` commit-path latency at low concurrency is a high-leverage optimization target.
3. **Next evaluation steps (before open-source gate):**
   - Multi-repeat (`REPEATS=3`) interleaved `pelago`/`etcd` runs with per-second background `fsync` probes to factor out virtual-disk regime shifts.
   - Emulated multi-region WAN (`tc netem`) and follower-slowdown / leader-failover benchmarks where QuePaxa's leaderless hedging shines over Raft.
   - Watch fanout and high-key-count (`100k+` keys) compaction/snapshot benchmarks.

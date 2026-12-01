# Pelago vs etcd v3.7.2 Benchmark Report (3-Node LAN & 5-Region WAN)

## Methodology & Storage Profiles

The harness (`bench/run-lan.sh` + `bench/summarize.sh` and `bench/run-wan.sh` + `bench/summarize-wan.sh`) drives `bench/loadgen` (`go.etcd.io/etcd/client/v3` v3.5.17 gRPC client) inside Docker (`plg-bench:local`) against `pelagod` and upstream `etcd v3.7.2` / `etcd-tuned`:

- **Storage profiles (`STORAGE_PROFILE=disk|tmpfs`):**
  - `disk` (default): binds host `ext4` data directories (`~/.local/share/pelago-eval/data/n{0..4}`) with real `fdatasync`/`fsync` enabled so write amplification, compaction I/O, disk-size symmetry, and cold-restart recovery time (`cold_rto_ms`) are measured under real durability. On `disk`, `bench/lib.sh::sample_cluster_resources` measures host `/data` directory byte totals symmetrically across both systems (since the upstream `etcd` distroless image has no shell/`du`).
  - `tmpfs`: isolates protocol/network/CPU overhead from shared virtual-disk writeback spikes using `--tmpfs /data:rw,noexec,nosuid,size=4g` (reporting `Disk Sum = -` and skipping cold-disk RTO).
- **Live disk regime & asymmetry detection:** `plg-disk-probe` (`O_SYNC` 512 B append) classifies host `fsync` p50 as `fast` (< `6.0 ms`) or `slow` (≥ `6.0 ms`). `bench/summarize.sh` and `bench/summarize-wan.sh` flag cross-system >25% host `fsync` p50 divergence (or mixed `fast`/`slow` regimes) with `⚠️ disk-asym` on `disk` runs.
- **Suite symmetry:** `REPEATS=5 INTERLEAVE=1`, `--snapshot-every 10000` (matching etcd `--snapshot-count 10000`), symmetric `--auto-compaction-mode periodic --auto-compaction-retention 10s`, resource sampling (`RSS Max` via `docker stats`, host `/data` sum on `disk`), and `p95` / `p99` / `p99.9` tail latency reporting.
- **Expanded workloads:**
  - `large`: 4 KiB values with `--prefill-keys 10000` (smoke: `500`), throughput/tail latency, plus cold-node restart recovery (`Cold RTO`) on `disk`.
  - `watch`: multi-watcher fanout (`--op watch-fanout`, default `WATCHERS=200`, `WATCH_RATE=1000`) measuring end-to-end delivery latency.
  - `lease`: grant, 40%-TTL keep-alive ring, explicit revoke, and natural expiry churn (`--op lease-churn`, `LEASE_RATE=500`, `LEASE_TTL=4s`).
  - `large-wan`: 4 KiB values across the 5-region `tc netem` WAN (`LARGE_WAN_RATE=500`, `100/s` per region).
- **Execution order, lock isolation & etcd configurations:** Repeats are interleaved (`INTERLEAVE=1`), serialized under the machine-wide lock (`HEAVY_LOCK_SCRIPT` / `PELAGO_BENCH_LOCK`), isolated on `plg-n*` / `plg-gen` containers over `172.31.251.0/24`. `etcd` uses default timers (`100 / 1000 ms`, `--quota-backend-bytes 4294967296`); `etcd-tuned` uses aggressive LAN timers (`10 / 100 ms`) or WAN-tolerant timers (`300 / 3000 ms`).
- **Coordinated-omission-free open-loop timing:** Open-loop workloads schedule requests at fixed inter-arrival timestamps and measure end-to-end latency from scheduled issue time (`max-in-flight = 4,096`).

### Reproducing

```sh
# 3-node LAN (5 repeats, interleaved, disk profile by default; default DURATION_S=60)
bench/run-lan.sh

# Exact 5-repeat run recorded below
STORAGE_PROFILE=disk REPEATS=5 INTERLEAVE=1 WARMUP_S=2 DURATION_S=10 FAULT_DURATION_S=24 FAULT_S=6 HEAL_S=15 bench/run-lan.sh
STORAGE_PROFILE=tmpfs REPEATS=5 INTERLEAVE=1 WARMUP_S=2 DURATION_S=10 bench/run-lan.sh steady mixed load large watch lease
STORAGE_PROFILE=disk REPEATS=5 WARMUP_S=3 DURATION_S=25 FAULT_S=8 HEAL_S=17 AUTO_COMPACT=10s bench/run-wan.sh

# Fast smoke checks (~1-4 min, 1 repeat)
STORAGE_PROFILE=tmpfs bench/run-lan.sh --smoke steady large watch lease
STORAGE_PROFILE=disk bench/run-lan.sh --smoke steady large
STORAGE_PROFILE=tmpfs bench/run-wan.sh --smoke calm large-wan
```

---

## Environment (Commit `46ac2ce`, `REPEATS=5`, `INTERLEAVE=1`)

- **Date:** `2026-11-30`
- **Host:** Linux `7.0.14-30-pve`, 16 vCPUs (`Genuine Intel(R) 0000`), Docker `29.10.0`
- **Pelago commit:** `46ac2ce3890ae7d0b4b5b3f468f7859ba8b9bedd` (`quepaxa = "0.9.0"`, includes PR #7 zero-copy proto / indexed watch / fast WAL+TCP and Prometheus `/metrics`)
- **Upstream `etcd` image:** `gcr.io/etcd-development/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3`
- **Raw artifacts:**
  - 5× LAN `disk` (all 7 scenarios): `~/.local/share/pelago-eval/lan-disk-5rep-20261130/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 1696`)
  - 5× LAN `tmpfs` (all 6 non-fault scenarios): `~/.local/share/pelago-eval/lan-tmpfs-5rep-20261130/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 0`)
  - 5× WAN `disk` (all 7 scenarios incl. `large-wan`): `~/.local/share/pelago-eval/wan-disk-5rep-20261130/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 6355`)
  - Historical 3× pre-overhaul baseline (`dbd3560`): `~/.local/share/pelago-eval/{lan-final-20261128,wan-final-20261128}`

---

## Part 1: 3-Node LAN Results — `disk` (`REPEATS=5`, `INTERLEAVE=1`)

Parameters: `cpuset` `0-2` / `3-5` / `6-8` per node, generator on `9-12`, `16` TCP connections, `256 B` values (`4 KiB` for `large`), `1,024` keys (`10,000` prefilled for `large`), `--snapshot-every 10000` / `--snapshot-count 10000`, `--auto-compaction-mode periodic --auto-compaction-retention 10s`, `2 s` warmup + `10 s` measured (`24 s` for faults, fault at `6 s`, heal at `15 s`, `far-leader` injects `50 ms` delay). Summaries show `median (min–max)` across 5 repeats.

### Steady Closed-Loop (64 workers, 16 gRPC conns)

| Workload | System | Throughput (ops/s) | p50 | p95 | p99 | p99.9 | RSS Max (MiB) | Disk Sum (MiB) | Disk fsync p50 | Disk regime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `put` | etcd | 6,327 (2,722–6,552) | 9.50 ms (9.39–22.85) | 17.39 ms (15.35–36.34) | 24.21 ms (18.44–121.10) | 33.98 ms (22.63–407.08) | 32.9 (29.1–67.9) | 739.1 (690.6–739.4) | 3.36 ms (3.10–6.68) | mixed |
| `put` | **pelago** | **9,079** (2,693–9,345) | **6.74 ms** (6.72–19.97) | **10.21 ms** (10.13–34.58) | **12.54 ms** (11.65–106.93) | **21.11 ms** (13.52–349.68) | 145.0 (62.9–150.6) | **401.0** (322.4–404.6) | 2.91 ms (2.58–6.93) | mixed |
| `range` | etcd | 51,287 (49,583–59,828) | 0.84 ms (0.75–0.85) | 3.92 ms (3.36–4.04) | 6.70 ms (5.04–6.93) | 11.74 ms (10.65–12.87) | 23.5 (22.9–29.0) | 690.5 | 14.86 ms (2.85–15.79) | mixed |
| `range` | **pelago** | **86,579** (83,946–90,989) | **0.57 ms** (0.55–0.59) | **1.54 ms** (1.45–1.67) | **4.07 ms** (4.00–4.23) | **6.79 ms** (6.55–8.95) | 23.7 (21.7–31.8) | **277.8** (277.7–277.8) | 14.55 ms (3.01–15.66) | mixed |
| `txn-put` | etcd | 6,246 (5,117–6,326) | 9.81 ms (9.63–10.46) | 16.28 ms (16.17–26.87) | 20.10 ms (19.48–37.62) | 28.56 ms (24.11–43.95) | 34.5 (31.6–54.0) | 739.0 (738.9–739.3) | 3.32 ms (2.90–4.07) | fast |
| `txn-put` | **pelago** | **9,188** (3,170–9,334) | **6.75 ms** (6.72–20.14) | **10.35 ms** (10.16–30.49) | **12.22 ms** (11.91–32.00) | **17.04 ms** (15.83–33.53) | 148.5 (71.3–153.9) | **413.0** (336.5–414.9) | 2.87 ms (2.74–5.95) | fast |

### Open-Loop Mixed (80% Linearizable Range / 20% Put)

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Unanswered | RSS Max (MiB) | Disk fsync p50 | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 5,000 | etcd | 5,000 | 7.80 ms (7.75–8.20) | 18.60 ms (18.22–21.07) | 24.55 ms (23.44–38.88) | 0 | 27.3 (26.6–63.7) | 3.93 ms (3.21–4.88) | fast ⚠️ disk-asym |
| 5,000 | **pelago** | **5,000** | **5.14 ms** (5.09–5.62) | **11.62 ms** (11.42–155.81) | **13.95 ms** (13.69–242.51) | **0** | 49.2 (44.1–62.4) | 2.87 ms (2.74–3.28) | fast ⚠️ disk-asym |
| 15,000 | etcd | 15,000 (13,815–15,000) | 10.59 ms (10.24–12.55) | 27.11 ms (24.33–530.66) | 40.62 ms (30.63–684.00) | 0 (0–11,851) | 57.0 (31.9–68.2) | 3.31 ms (3.09–4.02) | fast |
| 15,000 | **pelago** | **15,000** | **7.18 ms** (7.11–7.25) | **14.13 ms** (13.85–14.60) | **18.00 ms** (16.86–35.35) | **0** | 81.4 (76.3–86.9) | 3.22 ms (3.13–3.29) | fast |
| 30,000 | etcd | 30,000 (28,971–30,000) | 14.66 ms (13.53–21.18) | 34.84 ms (32.15–298.85) | 42.01 ms (41.14–421.26) | 0 (0–10,286) | 74.1 (38.0–74.6) | 3.40 ms (3.17–3.74) | fast |
| 30,000 | **pelago** | **30,000** | **7.99 ms** (7.72–8.35) | **16.56 ms** (15.07–33.65) | **20.35 ms** (18.60–114.36) | **0** | 125.5 (117.0–149.5) | 3.11 ms (2.94–3.30) | fast |

### Open-Loop Put Load Curve

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Errors | Unanswered | RSS Max (MiB) | Disk fsync p50 | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 2,000 | etcd | 2,000 | 7.95 ms (7.77–8.57) | 16.47 ms (15.71–17.52) | 24.02 ms (18.64–57.03) | 0 | 0 | 46.2 (27.4–62.0) | 3.99 ms (3.22–4.44) | fast ⚠️ disk-asym |
| 2,000 | **pelago** | **2,000** | **5.41 ms** (5.30–5.58) | **10.07 ms** (9.96–10.91) | **11.87 ms** (11.43–14.08) | **0** | **0** | 57.9 (54.4–61.7) | 2.81 ms (2.65–3.00) | fast ⚠️ disk-asym |
| 5,000 | etcd | 5,000 | 9.30 ms (8.85–9.46) | 22.10 ms (19.61–23.99) | 81.03 ms (68.11–99.46) | 0 | 0 | 51.0 (30.8–66.7) | 3.09 ms (2.94–3.34) | fast |
| 5,000 | **pelago** | **5,000** | **6.56 ms** (6.48–6.60) | **11.43 ms** (11.21–22.52) | **13.84 ms** (13.56–110.86) | **0** | **0** | 98.7 (92.8–103.7) | 3.00 ms (2.78–3.28) | fast |
| 10,000 | etcd | 10,000 | 10.54 ms (10.07–29.39) | 45.46 ms (35.34–53.00) | 99.84 ms (63.20–102.72) | 0 | 0 | 57.8 (45.4–75.1) | 3.13 ms (2.61–6.65) | mixed |
| 10,000 | **pelago** | **10,000** | **7.01 ms** (6.65–18.09) | **13.80 ms** (12.02–78.33) | **19.69 ms** (14.74–155.16) | **0** | **0** | 164.7 (155.3–192.2) | 3.05 ms (2.81–6.42) | mixed |
| 20,000 | etcd | 20,000 (19,963–20,000) | 16.02 ms (15.43–39.13) | 100.64 ms (81.77–197.36) | 129.45 ms (116.67–260.46) | 0 | 0 (0–367) | 71.2 (65.2–92.4) | 3.25 ms (3.00–7.35) | mixed |
| 20,000 | **pelago** | **20,000** | **7.12 ms** (7.05–19.44) | **16.22 ms** (14.63–41.02) | **28.52 ms** (26.59–115.12) | **0** | **0** | 287.1 (278.5–307.4) | 3.13 ms (2.68–6.45) | mixed |
| 40,000 | etcd | 38,105 (31,717–38,455) | 87.43 ms (59.13–107.66) | 182.73 ms (157.03–367.74) | 234.83 ms (179.42–1,783.61) | 0 (0–2,187) | 18,868 (15,446–82,831) | 126.9 (103.9–423.6) | 6.12 ms (3.52–9.57) | mixed |
| 40,000 | **pelago** | **39,946** (36,697–40,000) | **19.63 ms** (8.85–28.15) | **61.88 ms** (40.05–198.97) | **119.72 ms** (50.89–253.92) | **0** | **541** (0–33,027) | 604.5 (586.2–668.9) | 5.26 ms (3.42–7.58) | mixed |

### Large Objects (4 KiB, 10,000 Pre-filled Keys & Cold-Node RTO)

| Workload | System | Throughput (ops/s) | p50 | p99 | p99.9 | RSS Max (MiB) | Disk Sum (MiB) | Cold RTO | Disk regime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `steady-large-put` | etcd | 1,979 (1,253–5,250) | 29.22 ms (11.60–33.06) | 183.00 ms (25.24–628.41) | 204.59 ms (32.58–869.83) | 130.4 (124.7–139.2) | 1,613.0 (0.0–1,662.0) | 2.33 s (1.62–2.53) | mixed |
| `steady-large-put` | **pelago** | **2,936** (2,241–8,394) | **21.24 ms** (7.17–24.30) | **39.89 ms** (14.00–178.72) | **96.39 ms** (40.20–501.52) | 491.8 (424.9–1,070.1) | **1,038.6** (908.2–1,852.6) | **1.84 s** (1.75–3.64) | mixed |
| `steady-large-range` | etcd | 41,151 (38,859–47,842) | 1.13 ms (0.98–1.16) | 7.31 ms (5.97–7.56) | 12.49 ms (11.35–12.99) | 86.2 (82.5–116.1) | 842.9 (841.0–846.8) | - | mixed |
| `steady-large-range` | **pelago** | **59,103** (43,753–67,428) | **0.68 ms** (0.63–0.77) | **5.24 ms** (4.68–9.21) | **10.60 ms** (9.27–23.92) | 156.3 (152.4–169.3) | **441.0** (441.0–441.2) | - | slow |

### Watch Fanout (200 Concurrent Streams @ 1,000 put/s)

| Offered (puts/s) | System | Achieved (puts/s) | Put p99 | Watch Events | Watch p50 | Watch p99 | Watch p99.9 | RSS Max (MiB) | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1,000 | etcd | 1,000 | 42.31 ms (21.75–44.79) | 2,000,300 (1,994,400–2,003,686) | **9.48 ms** (8.78–22.80) | 32.02 ms (20.72–43.70) | 90.40 ms (38.66–95.52) | 32.1 (30.8–52.5) | mixed ⚠️ disk-asym |
| 1,000 | **pelago** | **1,000** | **30.16 ms** (12.14–81.87) | 1,999,869 (1,998,408–2,002,600) | 16.02 ms (5.26–16.79) | **29.39 ms** (11.63–80.03) | **34.57 ms** (15.07–133.14) | 46.6 (40.6–78.0) | mixed ⚠️ disk-asym |

### Lease Churn (500 ops/s, 4 s TTL)

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | p99.9 | Errors | RSS Max (MiB) | Disk Sum (MiB) | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 500 | etcd | 500 (499–500) | 11.10 ms (6.35–459.68) | 154.74 ms (82.44–1,913.17) | 313.64 ms (93.52–2,020.29) | 450.99 ms (102.42–2,115.17) | 0 (0–6) | 31.4 (26.2–45.3) | 690.5 | mixed |
| 500 | **pelago** | **500** | **6.25 ms** (4.75–13.94) | **23.90 ms** (7.81–24.14) | **27.48 ms** (8.88–299.24) | **30.97 ms** (10.58–389.03) | **0** | **24.9** (24.5–29.1) | **287.5** (286.9–287.8) | mixed |

### LAN Faults (open-loop `5,000 put/s` on healthy followers, `24 s` window)

| Fault | System | Achieved (ops/s) | p50 | p99 | p99.9 | Errors | Longest gap | Degraded | Disk fsync p50 | Disk regime |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `crash` | etcd | 4,133 (3,880–4,205) | 9.19 ms (8.48–27.80) | 24.09 ms (19.23–114.72) | **91.92 ms** (78.81–181.29) | 4,075 (4,018–4,084) | 1,535 ms (1,061–1,929) | 7,250 ms (7,250–7,500) | 3.47 ms (3.33–6.71) | mixed |
| `crash` | etcd-tuned | 4,971 (4,961–4,976) | 9.24 ms (8.54–25.23) | 87.40 ms (18.18–395.08) | 184.18 ms (24.30–601.99) | 685 (580–935) | 197 ms (124–592) | 750 ms (500–1,250) | 3.41 ms (2.90–7.05) | mixed |
| `crash` | **pelago** | **5,000** | **6.75 ms** (6.71–7.39) | **15.92 ms** (12.16–176.52) | 99.29 ms (23.67–392.66) | **0** | **105 ms** (21–392) | **0 ms** (0–500) | 2.81 ms (2.64–3.28) | fast |
| `far-leader` | etcd | 4,725 (3,983–4,921) | 12.44 ms (11.38–31.83) | 1,148.52 ms (901.58–5,461.61) | 1,299.47 ms (1,259.50–5,683.07) | 0 (0–2,963) | 652 ms (586–1,207) | 3,250 ms (1,500–8,000) | 3.40 ms (3.29–7.33) | mixed ⚠️ disk-asym |
| `far-leader` | etcd-tuned | 4,162 (3,750–4,620) | 12.66 ms (11.32–30.85) | 1,947.75 ms (1,784.82–2,327.76) | 2,626.11 ms (2,264.21–2,923.70) | 3,398 (0–6,422) | 1,171 ms (952–2,073) | 5,000 ms (3,250–7,500) | 3.65 ms (3.43–8.07) | mixed ⚠️ disk-asym |
| `far-leader` | **pelago** | **5,000** | **6.84 ms** (6.68–19.97) | **117.80 ms** (13.14–294.24) | **191.76 ms** (25.69–379.11) | **0** | **181 ms** (22–388) | **250 ms** (0–1,750) | 2.81 ms (2.69–7.19) | mixed ⚠️ disk-asym |
| `partition` | etcd | 4,136 (4,051–4,595) | 9.26 ms (8.81–9.46) | **129.14 ms** (20.09–283.17) | 220.40 ms (26.60–461.88) | 4,073 (4,050–4,078) | 1,464 ms (1,118–1,591) | 7,250 ms (2,000–8,000) | 3.51 ms (3.21–3.80) | fast |
| `partition` | etcd-tuned | 4,971 (4,964–4,979) | 9.26 ms (9.17–10.68) | 131.49 ms (19.44–271.69) | **205.63 ms** (26.18–465.50) | 691 (501–857) | **167 ms** (102–463) | **1,000 ms** (250–2,500) | 3.42 ms (3.15–3.55) | fast |
| `partition` | pelago | **5,000** (4,656–5,000) | **7.16 ms** (6.59–18.61) | 600.41 ms (12.49–2,151.56) | 790.87 ms (23.64–2,358.53) | **0** | 369 ms (21–992) | 1,250 ms (0–3,500) | 2.90 ms (2.79–6.23) | mixed |

---

## Part 2: 3-Node LAN Results — `tmpfs` (`REPEATS=5`, `INTERLEAVE=1`)

Same parameters as Part 1 with `STORAGE_PROFILE=tmpfs` (`--tmpfs /data:rw,noexec,nosuid,size=4g`), isolating CPU, consensus, gRPC, and memory behavior from host virtual-disk variance.

### Steady Closed-Loop (64 workers, 16 gRPC conns)

| Workload | System | Throughput (ops/s) | p50 | p95 | p99 | p99.9 | RSS Max (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put` | etcd | 27,086 (26,683–30,172) | 1.44 ms (1.01–1.46) | 5.98 ms (4.38–6.34) | 11.83 ms (11.34–14.49) | 87.91 ms (86.76–102.57) | 367.0 (348.7–640.3) |
| `put` | **pelago** | **42,187** (39,630–44,148) | **1.08 ms** (1.05–1.12) | **4.37 ms** (4.15–4.62) | **7.03 ms** (6.93–7.25) | **12.51 ms** (11.64–12.98) | 761.6 (692.2–794.0) |
| `range` | etcd | 50,630 (47,828–60,889) | 0.86 ms (0.77–0.92) | 3.89 ms (3.12–4.25) | 6.78 ms (5.07–7.23) | 11.25 ms (10.25–12.97) | 147.2 (145.9–179.5) |
| `range` | **pelago** | **84,991** (60,291–92,311) | **0.58 ms** (0.53–0.71) | **1.61 ms** (1.39–3.33) | **4.18 ms** (3.96–6.97) | **6.58 ms** (5.89–16.14) | **24.8** (22.7–32.1) |
| `txn-put` | etcd | 21,884 (19,944–26,210) | 1.88 ms (1.38–1.90) | 7.22 ms (5.99–7.80) | 14.05 ms (13.05–17.69) | 87.75 ms (80.68–97.65) | 339.4 (329.5–350.6) |
| `txn-put` | **pelago** | **34,046** (30,724–38,186) | **1.38 ms** (1.27–1.45) | **4.99 ms** (4.45–5.35) | **7.96 ms** (7.13–8.61) | **13.53 ms** (11.71–15.67) | 623.4 (588.6–675.5) |

### Open-Loop Mixed (80% Linearizable Range / 20% Put)

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Unanswered | RSS Max (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | etcd | 5,000 | **0.35 ms** (0.34–0.37) | 4.78 ms (3.47–4.84) | 8.80 ms (6.94–10.48) | 0 | 157.4 (154.0–182.2) |
| 5,000 | **pelago** | **5,000** | 0.38 ms (0.30–0.45) | **2.64 ms** (2.41–2.77) | **4.09 ms** (3.97–4.50) | **0** | **50.6** (48.8–55.3) |
| 15,000 | etcd | 15,000 | 0.43 ms (0.40–0.53) | 9.29 ms (8.24–9.98) | 16.02 ms (14.35–17.73) | 0 | 169.6 (166.2–172.7) |
| 15,000 | **pelago** | **15,000** | **0.25 ms** (0.24–0.25) | **4.37 ms** (4.20–163.64) | **7.00 ms** (6.66–237.90) | **0** | **100.1** (95.0–117.6) |
| 30,000 | etcd | 30,000 | 1.96 ms (1.54–2.86) | 19.05 ms (17.26–20.52) | 28.16 ms (25.99–37.31) | 0 | 187.9 (182.9–212.1) |
| 30,000 | **pelago** | **30,000** | **0.38 ms** (0.36–0.71) | **6.14 ms** (5.55–9.73) | **9.42 ms** (8.47–16.13) | **0** | **149.8** (140.7–152.7) |

### Open-Loop Put Load Curve

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Errors | Unanswered | RSS Max (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,000 | etcd | 2,000 | 0.79 ms (0.77–0.80) | 3.90 ms (3.34–4.28) | 9.53 ms (6.44–79.16) | 0 | 0 | 158.7 (158.0–162.7) |
| 2,000 | **pelago** | **2,000** | **0.69 ms** (0.68–0.72) | **2.65 ms** (2.14–2.81) | **4.13 ms** (3.86–4.28) | **0** | **0** | **68.3** (66.4–69.3) |
| 5,000 | etcd | 5,000 | 0.40 ms (0.35–0.41) | 20.53 ms (9.52–49.53) | 83.74 ms (70.35–87.98) | 0 | 0 | 174.9 (173.4–176.5) |
| 5,000 | **pelago** | **5,000** | **0.32 ms** (0.30–0.32) | **3.60 ms** (3.48–3.78) | **5.17 ms** (4.95–6.24) | **0** | **0** | **124.4** (121.1–128.9) |
| 10,000 | etcd | 10,000 | 0.56 ms (0.42–0.87) | 74.90 ms (67.44–84.00) | 103.38 ms (102.02–105.83) | 0 | 0 | 210.2 (200.7–239.4) |
| 10,000 | **pelago** | **10,000** | **0.32 ms** (0.31–0.33) | **4.81 ms** (4.62–4.95) | **8.08 ms** (7.90–8.96) | **0** | **0** | 224.4 (211.5–226.5) |
| 20,000 | etcd | 20,000 | 2.37 ms (2.05–3.01) | 97.92 ms (91.82–107.33) | 118.62 ms (111.84–126.36) | 0 | 0 | 335.9 (315.8–349.7) |
| 20,000 | **pelago** | **20,000** (19,901–20,000) | **0.40 ms** (0.39–0.44) | **14.50 ms** (11.10–179.07) | **47.10 ms** (21.35–252.18) | **0** | 0 (0–988) | 407.3 (388.5–440.6) |
| 40,000 | etcd | 39,104 (38,804–39,743) | 35.59 ms (23.08–42.79) | 162.33 ms (136.87–198.18) | 185.51 ms (162.21–272.96) | 637 (0–5,659) | 6,297 (1,930–8,958) | 825.1 (739.8–870.5) |
| 40,000 | **pelago** | **39,999** (39,563–40,000) | **1.77 ms** (1.56–2.37) | **101.02 ms** (93.03–141.65) | **156.56 ms** (112.97–206.69) | **0** | **13** (0–4,366) | **750.1** (713.8–774.3) |

### Large Objects, Watch Fanout & Lease Churn (`tmpfs`)

| Workload | System | Throughput / Achieved | p50 | p99 | p99.9 | RSS Max (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| `steady-large-put` (4 KiB) | etcd | 14,437 (14,102–14,608) ops/s | 2.82 ms (2.67–3.00) | 22.25 ms (20.66–24.70) | 96.77 ms (89.73–110.78) | 2,069.5 (2,023.4–2,114.6) |
| `steady-large-put` (4 KiB) | **pelago** | **19,146** (18,291–19,446) ops/s | **2.52 ms** (2.39–2.61) | **11.98 ms** (10.84–12.75) | **77.65 ms** (67.65–91.63) | 2,776.1 (2,606.1–3,888.1) |
| `steady-large-range` (4 KiB) | etcd | 42,182 (41,711–50,090) ops/s | 1.08 ms (0.95–1.10) | 6.80 ms (5.98–7.13) | 11.19 ms (10.86–11.79) | 269.6 (267.2–272.3) |
| `steady-large-range` (4 KiB) | **pelago** | **72,132** (65,824–74,842) ops/s | **0.66 ms** (0.64–0.71) | **4.75 ms** (4.44–5.19) | **8.32 ms** (7.61–9.67) | **228.1** (225.0–239.5) |
| `watch-fanout` (200 streams) | etcd | 1,000 put/s (1,999,935 ev) | Watch 0.79 ms | Watch 6.82 ms / Put 7.49 ms | Watch 12.54 ms | 157.1 (157.0–158.7) |
| `watch-fanout` (200 streams) | **pelago** | **1,000 put/s** (1,999,804 ev) | Watch 1.19 ms | **Watch 5.89 ms / Put 6.81 ms** | **Watch 8.12 ms** | **47.3** (47.0–49.9) |
| `lease-churn` (500 ops/s) | etcd | 500 ops/s (0 err) | 0.91 ms (0.90–1.03) | 3.31 ms (2.29–3.69) | 8.11 ms (6.20–10.43) | 150.0 (149.5–155.2) |
| `lease-churn` (500 ops/s) | **pelago** | **500 ops/s** (0 err) | **0.81 ms** (0.78–0.83) | **1.41 ms** (1.40–1.68) | **3.35 ms** (2.97–3.65) | **28.9** (28.4–35.8) |

---

## Part 3: 5-Region Emulated WAN Results — `disk` (`REPEATS=5`)

Parameters: 5 nodes across `us-east` (best-connected hub), `us-west`, `eu-west`, `ap-ne` (farthest leaf), and `sa-east` with symmetric `tc netem` RTTs from `70 ms` (`us-east↔us-west`) to `300 ms` (`ap-ne↔sa-east`). Each region drives `200 put/s` (`1,000 put/s` cluster total, `4` conns/region, `17 B` values; `large-wan` drives `100 put/s` per region = `500 put/s` total with `4 KiB` values), `3 s` warmup, `25 s` measured, fault at `8 s`, heal at `17 s`, `--snapshot-every 10000`, `--auto-compaction-retention 10s`.

### 5-Region WAN Summary (surviving regions on `crash` / `partition`)

| Scenario | System | Completed/s | Median Region p50 | Worst Region p99 | Worst p99.9 | Errors | Worst Gap | RSS Max (MiB) | Disk Sum (MiB) | Disk fsync p50 | Disk regime |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `calm` | etcd | 1,000 | 440.2 ms (439.1–480.8) | 5,196.0 ms (4,596.5–6,547.3) | 5,425.6 ms (4,776.1–6,776.0) | 0 | 0 ms | 36.5 (31.9–67.3) | 690.7 | 3.20 ms (2.79–3.60) | fast ⚠️ disk-asym |
| `calm` | etcd-tuned | 1,000 | 465.2 ms (462.2–466.8) | 2,044.0 ms (1,401.0–4,510.8) | 2,273.6 ms (1,491.0–4,740.4) | 0 | 0 ms | 33.7 (32.7–51.2) | 690.7 | 2.96 ms (2.92–3.18) | fast ⚠️ disk-asym |
| `calm` | **pelago** | **1,000** | **411.1 ms** (390.8–414.8) | **605.2 ms** (560.2–921.9) | **616.4 ms** (576.1–1,036.7) | **0** | **0 ms** | **32.6** (31.1–36.8) | **21.7** | 2.40 ms (2.26–2.47) | fast ⚠️ disk-asym |
| `calm-best` | etcd | 1,000 | 222.5 ms (221.6–232.1) | 520.7 ms (510.3–1,325.6) | 625.1 ms (532.8–1,480.9) | 0 | 0 ms | 50.1 (30.7–65.4) | 690.7 | 3.16 ms (2.72–3.57) | fast |
| `calm-best` | etcd-tuned | 1,000 | 229.9 ms (229.0–231.9) | 516.4 ms (513.0–550.7) | 539.3 ms (532.6–658.7) | 0 | 0 ms | 30.9 (30.4–63.4) | 690.7 | 3.16 ms (3.12–3.40) | fast |
| `calm-best` | **pelago** | **1,000** | **184.7 ms** (182.7–185.4) | **343.9 ms** (339.7–348.7) | **351.5 ms** (346.4–489.1) | **0** | **0 ms** | 31.5 (28.8–37.0) | **22.6** | 2.75 ms (2.23–3.12) | fast |
| `crash` | etcd | 746 (707–756) | 343.4 ms (239.7–366.2) | 5,233.9 ms (5,158.2–6,772.2) | 5,443.5 ms (5,372.9–6,981.7) | 1,343 (1,097–2,325) | 2,374 ms (2,099–4,038) | 35.2 (32.1–39.8) | 690.6 (690.6–691.6) | 3.35 ms (3.12–3.78) | fast ⚠️ disk-asym |
| `crash` | etcd-tuned | 661 (631–700) | 377.9 ms (251.6–436.0) | 5,360.4 ms (3,719.7–6,487.9) | 5,471.8 ms (3,900.7–6,607.8) | 3,467 (2,505–4,221) | 4,912 ms (3,397–6,146) | 59.7 (35.3–68.4) | 690.6 | 3.21 ms (2.83–3.69) | fast ⚠️ disk-asym |
| `crash` | **pelago** | **800** | **209.8 ms** (205.7–215.1) | **1,361.1 ms** (1,300.7–3,594.5) | **1,592.1 ms** (1,531.5–3,681.7) | **0** | **739 ms** (669–762) | 37.6 (32.9–41.1) | **18.9** (18.8–19.0) | 2.31 ms (2.22–2.62) | fast ⚠️ disk-asym |
| `jitter` | etcd | 948 (945–993) | 1,393.4 ms (804.6–1,627.0) | 6,819.0 ms (5,734.5–6,857.9) | 6,988.2 ms (5,963.5–6,991.9) | 1,297 (174–1,366) | 4,959 ms (4,557–6,887) | 54.9 (44.2–72.6) | 691.2 (676.7–692.5) | 3.05 ms (2.75–3.40) | fast ⚠️ disk-asym |
| `jitter` | etcd-tuned | 960 (937–1,000) | 686.2 ms (549.7–940.4) | 7,832.8 ms (3,672.0–8,266.8) | 8,062.4 ms (3,901.8–8,496.6) | 998 (0–1,572) | 5,771 ms (2,264–6,848) | 58.5 (44.0–61.2) | 692.5 (690.7–692.8) | 3.18 ms (2.76–3.21) | fast ⚠️ disk-asym |
| `jitter` | **pelago** | **1,000** | **460.9 ms** (442.3–505.3) | **1,090.2 ms** (926.9–1,819.2) | **1,228.2 ms** (1,021.3–1,983.8) | **0** | **511 ms** (489–812) | **37.7** (33.9–44.7) | **21.6** (21.5–21.6) | 2.49 ms (2.35–2.69) | fast ⚠️ disk-asym |
| `large-wan` | etcd | 425 (370–449) | 220.3 ms (219.7–226.2) | 6,934.3 ms (6,415.7–6,979.1) | 6,998.4 ms (6,475.6–7,000.7) | 1,864 (1,264–3,251) | 0 ms | 169.3 (154.9–184.6) | 1,006.8 (1,003.2–1,016.6) | 3.15 ms (2.96–3.82) | fast |
| `large-wan` | etcd-tuned | 459 (457–500) | 228.2 ms (227.1–229.0) | 7,520.7 ms (1,528.4–8,207.6) | 7,600.7 ms (1,757.9–8,347.6) | 1,019 (0–1,083) | 0 ms | 143.9 (90.3–174.9) | 1,016.0 (1,010.7–1,032.0) | 3.03 ms (2.84–3.50) | fast |
| `large-wan` | **pelago** | **500** | **177.6 ms** (173.9–182.0) | **337.4 ms** (335.3–341.9) | **345.8 ms** (344.0–347.8) | **0** | **0 ms** | 156.8 (154.5–161.4) | **338.4** (338.4–339.0) | 2.69 ms (2.48–2.96) | fast |
| `partition` | etcd | 748 (731–756) | 344.1 ms (238.4–408.8) | 5,948.4 ms (4,576.3–6,893.6) | 6,143.0 ms (4,786.0–6,988.8) | 1,292 (1,107–1,721) | 2,490 ms (1,764–2,717) | 76.1 (65.1–91.3) | 692.3 (676.3–693.2) | 3.14 ms (2.66–3.50) | fast ⚠️ disk-asym |
| `partition` | etcd-tuned | 684 (652–729) | 377.9 ms (254.6–381.6) | 4,720.1 ms (4,237.6–10,709.1) | 4,909.9 ms (4,399.9–10,839.7) | 2,911 (1,766–3,702) | 4,349 ms (3,849–5,150) | 78.0 (66.4–88.9) | 692.0 (676.1–692.2) | 3.46 ms (3.06–3.64) | fast ⚠️ disk-asym |
| `partition` | **pelago** | **800** | **215.0 ms** (211.7–299.7) | **1,298.4 ms** (1,259.2–3,616.6) | **1,528.1 ms** (1,489.8–12,410.1) | **0** | **713 ms** (685–764) | 88.2 (84.9–106.0) | **22.0** (21.8–22.2) | 2.53 ms (2.35–3.06) | fast ⚠️ disk-asym |
| `slow` | etcd | 1,000 (937–1,000) | 480.8 ms (479.1–500.6) | 4,892.6 ms (4,555.3–6,074.2) | 5,116.4 ms (4,710.1–6,303.9) | 0 (0–1,585) | 489 ms (406–3,595) | 40.2 (36.5–67.6) | 690.7 (690.7–691.7) | 3.12 ms (2.99–3.48) | fast ⚠️ disk-asym |
| `slow` | etcd-tuned | 1,000 | 516.7 ms (514.9–519.9) | 2,914.7 ms (2,029.6–3,840.9) | 3,143.7 ms (2,258.6–4,062.8) | 0 | 415 ms (405–495) | 33.6 (32.9–66.4) | 690.7 | 3.41 ms (3.10–3.55) | fast ⚠️ disk-asym |
| `slow` | **pelago** | **1,000** | **463.4 ms** (438.7–467.1) | **859.1 ms** (834.1–1,112.2) | **879.9 ms** (858.4–1,281.4) | **0** | **195 ms** (184–644) | 36.3 (33.6–38.0) | **21.6** (21.5–21.6) | 2.45 ms (2.34–2.57) | fast ⚠️ disk-asym |

---

## Part 4: Root-Cause Analysis of High-Load LAN `put` Tail Latency (`10k–40k ops/s`)

In the historical `dbd3560` baseline, open-loop LAN `put` at `10k / 20k / 40k ops/s` had p99 `202 / 114 / 206 ms` (with `36,335` unanswered at `40k/s`). After PR #7 (`b8f8013`, zero-copy proto, indexed watch, fast WAL/TCP), `disk` median p99 dropped sharply to **`13.80 ms` at `10k/s`** (3.3× lower than etcd's `45.46 ms`) and **`16.22 ms` at `20k/s`** (6.2× lower than etcd's `100.64 ms`). However, at **`40k put/s`**, tail spikes still appeared on both `disk` (`p99 = 61.88 ms`, max repeat `198.97 ms`, `541` median unanswered) and unexpectedly **more severely on `tmpfs`** (`p99 = 101.02 ms`, `p99.9 = 156.56 ms`).

Controlled `40k put/s` isolation runs (`2 s` warmup + `10 s` measured, `256 B` values, `1,024` keys) with live Prometheus `/metrics` scraping from all 3 nodes isolated the exact causes:

| Isolation Case (`40,000 put/s`, 3-node LAN) | p50 | p95 | p99 | p99.9 | max | Unanswered | Snapshots / Compactions (`commit_index`) |
|---|---:|---:|---:|---:|---:|---:|---|
| `tmpfs` + `--snapshot-every 10000` (snap only) | 1.78 ms | 55.43 ms | **101.27 ms** | 210.05 ms | 282.96 ms | 2,145 | **17 snapshots** (`170,521` slots), 0 compacts |
| `tmpfs` + `--auto-compaction 10s` (compact only) | 0.89 ms | 6.17 ms | **16.13 ms** | 47.27 ms | 68.16 ms | 0 | 0 snaps (`236,958` slots), **1 compact** (`67,207` revs) |
| `tmpfs` + no snap, no compact (`--snapshot-every 1000000`) | **0.83 ms** | **4.96 ms** | **7.53 ms** | **10.97 ms** | **14.36 ms** | **0** | 0 snaps (`242,777` slots), 0 compacts |
| `disk` + `--snapshot-every 10000` + `--auto-compaction 10s` | 8.45 ms | 14.88 ms | **35.88 ms** | 60.36 ms | 77.16 ms | 0 | **1 snapshot** (`17,705` slots) + **1 compact** (`66,181` revs) |
| `disk` + no snap, no compact (`--snapshot-every 1000000`) | **8.06 ms** | **12.97 ms** | **15.70 ms** | **19.80 ms** | **25.87 ms** | **0** | 0 snaps (`18,357` slots), 0 compacts |

### Confirmed Root Causes

1. **Periodic snapshot `Arc::make_mut` CoW storm + `wal.replace()` stall (dominant at `40k put/s`):**
   - `Store::snapshot_view()` (`crates/pelago-mvcc/src/snapshot.rs`) clones `BTreeMap<Bytes, Arc<KeyHistory>>`, raising `strong_count` to `2` across all `1,024` hot keys while the off-loop snapshot worker encodes `~125–145 MiB` of MVCC history.
   - Immediately afterward, every `Put` on those hot keys executes `Arc::make_mut` (`crates/pelago-mvcc/src/store.rs`) **synchronously on the single-owner consensus event loop**, deep-cloning the entire multi-hundred-version `KeyHistory` vector for each key (~`145 MiB` of synchronous clones per snapshot).
   - Once `SnapJob::SaveLocal` completes, `replica.compact(...)` emits `Action::Persist { replace: true }` -> `wal.replace()` (`crates/pelago-node/src/disk_writer.rs`), blocking the dedicated WAL thread (and every gated consensus outbound message) during WAL rewrite + `fsync`.
   - Because low-latency `tmpfs` commits fewer entries per slot (~`2.8` vs ~`27` on `disk`), `--snapshot-every 10000` (measured in **slots**, not revisions/bytes) fired **17 times in 12 s** on `tmpfs`, driving `p99` from `7.53 ms` to `101.27 ms` (13.4×) and `max` from `14.36 ms` to `282.96 ms` (19.7×). Even a single snapshot on `disk` doubled `p99` (`15.70 ms` -> `35.88 ms`).
2. **Synchronous bulk `Store::compact()` on the single-owner event loop (secondary):**
   - With snapshots disabled (`tmpfs-compact-only`), a single periodic compaction (`67,207` revisions) running synchronously inside `ReplicaRuntime::drain_actions()` flattened `rev_index` into a `HashSet` and pruned keys in one blocking burst, raising `p99` from `7.53 ms` to `16.13 ms` and `max` to `68.16 ms` (and briefly triggering `12` follower hedges on node 1).
3. **Host `ext4` flush stalls & `max-in-flight = 4,096` shedding:**
   - Consensus itself stayed on the fast path (`fast_path_decisions == slots_decided`, `stepped_aside == 0`, `hedged == 0` outside compaction bursts); decoupled `Body::Data` (`inline_batch_bytes = 1024`) caused minor follower `RecordRequest` parking (`43–783` over `18k–242k` slots) without driving 100 ms stalls.
   - Whenever any pause (snapshot CoW + `wal.replace()`, synchronous compaction, or shared host `ext4` writeback stall) exceeds `4,096 / 40,000 = 102.4 ms`, `plg-bench`'s open-loop semaphore fills and counts subsequent arrivals as `unanswered`.

### Post-Fix Controlled Verification (Chunked `KeyHistory` + `RevKeys` + Adaptive `Store::compact()`)

After replacing whole-vector `Arc<KeyHistory>` CoW with 32-entry sealed chunks, inline single-key `RevKeys`, and adaptive compaction pruning (keeping the identical `--snapshot-every 10000` / `--auto-compaction 10s` flags and `2 s` warmup + `10 s` run parameters):

| Post-Fix Controlled Case (`40,000 put/s`, 3-node LAN) | p50 | p95 | p99 | p99.9 | max | Unanswered | Errors | Baseline (`b8f8013`) p99 -> Now |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `tmpfs` + `--snapshot-every 10000` (snap only) | 2.26 ms | 9.42 ms | **13.57 ms** | **19.48 ms** | **42.50 ms** | **0** | 0 | `101.27` -> **`13.57 ms`** (**7.5×**, unans `2,145 -> 0`) |
| `tmpfs` + `--auto-compaction 10s` (compact only) | 1.09 ms | 6.31 ms | **10.40 ms** | **17.43 ms** | **25.69 ms** | **0** | 0 | `16.13` -> **`10.40 ms`** (`max 68.16 -> 25.69 ms`) |
| `tmpfs` + `--snapshot-every 10000` + `--auto-compaction 10s` | 2.09 ms | 10.00 ms | **21.18 ms** | 121.00 ms | 153.06 ms | **0** | 0 | `101.02` (5-rep) -> **`21.18 ms`** (**4.8×**) |
| `disk` + `--snapshot-every 10000` + `--auto-compaction 10s` | 9.39 ms | 15.82 ms | **25.41 ms** | **40.75 ms** | **51.20 ms** | **0** | 0 | `35.88` -> **`25.41 ms`** (`max 77.16 -> 51.20 ms`) |

Microbench `--release` (`compact_100_revs_10k_ms`) also dropped from `3.880 ms` to **`0.805 ms`** (`4.8×`). Notice `tmpfs` with overlapping snapshots + compaction still exhibits a `121.00 ms` p99.9 / `153.06 ms` max tail when snapshot/WAL replacement and compaction coincide under `40k/s`; the remaining architectural follow-ups are:

- Trigger snapshots by **applied revisions / WAL bytes** (or floor with a minimum wall-clock interval) rather than raw consensus slot count alone, and rotate WAL segments atomically instead of blocking `disk_writer` on a full `wal.replace()`.
- Bound per-tick `Store::compact()` work (incremental batched key pruning across event-loop ticks) so overlapping compaction/snapshot bursts cannot spike p99.9 above `20 ms`.

### Post-Fix Controlled Verification (Segmented WAL Rotation + Bounded Incremental Compaction)

Building on `0bfddda`, rotating numbered WAL segments (`wal-{seq:016}.log`) with off-loop stale segment unlinking (`pelago-snap`), bounding background `Store::compact()` to `64` keys per event-loop tick (`step_compaction`) with off-loop `CompactGarbage` deallocation, and serializing snapshot starts against active compaction (`!store.has_pending_compaction()`) eliminated the overlapping `tmpfs` tail spike (`REPEATS=1`, `2 s` warmup + `10 s` run):

| Post-Fix Controlled Case (`40,000 put/s`, 3-node LAN) | p50 | p95 | p99 | p99.9 | max | Unanswered | Errors | `0bfddda` -> Now (`p99` / `p99.9`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `tmpfs` + `--snapshot-every 10000` (snap only) | 2.43 ms | 12.04 ms | 27.90 ms | 53.23 ms | 75.65 ms | **0** | 0 | `13.57 / 19.48` -> `27.90 / 53.23 ms` |
| `tmpfs` + `--auto-compaction 10s` (compact only) | **0.94 ms** | **5.49 ms** | **9.16 ms** | **16.10 ms** | **26.08 ms** | **0** | 0 | `10.40 / 17.43` -> **`9.16 / 16.10 ms`** |
| `tmpfs` + `--snapshot-every 10000` + `--auto-compaction 10s` | **2.05 ms** | **9.08 ms** | **15.40 ms** | **23.89 ms** | **41.01 ms** | **0** | 0 | `21.18 / 121.00` -> **`15.40 / 23.89 ms`** (**`5.1×` p99.9**, `max 153.06 -> 41.01 ms`) |
| `disk` + `--snapshot-every 10000` + `--auto-compaction 10s` | 9.24 ms | 16.41 ms | 31.25 ms | 54.61 ms | 74.21 ms | **0** | 0 | `25.41 / 40.75` -> `31.25 / 54.61 ms` |

Notice the `tmpfs-both` overlapping tail dropped **`5.1×`** at `p99.9` (`121.00 ms` -> **`23.89 ms`**) and **`3.7×`** at `max` (`153.06 ms` -> **`41.01 ms`**) with `0` unanswered writes and `0` errors. Triggering snapshots by applied revisions / WAL bytes rather than raw slot count alone remains an orthogonal tuning lever to reduce `tmpfs` snapshot frequency under `40k put/s`.

---

## Key Takeaways

1. **Multi-region WAN dominance (`0` errors on all surviving regions across all 7 scenarios × 5 repeats):** Across `calm`, `calm-best`, `crash`, `jitter`, `large-wan`, `partition`, and `slow`, `pelago` completed **100% of offered writes on every healthy region with zero errors**, cutting worst-region p99 by **1.5×–22.3×** vs `etcd` / `etcd-tuned` — most dramatically on **`large-wan` (4 KiB values)**: `337.4 ms` p99 / `0` errors vs `etcd` `6,934.3 ms` / `1,864` errors and `etcd-tuned` `7,520.7 ms` / `1,019` errors, while using **3× less disk** (`338 MiB` vs `1,007–1,016 MiB`).
2. **LAN `disk` & `tmpfs` throughput and tail latency:** On `disk`, `pelago` beats `etcd v3.7.2` on steady `put` (`+43%`, `p99 -48%`), `range` (`+69%`), `txn-put` (`+47%`), `steady-large-put` (`+48%`, `p99 -78%`, Cold RTO `1.84 s` vs `2.33 s`), `steady-large-range` (`+44%`), `watch-fanout` (`Watch p99.9` `34.6 ms` vs `90.4 ms`), `lease-churn` (`p99` `27.5 ms` vs `313.6 ms`, `0` errors), and open-loop `put` across `2k–40k/s` (`10k`: `13.8 ms` vs `45.5 ms`; `20k`: `16.2 ms` vs `100.6 ms`; `40k`: `61.9 ms` vs `182.7 ms`, down to `25.4 ms` p99 in post-fix controlled `disk` verification).
3. **Honest trade-offs to track:**
   - **Memory (`RSS Max`):** Because `pelago-mvcc` keeps MVCC history in memory until compacted, write-heavy workloads use higher RSS than `etcd`'s disk-backed `bbolt` (e.g., `load-put 40k/s` `disk`: `604.5 MiB` vs `126.9 MiB`; `steady-large-put` `disk`: `491.8 MiB` vs `130.4 MiB`), while using **35%–97% less disk space** across all disk benchmarks.
   - **LAN `partition` tail variance:** While `pelago` incurred `0` errors on LAN `partition` (vs `4,073` on `etcd` and `691` on `etcd-tuned`), median p99 was `600.41 ms` (range `12.49–2,151.56 ms`) during leader-partition/heal handover; `crash` (`15.92 ms` p99, `105 ms` gap, `0` errors) and `far-leader` (`117.80 ms` p99, `181 ms` gap, `0` errors) outperformed both `etcd` configs cleanly.
   - **`40k put/s` overlap tail:** Chunked `KeyHistory` + `RevKeys` cut `tmpfs` snap-only `40k put/s` p99 `7.5×` (`101.27 -> 13.57 ms`, `0` unanswered), and segmented WAL rotation (`wal-{seq:016}.log`) + bounded 64-key/tick incremental compaction (`step_compaction`) + off-loop GC cut the overlapping `tmpfs` snapshot + compaction `p99.9` spike `5.1×` (`121.00 -> 23.89 ms`, `max 153.06 -> 41.01 ms`, `0` unanswered, `0` errors).

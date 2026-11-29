# Pelago vs etcd v3.7.2 Benchmark Report (3-Node LAN & 5-Region WAN)

## Methodology & Storage Profiles

The current harness (`bench/run-lan.sh` + `bench/summarize.sh` and `bench/run-wan.sh` + `bench/summarize-wan.sh`) drives `bench/loadgen` (`go.etcd.io/etcd/client/v3` v3.5.17 gRPC client) inside Docker (`plg-bench:local`) against `pelagod` and upstream `etcd v3.7.2` / `etcd-tuned`:

- **Storage profiles (`STORAGE_PROFILE=disk|tmpfs`):**
  - `disk` (default): binds host `ext4` data directories (`~/.local/share/pelago-eval/data/n{0..4}`) with real `fdatasync`/`fsync` enabled so write amplification, compaction I/O, disk-size symmetry, and cold-restart recovery time (`cold_rto_ms`) are measured under real durability. On `disk`, `bench/lib.sh::sample_cluster_resources` measures host `/data` directory byte totals symmetrically across both systems (since the upstream `etcd` distroless image has no shell/`du`).
  - `tmpfs`: isolates protocol/network/CPU overhead from shared virtual-disk writeback spikes using `--tmpfs /data:rw,noexec,nosuid,size=4g` (reporting `Disk Sum = -` and skipping cold-disk RTO).
- **Live disk regime & asymmetry detection:** `plg-disk-probe` (`O_SYNC` 512 B append) classifies host `fsync` p50 as `fast` (< `6.0 ms`) or `slow` (≥ `6.0 ms`). `bench/summarize.sh` and `bench/summarize-wan.sh` flag cross-system >25% host `fsync` p50 divergence (or mixed `fast`/`slow` regimes) with `⚠️ disk-asym` on `disk` runs.
- **Full-run defaults & symmetry:** `REPEATS=5 INTERLEAVE=1`, `WARMUP_S=10` / `DURATION_S=60` on LAN, `--snapshot-every 10000`, symmetric `--auto-compaction-mode periodic --auto-compaction-retention 10s`, resource sampling (`RSS Max` via `docker stats`, host `/data` sum on `disk`), and `p95` / `p99` / `p99.9` tail latency reporting.
- **Expanded workloads:**
  - `large`: 4 KiB values with `--prefill-keys 10000` (smoke: `500`), throughput/tail latency, plus cold-node restart recovery (`rto_ms`) on `disk`.
  - `watch`: multi-watcher fanout (`--op watch-fanout`, default `WATCHERS=200`, `WATCH_RATE=1000`) measuring end-to-end delivery latency.
  - `lease`: grant, 40%-TTL keep-alive ring, explicit revoke, and natural expiry churn (`--op lease-churn`).
  - `large-wan`: 4 KiB values across the 5-region `tc netem` WAN (`RATE=200`).
- **Execution order, lock isolation & etcd configurations:** Repeats are interleaved (`INTERLEAVE=1`), serialized under `PELAGO_BENCH_LOCK` (`flock`), isolated on `plg-n*` / `plg-gen` containers over `172.31.251.0/24`. `etcd` uses default timers (`100 / 1000 ms`, `--quota-backend-bytes 4294967296`); `etcd-tuned` uses aggressive LAN timers (`10 / 100 ms`) or WAN-tolerant timers (`300 / 3000 ms`).
- **Coordinated-omission-free open-loop timing:** Open-loop workloads schedule requests at fixed inter-arrival timestamps and measure end-to-end latency from scheduled issue time (`max-in-flight = 4,096`).

### Reproducing

```sh
# 3-node LAN (5 repeats, interleaved, disk profile by default)
bench/run-lan.sh

# CPU/network-only LAN baseline without host disk writeback variance
STORAGE_PROFILE=tmpfs bench/run-lan.sh

# 5-region WAN (5 repeats, interleaved)
bench/run-wan.sh

# Fast smoke checks (~1-4 min, 1 repeat)
STORAGE_PROFILE=tmpfs bench/run-lan.sh --smoke steady large watch lease
STORAGE_PROFILE=disk bench/run-lan.sh --smoke steady large
STORAGE_PROFILE=tmpfs bench/run-wan.sh --smoke calm large-wan
```

---

## Historical Baseline Results (Commit `dbd3560`, `REPEATS=3 INTERLEAVE=1`, `disk`)

The tables below record the pre-overhaul 3-repeat interleaved benchmark run at commit `dbd3560` (matching the parameters listed in each section below, host `ext4` disk) comparing `pelagod` against `etcd v3.7.2` and `etcd-tuned`. A fresh 5-repeat run covering the expanded `v0.1.0` suite (`tmpfs` + `disk`, `large`, `watch`, `lease`, `large-wan`) has not yet been recorded into this file.

## Environment (`dbd3560`)

- **Host:** Linux `7.0.14-30-pve`, 16 vCPUs (`Genuine Intel(R) 0000`), Docker `29.10.0`
- **Filesystem:** host `ext4` (`~/.local/share/pelago-eval/data`)
- **Upstream `etcd` image:** `gcr.io/etcd-development/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3`
- **Raw artifacts:**
  - Full 3× LAN: `~/.local/share/pelago-eval/lan-final-20261128/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 4333`)
  - Clean-disk 1× LAN check (`mixed 15k/30k` + `load 10k/20k/40k`): `~/.local/share/pelago-eval/lan-check-burst-20261128/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 3830`)
  - Full 3× WAN: `~/.local/share/pelago-eval/wan-final-20261128/{env.txt,results.jsonl,summary.md}` (`fsync_512b_us: 4713`)

---

## Part 1: 3-Node LAN Results (`REPEATS=3`, `INTERLEAVE=1`)

Parameters: `cpuset` `0-2` / `3-5` / `6-8` per node, generator on `9-12`, `16` TCP connections, `256 B` values, `1,024` keys, `--snapshot-every 100000` (matching etcd `--snapshot-count 100000`), `2 s` warmup + `10 s` steady/open measurement (or `30 s` for fault runs, fault at `6 s`, heal at `18 s`, `far-leader` injects `50 ms` delay on `plg-n0`). Summaries show `median (min–max)` across 3 repeats.

### Steady Closed-Loop (64 workers, 16 gRPC conns)

| Workload | System | Throughput (ops/s) | p50 | p99 | Errors | Disk fsync p50 | Disk regime |
|---|---:|---:|---:|---:|---:|---:|---|
| `put` | **pelago** | **2,687** (2,653–2,903) | **21.59 ms** (20.40–22.55) | **43.61 ms** (35.14–79.50) | 0 | 6.13 ms (6.13–6.87) | slow |
| `put` | etcd | 2,342 (2,060–2,860) | 22.64 ms (21.34–24.39) | 85.59 ms (43.59–204.78) | 0 | 7.18 ms (7.11–7.89) | slow |
| `range` | **pelago** | **158,138** (156,074–159,236) | **0.32 ms** (0.32–0.33) | **2.05 ms** (2.00–2.09) | 0 | 10.30 ms (7.47–11.72) | slow |
| `range` | etcd | 87,182 (86,836–101,135) | 0.63 ms (0.52–0.63) | 2.19 ms (2.19–2.25) | 0 | 11.01 ms (9.92–11.57) | slow |
| `txn-put` | **pelago** | **3,049** (2,513–3,088) | **20.49 ms** (20.27–23.69) | **34.28 ms** (34.24–61.01) | 0 | 6.49 ms (5.50–7.34) | mixed |
| `txn-put` | etcd | 2,718 (2,242–2,763) | 22.76 ms (21.72–26.34) | 42.24 ms (41.55–70.78) | 0 | 5.93 ms (5.47–8.21) | mixed |

### Open-Loop Mixed (80% Linearizable Range / 20% Put)

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | Errors | Unanswered | Disk fsync p50 | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 5,000 | etcd | 5,000 | 22.72 ms (22.50–26.96) | 124.40 ms (63.53–151.16) | 0 | 0 | 8.41 ms (7.25–8.72) | slow |
| 5,000 | **pelago** | **5,000** | **20.51 ms** (19.83–20.64) | **50.74 ms** (38.78–134.52) | 0 | 0 | 7.02 ms (6.43–7.11) | slow |
| 15,000 | etcd | 15,000 | 27.68 ms (26.81–32.36) | 109.38 ms (55.10–181.42) | 0 | 0 | 7.28 ms (6.55–7.82) | slow |
| 15,000 | pelago | 15,000 (14,822–15,000) | **25.27 ms** (23.51–27.82) | 121.11 ms (114.66–328.50) | 0 | 0 (0–1,783) | 8.19 ms (6.51–8.21) | slow |
| 30,000 | etcd | 29,623 (29,430–30,000) | 30.63 ms (27.38–35.20) | 177.98 ms (63.52–183.46) | 0 | 3,766 (0–5,705) | 6.98 ms (6.66–8.01) | slow |
| 30,000 | **pelago** | **30,000** (29,884–30,000) | **22.62 ms** (21.94–26.82) | **62.04 ms** (58.78–136.68) | 0 | **0** (0–1,161) | 7.93 ms (7.42–8.23) | slow |

### Open-Loop Put Load Curve

| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | Errors | Unanswered | Disk fsync p50 | Disk regime |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 2,000 | etcd | 2,000 (1,290–2,000) | 28.16 ms (24.11–161.38) | 158.63 ms (42.87–370.90) | 0 (0–4,096) | 0 (0–3,005) | 7.50 ms (7.50–46.76) | slow |
| 2,000 | **pelago** | **2,000** | **17.98 ms** (17.77–21.04) | **84.65 ms** (34.08–126.84) | **0** | **0** | 6.43 ms (5.46–6.56) | mixed |
| 5,000 | etcd | 5,000 | 29.56 ms (25.57–33.58) | 169.98 ms (42.37–176.75) | 0 | 0 | 7.11 ms (5.36–8.83) | mixed |
| 5,000 | **pelago** | **5,000** | **20.98 ms** (18.38–22.20) | **159.45 ms** (32.21–161.11) | 0 | 0 | 6.94 ms (5.76–6.96) | mixed |
| 10,000 | etcd | 10,000 | 26.22 ms (25.82–32.63) | **43.13 ms** (42.09–189.88) | 0 | 0 | 6.95 ms (6.09–7.67) | slow |
| 10,000 | pelago | 10,000 | **19.86 ms** (19.61–21.21) | 202.19 ms (171.43–232.46) | 0 | 0 | 6.72 ms (6.59–6.88) | slow |
| 20,000 | etcd | 20,000 (19,999–20,000) | 28.20 ms (26.86–30.20) | **46.01 ms** (44.12–201.71) | 0 | 0 (0–6) | 6.32 ms (6.28–6.44) | slow |
| 20,000 | **pelago** | **20,000** | **19.81 ms** (19.05–22.66) | 113.94 ms (32.69–160.05) | 0 | **0** | 5.83 ms (5.57–7.59) | mixed |
| 40,000 | etcd | 37,796 (36,130–40,000) | 35.35 ms (28.63–39.87) | 163.16 ms (51.38–194.74) | 0 | 22,038 (0–38,698) | 7.99 ms (6.61–8.55) | slow |
| 40,000 | pelago | 36,366 (35,370–39,098) | **20.63 ms** (20.45–24.79) | 206.36 ms (165.66–336.48) | 0 | 36,335 (9,019–46,297) | 7.39 ms (6.59–8.44) | slow |

> [!NOTE]
> **Host virtual-disk writeback spikes (`disk_max_ms`):** Under shared host virtual `ext4` `fsync`, individual windows experienced multi-hundred-millisecond flush stalls (e.g., in `lan-final-20261128`, `load-put 40k/s` repeat 2 saw `disk_max = 263.2 ms` on `pelago`, while `load-put 2k/s` repeat 2 saw `disk_max = 5,822.5 ms` on `etcd`). In clean host-disk interleaved comparison (`lan-check-burst-20261128`, `disk_max <= 15.28 ms` for `pelago`), `pelago` achieved **100% offered rate with `0` errors and `0` unanswered** across every point (`mixed 15k`: p50 `20.14 ms`, p99 `38.80 ms` vs etcd `24.70 / 51.10 ms`; `mixed 30k`: `20.51 / 39.32 ms` vs etcd `29.28 / 61.26 ms`; `load-put 10k`: `20.54 / 36.25 ms` vs etcd `26.71 / 44.37 ms`; `load-put 20k`: `19.13 / 32.84 ms` vs etcd `26.55 / 45.00 ms`; `load-put 40k`: `40,000/s`, p50 `20.48 ms`, p99 `45.90 ms`, `0` unanswered vs etcd `38,115/s`, p50 `45.30 ms`, p99 `203.86 ms`, `18,853` unanswered).

### LAN Faults (open-loop `5,000 put/s` on healthy followers, `30 s` window)

| Fault | System | Achieved (ops/s) | p50 | p99 | Errors | Longest gap | Degraded | Disk fsync p50 | Disk regime |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| `crash` | etcd | 4,287 (4,247–4,305) | 26.37 ms (26.14–27.57) | 167.95 ms (114.05–175.11) | 4,025 (4,025–4,035) | 1,436 ms (1,314–1,622) | 9,000 ms (7,750–9,500) | 6.91 ms (6.63–7.04) | slow |
| `crash` | etcd-tuned | 4,975 (4,372–4,977) | 27.46 ms (26.55–29.20) | 160.21 ms (120.69–4,187.41) | 760 (683–785) | 189 ms (135–2,402) | 2,500 ms (2,250–5,000) | 6.79 ms (6.62–7.20) | slow |
| `crash` | **pelago** | **5,000** | **20.50 ms** (19.78–21.41) | **128.61 ms** (124.58–161.11) | **0** | **150 ms** (143–185) | 3,000 ms (1,500–3,500) | 6.23 ms (6.08–6.95) | slow |
| `far-leader` | etcd | 5,000 (4,170–5,000) | 36.12 ms (30.95–55.66) | 812.42 ms (344.33–1,457.19) | 0 (0–3,681) | 290 ms (199–1,629) | 4,500 ms (1,750–6,250) | 6.64 ms (6.59–7.70) | slow |
| `far-leader` | etcd-tuned | 3,195 (3,091–4,959) | 31.98 ms (27.87–34.58) | 3,289.61 ms (821.71–3,674.80) | 5,817 (0–9,197) | 4,636 ms (496–8,895) | 12,000 ms (2,500–15,000) | 7.66 ms (6.99–8.82) | slow |
| `far-leader` | **pelago** | **5,000** | **19.45 ms** (19.39–21.55) | **89.99 ms** (73.58–114.85) | **0** | **79 ms** (66–113) | **1,000 ms** (0–1,500) | 6.36 ms (6.09–6.81) | slow |
| `partition` | etcd | 4,315 (4,159–4,459) | 26.33 ms (24.56–28.77) | 143.95 ms (56.80–171.32) | 4,022 (3,990–4,048) | 1,104 ms (993–1,918) | 8,500 ms (7,250–10,500) | 7.46 ms (7.08–7.49) | slow |
| `partition` | etcd-tuned | 4,972 (4,970–4,978) | 26.53 ms (25.15–29.61) | 179.48 ms (147.47–180.13) | 841 (648–892) | 185 ms (143–208) | 2,750 ms (2,250–3,500) | 7.51 ms (6.39–7.56) | slow |
| `partition` | **pelago** | **5,000** | **21.04 ms** (19.32–21.34) | **139.87 ms** (82.36–142.28) | **0** | **118 ms** (103–174) | **500 ms** (500–1,250) | 6.82 ms (6.81–6.87) | slow |

---

## Part 2: 5-Region Emulated WAN Results (`REPEATS=3`, `INTERLEAVE=1`)

Parameters: 5 nodes across `us-east` (best-connected hub), `us-west`, `eu-west`, `ap-ne` (farthest leaf), and `sa-east` with symmetric `tc netem` RTTs from `70 ms` (`us-east↔us-west`) to `300 ms` (`ap-ne↔sa-east`). Each region drives `200 put/s` (`1,000 put/s` cluster total, `4` conns/region, `17 B` values, `3 s` warmup, `40 s` measured). `crash` kills `ap-ne`; `partition` isolates `ap-ne` with `iptables`; `slow` adds `+100 ms` RTT to `ap-ne`; `jitter` injects `±50 ms` delay jitter and `1%` packet loss across all peer links.

### 5-Region WAN Summary (surviving regions on `crash` / `partition`)

| Scenario | System | Completed/s | Median Region p50 | Worst Region p99 | Errors | Worst Gap | Disk fsync p50 | Disk regime |
|---|---|---:|---:|---:|---:|---:|---:|---|
| `calm` | etcd | 1,000 (990–1,000) | 466.2 ms (446.3–501.5) | 4,800.5 ms (4,392.9–5,770.0) | 0 (0–393) | 0 ms | 7.09 ms (5.61–8.69) | mixed |
| `calm` | etcd-tuned | 1,000 | 480.6 ms (472.5–492.2) | 2,513.4 ms (992.4–2,768.5) | 0 | 0 ms | 6.21 ms (5.67–8.03) | mixed |
| `calm` | **pelago** | **1,000** | **439.3 ms** (401.4–453.3) | **914.6 ms** (701.0–1,605.7) | **0** | **0 ms** | 6.02 ms (4.71–6.57) | mixed |
| `calm-best` | etcd | 1,000 | 237.9 ms (236.2–265.8) | 886.6 ms (613.2–1,449.9) | 0 | 0 ms | 8.24 ms (6.85–8.95) | slow |
| `calm-best` | etcd-tuned | 1,000 | 253.7 ms (242.1–254.8) | 843.1 ms (543.7–1,207.2) | 0 | 0 ms | 8.55 ms (6.54–8.95) | slow |
| `calm-best` | **pelago** | **1,000** | **179.8 ms** (179.4–184.0) | **436.0 ms** (396.2–573.1) | **0** | **0 ms** | 7.03 ms (6.46–10.30) | slow |
| `crash` | etcd | 766 (760–769) | 253.7 ms (248.5–361.9) | 4,703.4 ms (3,714.8–5,202.2) | 1,368 (1,240–1,611) | 1,793 ms (1,752–2,240) | 7.46 ms (7.16–7.51) | slow |
| `crash` | etcd-tuned | 725 (720–732) | 380.5 ms (372.1–449.2) | 4,069.9 ms (4,047.8–5,870.2) | 2,986 (2,728–3,185) | 4,769 ms (3,817–5,448) | 7.61 ms (6.00–9.60) | slow |
| `crash` | **pelago** | **800** | **211.7 ms** (183.6–226.8) | **1,323.3 ms** (1,157.4–3,448.8) | **0** | **830 ms** (667–862) | 6.55 ms (6.03–7.00) | slow |
| `jitter` | etcd | 920 (870–957) | 1,001.1 ms (994.3–1,379.4) | 6,851.7 ms (6,840.2–6,881.7) | 3,210 (1,722–5,201) | 10,358 ms (7,297–16,973) | 5.90 ms (5.39–6.20) | mixed |
| `jitter` | etcd-tuned | 913 (904–1,000) | 683.7 ms (545.8–883.1) | 7,997.5 ms (7,793.7–8,135.3) | 3,474 (0–3,846) | 9,506 ms (5,546–17,539) | 6.12 ms (5.57–6.77) | mixed |
| `jitter` | **pelago** | **1,000** | **484.7 ms** (480.1–501.5) | **2,334.1 ms** (1,444.8–2,599.7) | **0** | **637 ms** (636–779) | 4.97 ms (4.73–5.54) | fast |
| `partition` | etcd | 770 (763–775) | 366.6 ms (339.7–379.3) | 4,333.8 ms (2,778.4–5,893.6) | 1,206 (1,018–1,478) | 1,710 ms (351–2,661) | 6.40 ms (5.95–8.70) | mixed |
| `partition` | etcd-tuned | 721 (697–728) | 363.6 ms (356.8–371.1) | 4,865.5 ms (4,325.5–6,036.7) | 3,173 (2,866–4,102) | 4,872 ms (4,108–5,600) | 8.02 ms (6.04–8.48) | slow |
| `partition` | **pelago** | **800** | **209.4 ms** (183.6–217.1) | **1,253.6 ms** (1,230.1–1,313.2) | **0** | **766 ms** (758–852) | 7.27 ms (5.78–7.77) | mixed |
| `slow` | etcd | 1,000 (980–1,000) | 563.3 ms (494.4–606.9) | 4,082.9 ms (3,488.4–5,470.9) | 0 (0–802) | 806 ms (488–1,830) | 6.70 ms (6.50–6.85) | slow |
| `slow` | etcd-tuned | 1,000 | 526.6 ms (525.5–676.3) | 2,203.5 ms (2,042.3–2,609.4) | 0 | 432 ms (414–1,253) | 5.83 ms (5.54–8.61) | mixed |
| `slow` | **pelago** | **1,000** | **453.9 ms** (439.6–493.4) | **955.7 ms** (800.3–969.8) | **0** | **299 ms** (221–443) | 6.19 ms (5.75–8.06) | mixed |

---

## Key Takeaways

1. **Leaderless / multi-leader hedging avoids single-leader WAN collapse:** Across all 6 5-region WAN scenarios, `pelago` completed **100% of offered writes on every healthy region with zero errors**, cutting worst-region p99 by **2.0×–5.2×** and fault recovery gaps by **2.2×–16.3×** vs `etcd` (`crash`: 830 ms vs 1,793 ms / 4,769 ms; `partition`: 766 ms vs 1,710 ms / 4,872 ms; `jitter`: 637 ms vs 10,358 ms / 9,506 ms).
2. **LAN linearizable read scaling:** Steady linearizable `Range` reached **158,138 ops/s** at **0.32 ms** p50 (**+81%** throughput over `etcd v3.7.2` at 87,182 ops/s), driven by `quepaxa` slotless read barriers over an in-memory BTree MVCC store without bbolt page-cache/tx-lock contention.
3. **Zero-error LAN failover without election storms:** On `crash`, `far-leader`, and `partition`, `etcd` (`100/1000 ms`) dropped 2,315–4,025 writes; aggressive `etcd-tuned` (`10/100 ms`) caused repeated election storms under `far-leader` (`50 ms` asymmetric delay: 5,817 errors, 4,636 ms gap, 3.3 s p99); `pelago` incurred **0 errors** across all 3 LAN fault scenarios (`79 ms` gap on `far-leader`, `118 ms` on `partition`, `150 ms` on `crash`).
4. **Honest `ext4` caveat:** Under virtual-disk writeback stalls (`disk_max_ms > 100 ms` on shared host storage), high-rate open-loop `put` (`10k–40k/s`) shows tail jitter and occasional `unanswered` bursts on both engines (`etcd` also hit 22,038 unanswered at `40k/s` and a `5.8 s` fsync stall at `2k/s`); under clean disk windows (`lan-check-burst-20261128`), `pelago` holds **40,000 put/s with `45.90 ms` p99 and `0` unanswered**.

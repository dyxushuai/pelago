#!/usr/bin/env bash
# Summarizes a pelago vs etcd LAN benchmark directory into Markdown tables (median + range + disk regime).
set -euo pipefail

DIR="${1:?usage: summarize.sh <results-dir>}"
JSONL="$DIR/results.jsonl"

if [[ ! -f "$JSONL" ]]; then
  echo "missing $JSONL" >&2
  exit 1
fi

python3 - "$JSONL" <<'PY'
import json, statistics, sys
from collections import defaultdict

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]

def fmt_num(vals, dec=2, unit=""):
    if not vals:
        return "-"
    med = statistics.median(vals)
    lo, hi = min(vals), max(vals)
    def f(x):
        return f"{x:,.0f}" if dec == 0 else f"{x:,.{dec}f}"
    if len(vals) == 1 or f(lo) == f(hi):
        return f"{f(med)}{unit}"
    return f"{f(med)}{unit} ({f(lo)}–{f(hi)})"

def regime_label(rs, peers):
    s = {r.get("disk_regime", "-") for r in rs}
    if s == {"tmpfs"}:
        return "tmpfs"
    label = "fast" if s == {"fast"} else ("slow" if s == {"slow"} else ("mixed" if len(s) > 1 else next(iter(s), "-")))
    meds = [statistics.median([p.get("disk_p50_ms", 0) for p in grp]) for grp in peers if grp]
    pos = [m for m in meds if m > 0]
    if len(pos) >= 2 and max(pos) / min(pos) > 1.25:
        return f"{label} ⚠️ disk-asym"
    return label

def by_scenario(rows_sub):
    peers = defaultdict(lambda: defaultdict(list))
    for r in rows_sub:
        peers[(r["scenario"], r["offered_rate"])][r["system"]].append(r)
    return peers

def group_rows(pred):
    g = defaultdict(list)
    for r in rows:
        if pred(r):
            g[(r["scenario"], r["op"], r["offered_rate"], r["system"])].append(r)
    return g

def fmt_mib_from_bytes(rs):
    vals = [r["disk_bytes_sum"] / (1024.0 * 1024.0) for r in rs if r.get("disk_bytes_sum", -1) >= 0]
    return fmt_num(vals, 1) if vals else "-"

def fmt_rss(rs):
    vals = [r.get("rss_mib_max", 0.0) for r in rs if "rss_mib_max" in r]
    return fmt_num(vals, 1) if vals else "-"

steady_g = group_rows(lambda x: x["scenario"] in ("steady-put", "steady-range", "steady-txn-put"))
steady_peers = by_scenario([r for r in rows if r["scenario"] in ("steady-put", "steady-range", "steady-txn-put")])
if steady_g:
    print("### Steady Closed-Loop (64 workers, 16 gRPC conns)\n")
    print("| Workload | System | Throughput (ops/s) | p50 | p95 | p99 | p99.9 | RSS Max (MiB) | Disk Sum (MiB) | Disk fsync p50 | Disk regime |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, op, rate, sys_name), rs in sorted(steady_g.items(), key=lambda kv: (kv[0][1], kv[0][3])):
        reg = regime_label(rs, list(steady_peers[(scen, rate)].values()))
        print(f"| `{op}` | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p95_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_rss(rs)} | {fmt_mib_from_bytes(rs)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {reg} |")

mixed_g = group_rows(lambda x: x["scenario"] == "mixed-80r20w")
mixed_peers = by_scenario([r for r in rows if r["scenario"] == "mixed-80r20w"])
if mixed_g:
    print("\n### Open-Loop Mixed (80% Linearizable Range / 20% Put)\n")
    print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Unanswered | RSS Max (MiB) | Disk fsync p50 | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(mixed_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        reg = regime_label(rs, list(mixed_peers[(scen, rate)].values()))
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['unanswered'] for r in rs], 0)} | {fmt_rss(rs)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {reg} |")

load_g = group_rows(lambda x: x["scenario"] == "load-put")
load_peers = by_scenario([r for r in rows if r["scenario"] == "load-put"])
if load_g:
    print("\n### Open-Loop Put Load Curve\n")
    print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | p99.9 | Errors | Unanswered | RSS Max (MiB) | Disk fsync p50 | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(load_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        reg = regime_label(rs, list(load_peers[(scen, rate)].values()))
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r['unanswered'] for r in rs], 0)} | {fmt_rss(rs)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {reg} |")

large_g = group_rows(lambda x: x["scenario"].startswith("steady-large-"))
large_peers = by_scenario([r for r in rows if r["scenario"].startswith("steady-large-")])
if large_g:
    print("\n### Large Objects (4 KiB, Pre-filled DB & Cold-Node RTO)\n")
    print("| Workload | System | Throughput (ops/s) | p50 | p99 | p99.9 | RSS Max (MiB) | Disk Sum (MiB) | Cold RTO | Disk regime |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(large_g.items(), key=lambda kv: (kv[0][0], kv[0][3])):
        rto_vals = [r["rto_ms"] / 1000.0 for r in rs if r.get("rto_ms", -1) >= 0]
        rto_str = fmt_num(rto_vals, 2, " s") if rto_vals else "-"
        reg = regime_label(rs, list(large_peers[(scen, rate)].values()))
        print(f"| `{scen}` | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_rss(rs)} | {fmt_mib_from_bytes(rs)} | {rto_str} | {reg} |")

watch_g = group_rows(lambda x: x["scenario"] == "watch-fanout")
watch_peers = by_scenario([r for r in rows if r["scenario"] == "watch-fanout"])
if watch_g:
    print("\n### Watch Fanout (Open-Loop Put + Concurrent Watch Streams)\n")
    print("| Offered (puts/s) | System | Achieved (puts/s) | Put p99 | Watch Events | Watch p50 | Watch p99 | Watch p99.9 | RSS Max (MiB) | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(watch_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        reg = regime_label(rs, list(watch_peers[(scen, rate)].values()))
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r.get('watch_events', 0) for r in rs], 0)} | {fmt_num([r.get('watch_p50_us', 0)/1000 for r in rs], 2, ' ms')} | {fmt_num([r.get('watch_p99_us', 0)/1000 for r in rs], 2, ' ms')} | {fmt_num([r.get('watch_p999_us', 0)/1000 for r in rs], 2, ' ms')} | {fmt_rss(rs)} | {reg} |")

lease_g = group_rows(lambda x: x["scenario"] == "lease-churn")
lease_peers = by_scenario([r for r in rows if r["scenario"] == "lease-churn"])
if lease_g:
    print("\n### Lease Churn (LeaseGrant + Put(lease) + Revoke/TTL Expiry)\n")
    print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | p99.9 | Errors | RSS Max (MiB) | Disk Sum (MiB) | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(lease_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        reg = regime_label(rs, list(lease_peers[(scen, rate)].values()))
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p95_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_rss(rs)} | {fmt_mib_from_bytes(rs)} | {reg} |")

fault_g = group_rows(lambda x: x["scenario"].startswith("fault-"))
fault_peers = by_scenario([r for r in rows if r["scenario"].startswith("fault-")])
if fault_g:
    print("\n### LAN Faults (open-loop puts on healthy followers)\n")
    print("| Fault | System | Achieved (ops/s) | p50 | p99 | p99.9 | Errors | Longest gap | Degraded | Disk fsync p50 | Disk regime |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, rate, sys_name), rs in sorted(fault_g.items(), key=lambda kv: (kv[0][0], kv[0][3])):
        fname = scen.removeprefix("fault-")
        reg = regime_label(rs, list(fault_peers[(scen, rate)].values()))
        print(f"| `{fname}` | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p999_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r.get('longest_gap_ms', 0) for r in rs], 0, ' ms')} | {fmt_num([r.get('degraded_ms', 0) for r in rs], 0, ' ms')} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {reg} |")
PY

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

def regime(regs):
    s = set(regs)
    if s == {"fast"}: return "fast"
    if s == {"slow"}: return "slow"
    if len(s) > 1: return "mixed"
    return regs[0] if regs else "-"

def group_rows(pred):
    g = defaultdict(list)
    for r in rows:
        if pred(r):
            g[(r["scenario"], r["op"], r["offered_rate"], r["system"])].append(r)
    return g

print("### Steady Closed-Loop (64 workers, 16 gRPC conns)\n")
print("| Workload | System | Throughput (ops/s) | p50 | p99 | Errors | Disk fsync p50 | Disk regime |")
print("|---|---:|---:|---:|---:|---:|---:|---|")
for (_, op, _, sys_name), rs in sorted(group_rows(lambda x: x["mode"] == "steady").items(), key=lambda kv: (kv[0][1], kv[0][3])):
    print(f"| `{op}` | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {regime([r.get('disk_regime', '-') for r in rs])} |")

mixed_g = group_rows(lambda x: x["scenario"] == "mixed-80r20w")
if mixed_g:
    print("\n### Open-Loop Mixed (80% Linearizable Range / 20% Put)\n")
    print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | Errors | Unanswered | Disk fsync p50 | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (_, _, rate, sys_name), rs in sorted(mixed_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r['unanswered'] for r in rs], 0)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {regime([r.get('disk_regime', '-') for r in rs])} |")

load_g = group_rows(lambda x: x["scenario"] == "load-put")
if load_g:
    print("\n### Open-Loop Put Load Curve\n")
    print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p99 | Errors | Unanswered | Disk fsync p50 | Disk regime |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for (_, _, rate, sys_name), rs in sorted(load_g.items(), key=lambda kv: (kv[0][2], kv[0][3])):
        print(f"| {rate:,} | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r['unanswered'] for r in rs], 0)} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {regime([r.get('disk_regime', '-') for r in rs])} |")

fault_g = group_rows(lambda x: x["scenario"].startswith("fault-"))
if fault_g:
    print("\n### LAN Faults (open-loop puts on healthy followers)\n")
    print("| Fault | System | Achieved (ops/s) | p50 | p99 | Errors | Longest gap | Degraded | Disk fsync p50 | Disk regime |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for (scen, _, _, sys_name), rs in sorted(fault_g.items(), key=lambda kv: (kv[0][0], kv[0][3])):
        fname = scen.removeprefix("fault-")
        print(f"| `{fname}` | {sys_name} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 2, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r.get('longest_gap_ms', 0) for r in rs], 0, ' ms')} | {fmt_num([r.get('degraded_ms', 0) for r in rs], 0, ' ms')} | {fmt_num([r.get('disk_p50_ms', 0) for r in rs], 2, ' ms')} | {regime([r.get('disk_regime', '-') for r in rs])} |")
PY

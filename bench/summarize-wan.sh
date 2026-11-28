#!/usr/bin/env bash
# Summarizes a pelago vs etcd 5-region WAN benchmark directory into Markdown tables.
set -euo pipefail

DIR="${1:?usage: summarize-wan.sh <results-dir>}"
JSONL="$DIR/results.jsonl"

if [[ ! -f "$JSONL" ]]; then
  echo "missing $JSONL" >&2
  exit 1
fi

python3 - "$JSONL" <<'PY'
import json, statistics, sys
from collections import defaultdict

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]

def fmt_num(vals, dec=1, unit=""):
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

# Group by (scenario, system, repeat), excluding dead ap-ne (node 3) generator during crash/partition.
by_run = defaultdict(list)
for r in rows:
    if r["scenario"] in ("crash", "partition") and r.get("region") == "ap-ne":
        continue
    by_run[(r["scenario"], r["system"], r["repeat"])].append(r)

agg = defaultdict(list)
for (scen, sys_name, rep), rs in by_run.items():
    total_tp = sum(r["throughput_ops"] for r in rs)
    total_err = sum(r["errors"] for r in rs)
    total_unans = sum(r["unanswered"] for r in rs)
    p50_med = statistics.median([r["p50_us"] / 1000.0 for r in rs])
    p99_max = max(r["p99_us"] / 1000.0 for r in rs)
    gap_max = max(r.get("longest_gap_ms", 0) for r in rs)
    deg_max = max(r.get("degraded_ms", 0) for r in rs)
    agg[(scen, sys_name)].append({
        "tp": total_tp, "p50": p50_med, "p99": p99_max,
        "err": total_err, "unans": total_unans,
        "gap": gap_max, "deg": deg_max,
        "disk": rs[0].get("disk_p50_ms", 0), "regime": rs[0].get("disk_regime", "-"),
    })

print("### 5-Region WAN Summary (surviving regions on crash/partition)\n")
print("| Scenario | System | Completed/s | Median Region p50 | Worst Region p99 | Errors | Worst Gap | Disk fsync p50 | Disk regime |")
print("|---|---|---:|---:|---:|---:|---:|---:|---|")
for (scen, sys_name), runs in sorted(agg.items(), key=lambda kv: (kv[0][0], kv[0][1])):
    print(f"| `{scen}` | {sys_name} | {fmt_num([x['tp'] for x in runs], 0)} | {fmt_num([x['p50'] for x in runs], 1, ' ms')} | {fmt_num([x['p99'] for x in runs], 1, ' ms')} | {fmt_num([x['err'] for x in runs], 0)} | {fmt_num([x['gap'] for x in runs], 0, ' ms')} | {fmt_num([x['disk'] for x in runs], 2, ' ms')} | {regime([x['regime'] for x in runs])} |")

print("\n### Per-Region Breakdown\n")
print("| Scenario | System | Region | Completed/s | p50 | p99 | Errors | Longest gap | Disk regime |")
print("|---|---|---|---:|---:|---:|---:|---:|---|")
by_reg = defaultdict(list)
for r in rows:
    by_reg[(r["scenario"], r["system"], r.get("region", "-"))].append(r)
for (scen, sys_name, reg), rs in sorted(by_reg.items()):
    print(f"| `{scen}` | {sys_name} | {reg} | {fmt_num([r['throughput_ops'] for r in rs], 0)} | {fmt_num([r['p50_us']/1000 for r in rs], 1, ' ms')} | {fmt_num([r['p99_us']/1000 for r in rs], 1, ' ms')} | {fmt_num([r['errors'] for r in rs], 0)} | {fmt_num([r.get('longest_gap_ms', 0) for r in rs], 0, ' ms')} | {regime([r.get('disk_regime', '-') for r in rs])} |")
PY

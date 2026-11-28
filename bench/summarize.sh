#!/usr/bin/env bash
# Summarizes a pelago vs etcd LAN benchmark directory into Markdown tables.
set -euo pipefail

DIR="${1:?usage: summarize.sh <results-dir>}"
JSONL="$DIR/results.jsonl"

if [[ ! -f "$JSONL" ]]; then
  echo "missing $JSONL" >&2
  exit 1
fi

python3 - "$JSONL" <<'PY'
import json, sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]

def fmt_ms(us):
    return f"{us / 1000.0:.2f} ms"

print("### Steady Closed-Loop (64 workers, 16 gRPC conns)\n")
print("| Workload | System | Throughput (ops/s) | p50 | p95 | p99 | p99.9 | Errors |")
print("|---|---:|---:|---:|---:|---:|---:|---:|")
for r in rows:
    if r["mode"] == "steady":
        print(f"| `{r['op']}` | {r['system']} | {r['throughput_ops']:,.0f} | {fmt_ms(r['p50_us'])} | {fmt_ms(r['p95_us'])} | {fmt_ms(r['p99_us'])} | {fmt_ms(r['p999_us'])} | {r['errors']} |")

print("\n### Open-Loop Mixed (80% Linearizable Range / 20% Put)\n")
print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | Errors | Unanswered |")
print("|---:|---:|---:|---:|---:|---:|---:|---:|")
for r in sorted([x for x in rows if x["scenario"] == "mixed-80r20w"], key=lambda x: (x["offered_rate"], x["system"])):
    print(f"| {r['offered_rate']:,} | {r['system']} | {r['throughput_ops']:,.0f} | {fmt_ms(r['p50_us'])} | {fmt_ms(r['p95_us'])} | {fmt_ms(r['p99_us'])} | {r['errors']} | {r['unanswered']} |")

print("\n### Open-Loop Put Load Curve\n")
print("| Offered (ops/s) | System | Achieved (ops/s) | p50 | p95 | p99 | Errors | Unanswered |")
print("|---:|---:|---:|---:|---:|---:|---:|---:|")
for r in sorted([x for x in rows if x["scenario"] == "load-put"], key=lambda x: (x["offered_rate"], x["system"])):
    print(f"| {r['offered_rate']:,} | {r['system']} | {r['throughput_ops']:,.0f} | {fmt_ms(r['p50_us'])} | {fmt_ms(r['p95_us'])} | {fmt_ms(r['p99_us'])} | {r['errors']} | {r['unanswered']} |")
PY

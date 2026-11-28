#!/usr/bin/env bash
# Reproducible 3-node LAN benchmark comparing pelagod vs etcd v3.7.2 on host ext4 fsync.
#
# Usage:
#   bench/run-lan.sh [--smoke] [scenario...]
#     scenarios: steady mixed load faults (default: all four)
# Environment overrides:
#   SYSTEMS="pelago etcd etcd-tuned"   REPEATS=3 (smoke: 1)   INTERLEAVE=1
#   DURATION_S=10   WARMUP_S=2   FAULT_DURATION_S=30   FAULT_S=6   HEAL_S=18
#   CONNS=16   CLIENTS=64   VAL_SIZE=256   KEY_SPACE=1024   SNAPSHOT_EVERY=100000
#   LOAD_RATES="2000 5000 10000 20000 40000"   MIXED_RATES="5000 15000 30000"
#   FAULT_RATE=5000   FAR_MS=50
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
QUEPAXA_DIR="${QUEPAXA_DIR:-$(cd "$ROOT/../quepaxa" && pwd)}"
# shellcheck source=bench/lib.sh
source "$HERE/lib.sh"

SMOKE=0
SCENARIOS=()
for arg in "$@"; do
  case "$arg" in
    --smoke) SMOKE=1 ;;
    steady | mixed | load | faults) SCENARIOS+=("$arg") ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done
[[ ${#SCENARIOS[@]} -gt 0 ]] || SCENARIOS=(steady mixed load faults)

ensure_heavy_lock "$QUEPAXA_DIR" "$0" "$@"

NODE_CPUS=("0-2" "3-5" "6-8")
GEN_CPUS="${GEN_CPUS:-9-12}"
PROBE_CPUS="${PROBE_CPUS:-$GEN_CPUS}"

EVAL_ROOT="${PELAGO_EVAL_DIR:-$HOME/.local/share/pelago-eval}"
DATA_DIR="$EVAL_ROOT/data"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OUT_DIR:-$EVAL_ROOT/lan-$STAMP}"

read -r -a SYSTEMS <<< "${SYSTEMS:-pelago etcd etcd-tuned}"
REPEATS="${REPEATS:-$([[ "$SMOKE" == "1" ]] && echo 1 || echo 3)}"
INTERLEAVE="${INTERLEAVE:-1}"
CONNS="${CONNS:-16}"
CLIENTS="${CLIENTS:-64}"
VAL_SIZE="${VAL_SIZE:-256}"
KEY_SPACE="${KEY_SPACE:-1024}"
SNAPSHOT_EVERY="${SNAPSHOT_EVERY:-100000}"
FAULT_RATE="${FAULT_RATE:-5000}"
FAR_MS="${FAR_MS:-50}"

if [[ "$SMOKE" == "1" ]]; then
  DURATION_S="${DURATION_S:-4}"
  WARMUP_S="${WARMUP_S:-1}"
  FAULT_DURATION_S="${FAULT_DURATION_S:-12}"
  FAULT_S="${FAULT_S:-3}"
  HEAL_S="${HEAL_S:-7}"
  read -r -a LOAD_RATES <<< "${LOAD_RATES:-2000 5000}"
  read -r -a MIXED_RATES <<< "${MIXED_RATES:-5000 15000}"
else
  DURATION_S="${DURATION_S:-10}"
  WARMUP_S="${WARMUP_S:-2}"
  FAULT_DURATION_S="${FAULT_DURATION_S:-30}"
  FAULT_S="${FAULT_S:-6}"
  HEAL_S="${HEAL_S:-18}"
  read -r -a LOAD_RATES <<< "${LOAD_RATES:-2000 5000 10000 20000 40000}"
  read -r -a MIXED_RATES <<< "${MIXED_RATES:-5000 15000 30000}"
fi

FS_TYPE="$(check_host_disk "$DATA_DIR")"
mkdir -p "$OUT_DIR"

cleanup() {
  cleanup_all_bench_containers
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> Building $PLG_IMAGE (using quepaxa at $QUEPAXA_DIR)"
docker build --build-context "quepaxa=$QUEPAXA_DIR" -f "$HERE/Dockerfile" -t "$PLG_IMAGE" "$ROOT" >/dev/null
ensure_network

EXTRA_ENV="node_cpus: ${NODE_CPUS[*]} | gen_cpus: $GEN_CPUS | repeats: $REPEATS | interleave: $INTERLEAVE | conns: $CONNS | clients: $CLIENTS | val_size: $VAL_SIZE | warmup: ${WARMUP_S}s | duration: ${DURATION_S}s | fault_dur: ${FAULT_DURATION_S}s | snapshot_every: $SNAPSHOT_EVERY"
describe_host "$ROOT" "$DATA_DIR" "$FS_TYPE" "$OUT_DIR/env.txt" "$EXTRA_ENV"

start_pelago() {
  cleanup_all_bench_containers
  wipe_node_dirs "$DATA_DIR" 3
  local peers="0=${IP_PREFIX}.10:2380,1=${IP_PREFIX}.11:2380,2=${IP_PREFIX}.12:2380"
  local curls="0=http://${IP_PREFIX}.10:2379,1=http://${IP_PREFIX}.11:2379,2=http://${IP_PREFIX}.12:2379"
  for i in 0 1 2; do
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$(replica_ip "$i")" \
      --cpuset-cpus "${NODE_CPUS[$i]}" \
      -v "$DATA_DIR/n$i:/data" \
      "$PLG_IMAGE" \
      pelagod \
        --id "$i" \
        --cluster "plg-lan-bench" \
        --listen-client "0.0.0.0:2379" \
        --listen-peer "0.0.0.0:2380" \
        --peers "$peers" \
        --client-urls "$curls" \
        --data-dir /data \
        --leader-order "0,1,2" \
        --snapshot-every "$SNAPSHOT_EVERY" >/dev/null
  done
  pelago_wait_ready 3
}

start_etcd() {
  local hb="$1" elec="$2"
  cleanup_all_bench_containers
  wipe_node_dirs "$DATA_DIR" 3
  local ic="n0=http://${IP_PREFIX}.10:2380,n1=http://${IP_PREFIX}.11:2380,n2=http://${IP_PREFIX}.12:2380"
  for i in 0 1 2; do
    local ip
    ip="$(replica_ip "$i")"
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$ip" \
      --cpuset-cpus "${NODE_CPUS[$i]}" \
      -v "$DATA_DIR/n$i:/data" \
      "$ETCD_IMAGE" \
      /usr/local/bin/etcd \
        --name "n$i" --data-dir /data \
        --listen-client-urls "http://0.0.0.0:2379" \
        --advertise-client-urls "http://${ip}:2379" \
        --listen-peer-urls "http://0.0.0.0:2380" \
        --initial-advertise-peer-urls "http://${ip}:2380" \
        --initial-cluster "$ic" --initial-cluster-token "plg-etcd-bench" --initial-cluster-state new \
        --quota-backend-bytes 4294967296 \
        --heartbeat-interval "$hb" --election-timeout "$elec" \
        --snapshot-count "$SNAPSHOT_EVERY" --log-level error >/dev/null
  done
  etcd_wait_ready 3
}

start_sys() {
  case "$1" in
    pelago) start_pelago ;;
    etcd) start_etcd 100 1000 ;;
    etcd-tuned) start_etcd 10 100 ;;
    *) echo "unknown system: $1" >&2; exit 2 ;;
  esac
}

RESULTS_FILE="$OUT_DIR/results.jsonl"
: > "$RESULTS_FILE"

run_point() {
  local sys="$1" rep="$2" dur_s="$3" eps="$4" fault_s="$5" inject_kind="${6:-}"
  start_sys "$sys"
  local leader_idx=0
  if [[ "$sys" != "pelago" ]]; then
    leader_idx="$(etcd_leader_idx 3)"
  fi

  local targets="$eps"
  if [[ -n "$inject_kind" ]]; then
    ensure_sidecar "$leader_idx"
    # Clients talk only to the two healthy followers to isolate cluster failover latency.
    local eps_list=() j
    for j in 0 1 2; do
      [[ "$j" != "$leader_idx" ]] && eps_list+=("$(replica_ip "$j"):2379")
    done
    targets="$(IFS=,; echo "${eps_list[*]}")"
  fi

  local t0_ms
  t0_ms=$(($(date +%s%3N) + 3000))
  local probe_start_ms=$((t0_ms + WARMUP_S * 1000))
  local probe_file="$OUT_DIR/disk-${sys}-r${rep}.txt"
  probe_disk_window "$DATA_DIR" "$PROBE_CPUS" "$probe_start_ms" "$dur_s" "$probe_file" &
  local probe_pid=$!

  shift 6
  local extra_fault_flag=()
  [[ -n "$fault_s" ]] && extra_fault_flag=(--fault-at "${fault_s}s")

  local line_file="$OUT_DIR/last-${sys}-r${rep}.json"
  docker run --rm --name plg-gen --network "$NET_NAME" --cpuset-cpus "$GEN_CPUS" "$PLG_IMAGE" \
    plg-bench \
      --system "$sys" --repeat "$rep" --endpoints "$targets" \
      --conns "$CONNS" --val-size "$VAL_SIZE" --key-space "$KEY_SPACE" \
      --warmup "${WARMUP_S}s" --duration "${dur_s}s" --start-at-ms "$t0_ms" \
      "${extra_fault_flag[@]}" "$@" > "$line_file" &
  local gen_pid=$!

  if [[ -n "$inject_kind" ]]; then
    sleep_until_ms $((probe_start_ms + fault_s * 1000))
    case "$inject_kind" in
      crash) docker kill "plg-n$leader_idx" >/dev/null ;;
      partition) start_sidecar "$leader_idx" "iptables -A INPUT -s ${IP_PREFIX}.0/24 -j DROP && iptables -A OUTPUT -d ${IP_PREFIX}.0/24 -j DROP" ;;
      far-leader) start_sidecar "$leader_idx" "tc qdisc add dev eth0 root netem delay ${FAR_MS}ms" ;;
    esac
    sleep_until_ms $((probe_start_ms + HEAL_S * 1000))
    case "$inject_kind" in
      partition) start_sidecar "$leader_idx" "iptables -F" || true ;;
      far-leader) start_sidecar "$leader_idx" "tc qdisc del dev eth0 root" || true ;;
    esac
  fi

  wait "$gen_pid"
  wait "$probe_pid" || true

  local line disk_json
  line="$(cat "$line_file")"
  disk_json="$(disk_probe_summary "$probe_file")"
  python3 -c 'import json,sys; a=json.loads(sys.argv[1]); b=json.loads(sys.argv[2]); a.update(b); print(json.dumps(a))' "$line" "$disk_json" | tee -a "$RESULTS_FILE"
}

has_scenario() {
  local want="$1" s
  for s in "${SCENARIOS[@]}"; do [[ "$s" == "$want" ]] && return 0; done
  return 1
}

non_fault_systems=()
for s in "${SYSTEMS[@]}"; do
  [[ "$s" == "etcd-tuned" ]] && continue
  non_fault_systems+=("$s")
done

eps_all="${IP_PREFIX}.10:2379,${IP_PREFIX}.11:2379,${IP_PREFIX}.12:2379"

for rep in $(seq 1 "$REPEATS"); do
  if has_scenario steady; then
    for op in put range txn-put; do
      for sys in "${non_fault_systems[@]}"; do
        echo "--> [rep $rep/$REPEATS][$sys] steady $op"
        run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "" --scenario "steady-$op" --mode steady --op "$op" --clients "$CLIENTS"
      done
    done
  fi

  if has_scenario mixed; then
    for r in "${MIXED_RATES[@]}"; do
      for sys in "${non_fault_systems[@]}"; do
        echo "--> [rep $rep/$REPEATS][$sys] mixed 80r/20w @ ${r}/s"
        run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "" --scenario "mixed-80r20w" --mode open --op mixed --read-ratio 0.8 --rate "$r"
      done
    done
  fi

  if has_scenario load; then
    for r in "${LOAD_RATES[@]}"; do
      for sys in "${non_fault_systems[@]}"; do
        echo "--> [rep $rep/$REPEATS][$sys] load put @ ${r}/s"
        run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "" --scenario "load-put" --mode open --op put --rate "$r"
      done
    done
  fi

  if has_scenario faults; then
    for fcase in crash partition far-leader; do
      for sys in "${SYSTEMS[@]}"; do
        echo "--> [rep $rep/$REPEATS][$sys] fault $fcase @ ${FAULT_RATE}/s"
        run_point "$sys" "$rep" "$FAULT_DURATION_S" "$eps_all" "$FAULT_S" "$fcase" \
          --scenario "fault-$fcase" --mode open --op put --rate "$FAULT_RATE" --req-timeout 8s
      done
    done
  fi
done

"$HERE/summarize.sh" "$OUT_DIR" | tee "$OUT_DIR/summary.md"
echo ""
echo "Results saved to $OUT_DIR"

#!/usr/bin/env bash
# Reproducible 3-node LAN benchmark comparing pelagod vs etcd v3.7.2 on host ext4 fsync.
#
# Usage:
#   bench/run-lan.sh [--smoke] [scenario...]
#     scenarios: steady mixed load large watch lease faults (default: all)
# Environment overrides:
#   SYSTEMS="pelago etcd etcd-tuned"   STORAGE_PROFILE=disk|tmpfs   REPEATS=5 (smoke: 1)
#   DURATION_S=60   WARMUP_S=10   FAULT_DURATION_S=30   FAULT_S=6   HEAL_S=18
#   CONNS=16   CLIENTS=64   VAL_SIZE=256   KEY_SPACE=1024   SNAPSHOT_EVERY=10000
#   AUTO_COMPACT=10s   LOAD_RATES="2000 5000 10000 20000 40000"   MIXED_RATES="5000 15000 30000"
#   LARGE_VAL_SIZE=4096   LARGE_PREFILL=10000 (smoke: 500)   WATCHERS=200   WATCH_RATE=1000
#   LEASE_RATE=500   LEASE_TTL=4   FAULT_RATE=5000   FAR_MS=50
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
# shellcheck source=bench/lib.sh
source "$HERE/lib.sh"

SMOKE=0
SCENARIOS=()
for arg in "$@"; do
  case "$arg" in
    --smoke) SMOKE=1 ;;
    steady | mixed | load | large | watch | lease | faults) SCENARIOS+=("$arg") ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done
[[ ${#SCENARIOS[@]} -gt 0 ]] || SCENARIOS=(steady mixed load large watch lease faults)

ensure_heavy_lock "$0" "$@"

NODE_CPUS=("0-2" "3-5" "6-8")
GEN_CPUS="${GEN_CPUS:-9-12}"
PROBE_CPUS="${PROBE_CPUS:-$GEN_CPUS}"

EVAL_ROOT="${PELAGO_EVAL_DIR:-$HOME/.local/share/pelago-eval}"
DATA_DIR="$EVAL_ROOT/data"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OUT_DIR:-$EVAL_ROOT/lan-${STORAGE_PROFILE}-$STAMP}"

read -r -a SYSTEMS <<< "${SYSTEMS:-pelago etcd etcd-tuned}"
REPEATS="${REPEATS:-$([[ "$SMOKE" == "1" ]] && echo 1 || echo 5)}"
INTERLEAVE="${INTERLEAVE:-1}"
CONNS="${CONNS:-16}"
CLIENTS="${CLIENTS:-64}"
VAL_SIZE="${VAL_SIZE:-256}"
KEY_SPACE="${KEY_SPACE:-1024}"
SNAPSHOT_EVERY="${SNAPSHOT_EVERY:-10000}"
LARGE_VAL_SIZE="${LARGE_VAL_SIZE:-4096}"
LEASE_TTL="${LEASE_TTL:-4}"
FAULT_RATE="${FAULT_RATE:-5000}"
FAR_MS="${FAR_MS:-50}"

if [[ "$SMOKE" == "1" ]]; then
  DURATION_S="${DURATION_S:-4}"
  WARMUP_S="${WARMUP_S:-1}"
  FAULT_DURATION_S="${FAULT_DURATION_S:-12}"
  FAULT_S="${FAULT_S:-3}"
  HEAL_S="${HEAL_S:-7}"
  AUTO_COMPACT="${AUTO_COMPACT:-2s}"
  LARGE_PREFILL="${LARGE_PREFILL:-500}"
  WATCHERS="${WATCHERS:-20}"
  WATCH_RATE="${WATCH_RATE:-200}"
  LEASE_RATE="${LEASE_RATE:-100}"
  read -r -a LOAD_RATES <<< "${LOAD_RATES:-2000 5000}"
  read -r -a MIXED_RATES <<< "${MIXED_RATES:-5000 15000}"
else
  DURATION_S="${DURATION_S:-60}"
  WARMUP_S="${WARMUP_S:-10}"
  FAULT_DURATION_S="${FAULT_DURATION_S:-30}"
  FAULT_S="${FAULT_S:-6}"
  HEAL_S="${HEAL_S:-18}"
  AUTO_COMPACT="${AUTO_COMPACT:-10s}"
  LARGE_PREFILL="${LARGE_PREFILL:-10000}"
  WATCHERS="${WATCHERS:-200}"
  WATCH_RATE="${WATCH_RATE:-1000}"
  LEASE_RATE="${LEASE_RATE:-500}"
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

echo "==> Building $PLG_IMAGE"
docker build -f "$HERE/Dockerfile" -t "$PLG_IMAGE" "$ROOT" >/dev/null
ensure_network

EXTRA_ENV="node_cpus: ${NODE_CPUS[*]} | gen_cpus: $GEN_CPUS | storage: $STORAGE_PROFILE | repeats: $REPEATS | interleave: $INTERLEAVE | conns: $CONNS | clients: $CLIENTS | val_size: $VAL_SIZE | warmup: ${WARMUP_S}s | duration: ${DURATION_S}s | fault_dur: ${FAULT_DURATION_S}s | snapshot_every: $SNAPSHOT_EVERY | auto_compact: $AUTO_COMPACT"
describe_host "$ROOT" "$DATA_DIR" "$FS_TYPE" "$OUT_DIR/env.txt" "$EXTRA_ENV"

start_lan_node() {
  local sys="$1" i="$2"
  local ip
  ip="$(replica_ip "$i")"
  local -a mount_args
  if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
    mount_args=(--tmpfs "/data:rw,noexec,nosuid,size=4g")
  else
    mount_args=(-v "$DATA_DIR/n$i:/data")
  fi
  local -a compact_args=()
  if [[ -n "$AUTO_COMPACT" && "$AUTO_COMPACT" != "0" ]]; then
    compact_args=(--auto-compaction-mode periodic --auto-compaction-retention "$AUTO_COMPACT")
  fi
  if [[ "$sys" == "pelago" ]]; then
    local peers="0=${IP_PREFIX}.10:2380,1=${IP_PREFIX}.11:2380,2=${IP_PREFIX}.12:2380"
    local curls="0=http://${IP_PREFIX}.10:2379,1=http://${IP_PREFIX}.11:2379,2=http://${IP_PREFIX}.12:2379"
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$ip" \
      --cpuset-cpus "${NODE_CPUS[$i]}" \
      "${mount_args[@]}" \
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
        --snapshot-every "$SNAPSHOT_EVERY" \
        "${compact_args[@]}" >/dev/null
  else
    local hb=100 elec=1000
    [[ "$sys" == "etcd-tuned" ]] && hb=10 && elec=100
    local ic="n0=http://${IP_PREFIX}.10:2380,n1=http://${IP_PREFIX}.11:2380,n2=http://${IP_PREFIX}.12:2380"
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$ip" \
      --cpuset-cpus "${NODE_CPUS[$i]}" \
      "${mount_args[@]}" \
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
        --snapshot-count "$SNAPSHOT_EVERY" "${compact_args[@]}" --log-level error >/dev/null
  fi
}

start_pelago() {
  cleanup_all_bench_containers
  wipe_node_dirs "$DATA_DIR" 3
  for i in 0 1 2; do
    start_lan_node pelago "$i"
  done
  pelago_wait_ready 3
}

start_etcd() {
  local sys_tag="etcd"
  [[ "${1:-100}" == "10" ]] && sys_tag="etcd-tuned"
  cleanup_all_bench_containers
  wipe_node_dirs "$DATA_DIR" 3
  for i in 0 1 2; do
    start_lan_node "$sys_tag" "$i"
  done
  etcd_wait_ready 3
}

measure_lan_rto() {
  local sys="$1" t0 t1
  [[ "$STORAGE_PROFILE" == "disk" ]] || { echo "{}"; return 0; }
  t0="$(date +%s%3N)"
  docker kill plg-n0 >/dev/null 2>&1 || true
  docker rm -f plg-n0 >/dev/null 2>&1 || true
  start_lan_node "$sys" 0
  if wait_node_linearizable "http://$(replica_ip 0):2379"; then
    t1="$(date +%s%3N)"
    printf '{"rto_ms": %d}\n' $((t1 - t0))
  else
    printf '{"rto_ms": -1}\n'
  fi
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

  local with_rto=0
  if [[ "$inject_kind" == "rto" ]]; then
    with_rto=1
    inject_kind=""
  fi
  local line disk_json res_json rto_json="{}"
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
  res_json="$(sample_cluster_resources 3)"
  if [[ "$with_rto" == "1" ]]; then
    rto_json="$(measure_lan_rto "$sys")"
  fi

  line="$(cat "$line_file")"
  disk_json="$(disk_probe_summary "$probe_file")"
  python3 -c 'import json,sys; a=json.loads(sys.argv[1]); [a.update(json.loads(s)) for s in sys.argv[2:]]; print(json.dumps(a))' \
    "$line" "$disk_json" "$res_json" "$rto_json" | tee -a "$RESULTS_FILE"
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

  if has_scenario large; then
    for op in put range; do
      rto_tag=""
      [[ "$op" == "put" ]] && rto_tag="rto"
      for sys in "${non_fault_systems[@]}"; do
        echo "--> [rep $rep/$REPEATS][$sys] large ${op} (${LARGE_VAL_SIZE}B, prefill=${LARGE_PREFILL})"
        run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "$rto_tag" \
          --scenario "steady-large-$op" --mode steady --op "$op" --clients "$CLIENTS" \
          --val-size "$LARGE_VAL_SIZE" --key-space "$LARGE_PREFILL" --prefill-keys "$LARGE_PREFILL" --req-timeout 15s
      done
    done
  fi

  if has_scenario watch; then
    for sys in "${non_fault_systems[@]}"; do
      echo "--> [rep $rep/$REPEATS][$sys] watch-fanout (${WATCHERS} streams @ ${WATCH_RATE}/s)"
      run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "" \
        --scenario "watch-fanout" --mode open --op watch-fanout --watchers "$WATCHERS" --rate "$WATCH_RATE" --req-timeout 10s
    done
  fi

  if has_scenario lease; then
    for sys in "${non_fault_systems[@]}"; do
      echo "--> [rep $rep/$REPEATS][$sys] lease-churn (${LEASE_TTL}s TTL @ ${LEASE_RATE}/s)"
      run_point "$sys" "$rep" "$DURATION_S" "$eps_all" "" "" \
        --scenario "lease-churn" --mode open --op lease-churn --lease-ttl "$LEASE_TTL" --rate "$LEASE_RATE" --req-timeout 8s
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

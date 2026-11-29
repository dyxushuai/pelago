#!/usr/bin/env bash
# Reproducible 5-region emulated WAN benchmark (tc netem) comparing pelagod vs etcd v3.7.2 & etcd-tuned.
#
# Usage:
#   bench/run-wan.sh [--smoke] [scenario...]
#     scenarios: calm calm-best crash partition slow jitter large-wan (default: all)
# Environment overrides:
#   SYSTEMS="pelago etcd etcd-tuned"   STORAGE_PROFILE=disk|tmpfs   REPEATS=5 (smoke: 1)
#   RATE=1000   CONNS=4   VAL_SIZE=17   SNAPSHOT_EVERY=10000   AUTO_COMPACT=10s
#   LARGE_WAN_RATE=500 (smoke: 400)   SLOW_MS=100   JITTER_MS=50   LOSS=1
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
    calm | calm-best | crash | partition | slow | jitter | large-wan) SCENARIOS+=("$arg") ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done
[[ ${#SCENARIOS[@]} -gt 0 ]] || SCENARIOS=(calm calm-best crash partition slow jitter large-wan)

ensure_heavy_lock "$0" "$@"

REGIONS=(us-east us-west eu-west ap-ne sa-east)
REPLICA_CPUS=("0-1" "2-3" "4-5" "6-7" "8-9")
GEN_CPUS="${GEN_CPUS:-10-15}"
PROBE_CPUS="${PROBE_CPUS:-$GEN_CPUS}"

# Symmetric 5-region RTT matrix in ms (matching quepaxa wan_leaders).
rtt_of() {
  case "$1:$2" in
    0:1|1:0) echo 70 ;;  0:2|2:0) echo 80 ;;  0:3|3:0) echo 180 ;; 0:4|4:0) echo 120 ;;
    1:2|2:1) echo 140 ;; 1:3|3:1) echo 110 ;; 1:4|4:1) echo 170 ;;
    2:3|3:2) echo 230 ;; 2:4|4:2) echo 190 ;;
    3:4|4:3) echo 300 ;;
    *) echo 0 ;;
  esac
}

EVAL_ROOT="${PELAGO_EVAL_DIR:-$HOME/.local/share/pelago-eval}"
DATA_DIR="$EVAL_ROOT/data"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OUT_DIR:-$EVAL_ROOT/wan-${STORAGE_PROFILE}-$STAMP}"

read -r -a SYSTEMS <<< "${SYSTEMS:-pelago etcd etcd-tuned}"
REPEATS="${REPEATS:-$([[ "$SMOKE" == "1" ]] && echo 1 || echo 5)}"
RATE="${RATE:-1000}"
CONNS="${CONNS:-4}"
VAL_SIZE="${VAL_SIZE:-17}"
KEY_SPACE="${KEY_SPACE:-1024}"
SNAPSHOT_EVERY="${SNAPSHOT_EVERY:-10000}"
SLOW_MS="${SLOW_MS:-100}"
JITTER_MS="${JITTER_MS:-50}"
LOSS="${LOSS:-1}"

if [[ "$SMOKE" == "1" ]]; then
  DURATION_S="${DURATION_S:-8}"
  WARMUP_S="${WARMUP_S:-2}"
  FAULT_S="${FAULT_S:-3}"
  HEAL_S="${HEAL_S:-6}"
  AUTO_COMPACT="${AUTO_COMPACT:-0}"
  LARGE_WAN_RATE="${LARGE_WAN_RATE:-400}"
else
  DURATION_S="${DURATION_S:-40}"
  WARMUP_S="${WARMUP_S:-3}"
  FAULT_S="${FAULT_S:-10}"
  HEAL_S="${HEAL_S:-25}"
  AUTO_COMPACT="${AUTO_COMPACT:-10s}"
  LARGE_WAN_RATE="${LARGE_WAN_RATE:-500}"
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

EXTRA_ENV="regions: ${REGIONS[*]} | storage: $STORAGE_PROFILE | far: ap-ne(3), best: us-east(0) | repeats: $REPEATS | rate: $RATE/s | conns: $CONNS | val_size: $VAL_SIZE | warmup: ${WARMUP_S}s | duration: ${DURATION_S}s | snapshot_every: $SNAPSHOT_EVERY | auto_compact: $AUTO_COMPACT"
describe_host "$ROOT" "$DATA_DIR" "$FS_TYPE" "$OUT_DIR/env.txt" "$EXTRA_ENV"

netem_cmd() {
  local op="$1" src="$2" dst="$3" extra_ms="${4:-0}" extra_args="${5:-}"
  local c=$((10 + dst))
  local ms=$(( $(rtt_of "$src" "$dst") / 2 + extra_ms ))
  echo "tc qdisc $op dev eth0 parent 1:$c handle $c: netem delay ${ms}ms ${extra_args} rate 10gbit limit 100000"
}

apply_wan_shaping() {
  local i j cmd
  for i in 0 1 2 3 4; do
    ensure_sidecar "$i"
    cmd="tc qdisc del dev eth0 root 2>/dev/null || true; tc qdisc add dev eth0 root handle 1: htb default 1; tc class add dev eth0 parent 1: classid 1:1 htb rate 10gbit;"
    for j in 0 1 2 3 4; do
      [[ "$i" == "$j" ]] && continue
      local c=$((10 + j))
      cmd+=" tc class add dev eth0 parent 1: classid 1:$c htb rate 10gbit;"
      cmd+=" $(netem_cmd add "$i" "$j");"
      cmd+=" tc filter add dev eth0 parent 1: protocol ip u32 match ip dst $(replica_ip "$j")/32 flowid 1:$c;"
    done
    start_sidecar "$i" "$cmd"
  done
  # Sanity-check replica link RTTs and local generator->replica RTT (< 2 ms).
  local actual expected diff
  for i in 0 1 2 3 4; do
    for j in 0 1 2 3 4; do
      [[ "$i" -ge "$j" ]] && continue
      expected="$(rtt_of "$i" "$j")"
      actual="$(start_sidecar "$i" "ping -c 1 -W 2 $(replica_ip "$j") | sed -n 's/.*time=\([0-9.]*\).*/\1/p'")"
      diff="$(awk -v a="$actual" -v e="$expected" 'BEGIN { d = a - e; if (d < 0) d = -d; print (d > 8 && d > e * 0.15) ? 1 : 0 }')"
      if [[ "$diff" == "1" ]]; then
        echo "ERROR: netem RTT mismatch ${REGIONS[$i]}->${REGIONS[$j]}: got ${actual}ms, expected ${expected}ms" >&2
        exit 1
      fi
    done
  done
}

start_wan_cluster() {
  local sys="$1" pinned="$2"
  cleanup_all_bench_containers
  wipe_node_dirs "$DATA_DIR" 5
  local order="3,0,1,2,4"
  [[ "$pinned" == "0" ]] && order="0,1,2,4,3"

  local -a compact_args=()
  if [[ -n "$AUTO_COMPACT" && "$AUTO_COMPACT" != "0" ]]; then
    compact_args=(--auto-compaction-mode periodic --auto-compaction-retention "$AUTO_COMPACT")
  fi

  if [[ "$sys" == "pelago" ]]; then
    local peers="" curls="" i
    for i in 0 1 2 3 4; do
      peers+="${peers:+,}$i=$(replica_ip "$i"):2380"
      curls+="${curls:+,}$i=http://$(replica_ip "$i"):2379"
    done
    for i in 0 1 2 3 4; do
      local -a mount_args
      if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
        mount_args=(--tmpfs "/data:rw,noexec,nosuid,size=4g")
      else
        mount_args=(-v "$DATA_DIR/n$i:/data")
      fi
      docker run -d --rm \
        --name "plg-n$i" --network "$NET_NAME" --ip "$(replica_ip "$i")" \
        --cpuset-cpus "${REPLICA_CPUS[$i]}" "${mount_args[@]}" "$PLG_IMAGE" \
        pelagod --id "$i" --cluster "plg-wan-bench" \
          --listen-client 0.0.0.0:2379 --listen-peer 0.0.0.0:2380 \
          --peers "$peers" --client-urls "$curls" --data-dir /data \
          --retransmit-ms 400 --hedge-max-ms 3000 --leader-order "$order" \
          --snapshot-every "$SNAPSHOT_EVERY" "${compact_args[@]}" >/dev/null
    done
    apply_wan_shaping
    pelago_wait_ready 5
  else
    local hb=100 elec=1000
    [[ "$sys" == "etcd-tuned" ]] && hb=300 && elec=3000
    local ic="" i
    for i in 0 1 2 3 4; do ic+="${ic:+,}n$i=http://$(replica_ip "$i"):2380"; done
    for i in 0 1 2 3 4; do
      local ip
      ip="$(replica_ip "$i")"
      local -a mount_args
      if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
        mount_args=(--tmpfs "/data:rw,noexec,nosuid,size=4g")
      else
        mount_args=(-v "$DATA_DIR/n$i:/data")
      fi
      docker run -d --rm \
        --name "plg-n$i" --network "$NET_NAME" --ip "$ip" \
        --cpuset-cpus "${REPLICA_CPUS[$i]}" "${mount_args[@]}" "$ETCD_IMAGE" \
        /usr/local/bin/etcd --name "n$i" --data-dir /data \
          --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls "http://${ip}:2379" \
          --listen-peer-urls http://0.0.0.0:2380 --initial-advertise-peer-urls "http://${ip}:2380" \
          --initial-cluster "$ic" --initial-cluster-token plg-etcd-wan --initial-cluster-state new \
          --quota-backend-bytes 4294967296 \
          --heartbeat-interval "$hb" --election-timeout "$elec" \
          --snapshot-count "$SNAPSHOT_EVERY" "${compact_args[@]}" --log-level error >/dev/null
    done
    apply_wan_shaping
    etcd_wait_ready 5
    etcd_move_leader 5 "$pinned"
  fi
}

RESULTS_FILE="$OUT_DIR/results.jsonl"
: > "$RESULTS_FILE"

run_wan_case() {
  local sys="$1" scen="$2" rep="$3"
  local pinned=3
  [[ "$scen" == "calm-best" || "$scen" == "large-wan" ]] && pinned=0
  start_wan_cluster "$sys" "$pinned"

  local t0_ms
  t0_ms=$(($(date +%s%3N) + 4000))
  local probe_start_ms=$((t0_ms + WARMUP_S * 1000))
  local probe_file="$OUT_DIR/disk-${sys}-${scen}-r${rep}.txt"
  probe_disk_window "$DATA_DIR" "$PROBE_CPUS" "$probe_start_ms" "$DURATION_S" "$probe_file" &
  local probe_pid=$!

  local rate_use="$RATE" val_sz="$VAL_SIZE"
  if [[ "$scen" == "large-wan" ]]; then
    rate_use="$LARGE_WAN_RATE"
    val_sz=4096
  fi
  local per_region=$((rate_use / 5))
  local pids=() i fault_flag=()
  [[ "$scen" != "calm" && "$scen" != "calm-best" && "$scen" != "large-wan" ]] && fault_flag=(--fault-at "${FAULT_S}s")

  for i in 0 1 2 3 4; do
    docker run --rm --name "plg-g$i" --network "$NET_NAME" --ip "$(gen_ip "$i")" --cpuset-cpus "$GEN_CPUS" "$PLG_IMAGE" \
      plg-bench \
        --system "$sys" --scenario "$scen" --region "${REGIONS[$i]}" --repeat "$rep" \
        --endpoints "$(replica_ip "$i"):2379" --mode open --op put --rate "$per_region" \
        --conns "$CONNS" --val-size "$val_sz" --key-space "$KEY_SPACE" \
        --warmup "${WARMUP_S}s" --duration "${DURATION_S}s" --start-at-ms "$t0_ms" \
        --req-timeout 15s --seed $((rep * 10 + i + 1)) "${fault_flag[@]}" > "$OUT_DIR/r-${sys}-${scen}-r${rep}-${i}.json" &
    pids+=($!)
  done

  if [[ "$scen" != "calm" && "$scen" != "calm-best" && "$scen" != "large-wan" ]]; then
    sleep_until_ms $((probe_start_ms + FAULT_S * 1000))
    case "$scen" in
      crash) docker kill "plg-n$pinned" >/dev/null ;;
      partition) start_sidecar "$pinned" "iptables -A INPUT -s ${IP_PREFIX}.0/24 -j DROP && iptables -A OUTPUT -d ${IP_PREFIX}.0/24 -j DROP" ;;
      slow)
        local cmd="" j
        for j in 0 1 2 3 4; do
          [[ "$j" == "$pinned" ]] && continue
          cmd+="$(netem_cmd change "$pinned" "$j" "$SLOW_MS"); "
        done
        start_sidecar "$pinned" "$cmd" ;;
      jitter)
        local cmd="" j
        for j in 0 1 2 3 4; do
          [[ "$j" == "$pinned" ]] && continue
          cmd+="$(netem_cmd change "$pinned" "$j" 0 "${JITTER_MS}ms distribution normal loss ${LOSS}%"); "
        done
        start_sidecar "$pinned" "$cmd" ;;
    esac
    sleep_until_ms $((probe_start_ms + HEAL_S * 1000))
    case "$scen" in
      partition) start_sidecar "$pinned" "iptables -F" || true ;;
      slow | jitter)
        local cmd="" j
        for j in 0 1 2 3 4; do
          [[ "$j" == "$pinned" ]] && continue
          cmd+="$(netem_cmd change "$pinned" "$j"); "
        done
        start_sidecar "$pinned" "$cmd" || true ;;
    esac
  fi

  for pid in "${pids[@]}"; do wait "$pid"; done
  wait "$probe_pid" || true

  local disk_json res_json
  disk_json="$(disk_probe_summary "$probe_file")"
  res_json="$(sample_cluster_resources 5)"
  for i in 0 1 2 3 4; do
    local line
    line="$(cat "$OUT_DIR/r-${sys}-${scen}-r${rep}-${i}.json")"
    python3 -c 'import json,sys; a=json.loads(sys.argv[1]); [a.update(json.loads(s)) for s in sys.argv[2:]]; print(json.dumps(a))' \
      "$line" "$disk_json" "$res_json" | tee -a "$RESULTS_FILE"
  done
}

for rep in $(seq 1 "$REPEATS"); do
  for scen in "${SCENARIOS[@]}"; do
    for sys in "${SYSTEMS[@]}"; do
      echo "--> [rep $rep/$REPEATS][$sys] WAN $scen"
      run_wan_case "$sys" "$scen" "$rep"
    done
  done
done

"$HERE/summarize-wan.sh" "$OUT_DIR" | tee "$OUT_DIR/summary.md"
echo ""
echo "WAN results saved to $OUT_DIR"

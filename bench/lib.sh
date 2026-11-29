#!/usr/bin/env bash
# Shared benchmark helpers for pelago LAN and WAN evaluations.
set -euo pipefail

PLG_IMAGE="plg-bench:local"
ETCD_IMAGE="gcr.io/etcd-development/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3"
NET_NAME="plg-bench"
SUBNET="172.31.251.0/24"
IP_PREFIX="172.31.251"
DISK_SLOW_MS="${DISK_SLOW_MS:-6}"
STORAGE_PROFILE="${STORAGE_PROFILE:-disk}"

replica_ip() { echo "${IP_PREFIX}.$((10 + $1))"; }
gen_ip() { echo "${IP_PREFIX}.$((20 + $1))"; }

ensure_heavy_lock() {
  local script="$1"
  shift
  if [[ "${PLG_HEAVY_LOCKED:-0}" != "1" ]]; then
    export PLG_HEAVY_LOCKED=1
    if [[ -n "${HEAVY_LOCK_SCRIPT:-}" && -x "${HEAVY_LOCK_SCRIPT}" ]]; then
      exec "$HEAVY_LOCK_SCRIPT" "$script" "$@"
    fi
    local lock_file="${PELAGO_BENCH_LOCK:-${XDG_RUNTIME_DIR:-/tmp}/pelago-bench.lock}"
    mkdir -p "$(dirname "$lock_file")"
    exec flock "$lock_file" "$script" "$@"
  fi
}

cleanup_all_bench_containers() {
  local i
  for i in 0 1 2 3 4; do
    docker rm -f "plg-n$i" "plg-side$i" "plg-g$i" >/dev/null 2>&1 || true
  done
  docker rm -f plg-gen plg-disk-probe >/dev/null 2>&1 || true
}

ensure_network() {
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
  docker network create --subnet "$SUBNET" "$NET_NAME" >/dev/null
}

wipe_node_dirs() {
  local data_dir="$1" n="$2" i dirs=""
  [[ "$STORAGE_PROFILE" == "tmpfs" ]] && return 0
  for i in $(seq 0 $((n - 1))); do
    dirs+=" /d/n$i"
  done
  docker run --rm -v "$data_dir:/d" "$PLG_IMAGE" sh -c "rm -rf$dirs && mkdir -p$dirs"
}

check_host_disk() {
  local data_dir="$1"
  if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
    echo "tmpfs"
    return 0
  fi
  if [[ "$STORAGE_PROFILE" != "disk" ]]; then
    echo "ERROR: STORAGE_PROFILE must be 'disk' or 'tmpfs' (got '$STORAGE_PROFILE')" >&2
    exit 2
  fi
  mkdir -p "$data_dir"
  local fs_type
  fs_type="$(df -T "$data_dir" | awk 'NR==2 {print $2}')"
  if [[ "$fs_type" == "tmpfs" ]]; then
    echo "ERROR: $data_dir is on tmpfs; use STORAGE_PROFILE=tmpfs or point PELAGO_EVAL_DIR to ext4" >&2
    exit 1
  fi
  echo "$fs_type"
}

describe_host() {
  local root="$1" data_dir="$2" fs_type="$3" out_file="$4" extra="$5"
  local fsync_us="0 (tmpfs)"
  if [[ "$STORAGE_PROFILE" == "disk" ]]; then
    fsync_us="$(docker run --rm -v "$data_dir:/d" "$PLG_IMAGE" sh -c \
      'start=$(date +%s%N); for i in $(seq 200); do dd if=/dev/zero of=/d/fsync bs=512 count=1 oflag=append conv=notrunc,fsync 2>/dev/null; done; rm -f /d/fsync; echo $(( ($(date +%s%N) - start) / 200000 ))')"
  fi
  {
    echo "date: $(date -u +%FT%TZ)"
    echo "pelago_commit: $(git -C "$root" rev-parse HEAD)$(git -C "$root" diff --quiet HEAD || echo ' (dirty)')"
    echo "kernel: $(uname -sr)"
    echo "cpu: $(nproc) x $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
    echo "load: $(cut -d' ' -f1-3 /proc/loadavg)"
    echo "docker: $(docker version --format '{{.Server.Version}}')"
    echo "plg_image: $(docker image inspect --format '{{.Id}}' "$PLG_IMAGE")"
    echo "etcd_image: $ETCD_IMAGE"
    echo "storage_profile: $STORAGE_PROFILE"
    echo "data_dir: $data_dir ($fs_type)"
    echo "fsync_512b_us: $fsync_us (mean of 200)"
    echo "$extra"
  } | tee "$out_file"
}

sleep_until_ms() {
  local target_ms="$1"
  while :; do
    local now_ms
    now_ms="$(date +%s%3N)"
    ((now_ms >= target_ms)) && return 0
    local diff_ms=$((target_ms - now_ms))
    awk "BEGIN { printf \"%.3f\", ($diff_ms > 2000 ? $diff_ms - 500 : $diff_ms) / 1000 }" | xargs sleep
  done
}

# Measures one 512-byte O_SYNC append/sec on the host data disk during the measurement window.
probe_disk_window() {
  local data_dir="$1" probe_cpus="$2" start_ms="$3" dur_s="$4" out_file="$5"
  if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
    : > "$out_file"
    return 0
  fi
  docker run --rm --name plg-disk-probe --cpuset-cpus "$probe_cpus" -v "$data_dir:/d" "$PLG_IMAGE" sh -c \
    't0=$1; n=$2; k=0
     while [ "$k" -lt "$n" ]; do
       due=$((t0 + k * 1000))
       while :; do
         now=$(date +%s%3N)
         [ "$now" -ge "$due" ] && break
         ms=$((due - now))
         [ "$ms" -gt 100 ] && sleep 0.05 || sleep 0.005
       done
       s=$(date +%s%N)
       dd if=/dev/zero of=/d/.probe bs=512 count=1 oflag=append conv=notrunc,fsync 2>/dev/null
       e=$(date +%s%N)
       us=$(((e - s) / 1000))
       echo "$k $us"
       k=$(((e / 1000000 - t0) / 1000 + 1))
     done
     rm -f /d/.probe' _ "$start_ms" "$dur_s" > "$out_file"
}

disk_probe_summary() {
  local probe_file="$1"
  if [[ "$STORAGE_PROFILE" == "tmpfs" ]]; then
    printf '{"storage_profile": "tmpfs", "disk_p50_ms": 0.0, "disk_max_ms": 0.0, "disk_regime": "tmpfs"}\n'
    return 0
  fi
  python3 - "$probe_file" "$DISK_SLOW_MS" <<'PY'
import json, math, sys
path, slow_ms = sys.argv[1], float(sys.argv[2])
vals = []
with open(path) as f:
    for line in f:
        parts = line.split()
        if len(parts) == 2:
            vals.append(int(parts[1]))
if not vals:
    print(json.dumps({"storage_profile": "disk", "disk_p50_ms": 0.0, "disk_max_ms": 0.0, "disk_regime": "unknown"}))
    sys.exit(0)
vals.sort()
p50 = vals[max(0, math.ceil(0.5 * len(vals)) - 1)] / 1000.0
mx = vals[-1] / 1000.0
regime = "slow" if p50 >= slow_ms else "fast"
print(json.dumps({"storage_profile": "disk", "disk_p50_ms": round(p50, 2), "disk_max_ms": round(mx, 2), "disk_regime": regime}))
PY
}

sample_cluster_resources() {
  local n="$1" data_dir="${2:-$DATA_DIR}" names=() i raw_mem raw_disk=-1
  for i in $(seq 0 $((n - 1))); do
    if [[ "$(docker inspect -f '{{.State.Running}}' "plg-n$i" 2>/dev/null || true)" == "true" ]]; then
      names+=("plg-n$i")
    fi
  done
  if [[ "$STORAGE_PROFILE" == "disk" && -d "$data_dir" ]]; then
    raw_disk="$(docker run --rm -v "$data_dir:/d" "$PLG_IMAGE" sh -c \
      'du -sb /d/n* 2>/dev/null | awk "{s+=\$1} END{print s+0}"' 2>/dev/null || echo 0)"
    [[ "$raw_disk" =~ ^[0-9]+$ ]] || raw_disk=0
  fi
  raw_mem=""
  if [[ ${#names[@]} -gt 0 ]]; then
    raw_mem="$(docker stats --no-stream --format '{{.MemUsage}}' "${names[@]}" 2>/dev/null || true)"
  fi
  python3 - "$raw_mem" "$raw_disk" <<'PY'
import json, re, sys
raw_mem, disk_bytes = sys.argv[1], int(sys.argv[2])
mibs = []
for line in raw_mem.splitlines():
    used = line.split("/")[0].strip()
    m = re.match(r"([0-9.]+)\s*([KMG]?i?B)", used, re.I)
    if not m:
        continue
    val, unit = float(m.group(1)), m.group(2).lower()
    if unit.startswith("g"):
        mibs.append(val * 1024.0)
    elif unit.startswith("m"):
        mibs.append(val)
    elif unit.startswith("k"):
        mibs.append(val / 1024.0)
    else:
        mibs.append(val / (1024.0 * 1024.0))
print(json.dumps({
    "rss_mib_max": round(max(mibs), 1) if mibs else 0.0,
    "rss_mib_sum": round(sum(mibs), 1) if mibs else 0.0,
    "disk_bytes_sum": disk_bytes,
}))
PY
}

wait_node_linearizable() {
  local ep="$1"
  docker run --rm --network "$NET_NAME" "$PLG_IMAGE" sh -c \
    'ep="$1"; i=0; while [ "$i" -lt 600 ]; do pelagoctl --endpoint "$ep" get /bench/ready >/dev/null 2>&1 && exit 0; sleep 0.05; i=$((i + 1)); done; exit 1' _ "$ep"
}

pelago_wait_ready() {
  local n="$1" cmd="" i
  for i in $(seq 0 $((n - 1))); do
    cmd+="${cmd:+ && }pelagoctl --endpoint http://$(replica_ip "$i"):2379 status >/dev/null 2>&1"
  done
  cmd="pelagoctl --endpoint http://$(replica_ip 0):2379 put /bench/ready ok >/dev/null 2>&1 && $cmd"
  for _ in $(seq 80); do
    if docker run --rm --network "$NET_NAME" "$PLG_IMAGE" sh -c "$cmd"; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: pelago cluster failed to become ready" >&2
  docker logs plg-n0 >&2 || true
  return 1
}

etcd_wait_ready() {
  local n="$1" cmd="" i
  for i in $(seq 0 $((n - 1))); do
    cmd+="${cmd:+ && }pelagoctl --endpoint http://$(replica_ip "$i"):2379 status >/dev/null 2>&1"
  done
  cmd="pelagoctl --endpoint http://$(replica_ip 0):2379 put /bench/ready ok >/dev/null 2>&1 && $cmd"
  for _ in $(seq 80); do
    if docker run --rm --network "$NET_NAME" "$PLG_IMAGE" sh -c "$cmd"; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: etcd cluster failed to become ready" >&2
  docker logs plg-n0 >&2 || true
  return 1
}

etcd_leader_idx() {
  local n="$1" eps="" i raw
  for i in $(seq 0 $((n - 1))); do
    if [[ "$(docker inspect -f '{{.State.Running}}' "plg-n$i" 2>/dev/null || true)" == "true" ]]; then
      eps+="${eps:+,}$(replica_ip "$i"):2379"
    fi
  done
  for i in $(seq 0 $((n - 1))); do
    if [[ "$(docker inspect -f '{{.State.Running}}' "plg-n$i" 2>/dev/null || true)" == "true" ]]; then
      raw="$(docker exec "plg-n$i" etcdctl --endpoints="$eps" endpoint status -w json 2>/dev/null || true)"
      if [[ -n "$raw" ]]; then
        local ip
        ip="$(python3 -c '
import json, re, sys
for item in json.loads(sys.argv[1]):
    st = item.get("Status", {})
    hdr = st.get("header", {})
    if int(hdr.get("member_id", -1)) == int(st.get("leader", -2)):
        ep = re.sub(r"^https?://", "", item.get("Endpoint", ""))
        ep = re.sub(r":[0-9]+$", "", ep)
        print(ep)
        break
' "$raw" 2>/dev/null || true)"
        if [[ -n "$ip" ]]; then
          echo $(( ${ip##*.} - 10 ))
          return 0
        fi
      fi
    fi
  done
  return 1
}

etcd_move_leader() {
  local n="$1" target_idx="$2" eps="" i cur_idx raw mid
  for i in $(seq 0 $((n - 1))); do
    eps+="${eps:+,}$(replica_ip "$i"):2379"
  done
  raw="$(docker exec plg-n0 etcdctl --endpoints="$eps" endpoint status -w json 2>/dev/null)"
  mid="$(python3 -c '
import json, sys
target = sys.argv[1]
for item in json.loads(sys.argv[2]):
    if target in item.get("Endpoint", ""):
        print(format(int(item["Status"]["header"]["member_id"]), "x"))
        break
' "$(replica_ip "$target_idx"):2379" "$raw")"
  cur_idx="$(etcd_leader_idx "$n")"
  if [[ "$cur_idx" != "$target_idx" ]]; then
    docker exec "plg-n$cur_idx" etcdctl --endpoints="http://$(replica_ip "$cur_idx"):2379" move-leader "$mid" >/dev/null
    for _ in $(seq 40); do
      [[ "$(etcd_leader_idx "$n" || true)" == "$target_idx" ]] && return 0
      sleep 0.1
    done
    echo "ERROR: etcd move-leader to node $target_idx timed out" >&2
    return 1
  fi
}

start_sidecar() {
  local idx="$1" cmd="$2"
  docker exec "plg-side$idx" sh -c "$cmd"
}

ensure_sidecar() {
  local idx="$1"
  docker run -d --rm --name "plg-side$idx" --network "container:plg-n$idx" --cap-add NET_ADMIN "$PLG_IMAGE" sleep 3600 >/dev/null
}

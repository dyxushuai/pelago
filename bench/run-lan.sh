#!/usr/bin/env bash
# Reproducible 3-node LAN benchmark comparing pelagod vs etcd v3.7.2 on host ext4 fsync.
#
# Isolation guarantees:
# - Acquires the shared host heavy lock via quepaxa/scripts/heavy (/run/user/1000/quepaxa-heavy.lock).
# - Uses isolated container names (plg-n0..2, plg-gen) and subnet 172.31.251.0/24 (plg-bench).
# - Writes raw data & results outside git under ~/.local/share/pelago-eval/.
#
# Usage:
#   bench/run-lan.sh [--smoke]
# Environment overrides:
#   SYSTEMS="pelago etcd"  DURATION="10s"  WARMUP="2s"  CONNS=16  CLIENTS=64
#   VAL_SIZE=256  KEY_SPACE=1024  SNAPSHOT_EVERY=100000
#   LOAD_RATES="2000 5000 10000 20000"  MIXED_RATES="5000 15000 30000"
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
QUEPAXA_DIR="${QUEPAXA_DIR:-$(cd "$ROOT/../quepaxa" && pwd)}"
HEAVY_LOCK_SCRIPT="$QUEPAXA_DIR/scripts/heavy"

if [[ "${PLG_HEAVY_LOCKED:-0}" != "1" ]]; then
  if [[ ! -x "$HEAVY_LOCK_SCRIPT" ]]; then
    echo "ERROR: heavy lock script not found at $HEAVY_LOCK_SCRIPT" >&2
    exit 1
  fi
  export PLG_HEAVY_LOCKED=1
  exec "$HEAVY_LOCK_SCRIPT" "$0" "$@"
fi

SMOKE=0
for arg in "$@"; do
  case "$arg" in
    --smoke) SMOKE=1 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

PLG_IMAGE="plg-bench:local"
ETCD_IMAGE="gcr.io/etcd-development/etcd:v3.7.2@sha256:7c6c239825d00e3f6328a69caafd54be92063acf0c2ce78b8394699f52b75dc3"
NET_NAME="plg-bench"
SUBNET="172.31.251.0/24"
IP_PREFIX="172.31.251"
NODE_CPUS=("0-2" "3-5" "6-8")
GEN_CPUS="${GEN_CPUS:-9-12}"

EVAL_ROOT="${PELAGO_EVAL_DIR:-$HOME/.local/share/pelago-eval}"
DATA_DIR="$EVAL_ROOT/data"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OUT_DIR:-$EVAL_ROOT/lan-$STAMP}"

read -r -a SYSTEMS <<< "${SYSTEMS:-pelago etcd}"
CONNS="${CONNS:-16}"
CLIENTS="${CLIENTS:-64}"
VAL_SIZE="${VAL_SIZE:-256}"
KEY_SPACE="${KEY_SPACE:-1024}"
SNAPSHOT_EVERY="${SNAPSHOT_EVERY:-100000}"

if [[ "$SMOKE" == "1" ]]; then
  DURATION="${DURATION:-4s}"
  WARMUP="${WARMUP:-1s}"
  read -r -a LOAD_RATES <<< "${LOAD_RATES:-2000 5000}"
  read -r -a MIXED_RATES <<< "${MIXED_RATES:-5000 15000}"
else
  DURATION="${DURATION:-10s}"
  WARMUP="${WARMUP:-2s}"
  read -r -a LOAD_RATES <<< "${LOAD_RATES:-2000 5000 10000 20000 40000}"
  read -r -a MIXED_RATES <<< "${MIXED_RATES:-5000 15000 30000}"
fi

mkdir -p "$DATA_DIR" "$OUT_DIR"

FS_TYPE="$(df -T "$DATA_DIR" | awk 'NR==2 {print $2}')"
if [[ "$FS_TYPE" == "tmpfs" ]]; then
  echo "ERROR: $DATA_DIR is on tmpfs; host ext4 disk is required for fair fsync benchmarking" >&2
  exit 1
fi

stop_cluster() {
  docker rm -f plg-n0 plg-n1 plg-n2 plg-gen >/dev/null 2>&1 || true
}

cleanup() {
  stop_cluster
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> Building $PLG_IMAGE (using quepaxa at $QUEPAXA_DIR)"
docker build --build-context "quepaxa=$QUEPAXA_DIR" -f "$HERE/Dockerfile" -t "$PLG_IMAGE" "$ROOT"

docker network rm "$NET_NAME" >/dev/null 2>&1 || true
docker network create --subnet "$SUBNET" "$NET_NAME" >/dev/null

wipe_data() {
  docker run --rm -v "$DATA_DIR:/d" "$PLG_IMAGE" sh -c 'rm -rf /d/n0 /d/n1 /d/n2 && mkdir -p /d/n0 /d/n1 /d/n2'
}

describe_host() {
  local fsync_us
  fsync_us="$(docker run --rm -v "$DATA_DIR:/d" "$PLG_IMAGE" sh -c \
    'start=$(date +%s%N); for i in $(seq 200); do dd if=/dev/zero of=/d/fsync bs=512 count=1 oflag=append conv=notrunc,fsync 2>/dev/null; done; rm -f /d/fsync; echo $(( ($(date +%s%N) - start) / 200000 ))')"
  {
    echo "date: $(date -u +%FT%TZ)"
    echo "pelago_commit: $(git -C "$ROOT" rev-parse HEAD)$(git -C "$ROOT" diff --quiet HEAD || echo ' (dirty)')"
    echo "kernel: $(uname -sr)"
    echo "cpu: $(nproc) x $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
    echo "load: $(cut -d' ' -f1-3 /proc/loadavg)"
    echo "docker: $(docker version --format '{{.Server.Version}}')"
    echo "plg_image: $(docker image inspect --format '{{.Id}}' "$PLG_IMAGE")"
    echo "etcd_image: $ETCD_IMAGE"
    echo "data_dir: $DATA_DIR ($FS_TYPE)"
    echo "fsync_512b_us: $fsync_us (mean of 200)"
    echo "node_cpus: ${NODE_CPUS[*]} | gen_cpus: $GEN_CPUS"
    echo "conns: $CONNS | clients: $CLIENTS | val_size: $VAL_SIZE | key_space: $KEY_SPACE | warmup: $WARMUP | duration: $DURATION | snapshot_every: $SNAPSHOT_EVERY"
  } | tee "$OUT_DIR/env.txt"
}

start_pelago() {
  stop_cluster
  wipe_data
  local peers="0=${IP_PREFIX}.10:2380,1=${IP_PREFIX}.11:2380,2=${IP_PREFIX}.12:2380"
  local curls="0=http://${IP_PREFIX}.10:2379,1=http://${IP_PREFIX}.11:2379,2=http://${IP_PREFIX}.12:2379"
  for i in 0 1 2; do
    local ip="${IP_PREFIX}.$((10 + i))"
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$ip" \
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
        --data-dir "/data" \
        --snapshot-every "$SNAPSHOT_EVERY" >/dev/null
  done
  # Wait until all 3 nodes answer status and a quorum put succeeds.
  for _ in $(seq 60); do
    if docker run --rm --network "$NET_NAME" "$PLG_IMAGE" sh -c \
      "pelagoctl --endpoint http://${IP_PREFIX}.10:2379 put /bench/ready ok >/dev/null 2>&1 \
       && pelagoctl --endpoint http://${IP_PREFIX}.11:2379 status >/dev/null 2>&1 \
       && pelagoctl --endpoint http://${IP_PREFIX}.12:2379 status >/dev/null 2>&1"; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: pelago cluster failed to become ready" >&2
  docker logs plg-n0 >&2 || true
  exit 1
}

start_etcd() {
  stop_cluster
  wipe_data
  local ic="n0=http://${IP_PREFIX}.10:2380,n1=http://${IP_PREFIX}.11:2380,n2=http://${IP_PREFIX}.12:2380"
  for i in 0 1 2; do
    local ip="${IP_PREFIX}.$((10 + i))"
    docker run -d --rm \
      --name "plg-n$i" \
      --network "$NET_NAME" --ip "$ip" \
      --cpuset-cpus "${NODE_CPUS[$i]}" \
      -v "$DATA_DIR/n$i:/data" \
      "$ETCD_IMAGE" \
      /usr/local/bin/etcd \
        --name "n$i" \
        --data-dir /data \
        --listen-client-urls "http://0.0.0.0:2379" \
        --advertise-client-urls "http://${ip}:2379" \
        --listen-peer-urls "http://0.0.0.0:2380" \
        --initial-advertise-peer-urls "http://${ip}:2380" \
        --initial-cluster "$ic" \
        --initial-cluster-token "plg-etcd-bench" \
        --initial-cluster-state new \
        --quota-backend-bytes 4294967296 \
        --snapshot-count "$SNAPSHOT_EVERY" \
        --log-level error >/dev/null
  done
  for _ in $(seq 60); do
    if docker run --rm --network "$NET_NAME" "$PLG_IMAGE" sh -c \
      "pelagoctl --endpoint http://${IP_PREFIX}.10:2379 put /bench/ready ok >/dev/null 2>&1 \
       && pelagoctl --endpoint http://${IP_PREFIX}.11:2379 status >/dev/null 2>&1 \
       && pelagoctl --endpoint http://${IP_PREFIX}.12:2379 status >/dev/null 2>&1"; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: etcd cluster failed to become ready" >&2
  docker logs plg-n0 >&2 || true
  exit 1
}

ENDPOINTS="${IP_PREFIX}.10:2379,${IP_PREFIX}.11:2379,${IP_PREFIX}.12:2379"
RESULTS_FILE="$OUT_DIR/results.jsonl"
: > "$RESULTS_FILE"

run_loadgen() {
  docker run --rm \
    --name plg-gen \
    --network "$NET_NAME" \
    --cpuset-cpus "$GEN_CPUS" \
    "$PLG_IMAGE" \
    plg-bench \
      --endpoints "$ENDPOINTS" \
      --conns "$CONNS" \
      --val-size "$VAL_SIZE" \
      --key-space "$KEY_SPACE" \
      --warmup "$WARMUP" \
      --duration "$DURATION" \
      "$@" | tee -a "$RESULTS_FILE"
}

describe_host

for sys in "${SYSTEMS[@]}"; do
  echo ""
  echo "==================== SYSTEM: $sys ===================="

  # 1. Steady closed-loop: put, range, txn-put (fresh cluster for each scenario to avoid state carryover)
  for op in put range txn-put; do
    echo "--> [$sys] steady $op (conns=$CONNS clients=$CLIENTS)"
    if [[ "$sys" == "pelago" ]]; then start_pelago; else start_etcd; fi
    run_loadgen --system "$sys" --scenario "steady-$op" --mode steady --op "$op" --clients "$CLIENTS"
  done

  # 2. Open-loop mixed (80% linearizable range / 20% put)
  for r in "${MIXED_RATES[@]}"; do
    echo "--> [$sys] open mixed 80/20 @ ${r} ops/s"
    if [[ "$sys" == "pelago" ]]; then start_pelago; else start_etcd; fi
    run_loadgen --system "$sys" --scenario "mixed-80r20w" --mode open --op mixed --read-ratio 0.8 --rate "$r"
  done

  # 3. Open-loop put load curve
  for r in "${LOAD_RATES[@]}"; do
    echo "--> [$sys] open put @ ${r} ops/s"
    if [[ "$sys" == "pelago" ]]; then start_pelago; else start_etcd; fi
    run_loadgen --system "$sys" --scenario "load-put" --mode open --op put --rate "$r"
  done

  stop_cluster
done

echo ""
echo "==> Rendering summary to $OUT_DIR/summary.md"
"$HERE/summarize.sh" "$OUT_DIR" | tee "$OUT_DIR/summary.md"
echo "Done. Raw outputs: $OUT_DIR"

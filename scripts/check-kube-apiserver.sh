#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
# shellcheck source=scripts/lib.sh
source "$ROOT_DIR/scripts/lib.sh"

TARGET_DIR="$(resolve_target_dir "$ROOT_DIR")"

echo "==> cargo build --bin pelagod"
cargo build --bin pelagod

KUBE_BIN="${PELAGO_KUBE_APISERVER_BIN:-}"
if [[ -z "$KUBE_BIN" ]] && ! docker_available; then
  arch="$(host_arch)"
  case "$arch" in
    amd64) sha256="27dc1a8264ca3f0e73ce2ee767f46a4aca4197893763eb504cb0ab555ba1d05e" ;;
    arm64) sha256="03340c5556ad030ed7ab87209280b9cac0472e2cde37f4e346016973d45da446" ;;
  esac
  KUBE_BIN="$TARGET_DIR/tools/kube-apiserver-v1.32.2/kube-apiserver"
  echo "==> ensuring kube-apiserver v1.32.2 ($arch)"
  download_verified \
    "https://dl.k8s.io/release/v1.32.2/bin/linux/${arch}/kube-apiserver" \
    "$sha256" \
    "$KUBE_BIN"
  chmod +x "$KUBE_BIN"
fi

echo "==> running real Kubernetes kube-apiserver v1.32.2 validation against 3-node mTLS pelagod"
(
  cd "$ROOT_DIR/tests/kube-apiserver"
  PELAGO_RUN_KUBE_APISERVER=1 \
    PELAGOD_BIN="$TARGET_DIR/debug/pelagod" \
    PELAGO_KUBE_APISERVER_BIN="$KUBE_BIN" \
    go test -v -count=1 -timeout 120s ./...
)

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
# shellcheck source=scripts/lib.sh
source "$ROOT_DIR/scripts/lib.sh"

TARGET_DIR="$(resolve_target_dir "$ROOT_DIR")"

echo "==> cargo build --bin pelagod"
cargo build --bin pelagod

COREDNS_BIN="${PELAGO_COREDNS_BIN:-}"
if [[ -z "$COREDNS_BIN" ]] && ! docker_available; then
  arch="$(host_arch)"
  case "$arch" in
    amd64) sha256="c835bd5e9ba9a98df9631e5a3f0effc60f03ccb9c687c91ae2c85ebf7ab1fc34" ;;
    arm64) sha256="4946f3110fee46e53acfaef51ebc1a5a844b50411974fd652fa6935128f56271" ;;
  esac
  tool_dir="$TARGET_DIR/tools/coredns-v1.12.0"
  COREDNS_BIN="$tool_dir/coredns"
  if [[ ! -x "$COREDNS_BIN" ]]; then
    echo "==> downloading coredns v1.12.0 ($arch)"
    tgz="$tool_dir/coredns_1.12.0_linux_${arch}.tgz"
    download_verified \
      "https://github.com/coredns/coredns/releases/download/v1.12.0/coredns_1.12.0_linux_${arch}.tgz" \
      "$sha256" \
      "$tgz"
    tar -xzf "$tgz" -C "$tool_dir" coredns
    chmod +x "$COREDNS_BIN"
  fi
fi

echo "==> running real CoreDNS etcd-plugin integration test against 3-node pelagod"
(
  cd "$ROOT_DIR/tests/coredns"
  go mod tidy >/dev/null
  PELAGO_RUN_COREDNS=1 \
    PELAGOD_BIN="$TARGET_DIR/debug/pelagod" \
    PELAGO_COREDNS_BIN="$COREDNS_BIN" \
    go test -v -count=1 -timeout 90s ./...
)

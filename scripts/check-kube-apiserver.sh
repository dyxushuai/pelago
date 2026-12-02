#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"
if [[ "$TARGET_DIR" != /* ]]; then
  TARGET_DIR="$ROOT_DIR/$TARGET_DIR"
fi

echo "==> cargo build --bin pelagod"
cargo build --bin pelagod

echo "==> running real Kubernetes kube-apiserver v1.32.2 validation against 3-node mTLS pelagod"
(
  cd "$ROOT_DIR/tests/kube-apiserver"
  PELAGO_RUN_KUBE_APISERVER=1 \
    PELAGOD_BIN="$TARGET_DIR/debug/pelagod" \
    go test -v -count=1 -timeout 120s ./...
)

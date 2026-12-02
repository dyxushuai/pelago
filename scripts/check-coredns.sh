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

echo "==> running real CoreDNS etcd-plugin integration test against 3-node pelagod"
(
  cd "$ROOT_DIR/tests/coredns"
  go mod tidy >/dev/null
  PELAGO_RUN_COREDNS=1 \
    PELAGOD_BIN="$TARGET_DIR/debug/pelagod" \
    go test -v -count=1 -timeout 90s ./...
)

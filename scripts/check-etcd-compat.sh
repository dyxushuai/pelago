#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> cargo build --bin pelagod"
cargo build --bin pelagod

echo "==> go test -v -race ./tests/etcd-compat/..."
(
  cd "$ROOT_DIR/tests/etcd-compat"
  PELAGOD_BIN="$ROOT_DIR/target/debug/pelagod" go test -v -race -count=1 -timeout 120s ./...
)

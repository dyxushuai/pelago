#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> cargo build --bin pelagod --bin pelagoctl"
cargo build --bin pelagod --bin pelagoctl

TMP_TOOLS=""
cleanup() {
  if [[ -n "$TMP_TOOLS" && -d "$TMP_TOOLS" ]]; then
    rm -rf "$TMP_TOOLS"
  fi
}
trap cleanup EXIT

ETCDCTL_BIN="${PELAGO_ETCDCTL_BIN:-}"
if [[ -z "$ETCDCTL_BIN" ]]; then
  if command -v etcdctl >/dev/null 2>&1; then
    ETCDCTL_BIN="$(command -v etcdctl)"
  else
    TMP_TOOLS="$(mktemp -d)"
    echo "==> building upstream etcdctl v3.5.17 into temporary dir"
    (
      cd "$TMP_TOOLS"
      cat > go.mod <<'EOF'
module pelago-etcdctl-builder

go 1.22

require go.etcd.io/etcd/etcdctl/v3 v3.5.17
EOF
      printf 'package main\nimport (\n\t_ "go.etcd.io/etcd/etcdctl/v3/ctlv2"\n\t_ "go.etcd.io/etcd/etcdctl/v3/ctlv3"\n)\nfunc main() {}\n' > tools.go
      go mod tidy >/dev/null
      go build -o "$TMP_TOOLS/etcdctl" go.etcd.io/etcd/etcdctl/v3
    )
    ETCDCTL_BIN="$TMP_TOOLS/etcdctl"
  fi
fi

echo "==> go test -v -race ./tests/etcd-compat/..."
(
  cd "$ROOT_DIR/tests/etcd-compat"
  PELAGOD_BIN="$ROOT_DIR/target/debug/pelagod" \
    PELAGOCTL_BIN="$ROOT_DIR/target/debug/pelagoctl" \
    PELAGO_ETCDCTL_BIN="$ETCDCTL_BIN" \
    go test -v -race -count=1 -timeout 120s ./...
)

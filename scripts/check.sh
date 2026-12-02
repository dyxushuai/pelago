#!/usr/bin/env bash
set -euo pipefail

echo "==> cargo fmt --all --check"
cargo fmt --all --check

echo "==> cargo clippy --all-targets --all-features -- -D warnings"
cargo clippy --all-targets --all-features -- -D warnings

echo "==> tests"
if command -v cargo-nextest >/dev/null 2>&1; then
  cargo nextest run --workspace --no-fail-fast
else
  cargo test --workspace --no-fail-fast
fi

echo "==> shuttle tests (pelago-node)"
if command -v cargo-nextest >/dev/null 2>&1; then
  cargo nextest run -p pelago-node --features shuttle --no-fail-fast
else
  cargo test -p pelago-node --features shuttle --no-fail-fast
fi

echo "==> cargo doc --workspace --no-deps"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

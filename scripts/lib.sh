#!/usr/bin/env bash
# Shared helpers for compatibility verification scripts.

resolve_target_dir() {
  local root_dir=$1
  local target_dir="${CARGO_TARGET_DIR:-$root_dir/target}"
  if [[ "$target_dir" != /* ]]; then
    target_dir="$root_dir/$target_dir"
  fi
  printf '%s\n' "$target_dir"
}

host_arch() {
  case "$(uname -m)" in
    x86_64|amd64) printf 'amd64\n' ;;
    aarch64|arm64) printf 'arm64\n' ;;
    *)
      echo "error: unsupported architecture $(uname -m)" >&2
      return 1
      ;;
  esac
}

docker_available() {
  command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1
}

download_verified() {
  local url=$1
  local expected_sha256=$2
  local dest=$3
  local tmp="${dest}.part"

  mkdir -p "$(dirname "$dest")"
  if [[ -f "$dest" ]] && printf '%s  %s\n' "$expected_sha256" "$dest" | sha256sum -c --quiet - 2>/dev/null; then
    return 0
  fi

  rm -f "$tmp"
  curl -fsSL -o "$tmp" "$url"
  if ! printf '%s  %s\n' "$expected_sha256" "$tmp" | sha256sum -c --quiet -; then
    rm -f "$tmp"
    return 1
  fi
  mv "$tmp" "$dest"
}

#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
root=$(cd -- "$script_dir/../.." && pwd)

version=v1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
tools_dir=$root/target/tla
jar=$tools_dir/tla2tools-$version.jar

mkdir -p "$tools_dir"
if [[ ! -f "$jar" ]]; then
  curl -fsSL -o "$jar.part" \
    "https://github.com/tlaplus/tlaplus/releases/download/$version/tla2tools.jar"
  echo "$sha256  $jar.part" | sha256sum -c --quiet - || {
    rm -f "$jar.part"
    exit 1
  }
  mv "$jar.part" "$jar"
else
  echo "$sha256  $jar" | sha256sum -c --quiet -
fi

work_root=$(mktemp -d)
cleanup() {
  rm -rf "${work_root:?}"
}
trap cleanup EXIT

run_tlc() {
  local spec_dir=$1
  local timeout_secs=$2
  local workers=${TLA_WORKERS:-auto}
  local meta
  meta=$(mktemp -d "$work_root/meta.XXXXXX")

  cp "$jar" "$spec_dir/tla2tools.jar"
  local status=0
  if command -v java >/dev/null 2>&1; then
    (
      cd "$spec_dir"
      timeout "$timeout_secs" java -XX:+UseParallelGC \
        -cp tla2tools.jar tlc2.TLC -workers "$workers" -deadlock \
        -metadir "$meta" -config Persistence.cfg Persistence.tla
    ) || status=$?
  else
    docker run --rm -v "$spec_dir:/spec" -w /spec eclipse-temurin:21.0.4_7-jre \
      timeout "$timeout_secs" java -XX:+UseParallelGC \
      -cp tla2tools.jar tlc2.TLC -workers "$workers" -deadlock \
      -metadir /tmp/tlc -config Persistence.cfg Persistence.tla || status=$?
  fi
  rm -f "$spec_dir/tla2tools.jar"
  return "$status"
}

echo "==> Running TLC on clean Persistence.tla"
clean_dir=$work_root/clean
mkdir -p "$clean_dir"
cp "$script_dir/Persistence.tla" "$script_dir/Persistence.cfg" "$clean_dir/"
run_tlc "$clean_dir" "${TLA_TIMEOUT:-180}"

echo "==> Verifying seeded bug patches fail TLC invariants"
shopt -s nullglob
patches=("$script_dir"/bugs/*.patch)
if [[ ${#patches[@]} -eq 0 ]]; then
  echo "error: no seeded bug patches found under $script_dir/bugs/" >&2
  exit 1
fi

for patch_file in "${patches[@]}"; do
  name=$(basename "$patch_file")
  bug_dir="$work_root/$name"
  mkdir -p "$bug_dir"
  cp "$script_dir/Persistence.tla" "$script_dir/Persistence.cfg" "$bug_dir/"
  (cd "$bug_dir" && patch -s -p0 < "$patch_file")

  echo "--> Checking bug patch: $name"
  bug_out="$work_root/$name.log"
  status=0
  run_tlc "$bug_dir" "${TLA_BUG_TIMEOUT:-60}" >"$bug_out" 2>&1 || status=$?
  if [[ "$status" -ne 12 ]]; then
    cat "$bug_out" >&2
    echo "error: $name exited with $status (expected 12: invariant violation)" >&2
    exit 1
  fi
  violation=$(grep -m1 '^Error: Invariant ' "$bug_out" || true)
  echo "    caught as expected (exit 12): ${violation:-invariant violated}"
done

echo "==> All TLA+ checks passed"

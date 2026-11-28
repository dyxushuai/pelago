# Builds pelagod, pelagoctl, and the plg-bench etcd v3 gRPC load generator into one container image.
# Build from pelago repo root:
#   docker build --build-context quepaxa=../quepaxa -f bench/Dockerfile -t plg-bench:local .

FROM rust:1.91-bookworm@sha256:c1e5f19e773b7878c3f7a805dd00a495e747acbdc76fb2337a4ebf0418896b33 AS rust
WORKDIR /work/pelago
COPY . .
COPY --from=quepaxa Cargo.toml /work/quepaxa/Cargo.toml
COPY --from=quepaxa README.md /work/quepaxa/README.md
COPY --from=quepaxa crates/quepaxa /work/quepaxa/crates/quepaxa
RUN sed -i 's|, "examples/kv-tokio"||' /work/quepaxa/Cargo.toml \
    && cargo build --release --locked --bin pelagod --bin pelagoctl

FROM golang:1.26.9-bookworm@sha256:d9c68c2c51161e12fd77e4c6320687c9cd86e1af1e3ad6e6cd63ff970641453c AS go
WORKDIR /loadgen
COPY bench/loadgen/ .
RUN CGO_ENABLED=0 go build -o /plg-bench .

FROM debian:bookworm-20261005-slim@sha256:7c7b2c966bc9ee8cedfeef67e0e279108992c77681fa595db4a9d65c06ccc587
RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 iptables iputils-ping \
    && rm -rf /var/lib/apt/lists/*
COPY --from=rust /work/pelago/target/release/pelagod /work/pelago/target/release/pelagoctl /usr/local/bin/
COPY --from=go /plg-bench /usr/local/bin/plg-bench

# Multi-stage runtime image for pelagod and pelagoctl.
FROM rust:1.91-bookworm@sha256:c1e5f19e773b7878c3f7a805dd00a495e747acbdc76fb2337a4ebf0418896b33 AS builder
WORKDIR /work/pelago
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --locked --bin pelagod --bin pelagoctl

FROM debian:bookworm-20261005-slim@sha256:7c7b2c966bc9ee8cedfeef67e0e279108992c77681fa595db4a9d65c06ccc587
COPY --from=builder /work/pelago/target/release/pelagod /work/pelago/target/release/pelagoctl /usr/local/bin/
EXPOSE 2379 2380
ENTRYPOINT ["pelagod"]

# Working on pelago

## Visibility & Isolation

- `pelago` is **private** until it matches or beats `etcd` in head-to-head benchmarks and
  passes verified integration with mainstream public service-registry / control-plane
  ecosystems (including Kubernetes `kube-apiserver`).
- `pelago` depends one-way on `quepaxa`. Never mention `pelago` anywhere inside the
  `quepaxa` repository, its commits, PRs, issues, or docs.

## Architecture Constraints

- `pelago-mvcc` is pure, synchronous, single-threaded, and deterministic: no wall-clock
  reads, no randomness, no disk or network I/O. Every replica applying the same committed
  command log must converge to bit-for-bit identical MVCC history, revisions, and leases.
- Lease expiration is committed through consensus as an epoch-fenced `LeaseExpire`
  command so clock skew across regions can never kill a renewed lease or diverge state.
- `pelago-proto` matches upstream etcd v3.7.2 wire definitions (package, service, message,
  field tags) so unmodified etcd v3 clients and `kube-apiserver` interoperate directly.
- Keep source files under ~500 lines; comments only for non-obvious invariants.

## Commands

```sh
scripts/check.sh            # fmt, clippy -D warnings, tests, doc check
```

## Conventions

- Conventional Commits, English, imperative, ≤72 characters; no attribution trailers.

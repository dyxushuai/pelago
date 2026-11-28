# Kubernetes & Ecosystem Validation

`pelago` is validated directly against unmodified upstream public ecosystem binaries:

1. **Kubernetes `v1.32.2` `kube-apiserver`** (`registry.k8s.io/kube-apiserver:v1.32.2`) backed by a live **3-node mTLS `pelagod` cluster** (`./scripts/check-kube-apiserver.sh`).
2. **CoreDNS `v1.12.0` `etcd` plugin** (`coredns/coredns:1.12.0`) backed by a live **3-node `pelagod` cluster** (`./scripts/check-coredns.sh`), verifying `A` / `SRV` / `TXT` SkyDNS lookups, live key deletion propagation, and continued resolution across a `SIGKILL` node failure.

## Reproducing

```sh
./scripts/check-kube-apiserver.sh
./scripts/check-coredns.sh
```

The harness (`tests/kube-apiserver/kube_apiserver_test.go`) generates a fresh ECDSA CA, mTLS certificates for `pelagod` (server + peer + client), API server TLS/client certificates, and an RSA ServiceAccount signing keypair, launches 3 `pelagod` nodes with mTLS enabled on both client gRPC and peer TCP links, boots `registry.k8s.io/kube-apiserver:v1.32.2` against all 3 `https://` endpoints, and runs real Kubernetes API operations over HTTPS.

## Verified Operations (`kube-apiserver v1.32.2`)

| Area | Verified Behavior |
|---|---|
| Cluster bootstrap & `/readyz` | All 31 `kube-apiserver` `/readyz?verbose` checks pass: `[+]etcd ok`, `[+]etcd-readiness ok`, `[+]informer-sync ok`, RBAC bootstrap roles (`ClusterRole`, `ClusterRoleBinding`, `Role`, `RoleBinding`), Priority & Fairness, API extensions / CRD informers, identity lease controller, API aggregator, OpenAPI/v3. |
| Transport security | Full client mTLS (`--etcd-cafile`, `--etcd-certfile`, `--etcd-keyfile`) and peer mTLS across all 3 `pelagod` nodes; clients without a valid CA-signed cert are rejected during TLS handshake. |
| Health endpoints | `pelagod --listen-health` serves HTTP `/health`, `/health?serializable=true`, `/livez`, and `/readyz` (`200 OK` when healthy with quorum; `503 Service Unavailable` when fenced or without quorum). |
| Object CRUD & CAS | `Namespace`, `ServiceAccount`, `ConfigMap`, `Secret`, `Pod`, `coordination.k8s.io/v1` `Lease`: Create, Get, Update, Merge Patch, Delete; stale `resourceVersion` updates cleanly return `409 Conflict` via etcd `KV.Txn` compare-and-swap. |
| Paginated `LIST` | `GET /api/v1/namespaces/.../configmaps?limit=2&continue=...` traverses all pages using `RangeRequest` `limit`, `more`, `count`, and `revision`. |
| `WATCH` & Bookmarks | `GET .../configmaps?watch=true&resourceVersion=...&allowWatchBookmarks=true` receives `ADDED` and `DELETED` events gap-free over `Watch` streams with `ProgressNotify`. |
| TTL Objects | `v1` `Event` creation (`--event-ttl=1h`) exercises etcd `LeaseGrant` + lease-attached `Put` + deterministic `LeaseExpire`. |
| Maintenance RPCs | `Maintenance.Status`, `Maintenance.Hash`, `Maintenance.HashKV`, `Maintenance.Defragment`, `Maintenance.Alarm` (`GET`/`ACTIVATE`/`DEACTIVATE`), and streaming `Maintenance.Snapshot` verified via Go `client/v3`. |
| Live Failover | Killing `pelagod` node 2 while `kube-apiserver` is serving leaves the surviving 2/3 quorum healthy; subsequent Kubernetes `ConfigMap` Create and Get requests succeed without interruption. |

## Known Remaining Gaps (Pre-GA / Open-Source Gate)

- **Dynamic cluster membership (`Cluster.MemberPromote`)**: Learners are not used in QuePaxa clusters (`MemberAdd` with `isLearner=true` and `MemberPromote` return `UNIMPLEMENTED`); voting `MemberAdd`, `MemberRemove`, and `MemberUpdate` are supported.
- **etcd `Auth` service**: Not implemented; production Kubernetes deployments rely on mTLS client certificates for etcd authentication, which is supported.
- **`Maintenance.MoveLeader`**: Not implemented (QuePaxa has leaderless / adaptive-leader consensus without Raft leader transfer).
- **Watch `fragment` splitting**: Large single-revision watch responses are sent unfragmented (up to `MAX_ENCODING_MSG_BYTES = 64 MiB`).
- **Snapshot format**: `Maintenance.Snapshot` streams `pelago`'s native CRC32-verified `PLGSNAP` v3 binary format rather than etcd's `bbolt` database file; `etcdutl snapshot restore` cannot inspect `PLGSNAP` files directly, and offline cluster seeding uses `pelagoctl snapshot-restore <file> --data-dir <dir> [--force]`.
- **Full upstream `k8s.io/apiserver/pkg/storage/etcd3` Go test suite**: Not yet wired into CI (the real `kube-apiserver` binary exercises `etcd3` storage end-to-end, while running the full upstream Go unit test package remains a follow-up).

# Pelago Architecture

## Functional Requirements & Design Matrix

Pelago separates safety-critical consensus and state-machine determinism from timing,
network transport, and client streaming so the design matrix stays lower-triangular
(acyclic):

| FR | Requirement | DP | Crate |
|---|---|---|---|
| FR1 | Linearizable replicated log without election timeouts | QuePaxa sans-IO `Replica` + persist-before-send WAL | `quepaxa`, `pelago-node` |
| FR2 | Deterministic MVCC history, Txn, Compaction, Leases | Pure synchronous `Store` with `(main, sub)` revisions and epoch-fenced `LeaseExpire` | `pelago-mvcc` |
| FR3 | Gap-free Watch catch-up + live streaming + `ProgressNotify` | `WatchHub` driven in commit order from `Store` revisions and events | `pelago-watch` |
| FR4 | Wire-compatible etcd v3 gRPC front end | Vendored etcd v3.7.2 `.proto` + `tonic` services | `pelago-proto`, `pelago-server` |
| FR5 | Distributed Lock & Election coordination | Client-side recipes over `KV` + `Txn` + `Lease` + `Watch` | `pelago-client` |
| FR6 | Non-blocking liveness for lease expiry across skewed clocks | Local `LeaseSchedule` proposes epoch-fenced `LeaseExpire` through consensus | `pelago-node` |

Safety (FR1–FR2) never reads a wall clock or timing parameter:
- `LeaseGrant` and `LeaseKeepAlive` bump a deterministic `epoch` per lease inside `Store`.
- Local timers track `(lease_id, epoch, local_deadline)` and propose `LeaseExpire { id, expected_epoch }`.
- `Store::apply` only expires a lease if `lease.epoch == expected_epoch`; any concurrent
  keep-alive that committed first makes stale expirations deterministic no-ops.

## Explicit State Machines

### Key Generation Lifecycle (`pelago-mvcc::key_index`)
- `Absent` -> `Put` -> `Live { create_rev, version: 1, mod_rev }`
- `Live` -> `Put` -> `Live { create_rev, version: v+1, mod_rev }`
- `Live` -> `Delete` / `LeaseRevoke` / `LeaseExpire` -> `Tombstone { mod_rev }` (closes generation)
- `Tombstone` -> `Put` -> new `Live { create_rev: new_rev, version: 1, mod_rev: new_rev }`
- `Compact(rev)` drops superseded entries `< rev` while preserving the latest entry `<= rev` for
  live keys and removing closed generations whose tombstone `< rev`.

### Watch Stream Lifecycle (`pelago-watch`)
- `Creating(start_rev)` -> if `key` is empty or `watch_id` is duplicate/negative -> `Rejected(watch_id = -1, created = true, canceled = true)`
- `Creating(start_rev)` -> emits `Created` -> if `start_rev > 0 && start_rev < compacted_rev` -> `Canceled(compact_rev)`
- `Creating(start_rev)` -> if `start_rev` in `[compacted_rev, current_rev]` -> replays historical events -> `Live(next_rev = current_rev + 1)`
- `Live` -> on commit at `rev >= next_rev` -> delivers filtered events, advances `next_rev = rev + 1`
- `Live` -> on peer snapshot install -> replays `[next_rev, snap.rev]` if `next_rev >= snap.compacted_rev`, else `Canceled(snap.compacted_rev)`
- `Live` -> on `Cancel`, slow-consumer eviction, channel closed, or compaction overtaking `next_rev` -> `Canceled`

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
- Each gRPC `Watch` stream owns an isolated `StreamId` namespace with zero-indexed auto-allocated
  `watch_id`s (`0, 1, 2, ...`), so distinct streams never collide on explicit or auto IDs.
- `Creating(start_rev)` -> if `key` is empty or `watch_id` is duplicate/negative within the stream -> `Rejected(watch_id = -1, created = true, canceled = true)`
- `Creating(start_rev)` -> emits `Created` -> if `start_rev > 0 && start_rev < compacted_rev` -> `Canceled(compact_rev)`
- `Creating(start_rev)` -> if `start_rev` in `[compacted_rev, current_rev]` -> replays historical events -> `Live(next_rev = current_rev + 1)`
- `Live` -> on commit at `rev >= next_rev` -> delivers filtered events, advances `next_rev = rev + 1`
- `Live` -> on peer snapshot install -> replays `[next_rev, snap.rev]` if `next_rev >= snap.compacted_rev`, else `Canceled(snap.compacted_rev)`
- `Live` -> on `Cancel` or compaction overtaking `next_rev` -> `Canceled`
- `Live` -> on slow-consumer eviction or replica fencing (`StorageFailed`) -> terminates the gRPC Watch stream with `codes.Unavailable` (`StreamError`) so clients like Go `client/v3` transparently reconnect and resume from their last processed revision (or surface `ErrCompacted` if compacted), never emitting `Canceled { compact_revision: 0 }`

### Replica Health & Fencing Lifecycle (`pelago-node`)
- `Healthy`: advertises strictly non-zero wire `member_id` (`id + 1`) and `leader_id`; serves linearizable reads/writes, watches, `HashKV`, and `MemberList(linearizable=true)`.
- `Healthy` -> on WAL persistence failure (`Input::StorageFailed`) -> `Fenced`: stops serving/installing peer traffic and snapshots, drops all in-flight writes/reads with `NodeError::Fenced` (`Unavailable`), terminates active Watch streams with `Unavailable`, rejects new writes/reads/watches/defragment/HashKV, reports `leader = 0` + error in `Maintenance.Status`, and raises `CORRUPT` in `Maintenance.Alarm`.
- `Fenced` -> operator restart with healthy storage -> `Healthy` (recovers from WAL + snapshot and catches up from quorum).

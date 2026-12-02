//! Strict Wing & Gong + MVCC revision-guided linearizability and serializable prefix checker.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use pelago_mvcc::{
    Command, DeleteRangeReq, DeleteRangeResp, Error as MvccError, KeyValue, PutReq, RangeReq,
    RangeResp, Reply, Store, TxnReq, TxnResp,
};

/// Client operation recorded for linearizability verification.
#[derive(Clone, Debug)]
pub(crate) enum KvOp {
    Put { key: Bytes, value: Bytes, lease: i64, prev_kv: bool },
    Range { req: RangeReq, serializable: bool },
    DeleteRange { key: Bytes, range_end: Bytes, prev_kv: bool },
    Txn(TxnReq),
    LeaseGrant { id: i64, ttl_secs: i64 },
    LeaseRevoke { id: i64 },
    LeaseKeepAlive { id: i64 },
    LeaseTtl { id: i64, include_keys: bool },
}

/// Observed outcome of a [`KvOp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum KvOutcome {
    Put { revision: i64, prev_kv: Option<KeyValue> },
    Range(RangeResp),
    DeleteRange(DeleteRangeResp),
    Txn(TxnResp),
    LeaseGrant { revision: i64, id: i64, ttl_secs: i64 },
    LeaseRevoke { revision: i64 },
    LeaseKeepAlive { revision: i64, ttl_secs: i64 },
    LeaseTtl { revision: i64, exists: bool, keys: Vec<Bytes> },
    MvccErr(MvccError),
    Indeterminate,
}

impl KvOutcome {
    fn revision(&self) -> Option<i64> {
        match self {
            Self::Put { revision, .. }
            | Self::LeaseGrant { revision, .. }
            | Self::LeaseRevoke { revision }
            | Self::LeaseKeepAlive { revision, .. }
            | Self::LeaseTtl { revision, .. } => Some(*revision),
            Self::Range(r) => Some(r.revision),
            Self::DeleteRange(r) => Some(r.revision),
            Self::Txn(r) => Some(r.revision),
            Self::MvccErr(_) | Self::Indeterminate => None,
        }
    }
}

/// Single invocation/response entry in a concurrent history.
#[derive(Clone, Debug)]
pub(crate) struct HistoryEntry {
    pub(crate) id: usize,
    pub(crate) node_id: u32,
    pub(crate) op: KvOp,
    pub(crate) invoke_ns: u64,
    pub(crate) ret_ns: u64,
    pub(crate) outcome: KvOutcome,
}

/// Linearizability checker configuration.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CheckerConfig {
    /// Permit deterministic background `LeaseExpire` steps after `last_renew + ttl`.
    pub(crate) allow_lease_expire: bool,
    /// Maximum DFS search steps before aborting with an error.
    pub(crate) max_steps: usize,
}

impl CheckerConfig {
    pub(crate) fn strict() -> Self {
        Self { allow_lease_expire: false, max_steps: 200_000 }
    }

    pub(crate) fn with_lease_expiry() -> Self {
        Self { allow_lease_expire: true, max_steps: 200_000 }
    }
}

/// Failure diagnostic returned when no valid linearization exists.
#[derive(Clone, Debug)]
pub(crate) struct LinearizabilityError {
    pub(crate) message: String,
}

impl std::fmt::Display for LinearizabilityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Checks both strict linearizability of all linearizable ops and prefix consistency + per-node
/// monotonicity of all `serializable` reads.
pub(crate) fn check_linearizability(
    history: &[HistoryEntry],
    cfg: CheckerConfig,
) -> Result<Store, LinearizabilityError> {
    let mut lin_ops = Vec::new();
    let mut ser_reads = Vec::new();
    for entry in history {
        match (&entry.op, &entry.outcome) {
            (KvOp::Range { req, serializable: true }, KvOutcome::Range(resp)) => {
                ser_reads.push((
                    entry.node_id,
                    entry.invoke_ns,
                    entry.ret_ns,
                    req.clone(),
                    resp.clone(),
                ));
            }
            (KvOp::Range { serializable: true, .. }, _) => {}
            (
                KvOp::Range { serializable: false, .. } | KvOp::LeaseTtl { .. },
                KvOutcome::Indeterminate,
            ) => {}
            _ => lin_ops.push(entry.clone()),
        }
    }

    // Check per-node monotonic revision on serializable reads.
    let mut by_node: HashMap<u32, Vec<(u64, u64, i64)>> = HashMap::new();
    for (node, inv, ret, _, resp) in &ser_reads {
        by_node.entry(*node).or_default().push((*inv, *ret, resp.revision));
    }
    for (node, intervals) in &by_node {
        for (i, &(_, ret_a, rev_a)) in intervals.iter().enumerate() {
            for &(inv_b, _, rev_b) in intervals.iter().skip(i + 1) {
                if ret_a < inv_b && rev_b < rev_a {
                    return Err(LinearizabilityError {
                        message: format!(
                            "serializable revision regressed on node {node}: {rev_a} -> {rev_b}"
                        ),
                    });
                }
            }
        }
    }

    let mut solver = Solver {
        ops: &lin_ops,
        cfg,
        visited: HashSet::new(),
        steps: 0,
        max_seen_rev: 1,
        best_depth: 0,
        witness_stores: Vec::new(),
    };
    let mut state = SearchState::new(lin_ops.len());
    if !solver.dfs(&mut state) {
        return Err(LinearizabilityError {
            message: format!(
                "history is not linearizable (ops={}, max_depth={}/{}, steps={})",
                lin_ops.len(),
                solver.best_depth,
                lin_ops.len(),
                solver.steps
            ),
        });
    }

    // Verify every serializable read matches at least one Store snapshot at its revision.
    let mut by_rev: HashMap<i64, Vec<Store>> = HashMap::new();
    for st in solver.witness_stores {
        by_rev.entry(st.revision()).or_default().push(st);
    }
    for (node, _, _, req, resp) in &ser_reads {
        let matched = by_rev.get(&resp.revision).is_some_and(|candidates| {
            candidates.iter().any(|st| st.range(req).ok().as_ref() == Some(resp))
        });
        if !matched {
            return Err(LinearizabilityError {
                message: format!(
                    "serializable read on node {node} at rev {} does not match any prefix state: {:?}",
                    resp.revision, resp
                ),
            });
        }
    }

    Ok(state.store)
}

#[derive(Clone)]
struct SearchState {
    store: Store,
    done: Vec<bool>,
    skipped: Vec<bool>,
    done_count: usize,
    lease_earliest_expire_ns: HashMap<i64, u64>,
}

impl SearchState {
    fn new(n: usize) -> Self {
        Self {
            store: Store::new(),
            done: vec![false; n],
            skipped: vec![false; n],
            done_count: 0,
            lease_earliest_expire_ns: HashMap::new(),
        }
    }

    fn memo_key(&self) -> (Vec<bool>, Vec<bool>, i64, u32) {
        let mut h = crc32fast::Hasher::new();
        h.update(&self.store.revision().to_le_bytes());
        if let Ok(hkv) = self.store.hash_kv(0) {
            h.update(&hkv.hash.to_le_bytes());
        }
        for l in self.store.list_leases() {
            h.update(&l.id.to_le_bytes());
            h.update(&l.epoch.to_le_bytes());
        }
        (self.done.clone(), self.skipped.clone(), self.store.revision(), h.finalize())
    }
}

struct Solver<'a> {
    ops: &'a [HistoryEntry],
    cfg: CheckerConfig,
    visited: HashSet<(Vec<bool>, Vec<bool>, i64, u32)>,
    steps: usize,
    max_seen_rev: i64,
    best_depth: usize,
    witness_stores: Vec<Store>,
}

impl Solver<'_> {
    fn min_completed_ret(&self, state: &SearchState) -> u64 {
        let mut min_ret = u64::MAX;
        for (i, op) in self.ops.iter().enumerate() {
            if !state.done[i] && !matches!(op.outcome, KvOutcome::Indeterminate) {
                min_ret = min_ret.min(op.ret_ns);
            }
        }
        min_ret
    }

    fn min_completed_rev(&self, state: &SearchState) -> Option<i64> {
        let mut min_rev: Option<i64> = None;
        for (i, op) in self.ops.iter().enumerate() {
            if !state.done[i]
                && let Some(r) = op.outcome.revision()
            {
                min_rev = Some(min_rev.map_or(r, |cur| cur.min(r)));
            }
        }
        min_rev
    }

    fn dfs(&mut self, state: &mut SearchState) -> bool {
        self.steps += 1;
        if self.steps > self.cfg.max_steps {
            return false;
        }
        if state.done_count > self.best_depth {
            self.best_depth = state.done_count;
        }
        self.max_seen_rev = self.max_seen_rev.max(state.store.revision());

        // Check if any remaining completed operation has an observed revision < current store rev.
        let cur_rev = state.store.revision();
        for (i, op) in self.ops.iter().enumerate() {
            if !state.done[i]
                && let Some(r) = op.outcome.revision()
                && r < cur_rev
            {
                return false;
            }
        }

        if state.done_count == self.ops.len() {
            self.witness_stores.push(state.store.clone());
            return true;
        }

        let key = state.memo_key();
        if self.visited.contains(&key) {
            return false;
        }

        let min_ret = self.min_completed_ret(state);
        let min_rev = self.min_completed_rev(state);

        // Collect real-time eligible operations (`invoke_ns <= min_ret`).
        let mut same_rev_reads = Vec::new();
        let mut completed_candidates = Vec::new();
        let mut indeterminate_candidates = Vec::new();

        for (i, entry) in self.ops.iter().enumerate() {
            if state.done[i] || entry.invoke_ns > min_ret {
                continue;
            }
            match &entry.outcome {
                KvOutcome::Indeterminate => indeterminate_candidates.push(i),
                _ => {
                    if is_read_only_op(&entry.op) && entry.outcome.revision() == Some(cur_rev) {
                        same_rev_reads.push(i);
                    } else {
                        completed_candidates.push(i);
                    }
                }
            }
        }

        // Fast-path: pure read-only ops at `cur_rev` that match `state.store` commute with
        // everything at `cur_rev` and do not change state.
        for &idx in &same_rev_reads {
            if eval_and_match(&mut state.store.clone(), &self.ops[idx].op, &self.ops[idx].outcome) {
                state.done[idx] = true;
                state.done_count += 1;
                let ok = self.dfs(state);
                if ok {
                    return true;
                }
                state.done[idx] = false;
                state.done_count -= 1;
                self.visited.insert(key);
                return false;
            }
        }

        // Sort completed candidates: exact revision match (or cur_rev+1 for mutating) first.
        completed_candidates.sort_by_key(|&i| {
            let entry = &self.ops[i];
            let target = entry.outcome.revision().unwrap_or(cur_rev);
            let prio = if target == cur_rev {
                0
            } else if target == cur_rev + 1 {
                1
            } else {
                2
            };
            (prio, entry.ret_ns, entry.id)
        });

        let witness_idx = self.witness_stores.len();
        self.witness_stores.push(state.store.clone());

        for idx in completed_candidates {
            let entry = &self.ops[idx];
            if let Some(target_rev) = entry.outcome.revision()
                && target_rev > cur_rev + 1
            {
                continue;
            }
            let mut next_store = state.store.clone();
            if !eval_and_match(&mut next_store, &entry.op, &entry.outcome) {
                continue;
            }
            let prev_store = std::mem::replace(&mut state.store, next_store);
            let prev_exp = update_lease_deadline(
                &mut state.lease_earliest_expire_ns,
                &entry.op,
                &entry.outcome,
                entry.invoke_ns,
            );
            state.done[idx] = true;
            state.done_count += 1;
            if self.dfs(state) {
                return true;
            }
            state.done[idx] = false;
            state.done_count -= 1;
            restore_lease_deadline(&mut state.lease_earliest_expire_ns, prev_exp);
            state.store = prev_store;
        }

        // Try indeterminate mutating operations when needed (either applying or skipping).
        for idx in indeterminate_candidates {
            let entry = &self.ops[idx];
            // Try applying first only if a future completed op requires a revision > cur_rev or
            // if skipping isn't trivially preferred. Actually: try skipping if a completed op
            // matches `cur_rev + 1` or if no rev gap exists; otherwise try applying first.
            let has_rev_gap = min_rev.is_some_and(|mr| mr > cur_rev + 1);
            let order = if has_rev_gap { [true, false] } else { [false, true] };
            for apply_it in order {
                if apply_it {
                    let mut next_store = state.store.clone();
                    if !eval_indeterminate(&mut next_store, &entry.op) {
                        continue;
                    }
                    let prev_store = std::mem::replace(&mut state.store, next_store);
                    let prev_exp = maybe_update_indet_lease(
                        &mut state.lease_earliest_expire_ns,
                        &entry.op,
                        &state.store,
                        entry.invoke_ns,
                    );
                    state.done[idx] = true;
                    state.done_count += 1;
                    if self.dfs(state) {
                        return true;
                    }
                    state.done[idx] = false;
                    state.done_count -= 1;
                    restore_lease_deadline(&mut state.lease_earliest_expire_ns, prev_exp);
                    state.store = prev_store;
                } else {
                    state.done[idx] = true;
                    state.skipped[idx] = true;
                    state.done_count += 1;
                    if self.dfs(state) {
                        return true;
                    }
                    state.done[idx] = false;
                    state.skipped[idx] = false;
                    state.done_count -= 1;
                }
            }
            // Only need to branch on the first indeterminate op at this step.
            self.witness_stores.truncate(witness_idx);
            self.visited.insert(key);
            return false;
        }

        // Try eligible background LeaseExpire transitions if enabled.
        if self.cfg.allow_lease_expire {
            let leases = state.store.list_leases();
            for l in leases {
                let earliest = state.lease_earliest_expire_ns.get(&l.id).copied().unwrap_or(0);
                if earliest > min_ret {
                    continue;
                }
                let mut next_store = state.store.clone();
                if next_store
                    .apply(&Command::LeaseExpire { id: l.id, expected_epoch: l.epoch })
                    .is_ok()
                {
                    let prev_store = std::mem::replace(&mut state.store, next_store);
                    let prev_exp = state.lease_earliest_expire_ns.remove(&l.id).map(|v| (l.id, v));
                    if self.dfs(state) {
                        return true;
                    }
                    if let Some((id, v)) = prev_exp {
                        state.lease_earliest_expire_ns.insert(id, v);
                    }
                    state.store = prev_store;
                }
            }
        }

        self.witness_stores.truncate(witness_idx);
        self.visited.insert(key);
        false
    }
}

fn is_read_only_op(op: &KvOp) -> bool {
    matches!(op, KvOp::Range { .. } | KvOp::LeaseTtl { .. })
}

fn eval_and_match(store: &mut Store, op: &KvOp, expected: &KvOutcome) -> bool {
    match op {
        KvOp::Range { req, .. } => match (store.range(req), expected) {
            (Ok(r), KvOutcome::Range(exp)) => &r == exp,
            (Err(e), KvOutcome::MvccErr(exp)) => &e == exp,
            _ => false,
        },
        KvOp::LeaseTtl { id, include_keys } => {
            let rev = store.revision();
            let info = store.lease_info(*id, *include_keys);
            matches!(
                expected,
                KvOutcome::LeaseTtl { revision, exists, keys }
                    if *revision == rev
                        && *exists == info.is_some()
                        && info.as_ref().is_none_or(|i| &i.keys == keys)
            )
        }
        _ => {
            let Some(cmd) = to_command(op) else { return false };
            match (store.apply(&cmd), expected) {
                (Ok(applied), exp) => match (applied.reply, exp) {
                    (Reply::Put(r), KvOutcome::Put { revision, prev_kv }) => {
                        r.revision == *revision && &r.prev_kv == prev_kv
                    }
                    (Reply::DeleteRange(r), KvOutcome::DeleteRange(exp)) => &r == exp,
                    (Reply::Txn(r), KvOutcome::Txn(exp)) => &r == exp,
                    (
                        Reply::LeaseGrant { revision, id, ttl_secs, .. },
                        KvOutcome::LeaseGrant { revision: er, id: eid, ttl_secs: et },
                    ) => revision == *er && id == *eid && ttl_secs == *et,
                    (Reply::LeaseRevoke { revision }, KvOutcome::LeaseRevoke { revision: er }) => {
                        revision == *er
                    }
                    (
                        Reply::LeaseKeepAlive { revision, ttl_secs, .. },
                        KvOutcome::LeaseKeepAlive { revision: er, ttl_secs: et },
                    ) => revision == *er && ttl_secs == *et,
                    _ => false,
                },
                (Err(e), KvOutcome::MvccErr(exp)) => &e == exp,
                _ => false,
            }
        }
    }
}

fn eval_indeterminate(store: &mut Store, op: &KvOp) -> bool {
    let Some(cmd) = to_command(op) else { return false };
    store.apply(&cmd).is_ok()
}

fn to_command(op: &KvOp) -> Option<Command> {
    match op {
        KvOp::Put { key, value, lease, prev_kv } => Some(Command::Put(PutReq {
            key: key.clone(),
            value: value.clone(),
            lease: *lease,
            prev_kv: *prev_kv,
            ..Default::default()
        })),
        KvOp::DeleteRange { key, range_end, prev_kv } => {
            Some(Command::DeleteRange(DeleteRangeReq {
                key: key.clone(),
                range_end: range_end.clone(),
                prev_kv: *prev_kv,
            }))
        }
        KvOp::Txn(req) => Some(Command::Txn(req.clone())),
        KvOp::LeaseGrant { id, ttl_secs } => {
            Some(Command::LeaseGrant { id: *id, ttl_secs: *ttl_secs })
        }
        KvOp::LeaseRevoke { id } => Some(Command::LeaseRevoke { id: *id }),
        KvOp::LeaseKeepAlive { id } => Some(Command::LeaseKeepAlive { id: *id }),
        KvOp::Range { .. } | KvOp::LeaseTtl { .. } => None,
    }
}

fn update_lease_deadline(
    map: &mut HashMap<i64, u64>,
    _op: &KvOp,
    outcome: &KvOutcome,
    invoke_ns: u64,
) -> Option<(i64, Option<u64>)> {
    match outcome {
        KvOutcome::LeaseGrant { id, ttl_secs, .. } => {
            let dl = invoke_ns.saturating_add((*ttl_secs).max(1) as u64 * 1_000_000_000);
            let prev = map.insert(*id, dl);
            Some((*id, prev))
        }
        KvOutcome::LeaseKeepAlive { ttl_secs, .. } if *ttl_secs > 0 => {
            if let KvOp::LeaseKeepAlive { id } = _op {
                let dl = invoke_ns.saturating_add((*ttl_secs).max(1) as u64 * 1_000_000_000);
                let prev = map.insert(*id, dl);
                Some((*id, prev))
            } else {
                None
            }
        }
        KvOutcome::LeaseRevoke { .. } => {
            if let KvOp::LeaseRevoke { id } = _op {
                let prev = map.remove(id);
                Some((*id, prev))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn maybe_update_indet_lease(
    map: &mut HashMap<i64, u64>,
    op: &KvOp,
    store: &Store,
    invoke_ns: u64,
) -> Option<(i64, Option<u64>)> {
    if let KvOp::LeaseKeepAlive { id } = op
        && let Some(info) = store.lease_info(*id, false)
    {
        let dl = invoke_ns.saturating_add(info.ttl_secs.max(1) as u64 * 1_000_000_000);
        let prev = map.insert(*id, dl);
        return Some((*id, prev));
    }
    None
}

fn restore_lease_deadline(map: &mut HashMap<i64, u64>, prev: Option<(i64, Option<u64>)>) {
    if let Some((id, old)) = prev {
        match old {
            Some(v) => {
                map.insert(id, v);
            }
            None => {
                map.remove(&id);
            }
        }
    }
}

#[cfg(test)]
#[path = "linearizability_tests.rs"]
mod tests;

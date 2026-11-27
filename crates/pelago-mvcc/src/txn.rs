//! Transaction validation and evaluation (including nested transactions and range compares).

use std::collections::BTreeSet;

use crate::command::{Compare, CompareOp, CompareTarget, TxnOp, TxnOpResp, TxnReq, TxnResp};
use crate::store::Store;
use crate::types::{Error, KeyRange, KeyValue, MvccEvent};

const MAX_TXN_DEPTH: usize = 16;

impl Store {
    pub(crate) fn eval_txn(&mut self, req: &TxnReq) -> Result<(TxnResp, Vec<MvccEvent>), Error> {
        self.validate_txn(req, 0)?;
        let succeeded = self.eval_compares(&req.compare);
        let branch = if succeeded { &req.success } else { &req.failure };
        self.preflight_branch(branch)?;
        let will_mutate = self.branch_mutates(branch);
        let next_main = if will_mutate { self.revision + 1 } else { self.revision };
        let mut sub = 0i64;
        let mut events = Vec::new();
        let responses = self.exec_branch(branch, next_main, &mut sub, &mut events)?;
        if will_mutate {
            self.revision = next_main;
        }
        let resp = TxnResp { revision: self.revision, succeeded, responses };
        Ok((resp, events))
    }

    fn validate_txn(&self, req: &TxnReq, depth: usize) -> Result<(), Error> {
        if depth > MAX_TXN_DEPTH {
            return Err(Error::TxnTooDeep);
        }
        for c in &req.compare {
            if c.key.is_empty() {
                return Err(Error::EmptyKey);
            }
        }
        self.validate_branch(&req.success, depth)?;
        self.validate_branch(&req.failure, depth)?;
        Ok(())
    }

    fn validate_branch(&self, ops: &[TxnOp], depth: usize) -> Result<(), Error> {
        let mut put_keys: BTreeSet<&[u8]> = BTreeSet::new();
        let mut del_ranges: Vec<KeyRange> = Vec::new();
        for op in ops {
            match op {
                TxnOp::Range(r) => {
                    if r.key.is_empty() {
                        return Err(Error::EmptyKey);
                    }
                }
                TxnOp::Put(p) => {
                    if p.key.is_empty() {
                        return Err(Error::EmptyKey);
                    }
                    if !put_keys.insert(p.key.as_ref()) {
                        return Err(Error::DuplicateKey);
                    }
                    if del_ranges.iter().any(|r| r.matches(&p.key)) {
                        return Err(Error::DuplicateKey);
                    }
                }
                TxnOp::DeleteRange(d) => {
                    if d.key.is_empty() {
                        return Err(Error::EmptyKey);
                    }
                    let range = KeyRange::new(d.key.clone(), d.range_end.clone());
                    if put_keys.iter().any(|k| range.matches(k)) {
                        return Err(Error::DuplicateKey);
                    }
                    del_ranges.push(range);
                }
                TxnOp::Txn(nested) => self.validate_txn(nested, depth + 1)?,
            }
        }
        Ok(())
    }

    fn eval_compares(&self, compares: &[Compare]) -> bool {
        compares.iter().all(|c| self.eval_one_compare(c))
    }

    fn eval_one_compare(&self, c: &Compare) -> bool {
        if c.range_end.is_empty() {
            return compare_kv(self.latest_kv(&c.key), &c.target, c.op);
        }
        let range = KeyRange::new(c.key.clone(), c.range_end.clone());
        let matching = self.live_kvs_in_range(&range);
        if matching.is_empty() {
            return compare_kv(None, &c.target, c.op);
        }
        matching.into_iter().all(|kv| compare_kv(Some(kv), &c.target, c.op))
    }

    /// Verifies that every operation in the chosen branch can succeed before any mutation
    /// is applied, guaranteeing all-or-nothing transaction atomicity.
    fn preflight_branch(&self, ops: &[TxnOp]) -> Result<(), Error> {
        for op in ops {
            match op {
                TxnOp::Range(r) => {
                    if r.key.is_empty() {
                        return Err(Error::EmptyKey);
                    }
                    if r.revision > 0 {
                        if r.revision < self.compacted_rev {
                            return Err(Error::Compacted { compacted_rev: self.compacted_rev });
                        }
                        if r.revision > self.revision {
                            return Err(Error::FutureRevision { current_rev: self.revision });
                        }
                    }
                }
                TxnOp::Put(p) => {
                    let prev = self.latest_kv(&p.key);
                    if (p.ignore_value || p.ignore_lease) && prev.is_none() {
                        return Err(Error::KeyNotFound);
                    }
                    let target_lease =
                        if p.ignore_lease { prev.map_or(0, |kv| kv.lease) } else { p.lease };
                    if target_lease != 0 && !self.leases.contains(target_lease) {
                        return Err(Error::LeaseNotFound(target_lease));
                    }
                }
                TxnOp::DeleteRange(_) => {}
                TxnOp::Txn(nested) => {
                    let nested_ok = self.eval_compares(&nested.compare);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    self.preflight_branch(sub_ops)?;
                }
            }
        }
        Ok(())
    }

    /// Pre-checks whether executing `ops` will perform at least one mutation (so all
    /// operations in the txn can share one bumped main revision, matching etcd v3).
    fn branch_mutates(&self, ops: &[TxnOp]) -> bool {
        for op in ops {
            match op {
                TxnOp::Range(_) => {}
                TxnOp::Put(_) => return true,
                TxnOp::DeleteRange(d) => {
                    let range = KeyRange::new(d.key.clone(), d.range_end.clone());
                    if !self.live_kvs_in_range(&range).is_empty() {
                        return true;
                    }
                }
                TxnOp::Txn(nested) => {
                    let nested_ok = self.eval_compares(&nested.compare);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    if self.branch_mutates(sub_ops) {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn exec_branch(
        &mut self,
        ops: &[TxnOp],
        main_rev: i64,
        sub: &mut i64,
        events: &mut Vec<MvccEvent>,
    ) -> Result<Vec<TxnOpResp>, Error> {
        let mut out = Vec::with_capacity(ops.len());
        for op in ops {
            match op {
                TxnOp::Range(r) => {
                    // Range inside a txn sees the state as of the txn's revision.
                    let mut resp = self.range(r)?;
                    resp.revision = main_rev;
                    out.push(TxnOpResp::Range(resp));
                }
                TxnOp::Put(p) => {
                    let (resp, ev) = self.put_at(p, main_rev, *sub)?;
                    *sub += 1;
                    events.push(ev);
                    out.push(TxnOpResp::Put(resp));
                }
                TxnOp::DeleteRange(d) => {
                    let (resp, mut del_evs) = self.delete_range_at(d, main_rev, sub)?;
                    events.append(&mut del_evs);
                    out.push(TxnOpResp::DeleteRange(resp));
                }
                TxnOp::Txn(nested) => {
                    let nested_ok = self.eval_compares(&nested.compare);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    let responses = self.exec_branch(sub_ops, main_rev, sub, events)?;
                    out.push(TxnOpResp::Txn(TxnResp {
                        revision: main_rev,
                        succeeded: nested_ok,
                        responses,
                    }));
                }
            }
        }
        Ok(out)
    }
}

fn compare_kv(kv: Option<&KeyValue>, target: &CompareTarget, op: CompareOp) -> bool {
    match target {
        CompareTarget::Version(expected) => {
            let actual = kv.map_or(0, |e| e.version);
            cmp_ord(actual.cmp(expected), op)
        }
        CompareTarget::CreateRevision(expected) => {
            let actual = kv.map_or(0, |e| e.create_revision);
            cmp_ord(actual.cmp(expected), op)
        }
        CompareTarget::ModRevision(expected) => {
            let actual = kv.map_or(0, |e| e.mod_revision);
            cmp_ord(actual.cmp(expected), op)
        }
        CompareTarget::Lease(expected) => {
            let actual = kv.map_or(0, |e| e.lease);
            cmp_ord(actual.cmp(expected), op)
        }
        CompareTarget::Value(expected) => {
            // Matching etcd v3: comparing VALUE against a missing key always returns false
            // (even for NOT_EQUAL, because a missing key has no value).
            let Some(kv) = kv else { return false };
            cmp_ord(kv.value.as_ref().cmp(expected.as_ref()), op)
        }
    }
}

fn cmp_ord(ord: std::cmp::Ordering, op: CompareOp) -> bool {
    match op {
        CompareOp::Equal => ord.is_eq(),
        CompareOp::Greater => ord.is_gt(),
        CompareOp::Less => ord.is_lt(),
        CompareOp::NotEqual => ord.is_ne(),
    }
}

//! Transaction validation and evaluation (including nested transactions and range compares).

use std::collections::BTreeSet;

use crate::command::{Compare, CompareOp, CompareTarget, TxnOp, TxnOpResp, TxnReq, TxnResp};
use crate::store::Store;
use crate::types::{Error, KeyRange, KeyValue, MvccEvent};

const MAX_TXN_DEPTH: usize = 16;

impl Store {
    pub(crate) fn eval_txn(&mut self, req: &TxnReq) -> Result<(TxnResp, Vec<MvccEvent>), Error> {
        let mut put_keys = BTreeSet::new();
        let mut del_ranges = Vec::new();
        self.validate_txn(req, 0, &mut put_keys, &mut del_ranges)?;
        let base_rev = self.revision;
        let succeeded = self.eval_compares(&req.compare, base_rev);
        let branch = if succeeded { &req.success } else { &req.failure };
        self.preflight_branch(branch, base_rev)?;
        let will_mutate = self.branch_mutates(branch, base_rev);
        let next_main = if will_mutate { self.revision + 1 } else { self.revision };
        let mut sub = 0i64;
        let mut events = Vec::new();
        let responses = self.exec_branch(branch, base_rev, next_main, &mut sub, &mut events)?;
        if will_mutate {
            self.revision = next_main;
        }
        let resp = TxnResp { revision: self.revision, succeeded, responses };
        Ok((resp, events))
    }

    fn validate_txn<'a>(
        &self,
        req: &'a TxnReq,
        depth: usize,
        put_keys: &mut BTreeSet<&'a [u8]>,
        del_ranges: &mut Vec<KeyRange>,
    ) -> Result<(), Error> {
        if depth > MAX_TXN_DEPTH {
            return Err(Error::TxnTooDeep);
        }
        for c in &req.compare {
            if c.key.is_empty() {
                return Err(Error::EmptyKey);
            }
        }
        // Success and failure branches are mutually exclusive, so each checks against the
        // outer branch's writes independently; their union is propagated back to prevent
        // subsequent outer sibling ops from colliding with either nested branch.
        let base_del_len = del_ranges.len();
        let mut s_puts = put_keys.clone();
        let mut s_dels = del_ranges.clone();
        self.validate_branch(&req.success, depth, &mut s_puts, &mut s_dels)?;

        let mut f_puts = put_keys.clone();
        let mut f_dels = del_ranges.clone();
        self.validate_branch(&req.failure, depth, &mut f_puts, &mut f_dels)?;

        put_keys.extend(s_puts);
        put_keys.extend(f_puts);
        del_ranges.extend_from_slice(&s_dels[base_del_len..]);
        del_ranges.extend_from_slice(&f_dels[base_del_len..]);
        Ok(())
    }

    fn validate_branch<'a>(
        &self,
        ops: &'a [TxnOp],
        depth: usize,
        put_keys: &mut BTreeSet<&'a [u8]>,
        del_ranges: &mut Vec<KeyRange>,
    ) -> Result<(), Error> {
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
                TxnOp::Txn(nested) => self.validate_txn(nested, depth + 1, put_keys, del_ranges)?,
            }
        }
        Ok(())
    }

    fn eval_compares(&self, compares: &[Compare], base_rev: i64) -> bool {
        compares.iter().all(|c| self.eval_one_compare(c, base_rev))
    }

    fn eval_one_compare(&self, c: &Compare, base_rev: i64) -> bool {
        if c.range_end.is_empty() {
            return compare_kv(self.kv_at(&c.key, base_rev), &c.target, c.op);
        }
        let range = KeyRange::new(c.key.clone(), c.range_end.clone());
        let matching = self.live_kvs_in_range_at(&range, base_rev);
        if matching.is_empty() {
            return compare_kv(None, &c.target, c.op);
        }
        matching.into_iter().all(|kv| compare_kv(Some(kv), &c.target, c.op))
    }

    /// Verifies that every operation in the chosen branch can succeed before any mutation
    /// is applied, guaranteeing all-or-nothing transaction atomicity.
    fn preflight_branch(&self, ops: &[TxnOp], base_rev: i64) -> Result<(), Error> {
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
                    if self.has_nospace_alarm() {
                        return Err(Error::NoSpace);
                    }
                    let prev = self.kv_at(&p.key, base_rev);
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
                    let nested_ok = self.eval_compares(&nested.compare, base_rev);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    self.preflight_branch(sub_ops, base_rev)?;
                }
            }
        }
        Ok(())
    }

    /// Pre-checks whether executing `ops` will perform at least one mutation (so all
    /// operations in the txn can share one bumped main revision, matching etcd v3).
    fn branch_mutates(&self, ops: &[TxnOp], base_rev: i64) -> bool {
        for op in ops {
            match op {
                TxnOp::Range(_) => {}
                TxnOp::Put(_) => return true,
                TxnOp::DeleteRange(d) => {
                    let range = KeyRange::new(d.key.clone(), d.range_end.clone());
                    if !self.live_kvs_in_range_at(&range, base_rev).is_empty() {
                        return true;
                    }
                }
                TxnOp::Txn(nested) => {
                    let nested_ok = self.eval_compares(&nested.compare, base_rev);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    if self.branch_mutates(sub_ops, base_rev) {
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
        base_rev: i64,
        main_rev: i64,
        sub: &mut i64,
        events: &mut Vec<MvccEvent>,
    ) -> Result<Vec<TxnOpResp>, Error> {
        let mut out = Vec::with_capacity(ops.len());
        for op in ops {
            match op {
                TxnOp::Range(r) => {
                    // Range inside a txn reads the pre-txn snapshot (`base_rev`), matching etcd v3,
                    // while its response header carries the txn's resulting `main_rev`.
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
                    let nested_ok = self.eval_compares(&nested.compare, base_rev);
                    let sub_ops = if nested_ok { &nested.success } else { &nested.failure };
                    let responses = self.exec_branch(sub_ops, base_rev, main_rev, sub, events)?;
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

//! Indexed watcher lookup over exact keys, full-keyspace, open-ended, and bounded/prefix ranges.
//!
//! Bounded ranges `[start, end)` are indexed by the longest common prefix `lcp(start, end)`:
//! any key `k` with `start <= k < end` MUST begin with `lcp(start, end)`, so prefix watchers
//! like `["/p/042/", "/p/0420")` are probed in `O(1)` hash lookups per distinct prefix length.

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

use bytes::Bytes;
use pelago_mvcc::KeyRange;

use crate::StreamId;

struct BoundedWatcher {
    range: KeyRange,
    sid: StreamId,
    id: i64,
}

#[derive(Default)]
pub(crate) struct WatchIndex {
    exact: HashMap<Bytes, Vec<(StreamId, i64)>>,
    all: Vec<(StreamId, i64)>,
    open: BTreeMap<Bytes, Vec<(StreamId, i64)>>,
    bounded: HashMap<Bytes, Vec<BoundedWatcher>>,
    bounded_lens: Vec<usize>,
}

fn common_prefix<'a>(a: &'a [u8], b: &[u8]) -> &'a [u8] {
    let n = a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count();
    &a[..n]
}

impl WatchIndex {
    pub(crate) fn insert(&mut self, sid: StreamId, id: i64, range: &KeyRange) {
        if range.range_end.is_empty() {
            self.exact.entry(range.key.clone()).or_default().push((sid, id));
        } else if range.range_end.as_ref() == b"\0" {
            if range.key.as_ref() == b"\0" {
                self.all.push((sid, id));
            } else {
                self.open.entry(range.key.clone()).or_default().push((sid, id));
            }
        } else if range.key.as_ref() < range.range_end.as_ref() {
            let lcp = common_prefix(range.key.as_ref(), range.range_end.as_ref());
            let lcp_len = lcp.len();
            let prefix = range.key.slice(..lcp_len);
            let bucket = self.bounded.entry(prefix).or_default();
            if bucket.is_empty()
                && let Err(pos) = self.bounded_lens.binary_search(&lcp_len)
            {
                self.bounded_lens.insert(pos, lcp_len);
            }
            bucket.push(BoundedWatcher { range: range.clone(), sid, id });
        }
    }

    pub(crate) fn remove(&mut self, sid: StreamId, id: i64, range: &KeyRange) {
        if range.range_end.is_empty() {
            if let Some(entries) = self.exact.get_mut(&range.key) {
                entries.retain(|&pair| pair != (sid, id));
                if entries.is_empty() {
                    self.exact.remove(&range.key);
                }
            }
        } else if range.range_end.as_ref() == b"\0" {
            if range.key.as_ref() == b"\0" {
                self.all.retain(|&pair| pair != (sid, id));
            } else if let Some(entries) = self.open.get_mut(&range.key) {
                entries.retain(|&pair| pair != (sid, id));
                if entries.is_empty() {
                    self.open.remove(&range.key);
                }
            }
        } else if range.key.as_ref() < range.range_end.as_ref() {
            let lcp = common_prefix(range.key.as_ref(), range.range_end.as_ref());
            let lcp_len = lcp.len();
            let removed_bucket = if let Some(entries) = self.bounded.get_mut(lcp) {
                entries.retain(|e| (e.sid, e.id) != (sid, id));
                if entries.is_empty() {
                    self.bounded.remove(lcp);
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if removed_bucket && !self.bounded.keys().any(|k| k.len() == lcp_len) {
                self.bounded_lens.retain(|&l| l != lcp_len);
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.exact.clear();
        self.all.clear();
        self.open.clear();
        self.bounded.clear();
        self.bounded_lens.clear();
    }

    pub(crate) fn collect_matching(&self, key: &[u8], out: &mut Vec<(StreamId, i64)>) {
        if !self.exact.is_empty()
            && let Some(entries) = self.exact.get(key)
        {
            out.extend_from_slice(entries);
        }
        if !self.all.is_empty() {
            out.extend_from_slice(&self.all);
        }
        if !self.open.is_empty() {
            for (_, entries) in self.open.range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            {
                out.extend_from_slice(entries);
            }
        }
        if !self.bounded_lens.is_empty() {
            for &len in &self.bounded_lens {
                if len > key.len() {
                    break;
                }
                if let Some(entries) = self.bounded.get(&key[..len]) {
                    for e in entries {
                        if e.range.matches(key) {
                            out.push((e.sid, e.id));
                        }
                    }
                }
            }
        }
    }
}

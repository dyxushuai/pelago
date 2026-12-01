//! Read-only range query evaluation and sorting over [`Store`].

use std::ops::Bound;

use bytes::Bytes;

use crate::command::{HashKvResp, RangeReq, RangeResp, SortOrder, SortTarget};
use crate::key_index::VersionEntry;
use crate::store::Store;
use crate::types::{Error, KeyValue};

impl Store {
    /// Evaluates a read-only [`RangeReq`] against latest or historical MVCC state.
    ///
    /// # Errors
    ///
    /// Returns [`Error::EmptyKey`], [`Error::Compacted`], or [`Error::FutureRevision`].
    pub fn range(&self, req: &RangeReq) -> Result<RangeResp, Error> {
        if req.key.is_empty() {
            return Err(Error::EmptyKey);
        }
        let is_latest = req.revision <= 0;
        let target_rev = if is_latest {
            self.revision
        } else {
            if req.revision < self.compacted_rev {
                return Err(Error::Compacted { compacted_rev: self.compacted_rev });
            }
            if req.revision > self.revision {
                return Err(Error::FutureRevision { current_rev: self.revision });
            }
            req.revision
        };
        let has_filters = has_rev_filters(req);

        if req.range_end.is_empty() {
            let kv = self
                .keys
                .get(&req.key)
                .and_then(|hist| if is_latest { hist.latest() } else { hist.get_at(target_rev) })
                .filter(|kv| !has_filters || matches_filters(kv, req));
            return match kv {
                Some(kv) => Ok(RangeResp {
                    revision: self.revision,
                    kvs: if req.count_only {
                        Vec::new()
                    } else {
                        vec![materialize_kv(kv, req.keys_only)]
                    },
                    more: false,
                    count: 1,
                }),
                None => Ok(RangeResp {
                    revision: self.revision,
                    kvs: Vec::new(),
                    more: false,
                    count: 0,
                }),
            };
        }

        let Some(bounds) = range_bounds(&req.key, &req.range_end) else {
            return Ok(RangeResp {
                revision: self.revision,
                kvs: Vec::new(),
                more: false,
                count: 0,
            });
        };

        if req.count_only {
            let total = if is_latest && !has_filters {
                self.keys.range::<[u8], _>(bounds).filter(|(_, hist)| hist.is_live()).count() as i64
            } else {
                let mut total = 0i64;
                for (_, hist) in self.keys.range::<[u8], _>(bounds) {
                    let kv = if is_latest { hist.latest() } else { hist.get_at(target_rev) };
                    if let Some(kv) = kv
                        && (!has_filters || matches_filters(kv, req))
                    {
                        total = total.saturating_add(1);
                    }
                }
                total
            };
            return Ok(RangeResp {
                revision: self.revision,
                kvs: Vec::new(),
                more: false,
                count: total,
            });
        }

        let limit = if req.limit > 0 {
            Some(usize::try_from(req.limit).unwrap_or(usize::MAX))
        } else {
            None
        };

        if let Some(lim) = limit {
            match (req.sort_order, req.sort_target) {
                (SortOrder::None, _) | (SortOrder::Ascend, SortTarget::Key) => {
                    return Ok(collect_streaming(
                        self.keys.range::<[u8], _>(bounds).map(|(_, hist)| hist),
                        self.revision,
                        is_latest,
                        target_rev,
                        has_filters,
                        req,
                        lim,
                    ));
                }
                (SortOrder::Descend, SortTarget::Key) => {
                    return Ok(collect_streaming(
                        self.keys.range::<[u8], _>(bounds).rev().map(|(_, hist)| hist),
                        self.revision,
                        is_latest,
                        target_rev,
                        has_filters,
                        req,
                        lim,
                    ));
                }
                _ => {}
            }
        }

        let mut matched: Vec<&KeyValue> = Vec::new();
        for (_, hist) in self.keys.range::<[u8], _>(bounds) {
            let kv = if is_latest { hist.latest() } else { hist.get_at(target_rev) };
            if let Some(kv) = kv
                && (!has_filters || matches_filters(kv, req))
            {
                matched.push(kv);
            }
        }

        let count = i64::try_from(matched.len()).unwrap_or(i64::MAX);
        sort_kv_refs(&mut matched, req.sort_order, req.sort_target);

        let more = if let Some(lim) = limit
            && matched.len() > lim
        {
            matched.truncate(lim);
            true
        } else {
            false
        };

        let kvs = matched.into_iter().map(|kv| materialize_kv(kv, req.keys_only)).collect();
        Ok(RangeResp { revision: self.revision, kvs, more, count })
    }

    /// Computes a deterministic CRC32 hash of MVCC key-value entries up to `rev`
    /// (`rev <= 0` hashes through the current revision), matching `Maintenance.HashKV`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Compacted`] or [`Error::FutureRevision`] if `rev` is out of bounds.
    pub fn hash_kv(&self, rev: i64) -> Result<HashKvResp, Error> {
        let target_rev = if rev <= 0 {
            self.revision
        } else {
            if rev < self.compacted_rev {
                return Err(Error::Compacted { compacted_rev: self.compacted_rev });
            }
            if rev > self.revision {
                return Err(Error::FutureRevision { current_rev: self.revision });
            }
            rev
        };

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(b"pelago-mvcc-hashkv-v1");
        hasher.update(&self.compacted_rev.to_le_bytes());
        let compact_filter = self.pending_compact.is_some().then_some(self.compacted_rev);
        for (key, hist) in &self.keys {
            let entries: Box<dyn Iterator<Item = _> + '_> = match compact_filter {
                Some(cr) => Box::new(hist.iter_entries_from(cr)),
                None => Box::new(hist.iter_entries()),
            };
            for (r, entry) in entries {
                if r.main > target_rev {
                    break;
                }
                hasher.update(&(key.len() as u64).to_le_bytes());
                hasher.update(key);
                hasher.update(&r.main.to_le_bytes());
                hasher.update(&r.sub.to_le_bytes());
                match entry {
                    VersionEntry::Put(kv) => {
                        hasher.update(&[1]);
                        hasher.update(&kv.create_revision.to_le_bytes());
                        hasher.update(&kv.mod_revision.to_le_bytes());
                        hasher.update(&kv.version.to_le_bytes());
                        hasher.update(&kv.lease.to_le_bytes());
                        hasher.update(&(kv.value.len() as u64).to_le_bytes());
                        hasher.update(&kv.value);
                    }
                    VersionEntry::Delete { mod_revision } => {
                        hasher.update(&[2]);
                        hasher.update(&mod_revision.to_le_bytes());
                    }
                }
            }
        }
        Ok(HashKvResp {
            revision: self.revision,
            hash: hasher.finalize(),
            compact_revision: self.compacted_rev,
        })
    }
}

type KeyBounds<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

fn range_bounds<'a>(key: &'a Bytes, range_end: &'a Bytes) -> Option<KeyBounds<'a>> {
    if range_end.as_ref() == b"\0" {
        if key.as_ref() == b"\0" {
            return Some((Bound::Unbounded, Bound::Unbounded));
        }
        return Some((Bound::Included(key.as_ref()), Bound::Unbounded));
    }
    if key.as_ref() >= range_end.as_ref() {
        return None;
    }
    Some((Bound::Included(key.as_ref()), Bound::Excluded(range_end.as_ref())))
}

#[inline]
fn has_rev_filters(req: &RangeReq) -> bool {
    req.min_mod_revision > 0
        || req.max_mod_revision > 0
        || req.min_create_revision > 0
        || req.max_create_revision > 0
}

#[inline]
fn matches_filters(kv: &KeyValue, req: &RangeReq) -> bool {
    (req.min_mod_revision <= 0 || kv.mod_revision >= req.min_mod_revision)
        && (req.max_mod_revision <= 0 || kv.mod_revision <= req.max_mod_revision)
        && (req.min_create_revision <= 0 || kv.create_revision >= req.min_create_revision)
        && (req.max_create_revision <= 0 || kv.create_revision <= req.max_create_revision)
}

#[inline]
fn materialize_kv(kv: &KeyValue, keys_only: bool) -> KeyValue {
    if keys_only {
        KeyValue {
            key: kv.key.clone(),
            create_revision: kv.create_revision,
            mod_revision: kv.mod_revision,
            version: kv.version,
            value: Bytes::new(),
            lease: kv.lease,
        }
    } else {
        kv.clone()
    }
}

fn collect_streaming<'a>(
    iter: impl Iterator<Item = &'a crate::key_index::KeyHistory>,
    revision: i64,
    is_latest: bool,
    target_rev: i64,
    has_filters: bool,
    req: &RangeReq,
    limit: usize,
) -> RangeResp {
    let mut kvs = Vec::with_capacity(limit.min(1024));
    let mut total = 0usize;
    if is_latest && !has_filters {
        for hist in iter {
            let Some(kv) = hist.latest() else { continue };
            total += 1;
            if kvs.len() < limit {
                kvs.push(materialize_kv(kv, req.keys_only));
            }
        }
    } else {
        for hist in iter {
            let Some(kv) = (if is_latest { hist.latest() } else { hist.get_at(target_rev) }) else {
                continue;
            };
            if has_filters && !matches_filters(kv, req) {
                continue;
            }
            total += 1;
            if kvs.len() < limit {
                kvs.push(materialize_kv(kv, req.keys_only));
            }
        }
    }
    let count = i64::try_from(total).unwrap_or(i64::MAX);
    RangeResp { revision, kvs, more: total > limit, count }
}

fn sort_kv_refs(kvs: &mut [&KeyValue], order: SortOrder, target: SortTarget) {
    if order == SortOrder::None {
        return;
    }
    kvs.sort_by(|a, b| {
        let ord = match target {
            SortTarget::Key => a.key.cmp(&b.key),
            SortTarget::Version => a.version.cmp(&b.version),
            SortTarget::Create => a.create_revision.cmp(&b.create_revision),
            SortTarget::Mod => a.mod_revision.cmp(&b.mod_revision),
            SortTarget::Value => a.value.cmp(&b.value),
        };
        let ord = if ord.is_eq() { a.key.cmp(&b.key) } else { ord };
        match order {
            SortOrder::Ascend | SortOrder::None => ord,
            SortOrder::Descend => ord.reverse(),
        }
    });
}

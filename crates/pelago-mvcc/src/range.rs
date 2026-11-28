//! Read-only range query evaluation and sorting over [`Store`].

use bytes::Bytes;

use crate::command::{HashKvResp, RangeReq, RangeResp, SortOrder, SortTarget};
use crate::key_index::VersionEntry;
use crate::store::Store;
use crate::types::{Error, KeyRange, KeyValue};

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
        let target_rev = if req.revision <= 0 {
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

        let range = KeyRange::new(req.key.clone(), req.range_end.clone());
        let mut matched: Vec<KeyValue> = Vec::new();
        if let Some(bounds) = range.btree_bounds() {
            for (_, hist) in self.keys.range(bounds) {
                let Some(kv) = hist.get_at(target_rev) else { continue };
                if req.min_mod_revision > 0 && kv.mod_revision < req.min_mod_revision {
                    continue;
                }
                if req.max_mod_revision > 0 && kv.mod_revision > req.max_mod_revision {
                    continue;
                }
                if req.min_create_revision > 0 && kv.create_revision < req.min_create_revision {
                    continue;
                }
                if req.max_create_revision > 0 && kv.create_revision > req.max_create_revision {
                    continue;
                }
                matched.push(kv.clone());
            }
        }

        let count = i64::try_from(matched.len()).unwrap_or(i64::MAX);
        if req.count_only {
            return Ok(RangeResp { revision: self.revision, kvs: Vec::new(), more: false, count });
        }

        sort_kvs(&mut matched, req.sort_order, req.sort_target);

        let more = if req.limit > 0 {
            let limit = usize::try_from(req.limit).unwrap_or(usize::MAX);
            if matched.len() > limit {
                matched.truncate(limit);
                true
            } else {
                false
            }
        } else {
            false
        };

        if req.keys_only {
            for kv in &mut matched {
                kv.value = Bytes::new();
            }
        }

        Ok(RangeResp { revision: self.revision, kvs: matched, more, count })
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
        for (key, hist) in &self.keys {
            for (r, entry) in hist.entries() {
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

fn sort_kvs(kvs: &mut [KeyValue], order: SortOrder, target: SortTarget) {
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

//! Deterministic lease table with monotonic fencing epochs.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::types::Error;

/// Maximum permitted lease TTL in seconds (matches upstream etcd v3 `lease.MaxLeaseTTL`).
pub const MAX_LEASE_TTL: i64 = 9_000_000_000;

/// Read-only view of an active lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseInfo {
    /// Lease identifier.
    pub id: i64,
    /// Granted advisory TTL in seconds.
    pub ttl_secs: i64,
    /// Monotonic fencing epoch incremented on every renewal.
    pub epoch: u64,
    /// Sorted keys currently attached to this lease.
    pub keys: Vec<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeaseRecord {
    pub(crate) id: i64,
    pub(crate) ttl_secs: i64,
    pub(crate) epoch: u64,
    pub(crate) keys: BTreeSet<Bytes>,
}

/// Deterministic lease table owned by [`crate::Store`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeaseTable {
    next_id: i64,
    next_epoch: u64,
    leases: BTreeMap<i64, LeaseRecord>,
}

impl Default for LeaseTable {
    fn default() -> Self {
        Self { next_id: 1, next_epoch: 1, leases: BTreeMap::new() }
    }
}

impl LeaseTable {
    pub(crate) fn from_raw(
        next_id: i64,
        next_epoch: u64,
        leases: BTreeMap<i64, LeaseRecord>,
    ) -> Self {
        Self { next_id, next_epoch: next_epoch.max(1), leases }
    }

    pub(crate) fn next_id(&self) -> i64 {
        self.next_id
    }

    pub(crate) fn next_epoch(&self) -> u64 {
        self.next_epoch
    }

    pub(crate) fn len(&self) -> usize {
        self.leases.len()
    }

    fn alloc_epoch(&mut self) -> u64 {
        let ep = self.next_epoch.max(1);
        self.next_epoch = ep.saturating_add(1);
        ep
    }

    pub(crate) fn raw_leases(&self) -> &BTreeMap<i64, LeaseRecord> {
        &self.leases
    }

    pub(crate) fn contains(&self, id: i64) -> bool {
        self.leases.contains_key(&id)
    }

    /// Grants a new lease. If `requested_id == 0`, allocates deterministically from `next_id`.
    pub(crate) fn grant(&mut self, requested_id: i64, ttl_secs: i64) -> Result<(i64, u64), Error> {
        if ttl_secs <= 0 {
            return Err(Error::InvalidTtl(ttl_secs));
        }
        if ttl_secs > MAX_LEASE_TTL {
            return Err(Error::LeaseTtlTooLarge(ttl_secs));
        }
        if requested_id < 0 {
            return Err(Error::InvalidLeaseId(requested_id));
        }
        let id = if requested_id == 0 {
            while self.leases.contains_key(&self.next_id) || self.next_id <= 0 {
                self.next_id = self.next_id.checked_add(1).unwrap_or(1);
            }
            let assigned = self.next_id;
            self.next_id = assigned.saturating_add(1);
            assigned
        } else {
            if self.leases.contains_key(&requested_id) {
                return Err(Error::LeaseAlreadyExists(requested_id));
            }
            if requested_id >= self.next_id {
                self.next_id = requested_id.saturating_add(1);
            }
            requested_id
        };
        let epoch = self.alloc_epoch();
        self.leases.insert(id, LeaseRecord { id, ttl_secs, epoch, keys: BTreeSet::new() });
        Ok((id, epoch))
    }

    /// Renews a lease and advances its monotonic fencing epoch.
    pub(crate) fn keep_alive(&mut self, id: i64) -> Option<(i64, u64)> {
        if !self.leases.contains_key(&id) {
            return None;
        }
        let next_epoch = self.alloc_epoch();
        let rec = self.leases.get_mut(&id)?;
        rec.epoch = next_epoch;
        Some((rec.ttl_secs, rec.epoch))
    }

    /// Revokes a lease unconditionally, returning its attached keys in deterministic sorted order.
    pub(crate) fn revoke(&mut self, id: i64) -> Result<Vec<Bytes>, Error> {
        let rec = self.leases.remove(&id).ok_or(Error::LeaseNotFound(id))?;
        Ok(rec.keys.into_iter().collect())
    }

    /// Expires a lease only if its fencing epoch matches `expected_epoch`.
    pub(crate) fn expire(&mut self, id: i64, expected_epoch: u64) -> Option<Vec<Bytes>> {
        if self.leases.get(&id)?.epoch != expected_epoch {
            return None;
        }
        let rec = self.leases.remove(&id)?;
        Some(rec.keys.into_iter().collect())
    }

    pub(crate) fn attach(&mut self, lease_id: i64, key: Bytes) -> Result<(), Error> {
        if lease_id == 0 {
            return Ok(());
        }
        let rec = self.leases.get_mut(&lease_id).ok_or(Error::LeaseNotFound(lease_id))?;
        rec.keys.insert(key);
        Ok(())
    }

    pub(crate) fn detach(&mut self, lease_id: i64, key: &[u8]) {
        if lease_id == 0 {
            return;
        }
        if let Some(rec) = self.leases.get_mut(&lease_id) {
            rec.keys.remove(key);
        }
    }

    pub(crate) fn get(&self, id: i64, include_keys: bool) -> Option<LeaseInfo> {
        let rec = self.leases.get(&id)?;
        Some(LeaseInfo {
            id: rec.id,
            ttl_secs: rec.ttl_secs,
            epoch: rec.epoch,
            keys: if include_keys { rec.keys.iter().cloned().collect() } else { Vec::new() },
        })
    }

    pub(crate) fn list(&self) -> Vec<LeaseInfo> {
        self.leases
            .values()
            .map(|rec| LeaseInfo {
                id: rec.id,
                ttl_secs: rec.ttl_secs,
                epoch: rec.epoch,
                keys: Vec::new(),
            })
            .collect()
    }
}

//! Core MVCC [`Store`] implementation: reads, mutations, compaction, leases, and event replay.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;

use crate::command::{
    Applied, Command, CompactReq, DeleteRangeReq, DeleteRangeResp, LeaseChange, MemberMeta, PutReq,
    PutResp, Reply,
};
use crate::key_index::KeyHistory;
use crate::lease::{LeaseInfo, LeaseTable};
use crate::types::{Error, EventKind, KeyRange, KeyValue, MvccEvent, Revision};

/// Deterministic in-memory MVCC store with full revision history, compaction, and leases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Store {
    pub(crate) revision: i64,
    pub(crate) compacted_rev: i64,
    pub(crate) keys: BTreeMap<Bytes, Arc<KeyHistory>>,
    /// Keys touched at each main revision `>= compacted_rev`, for fast historical watch replay.
    pub(crate) rev_index: BTreeMap<i64, Vec<Bytes>>,
    pub(crate) leases: LeaseTable,
    pub(crate) alarms: BTreeSet<(u64, u8)>,
    pub(crate) member_meta: BTreeMap<u32, MemberMeta>,
    pub(crate) next_member_id: u32,
    pub(crate) pending_reconfigs: Vec<(u64, Vec<u32>)>,
    pub(crate) approx_bytes: usize,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

impl Store {
    /// Creates an empty MVCC store starting at revision `1` (matching etcd v3).
    #[must_use]
    pub fn new() -> Self {
        Self {
            revision: 1,
            compacted_rev: 0,
            keys: BTreeMap::new(),
            rev_index: BTreeMap::new(),
            leases: LeaseTable::default(),
            alarms: BTreeSet::new(),
            member_meta: BTreeMap::new(),
            next_member_id: 0,
            pending_reconfigs: Vec::new(),
            approx_bytes: 0,
        }
    }

    /// Current global revision (starts at `1`).
    #[must_use]
    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// Highest compacted revision (`0` if never compacted).
    #[must_use]
    pub fn compacted_revision(&self) -> i64 {
        self.compacted_rev
    }

    /// Approximate in-memory bytes used by live + historical key-value data (O(1)).
    #[must_use]
    pub fn approx_size_bytes(&self) -> i64 {
        i64::try_from(self.approx_bytes).unwrap_or(i64::MAX)
    }

    /// Returns `true` if any replicated `NOSPACE` alarm (alarm type `1`) is currently active.
    #[must_use]
    pub fn has_nospace_alarm(&self) -> bool {
        self.alarms.iter().any(|&(_, alarm)| alarm == 1)
    }

    /// Applies one committed [`Command`] deterministically.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] for validation or domain failures without mutating store state.
    pub fn apply(&mut self, cmd: &Command) -> Result<Applied, Error> {
        match cmd {
            Command::Put(req) => {
                if req.key.is_empty() {
                    return Err(Error::EmptyKey);
                }
                if self.has_nospace_alarm() {
                    return Err(Error::NoSpace);
                }
                let next_rev = self.revision + 1;
                let (resp, ev) = self.put_at(req, next_rev, 0)?;
                self.revision = next_rev;
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::Put(resp),
                    events: vec![ev],
                    lease_change: None,
                    compacted_rev: None,
                })
            }
            Command::DeleteRange(req) => {
                if req.key.is_empty() {
                    return Err(Error::EmptyKey);
                }
                let range = KeyRange::new(req.key.clone(), req.range_end.clone());
                if self.live_kvs_in_range(&range).is_empty() {
                    return Ok(Applied {
                        revision: self.revision,
                        reply: Reply::DeleteRange(DeleteRangeResp {
                            revision: self.revision,
                            deleted: 0,
                            prev_kvs: Vec::new(),
                        }),
                        events: Vec::new(),
                        lease_change: None,
                        compacted_rev: None,
                    });
                }
                let next_rev = self.revision + 1;
                let mut sub = 0;
                let (resp, events) = self.delete_range_at(req, next_rev, &mut sub)?;
                self.revision = next_rev;
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::DeleteRange(resp),
                    events,
                    lease_change: None,
                    compacted_rev: None,
                })
            }
            Command::Txn(req) => {
                let (resp, events) = self.eval_txn(req)?;
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::Txn(resp),
                    events,
                    lease_change: None,
                    compacted_rev: None,
                })
            }
            Command::Compact(CompactReq { revision }) => {
                self.compact(*revision)?;
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::Compact { revision: self.revision },
                    events: Vec::new(),
                    lease_change: None,
                    compacted_rev: Some(self.compacted_rev),
                })
            }
            Command::LeaseGrant { id, ttl_secs } => {
                let (assigned, epoch) = self.leases.grant(*id, *ttl_secs)?;
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::LeaseGrant {
                        revision: self.revision,
                        id: assigned,
                        ttl_secs: *ttl_secs,
                        epoch,
                    },
                    events: Vec::new(),
                    lease_change: Some(LeaseChange::Active {
                        id: assigned,
                        ttl_secs: *ttl_secs,
                        epoch,
                    }),
                    compacted_rev: None,
                })
            }
            Command::LeaseRevoke { id } => {
                let attached = self.leases.revoke(*id)?;
                let events = self.delete_attached_keys(attached);
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::LeaseRevoke { revision: self.revision },
                    events,
                    lease_change: Some(LeaseChange::Removed { id: *id }),
                    compacted_rev: None,
                })
            }
            Command::LeaseKeepAlive { id } => {
                let (ttl_secs, epoch, change) = match self.leases.keep_alive(*id) {
                    Some((ttl, ep)) => {
                        (ttl, ep, Some(LeaseChange::Active { id: *id, ttl_secs: ttl, epoch: ep }))
                    }
                    None => (0, 0, None),
                };
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::LeaseKeepAlive {
                        revision: self.revision,
                        id: *id,
                        ttl_secs,
                        epoch,
                    },
                    events: Vec::new(),
                    lease_change: change,
                    compacted_rev: None,
                })
            }
            Command::LeaseExpire { id, expected_epoch } => {
                let Some(attached) = self.leases.expire(*id, *expected_epoch) else {
                    return Ok(Applied {
                        revision: self.revision,
                        reply: Reply::LeaseExpire { revision: self.revision, expired: false },
                        events: Vec::new(),
                        lease_change: None,
                        compacted_rev: None,
                    });
                };
                let events = self.delete_attached_keys(attached);
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::LeaseExpire { revision: self.revision, expired: true },
                    events,
                    lease_change: Some(LeaseChange::Removed { id: *id }),
                    compacted_rev: None,
                })
            }
            Command::AlarmActivate { member_id, alarm } => {
                let alarms = if *alarm == 0 {
                    Vec::new()
                } else {
                    self.alarms.insert((*member_id, *alarm));
                    vec![(*member_id, *alarm)]
                };
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::Alarm { revision: self.revision, alarms },
                    events: Vec::new(),
                    lease_change: None,
                    compacted_rev: None,
                })
            }
            Command::AlarmDeactivate { member_id, alarm } => {
                let removed: Vec<(u64, u8)> = self
                    .alarms
                    .iter()
                    .copied()
                    .filter(|&(m, a)| {
                        (*member_id == 0 || m == *member_id) && (*alarm == 0 || a == *alarm)
                    })
                    .collect();
                for item in &removed {
                    self.alarms.remove(item);
                }
                Ok(Applied {
                    revision: self.revision,
                    reply: Reply::Alarm { revision: self.revision, alarms: removed },
                    events: Vec::new(),
                    lease_change: None,
                    compacted_rev: None,
                })
            }
            Command::MemberMetaUpsert { id, meta } => Ok(self.apply_member_upsert(*id, meta)),
            Command::MemberMetaRemove { id } => Ok(self.apply_member_remove(*id)),
            Command::MemberAdd { min_id, meta } => Ok(self.apply_member_add(*min_id, meta)),
        }
    }

    /// Replicated cluster member metadata indexed by internal node ID.
    #[must_use]
    pub fn member_meta(&self) -> &BTreeMap<u32, MemberMeta> {
        &self.member_meta
    }

    /// Lists all active replicated alarms as `(member_id, alarm_type)` pairs.
    #[must_use]
    pub fn alarms(&self) -> Vec<(u64, u8)> {
        self.alarms.iter().copied().collect()
    }

    /// Queries lease details (and optionally attached keys).
    #[must_use]
    pub fn lease_info(&self, id: i64, include_keys: bool) -> Option<LeaseInfo> {
        self.leases.get(id, include_keys)
    }

    /// Lists all active leases.
    #[must_use]
    pub fn list_leases(&self) -> Vec<LeaseInfo> {
        self.leases.list()
    }

    /// Replays historical events matching `range` for revisions in `[start_rev, self.revision]`.
    ///
    /// Returns `(revision, events)` per revision that produced at least one matching event.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Compacted`] if `start_rev < self.compacted_rev`.
    pub fn events_since(
        &self,
        start_rev: i64,
        range: &KeyRange,
        want_prev: bool,
    ) -> Result<Vec<(i64, Vec<MvccEvent>)>, Error> {
        if start_rev < self.compacted_rev {
            return Err(Error::Compacted { compacted_rev: self.compacted_rev });
        }
        let mut batches = Vec::new();
        for (&rev, keys) in self.rev_index.range(start_rev..=self.revision) {
            let mut rev_events = Vec::new();
            for key in keys {
                if !range.matches(key) {
                    continue;
                }
                if let Some(hist) = self.keys.get(key) {
                    rev_events.extend(hist.events_at(key, rev, want_prev));
                }
            }
            if !rev_events.is_empty() {
                batches.push((rev, rev_events));
            }
        }
        Ok(batches)
    }

    pub(crate) fn kv_at(&self, key: &[u8], rev: i64) -> Option<&KeyValue> {
        self.keys.get(key)?.get_at(rev)
    }

    pub(crate) fn live_kvs_in_range(&self, range: &KeyRange) -> Vec<&KeyValue> {
        let Some(bounds) = range.btree_bounds() else {
            return Vec::new();
        };
        self.keys.range(bounds).filter_map(|(_, hist)| hist.latest()).collect()
    }

    pub(crate) fn live_kvs_in_range_at(&self, range: &KeyRange, rev: i64) -> Vec<&KeyValue> {
        let Some(bounds) = range.btree_bounds() else {
            return Vec::new();
        };
        self.keys.range(bounds).filter_map(|(_, hist)| hist.get_at(rev)).collect()
    }

    pub(crate) fn put_at(
        &mut self,
        req: &PutReq,
        main_rev: i64,
        sub_rev: i64,
    ) -> Result<(PutResp, MvccEvent), Error> {
        let prev = self.keys.get(&req.key).and_then(|h| h.latest()).cloned();
        if (req.ignore_value || req.ignore_lease) && prev.is_none() {
            return Err(Error::KeyNotFound);
        }

        let target_lease =
            if req.ignore_lease { prev.as_ref().map_or(0, |p| p.lease) } else { req.lease };
        if target_lease != 0 && !self.leases.contains(target_lease) {
            return Err(Error::LeaseNotFound(target_lease));
        }

        let target_value = if req.ignore_value {
            prev.as_ref().map_or_else(Bytes::new, |p| p.value.clone())
        } else {
            req.value.clone()
        };

        if let Some(prev_kv) = &prev
            && prev_kv.lease != target_lease
        {
            self.leases.detach(prev_kv.lease, &req.key);
        }
        if target_lease != 0 {
            self.leases.attach(target_lease, req.key.clone())?;
        }

        let (create_revision, version) = match &prev {
            Some(p) => (p.create_revision, p.version + 1),
            None => (main_rev, 1),
        };
        let kv = KeyValue {
            key: req.key.clone(),
            create_revision,
            mod_revision: main_rev,
            version,
            value: target_value,
            lease: target_lease,
        };
        let is_new_key = !self.keys.contains_key(&req.key);
        let added_bytes = (if is_new_key { req.key.len() } else { 0 })
            .saturating_add(48)
            .saturating_add(kv.value.len());
        Arc::make_mut(self.keys.entry(req.key.clone()).or_default())
            .push_put(Revision::new(main_rev, sub_rev), kv.clone());
        self.approx_bytes = self.approx_bytes.saturating_add(added_bytes);
        self.rev_index.entry(main_rev).or_default().push(req.key.clone());

        let event = MvccEvent { kind: EventKind::Put, kv, prev_kv: prev.clone() };
        let resp = PutResp { revision: main_rev, prev_kv: if req.prev_kv { prev } else { None } };
        Ok((resp, event))
    }

    pub(crate) fn delete_range_at(
        &mut self,
        req: &DeleteRangeReq,
        main_rev: i64,
        sub_rev: &mut i64,
    ) -> Result<(DeleteRangeResp, Vec<MvccEvent>), Error> {
        let range = KeyRange::new(req.key.clone(), req.range_end.clone());
        let to_delete: Vec<KeyValue> =
            self.live_kvs_in_range(&range).into_iter().cloned().collect();
        let mut prev_kvs =
            if req.prev_kv { Vec::with_capacity(to_delete.len()) } else { Vec::new() };
        let mut events = Vec::with_capacity(to_delete.len());

        for prev in &to_delete {
            self.leases.detach(prev.lease, &prev.key);
            if let Some(hist) = self.keys.get_mut(&prev.key) {
                Arc::make_mut(hist).push_delete(Revision::new(main_rev, *sub_rev));
                self.approx_bytes = self.approx_bytes.saturating_add(48);
            }
            *sub_rev += 1;
            self.rev_index.entry(main_rev).or_default().push(prev.key.clone());
            events.push(MvccEvent {
                kind: EventKind::Delete,
                kv: KeyValue {
                    key: prev.key.clone(),
                    create_revision: 0,
                    mod_revision: main_rev,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                },
                prev_kv: Some(prev.clone()),
            });
            if req.prev_kv {
                prev_kvs.push(prev.clone());
            }
        }

        let deleted = i64::try_from(to_delete.len()).unwrap_or(i64::MAX);
        Ok((DeleteRangeResp { revision: main_rev, deleted, prev_kvs }, events))
    }

    fn delete_attached_keys(&mut self, attached: Vec<Bytes>) -> Vec<MvccEvent> {
        let live: Vec<KeyValue> =
            attached.into_iter().filter_map(|k| self.keys.get(&k)?.latest().cloned()).collect();
        if live.is_empty() {
            return Vec::new();
        }
        let next_rev = self.revision + 1;
        let mut events = Vec::with_capacity(live.len());
        for (idx, prev) in live.into_iter().enumerate() {
            let sub = i64::try_from(idx).unwrap_or(i64::MAX);
            if let Some(hist) = self.keys.get_mut(&prev.key) {
                Arc::make_mut(hist).push_delete(Revision::new(next_rev, sub));
                self.approx_bytes = self.approx_bytes.saturating_add(48);
            }
            self.rev_index.entry(next_rev).or_default().push(prev.key.clone());
            events.push(MvccEvent {
                kind: EventKind::Delete,
                kv: KeyValue {
                    key: prev.key.clone(),
                    create_revision: 0,
                    mod_revision: next_rev,
                    version: 0,
                    value: Bytes::new(),
                    lease: 0,
                },
                prev_kv: Some(prev),
            });
        }
        self.revision = next_rev;
        events
    }

    fn compact(&mut self, rev: i64) -> Result<(), Error> {
        if rev > self.revision {
            return Err(Error::FutureRevision { current_rev: self.revision });
        }
        if rev <= self.compacted_rev {
            return Err(Error::Compacted { compacted_rev: self.compacted_rev });
        }
        self.compacted_rev = rev;
        self.rev_index = self.rev_index.split_off(&rev);
        let mut reclaimed = 0usize;
        self.keys.retain(|k, hist| {
            if !hist.needs_compact(rev) {
                return true;
            }
            let before = hist.entries_approx_bytes();
            let empty = Arc::make_mut(hist).compact(rev);
            let after = hist.entries_approx_bytes();
            reclaimed = reclaimed.saturating_add(before.saturating_sub(after));
            if empty {
                reclaimed = reclaimed.saturating_add(k.len());
            }
            !empty
        });
        self.approx_bytes = self.approx_bytes.saturating_sub(reclaimed);
        Ok(())
    }
}

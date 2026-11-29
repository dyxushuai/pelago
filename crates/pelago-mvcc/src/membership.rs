//! Deterministic cluster member registry and reconfiguration activation helpers on [`Store`].

use crate::command::{Applied, MemberMeta, Reply};
use crate::store::Store;

impl Store {
    /// Next monotonic internal member ID that will be allocated (never reuses removed IDs).
    #[must_use]
    pub fn next_member_id(&self) -> u32 {
        self.next_member_id
    }

    /// Deterministically allocates a fresh monotonic member ID `>= min_id`, stores its metadata,
    /// and advances `next_member_id`.
    pub(crate) fn apply_member_add(&mut self, min_id: u32, meta: &MemberMeta) -> Applied {
        let max_existing = self.member_meta.keys().next_back().map_or(0, |&k| k.saturating_add(1));
        let allocated = self.next_member_id.max(min_id).max(max_existing);
        self.next_member_id = allocated.saturating_add(1);
        let mut stored = meta.clone();
        if stored.name.trim().is_empty() {
            stored.name = format!("node-{allocated}");
        }
        self.member_meta.insert(allocated, stored.clone());
        Applied {
            revision: self.revision,
            reply: Reply::MemberAdd { revision: self.revision, id: allocated, meta: stored },
            events: Vec::new(),
            lease_change: None,
            compacted_rev: None,
        }
    }

    pub(crate) fn apply_member_upsert(&mut self, id: u32, meta: &MemberMeta) -> Applied {
        self.next_member_id = self.next_member_id.max(id.saturating_add(1));
        self.member_meta.insert(id, meta.clone());
        Applied {
            revision: self.revision,
            reply: Reply::MemberMeta { revision: self.revision },
            events: Vec::new(),
            lease_change: None,
            compacted_rev: None,
        }
    }

    pub(crate) fn apply_member_remove(&mut self, id: u32) -> Applied {
        self.next_member_id = self.next_member_id.max(id.saturating_add(1));
        self.member_meta.remove(&id);
        Applied {
            revision: self.revision,
            reply: Reply::MemberMeta { revision: self.revision },
            events: Vec::new(),
            lease_change: None,
            compacted_rev: None,
        }
    }

    /// Returns whether `id` is part of any pending scheduled reconfiguration voter set.
    #[must_use]
    pub fn is_pending_voter(&self, id: u32) -> bool {
        self.pending_reconfigs.iter().any(|(_, voters)| voters.contains(&id))
    }

    /// Records a committed consensus reconfiguration that will take effect at slot `from_slot`.
    ///
    /// Persisted in snapshots so every replica (including restarted or snapshot-installed nodes)
    /// applies the exact same learner promotion and departed-voter cleanup at `from_slot`.
    pub fn schedule_reconfig(&mut self, from_slot: u64, voters: Vec<u32>) {
        if let Some(&max_id) = voters.iter().max() {
            self.next_member_id = self.next_member_id.max(max_id.saturating_add(1));
        }
        if let Some(existing) = self.pending_reconfigs.iter_mut().find(|(s, _)| *s == from_slot) {
            existing.1 = voters;
            return;
        }
        let pos = self.pending_reconfigs.partition_point(|(s, _)| *s < from_slot);
        self.pending_reconfigs.insert(pos, (from_slot, voters));
    }

    /// Applies every scheduled reconfiguration whose activation slot `<= applied`.
    ///
    /// Promotes any learner present in the activated voting set (`is_learner = false`), removes
    /// any former voter absent from the activated voting set from `member_meta`, and returns
    /// `(activated, removed_meta_ids)` so callers can always prune departed bootstrap voters too.
    pub fn activate_reconfigs_through(&mut self, applied: u64) -> (bool, Vec<u32>) {
        let mut activated = false;
        let mut removed = Vec::new();
        while self.pending_reconfigs.first().is_some_and(|(from, _)| *from <= applied) {
            activated = true;
            let (_, voters) = self.pending_reconfigs.remove(0);
            if let Some(&max_id) = voters.iter().max() {
                self.next_member_id = self.next_member_id.max(max_id.saturating_add(1));
            }
            for &id in &voters {
                if let Some(meta) = self.member_meta.get_mut(&id) {
                    meta.is_learner = false;
                }
            }
            let gone: Vec<u32> = self
                .member_meta
                .iter()
                .filter_map(|(&id, meta)| (!meta.is_learner && !voters.contains(&id)).then_some(id))
                .collect();
            for id in gone {
                self.member_meta.remove(&id);
                if !removed.contains(&id) {
                    removed.push(id);
                }
            }
        }
        (activated, removed)
    }
}

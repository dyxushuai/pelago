//! Local lease deadline tracker that proposes epoch-fenced `LeaseExpire` commands.
//!
//! Safety never depends on this schedule's wall clock: `pelago-mvcc` only expires a lease
//! if its deterministic `epoch` still matches `expected_epoch`.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use pelago_mvcc::{LeaseChange, LeaseInfo, MAX_LEASE_TTL};

/// Minimum delay before re-proposing an expiration for the same `(lease_id, epoch)`.
const RETRY_COOLDOWN: Duration = Duration::from_millis(500);

fn deadline_for(now: Instant, ttl_secs: i64) -> Instant {
    let clamped = ttl_secs.clamp(1, MAX_LEASE_TTL);
    let secs = u64::try_from(clamped).unwrap_or(1);
    now.checked_add(Duration::from_secs(secs)).unwrap_or(now)
}

#[derive(Debug, Default)]
pub(crate) struct LeaseSchedule {
    /// Active lease deadlines: `lease_id -> (epoch, local_deadline, ttl_secs)`.
    deadlines: BTreeMap<i64, (u64, Instant, i64)>,
    /// Last attempt timestamp for `(lease_id, epoch)` to avoid proposal spam.
    proposed: HashMap<i64, (u64, Instant)>,
}

impl LeaseSchedule {
    /// Seeds deadlines from existing leases after restart or snapshot install.
    pub(crate) fn seed(&mut self, leases: &[LeaseInfo], now: Instant) {
        self.deadlines.clear();
        self.proposed.clear();
        for lease in leases {
            self.deadlines
                .insert(lease.id, (lease.epoch, deadline_for(now, lease.ttl_secs), lease.ttl_secs));
        }
    }

    /// Updates local tracking from a committed [`LeaseChange`].
    pub(crate) fn on_change(&mut self, change: LeaseChange, now: Instant) {
        match change {
            LeaseChange::Active { id, ttl_secs, epoch } => {
                self.deadlines.insert(id, (epoch, deadline_for(now, ttl_secs), ttl_secs));
                self.proposed.remove(&id);
            }
            LeaseChange::Removed { id } => {
                self.deadlines.remove(&id);
                self.proposed.remove(&id);
            }
        }
    }

    /// Returns `(lease_id, expected_epoch)` pairs that are due for expiration at `now`.
    pub(crate) fn due_expirations(&mut self, now: Instant) -> Vec<(i64, u64)> {
        let mut due = Vec::new();
        for (&id, &(epoch, deadline, _)) in &self.deadlines {
            if now < deadline {
                continue;
            }
            if let Some(&(prev_ep, at)) = self.proposed.get(&id)
                && prev_ep == epoch
                && now.saturating_duration_since(at) < RETRY_COOLDOWN
            {
                continue;
            }
            self.proposed.insert(id, (epoch, now));
            due.push((id, epoch));
        }
        due
    }

    /// Remaining advisory TTL in whole seconds for `LeaseTimeToLive`.
    pub(crate) fn remaining_ttl_secs(&self, id: i64, now: Instant) -> Option<i64> {
        let &(_, deadline, _) = self.deadlines.get(&id)?;
        let rem = deadline.saturating_duration_since(now);
        Some(i64::try_from(rem.as_secs()).unwrap_or(i64::MAX))
    }

    /// Earliest instant when any lease deadline or retry becomes due.
    pub(crate) fn next_deadline(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        for (&id, &(epoch, deadline, _)) in &self.deadlines {
            let target = if now < deadline {
                deadline
            } else if let Some(&(prev_ep, at)) = self.proposed.get(&id)
                && prev_ep == epoch
            {
                at + RETRY_COOLDOWN
            } else {
                now
            };
            earliest = Some(earliest.map_or(target, |e| e.min(target)));
        }
        earliest
    }
}

//! Local lease deadline tracker that proposes epoch-fenced `LeaseExpire` commands.
//!
//! Safety never depends on this schedule's wall clock: `pelago-mvcc` only expires a lease
//! if its deterministic `epoch` still matches `expected_epoch`.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use pelago_mvcc::{LeaseChange, LeaseInfo, MAX_LEASE_TTL};

/// Minimum delay before re-proposing an expiration for the same `(lease_id, epoch)`.
const RETRY_COOLDOWN: Duration = Duration::from_millis(500);

fn deadline_for(now: Instant, ttl_secs: i64) -> Instant {
    let clamped = ttl_secs.clamp(1, MAX_LEASE_TTL);
    let secs = u64::try_from(clamped).unwrap_or(1);
    now.checked_add(Duration::from_secs(secs)).unwrap_or(now)
}

#[derive(Clone, Copy, Debug)]
struct LeaseEntry {
    epoch: u64,
    deadline: Instant,
    wake: Instant,
}

#[derive(Debug, Default)]
pub(crate) struct LeaseSchedule {
    deadlines: HashMap<i64, LeaseEntry>,
    by_wake: BTreeSet<(Instant, i64)>,
}

impl LeaseSchedule {
    /// Seeds deadlines from existing leases after restart or snapshot install.
    pub(crate) fn seed(&mut self, leases: &[LeaseInfo], now: Instant) {
        self.deadlines.clear();
        self.by_wake.clear();
        for lease in leases {
            let deadline = deadline_for(now, lease.ttl_secs);
            self.deadlines
                .insert(lease.id, LeaseEntry { epoch: lease.epoch, deadline, wake: deadline });
            self.by_wake.insert((deadline, lease.id));
        }
    }

    /// Updates local tracking from a committed [`LeaseChange`].
    pub(crate) fn on_change(&mut self, change: LeaseChange, now: Instant) {
        match change {
            LeaseChange::Active { id, ttl_secs, epoch } => {
                let deadline = deadline_for(now, ttl_secs);
                if let Some(prev) =
                    self.deadlines.insert(id, LeaseEntry { epoch, deadline, wake: deadline })
                {
                    self.by_wake.remove(&(prev.wake, id));
                }
                self.by_wake.insert((deadline, id));
            }
            LeaseChange::Removed { id } => {
                if let Some(prev) = self.deadlines.remove(&id) {
                    self.by_wake.remove(&(prev.wake, id));
                }
            }
        }
    }

    /// Returns `(lease_id, expected_epoch)` pairs that are due for expiration at `now`.
    pub(crate) fn due_expirations(&mut self, now: Instant) -> Vec<(i64, u64)> {
        let mut due = Vec::new();
        while let Some(&(wake, id)) = self.by_wake.first() {
            if now < wake {
                break;
            }
            self.by_wake.pop_first();
            let Some(entry) = self.deadlines.get_mut(&id) else {
                continue;
            };
            entry.wake = now + RETRY_COOLDOWN;
            self.by_wake.insert((entry.wake, id));
            due.push((id, entry.epoch));
        }
        due
    }

    /// Remaining advisory TTL in whole seconds for `LeaseTimeToLive`.
    pub(crate) fn remaining_ttl_secs(&self, id: i64, now: Instant) -> Option<i64> {
        let entry = self.deadlines.get(&id)?;
        let rem = entry.deadline.saturating_duration_since(now);
        Some(i64::try_from(rem.as_secs()).unwrap_or(i64::MAX))
    }

    /// Earliest instant when any lease deadline or retry becomes due.
    pub(crate) fn next_deadline(&self, _now: Instant) -> Option<Instant> {
        self.by_wake.first().map(|&(wake, _)| wake)
    }
}

//! Local lease deadline tracker that proposes epoch-fenced `LeaseExpire` commands.
//!
//! Safety never depends on this schedule's wall clock: `pelago-mvcc` only expires a lease
//! if its deterministic `epoch` still matches `expected_epoch`.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use tokio::time::Instant;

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

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum SchedOp {
        Active { id: i64, ttl: i64, epoch: u64 },
        Removed { id: i64 },
        Seed { leases: Vec<(i64, i64, u64)> },
        AdvanceMs(u64),
    }

    fn ttl_strat() -> impl Strategy<Value = i64> {
        prop_oneof![Just(i64::MIN), Just(0), 1i64..=10, Just(MAX_LEASE_TTL), Just(i64::MAX),]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn p11_lease_schedule_index_consistency_and_ttl_clamping(
            ops in prop::collection::vec(
                prop_oneof![
                    (1i64..=8, ttl_strat(), 1u64..100).prop_map(|(id, ttl, epoch)| SchedOp::Active { id, ttl, epoch }),
                    (1i64..=8).prop_map(|id| SchedOp::Removed { id }),
                    prop::collection::vec((1i64..=6, ttl_strat(), 1u64..50), 0..5).prop_map(|leases| SchedOp::Seed { leases }),
                    (0u64..3000).prop_map(SchedOp::AdvanceMs),
                ],
                1..60
            )
        ) {
            let mut sched = LeaseSchedule::default();
            let mut now = Instant::now();
            for op in ops {
                match op {
                    SchedOp::Active { id, ttl, epoch } => {
                        sched.on_change(LeaseChange::Active { id, ttl_secs: ttl, epoch }, now);
                    }
                    SchedOp::Removed { id } => {
                        sched.on_change(LeaseChange::Removed { id }, now);
                    }
                    SchedOp::Seed { leases } => {
                        // Deduplicate IDs so seed models Store::list_leases (unique keys).
                        let mut seen = std::collections::HashSet::new();
                        let infos: Vec<LeaseInfo> = leases
                            .into_iter()
                            .filter(|(id, _, _)| seen.insert(*id))
                            .map(|(id, ttl_secs, epoch)| LeaseInfo { id, ttl_secs, epoch, keys: Vec::new() })
                            .collect();
                        sched.seed(&infos, now);
                    }
                    SchedOp::AdvanceMs(dt) => {
                        now += Duration::from_millis(dt);
                        let due = sched.due_expirations(now);
                        // Immediately calling due_expirations again at the same instant returns empty (cooldown).
                        if !due.is_empty() {
                            prop_assert!(sched.due_expirations(now).is_empty());
                        }
                    }
                }
                // Strict bijection invariant between `deadlines` and `by_wake`.
                prop_assert_eq!(sched.deadlines.len(), sched.by_wake.len());
                for (&id, entry) in &sched.deadlines {
                    prop_assert!(sched.by_wake.contains(&(entry.wake, id)));
                    prop_assert!(sched.remaining_ttl_secs(id, now).is_some());
                }
                prop_assert_eq!(
                    sched.next_deadline(now),
                    sched.deadlines.values().map(|e| e.wake).min()
                );
            }
        }
    }
}

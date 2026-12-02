//! Automatic periodic and revision-based MVCC compaction scheduler.

use std::collections::VecDeque;
use std::time::Duration;

use tokio::time::Instant;

/// Automatic MVCC compaction policy (matching upstream etcd v3 modes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoCompaction {
    /// Retain historical revisions created within the last `retention` duration.
    Periodic {
        /// Retention window duration (must be non-zero to compact).
        retention: Duration,
    },
    /// Retain the last `keep_revisions` revisions (`compact_rev = current_rev - keep_revisions`).
    Revision {
        /// Number of most recent revisions to retain (`> 0`).
        keep_revisions: i64,
    },
}

const REVISION_CHECK_INTERVAL: Duration = Duration::from_millis(200);

pub(crate) struct AutoCompactor {
    policy: Option<AutoCompaction>,
    sample_interval: Duration,
    last_check: Instant,
    samples: VecDeque<(Instant, i64)>,
    pending_periodic_target: Option<i64>,
    in_flight: bool,
}

impl AutoCompactor {
    pub(crate) fn new(policy: Option<AutoCompaction>, now: Instant, initial_rev: i64) -> Self {
        let sample_interval = match policy {
            Some(AutoCompaction::Periodic { retention }) if !retention.is_zero() => (retention
                / 10)
                .clamp(Duration::from_millis(50), Duration::from_secs(60))
                .min(retention),
            _ => REVISION_CHECK_INTERVAL,
        };
        let mut samples = VecDeque::new();
        if matches!(policy, Some(AutoCompaction::Periodic { retention }) if !retention.is_zero()) {
            samples.push_back((now, initial_rev));
        }
        Self {
            policy,
            sample_interval,
            last_check: now,
            samples,
            pending_periodic_target: None,
            in_flight: false,
        }
    }

    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        let enabled = match self.policy {
            Some(AutoCompaction::Periodic { retention }) => !retention.is_zero(),
            Some(AutoCompaction::Revision { keep_revisions }) => keep_revisions > 0,
            None => false,
        };
        if !enabled || self.in_flight {
            return None;
        }
        Some(self.last_check + self.sample_interval)
    }

    /// Advances sampling state on every node (preventing timer busy-spins on followers and keeping
    /// periodic retention history warm across leadership changes) and returns a compaction target
    /// only when `can_propose` is true.
    pub(crate) fn tick(
        &mut self,
        now: Instant,
        current_rev: i64,
        compacted_rev: i64,
        can_propose: bool,
    ) -> Option<i64> {
        if self.in_flight {
            return None;
        }
        match self.policy? {
            AutoCompaction::Periodic { retention } => {
                if retention.is_zero() {
                    return None;
                }
                if now.saturating_duration_since(self.last_check) >= self.sample_interval {
                    self.last_check = now;
                    self.samples.push_back((now, current_rev));
                }
                while let Some(&(ts, rev)) = self.samples.front() {
                    if now.saturating_duration_since(ts) >= retention {
                        self.pending_periodic_target =
                            Some(self.pending_periodic_target.map_or(rev, |p| p.max(rev)));
                        self.samples.pop_front();
                    } else {
                        break;
                    }
                }
                if !can_propose {
                    return None;
                }
                let rev = self.pending_periodic_target.take()?;
                if rev > compacted_rev && rev <= current_rev {
                    self.in_flight = true;
                    Some(rev)
                } else {
                    None
                }
            }
            AutoCompaction::Revision { keep_revisions } => {
                if keep_revisions <= 0 {
                    return None;
                }
                if now.saturating_duration_since(self.last_check) < self.sample_interval {
                    return None;
                }
                self.last_check = now;
                if !can_propose {
                    return None;
                }
                let target = current_rev.saturating_sub(keep_revisions);
                if target > compacted_rev && target > 0 {
                    self.in_flight = true;
                    Some(target)
                } else {
                    None
                }
            }
        }
    }

    pub(crate) fn on_finished(&mut self) {
        self.in_flight = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn periodic_compactor_retains_window_and_advances() {
        let t0 = Instant::now();
        let mut c = AutoCompactor::new(
            Some(AutoCompaction::Periodic { retention: Duration::from_millis(200) }),
            t0,
            1,
        );
        assert_eq!(c.tick(t0 + Duration::from_millis(100), 10, 0, true), None);
        assert_eq!(c.tick(t0 + Duration::from_millis(200), 20, 0, true), Some(1));
        assert_eq!(c.tick(t0 + Duration::from_millis(300), 20, 1, true), None);
        c.on_finished();
        assert_eq!(c.tick(t0 + Duration::from_millis(310), 25, 1, true), Some(10));
    }

    #[test]
    fn follower_advances_deadline_without_spinning_and_preserves_failover_target() {
        let t0 = Instant::now();
        let mut c = AutoCompactor::new(
            Some(AutoCompaction::Periodic { retention: Duration::from_millis(200) }),
            t0,
            1,
        );
        let t1 = t0 + Duration::from_millis(100);
        assert_eq!(c.tick(t1, 10, 0, false), None);
        assert!(c.next_deadline().expect("deadline") > t1);
        let t2 = t0 + Duration::from_millis(200);
        assert_eq!(c.tick(t2, 20, 0, false), None);
        assert!(c.next_deadline().expect("deadline") > t2);
        assert_eq!(c.tick(t2 + Duration::from_millis(10), 20, 0, true), Some(1));
    }

    #[test]
    fn revision_compactor_keeps_last_n_revisions_and_advances_on_follower() {
        let t0 = Instant::now();
        let mut c = AutoCompactor::new(Some(AutoCompaction::Revision { keep_revisions: 5 }), t0, 1);
        let t1 = t0 + Duration::from_millis(250);
        assert_eq!(c.tick(t1, 5, 0, false), None);
        assert!(c.next_deadline().expect("deadline") > t1);
        assert_eq!(c.tick(t0 + Duration::from_millis(500), 12, 0, true), Some(7));
        c.on_finished();
        assert_eq!(c.tick(t0 + Duration::from_millis(800), 12, 7, true), None);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

        #[test]
        fn p10_auto_compactor_monotonic_and_no_spin(
            is_periodic in proptest::prelude::any::<bool>(),
            param in 50u64..1000,
            steps in proptest::prelude::prop::collection::vec(
                (1u64..400, 0i64..20, proptest::prelude::any::<bool>(), proptest::prelude::any::<bool>()),
                1..40
            ),
        ) {
            let t0 = Instant::now();
            let policy = if is_periodic {
                AutoCompaction::Periodic { retention: Duration::from_millis(param) }
            } else {
                AutoCompaction::Revision { keep_revisions: (param % 25 + 1) as i64 }
            };
            let mut comp = AutoCompactor::new(Some(policy), t0, 1);
            let mut now = t0;
            let mut rev = 1i64;
            let mut compacted = 0i64;
            let mut last_target = 0i64;
            let mut inflight = false;

            for (dt_ms, rev_delta, can_propose, finish_prev) in steps {
                now += Duration::from_millis(dt_ms);
                rev += rev_delta;
                if finish_prev && inflight {
                    comp.on_finished();
                    inflight = false;
                }
                let out = comp.tick(now, rev, compacted, can_propose);
                if let Some(target) = out {
                    proptest::prop_assert!(!inflight, "proposed while in_flight");
                    proptest::prop_assert!(can_propose);
                    proptest::prop_assert!(target > compacted && target <= rev);
                    proptest::prop_assert!(target >= last_target);
                    last_target = target;
                    compacted = target;
                    inflight = true;
                } else if let Some(dl) = comp.next_deadline() {
                    proptest::prop_assert!(dl > now, "deadline {dl:?} not strictly after {now:?} (spin risk)");
                }
            }
        }
    }
}

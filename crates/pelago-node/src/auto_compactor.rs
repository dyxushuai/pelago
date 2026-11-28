//! Automatic periodic and revision-based MVCC compaction scheduler.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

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
        Self { policy, sample_interval, last_check: now, samples, in_flight: false }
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

    pub(crate) fn due_target(
        &mut self,
        now: Instant,
        current_rev: i64,
        compacted_rev: i64,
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
                let mut target: Option<i64> = None;
                while let Some(&(ts, rev)) = self.samples.front() {
                    if now.saturating_duration_since(ts) >= retention {
                        target = Some(rev);
                        self.samples.pop_front();
                    } else {
                        break;
                    }
                }
                let rev = target?;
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
        assert_eq!(c.due_target(t0 + Duration::from_millis(100), 10, 0), None);
        assert_eq!(c.due_target(t0 + Duration::from_millis(200), 20, 0), Some(1));
        assert_eq!(c.due_target(t0 + Duration::from_millis(300), 20, 1), None);
        c.on_finished();
        assert_eq!(c.due_target(t0 + Duration::from_millis(310), 25, 1), Some(10));
    }

    #[test]
    fn revision_compactor_keeps_last_n_revisions() {
        let t0 = Instant::now();
        let mut c = AutoCompactor::new(Some(AutoCompaction::Revision { keep_revisions: 5 }), t0, 1);
        assert_eq!(c.due_target(t0 + Duration::from_millis(250), 5, 0), None);
        assert_eq!(c.due_target(t0 + Duration::from_millis(500), 12, 0), Some(7));
        c.on_finished();
        assert_eq!(c.due_target(t0 + Duration::from_millis(800), 12, 7), None);
    }
}

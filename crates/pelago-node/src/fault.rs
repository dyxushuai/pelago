//! Fault-injection hooks for WAL failure (`StorageFailed` fencing) and peer network partitions.
//!
//! When the `test-util` feature is disabled, [`FaultState`] compiles down to a zero-sized no-op.

#[cfg(feature = "test-util")]
mod enabled {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Debug, Default)]
    struct Inner {
        fail_wal: AtomicBool,
        isolate_all: AtomicBool,
        blocked_peers: Mutex<HashSet<u32>>,
    }

    /// Handle for injecting deterministic storage and network faults into a running [`crate::ClusterNode`].
    #[derive(Clone, Debug, Default)]
    pub struct FaultController {
        inner: Arc<Inner>,
    }

    impl FaultController {
        /// Fails the next WAL persistence batch (`append` or `replace`), triggering
        /// `quepaxa::Input::StorageFailed` and replica self-fencing.
        pub fn fail_next_wal_persist(&self) {
            self.inner.fail_wal.store(true, Ordering::SeqCst);
        }

        /// Drops all outbound peer frames directed to `peer_id`.
        pub fn isolate_peer(&self, peer_id: u32) {
            self.inner.blocked_peers.lock().expect("fault lock poisoned").insert(peer_id);
        }

        /// Restores outbound peer frames directed to `peer_id`.
        pub fn heal_peer(&self, peer_id: u32) {
            self.inner.blocked_peers.lock().expect("fault lock poisoned").remove(&peer_id);
        }

        /// Drops all outbound and inbound peer frames (full network isolation).
        pub fn isolate_all(&self) {
            self.inner.isolate_all.store(true, Ordering::SeqCst);
        }

        /// Clears all peer isolation rules.
        pub fn heal_all(&self) {
            self.inner.isolate_all.store(false, Ordering::SeqCst);
            self.inner.blocked_peers.lock().expect("fault lock poisoned").clear();
        }

        pub(crate) fn take_wal_failure(&self) -> bool {
            self.inner.fail_wal.swap(false, Ordering::SeqCst)
        }

        pub(crate) fn is_isolated(&self) -> bool {
            self.inner.isolate_all.load(Ordering::Acquire)
        }

        pub(crate) fn is_peer_blocked(&self, peer_id: u32) -> bool {
            self.inner.isolate_all.load(Ordering::Acquire)
                || self.inner.blocked_peers.lock().expect("fault lock poisoned").contains(&peer_id)
        }
    }
}

#[cfg(feature = "test-util")]
pub use enabled::FaultController;

#[cfg(feature = "test-util")]
pub(crate) use enabled::FaultController as FaultState;

#[cfg(not(feature = "test-util"))]
#[derive(Clone, Debug, Default)]
pub(crate) struct FaultState;

#[cfg(not(feature = "test-util"))]
impl FaultState {
    #[inline]
    pub(crate) fn take_wal_failure(&self) -> bool {
        false
    }

    #[inline]
    pub(crate) fn is_isolated(&self) -> bool {
        false
    }

    #[inline]
    pub(crate) fn is_peer_blocked(&self, _peer_id: u32) -> bool {
        false
    }
}

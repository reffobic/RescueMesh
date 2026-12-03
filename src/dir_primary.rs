//! Sticky directory/lease primary with an epoch lease (Phase 2 polish).
//!
//! Goal: avoid a full load-aware election on *every* presence/lease mutation.
//! A primary is elected once, holds the role for `lease` duration, and renews
//! itself (or is replaced) when the lease expires or the primary goes silent.

use crate::node::NodeId;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Pseudo-client id used for directory-primary elections (distinct from injector).
pub const DIR_PRIMARY_CLIENT: &str = "__dir_primary__";

#[derive(Debug)]
pub struct DirPrimaryState {
    /// Current primary node id, or 0 if unknown/expired.
    primary: AtomicU32,
    epoch: AtomicU64,
    lease_until: Mutex<Option<Instant>>,
    pub lease: Duration,
}

impl DirPrimaryState {
    pub fn from_env() -> Self {
        let ms = std::env::var("RM_DIR_PRIMARY_LEASE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5_000u64)
            .max(500);
        Self {
            primary: AtomicU32::new(0),
            epoch: AtomicU64::new(0),
            lease_until: Mutex::new(None),
            lease: Duration::from_millis(ms),
        }
    }

    pub fn is_valid(&self) -> bool {
        let primary = self.primary.load(Relaxed);
        if primary == 0 {
            return false;
        }
        self.lease_until
            .lock()
            .unwrap()
            .map_or(false, |t| Instant::now() < t)
    }

    pub fn primary_id(&self) -> Option<NodeId> {
        if self.is_valid() {
            Some(self.primary.load(Relaxed))
        } else {
            None
        }
    }

    pub fn i_am_primary(&self, me: NodeId) -> bool {
        self.primary_id() == Some(me)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Relaxed)
    }

    pub fn install(&self, primary: NodeId, epoch: u64, lease: Duration) {
        self.primary.store(primary, Relaxed);
        self.epoch.store(epoch, Relaxed);
        *self.lease_until.lock().unwrap() = Some(Instant::now() + lease);
    }

    pub fn clear(&self) {
        self.primary.store(0, Relaxed);
        *self.lease_until.lock().unwrap() = None;
    }

    /// Next epoch to campaign for when the lease is dead.
    pub fn next_epoch(&self) -> u64 {
        self.epoch.load(Relaxed).saturating_add(1).max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_expires_and_clears_validity() {
        let s = DirPrimaryState {
            primary: AtomicU32::new(0),
            epoch: AtomicU64::new(0),
            lease_until: Mutex::new(None),
            lease: Duration::from_millis(50),
        };
        s.install(2, 1, Duration::from_millis(30));
        assert!(s.i_am_primary(2));
        assert!(!s.i_am_primary(1));
        std::thread::sleep(Duration::from_millis(40));
        assert!(!s.is_valid());
        assert_eq!(s.primary_id(), None);
    }
}

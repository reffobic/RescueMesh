//! Cloud-authoritative resource/task leases (Phase 2).
//!
//! Dual claim while a lease is still valid → visible `Reconciliation` (never silent merge).

use crate::types::{LeaseAckStatus, LeaseClaim, LeaseEntry};
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    Granted,
    Renewed,
    Reconciliation,
    RejectedStale,
}

impl From<ClaimOutcome> for LeaseAckStatus {
    fn from(o: ClaimOutcome) -> Self {
        match o {
            ClaimOutcome::Granted => LeaseAckStatus::Granted,
            ClaimOutcome::Renewed => LeaseAckStatus::Renewed,
            ClaimOutcome::Reconciliation => LeaseAckStatus::Reconciliation,
            ClaimOutcome::RejectedStale => LeaseAckStatus::RejectedStale,
        }
    }
}

#[derive(Debug, Default)]
pub struct LeaseTable {
    inner: Mutex<HashMap<String, LeaseEntry>>,
}

impl LeaseTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&self, claim: LeaseClaim, now_ms: u64) -> ClaimOutcome {
        let mut map = self.inner.lock().unwrap();
        let id = claim.resource_id.clone();
        match map.get(&id).cloned() {
            None => {
                map.insert(id, LeaseEntry::Held(claim));
                ClaimOutcome::Granted
            }
            Some(LeaseEntry::Held(cur)) if cur.expires_ms <= now_ms => {
                map.insert(id, LeaseEntry::Held(claim));
                ClaimOutcome::Granted
            }
            Some(LeaseEntry::Held(cur)) if cur.claimant == claim.claimant => {
                if claim.version < cur.version {
                    return ClaimOutcome::RejectedStale;
                }
                if claim.op_id == cur.op_id && claim.version == cur.version {
                    // idempotent
                    if claim.expires_ms > cur.expires_ms {
                        map.insert(id, LeaseEntry::Held(claim));
                    }
                    return ClaimOutcome::Renewed;
                }
                if claim.version >= cur.version {
                    map.insert(id, LeaseEntry::Held(claim));
                    ClaimOutcome::Renewed
                } else {
                    ClaimOutcome::RejectedStale
                }
            }
            Some(LeaseEntry::Held(cur)) => {
                // Different claimant, lease still valid → visible conflict.
                map.insert(
                    id,
                    LeaseEntry::Reconciliation {
                        first: cur,
                        second: claim,
                    },
                );
                ClaimOutcome::Reconciliation
            }
            Some(LeaseEntry::Reconciliation { first, second }) => {
                if claim.op_id == first.op_id || claim.op_id == second.op_id {
                    return ClaimOutcome::Reconciliation;
                }
                // Keep first, replace second with latest conflicting claim for demo visibility.
                map.insert(
                    id,
                    LeaseEntry::Reconciliation {
                        first,
                        second: claim,
                    },
                );
                ClaimOutcome::Reconciliation
            }
        }
    }

    pub fn get(&self, resource_id: &str) -> Option<LeaseEntry> {
        self.inner.lock().unwrap().get(resource_id).cloned()
    }

    pub fn snapshot_all(&self) -> Vec<(String, LeaseEntry)> {
        self.inner
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn reconciliation_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .values()
            .filter(|e| matches!(e, LeaseEntry::Reconciliation { .. }))
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(res: &str, who: &str, ver: u64, op: &str, exp: u64) -> LeaseClaim {
        LeaseClaim {
            resource_id: res.into(),
            claimant: who.into(),
            expires_ms: exp,
            version: ver,
            op_id: op.into(),
            speculative: false,
        }
    }

    #[test]
    fn grant_and_renew_same_claimant() {
        let t = LeaseTable::new();
        assert_eq!(
            t.apply(claim("R1", "alice", 1, "a", 1000), 0),
            ClaimOutcome::Granted
        );
        assert_eq!(
            t.apply(claim("R1", "alice", 1, "a", 2000), 500),
            ClaimOutcome::Renewed
        );
        assert!(matches!(t.get("R1"), Some(LeaseEntry::Held(c)) if c.expires_ms == 2000));
    }

    #[test]
    fn dual_claim_enters_reconciliation() {
        let t = LeaseTable::new();
        assert_eq!(
            t.apply(claim("R1", "alice", 1, "a", 5000), 0),
            ClaimOutcome::Granted
        );
        assert_eq!(
            t.apply(claim("R1", "bob", 1, "b", 5000), 100),
            ClaimOutcome::Reconciliation
        );
        assert_eq!(t.reconciliation_count(), 1);
        assert!(matches!(
            t.get("R1"),
            Some(LeaseEntry::Reconciliation { .. })
        ));
    }

    #[test]
    fn expired_lease_can_be_regranted() {
        let t = LeaseTable::new();
        assert_eq!(
            t.apply(claim("R1", "alice", 1, "a", 100), 0),
            ClaimOutcome::Granted
        );
        assert_eq!(
            t.apply(claim("R1", "bob", 1, "b", 5000), 200),
            ClaimOutcome::Granted
        );
        assert!(matches!(t.get("R1"), Some(LeaseEntry::Held(c)) if c.claimant == "bob"));
    }
}

//! Best-effort offline client queue (Phase 2).
//!
//! Policy (documented for the report):
//! - Allowed offline: peer summaries, acks, offers (queued locally).
//! - Forbidden offline as authoritative: new cloud leases. They may be queued as
//!   `SpeculativeClaim` and must be submitted to the cloud on reconnect.
//! - Retention: max `cap` entries and max `max_age_ms` age; older entries are dropped
//!   as obsolete on enqueue/drain.

use crate::types::LeaseClaim;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OfflineOp {
    Summary {
        incident_id: String,
        text: String,
        zone: u32,
        queued_ms: u64,
    },
    SpeculativeClaim {
        claim: LeaseClaim,
        queued_ms: u64,
    },
}

#[derive(Debug)]
pub struct OfflineQueue {
    inner: Mutex<VecDeque<OfflineOp>>,
    cap: usize,
    max_age_ms: u64,
}

impl OfflineQueue {
    pub fn new(cap: usize, max_age_ms: u64) -> Self {
        Self {
            inner: Mutex::new(VecDeque::new()),
            cap: cap.max(1),
            max_age_ms: max_age_ms.max(1),
        }
    }

    pub fn from_env() -> Self {
        let cap = std::env::var("RM_OFFLINE_CAP")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(64);
        let max_age_ms = std::env::var("RM_OFFLINE_MAX_AGE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60_000);
        Self::new(cap, max_age_ms)
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    fn queued_ms(op: &OfflineOp) -> u64 {
        match op {
            OfflineOp::Summary { queued_ms, .. }
            | OfflineOp::SpeculativeClaim { queued_ms, .. } => *queued_ms,
        }
    }

    fn purge_locked(&self, q: &mut VecDeque<OfflineOp>, now: u64) -> usize {
        let before = q.len();
        q.retain(|op| now.saturating_sub(Self::queued_ms(op)) <= self.max_age_ms);
        before - q.len()
    }

    pub fn enqueue(&self, op: OfflineOp) -> (bool, usize) {
        let now = Self::now_ms();
        let mut q = self.inner.lock().unwrap();
        let dropped_age = self.purge_locked(&mut q, now);
        if q.len() >= self.cap {
            q.pop_front();
        }
        q.push_back(op);
        (true, dropped_age)
    }

    pub fn drain_ready(&self) -> Vec<OfflineOp> {
        let now = Self::now_ms();
        let mut q = self.inner.lock().unwrap();
        let _ = self.purge_locked(&mut q, now);
        q.drain(..).collect()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }

    pub fn push_summary(&self, incident_id: &str, text: &str, zone: u32) {
        let _ = self.enqueue(OfflineOp::Summary {
            incident_id: incident_id.into(),
            text: text.into(),
            zone,
            queued_ms: Self::now_ms(),
        });
    }

    pub fn push_speculative_claim(&self, mut claim: LeaseClaim) {
        claim.speculative = true;
        let _ = self.enqueue(OfflineOp::SpeculativeClaim {
            claim,
            queued_ms: Self::now_ms(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_evicts_oldest() {
        let q = OfflineQueue::new(2, 60_000);
        q.push_summary("i1", "a", 0);
        q.push_summary("i2", "b", 0);
        q.push_summary("i3", "c", 0);
        assert_eq!(q.len(), 2);
        let drained = q.drain_ready();
        assert_eq!(drained.len(), 2);
        assert!(matches!(&drained[0], OfflineOp::Summary { incident_id, .. } if incident_id == "i2"));
    }

    #[test]
    fn speculative_claim_flagged() {
        let q = OfflineQueue::new(8, 60_000);
        q.push_speculative_claim(LeaseClaim {
            resource_id: "R1".into(),
            claimant: "alice".into(),
            expires_ms: 9_999,
            version: 1,
            op_id: "op1".into(),
            speculative: false,
        });
        let d = q.drain_ready();
        assert!(matches!(
            &d[0],
            OfflineOp::SpeculativeClaim { claim, .. } if claim.speculative
        ));
    }
}

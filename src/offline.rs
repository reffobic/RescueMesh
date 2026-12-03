//! Best-effort offline client queue (Phase 2).
//!
//! Policy (documented for the report):
//! - Allowed offline: peer summaries, acks, offers (queued locally).
//! - Forbidden offline as authoritative: new cloud leases. They may be queued as
//!   `SpeculativeClaim` and must be submitted to the cloud on reconnect.
//! - Retention: max `cap` entries and max `max_age_ms` age; older entries are dropped
//!   as obsolete on enqueue/drain.
//! - Obsolete rule: a newer item for the same incident (summary) or resource (claim)
//!   replaces the older one, so only the latest is replayed.
//! - Every item gets a per-queue sequence number `seq`; drain returns items in `seq` order
//!   and the receiver can dedup on it together with the item's own id.

use crate::types::LeaseClaim;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OfflineOp {
    Summary {
        incident_id: String,
        text: String,
        zone: u32,
        queued_ms: u64,
        seq: u64,
    },
    SpeculativeClaim {
        claim: LeaseClaim,
        queued_ms: u64,
        seq: u64,
    },
}

#[derive(Debug)]
pub struct OfflineQueue {
    inner: Mutex<VecDeque<OfflineOp>>,
    cap: usize,
    max_age_ms: u64,
    next_seq: AtomicU64,
    superseded: AtomicU64,
}

impl OfflineQueue {
    pub fn new(cap: usize, max_age_ms: u64) -> Self {
        Self {
            inner: Mutex::new(VecDeque::new()),
            cap: cap.max(1),
            max_age_ms: max_age_ms.max(1),
            next_seq: AtomicU64::new(1),
            superseded: AtomicU64::new(0),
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

    /// What the item is about; a newer item with the same key makes the older one obsolete.
    fn key(op: &OfflineOp) -> String {
        match op {
            OfflineOp::Summary { incident_id, .. } => format!("inc:{incident_id}"),
            OfflineOp::SpeculativeClaim { claim, .. } => format!("res:{}", claim.resource_id),
        }
    }

    pub fn superseded_count(&self) -> u64 {
        self.superseded.load(Relaxed)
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
        let key = Self::key(&op);
        let before = q.len();
        q.retain(|old| Self::key(old) != key);
        self.superseded.fetch_add((before - q.len()) as u64, Relaxed);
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
            seq: self.next_seq.fetch_add(1, Relaxed),
        });
    }

    pub fn push_speculative_claim(&self, mut claim: LeaseClaim) {
        claim.speculative = true;
        let _ = self.enqueue(OfflineOp::SpeculativeClaim {
            claim,
            queued_ms: Self::now_ms(),
            seq: self.next_seq.fetch_add(1, Relaxed),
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

    #[test]
    fn newer_item_for_same_incident_supersedes_older() {
        let q = OfflineQueue::new(8, 60_000);
        q.push_summary("i1", "first", 0);
        q.push_summary("i2", "other", 0);
        q.push_summary("i1", "second", 0);
        assert_eq!(q.superseded_count(), 1);
        let d = q.drain_ready();
        assert_eq!(d.len(), 2);
        assert!(matches!(&d[1], OfflineOp::Summary { text, .. } if text == "second"));
    }

    #[test]
    fn drain_returns_items_in_seq_order() {
        let q = OfflineQueue::new(8, 60_000);
        q.push_summary("a", "x", 0);
        q.push_summary("b", "y", 0);
        q.push_summary("c", "z", 0);
        let seqs: Vec<u64> = q
            .drain_ready()
            .iter()
            .map(|o| match o {
                OfflineOp::Summary { seq, .. } | OfflineOp::SpeculativeClaim { seq, .. } => *seq,
            })
            .collect();
        assert!(seqs.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn old_items_are_dropped_as_obsolete() {
        let q = OfflineQueue::new(8, 1);
        q.push_summary("i1", "x", 0);
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(q.drain_ready().is_empty());
    }
}
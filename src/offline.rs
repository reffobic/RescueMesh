//! Best-effort offline client queue (Phase 2).
//!
//! Policy (documented for the report):
//! - Allowed offline: peer summaries, acks, offers (queued locally).
//! - Forbidden offline as authoritative: new cloud leases. They may be queued as
//!   `SpeculativeClaim` and must be submitted to the cloud on reconnect, where
//!   `lease_client::reconcile_claim` turns them into Confirmed / Conflict / Expired.
//! - Retention: max `cap` entries and max `max_age_ms` age; older entries are dropped
//!   as obsolete on enqueue/drain.
//! - Obsolete rule: a newer item for the same incident (summary) or resource (claim)
//!   replaces the older one, so only the latest is replayed.
//! - Every item gets a per-queue sequence number `seq`; drain returns items in `seq` order
//!   and the receiver can dedup on it together with the item's own id.

use crate::dissemination::interfaces::OfflineDeliveryHook;
use crate::dissemination::types::{P2pEnvelope, PeerId};
use crate::lease::LeaseOp;
use async_trait::async_trait;
use std::collections::HashMap;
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
    /// A lease claim made while disconnected. Not authoritative until the cloud confirms it.
    SpeculativeClaim {
        op: LeaseOp,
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
            OfflineOp::SpeculativeClaim { op, .. } => format!("res:{}", op.resource_id),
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

    pub fn push_speculative_claim(&self, op: LeaseOp) {
        let _ = self.enqueue(OfflineOp::SpeculativeClaim {
            op,
            queued_ms: Self::now_ms(),
            seq: self.next_seq.fetch_add(1, Relaxed),
        });
    }
}

/// Updates held for a peer that is currently unreachable (peer-side pending store).
/// Same policy as the client queue: per-peer cap (oldest dropped), retention limit,
/// and a newer version of the same entity replaces the older pending one.
/// Plugs into dissemination through `OfflineDeliveryHook`.
#[derive(Debug)]
pub struct PeerPendingQueue {
    per_peer_cap: usize,
    retention_ms: u64,
    queues: Mutex<HashMap<PeerId, VecDeque<P2pEnvelope>>>,
    superseded: AtomicU64,
    dropped_full: AtomicU64,
    expired: AtomicU64,
}

impl PeerPendingQueue {
    pub fn new(per_peer_cap: usize, retention_ms: u64) -> Self {
        Self {
            per_peer_cap: per_peer_cap.max(1),
            retention_ms: retention_ms.max(1),
            queues: Mutex::new(HashMap::new()),
            superseded: AtomicU64::new(0),
            dropped_full: AtomicU64::new(0),
            expired: AtomicU64::new(0),
        }
    }

    pub fn from_env() -> Self {
        let cap = std::env::var("RM_PENDING_CAP")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(64);
        let retention_ms = std::env::var("RM_PENDING_RETENTION_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60_000);
        Self::new(cap, retention_ms)
    }

    /// (superseded, dropped_full, expired)
    pub fn counters(&self) -> (u64, u64, u64) {
        (
            self.superseded.load(Relaxed),
            self.dropped_full.load(Relaxed),
            self.expired.load(Relaxed),
        )
    }
}

#[async_trait]
impl OfflineDeliveryHook for PeerPendingQueue {
    async fn enqueue_pending(&self, target_peer: &PeerId, envelope: P2pEnvelope) {
        let mut all = self.queues.lock().unwrap();
        let q = all.entry(target_peer.clone()).or_default();
        if q.iter().any(|e| e.message_id == envelope.message_id) {
            return; // already pending (retransmission)
        }
        let before = q.len();
        q.retain(|e| !(e.entity_id == envelope.entity_id && e.version <= envelope.version));
        self.superseded.fetch_add((before - q.len()) as u64, Relaxed);
        if q.len() >= self.per_peer_cap {
            q.pop_front();
            self.dropped_full.fetch_add(1, Relaxed);
        }
        q.push_back(envelope);
    }

    async fn drain_pending_for(&self, target_peer: &PeerId, now_ms: u64) -> Vec<P2pEnvelope> {
        let Some(q) = self.queues.lock().unwrap().remove(target_peer) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for env in q {
            let deadline = env
                .expires_at_ms()
                .min(env.created_at_ms.saturating_add(self.retention_ms));
            if now_ms > deadline {
                self.expired.fetch_add(1, Relaxed);
            } else {
                out.push(env);
            }
        }
        out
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
    fn speculative_claim_is_queued_and_newer_claim_on_same_resource_supersedes() {
        use crate::lease::LeaseAction;
        let claim = |op_id: &str| LeaseOp {
            op_id: op_id.into(),
            resource_id: "R1".into(),
            holder_id: "alice".into(),
            action: LeaseAction::Claim,
            lease_ms: 60_000,
            token: 0,
            based_on_version: None,
        };
        let q = OfflineQueue::new(8, 60_000);
        q.push_speculative_claim(claim("op1"));
        q.push_speculative_claim(claim("op2"));
        let d = q.drain_ready();
        assert_eq!(d.len(), 1);
        assert!(matches!(&d[0], OfflineOp::SpeculativeClaim { op, .. } if op.op_id == "op2"));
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

    fn env(id: &str, entity: &str, version: u64, age_ms: u64) -> P2pEnvelope {
        use crate::dissemination::types::{now_epoch_ms, P2pPayload};
        P2pEnvelope {
            message_id: id.into(),
            origin_peer: "A".into(),
            forwarded_by: "A".into(),
            zone: 1,
            entity_id: entity.into(),
            version,
            created_at_ms: now_epoch_ms().saturating_sub(age_ms),
            ttl_secs: 300,
            hop_limit: 0,
            max_hops: 1,
            visited_peers: vec!["A".into()],
            payload: P2pPayload::IncidentStatusUpdate {
                status: crate::types::IncidentStatus::Open,
                severity: None,
                note: id.into(),
            },
        }
    }

    #[tokio::test]
    async fn pending_newer_version_supersedes_older_and_cap_drops_oldest() {
        use crate::dissemination::types::now_epoch_ms;
        let q = PeerPendingQueue::new(2, 60_000);
        let c: PeerId = "C".into();
        q.enqueue_pending(&c, env("m1", "inc1", 1, 0)).await;
        q.enqueue_pending(&c, env("m2", "inc1", 2, 0)).await; // replaces m1
        q.enqueue_pending(&c, env("m3", "inc2", 1, 0)).await;
        q.enqueue_pending(&c, env("m4", "inc3", 1, 0)).await; // cap 2: drops m2
        let (sup, full, _) = q.counters();
        assert_eq!((sup, full), (1, 1));
        let got = q.drain_pending_for(&c, now_epoch_ms()).await;
        let ids: Vec<_> = got.iter().map(|e| e.message_id.as_str()).collect();
        assert_eq!(ids, vec!["m3", "m4"]);
    }

    #[tokio::test]
    async fn pending_expired_items_are_discarded_on_drain() {
        use crate::dissemination::types::now_epoch_ms;
        let q = PeerPendingQueue::new(8, 1_000);
        let c: PeerId = "C".into();
        q.enqueue_pending(&c, env("old", "inc1", 1, 5_000)).await;
        q.enqueue_pending(&c, env("new", "inc2", 1, 0)).await;
        let got = q.drain_pending_for(&c, now_epoch_ms()).await;
        assert_eq!(got.len(), 1);
        assert_eq!(q.counters().2, 1);
    }
}

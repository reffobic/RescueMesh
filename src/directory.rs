//! Replicated Discovery/Presence directory (Phase 2 Service 2).
//!
//! Apply rules (locked design):
//! - higher `version` wins
//! - same `version` + same `op_id` → idempotent no-op
//! - same `version` + different payload → Conflict (visible; do not silently merge)
//! - renew: same `version`, only `lease_until_ms` may advance

use crate::types::{
    DiscoveryFilter, PresenceRecord, PresenceRole, PresenceStatus, Resource,
};
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    Idempotent,
    RejectedStale,
    Conflict,
}

#[derive(Debug, Default)]
pub struct PresenceDirectory {
    inner: Mutex<HashMap<String, PresenceRecord>>,
    /// Users currently marked in visible conflict (same version, divergent payload).
    conflicts: Mutex<HashMap<String, PresenceRecord>>,
}

impl PresenceDirectory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&self, incoming: PresenceRecord) -> ApplyOutcome {
        let mut map = self.inner.lock().unwrap();
        match map.get(&incoming.user_id) {
            None => {
                map.insert(incoming.user_id.clone(), incoming);
                ApplyOutcome::Applied
            }
            Some(cur) if incoming.version > cur.version => {
                self.conflicts.lock().unwrap().remove(&incoming.user_id);
                map.insert(incoming.user_id.clone(), incoming);
                ApplyOutcome::Applied
            }
            Some(cur) if incoming.version < cur.version => ApplyOutcome::RejectedStale,
            Some(cur) if cur.op_id == incoming.op_id => {
                // Idempotent retry of the same mutation. Allow lease extension copies.
                if incoming.lease_until_ms > cur.lease_until_ms {
                    map.insert(incoming.user_id.clone(), incoming);
                }
                ApplyOutcome::Idempotent
            }
            Some(cur) if presence_payload_eq(cur, &incoming) => ApplyOutcome::Idempotent,
            Some(_) => {
                self.conflicts
                    .lock()
                    .unwrap()
                    .insert(incoming.user_id.clone(), incoming);
                ApplyOutcome::Conflict
            }
        }
    }

    /// Extend lease at the same version. Rejects version mismatch.
    pub fn renew(&self, user_id: &str, version: u64, lease_until_ms: u64, op_id: &str) -> ApplyOutcome {
        let mut map = self.inner.lock().unwrap();
        let Some(cur) = map.get_mut(user_id) else {
            return ApplyOutcome::RejectedStale;
        };
        if version != cur.version {
            return ApplyOutcome::RejectedStale;
        }
        if lease_until_ms > cur.lease_until_ms {
            cur.lease_until_ms = lease_until_ms;
        }
        let _ = op_id; // renew is identified by (user_id, version); register op_id stays
        ApplyOutcome::Applied
    }

    pub fn remove(&self, user_id: &str, version: u64, op_id: &str) -> ApplyOutcome {
        let mut map = self.inner.lock().unwrap();
        match map.get(user_id) {
            None => ApplyOutcome::Idempotent,
            Some(cur) if version < cur.version => ApplyOutcome::RejectedStale,
            Some(cur) if version == cur.version && cur.op_id == op_id => {
                map.remove(user_id);
                self.conflicts.lock().unwrap().remove(user_id);
                ApplyOutcome::Idempotent
            }
            Some(cur) if version >= cur.version => {
                map.remove(user_id);
                self.conflicts.lock().unwrap().remove(user_id);
                let _ = op_id;
                ApplyOutcome::Applied
            }
            Some(_) => ApplyOutcome::RejectedStale,
        }
    }

    pub fn get(&self, user_id: &str) -> Option<PresenceRecord> {
        self.inner.lock().unwrap().get(user_id).cloned()
    }

    pub fn query(&self, filter: &DiscoveryFilter, now_ms: u64) -> Vec<PresenceRecord> {
        let map = self.inner.lock().unwrap();
        map.values()
            .filter(|r| r.lease_until_ms > now_ms)
            .filter(|r| match filter {
                DiscoveryFilter::All => true,
                DiscoveryFilter::Zone(z) => r.zone == *z,
                DiscoveryFilter::Capability(c) => r.capabilities.contains(c),
            })
            .cloned()
            .collect()
    }

    pub fn expire_before(&self, now_ms: u64) -> usize {
        let mut map = self.inner.lock().unwrap();
        let before = map.len();
        map.retain(|_, r| r.lease_until_ms > now_ms);
        before - map.len()
    }

    pub fn snapshot_all(&self) -> Vec<PresenceRecord> {
        self.inner.lock().unwrap().values().cloned().collect()
    }

    pub fn len_online(&self, now_ms: u64) -> usize {
        self.inner
            .lock()
            .unwrap()
            .values()
            .filter(|r| r.lease_until_ms > now_ms)
            .count()
    }

    pub fn conflict_count(&self) -> usize {
        self.conflicts.lock().unwrap().len()
    }

    pub fn to_responders(&self, now_ms: u64) -> Vec<crate::types::Responder> {
        self.query(&DiscoveryFilter::All, now_ms)
            .into_iter()
            .filter(|r| matches!(r.role, PresenceRole::VolunteerResponder | PresenceRole::CampusClient))
            .map(|r| crate::types::Responder {
                id: r.user_id,
                zone: r.zone,
                capabilities: r.capabilities,
                availability: 1.0,
            })
            .collect()
    }

    pub fn to_resources(&self, now_ms: u64) -> Vec<Resource> {
        self.query(&DiscoveryFilter::All, now_ms)
            .into_iter()
            .flat_map(|r| r.resources)
            .collect()
    }
}

fn presence_payload_eq(a: &PresenceRecord, b: &PresenceRecord) -> bool {
    a.user_id == b.user_id
        && a.role == b.role
        && a.zone == b.zone
        && a.capabilities == b.capabilities
        && a.resources == b.resources
        && a.endpoint == b.endpoint
        && a.version == b.version
}

pub fn status_from_outcome(o: ApplyOutcome) -> PresenceStatus {
    match o {
        ApplyOutcome::Applied | ApplyOutcome::Idempotent => PresenceStatus::Ok,
        ApplyOutcome::RejectedStale => PresenceStatus::RejectedStale,
        ApplyOutcome::Conflict => PresenceStatus::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Capability, ZoneId};

    fn rec(user: &str, version: u64, op: &str, zone: ZoneId, lease: u64) -> PresenceRecord {
        PresenceRecord {
            user_id: user.into(),
            role: PresenceRole::CampusClient,
            zone,
            capabilities: vec![Capability::Medical],
            resources: vec![],
            endpoint: "127.0.0.1:9001".into(),
            lease_until_ms: lease,
            version,
            op_id: op.into(),
        }
    }

    #[test]
    fn apply_higher_version_wins_and_zone_move() {
        let d = PresenceDirectory::new();
        assert_eq!(d.apply(rec("u1", 1, "a", 0, 1000)), ApplyOutcome::Applied);
        assert_eq!(d.apply(rec("u1", 2, "b", 3, 2000)), ApplyOutcome::Applied);
        let got = d.get("u1").unwrap();
        assert_eq!(got.zone, 3);
        assert_eq!(got.version, 2);
    }

    #[test]
    fn idempotent_same_op_id() {
        let d = PresenceDirectory::new();
        let r = rec("u1", 1, "op1", 0, 1000);
        assert_eq!(d.apply(r.clone()), ApplyOutcome::Applied);
        assert_eq!(d.apply(r), ApplyOutcome::Idempotent);
    }

    #[test]
    fn conflict_same_version_divergent_payload() {
        let d = PresenceDirectory::new();
        assert_eq!(d.apply(rec("u1", 1, "a", 0, 1000)), ApplyOutcome::Applied);
        let mut other = rec("u1", 1, "b", 5, 1000);
        other.endpoint = "127.0.0.1:9002".into();
        assert_eq!(d.apply(other), ApplyOutcome::Conflict);
        assert_eq!(d.conflict_count(), 1);
        // Original retained
        assert_eq!(d.get("u1").unwrap().zone, 0);
    }

    #[test]
    fn renew_extends_lease_same_version() {
        let d = PresenceDirectory::new();
        assert_eq!(d.apply(rec("u1", 1, "a", 0, 1000)), ApplyOutcome::Applied);
        assert_eq!(d.renew("u1", 1, 5000, "renew1"), ApplyOutcome::Applied);
        assert_eq!(d.get("u1").unwrap().lease_until_ms, 5000);
        assert_eq!(d.renew("u1", 2, 9000, "renew2"), ApplyOutcome::RejectedStale);
    }

    #[test]
    fn query_filters_and_expiry() {
        let d = PresenceDirectory::new();
        let mut medical = rec("m", 1, "a", 1, 5000);
        medical.capabilities = vec![Capability::Medical];
        let mut net = rec("n", 1, "b", 2, 5000);
        net.capabilities = vec![Capability::Network];
        let expired = rec("e", 1, "c", 1, 100);
        d.apply(medical);
        d.apply(net);
        d.apply(expired);
        assert_eq!(d.expire_before(200), 1);
        assert_eq!(d.query(&DiscoveryFilter::Zone(1), 1000).len(), 1);
        assert_eq!(
            d.query(&DiscoveryFilter::Capability(Capability::Network), 1000)
                .len(),
            1
        );
        assert_eq!(d.query(&DiscoveryFilter::All, 1000).len(), 2);
    }
}

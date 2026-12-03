//! Direct client P2P after discovery (Phase 2).
//!
//! Design (locked):
//! - Direct unicast to discovered endpoints for known peers
//! - Zone-scoped hop-limited flood: `ttl_hops` default 2, fan-out ≤ 3
//! - `msg_id` seen-LRU for duplicate suppression
//! - Cloud must not carry `Peer*` payloads

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::ZoneId;

pub const DEFAULT_TTL_HOPS: u32 = 2;
pub const DEFAULT_FANOUT: usize = 3;
pub const DEFAULT_SEEN_CAP: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PeerPayload {
    Summary {
        incident_id: String,
        text: String,
    },
    Offer {
        resource_id: String,
        kind: String,
        quantity: u32,
    },
    AssignUpdate {
        incident_id: String,
        assignee: String,
        status: String,
    },
    Ack {
        ack_of: String,
    },
}

/// Wire envelope for all client↔client P2P datagrams.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerMessage {
    pub msg_id: String,
    pub origin: String,
    pub from_user: String,
    pub hop: u32,
    pub ttl_hops: u32,
    pub zone: ZoneId,
    pub sent_ms: u64,
    pub payload: PeerPayload,
}

impl PeerMessage {
    pub fn new_summary(
        origin: &str,
        zone: ZoneId,
        incident_id: &str,
        text: &str,
        ttl_hops: u32,
    ) -> Self {
        let sent_ms = now_ms();
        let msg_id = format!("sum-{origin}-{incident_id}-{sent_ms}");
        Self {
            msg_id,
            origin: origin.to_string(),
            from_user: origin.to_string(),
            hop: 0,
            ttl_hops,
            zone,
            sent_ms,
            payload: PeerPayload::Summary {
                incident_id: incident_id.to_string(),
                text: text.to_string(),
            },
        }
    }

    pub fn ack_for(&self, from_user: &str) -> Self {
        Self {
            msg_id: format!("ack-{}-{}", self.msg_id, from_user),
            origin: from_user.to_string(),
            from_user: from_user.to_string(),
            hop: 0,
            ttl_hops: 0,
            zone: self.zone,
            sent_ms: now_ms(),
            payload: PeerPayload::Ack {
                ack_of: self.msg_id.clone(),
            },
        }
    }

    pub fn forwarded(&self, from_user: &str) -> Option<Self> {
        if self.hop + 1 > self.ttl_hops {
            return None;
        }
        let mut m = self.clone();
        m.hop += 1;
        m.from_user = from_user.to_string();
        Some(m)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Bounded seen-set: insertion order eviction when over capacity.
#[derive(Debug)]
pub struct SeenCache {
    order: Mutex<VecDeque<String>>,
    set: Mutex<HashSet<String>>,
    cap: usize,
}

impl SeenCache {
    pub fn new(cap: usize) -> Self {
        Self {
            order: Mutex::new(VecDeque::new()),
            set: Mutex::new(HashSet::new()),
            cap: cap.max(1),
        }
    }

    /// Returns true if this is the first time seeing `msg_id`.
    pub fn insert_if_new(&self, msg_id: &str) -> bool {
        let mut set = self.set.lock().unwrap();
        if !set.insert(msg_id.to_string()) {
            return false;
        }
        let mut order = self.order.lock().unwrap();
        order.push_back(msg_id.to_string());
        while order.len() > self.cap {
            if let Some(old) = order.pop_front() {
                set.remove(&old);
            }
        }
        true
    }

    pub fn len(&self) -> usize {
        self.set.lock().unwrap().len()
    }
}

#[derive(Debug, Default)]
pub struct P2pStats {
    pub delivered: u64,
    pub acks: u64,
    pub dups: u64,
    pub forwards: u64,
    pub dropped_ttl: u64,
}

/// Decide forward targets: same-zone peers, exclude self/origin/sender, cap fan-out.
pub fn forward_targets(
    peers: &[(String, SocketAddr, ZoneId)],
    msg: &PeerMessage,
    self_user: &str,
    sender: Option<SocketAddr>,
    fanout: usize,
) -> Vec<SocketAddr> {
    if msg.hop >= msg.ttl_hops {
        return vec![];
    }
    let mut out = Vec::new();
    for (uid, addr, zone) in peers {
        if uid == self_user || uid == &msg.origin {
            continue;
        }
        if *zone != msg.zone {
            continue;
        }
        if sender.is_some_and(|s| s == *addr) {
            continue;
        }
        out.push(*addr);
        if out.len() >= fanout {
            break;
        }
    }
    out
}

/// Local subscriptions: user listens to a set of zones.
#[derive(Debug, Default)]
pub struct Subscriptions {
    inner: Mutex<HashMap<String, HashSet<ZoneId>>>,
}

impl Subscriptions {
    pub fn subscribe(&self, user: &str, zones: &[ZoneId]) {
        let mut m = self.inner.lock().unwrap();
        m.entry(user.to_string())
            .or_default()
            .extend(zones.iter().copied());
    }

    pub fn interested(&self, user: &str, zone: ZoneId) -> bool {
        self.inner
            .lock()
            .unwrap()
            .get(user)
            .map_or(false, |z| z.contains(&zone))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    #[test]
    fn seen_cache_suppresses_duplicates_and_evicts() {
        let s = SeenCache::new(2);
        assert!(s.insert_if_new("a"));
        assert!(!s.insert_if_new("a"));
        assert!(s.insert_if_new("b"));
        assert!(s.insert_if_new("c")); // evicts a
        assert!(s.insert_if_new("a")); // a is new again
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn forward_respects_ttl_zone_and_fanout() {
        let msg = PeerMessage::new_summary("u0", 1, "inc1", "hello", 2);
        let peers = vec![
            ("u1".into(), addr(9001), 1),
            ("u2".into(), addr(9002), 1),
            ("u3".into(), addr(9003), 1),
            ("u4".into(), addr(9004), 2), // other zone
            ("u0".into(), addr(9000), 1), // origin
        ];
        let t = forward_targets(&peers, &msg, "self", Some(addr(9001)), 2);
        assert_eq!(t.len(), 2);
        assert!(!t.contains(&addr(9001))); // sender excluded
        assert!(!t.contains(&addr(9004))); // wrong zone
        assert!(!t.contains(&addr(9000))); // origin

        let mut dead = msg.clone();
        dead.hop = 2;
        assert!(forward_targets(&peers, &dead, "self", None, 3).is_empty());
    }

    #[test]
    fn ack_and_forwarded_helpers() {
        let m = PeerMessage::new_summary("alice", 0, "i1", "x", 2);
        let ack = m.ack_for("bob");
        assert!(matches!(ack.payload, PeerPayload::Ack { .. }));
        let f = m.forwarded("bob").unwrap();
        assert_eq!(f.hop, 1);
        assert_eq!(f.from_user, "bob");
        let mut deep = m.clone();
        deep.hop = 2;
        assert!(deep.forwarded("bob").is_none());
    }
}

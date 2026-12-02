//! Modular integration boundaries for Discovery/Presence, Offline Delivery,
//! and Consistency/Lease resolution, plus isolated mocks for testing and demos.

use crate::dissemination::types::{P2pEnvelope, PeerId};
use crate::types::{Capability, ResourceKind, ZoneId};
use async_trait::async_trait;
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::Mutex,
};

/// Peer endpoint and relevance metadata owned by the Discovery/Presence service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRecord {
    pub peer_id: PeerId,
    pub p2p_addr: SocketAddr,
    pub subscribed_zones: Vec<ZoneId>,
    pub capabilities: Vec<Capability>,
    pub resource_interests: Vec<ResourceKind>,
    pub involved_entities: Vec<String>,
    pub online: bool,
    pub last_seen_ms: u64,
}

#[derive(Debug, Clone)]
pub struct RelevanceQuery<'a> {
    pub zone: ZoneId,
    pub required_capabilities: &'a [Capability],
    pub resource_kind: Option<ResourceKind>,
    pub entity_id: &'a str,
    pub include_cross_zone_capabilities: bool,
}

impl PeerRecord {
    pub fn is_relevant(&self, query: &RelevanceQuery<'_>) -> bool {
        if self.subscribed_zones.contains(&query.zone) {
            return true;
        }
        if !query.entity_id.is_empty()
            && self
                .involved_entities
                .iter()
                .any(|id| id == query.entity_id)
        {
            return true;
        }
        if query.include_cross_zone_capabilities {
            let cap_match = query
                .required_capabilities
                .iter()
                .any(|cap| self.capabilities.contains(cap));
            let res_match = query
                .resource_kind
                .is_some_and(|kind| self.resource_interests.contains(&kind));
            if cap_match || res_match {
                return true;
            }
        }
        false
    }
}

/// Integration interface to the Phase 2 Discovery/Presence Service.
#[async_trait]
pub trait PeerDirectory: Send + Sync {
    async fn query_relevant(
        &self,
        requester: &PeerId,
        query: &RelevanceQuery<'_>,
    ) -> Vec<PeerRecord>;

    async fn get_peer(&self, peer_id: &PeerId) -> Option<PeerRecord>;

    async fn list_online_peers(&self) -> Vec<PeerRecord>;
}

/// In-memory directory for isolated unit/integration tests and local multi-hop demos.
#[derive(Default)]
pub struct MockPeerDirectory {
    peers: Mutex<HashMap<PeerId, PeerRecord>>,
    overlay_neighbors: Mutex<HashMap<PeerId, Vec<PeerId>>>,
}

impl MockPeerDirectory {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upsert_peer(&self, record: PeerRecord) {
        self.peers
            .lock()
            .unwrap()
            .insert(record.peer_id.clone(), record);
    }

    pub fn set_online(&self, peer_id: &str, online: bool, last_seen_ms: u64) {
        if let Some(peer) = self.peers.lock().unwrap().get_mut(peer_id) {
            peer.online = online;
            peer.last_seen_ms = last_seen_ms;
        }
    }

    pub fn add_involved_entity(&self, peer_id: &str, entity_id: &str) {
        if let Some(peer) = self.peers.lock().unwrap().get_mut(peer_id) {
            if !peer.involved_entities.iter().any(|id| id == entity_id) {
                peer.involved_entities.push(entity_id.to_string());
            }
        }
    }

    /// Optional adjacency restriction for simulating multi-hop overlay topologies.
    pub fn set_neighbors(&self, peer_id: &str, neighbors: Vec<PeerId>) {
        self.overlay_neighbors
            .lock()
            .unwrap()
            .insert(peer_id.to_string(), neighbors);
    }
}

#[async_trait]
impl PeerDirectory for MockPeerDirectory {
    async fn query_relevant(
        &self,
        requester: &PeerId,
        query: &RelevanceQuery<'_>,
    ) -> Vec<PeerRecord> {
        let neighbor_filter = self
            .overlay_neighbors
            .lock()
            .unwrap()
            .get(requester)
            .cloned();
        let peers = self.peers.lock().unwrap();
        let mut out: Vec<PeerRecord> = peers
            .values()
            .filter(|peer| {
                if &peer.peer_id == requester {
                    return false;
                }
                if let Some(allowed) = &neighbor_filter {
                    if !allowed.contains(&peer.peer_id) {
                        return false;
                    }
                }
                peer.is_relevant(query)
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| a.peer_id.cmp(&b.peer_id));
        out
    }

    async fn get_peer(&self, peer_id: &PeerId) -> Option<PeerRecord> {
        self.peers.lock().unwrap().get(peer_id).cloned()
    }

    async fn list_online_peers(&self) -> Vec<PeerRecord> {
        let mut out: Vec<PeerRecord> = self
            .peers
            .lock()
            .unwrap()
            .values()
            .filter(|p| p.online)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.peer_id.cmp(&b.peer_id));
        out
    }
}

/// Integration hook for Phase 2 offline/best-effort pending delivery.
#[async_trait]
pub trait OfflineDeliveryHook: Send + Sync {
    async fn enqueue_pending(&self, target_peer: &PeerId, envelope: P2pEnvelope);

    async fn drain_pending_for(&self, target_peer: &PeerId, now_ms: u64) -> Vec<P2pEnvelope>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OfflineQueueStats {
    pub enqueued: u64,
    pub delivered: u64,
    pub expired_discarded: u64,
    pub dropped_full: u64,
    pub queued_entries: usize,
}

#[derive(Debug)]
struct OfflineState {
    queues: HashMap<PeerId, VecDeque<P2pEnvelope>>,
    total_queued: usize,
    stats: OfflineQueueStats,
}

/// Bounded, TTL-aware pending queue mock for tests and Scenario E demonstrations.
pub struct MockOfflineQueue {
    max_per_peer: usize,
    max_total: usize,
    retention_ms: u64,
    clock_skew_ms: u64,
    state: Mutex<OfflineState>,
}

impl MockOfflineQueue {
    pub fn new(max_per_peer: usize, max_total: usize, retention_secs: u64) -> Self {
        Self {
            max_per_peer: max_per_peer.max(1),
            max_total: max_total.max(1),
            retention_ms: retention_secs.saturating_mul(1000),
            clock_skew_ms: 0,
            state: Mutex::new(OfflineState {
                queues: HashMap::new(),
                total_queued: 0,
                stats: OfflineQueueStats::default(),
            }),
        }
    }

    pub fn stats(&self) -> OfflineQueueStats {
        let state = self.state.lock().unwrap();
        let mut stats = state.stats;
        stats.queued_entries = state.total_queued;
        stats
    }

    fn is_obsolete(&self, env: &P2pEnvelope, now_ms: u64) -> bool {
        let retention_deadline = env.created_at_ms.saturating_add(self.retention_ms);
        let effective_deadline = env.expires_at_ms().min(retention_deadline);
        now_ms > effective_deadline.saturating_add(self.clock_skew_ms)
    }
}

#[async_trait]
impl OfflineDeliveryHook for MockOfflineQueue {
    async fn enqueue_pending(&self, target_peer: &PeerId, envelope: P2pEnvelope) {
        let mut guard = self.state.lock().unwrap();
        let OfflineState {
            queues,
            total_queued,
            stats,
        } = &mut *guard;
        let queue = queues.entry(target_peer.clone()).or_default();
        if queue
            .iter()
            .any(|existing| existing.message_id == envelope.message_id)
        {
            return;
        }
        if queue.len() >= self.max_per_peer {
            if queue.pop_front().is_some() {
                *total_queued = total_queued.saturating_sub(1);
                stats.dropped_full += 1;
            }
        } else if *total_queued >= self.max_total {
            stats.dropped_full += 1;
            return;
        }
        queue.push_back(envelope);
        *total_queued += 1;
        stats.enqueued += 1;
    }

    async fn drain_pending_for(&self, target_peer: &PeerId, now_ms: u64) -> Vec<P2pEnvelope> {
        let mut state = self.state.lock().unwrap();
        let Some(mut queue) = state.queues.remove(target_peer) else {
            return Vec::new();
        };
        state.total_queued = state.total_queued.saturating_sub(queue.len());
        let mut valid = Vec::new();
        while let Some(env) = queue.pop_front() {
            if self.is_obsolete(&env, now_ms) {
                state.stats.expired_discarded += 1;
            } else {
                state.stats.delivered += 1;
                valid.push(env);
            }
        }
        valid
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntityUpdateDisposition {
    AppliedNewer,
    IgnoredStale {
        latest_version: u64,
    },
    ConcurrentConflict {
        existing_version: u64,
        existing_origin: PeerId,
    },
}

/// Integration hook notifying the shared Phase 2 consistency/lease service of
/// incoming entity updates, stale versions, speculative markers, and conflicts.
#[async_trait]
pub trait ConsistencyHook: Send + Sync {
    async fn on_entity_update(&self, envelope: &P2pEnvelope, disposition: &EntityUpdateDisposition);
}

#[derive(Debug, Clone)]
pub struct ObservedConsistencyEvent {
    pub message_id: String,
    pub entity_id: String,
    pub version: u64,
    pub speculative: bool,
    pub disposition: EntityUpdateDisposition,
}

#[derive(Default)]
pub struct MockConsistencyHook {
    events: Mutex<Vec<ObservedConsistencyEvent>>,
}

impl MockConsistencyHook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn events(&self) -> Vec<ObservedConsistencyEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait]
impl ConsistencyHook for MockConsistencyHook {
    async fn on_entity_update(
        &self,
        envelope: &P2pEnvelope,
        disposition: &EntityUpdateDisposition,
    ) {
        self.events.lock().unwrap().push(ObservedConsistencyEvent {
            message_id: envelope.message_id.clone(),
            entity_id: envelope.entity_id.clone(),
            version: envelope.version,
            speculative: envelope.payload.is_speculative(),
            disposition: disposition.clone(),
        });
    }
}

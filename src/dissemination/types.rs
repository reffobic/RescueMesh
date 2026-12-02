//! Wire protocol types and envelope validation for Phase 2 P2P dissemination.

use crate::types::{Capability, IncidentCategory, IncidentStatus, Resource, ResourceKind, ZoneId};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

pub type PeerId = String;

/// Current Unix epoch time in milliseconds.
pub fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntityKind {
    Incident,
    Resource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum P2pPayload {
    // --- Incident dissemination messages ---
    IncidentAnnounce {
        reporter_id: PeerId,
        category: IncidentCategory,
        severity: u8,
        status: IncidentStatus,
        required_capabilities: Vec<Capability>,
        description: String,
    },
    IncidentStatusUpdate {
        status: IncidentStatus,
        severity: Option<u8>,
        note: String,
    },
    IncidentSummary {
        status: IncidentStatus,
        priority_score: Option<f64>,
        summary: String,
    },
    IncidentAck {
        acked_message_id: String,
        responder_id: PeerId,
        note: String,
    },
    IncidentResolved {
        expired: bool,
        reason: String,
    },

    // --- Resource dissemination messages ---
    ResourceOffer {
        resource: Resource,
        owner_id: PeerId,
        speculative: bool,
    },
    ResourceAvailabilityUpdate {
        kind: ResourceKind,
        quantity: u32,
        availability: f64,
        speculative: bool,
    },
    ResourceOfferWithdrawn {
        reason: String,
    },
    ResourceAck {
        acked_message_id: String,
        peer_id: PeerId,
        accepted: bool,
    },
    ResourceAssignmentUpdate {
        incident_id: String,
        assigned_to: PeerId,
        lease_id: Option<String>,
        speculative: bool,
    },

    // --- Conflict notification (disseminated; authoritative resolution belongs to Consistency) ---
    ConflictNotice {
        entity_kind: EntityKind,
        conflicting_versions: Vec<(u64, PeerId)>,
        detail: String,
    },
}

impl P2pPayload {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::IncidentAnnounce { .. } => "IncidentAnnounce",
            Self::IncidentStatusUpdate { .. } => "IncidentStatusUpdate",
            Self::IncidentSummary { .. } => "IncidentSummary",
            Self::IncidentAck { .. } => "IncidentAck",
            Self::IncidentResolved { .. } => "IncidentResolved",
            Self::ResourceOffer { .. } => "ResourceOffer",
            Self::ResourceAvailabilityUpdate { .. } => "ResourceAvailabilityUpdate",
            Self::ResourceOfferWithdrawn { .. } => "ResourceOfferWithdrawn",
            Self::ResourceAck { .. } => "ResourceAck",
            Self::ResourceAssignmentUpdate { .. } => "ResourceAssignmentUpdate",
            Self::ConflictNotice { .. } => "ConflictNotice",
        }
    }

    pub fn entity_kind(&self) -> EntityKind {
        match self {
            Self::IncidentAnnounce { .. }
            | Self::IncidentStatusUpdate { .. }
            | Self::IncidentSummary { .. }
            | Self::IncidentAck { .. }
            | Self::IncidentResolved { .. } => EntityKind::Incident,
            Self::ResourceOffer { .. }
            | Self::ResourceAvailabilityUpdate { .. }
            | Self::ResourceOfferWithdrawn { .. }
            | Self::ResourceAck { .. }
            | Self::ResourceAssignmentUpdate { .. } => EntityKind::Resource,
            Self::ConflictNotice { entity_kind, .. } => *entity_kind,
        }
    }

    pub fn required_capabilities(&self) -> &[Capability] {
        match self {
            Self::IncidentAnnounce {
                required_capabilities,
                ..
            } => required_capabilities,
            _ => &[],
        }
    }

    pub fn resource_kind(&self) -> Option<ResourceKind> {
        match self {
            Self::ResourceOffer { resource, .. } => Some(resource.kind),
            Self::ResourceAvailabilityUpdate { kind, .. } => Some(*kind),
            _ => None,
        }
    }

    pub fn is_speculative(&self) -> bool {
        match self {
            Self::ResourceOffer { speculative, .. }
            | Self::ResourceAvailabilityUpdate { speculative, .. }
            | Self::ResourceAssignmentUpdate { speculative, .. } => *speculative,
            _ => false,
        }
    }

    /// Domain-level acknowledgments must never trigger cascading acknowledgments.
    pub fn is_domain_ack(&self) -> bool {
        matches!(self, Self::IncidentAck { .. } | Self::ResourceAck { .. })
    }
}

/// Disseminated update envelope carrying separate message, entity, and version identities.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct P2pEnvelope {
    pub message_id: String,
    pub origin_peer: PeerId,
    pub forwarded_by: PeerId,
    pub zone: ZoneId,
    pub entity_id: String,
    pub version: u64,
    pub created_at_ms: u64,
    pub ttl_secs: u64,
    pub hop_limit: u8,
    pub max_hops: u8,
    pub visited_peers: Vec<PeerId>,
    pub payload: P2pPayload,
}

impl P2pEnvelope {
    pub fn validate(&self, max_ttl_secs: u64, max_visited_peers: usize) -> Result<(), String> {
        if self.message_id.trim().is_empty() {
            return Err("message_id must not be empty".into());
        }
        if self.origin_peer.trim().is_empty() {
            return Err("origin_peer must not be empty".into());
        }
        if self.forwarded_by.trim().is_empty() {
            return Err("forwarded_by must not be empty".into());
        }
        if self.entity_id.trim().is_empty() {
            return Err("entity_id must not be empty".into());
        }
        if self.version == 0 {
            return Err("version must be >= 1".into());
        }
        if self.ttl_secs == 0 || self.ttl_secs > max_ttl_secs {
            return Err(format!(
                "ttl_secs {} out of allowed range 1..={max_ttl_secs}",
                self.ttl_secs
            ));
        }
        if self.hop_limit > self.max_hops {
            return Err(format!(
                "hop_limit {} exceeds max_hops {}",
                self.hop_limit, self.max_hops
            ));
        }
        if self.visited_peers.len() > max_visited_peers {
            return Err(format!(
                "visited_peers length {} exceeds bound {max_visited_peers}",
                self.visited_peers.len()
            ));
        }
        if let P2pPayload::IncidentAnnounce { severity, .. } = &self.payload {
            if *severity == 0 || *severity > 5 {
                return Err(format!("incident severity {severity} out of range 1..=5"));
            }
        }
        if let P2pPayload::ResourceAvailabilityUpdate { availability, .. } = &self.payload {
            if !(0.0..=1.0).contains(availability) {
                return Err(format!(
                    "availability {availability} out of range 0.0..=1.0"
                ));
            }
        }
        Ok(())
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.created_at_ms
            .saturating_add(self.ttl_secs.saturating_mul(1000))
    }

    pub fn is_expired(&self, now_ms: u64, clock_skew_ms: u64) -> bool {
        now_ms > self.expires_at_ms().saturating_add(clock_skew_ms)
    }

    pub fn forwarding_depth(&self) -> u8 {
        self.max_hops.saturating_sub(self.hop_limit)
    }

    /// Produces the next-hop copy for forwarding while keeping `message_id` and `version` unchanged.
    /// Returns `None` when `hop_limit == 0`.
    pub fn next_hop(&self, forwarder: &PeerId, max_visited_peers: usize) -> Option<Self> {
        if self.hop_limit == 0 {
            return None;
        }
        let mut next = self.clone();
        next.hop_limit -= 1;
        next.forwarded_by = forwarder.clone();
        if !next.visited_peers.contains(forwarder) && next.visited_peers.len() < max_visited_peers {
            next.visited_peers.push(forwarder.clone());
        }
        Some(next)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryAckStatus {
    AcceptedNew,
    DuplicateIgnored,
    RejectedExpired,
    RejectedInvalid { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct P2pAck {
    pub message_id: String,
    pub from_peer: PeerId,
    pub status: DeliveryAckStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum P2pMsg {
    Disseminate(P2pEnvelope),
    Ack(P2pAck),
}

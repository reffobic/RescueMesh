use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IncidentCategory {
    BlockedRoad,
    PowerOutage,
    LabIncident,
    LocalizedFlooding,
    NetworkOutage,
    MedicalTechnicalAssistance,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IncidentStatus {
    Open,
    Assigned,
    Resolved,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncidentRequest {
    pub request_id: String, // Unambiguous operation ID for idempotent retries
    pub incident_id: String,
    pub reporter_id: String,
    pub category: IncidentCategory,
    pub location_zone: u32,
    pub severity: u8,
    pub timestamp_ms: u64, // Unix epoch in milliseconds (SystemTime)
    pub status: IncidentStatus,
    pub ttl_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResponsePlan {
    pub request_id: String,
    pub incident_id: String,
    pub priority_score: f64,
    pub assigned_responders: Vec<String>,
    pub assigned_resources: Vec<String>,
    pub recommended_route: Vec<u32>,
    pub processed_by_node: u32,
}

// ---------------------------------------------------------------------------
// Planner inputs (Service 1). Shaped like a Discovery presence record so that in Phase 2
// the Discovery service can become a second snapshot source without planner changes.
// ---------------------------------------------------------------------------

pub type ZoneId = u32;

/// Skills a responder can advertise and an incident can require.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Capability {
    Medical,
    Electrical,
    Hazmat,
    Security,
    Logistics,
    Network,
    Plumbing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ResourceKind {
    Generator,
    WaterPump,
    MedKit,
    Barrier,
    RouterKit,
    HazmatKit,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Responder {
    pub id: String,
    pub zone: ZoneId,
    pub capabilities: Vec<Capability>,
    /// 0.0 (offline) .. 1.0 (fully ready)
    pub availability: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Resource {
    pub id: String,
    pub kind: ResourceKind,
    pub zone: ZoneId,
    pub quantity: u32,
    /// 0.0 .. 1.0
    pub availability: f64,
}

// ---------------------------------------------------------------------------
// Phase 2 — Discovery / Presence
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceRole {
    CampusClient,
    VolunteerResponder,
    ResourceProvider,
}

/// Soft-state directory entry. Authoritative mutations bump `version`; renewals only
/// extend `lease_until_ms` at the same version.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PresenceRecord {
    pub user_id: String,
    pub role: PresenceRole,
    pub zone: ZoneId,
    pub capabilities: Vec<Capability>,
    pub resources: Vec<Resource>,
    /// Reachable UDP endpoint for direct P2P after discovery.
    pub endpoint: String,
    pub lease_until_ms: u64,
    pub version: u64,
    /// Idempotency key for the mutation that produced this version.
    pub op_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiscoveryFilter {
    All,
    Zone(ZoneId),
    Capability(Capability),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceStatus {
    Ok,
    RejectedStale,
    Conflict,
}

// ---------------------------------------------------------------------------
// Phase 2 — Leases / claims (authoritative on cloud)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseClaim {
    pub resource_id: String,
    pub claimant: String,
    pub expires_ms: u64,
    pub version: u64,
    pub op_id: String,
    /// True when created while disconnected; must be confirmed by cloud.
    pub speculative: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeaseAckStatus {
    Granted,
    Renewed,
    Reconciliation,
    RejectedStale,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LeaseEntry {
    Held(LeaseClaim),
    /// Visible conflict: two concurrent claims; do not silently merge.
    Reconciliation {
        first: LeaseClaim,
        second: LeaseClaim,
    },
}

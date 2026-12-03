//! Lightweight per-peer entity version tracking for staleness detection,
//! speculative-status preservation, and concurrent conflict flagging.
//!
//! Authoritative lease/ownership decisions belong to the shared Phase 2
//! consistency module connected via `ConsistencyHook`.

use crate::dissemination::{
    interfaces::EntityUpdateDisposition,
    types::{EntityKind, P2pEnvelope, P2pPayload, PeerId},
};
use crate::types::ZoneId;
use std::{collections::HashMap, sync::Mutex};

#[derive(Debug, Clone, PartialEq)]
pub struct EntityState {
    pub entity_id: String,
    pub entity_kind: EntityKind,
    pub zone: ZoneId,
    pub version: u64,
    pub origin_peer: PeerId,
    pub created_at_ms: u64,
    pub speculative: bool,
    pub last_message_id: String,
    pub last_payload: P2pPayload,
    pub has_conflict: bool,
    pub conflict_origins: Vec<PeerId>,
}

#[derive(Default)]
pub struct EntityVersionTracker {
    entities: Mutex<HashMap<String, EntityState>>,
}

impl EntityVersionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Evaluates `env.version` against locally observed state without letting
    /// stale updates overwrite newer versions or masking concurrent conflicts.
    pub fn apply(&self, env: &P2pEnvelope) -> EntityUpdateDisposition {
        let mut entities = self.entities.lock().unwrap();
        match entities.get_mut(&env.entity_id) {
            None => {
                entities.insert(
                    env.entity_id.clone(),
                    Self::state_from(env, false, Vec::new()),
                );
                EntityUpdateDisposition::AppliedNewer
            }
            Some(existing) if env.version < existing.version => {
                EntityUpdateDisposition::IgnoredStale {
                    latest_version: existing.version,
                }
            }
            Some(existing) if env.version > existing.version => {
                *existing = Self::state_from(env, false, Vec::new());
                EntityUpdateDisposition::AppliedNewer
            }
            Some(existing) => {
                if env.origin_peer == existing.origin_peer && env.payload == existing.last_payload {
                    return EntityUpdateDisposition::IgnoredStale {
                        latest_version: existing.version,
                    };
                }
                let existing_origin = existing.origin_peer.clone();
                let existing_version = existing.version;
                existing.has_conflict = true;
                if !existing.conflict_origins.contains(&existing_origin) {
                    existing.conflict_origins.push(existing_origin.clone());
                }
                if !existing.conflict_origins.contains(&env.origin_peer) {
                    existing.conflict_origins.push(env.origin_peer.clone());
                }
                EntityUpdateDisposition::ConcurrentConflict {
                    existing_version,
                    existing_origin,
                }
            }
        }
    }

    pub fn get(&self, entity_id: &str) -> Option<EntityState> {
        self.entities.lock().unwrap().get(entity_id).cloned()
    }

    pub fn snapshot(&self) -> Vec<EntityState> {
        let mut list: Vec<EntityState> = self.entities.lock().unwrap().values().cloned().collect();
        list.sort_by(|a, b| a.entity_id.cmp(&b.entity_id));
        list
    }

    fn state_from(
        env: &P2pEnvelope,
        has_conflict: bool,
        conflict_origins: Vec<PeerId>,
    ) -> EntityState {
        EntityState {
            entity_id: env.entity_id.clone(),
            entity_kind: env.payload.entity_kind(),
            zone: env.zone,
            version: env.version,
            origin_peer: env.origin_peer.clone(),
            created_at_ms: env.created_at_ms,
            speculative: env.payload.is_speculative(),
            last_message_id: env.message_id.clone(),
            last_payload: env.payload.clone(),
            has_conflict,
            conflict_origins,
        }
    }
}

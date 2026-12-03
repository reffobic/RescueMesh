//! Bounded, TTL-aware duplicate suppression cache keyed by `message_id`.
//!
//! Design notes:
//! - Check-and-insert runs atomically under a single `Mutex` so concurrent arrivals
//!   of the same `message_id` cannot race past duplicate detection.
//! - Time expiration uses monotonic `Instant` bounded by `[min_retention, max_retention]`
//!   where `min_retention >= max_message_ttl` so valid messages cannot expire from the
//!   cache before their own TTL expires.
//! - Limitation: if sustained message volume exceeds `max_entries` within one retention
//!   window, FIFO capacity eviction removes the oldest `message_id`, which could allow a
//!   late retransmission of that evicted message to be accepted again (still subject to
//!   envelope TTL validation).

use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Debug, Clone)]
pub struct DedupConfig {
    pub max_entries: usize,
    pub min_retention: Duration,
    pub max_retention: Duration,
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            min_retention: Duration::from_secs(330),
            max_retention: Duration::from_secs(900),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupOutcome {
    AcceptedNew,
    Duplicate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DedupStats {
    pub accepted_new: u64,
    pub duplicates_suppressed: u64,
    pub expired_evictions: u64,
    pub capacity_evictions: u64,
    pub current_size: usize,
}

#[derive(Debug)]
struct DedupEntry {
    retain_until: Instant,
}

#[derive(Debug)]
struct Inner {
    entries: HashMap<String, DedupEntry>,
    order: VecDeque<String>,
    stats: DedupStats,
}

#[derive(Debug)]
pub struct DuplicateCache {
    cfg: DedupConfig,
    inner: Mutex<Inner>,
}

impl DuplicateCache {
    pub fn new(cfg: DedupConfig) -> Self {
        assert!(cfg.max_entries > 0, "DedupConfig::max_entries must be > 0");
        Self {
            cfg,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: VecDeque::new(),
                stats: DedupStats::default(),
            }),
        }
    }

    pub fn check_and_insert(&self, message_id: &str, ttl_secs: u64) -> DedupOutcome {
        self.check_and_insert_at(message_id, ttl_secs, Instant::now())
    }

    pub fn check_and_insert_at(
        &self,
        message_id: &str,
        ttl_secs: u64,
        now: Instant,
    ) -> DedupOutcome {
        let mut inner = self.inner.lock().unwrap();
        Self::purge_expired_locked(&mut inner, now);

        if inner.entries.contains_key(message_id) {
            inner.stats.duplicates_suppressed += 1;
            inner.stats.current_size = inner.entries.len();
            return DedupOutcome::Duplicate;
        }

        while inner.entries.len() >= self.cfg.max_entries {
            let Some(oldest_id) = inner.order.pop_front() else {
                break;
            };
            if inner.entries.remove(&oldest_id).is_some() {
                inner.stats.capacity_evictions += 1;
            }
        }

        let retention = Duration::from_secs(ttl_secs)
            .max(self.cfg.min_retention)
            .min(self.cfg.max_retention);
        let retain_until = now + retention;
        inner
            .entries
            .insert(message_id.to_string(), DedupEntry { retain_until });
        inner.order.push_back(message_id.to_string());
        inner.stats.accepted_new += 1;
        inner.stats.current_size = inner.entries.len();
        DedupOutcome::AcceptedNew
    }

    pub fn contains_at(&self, message_id: &str, now: Instant) -> bool {
        let mut inner = self.inner.lock().unwrap();
        Self::purge_expired_locked(&mut inner, now);
        inner.stats.current_size = inner.entries.len();
        inner.entries.contains_key(message_id)
    }

    pub fn stats(&self) -> DedupStats {
        let mut inner = self.inner.lock().unwrap();
        Self::purge_expired_locked(&mut inner, Instant::now());
        inner.stats.current_size = inner.entries.len();
        inner.stats
    }

    fn purge_expired_locked(inner: &mut Inner, now: Instant) {
        let expired_ids: Vec<String> = inner
            .entries
            .iter()
            .filter_map(|(id, entry)| (now >= entry.retain_until).then(|| id.clone()))
            .collect();
        for id in expired_ids {
            if inner.entries.remove(&id).is_some() {
                inner.stats.expired_evictions += 1;
            }
        }
        while let Some(front) = inner.order.front() {
            if inner.entries.contains_key(front) {
                break;
            }
            inner.order.pop_front();
        }
    }
}

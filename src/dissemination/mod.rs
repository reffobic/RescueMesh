//! Phase 2 P2P incident/resource dissemination with duplicate suppression,
//! bounded forwarding, point-to-point acknowledgments, and modular Phase 2 hooks.

pub mod dedup;
pub mod demo;
pub mod interfaces;
pub mod state;
pub mod types;

#[cfg(test)]
mod tests;

use dedup::{DedupConfig, DedupOutcome, DedupStats, DuplicateCache};
use interfaces::{
    ConsistencyHook, EntityUpdateDisposition, OfflineDeliveryHook, PeerDirectory, PeerRecord,
    RelevanceQuery,
};
use state::{EntityState, EntityVersionTracker};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    sync::{oneshot, Notify},
    task::{JoinHandle, JoinSet},
    time::sleep,
};
use types::{now_epoch_ms, DeliveryAckStatus, P2pAck, P2pEnvelope, P2pMsg, P2pPayload, PeerId};

const UDP_BUF_SIZE: usize = 16384;

#[derive(Debug, Clone)]
pub struct DisseminationConfig {
    pub max_hops: u8,
    pub max_fanout: Option<usize>,
    pub max_ttl_secs: u64,
    pub clock_skew_ms: u64,
    pub max_visited_peers: usize,
    pub include_cross_zone_capabilities: bool,
    pub ack_timeout: Duration,
    pub max_retries: usize,
    pub verbose_logs: bool,
    pub dedup: DedupConfig,
}

impl Default for DisseminationConfig {
    fn default() -> Self {
        let max_ttl_secs = env_u64("RM_P2P_MAX_TTL_SECS", 300).max(1);
        let max_hops = env_u64("RM_P2P_MAX_HOPS", 3).min(u8::MAX as u64) as u8;
        let max_fanout = std::env::var("RM_P2P_MAX_FANOUT")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0);
        Self {
            max_hops,
            max_fanout,
            max_ttl_secs,
            clock_skew_ms: env_u64("RM_P2P_CLOCK_SKEW_MS", 30_000),
            max_visited_peers: env_u64("RM_P2P_MAX_VISITED", 32).max(1) as usize,
            include_cross_zone_capabilities: false,
            ack_timeout: Duration::from_millis(env_u64("RM_P2P_ACK_TIMEOUT_MS", 250).max(10)),
            max_retries: env_u64("RM_P2P_MAX_RETRIES", 2) as usize,
            verbose_logs: std::env::var("RM_P2P_LOG").ok().as_deref() == Some("1"),
            dedup: DedupConfig {
                max_entries: env_u64("RM_P2P_DEDUP_CAP", 10_000).max(1) as usize,
                min_retention: Duration::from_secs(max_ttl_secs.saturating_add(30)),
                max_retention: Duration::from_secs(max_ttl_secs.saturating_mul(3)),
            },
        }
    }
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[derive(Default)]
pub struct DisseminationMetrics {
    pub messages_generated: AtomicU64,
    pub messages_received: AtomicU64,
    pub messages_accepted_new: AtomicU64,
    pub messages_forwarded: AtomicU64,
    pub duplicates_suppressed: AtomicU64,
    pub expired_discarded: AtomicU64,
    pub invalid_discarded: AtomicU64,
    pub hop_limit_stopped: AtomicU64,
    pub stale_updates_ignored: AtomicU64,
    pub conflicts_detected: AtomicU64,
    pub send_attempts: AtomicU64,
    pub acks_accepted_new: AtomicU64,
    pub acks_duplicate: AtomicU64,
    pub acks_rejected: AtomicU64,
    pub ack_timeouts: AtomicU64,
    pub offline_enqueued: AtomicU64,
    pub max_forwarding_depth: AtomicU64,
    latencies_ms: Mutex<Vec<f64>>,
}

#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub messages_generated: u64,
    pub messages_received: u64,
    pub messages_accepted_new: u64,
    pub messages_forwarded: u64,
    pub duplicates_suppressed: u64,
    pub expired_discarded: u64,
    pub invalid_discarded: u64,
    pub hop_limit_stopped: u64,
    pub stale_updates_ignored: u64,
    pub conflicts_detected: u64,
    pub send_attempts: u64,
    pub acks_accepted_new: u64,
    pub acks_duplicate: u64,
    pub acks_rejected: u64,
    pub ack_timeouts: u64,
    pub offline_enqueued: u64,
    pub max_forwarding_depth: u64,
    pub mean_latency_ms: f64,
    pub p95_latency_ms: f64,
    pub dedup: DedupStats,
}

impl MetricsSnapshot {
    pub fn duplicate_suppression_rate(&self) -> f64 {
        if self.messages_received == 0 {
            0.0
        } else {
            self.duplicates_suppressed as f64 / self.messages_received as f64
        }
    }

    pub fn delivery_success_rate(&self) -> f64 {
        let total =
            self.acks_accepted_new + self.acks_duplicate + self.acks_rejected + self.ack_timeouts;
        if total == 0 {
            0.0
        } else {
            (self.acks_accepted_new + self.acks_duplicate) as f64 / total as f64
        }
    }

    pub fn forwarding_overhead(&self) -> f64 {
        if self.messages_generated == 0 {
            0.0
        } else {
            self.messages_forwarded as f64 / self.messages_generated as f64
        }
    }
}

impl DisseminationMetrics {
    pub fn record_latency_ms(&self, ms: f64) {
        self.latencies_ms.lock().unwrap().push(ms);
    }

    pub fn observe_depth(&self, depth: u8) {
        self.max_forwarding_depth
            .fetch_max(u64::from(depth), Relaxed);
    }

    pub fn snapshot(&self, dedup: DedupStats) -> MetricsSnapshot {
        let mut lats = self.latencies_ms.lock().unwrap().clone();
        let mean_latency_ms = if lats.is_empty() {
            0.0
        } else {
            lats.iter().sum::<f64>() / lats.len() as f64
        };
        lats.sort_by(f64::total_cmp);
        let p95_latency_ms = if lats.is_empty() {
            0.0
        } else {
            let idx = ((lats.len() as f64 * 0.95).ceil() as usize)
                .saturating_sub(1)
                .min(lats.len() - 1);
            lats[idx]
        };
        MetricsSnapshot {
            messages_generated: self.messages_generated.load(Relaxed),
            messages_received: self.messages_received.load(Relaxed),
            messages_accepted_new: self.messages_accepted_new.load(Relaxed),
            messages_forwarded: self.messages_forwarded.load(Relaxed),
            duplicates_suppressed: self.duplicates_suppressed.load(Relaxed),
            expired_discarded: self.expired_discarded.load(Relaxed),
            invalid_discarded: self.invalid_discarded.load(Relaxed),
            hop_limit_stopped: self.hop_limit_stopped.load(Relaxed),
            stale_updates_ignored: self.stale_updates_ignored.load(Relaxed),
            conflicts_detected: self.conflicts_detected.load(Relaxed),
            send_attempts: self.send_attempts.load(Relaxed),
            acks_accepted_new: self.acks_accepted_new.load(Relaxed),
            acks_duplicate: self.acks_duplicate.load(Relaxed),
            acks_rejected: self.acks_rejected.load(Relaxed),
            ack_timeouts: self.ack_timeouts.load(Relaxed),
            offline_enqueued: self.offline_enqueued.load(Relaxed),
            max_forwarding_depth: self.max_forwarding_depth.load(Relaxed),
            mean_latency_ms,
            p95_latency_ms,
            dedup,
        }
    }
}

type AckWaiterKey = (String, PeerId);

/// Persistent P2P dissemination peer with its own bound UDP listening socket.
pub struct P2pNode {
    pub peer_id: PeerId,
    pub local_addr: SocketAddr,
    sock: Arc<UdpSocket>,
    cfg: DisseminationConfig,
    dedup: DuplicateCache,
    state: EntityVersionTracker,
    directory: Arc<dyn PeerDirectory>,
    offline: Arc<dyn OfflineDeliveryHook>,
    consistency: Arc<dyn ConsistencyHook>,
    pending_acks: Arc<Mutex<HashMap<AckWaiterKey, oneshot::Sender<P2pAck>>>>,
    metrics: Arc<DisseminationMetrics>,
    seq: AtomicU64,
    boot_nonce: u64,
    online: AtomicBool,
    shutdown: Arc<Notify>,
}

impl P2pNode {
    pub async fn bind(
        peer_id: impl Into<PeerId>,
        bind_addr: SocketAddr,
        cfg: DisseminationConfig,
        directory: Arc<dyn PeerDirectory>,
        offline: Arc<dyn OfflineDeliveryHook>,
        consistency: Arc<dyn ConsistencyHook>,
    ) -> Result<Arc<Self>, String> {
        let sock = UdpSocket::bind(bind_addr)
            .await
            .map_err(|e| format!("bind P2P socket on {bind_addr}: {e}"))?;
        let local_addr = sock
            .local_addr()
            .map_err(|e| format!("read P2P local addr: {e}"))?;
        let dedup = DuplicateCache::new(cfg.dedup.clone());
        let boot_nonce = now_epoch_ms();
        Ok(Arc::new(Self {
            peer_id: peer_id.into(),
            local_addr,
            sock: Arc::new(sock),
            cfg,
            dedup,
            state: EntityVersionTracker::new(),
            directory,
            offline,
            consistency,
            pending_acks: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(DisseminationMetrics::default()),
            seq: AtomicU64::new(1),
            boot_nonce,
            online: AtomicBool::new(true),
            shutdown: Arc::new(Notify::new()),
        }))
    }

    pub fn set_online(&self, online: bool) {
        self.online.store(online, Relaxed);
    }

    pub fn is_online(&self) -> bool {
        self.online.load(Relaxed)
    }

    pub fn next_message_id(&self) -> String {
        let s = self.seq.fetch_add(1, Relaxed);
        format!("{}:{}:{s}", self.peer_id, self.boot_nonce)
    }

    pub fn entity_state(&self, entity_id: &str) -> Option<EntityState> {
        self.state.get(entity_id)
    }

    pub fn metrics_snapshot(&self) -> MetricsSnapshot {
        self.metrics.snapshot(self.dedup.stats())
    }

    pub fn stop(&self) {
        self.shutdown.notify_waiters();
    }

    /// Spawns the persistent UDP receiver loop for this peer.
    pub fn spawn_receiver(self: &Arc<Self>) -> JoinHandle<()> {
        let node = Arc::clone(self);
        tokio::spawn(async move {
            let mut buf = vec![0u8; UDP_BUF_SIZE];
            loop {
                tokio::select! {
                    _ = node.shutdown.notified() => break,
                    recv = node.sock.recv_from(&mut buf) => {
                        let Ok((size, source)) = recv else {
                            continue;
                        };
                        if !node.is_online() {
                            continue;
                        }
                        let payload = buf[..size].to_vec();
                        let handler = Arc::clone(&node);
                        tokio::spawn(async move {
                            handler.handle_datagram(&payload, source).await;
                        });
                    }
                }
            }
        })
    }

    /// Publishes a new update directly to relevant peers via P2P UDP.
    pub async fn publish(
        self: &Arc<Self>,
        zone: crate::types::ZoneId,
        entity_id: impl Into<String>,
        version: u64,
        ttl_secs: u64,
        payload: P2pPayload,
    ) -> P2pEnvelope {
        self.publish_with_hops(
            zone,
            entity_id,
            version,
            ttl_secs,
            self.cfg.max_hops,
            payload,
        )
        .await
    }

    pub async fn publish_with_hops(
        self: &Arc<Self>,
        zone: crate::types::ZoneId,
        entity_id: impl Into<String>,
        version: u64,
        ttl_secs: u64,
        max_hops: u8,
        payload: P2pPayload,
    ) -> P2pEnvelope {
        let env = P2pEnvelope {
            message_id: self.next_message_id(),
            origin_peer: self.peer_id.clone(),
            forwarded_by: self.peer_id.clone(),
            zone,
            entity_id: entity_id.into(),
            version,
            created_at_ms: now_epoch_ms(),
            ttl_secs,
            hop_limit: max_hops,
            max_hops,
            visited_peers: vec![self.peer_id.clone()],
            payload,
        };
        self.publish_envelope(env.clone()).await;
        env
    }

    /// Publishes a pre-constructed envelope (records in local dedup/state first so echoes are suppressed).
    pub async fn publish_envelope(self: &Arc<Self>, env: P2pEnvelope) {
        self.metrics.messages_generated.fetch_add(1, Relaxed);
        let _ = self.dedup.check_and_insert(&env.message_id, env.ttl_secs);
        let disposition = self.state.apply(&env);
        self.consistency.on_entity_update(&env, &disposition).await;
        self.forward_envelope(&env, None).await;
    }

    /// Injects an envelope directly (useful for testing delayed/offline/retransmitted packets).
    pub async fn handle_datagram(self: &Arc<Self>, bytes: &[u8], source: SocketAddr) {
        let msg = match serde_json::from_slice::<P2pMsg>(bytes) {
            Ok(msg) => msg,
            Err(err) => {
                self.metrics.invalid_discarded.fetch_add(1, Relaxed);
                self.log_event(&format!(
                    "P2P_DISSEM,peer={},action=malformed_packet,from={},err={}",
                    self.peer_id, source, err
                ));
                return;
            }
        };

        match msg {
            P2pMsg::Ack(ack) => {
                let key = (ack.message_id.clone(), ack.from_peer.clone());
                if let Some(tx) = self.pending_acks.lock().unwrap().remove(&key) {
                    let _ = tx.send(ack);
                }
            }
            P2pMsg::Disseminate(env) => {
                let status = self.process_incoming(env, Some(source)).await;
                let _ = status;
            }
        }
    }

    /// Core receive pipeline: validate -> expiration -> atomic dedup -> version/consistency -> bounded forward.
    pub async fn process_incoming(
        self: &Arc<Self>,
        env: P2pEnvelope,
        reply_addr: Option<SocketAddr>,
    ) -> DeliveryAckStatus {
        self.metrics.messages_received.fetch_add(1, Relaxed);
        let now_ms = now_epoch_ms();

        if let Err(reason) = env.validate(self.cfg.max_ttl_secs, self.cfg.max_visited_peers) {
            self.metrics.invalid_discarded.fetch_add(1, Relaxed);
            let status = DeliveryAckStatus::RejectedInvalid {
                reason: reason.clone(),
            };
            self.send_ack(reply_addr, &env.message_id, status.clone())
                .await;
            self.log_envelope(&env, "rejected_invalid", 0, 0, 0, &reason);
            return status;
        }

        if env.is_expired(now_ms, self.cfg.clock_skew_ms) {
            self.metrics.expired_discarded.fetch_add(1, Relaxed);
            let status = DeliveryAckStatus::RejectedExpired;
            self.send_ack(reply_addr, &env.message_id, status.clone())
                .await;
            self.log_envelope(&env, "rejected_expired", 0, 0, 0, "ttl_expired");
            return status;
        }

        if self.dedup.check_and_insert(&env.message_id, env.ttl_secs) == DedupOutcome::Duplicate {
            self.metrics.duplicates_suppressed.fetch_add(1, Relaxed);
            let status = DeliveryAckStatus::DuplicateIgnored;
            self.send_ack(reply_addr, &env.message_id, status.clone())
                .await;
            self.log_envelope(&env, "duplicate_suppressed", 0, 0, 0, "seen");
            return status;
        }

        self.metrics.messages_accepted_new.fetch_add(1, Relaxed);
        self.metrics.observe_depth(env.forwarding_depth());
        let latency_ms = now_ms.saturating_sub(env.created_at_ms) as f64;
        self.metrics.record_latency_ms(latency_ms);

        let disposition = self.state.apply(&env);
        match &disposition {
            EntityUpdateDisposition::IgnoredStale { .. } => {
                self.metrics.stale_updates_ignored.fetch_add(1, Relaxed);
            }
            EntityUpdateDisposition::ConcurrentConflict { .. } => {
                self.metrics.conflicts_detected.fetch_add(1, Relaxed);
            }
            EntityUpdateDisposition::AppliedNewer => {}
        }
        self.consistency.on_entity_update(&env, &disposition).await;

        // Acknowledge receipt immediately before/alongside forwarding (never forward ACKs).
        self.send_ack(reply_addr, &env.message_id, DeliveryAckStatus::AcceptedNew)
            .await;

        let (selected, ok_sends, fail_sends) =
            self.forward_envelope(&env, Some(&disposition)).await;
        let note = if env.payload.is_domain_ack() {
            "domain_ack_accepted"
        } else {
            "accepted"
        };
        self.log_envelope(&env, note, selected, ok_sends, fail_sends, "ok");
        DeliveryAckStatus::AcceptedNew
    }

    /// Flushes still-valid pending updates from `OfflineDeliveryHook` directly to `target_peer`.
    pub async fn deliver_pending_to(self: &Arc<Self>, target_peer: &PeerId) -> usize {
        let Some(peer) = self.directory.get_peer(target_peer).await else {
            return 0;
        };
        if !peer.online {
            return 0;
        }
        let pending = self
            .offline
            .drain_pending_for(target_peer, now_epoch_ms())
            .await;
        let mut delivered = 0usize;
        for env in pending {
            if self.send_with_retries(&peer, env).await {
                delivered += 1;
            }
        }
        delivered
    }

    async fn forward_envelope(
        self: &Arc<Self>,
        env: &P2pEnvelope,
        _disposition: Option<&EntityUpdateDisposition>,
    ) -> (usize, usize, usize) {
        let Some(next_env) = env.next_hop(&self.peer_id, self.cfg.max_visited_peers) else {
            self.metrics.hop_limit_stopped.fetch_add(1, Relaxed);
            return (0, 0, 0);
        };

        let query = RelevanceQuery {
            zone: env.zone,
            required_capabilities: env.payload.required_capabilities(),
            resource_kind: env.payload.resource_kind(),
            entity_id: &env.entity_id,
            include_cross_zone_capabilities: self.cfg.include_cross_zone_capabilities,
        };
        let candidates = self.directory.query_relevant(&self.peer_id, &query).await;
        let mut targets: Vec<PeerRecord> = candidates
            .into_iter()
            .filter(|peer| {
                peer.peer_id != self.peer_id
                    && peer.peer_id != env.origin_peer
                    && peer.peer_id != env.forwarded_by
                    && !env.visited_peers.contains(&peer.peer_id)
            })
            .collect();

        if let Some(limit) = self.cfg.max_fanout {
            targets.truncate(limit);
        }
        let selected = targets.len();
        if selected == 0 {
            return (0, 0, 0);
        }

        let mut sends = JoinSet::new();
        for peer in targets {
            let node = Arc::clone(self);
            let env_copy = next_env.clone();
            sends.spawn(async move {
                if !peer.online {
                    node.metrics.offline_enqueued.fetch_add(1, Relaxed);
                    node.offline.enqueue_pending(&peer.peer_id, env_copy).await;
                    return false;
                }
                node.metrics.messages_forwarded.fetch_add(1, Relaxed);
                if node.send_with_retries(&peer, env_copy.clone()).await {
                    true
                } else {
                    node.metrics.offline_enqueued.fetch_add(1, Relaxed);
                    node.offline.enqueue_pending(&peer.peer_id, env_copy).await;
                    false
                }
            });
        }

        let mut ok_sends = 0usize;
        let mut fail_sends = 0usize;
        while let Some(res) = sends.join_next().await {
            match res {
                Ok(true) => ok_sends += 1,
                _ => fail_sends += 1,
            }
        }
        (selected, ok_sends, fail_sends)
    }

    async fn send_with_retries(&self, target: &PeerRecord, env: P2pEnvelope) -> bool {
        let bytes = match serde_json::to_vec(&P2pMsg::Disseminate(env.clone())) {
            Ok(bytes) => bytes,
            Err(_) => return false,
        };
        let key = (env.message_id.clone(), target.peer_id.clone());

        for attempt in 0..=self.cfg.max_retries {
            let (tx, rx) = oneshot::channel();
            self.pending_acks.lock().unwrap().insert(key.clone(), tx);

            self.metrics.send_attempts.fetch_add(1, Relaxed);
            if self.sock.send_to(&bytes, target.p2p_addr).await.is_err() {
                self.pending_acks.lock().unwrap().remove(&key);
                if attempt < self.cfg.max_retries {
                    sleep(Duration::from_millis(10)).await;
                }
                continue;
            }

            match tokio::time::timeout(self.cfg.ack_timeout, rx).await {
                Ok(Ok(ack)) => {
                    match ack.status {
                        DeliveryAckStatus::AcceptedNew => {
                            self.metrics.acks_accepted_new.fetch_add(1, Relaxed);
                        }
                        DeliveryAckStatus::DuplicateIgnored => {
                            self.metrics.acks_duplicate.fetch_add(1, Relaxed);
                        }
                        DeliveryAckStatus::RejectedExpired
                        | DeliveryAckStatus::RejectedInvalid { .. } => {
                            self.metrics.acks_rejected.fetch_add(1, Relaxed);
                        }
                    }
                    return true;
                }
                Ok(Err(_)) | Err(_) => {
                    self.pending_acks.lock().unwrap().remove(&key);
                }
            }
        }
        self.metrics.ack_timeouts.fetch_add(1, Relaxed);
        false
    }

    async fn send_ack(
        &self,
        reply_addr: Option<SocketAddr>,
        message_id: &str,
        status: DeliveryAckStatus,
    ) {
        let Some(addr) = reply_addr else {
            return;
        };
        let ack = P2pMsg::Ack(P2pAck {
            message_id: message_id.to_string(),
            from_peer: self.peer_id.clone(),
            status,
        });
        if let Ok(bytes) = serde_json::to_vec(&ack) {
            let _ = self.sock.send_to(&bytes, addr).await;
        }
    }

    fn log_envelope(
        &self,
        env: &P2pEnvelope,
        status: &str,
        selected_peers: usize,
        ok_sends: usize,
        fail_sends: usize,
        detail: &str,
    ) {
        self.log_event(&format!(
            "P2P_DISSEM,msg_id={},type={},origin={},receiver={},prev_hop={},entity={},zone={},hops_left={},status={},selected={},sent_ok={},sent_fail={},detail={}",
            env.message_id,
            env.payload.kind_name(),
            env.origin_peer,
            self.peer_id,
            env.forwarded_by,
            env.entity_id,
            env.zone,
            env.hop_limit,
            status,
            selected_peers,
            ok_sends,
            fail_sends,
            detail
        ));
    }

    fn log_event(&self, line: &str) {
        if self.cfg.verbose_logs {
            println!("{line}");
        }
    }
}

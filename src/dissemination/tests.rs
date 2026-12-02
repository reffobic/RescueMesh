//! Comprehensive unit and UDP integration tests for Phase 2 P2P dissemination.

use super::{
    dedup::{DedupConfig, DedupOutcome, DuplicateCache},
    interfaces::{
        ConsistencyHook, EntityUpdateDisposition, MockConsistencyHook, MockOfflineQueue,
        MockPeerDirectory, OfflineDeliveryHook, PeerDirectory, PeerRecord,
    },
    types::{now_epoch_ms, DeliveryAckStatus, EntityKind, P2pEnvelope, P2pMsg, P2pPayload, PeerId},
    DisseminationConfig, P2pNode,
};
use crate::types::{Capability, IncidentCategory, IncidentStatus, Resource, ResourceKind};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, task::JoinSet, time::sleep};

fn test_cfg() -> DisseminationConfig {
    let mut cfg = DisseminationConfig::default();
    cfg.ack_timeout = Duration::from_millis(80);
    cfg.max_retries = 1;
    cfg.verbose_logs = false;
    cfg
}

async fn spawn_peer(
    id: &str,
    zones: Vec<u32>,
    caps: Vec<Capability>,
    dir: Arc<MockPeerDirectory>,
    offline: Arc<dyn OfflineDeliveryHook>,
    consistency: Arc<dyn ConsistencyHook>,
    cfg: DisseminationConfig,
) -> Arc<P2pNode> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node = P2pNode::bind(id, addr, cfg, dir.clone(), offline, consistency)
        .await
        .unwrap();
    dir.upsert_peer(PeerRecord {
        peer_id: id.to_string(),
        p2p_addr: node.local_addr,
        subscribed_zones: zones,
        capabilities: caps,
        resource_interests: vec![ResourceKind::Generator, ResourceKind::MedKit],
        involved_entities: vec![],
        online: true,
        last_seen_ms: now_epoch_ms(),
    });
    node.spawn_receiver();
    node
}

fn incident_payload(reporter: &str, sev: u8) -> P2pPayload {
    P2pPayload::IncidentAnnounce {
        reporter_id: reporter.to_string(),
        category: IncidentCategory::PowerOutage,
        severity: sev,
        status: IncidentStatus::Open,
        required_capabilities: vec![Capability::Electrical],
        description: "Substation trip".into(),
    }
}

#[tokio::test]
async fn first_time_acceptance_and_distinct_updates_for_same_incident() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let a = spawn_peer(
        "peer-a",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let b = spawn_peer(
        "peer-b",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;

    let env1 = a
        .publish(1, "inc-100", 1, 120, incident_payload("peer-a", 3))
        .await;
    let env2 = a
        .publish(
            1,
            "inc-100",
            2,
            120,
            P2pPayload::IncidentStatusUpdate {
                status: IncidentStatus::Assigned,
                severity: Some(4),
                note: "Crew dispatched".into(),
            },
        )
        .await;

    assert_ne!(env1.message_id, env2.message_id);
    sleep(Duration::from_millis(60)).await;

    let snap_b = b.metrics_snapshot();
    assert_eq!(snap_b.messages_accepted_new, 2);
    assert_eq!(snap_b.duplicates_suppressed, 0);
    let state_b = b.entity_state("inc-100").unwrap();
    assert_eq!(state_b.version, 2);
    assert_eq!(state_b.last_message_id, env2.message_id);

    a.stop();
    b.stop();
}

#[tokio::test]
async fn duplicate_suppression_across_retransmission_and_dual_paths() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());

    let a = spawn_peer(
        "A",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let b = spawn_peer(
        "B",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let c = spawn_peer(
        "C",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let d = spawn_peer(
        "D",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;

    // Diamond topology: A -> {B, C} -> D
    dir.set_neighbors("A", vec!["B".into(), "C".into()]);
    dir.set_neighbors("B", vec!["D".into()]);
    dir.set_neighbors("C", vec!["D".into()]);
    dir.set_neighbors("D", vec![]);

    let env = a
        .publish(1, "inc-diamond", 1, 120, incident_payload("A", 4))
        .await;
    sleep(Duration::from_millis(100)).await;

    // Retransmit the exact same message directly to D twice more.
    assert_eq!(
        d.process_incoming(env.clone(), None).await,
        DeliveryAckStatus::DuplicateIgnored
    );
    assert_eq!(
        d.process_incoming(env.clone(), None).await,
        DeliveryAckStatus::DuplicateIgnored
    );

    let snap_d = d.metrics_snapshot();
    assert_eq!(
        snap_d.messages_accepted_new, 1,
        "D must process the update once"
    );
    assert!(
        snap_d.duplicates_suppressed >= 3,
        "D must suppress dual-path + retransmitted duplicates: {}",
        snap_d.duplicates_suppressed
    );
    assert_eq!(snap_d.messages_forwarded, 0);

    for p in [a, b, c, d] {
        p.stop();
    }
}

#[tokio::test]
async fn bounded_forwarding_stops_at_zero_and_excludes_sender_and_visited() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());

    let a = spawn_peer(
        "A",
        vec![2],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let b = spawn_peer(
        "B",
        vec![2],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let c = spawn_peer(
        "C",
        vec![2],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let d = spawn_peer(
        "D",
        vec![2],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;

    // Linear chain A <-> B <-> C <-> D (bidirectional to also test sender exclusion)
    dir.set_neighbors("A", vec!["B".into()]);
    dir.set_neighbors("B", vec!["A".into(), "C".into()]);
    dir.set_neighbors("C", vec!["B".into(), "D".into()]);
    dir.set_neighbors("D", vec!["C".into()]);

    // max_hops = 2: A(2) -> B(1) -> C(0) -> stops; D must NOT receive.
    let _ = a
        .publish_with_hops(2, "inc-chain", 1, 120, 2, incident_payload("A", 5))
        .await;
    sleep(Duration::from_millis(120)).await;

    assert!(b.entity_state("inc-chain").is_some());
    assert!(c.entity_state("inc-chain").is_some());
    assert!(
        d.entity_state("inc-chain").is_none(),
        "D is 3 hops away and must not receive hop_limit=2 update"
    );

    assert_eq!(c.metrics_snapshot().hop_limit_stopped, 1);
    assert_eq!(c.metrics_snapshot().messages_forwarded, 0);
    // B must never forward back to A (only forwarded to C)
    assert_eq!(b.metrics_snapshot().messages_forwarded, 1);
    assert_eq!(a.metrics_snapshot().messages_received, 0);

    // Explicit hop_limit == 0 test on direct publish
    let _ = d
        .publish_with_hops(2, "inc-zero", 1, 120, 0, incident_payload("D", 2))
        .await;
    sleep(Duration::from_millis(60)).await;
    assert_eq!(d.metrics_snapshot().hop_limit_stopped, 1);
    assert!(c.entity_state("inc-zero").is_none());

    for p in [a, b, c, d] {
        p.stop();
    }
}

#[tokio::test]
async fn zone_filtering_avoids_unrelated_peers_and_supports_involved_entities() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());

    let sender = spawn_peer(
        "sender-z1",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let relevant = spawn_peer(
        "peer-z1",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let unrelated = spawn_peer(
        "peer-z9",
        vec![9],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let involved = spawn_peer(
        "peer-inv",
        vec![9],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    dir.add_involved_entity("peer-inv", "inc-z1");
    assert_eq!(dir.list_online_peers().await.len(), 4);

    let _ = sender
        .publish(1, "inc-z1", 1, 120, incident_payload("sender-z1", 3))
        .await;
    sleep(Duration::from_millis(80)).await;

    assert!(relevant.entity_state("inc-z1").is_some());
    assert!(involved.entity_state("inc-z1").is_some());
    assert!(unrelated.entity_state("inc-z1").is_none());
    assert_eq!(unrelated.metrics_snapshot().messages_received, 0);

    let snap_sender = sender.metrics_snapshot();
    assert!(snap_sender.send_attempts >= 2);
    assert!(snap_sender.delivery_success_rate() > 0.99);
    assert_eq!(relevant.metrics_snapshot().messages_accepted_new, 1);
    assert!(relevant.metrics_snapshot().duplicate_suppression_rate() >= 0.0);
    assert_eq!(unrelated.metrics_snapshot().forwarding_overhead(), 0.0);

    for p in [sender, relevant, unrelated, involved] {
        p.stop();
    }
}

#[tokio::test]
async fn resource_updates_reject_older_versions_and_preserve_speculative_flag() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let peer = spawn_peer(
        "res-peer",
        vec![3],
        vec![],
        dir.clone(),
        off,
        cons.clone(),
        test_cfg(),
    )
    .await;

    let newer = P2pEnvelope {
        message_id: "origin-1:100:2".into(),
        origin_peer: "origin-1".into(),
        forwarded_by: "origin-1".into(),
        zone: 3,
        entity_id: "RES-GEN-1".into(),
        version: 2,
        created_at_ms: now_epoch_ms(),
        ttl_secs: 120,
        hop_limit: 0,
        max_hops: 2,
        visited_peers: vec!["origin-1".into()],
        payload: P2pPayload::ResourceAvailabilityUpdate {
            kind: ResourceKind::Generator,
            quantity: 1,
            availability: 0.4,
            speculative: true,
        },
    };
    let older = P2pEnvelope {
        message_id: "origin-1:100:1".into(),
        version: 1,
        payload: P2pPayload::ResourceOffer {
            resource: Resource {
                id: "RES-GEN-1".into(),
                kind: ResourceKind::Generator,
                zone: 3,
                quantity: 3,
                availability: 1.0,
            },
            owner_id: "origin-1".into(),
            speculative: false,
        },
        ..newer.clone()
    };

    assert_eq!(
        peer.process_incoming(newer.clone(), None).await,
        DeliveryAckStatus::AcceptedNew
    );
    assert_eq!(
        peer.process_incoming(older.clone(), None).await,
        DeliveryAckStatus::AcceptedNew
    );

    let st = peer.entity_state("RES-GEN-1").unwrap();
    assert_eq!(
        st.version, 2,
        "older version must not overwrite newer state"
    );
    assert!(st.speculative, "speculative status must be preserved");
    assert_eq!(peer.metrics_snapshot().stale_updates_ignored, 1);
    assert!(cons.events().iter().any(|e| {
        e.entity_id == "RES-GEN-1"
            && e.version == 1
            && !e.speculative
            && e.message_id == "origin-1:100:1"
            && matches!(
                e.disposition,
                EntityUpdateDisposition::IgnoredStale { latest_version: 2 }
            )
    }));

    peer.stop();
}

#[tokio::test]
async fn concurrent_duplicate_arrivals_accept_exactly_once() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let peer = spawn_peer("conc-peer", vec![1], vec![], dir, off, cons, test_cfg()).await;

    let env = P2pEnvelope {
        message_id: "origin-conc:1:1".into(),
        origin_peer: "origin-conc".into(),
        forwarded_by: "origin-conc".into(),
        zone: 1,
        entity_id: "inc-conc".into(),
        version: 1,
        created_at_ms: now_epoch_ms(),
        ttl_secs: 120,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["origin-conc".into()],
        payload: incident_payload("origin-conc", 3),
    };

    let mut tasks = JoinSet::new();
    for _ in 0..16 {
        let p = Arc::clone(&peer);
        let e = env.clone();
        tasks.spawn(async move { p.process_incoming(e, None).await });
    }

    let mut accepted = 0usize;
    let mut dupes = 0usize;
    while let Some(res) = tasks.join_next().await {
        match res.unwrap() {
            DeliveryAckStatus::AcceptedNew => accepted += 1,
            DeliveryAckStatus::DuplicateIgnored => dupes += 1,
            other => panic!("unexpected status: {other:?}"),
        }
    }

    assert_eq!(accepted, 1);
    assert_eq!(dupes, 15);
    assert_eq!(peer.metrics_snapshot().messages_accepted_new, 1);
    assert_eq!(peer.metrics_snapshot().duplicates_suppressed, 15);
    peer.stop();
}

#[test]
fn duplicate_cache_enforces_capacity_and_ttl_expiration() {
    let cache = DuplicateCache::new(DedupConfig {
        max_entries: 2,
        min_retention: Duration::from_secs(10),
        max_retention: Duration::from_secs(60),
    });
    let t0 = Instant::now();

    assert_eq!(
        cache.check_and_insert_at("m1", 10, t0),
        DedupOutcome::AcceptedNew
    );
    assert_eq!(
        cache.check_and_insert_at("m1", 10, t0),
        DedupOutcome::Duplicate
    );
    assert_eq!(
        cache.check_and_insert_at("m2", 10, t0),
        DedupOutcome::AcceptedNew
    );
    // Capacity = 2 -> m3 evicts oldest (m1)
    assert_eq!(
        cache.check_and_insert_at("m3", 10, t0),
        DedupOutcome::AcceptedNew
    );
    let stats = cache.stats();
    assert_eq!(stats.capacity_evictions, 1);
    assert!(!cache.contains_at("m1", t0));

    // After retention expires, remaining entries are evicted cleanly
    let t_after = t0 + Duration::from_secs(11);
    assert_eq!(
        cache.check_and_insert_at("m4", 10, t_after),
        DedupOutcome::AcceptedNew
    );
    assert!(!cache.contains_at("m2", t_after));
    assert!(!cache.contains_at("m3", t_after));
    assert!(cache.check_and_insert_at("m4", 10, t_after) == DedupOutcome::Duplicate);
}

#[tokio::test]
async fn expired_message_is_rejected_and_not_forwarded() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let receiver = spawn_peer(
        "rx",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let downstream = spawn_peer("down", vec![1], vec![], dir.clone(), off, cons, test_cfg()).await;

    let expired = P2pEnvelope {
        message_id: "old:1:1".into(),
        origin_peer: "old".into(),
        forwarded_by: "old".into(),
        zone: 1,
        entity_id: "inc-expired".into(),
        version: 1,
        created_at_ms: now_epoch_ms().saturating_sub(120_000),
        ttl_secs: 10,
        hop_limit: 2,
        max_hops: 2,
        visited_peers: vec!["old".into()],
        payload: incident_payload("old", 2),
    };

    assert_eq!(
        receiver.process_incoming(expired, None).await,
        DeliveryAckStatus::RejectedExpired
    );
    sleep(Duration::from_millis(40)).await;
    assert_eq!(receiver.metrics_snapshot().expired_discarded, 1);
    assert_eq!(receiver.metrics_snapshot().messages_forwarded, 0);
    assert!(downstream.entity_state("inc-expired").is_none());

    receiver.stop();
    downstream.stop();
}

#[tokio::test]
async fn non_blocking_ack_retry_and_offline_reconnection_delivery() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());

    let mut cfg = test_cfg();
    cfg.ack_timeout = Duration::from_millis(60);
    cfg.max_retries = 2;

    let a = spawn_peer(
        "A",
        vec![4],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        cfg.clone(),
    )
    .await;
    let b = spawn_peer(
        "B",
        vec![4],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        cfg.clone(),
    )
    .await;
    let c = spawn_peer(
        "C",
        vec![4],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        cfg.clone(),
    )
    .await;

    // Disconnect C before A publishes
    c.set_online(false);
    dir.set_online("C", false, now_epoch_ms());

    let started = Instant::now();
    let env = a
        .publish(4, "inc-off", 1, 120, incident_payload("A", 4))
        .await;
    // B receives quickly without waiting for C's offline status
    sleep(Duration::from_millis(30)).await;
    assert!(b.entity_state("inc-off").is_some());
    assert!(started.elapsed() < Duration::from_millis(500));

    // Also enqueue an already-expired pending message for C to verify expiration on reconnect
    let stale_pending = P2pEnvelope {
        message_id: "A:expired:99".into(),
        origin_peer: "A".into(),
        forwarded_by: "A".into(),
        zone: 4,
        entity_id: "inc-expired-off".into(),
        version: 1,
        created_at_ms: now_epoch_ms().saturating_sub(120_000),
        ttl_secs: 5,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["A".into()],
        payload: incident_payload("A", 1),
    };
    off.enqueue_pending(&PeerId::from("C"), stale_pending).await;

    // Reconnect C and deliver valid pending updates directly over P2P
    c.set_online(true);
    dir.set_online("C", true, now_epoch_ms());
    let flushed = a.deliver_pending_to(&PeerId::from("C")).await;
    sleep(Duration::from_millis(50)).await;

    assert_eq!(
        flushed, 1,
        "only the non-expired pending update should be delivered"
    );
    let state_c = c.entity_state("inc-off").unwrap();
    assert_eq!(state_c.last_message_id, env.message_id);
    assert!(c.entity_state("inc-expired-off").is_none());
    assert_eq!(off.stats().expired_discarded, 1);

    // Re-delivering the same message_id again is suppressed as a duplicate
    assert_eq!(
        c.process_incoming(env, None).await,
        DeliveryAckStatus::DuplicateIgnored
    );
    assert_eq!(c.metrics_snapshot().duplicates_suppressed, 1);

    for p in [a, b, c] {
        p.stop();
    }
}

#[tokio::test]
async fn conflict_detection_and_conflict_notice_dissemination() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());

    let peer_a = spawn_peer(
        "peer-a",
        vec![5],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let peer_b = spawn_peer(
        "peer-b",
        vec![5],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;

    // Two different origins claim version 1 of RES-5 with conflicting assignments
    let claim_1 = P2pEnvelope {
        message_id: "peer-x:1:1".into(),
        origin_peer: "peer-x".into(),
        forwarded_by: "peer-x".into(),
        zone: 5,
        entity_id: "RES-5".into(),
        version: 1,
        created_at_ms: now_epoch_ms(),
        ttl_secs: 120,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["peer-x".into()],
        payload: P2pPayload::ResourceAssignmentUpdate {
            incident_id: "INC-1".into(),
            assigned_to: "peer-x".into(),
            lease_id: None,
            speculative: true,
        },
    };
    let claim_2 = P2pEnvelope {
        message_id: "peer-y:1:1".into(),
        origin_peer: "peer-y".into(),
        forwarded_by: "peer-y".into(),
        zone: 5,
        entity_id: "RES-5".into(),
        version: 1,
        created_at_ms: now_epoch_ms(),
        ttl_secs: 120,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["peer-y".into()],
        payload: P2pPayload::ResourceAssignmentUpdate {
            incident_id: "INC-2".into(),
            assigned_to: "peer-y".into(),
            lease_id: None,
            speculative: true,
        },
    };

    peer_a.process_incoming(claim_1, None).await;
    peer_a.process_incoming(claim_2, None).await;

    let st = peer_a.entity_state("RES-5").unwrap();
    assert!(st.has_conflict);
    assert_eq!(peer_a.metrics_snapshot().conflicts_detected, 1);
    assert!(cons.events().iter().any(|e| matches!(
        e.disposition,
        EntityUpdateDisposition::ConcurrentConflict {
            existing_version: 1,
            ..
        }
    )));

    // Disseminate ConflictNotice to peer_b
    let notice = peer_a
        .publish(
            5,
            "RES-5",
            2,
            120,
            P2pPayload::ConflictNotice {
                entity_kind: EntityKind::Resource,
                conflicting_versions: vec![(1, "peer-x".into()), (1, "peer-y".into())],
                detail: "Concurrent speculative claims at version 1".into(),
            },
        )
        .await;
    sleep(Duration::from_millis(60)).await;

    let b_state = peer_b.entity_state("RES-5").unwrap();
    assert_eq!(b_state.last_message_id, notice.message_id);
    assert_eq!(b_state.version, 2);

    peer_a.stop();
    peer_b.stop();
}

#[tokio::test]
async fn malformed_datagram_and_domain_ack_do_not_break_or_loop() {
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(16, 64, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let peer = spawn_peer(
        "p1",
        vec![1],
        vec![],
        dir.clone(),
        off.clone(),
        cons.clone(),
        test_cfg(),
    )
    .await;
    let peer2 = spawn_peer("p2", vec![1], vec![], dir, off, cons, test_cfg()).await;

    let raw_sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    raw_sender
        .send_to(b"{not-valid-p2p-json", peer.local_addr)
        .await
        .unwrap();
    sleep(Duration::from_millis(40)).await;
    assert_eq!(peer.metrics_snapshot().invalid_discarded, 1);

    // Domain IncidentAck is accepted without generating another ack loop
    let ack_env = peer
        .publish(
            1,
            "inc-ack",
            1,
            60,
            P2pPayload::IncidentAck {
                acked_message_id: "orig-1".into(),
                responder_id: "p1".into(),
                note: "Received".into(),
            },
        )
        .await;
    sleep(Duration::from_millis(60)).await;
    assert_eq!(
        peer2.entity_state("inc-ack").unwrap().last_message_id,
        ack_env.message_id
    );
    assert_eq!(peer.metrics_snapshot().messages_generated, 1);
    assert_eq!(peer2.metrics_snapshot().messages_generated, 0);
    assert_eq!(peer2.state.snapshot().len(), 1);

    // Invalid envelope fields are rejected cleanly
    let mut bad_env = ack_env;
    bad_env.message_id.clear();
    let bad_bytes = serde_json::to_vec(&P2pMsg::Disseminate(bad_env)).unwrap();
    raw_sender
        .send_to(&bad_bytes, peer2.local_addr)
        .await
        .unwrap();
    sleep(Duration::from_millis(40)).await;
    assert_eq!(peer2.metrics_snapshot().invalid_discarded, 1);

    peer.stop();
    peer2.stop();
}

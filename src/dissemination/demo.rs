//! Repeatable demonstration runner for Phase 2 Scenarios A through G.
//!
//! Run with:
//!   cargo run -- p2p-demo [all|A|B|C|D|E|F|G]

use super::{
    interfaces::{
        MockConsistencyHook, MockOfflineQueue, MockPeerDirectory, OfflineDeliveryHook, PeerRecord,
    },
    types::{now_epoch_ms, P2pEnvelope, P2pPayload, PeerId},
    DisseminationConfig, P2pNode,
};
use crate::types::{Capability, IncidentCategory, IncidentStatus, Resource, ResourceKind};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::sleep;

fn demo_config(verbose: bool) -> DisseminationConfig {
    let mut cfg = DisseminationConfig::default();
    cfg.ack_timeout = Duration::from_millis(80);
    cfg.max_retries = 1;
    cfg.verbose_logs = verbose;
    cfg
}

async fn make_demo_peer<Q: OfflineDeliveryHook + 'static>(
    id: &str,
    zones: Vec<u32>,
    caps: Vec<Capability>,
    dir: &Arc<MockPeerDirectory>,
    off: &Arc<Q>,
    cons: &Arc<MockConsistencyHook>,
    cfg: DisseminationConfig,
) -> Arc<P2pNode> {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node = P2pNode::bind(id, addr, cfg, dir.clone(), off.clone(), cons.clone())
        .await
        .expect("bind demo P2P peer");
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

pub async fn run_demo(scenario: &str) -> Result<(), String> {
    match scenario.to_ascii_uppercase().as_str() {
        "ALL" => {
            scenario_a().await;
            scenario_b().await;
            scenario_c().await;
            scenario_d().await;
            scenario_e().await;
            scenario_f().await;
            scenario_g().await;
        }
        "A" => scenario_a().await,
        "B" => scenario_b().await,
        "C" => scenario_c().await,
        "D" => scenario_d().await,
        "E" => scenario_e().await,
        "F" => scenario_f().await,
        "G" => scenario_g().await,
        other => {
            return Err(format!(
                "unknown demo scenario '{other}'; expected all, A, B, C, D, E, F, or G"
            ))
        }
    }
    Ok(())
}

async fn scenario_a() {
    println!("\n=== Scenario A: Direct P2P Incident Dissemination & Zone Filtering ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(32, 256, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let a = make_demo_peer(
        "client-A",
        vec![1],
        vec![Capability::Security],
        &dir,
        &off,
        &cons,
        cfg.clone(),
    )
    .await;
    let b = make_demo_peer(
        "client-B",
        vec![1],
        vec![Capability::Electrical],
        &dir,
        &off,
        &cons,
        cfg.clone(),
    )
    .await;
    let c = make_demo_peer(
        "client-C",
        vec![2],
        vec![Capability::Medical],
        &dir,
        &off,
        &cons,
        cfg,
    )
    .await;

    let env = a
        .publish(
            1,
            "INC-ZONE1-01",
            1,
            120,
            P2pPayload::IncidentAnnounce {
                reporter_id: "client-A".into(),
                category: IncidentCategory::PowerOutage,
                severity: 4,
                status: IncidentStatus::Open,
                required_capabilities: vec![Capability::Electrical],
                description: "Zone 1 transformer fault".into(),
            },
        )
        .await;
    sleep(Duration::from_millis(80)).await;

    println!(
        "Result: msg_id={}, client-B has_incident={}, client-C (zone 2) received={}",
        env.message_id,
        b.entity_state("INC-ZONE1-01").is_some(),
        c.metrics_snapshot().messages_received
    );
    for p in [a, b, c] {
        p.stop();
    }
}

async fn scenario_b() {
    println!("\n=== Scenario B: Resource Offer, Newer Update & Stale-Update Protection ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(32, 256, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let a = make_demo_peer("peer-A", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let b = make_demo_peer("peer-B", vec![1], vec![], &dir, &off, &cons, cfg).await;

    let offer = a
        .publish(
            1,
            "RES-GEN-1",
            1,
            120,
            P2pPayload::ResourceOffer {
                resource: Resource {
                    id: "RES-GEN-1".into(),
                    kind: ResourceKind::Generator,
                    zone: 1,
                    quantity: 2,
                    availability: 1.0,
                },
                owner_id: "peer-A".into(),
                speculative: false,
            },
        )
        .await;
    let _update = a
        .publish(
            1,
            "RES-GEN-1",
            2,
            120,
            P2pPayload::ResourceAvailabilityUpdate {
                kind: ResourceKind::Generator,
                quantity: 1,
                availability: 0.5,
                speculative: false,
            },
        )
        .await;
    sleep(Duration::from_millis(80)).await;

    // Simulate late arrival of an older v1 message with a distinct message_id
    let mut late_old = offer.clone();
    late_old.message_id = "peer-A:late:1".into();
    b.process_incoming(late_old, None).await;

    let st = b.entity_state("RES-GEN-1").unwrap();
    println!(
        "Result: peer-B RES-GEN-1 version={}, stale_ignored={}",
        st.version,
        b.metrics_snapshot().stale_updates_ignored
    );
    a.stop();
    b.stop();
}

async fn scenario_c() {
    println!("\n=== Scenario C: Duplicate Suppression (Retries & Dual Forwarding Paths) ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(32, 256, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let a = make_demo_peer("A", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let b = make_demo_peer("B", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let c = make_demo_peer("C", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let d = make_demo_peer("D", vec![1], vec![], &dir, &off, &cons, cfg).await;

    dir.set_neighbors("A", vec!["B".into(), "C".into()]);
    dir.set_neighbors("B", vec!["D".into()]);
    dir.set_neighbors("C", vec!["D".into()]);
    dir.set_neighbors("D", vec![]);

    let env = a
        .publish(
            1,
            "INC-DUP-1",
            1,
            120,
            P2pPayload::IncidentSummary {
                status: IncidentStatus::Open,
                priority_score: Some(85.0),
                summary: "Dual-path dissemination test".into(),
            },
        )
        .await;
    sleep(Duration::from_millis(80)).await;

    let dup_status = d.process_incoming(env, None).await;
    let snap = d.metrics_snapshot();
    println!(
        "Result: D direct retry={dup_status:?}, accepted_new={}, duplicates_suppressed={}, forwarded={}",
        snap.messages_accepted_new, snap.duplicates_suppressed, snap.messages_forwarded
    );
    for p in [a, b, c, d] {
        p.stop();
    }
}

async fn scenario_d() {
    println!("\n=== Scenario D: Bounded Multi-Hop Forwarding (hop_limit=2 on 4-hop chain) ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(32, 256, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let p1 = make_demo_peer("P1", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let p2 = make_demo_peer("P2", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let p3 = make_demo_peer("P3", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let p4 = make_demo_peer("P4", vec![1], vec![], &dir, &off, &cons, cfg).await;

    dir.set_neighbors("P1", vec!["P2".into()]);
    dir.set_neighbors("P2", vec!["P1".into(), "P3".into()]);
    dir.set_neighbors("P3", vec!["P2".into(), "P4".into()]);
    dir.set_neighbors("P4", vec!["P3".into()]);

    let _ = p1
        .publish_with_hops(
            1,
            "INC-HOPS",
            1,
            120,
            2,
            P2pPayload::IncidentStatusUpdate {
                status: IncidentStatus::Open,
                severity: Some(3),
                note: "Bounded chain test".into(),
            },
        )
        .await;
    sleep(Duration::from_millis(100)).await;

    println!(
        "Result: P2_has={}, P3_has={}, P4_has={}, P3_hop_stopped={}",
        p2.entity_state("INC-HOPS").is_some(),
        p3.entity_state("INC-HOPS").is_some(),
        p4.entity_state("INC-HOPS").is_some(),
        p3.metrics_snapshot().hop_limit_stopped
    );
    for p in [p1, p2, p3, p4] {
        p.stop();
    }
}

async fn scenario_e() {
    println!("\n=== Scenario E: Offline Peer, Pending Delivery, Expiration & Reconnection ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(crate::offline::PeerPendingQueue::new(32, 300_000));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let a = make_demo_peer("peer-A", vec![1], vec![], &dir, &off, &cons, cfg.clone()).await;
    let b = make_demo_peer("peer-B", vec![1], vec![], &dir, &off, &cons, cfg).await;

    b.set_online(false);
    dir.set_online("peer-B", false, now_epoch_ms());

    let valid_env = a
        .publish(
            1,
            "INC-OFFLINE-VALID",
            1,
            120,
            P2pPayload::IncidentStatusUpdate {
                status: IncidentStatus::Open,
                severity: Some(5),
                note: "Queued while B offline".into(),
            },
        )
        .await;
    let expired_env = P2pEnvelope {
        message_id: "peer-A:exp:1".into(),
        origin_peer: "peer-A".into(),
        forwarded_by: "peer-A".into(),
        zone: 1,
        entity_id: "INC-OFFLINE-EXPIRED".into(),
        version: 1,
        created_at_ms: now_epoch_ms().saturating_sub(120_000),
        ttl_secs: 5,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["peer-A".into()],
        payload: P2pPayload::IncidentResolved {
            expired: true,
            reason: "Stale".into(),
        },
    };
    off.enqueue_pending(&PeerId::from("peer-B"), expired_env)
        .await;

    b.set_online(true);
    dir.set_online("peer-B", true, now_epoch_ms());
    let delivered = a.deliver_pending_to(&PeerId::from("peer-B")).await;
    sleep(Duration::from_millis(60)).await;
    let dup_check = b.process_incoming(valid_env, None).await;

    println!(
        "Result: delivered_on_reconnect={}, expired_dropped={}, valid_present={}, dup_recheck={dup_check:?}",
        delivered,
        off.counters().2,
        b.entity_state("INC-OFFLINE-VALID").is_some()
    );
    a.stop();
    b.stop();
}

async fn scenario_f() {
    println!("\n=== Scenario F: Out-of-Order / Conflicting Updates & Speculative Preservation ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(32, 256, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(true);

    let observer = make_demo_peer("observer", vec![1], vec![], &dir, &off, &cons, cfg).await;

    let v2 = P2pEnvelope {
        message_id: "p1:1:2".into(),
        origin_peer: "p1".into(),
        forwarded_by: "p1".into(),
        zone: 1,
        entity_id: "RES-CONF-1".into(),
        version: 2,
        created_at_ms: now_epoch_ms(),
        ttl_secs: 120,
        hop_limit: 0,
        max_hops: 1,
        visited_peers: vec!["p1".into()],
        payload: P2pPayload::ResourceAssignmentUpdate {
            incident_id: "INC-1".into(),
            assigned_to: "p1".into(),
            lease_id: Some("lease-1".into()),
            speculative: false,
        },
    };
    let v1_stale = P2pEnvelope {
        message_id: "p1:1:1".into(),
        version: 1,
        ..v2.clone()
    };
    let v2_conflict = P2pEnvelope {
        message_id: "p2:1:2".into(),
        origin_peer: "p2".into(),
        forwarded_by: "p2".into(),
        visited_peers: vec!["p2".into()],
        payload: P2pPayload::ResourceAssignmentUpdate {
            incident_id: "INC-2".into(),
            assigned_to: "p2".into(),
            lease_id: None,
            speculative: true,
        },
        ..v2.clone()
    };

    observer.process_incoming(v2, None).await;
    observer.process_incoming(v1_stale, None).await;
    observer.process_incoming(v2_conflict, None).await;

    let st = observer.entity_state("RES-CONF-1").unwrap();
    let snap = observer.metrics_snapshot();
    println!(
        "Result: stored_version={}, has_conflict={}, stale_ignored={}, conflicts_detected={}, consistency_events={}",
        st.version,
        st.has_conflict,
        snap.stale_updates_ignored,
        snap.conflicts_detected,
        cons.events().len()
    );
    observer.stop();
}

async fn scenario_g() {
    println!("\n=== Scenario G: Scale & Forwarding Overhead Benchmark ===");
    let dir = Arc::new(MockPeerDirectory::new());
    let off = Arc::new(MockOfflineQueue::new(64, 512, 300));
    let cons = Arc::new(MockConsistencyHook::new());
    let cfg = demo_config(false);

    let peer_count = std::env::var("RM_P2P_PEERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 2)
        .unwrap_or(8);
    let updates_per_peer = std::env::var("RM_P2P_UPDATES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(15);
    let mut peers = Vec::with_capacity(peer_count);
    for i in 0..peer_count {
        let id = format!("scale-peer-{i}");
        let zone = (i % 2) as u32;
        peers.push(make_demo_peer(&id, vec![zone], vec![], &dir, &off, &cons, cfg.clone()).await);
    }

    // Ring + chord overlay per zone so messages traverse multiple hops cleanly
    for zone in 0..2 {
        let z_peers: Vec<String> = (0..peer_count)
            .filter(|i| i % 2 == zone)
            .map(|i| format!("scale-peer-{i}"))
            .collect();
        for idx in 0..z_peers.len() {
            let next = z_peers[(idx + 1) % z_peers.len()].clone();
            let prev = z_peers[(idx + z_peers.len() - 1) % z_peers.len()].clone();
            dir.set_neighbors(&z_peers[idx], vec![next, prev]);
        }
    }

    let started = Instant::now();
    for seq in 1..=updates_per_peer {
        for (idx, p) in peers.iter().enumerate() {
            let zone = (idx % 2) as u32;
            let _ = p
                .publish(
                    zone,
                    format!("ENT-{idx}"),
                    seq as u64,
                    120,
                    P2pPayload::IncidentStatusUpdate {
                        status: IncidentStatus::Open,
                        severity: Some(((seq % 5) + 1) as u8),
                        note: "scale update".into(),
                    },
                )
                .await;
        }
    }
    sleep(Duration::from_millis(200)).await;
    let elapsed = started.elapsed();

    let mut total_gen = 0u64;
    let mut total_rx = 0u64;
    let mut total_fwd = 0u64;
    let mut total_dup = 0u64;
    let mut max_depth = 0u64;
    let mut total_ack_ok = 0u64;
    let mut total_ack_rej = 0u64;
    let mut total_ack_timeout = 0u64;
    let mut total_offline_enq = 0u64;
    let mut total_exp_hop = 0u64;
    let mut total_dedup_cap_evict = 0u64;
    let mut all_lats = Vec::new();
    let mut p95_lats = Vec::new();

    for p in &peers {
        let s = p.metrics_snapshot();
        total_gen += s.messages_generated;
        total_rx += s.messages_received;
        total_fwd += s.messages_forwarded;
        total_dup += s.duplicates_suppressed;
        max_depth = max_depth.max(s.max_forwarding_depth);
        total_ack_ok += s.acks_accepted_new + s.acks_duplicate;
        total_ack_rej += s.acks_rejected;
        total_ack_timeout += s.ack_timeouts;
        total_offline_enq += s.offline_enqueued;
        total_exp_hop += s.expired_discarded + s.hop_limit_stopped;
        total_dedup_cap_evict += s.dedup.capacity_evictions;
        if s.mean_latency_ms > 0.0 {
            all_lats.push(s.mean_latency_ms);
            p95_lats.push(s.p95_latency_ms);
        }
        p.stop();
    }

    let dup_rate = if total_rx == 0 {
        0.0
    } else {
        total_dup as f64 / total_rx as f64
    };
    let delivery_rate = if total_ack_ok + total_ack_rej + total_ack_timeout == 0 {
        0.0
    } else {
        total_ack_ok as f64 / (total_ack_ok + total_ack_rej + total_ack_timeout) as f64
    };
    let overhead = if total_gen == 0 {
        0.0
    } else {
        total_fwd as f64 / total_gen as f64
    };
    let mean_lat = if all_lats.is_empty() {
        0.0
    } else {
        all_lats.iter().sum::<f64>() / all_lats.len() as f64
    };
    let max_p95_lat = p95_lats.into_iter().fold(0.0f64, f64::max);

    println!(
        "SCALE_METRICS,elapsed_ms={},generated={},received={},forwarded={},duplicates={},dup_rate={:.3},max_depth={},delivery_rate={:.3},mean_p2p_latency_ms={:.2},max_p95_latency_ms={:.2},fwd_overhead={:.2},discarded_expired_or_hop={},acks_rejected={},offline_enqueued={},dedup_cap_evictions={}",
        elapsed.as_millis(),
        total_gen,
        total_rx,
        total_fwd,
        total_dup,
        dup_rate,
        max_depth,
        delivery_rate,
        mean_lat,
        max_p95_lat,
        overhead,
        total_exp_hop,
        total_ack_rej,
        total_offline_enq,
        total_dedup_cap_evict
    );
}

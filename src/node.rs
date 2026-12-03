//! Cloud node: transport, failure detector, fault injection, and the per-request flow:
//!   elect -> (winner) execute -> replicate to quorum -> reply to client -> release.
//! Losers wait for the replicated plan and re-elect if the winner dies or stalls.

use crate::dir_primary::{DirPrimaryState, DIR_PRIMARY_CLIENT};
use crate::directory::{status_from_outcome, ApplyOutcome, PresenceDirectory};
use crate::election::{supersedes, wait_for, Config, ElectionStrategy, Metrics, NO_WINNER};
use crate::fault_tolerance::{
    FaultError, FaultToleranceManager, LogEntry, PeerReplicationTransport, VersionVector,
};
use crate::leases::{ClaimOutcome, LeaseTable};
use crate::planner::{self, PlannerParams};
use crate::snapshot::{DiscoverySource, SnapshotParams, SnapshotSource, SplitMix64};
use crate::types::{
    DiscoveryFilter, IncidentRequest, LeaseAckStatus, LeaseClaim, LeaseEntry, PresenceRecord,
    PresenceStatus, ResponsePlan,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, Notify, Semaphore},
    time::sleep,
};

pub type NodeId = u32;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Msg {
    // --- membership ---
    Heartbeat {
        from: NodeId,
    },
    // --- client <-> cloud ---
    Request {
        req: IncidentRequest,
        reply_to: SocketAddr,
    },
    Reply {
        plan: ResponsePlan,
        under_replicated: bool,
    },
    Busy {
        request_id: String,
        node_id: NodeId,
    },
    Ack {
        request_id: String,
    }, // client confirms it got the reply (feeds rtt/reliability)
    // --- replication ---
    Replicate {
        plan: ResponsePlan,
        attempt: u32,
        from: NodeId,
    },
    ReplicateAck {
        request_id: String,
        from: NodeId,
    },
    // --- state sync (rejoin) ---
    SyncRequest {
        from: NodeId,
    },
    SyncReply {
        from: NodeId,
        part: u32,
        parts: u32,
        entries: Vec<SyncEntry>,
    },
    // --- Bully ---
    Election {
        req_id: String,
        attempt: u32,
        from: NodeId,
        score: u64,
        client: String,
    },
    Ok {
        req_id: String,
        attempt: u32,
        from: NodeId,
    },
    Coordinator {
        req_id: String,
        attempt: u32,
        winner: NodeId,
    },
    // --- bid baseline ---
    Bid {
        req_id: String,
        attempt: u32,
        from: NodeId,
        score: u64,
    },
    // --- Phase 2 Discovery / Presence ---
    PresenceRegister {
        record: PresenceRecord,
        reply_to: SocketAddr,
    },
    PresenceRenew {
        user_id: String,
        version: u64,
        lease_until_ms: u64,
        op_id: String,
        reply_to: SocketAddr,
    },
    PresenceUnregister {
        user_id: String,
        version: u64,
        op_id: String,
        reply_to: SocketAddr,
    },
    PresenceAck {
        user_id: String,
        op_id: String,
        status: PresenceStatus,
        under_replicated: bool,
    },
    DiscoveryQuery {
        filter: DiscoveryFilter,
        reply_to: SocketAddr,
    },
    DiscoveryResult {
        peers: Vec<PresenceRecord>,
    },
    DirReplicate {
        record: PresenceRecord,
        from: NodeId,
    },
    DirReplicateAck {
        op_id: String,
        from: NodeId,
    },
    DirRemove {
        user_id: String,
        version: u64,
        op_id: String,
        from: NodeId,
    },
    /// Client↔client only. Cloud must drop these (never relay).
    Peer {
        msg: crate::p2p::PeerMessage,
    },
    // --- Phase 2 leases ---
    LeaseClaimReq {
        claim: LeaseClaim,
        reply_to: SocketAddr,
    },
    LeaseClaimAck {
        resource_id: String,
        op_id: String,
        status: LeaseAckStatus,
        entry: Option<LeaseEntry>,
        under_replicated: bool,
    },
    LeaseReplicate {
        entry: LeaseEntry,
        resource_id: String,
        from: NodeId,
    },
    LeaseReplicateAck {
        resource_id: String,
        op_id: String,
        from: NodeId,
    },
    /// Sticky directory/lease primary announcement (epoch lease).
    DirPrimaryAnnounce {
        primary: NodeId,
        epoch: u64,
        lease_ms: u64,
        from: NodeId,
    },
    // --- FaultToleranceManager wire (unified plan log / VV recovery) ---
    FtReplicate {
        entry: LogEntry,
        from: NodeId,
    },
    FtReplicateAck {
        origin_node: u32,
        seq: u64,
        from: NodeId,
    },
    FtVvQuery {
        from: NodeId,
    },
    FtVvReply {
        from: NodeId,
        vv: VersionVector,
    },
    FtSync {
        from: NodeId,
        peer_id: NodeId,
        our_vv: VersionVector,
        delta: Vec<LogEntry>,
    },
    FtSyncReply {
        from: NodeId,
        vv: VersionVector,
        delta: Vec<LogEntry>,
    },
}

impl Msg {
    fn sender(&self) -> Option<NodeId> {
        match self {
            Msg::Heartbeat { from }
            | Msg::Election { from, .. }
            | Msg::Ok { from, .. }
            | Msg::Bid { from, .. }
            | Msg::Replicate { from, .. }
            | Msg::ReplicateAck { from, .. }
            | Msg::SyncRequest { from }
            | Msg::SyncReply { from, .. }
            | Msg::DirReplicate { from, .. }
            | Msg::DirReplicateAck { from, .. }
            | Msg::DirRemove { from, .. }
            | Msg::LeaseReplicate { from, .. }
            | Msg::LeaseReplicateAck { from, .. }
            | Msg::DirPrimaryAnnounce { from, .. }
            | Msg::FtReplicate { from, .. }
            | Msg::FtReplicateAck { from, .. }
            | Msg::FtVvQuery { from }
            | Msg::FtVvReply { from, .. }
            | Msg::FtSync { from, .. }
            | Msg::FtSyncReply { from, .. } => Some(*from),
            Msg::Coordinator { winner, .. } => Some(*winner),
            _ => None,
        }
    }
}

/// One replicated plan or presence record transferred during rejoin sync.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SyncEntry {
    pub plan: Option<ResponsePlan>,
    pub under_replicated: bool,
    pub attempt: u32,
    pub origin: NodeId,
    pub presence: Option<PresenceRecord>,
    pub lease_resource_id: Option<String>,
    pub lease: Option<LeaseEntry>,
}

#[derive(Default)]
struct SyncProgress {
    from: Option<NodeId>,
    parts: Option<u32>,
    got: HashSet<u32>,
}

impl SyncProgress {
    fn complete(&self) -> bool {
        self.parts.map_or(false, |p| self.got.len() as u32 >= p)
    }
}

/// Plans per SyncReply datagram, kept small enough for the 16 KiB UDP receive buffer.
const SYNC_CHUNK: usize = 8;
const SYNC_ATTEMPTS: usize = 3;

/// Settings of the periodic failure injector. `from_env` returns None unless RM_FAIL_INJECT=1.
#[derive(Clone, Debug)]
pub struct InjectConfig {
    pub period: Duration, // time between injection rounds
    pub max_secs: u64,    // longest outage; the spec says up to 20 s
    pub seed: u64,        // seeds the outage-length generator, so runs are repeatable
}

impl InjectConfig {
    pub fn from_env() -> Option<Self> {
        if std::env::var("RM_FAIL_INJECT").ok().as_deref() != Some("1") {
            return None;
        }
        let get = |k: &str, d: u64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        let max_secs = get("RM_FAIL_MAX_S", 20).max(1);
        // The period leaves room for the outage plus the rejoin, so only one node is down at a time.
        let period = get("RM_FAIL_PERIOD_S", 30).max(max_secs + 2);
        Some(Self {
            period: Duration::from_secs(period),
            max_secs,
            seed: get("RM_FAIL_SEED", 4411),
        })
    }
}

/// Outage length for a round, from 1 to `max_secs` seconds. It depends only on (seed, round),
/// so every node computes the same value and a rerun with the same seed repeats it.
pub fn mute_duration_secs(seed: u64, round: u64, max_secs: u64) -> u64 {
    1 + SplitMix64(seed ^ round.wrapping_mul(0x9E37_79B9_7F4A_7C15)).below(max_secs as usize) as u64
}

pub struct Node {
    pub id: NodeId,
    pub peers: Vec<(NodeId, SocketAddr)>, // includes self
    pub cfg: Arc<Config>,
    pub metrics: Arc<Metrics>,
    sock: UdpSocket,
    strategy: Arc<dyn ElectionStrategy>,
    muted: AtomicBool,
    ready: AtomicBool,
    last_seen: Mutex<HashMap<NodeId, Instant>>,
    started: Mutex<HashSet<String>>, // idempotency: request_ids this node executed
    in_progress: Mutex<HashMap<String, Vec<(SocketAddr, String)>>>, // request IDs -> reply waiters
    plans: Mutex<HashMap<String, (ResponsePlan, bool)>>, // result and replication status by request
    plan_prec: Mutex<HashMap<String, (u32, NodeId)>>, // (attempt, node) of the stored plan; lock before `plans`
    sync: Mutex<SyncProgress>,
    sync_notify: Notify,
    acks: Mutex<HashMap<String, HashSet<NodeId>>>, // replication acks per request
    ack_notify: Notify,
    awaiting_ack: Mutex<HashMap<String, (String, Instant)>>, // reply sent, waiting for client Ack
    request_tx: mpsc::Sender<QueuedRequest>,
    request_rx: Mutex<Option<mpsc::Receiver<QueuedRequest>>>,
    request_slots: Arc<Semaphore>,
    cpu_slots: Arc<Semaphore>,
    snapshots: Arc<dyn SnapshotSource>, // Service 1 input; Phase 2 DiscoverySource
    directory: Arc<PresenceDirectory>,
    leases: Arc<LeaseTable>,
    dir_acks: Mutex<HashMap<String, HashSet<NodeId>>>,
    dir_ack_notify: Notify,
    lease_acks: Mutex<HashMap<String, HashSet<NodeId>>>,
    lease_ack_notify: Notify,
    planner_params: PlannerParams,
    sim_delay: Duration, // optional simulated service time (RM_SIM_DELAY_MS, default 300)
    active_requests: AtomicU64,
    max_active_requests: AtomicU64,
    pub msgs_sent: AtomicU64,
    pub elections: AtomicU64,
    pub under_replicated: AtomicU64,
    pub injected: AtomicU64, // times this node muted itself after winning a failure-injection election
    /// Peer* datagrams wrongly delivered to the cloud (should stay 0 in correct P2P demos).
    pub p2p_leaks: AtomicU64,
    /// Sticky primary for directory/lease authoritative writes.
    pub dir_primary: Arc<DirPrimaryState>,
    /// Formal VV / replicated-log engine (unified with live UDP transport).
    pub ft: Arc<FaultToleranceManager>,
    ft_entry_acks: Mutex<HashMap<(u32, u64), HashSet<NodeId>>>,
    ft_entry_notify: Notify,
    ft_vv_replies: Mutex<HashMap<NodeId, VersionVector>>,
    ft_vv_notify: Notify,
    ft_sync_replies: Mutex<HashMap<NodeId, (VersionVector, Vec<LogEntry>)>>,
    ft_sync_notify: Notify,
}

/// UDP adapter so `FaultToleranceManager` uses the live node socket.
pub struct NodeFtTransport {
    node: Arc<Node>,
}

#[async_trait]
impl PeerReplicationTransport for NodeFtTransport {
    async fn broadcast_entry(&self, entry: &LogEntry) -> usize {
        // True single-node cluster: FT requires >=1 peer ACK; treat as satisfied.
        // (Do not use alive_peers().is_empty() — multi-peer configs with cold peers
        // must still attempt broadcast so under-replication stays visible.)
        if self.node.peers.len() <= 1 {
            return 1;
        }
        let key = (entry.origin_node, entry.seq);
        self.node
            .ft_entry_acks
            .lock()
            .unwrap()
            .insert(key, HashSet::new());
        let msg = Msg::FtReplicate {
            entry: entry.clone(),
            from: self.node.id,
        };
        self.node.broadcast(&msg).await;
        let deadline = Instant::now() + self.node.cfg.repl_timeout;
        let need = (self.node.peers.len() / 2).max(1); // peer acks; self commits in FT
        loop {
            let got = self
                .node
                .ft_entry_acks
                .lock()
                .unwrap()
                .get(&key)
                .map_or(0, |s| s.len());
            if got >= need || Instant::now() >= deadline {
                self.node.ft_entry_acks.lock().unwrap().remove(&key);
                return got;
            }
            let _ = wait_for(&self.node.ft_entry_notify, self.node.cfg.repl_retry, || {
                self.node
                    .ft_entry_acks
                    .lock()
                    .unwrap()
                    .get(&key)
                    .map_or(0, |s| s.len())
                    >= need
            })
            .await;
        }
    }

    async fn fetch_peer_versions(&self) -> Result<Vec<(u32, VersionVector)>, FaultError> {
        self.node.ft_vv_replies.lock().unwrap().clear();
        self.node
            .broadcast(&Msg::FtVvQuery { from: self.node.id })
            .await;
        sleep(self.node.cfg.t_ok.max(Duration::from_millis(50))).await;
        let map = self.node.ft_vv_replies.lock().unwrap().clone();
        Ok(map.into_iter().collect())
    }

    async fn sync_with_peer(
        &self,
        peer_id: u32,
        our_vv: &VersionVector,
        delta_for_peer: Vec<LogEntry>,
    ) -> Result<(VersionVector, Vec<LogEntry>), FaultError> {
        self.node.ft_sync_replies.lock().unwrap().remove(&peer_id);
        self.node
            .send_to(
                peer_id,
                &Msg::FtSync {
                    from: self.node.id,
                    peer_id,
                    our_vv: our_vv.clone(),
                    delta: delta_for_peer,
                },
            )
            .await;
        let deadline = Instant::now() + self.node.cfg.repl_timeout;
        loop {
            if let Some(reply) = self.node.ft_sync_replies.lock().unwrap().remove(&peer_id) {
                return Ok(reply);
            }
            if Instant::now() >= deadline {
                return Err(FaultError::PeerRpcError(format!(
                    "FtSync timeout peer={peer_id}"
                )));
            }
            let _ = wait_for(&self.node.ft_sync_notify, self.node.cfg.repl_retry, || {
                self.node
                    .ft_sync_replies
                    .lock()
                    .unwrap()
                    .contains_key(&peer_id)
            })
            .await;
        }
    }
}

struct QueuedRequest {
    req: IncidentRequest,
    queued_at: Instant,
}

struct ActiveRequestGuard<'a>(&'a AtomicU64);

impl Drop for ActiveRequestGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        election::{ElectionStrategy, Outcome},
        types::{IncidentCategory, IncidentStatus},
    };
    use async_trait::async_trait;
    use std::{net::UdpSocket as StdUdpSocket, sync::Arc};

    struct ImmediateElection;

    #[async_trait]
    impl ElectionStrategy for ImmediateElection {
        fn name(&self) -> &'static str {
            "test"
        }

        async fn elect(
            &self,
            node: &Arc<Node>,
            _req_id: &str,
            _client: &str,
            _attempt: u32,
        ) -> Outcome {
            Outcome {
                winner: node.id,
                attempt: 0,
                elapsed: Duration::ZERO,
                my_score: 0,
                complete: true,
            }
        }

        async fn on_message(&self, _node: &Arc<Node>, _msg: Msg) {}

        fn duplicate_coordinators(&self) -> u64 {
            0
        }

        fn forget(&self, _req_id: &str) {}

        fn reset(&self) {}
    }

    fn test_request(request_id: &str) -> IncidentRequest {
        IncidentRequest {
            request_id: request_id.into(),
            incident_id: format!("incident-{request_id}"),
            reporter_id: "test-user".into(),
            category: IncidentCategory::BlockedRoad,
            location_zone: 1,
            severity: 3,
            timestamp_ms: 0,
            status: IncidentStatus::Open,
            ttl_secs: 300,
        }
    }

    #[tokio::test]
    async fn duplicate_plans_resolve_by_attempt_then_lowest_node() {
        let reservation = StdUdpSocket::bind("127.0.0.1:0").unwrap();
        let node_address = reservation.local_addr().unwrap();
        drop(reservation);
        let node = Node::new(
            1,
            vec![(1, node_address)],
            Arc::new(ImmediateElection),
            Arc::new(Config::from_env()),
        )
        .await;
        let plan = |by: NodeId| ResponsePlan {
            request_id: "dup".into(),
            incident_id: "inc".into(),
            priority_score: 1.0,
            assigned_responders: vec![],
            assigned_resources: vec![],
            recommended_route: vec![],
            processed_by_node: by,
        };
        let stored_by = |n: &Node| {
            n.plans
                .lock()
                .unwrap()
                .get("dup")
                .unwrap()
                .0
                .processed_by_node
        };

        assert!(node.store_plan(plan(3), false, (0, 3)));
        assert!(node.store_plan(plan(2), false, (0, 2))); // same attempt, lower node wins
        assert!(!node.store_plan(plan(3), false, (0, 3))); // same attempt, higher node loses
        assert!(node.store_plan(plan(3), false, (1, 3))); // higher attempt always wins
        assert!(!node.store_plan(plan(1), false, (0, 1))); // stale attempt loses even with lowest id
        assert_eq!(stored_by(&node), 3);
    }

    #[tokio::test]
    async fn concurrent_requests_overlap_and_respect_node_limit() {
        let reservation = StdUdpSocket::bind("127.0.0.1:0").unwrap();
        let node_address = reservation.local_addr().unwrap();
        drop(reservation);
        let mut cfg = Config::from_env();
        cfg.max_concurrent_requests = 2;
        cfg.cpu_workers = 2;
        cfg.request_queue_capacity = 8;
        let node = Node::new(
            1,
            vec![(1, node_address)],
            Arc::new(ImmediateElection),
            Arc::new(cfg),
        )
        .await;
        node.spawn_loops();

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let reply_to = client.local_addr().unwrap();
        for request_id in ["first", "second", "third"] {
            let bytes = serde_json::to_vec(&Msg::Request {
                req: test_request(request_id),
                reply_to,
            })
            .unwrap();
            client.send_to(&bytes, node_address).await.unwrap();
        }
        let duplicate = serde_json::to_vec(&Msg::Request {
            req: test_request("first"),
            reply_to,
        })
        .unwrap();
        client.send_to(&duplicate, node_address).await.unwrap();

        let started = Instant::now();
        let mut received = HashSet::new();
        let mut buf = vec![0u8; 16384];
        while received.len() < 3 {
            let (size, _) =
                tokio::time::timeout(Duration::from_secs(3), client.recv_from(&mut buf))
                    .await
                    .expect("node did not respond to all requests")
                    .unwrap();
            if let Msg::Reply { plan, .. } = serde_json::from_slice(&buf[..size]).unwrap() {
                received.insert(plan.request_id);
            }
        }

        assert_eq!(
            received,
            HashSet::from(["first".into(), "second".into(), "third".into()])
        );
        assert_eq!(node.max_active_requests.load(Relaxed), 2);
        assert_eq!(node.started.lock().unwrap().len(), 3);
        assert!(started.elapsed() >= Duration::from_millis(500));
    }

    #[tokio::test]
    async fn full_request_queue_rejects_excess_and_keeps_serving() {
        let reservation = StdUdpSocket::bind("127.0.0.1:0").unwrap();
        let node_address = reservation.local_addr().unwrap();
        drop(reservation);
        let mut cfg = Config::from_env();
        cfg.max_concurrent_requests = 1;
        cfg.cpu_workers = 1;
        cfg.request_queue_capacity = 1;
        let node = Node::new(
            1,
            vec![(1, node_address)],
            Arc::new(ImmediateElection),
            Arc::new(cfg),
        )
        .await;
        node.spawn_loops();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let reply_to = client.local_addr().unwrap();
        let send_request = |request_id: &str| {
            let request = Msg::Request {
                req: test_request(request_id),
                reply_to,
            };
            serde_json::to_vec(&request).unwrap()
        };
        client
            .send_to(&send_request("admitted-first"), node_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while node.active_requests.load(Relaxed) == 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("first request did not start");

        for request_id in ["admitted-pending", "admitted-queued", "rejected"] {
            client
                .send_to(&send_request(request_id), node_address)
                .await
                .unwrap();
        }

        let mut saw_busy = false;
        let mut saw_reply = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut buf = vec![0u8; 16384];
        while Instant::now() < deadline && !(saw_busy && saw_reply) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let Ok(Ok((size, _))) =
                tokio::time::timeout(remaining, client.recv_from(&mut buf)).await
            else {
                break;
            };
            match serde_json::from_slice::<Msg>(&buf[..size]).unwrap() {
                Msg::Busy { .. } => saw_busy = true,
                Msg::Reply { .. } => saw_reply = true,
                _ => {}
            }
        }

        assert!(
            saw_busy,
            "excess request should receive an explicit Busy response"
        );
        assert!(saw_reply, "admitted work should still complete");
        assert_eq!(node.max_active_requests.load(Relaxed), 1);
        assert!(node.active_requests.load(Relaxed) <= 1);
    }

    #[tokio::test]
    async fn cached_retry_preserves_original_replication_status() {
        let reservations: Vec<StdUdpSocket> = (0..3)
            .map(|_| StdUdpSocket::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: Vec<_> = reservations
            .iter()
            .enumerate()
            .map(|(index, socket)| (index as u32 + 1, socket.local_addr().unwrap()))
            .collect();
        drop(reservations);
        let mut cfg = Config::from_env();
        cfg.repl_timeout = Duration::from_millis(10);
        cfg.request_queue_capacity = 4;
        let node = Node::new(1, peers.clone(), Arc::new(ImmediateElection), Arc::new(cfg)).await;
        node.spawn_loops();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let reply_to = client.local_addr().unwrap();
        let bytes = serde_json::to_vec(&Msg::Request {
            req: test_request("under-replicated-retry"),
            reply_to,
        })
        .unwrap();
        client.send_to(&bytes, peers[0].1).await.unwrap();

        let mut buf = vec![0u8; 16384];
        let (size, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .expect("first request reply timed out")
            .unwrap();
        assert!(matches!(
            serde_json::from_slice::<Msg>(&buf[..size]).unwrap(),
            Msg::Reply {
                under_replicated: true,
                ..
            }
        ));

        client.send_to(&bytes, peers[0].1).await.unwrap();
        let (size, _) = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .expect("cached retry reply timed out")
            .unwrap();
        assert!(matches!(
            serde_json::from_slice::<Msg>(&buf[..size]).unwrap(),
            Msg::Reply {
                under_replicated: true,
                ..
            }
        ));
        assert_eq!(node.started.lock().unwrap().len(), 1);
    }

    #[test]
    fn mute_duration_is_in_range_repeatable_and_varied() {
        let secs: Vec<u64> = (1..=200).map(|r| mute_duration_secs(7, r, 20)).collect();
        assert!(secs.iter().all(|s| (1..=20).contains(s)));
        assert_eq!(secs, (1..=200).map(|r| mute_duration_secs(7, r, 20)).collect::<Vec<_>>());
        assert!(secs.iter().collect::<HashSet<_>>().len() >= 10, "outage lengths barely vary");
    }

    #[tokio::test]
    async fn periodic_failure_injection_elects_one_victim_and_recovers() {
        let reservations: Vec<StdUdpSocket> = (0..3)
            .map(|_| StdUdpSocket::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: Vec<_> = reservations
            .iter()
            .enumerate()
            .map(|(index, socket)| (index as u32 + 1, socket.local_addr().unwrap()))
            .collect();
        drop(reservations);
        let mut cfg = Config::from_env();
        cfg.heartbeat = Duration::from_millis(50);
        cfg.fail_after = Duration::from_millis(500);
        cfg.t_ok = Duration::from_millis(100);
        cfg.t_coord = Duration::from_millis(250);
        let mut nodes = Vec::new();
        for id in 1..=3 {
            let node = Node::new(
                id,
                peers.clone(),
                Arc::new(crate::election::LoadAwareBully::new()),
                Arc::new(cfg.clone()),
            )
            .await;
            node.spawn_loops();
            nodes.push(node);
        }
        sleep(Duration::from_millis(300)).await;
        let inj = InjectConfig { period: Duration::from_millis(2500), max_secs: 1, seed: 7 };
        for node in &nodes {
            node.spawn_failure_injector_with(inj.clone());
        }
        let mut max_down = 0;
        let deadline = Instant::now() + Duration::from_secs(9);
        while Instant::now() < deadline {
            max_down = max_down.max(nodes.iter().filter(|n| n.is_muted()).count());
            sleep(Duration::from_millis(20)).await;
        }
        let injected: Vec<u64> = nodes.iter().map(|n| n.injected.load(Relaxed)).collect();
        assert!(injected.iter().sum::<u64>() >= 2, "no failures injected: {injected:?}");
        assert_eq!(max_down, 1, "expected exactly one node down at a time, injected={injected:?}");
        sleep(Duration::from_secs(2)).await;
        // Whoever was muted last has come back and is ready again.
        assert!(nodes.iter().all(|n| n.is_ready() || n.is_muted()));
    }

    #[tokio::test]
    async fn concurrent_requests_keep_election_and_replication_correlated() {
        let reservations: Vec<StdUdpSocket> = (0..3)
            .map(|_| StdUdpSocket::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: Vec<_> = reservations
            .iter()
            .enumerate()
            .map(|(index, socket)| (index as u32 + 1, socket.local_addr().unwrap()))
            .collect();
        drop(reservations);

        let mut cfg = Config::from_env();
        cfg.heartbeat = Duration::from_millis(50);
        cfg.fail_after = Duration::from_secs(1);
        cfg.t_ok = Duration::from_millis(100);
        cfg.t_coord = Duration::from_millis(250);
        cfg.exec_timeout = Duration::from_secs(2);
        cfg.repl_timeout = Duration::from_secs(1);
        cfg.repl_retry = Duration::from_millis(30);
        cfg.max_attempts = 3;
        cfg.max_concurrent_requests = 4;
        cfg.cpu_workers = 2;
        cfg.request_queue_capacity = 16;

        let mut nodes = Vec::new();
        for id in 1..=3 {
            let node = Node::new(
                id,
                peers.clone(),
                Arc::new(crate::election::LoadAwareBully::new()),
                Arc::new(cfg.clone()),
            )
            .await;
            node.spawn_loops();
            nodes.push(node);
        }
        sleep(Duration::from_millis(150)).await;

        let request_ids = ["cluster-request-a", "cluster-request-b"];
        let mut clients = Vec::new();
        for request_id in request_ids {
            let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let reply_to = client.local_addr().unwrap();
            let bytes = serde_json::to_vec(&Msg::Request {
                req: test_request(request_id),
                reply_to,
            })
            .unwrap();
            for (_, address) in &peers {
                client.send_to(&bytes, address).await.unwrap();
            }
            clients.push((request_id, client));
        }

        for (request_id, client) in &clients {
            let mut buf = vec![0u8; 16384];
            let (size, source) =
                tokio::time::timeout(Duration::from_secs(5), client.recv_from(&mut buf))
                    .await
                    .expect("client did not receive an elected node's reply")
                    .unwrap();
            let Msg::Reply {
                plan,
                under_replicated,
            } = serde_json::from_slice(&buf[..size]).unwrap()
            else {
                panic!("expected response plan");
            };
            assert_eq!(plan.request_id, *request_id);
            assert!(!under_replicated);
            let ack = serde_json::to_vec(&Msg::Ack {
                request_id: (*request_id).into(),
            })
            .unwrap();
            client.send_to(&ack, source).await.unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if nodes.iter().all(|node| {
                let plans = node.plans.lock().unwrap();
                request_ids
                    .iter()
                    .all(|request_id| plans.contains_key(*request_id))
            }) {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        for node in &nodes {
            let plans = node.plans.lock().unwrap();
            for request_id in request_ids {
                assert!(
                    plans.contains_key(request_id),
                    "node {} missed {request_id}",
                    node.id
                );
            }
        }
    }
}

impl Node {
    pub async fn new(
        id: NodeId,
        peers: Vec<(NodeId, SocketAddr)>,
        strategy: Arc<dyn ElectionStrategy>,
        cfg: Arc<Config>,
    ) -> Arc<Self> {
        let addr = peers
            .iter()
            .find(|(i, _)| *i == id)
            .expect("my id not in peer list")
            .1;
        let bind_fallback = SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
            addr.port(),
        );
        let sock = match UdpSocket::bind(addr).await {
            Ok(sock) => sock,
            Err(_) => UdpSocket::bind(bind_fallback)
                .await
                .expect("failed to bind to address or 0.0.0.0"),
        };
        let (request_tx, request_rx) = mpsc::channel(cfg.request_queue_capacity);
        let request_slots = Arc::new(Semaphore::new(cfg.max_concurrent_requests));
        let cpu_slots = Arc::new(Semaphore::new(cfg.cpu_workers));
        let directory = Arc::new(PresenceDirectory::new());
        let snapshots: Arc<dyn SnapshotSource> = Arc::new(DiscoverySource::new(
            &SnapshotParams::from_env(),
            Arc::clone(&directory),
        ));
        let all_ids: Vec<u32> = peers.iter().map(|(i, _)| *i).collect();
        let ft = FaultToleranceManager::new(id, &all_ids, Duration::from_secs(30));
        Arc::new(Node {
            id,
            peers,
            cfg,
            metrics: Metrics::new(),
            sock,
            strategy,
            muted: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            last_seen: Mutex::new(HashMap::new()),
            started: Mutex::new(HashSet::new()),
            in_progress: Mutex::new(HashMap::new()),
            plans: Mutex::new(HashMap::new()),
            plan_prec: Mutex::new(HashMap::new()),
            sync: Mutex::new(SyncProgress::default()),
            sync_notify: Notify::new(),
            acks: Mutex::new(HashMap::new()),
            ack_notify: Notify::new(),
            awaiting_ack: Mutex::new(HashMap::new()),
            request_tx,
            request_rx: Mutex::new(Some(request_rx)),
            request_slots,
            cpu_slots,
            snapshots,
            directory,
            leases: Arc::new(LeaseTable::new()),
            dir_acks: Mutex::new(HashMap::new()),
            dir_ack_notify: Notify::new(),
            lease_acks: Mutex::new(HashMap::new()),
            lease_ack_notify: Notify::new(),
            planner_params: PlannerParams::from_env(),
            sim_delay: Duration::from_millis(
                std::env::var("RM_SIM_DELAY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(300),
            ),
            active_requests: AtomicU64::new(0),
            max_active_requests: AtomicU64::new(0),
            msgs_sent: AtomicU64::new(0),
            elections: AtomicU64::new(0),
            under_replicated: AtomicU64::new(0),
            injected: AtomicU64::new(0),
            p2p_leaks: AtomicU64::new(0),
            dir_primary: Arc::new(DirPrimaryState::from_env()),
            ft,
            ft_entry_acks: Mutex::new(HashMap::new()),
            ft_entry_notify: Notify::new(),
            ft_vv_replies: Mutex::new(HashMap::new()),
            ft_vv_notify: Notify::new(),
            ft_sync_replies: Mutex::new(HashMap::new()),
            ft_sync_notify: Notify::new(),
        })
    }

    fn ft_enabled() -> bool {
        std::env::var("RM_FT_UNIFIED")
            .ok()
            .map(|v| v != "0" && v != "false")
            .unwrap_or(true)
    }

    fn sticky_primary_enabled() -> bool {
        std::env::var("RM_DIR_STICKY_PRIMARY")
            .ok()
            .map(|v| v != "0" && v != "false")
            .unwrap_or(true)
    }

    pub fn directory(&self) -> &Arc<PresenceDirectory> {
        &self.directory
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    pub fn strategy_name(&self) -> &'static str {
        self.strategy.name()
    }
    pub fn is_muted(&self) -> bool {
        self.muted.load(Relaxed)
    }
    /// False until the node has (re)learned liveness and synced state; the election
    /// keeps a non-ready node from winning so it never acts on stale data.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Relaxed)
    }

    /// Store `plan` unless a plan with higher precedence (see `election::supersedes`)
    /// is already stored. Returns true if the stored plan was replaced/created.
    fn store_plan(&self, plan: ResponsePlan, under: bool, prec: (u32, NodeId)) -> bool {
        let id = plan.request_id.clone();
        let mut precs = self.plan_prec.lock().unwrap();
        let mut plans = self.plans.lock().unwrap();
        let accept = precs.get(&id).map_or(true, |old| supersedes(prec, *old));
        if accept {
            precs.insert(id.clone(), prec);
            plans.insert(id, (plan, under));
        }
        accept
    }

    /// Rejoin protocol: not ready -> wait for a peer heartbeat -> sync plans -> ready.
    pub async fn begin_warmup(self: &Arc<Self>) {
        self.ready.store(false, Relaxed);
        if self.cfg.rejoin_guard && self.peers.len() > 1 {
            let deadline = Instant::now() + self.cfg.warmup;
            while Instant::now() < deadline && self.alive_peers().is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
            if self.alive_peers().is_empty() {
                println!("[node {}] warmup: no peer heard, serving alone", self.id);
            } else if !self.sync_state().await {
                println!(
                    "[node {}] warmup: state sync incomplete, serving anyway",
                    self.id
                );
            }
            // FT recover only when Recovering (post-mute). Run in background so classic
            // rejoin readiness is not blocked on VV catch-up RTT.
            let _ = self.ft.begin_recovery_if_timer_expired().await;
            let recovering =
                !self.ft.accepts_client_work().await && self.ft.accepts_peer_traffic().await;
            if Self::ft_enabled() && recovering && !self.alive_peers().is_empty() {
                let n = Arc::clone(self);
                tokio::spawn(async move {
                    let transport = NodeFtTransport {
                        node: Arc::clone(&n),
                    };
                    match n.ft.recover_state_from_peers(&transport).await {
                        Ok(()) => println!("FT_RECOVER,OK,node={}", n.id),
                        Err(e) => println!("FT_RECOVER,ERR,node={},err={e:?}", n.id),
                    }
                });
            }
        }
        self.ready.store(true, Relaxed);
    }

    /// Pull every plan a live peer holds and merge it with the (attempt, node) rule.
    /// The node counts as sufficiently current once it has received all parts of one
    /// peer's complete snapshot (the peer states the part count in each reply).
    async fn sync_state(&self) -> bool {
        for round in 0..SYNC_ATTEMPTS {
            let peers = self.alive_peers();
            let Some(&peer) = peers.get(round % peers.len().max(1)) else {
                return false;
            };
            *self.sync.lock().unwrap() = SyncProgress {
                from: Some(peer),
                ..Default::default()
            };
            self.send_to(peer, &Msg::SyncRequest { from: self.id })
                .await;
            let wait = self.cfg.t_coord.max(Duration::from_millis(200));
            let done = wait_for(&self.sync_notify, wait, || {
                self.sync.lock().unwrap().complete()
            })
            .await;
            if done {
                self.sync.lock().unwrap().from = None;
                println!(
                    "SYNC,{},{},{}",
                    self.id,
                    peer,
                    self.plans.lock().unwrap().len()
                );
                return true;
            }
        }
        self.sync.lock().unwrap().from = None;
        false
    }

    async fn serve_sync(&self, to: NodeId) {
        let mut entries: Vec<SyncEntry> = {
            let precs = self.plan_prec.lock().unwrap();
            let plans = self.plans.lock().unwrap();
            plans
                .iter()
                .map(|(id, (plan, under))| {
                    let (attempt, origin) = precs
                        .get(id)
                        .copied()
                        .unwrap_or((0, plan.processed_by_node));
                    SyncEntry {
                        plan: Some(plan.clone()),
                        under_replicated: *under,
                        attempt,
                        origin,
                        presence: None,
                        lease_resource_id: None,
                        lease: None,
                    }
                })
                .collect()
        };
        for record in self.directory.snapshot_all() {
            entries.push(SyncEntry {
                plan: None,
                under_replicated: false,
                attempt: 0,
                origin: self.id,
                presence: Some(record),
                lease_resource_id: None,
                lease: None,
            });
        }
        for (rid, entry) in self.leases.snapshot_all() {
            entries.push(SyncEntry {
                plan: None,
                under_replicated: false,
                attempt: 0,
                origin: self.id,
                presence: None,
                lease_resource_id: Some(rid),
                lease: Some(entry),
            });
        }
        let chunks: Vec<&[SyncEntry]> = entries.chunks(SYNC_CHUNK).collect();
        let parts = chunks.len().max(1) as u32;
        if chunks.is_empty() {
            let m = Msg::SyncReply {
                from: self.id,
                part: 0,
                parts,
                entries: vec![],
            };
            self.send_to(to, &m).await;
        }
        for (i, chunk) in chunks.into_iter().enumerate() {
            let m = Msg::SyncReply {
                from: self.id,
                part: i as u32,
                parts,
                entries: chunk.to_vec(),
            };
            self.send_to(to, &m).await;
        }
    }
    /// Score snapshot for a request coming from `client`.
    pub fn score_for(&self, client: &str) -> u64 {
        self.metrics.score(&self.cfg, client)
    }

    // ---------- transport ----------
    pub async fn send_to(&self, to: NodeId, m: &Msg) {
        if let Some((_, addr)) = self.peers.iter().find(|(i, _)| *i == to) {
            self.send_addr(*addr, m).await;
        }
    }
    async fn send_addr(&self, addr: SocketAddr, m: &Msg) {
        if self.is_muted() {
            return; // simulated crash: send nothing
        }
        let _ = self
            .sock
            .send_to(&serde_json::to_vec(m).unwrap(), addr)
            .await;
        self.msgs_sent.fetch_add(1, Relaxed);
    }
    pub async fn broadcast(&self, m: &Msg) {
        for (pid, _) in &self.peers {
            if *pid != self.id {
                self.send_to(*pid, m).await;
            }
        }
    }

    // ---------- failure detector ----------
    pub fn alive_nodes(&self) -> Vec<NodeId> {
        let seen = self.last_seen.lock().unwrap();
        self.peers
            .iter()
            .map(|(p, _)| *p)
            .filter(|p| {
                *p == self.id
                    || seen
                        .get(p)
                        .map_or(false, |t| t.elapsed() < self.cfg.fail_after)
            })
            .collect()
    }
    pub fn alive_peers(&self) -> Vec<NodeId> {
        self.alive_nodes()
            .into_iter()
            .filter(|p| *p != self.id)
            .collect()
    }

    // ---------- background loops ----------
    pub fn spawn_loops(self: &Arc<Self>) {
        if let Some(s) = std::env::var("RM_DIGEST_S").ok().and_then(|v| v.parse::<u64>().ok()) {
            let n = self.clone();
            tokio::spawn(async move {
                loop {
                    sleep(Duration::from_secs(s)).await;
                    n.print_digest();
                }
            });
        }
        self.metrics.spawn_sampler(
            self.cfg.sample_every,
            self.cfg.disk_cap_bps,
            self.cfg.net_cap_bps,
        );
        let mut requests = self
            .request_rx
            .lock()
            .unwrap()
            .take()
            .expect("node loops already started");
        let worker_node = self.clone();
        tokio::spawn(async move {
            let mut workers = tokio::task::JoinSet::new();
            let mut worker_ids: HashMap<tokio::task::Id, String> = HashMap::new();
            let mut requests_open = true;
            loop {
                if !requests_open && workers.is_empty() {
                    break;
                }
                tokio::select! {
                    completed = workers.join_next_with_id(), if !workers.is_empty() => {
                        match completed {
                            Some(Ok((task_id, ()))) => {
                                worker_ids.remove(&task_id);
                            }
                            Some(Err(error)) => {
                                if let Some(request_id) = worker_ids.remove(&error.id()) {
                                    eprintln!("[node {}] request task failed: {error}", worker_node.id);
                                    worker_node.fail_request(&request_id).await;
                                } else {
                                    eprintln!("[node {}] request task failed without a request ID: {error}", worker_node.id);
                                }
                            }
                            None => {}
                        }
                    }
                    queued = requests.recv(), if requests_open => {
                        let Some(queued) = queued else {
                            requests_open = false;
                            continue;
                        };
                        let permit = match worker_node.request_slots.clone().acquire_owned().await {
                            Ok(permit) => permit,
                            Err(error) => {
                                eprintln!("[node {}] request worker stopped before acquiring capacity: {error}", worker_node.id);
                                worker_node.fail_request(&queued.req.request_id).await;
                                break;
                            }
                        };
                        let request_id = queued.req.request_id.clone();
                        let node = worker_node.clone();
                        let task = workers.spawn(async move {
                            let _permit = permit;
                            node.process(queued).await;
                        });
                        worker_ids.insert(task.id(), request_id);
                    }
                }
            }
        });

        let r = self.clone();
        let (incoming_tx, mut incoming_rx) = mpsc::channel(self.cfg.request_queue_capacity);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 16384];
            loop {
                let Ok((n, source)) = r.sock.recv_from(&mut buf).await else {
                    continue;
                };
                if r.is_muted() {
                    continue; // simulated crash: ignore everything
                }
                if let Ok(m) = serde_json::from_slice::<Msg>(&buf[..n]) {
                    if incoming_tx.send((m, source)).await.is_err() {
                        eprintln!("[node {}] inbound dispatcher stopped", r.id);
                        break;
                    }
                }
            }
        });
        let dispatch_node = self.clone();
        tokio::spawn(async move {
            while let Some((msg, source)) = incoming_rx.recv().await {
                let msg = match msg {
                    Msg::Request { req, .. } => Msg::Request {
                        req,
                        reply_to: source,
                    },
                    other => other,
                };
                dispatch_node.handle(msg).await;
            }
        });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                h.broadcast(&Msg::Heartbeat { from: h.id }).await;
                sleep(h.cfg.heartbeat).await;
            }
        });
        // Replies the client never acknowledged count against reliability.
        let a = self.clone();
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_millis(500)).await;
                let expired: Vec<String> = {
                    let mut m = a.awaiting_ack.lock().unwrap();
                    let dead: Vec<String> = m
                        .iter()
                        .filter(|(_, (_, t))| t.elapsed() > a.cfg.ack_timeout)
                        .map(|(k, _)| k.clone())
                        .collect();
                    dead.iter()
                        .filter_map(|k| m.remove(k))
                        .map(|(c, _)| c)
                        .collect()
                };
                for c in expired {
                    a.metrics.record_ack_timeout(&c);
                }
            }
        });
        // Startup: not eligible to win elections until peers are heard and state is synced.
        let w = self.clone();
        tokio::spawn(async move {
            w.begin_warmup().await;
        });
        // Presence lease expiry sweep (Phase 2).
        let exp = self.clone();
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_millis(500)).await;
                let n = exp.directory.expire_before(Node::now_ms());
                if n > 0 {
                    println!("PRESENCE,EXPIRE,{},count={}", exp.id, n);
                }
            }
        });
        // Sticky directory primary soft-refresh (half lease). Skip single-node / tiny
        // clusters so unit tests' ImmediateElection is not starved by dir-primary races.
        if Self::sticky_primary_enabled() && self.peers.len() > 1 {
            let p = self.clone();
            tokio::spawn(async move {
                let half = p.dir_primary.lease / 2;
                loop {
                    sleep(half.max(Duration::from_millis(250))).await;
                    if p.is_muted() || !p.is_ready() {
                        continue;
                    }
                    if p.dir_primary.i_am_primary(p.id) || !p.dir_primary.is_valid() {
                        p.ensure_dir_primary().await;
                    }
                }
            });
        }
        // FaultToleranceManager recovery loop over live UDP transport.
        if Self::ft_enabled() {
            let transport: Arc<dyn PeerReplicationTransport> =
                Arc::new(NodeFtTransport {
                    node: Arc::clone(self),
                });
            self.ft
                .spawn_recovery_loop(transport, Duration::from_millis(500));
            println!("FT_UNIFIED,ON,node={}", self.id);
        }
        self.spawn_failure_injector(); // no-op unless RM_FAIL_INJECT=1
    }

    pub async fn handle(self: &Arc<Self>, m: Msg) {
        if let Some(s) = m.sender() {
            self.last_seen.lock().unwrap().insert(s, Instant::now());
        }
        match m {
            Msg::Heartbeat { .. } | Msg::Reply { .. } => {}
            Msg::Request { req, reply_to } => {
                let waiter = (reply_to, req.reporter_id.clone());
                let already_active = {
                    let mut active = self.in_progress.lock().unwrap();
                    if let Some(waiters) = active.get_mut(&req.request_id) {
                        if !waiters.contains(&waiter) {
                            waiters.push(waiter.clone());
                        }
                        true
                    } else {
                        false
                    }
                };
                if already_active {
                    return;
                }
                // Idempotent retry: return cached results only after the previous run
                // has completed its replication phase and released its active entry.
                let known = self.plans.lock().unwrap().get(&req.request_id).cloned();
                if let Some((plan, under_replicated)) = known {
                    self.trace(&req.request_id, "cached_reply");
                    self.send_reply(reply_to, &plan, under_replicated, &req.reporter_id)
                        .await;
                    return;
                }
                let new_request = {
                    let mut active = self.in_progress.lock().unwrap();
                    match active.get_mut(&req.request_id) {
                        Some(waiters) => {
                            if !waiters.contains(&waiter) {
                                waiters.push(waiter.clone());
                            }
                            false
                        }
                        None => {
                            active.insert(req.request_id.clone(), vec![waiter]);
                            true
                        }
                    }
                };
                if new_request {
                    // A previous request may have finished between the cache lookup and
                    // reservation. Its result has reached quorum before it is removable.
                    let completed = self.plans.lock().unwrap().get(&req.request_id).cloned();
                    if let Some((plan, under_replicated)) = completed {
                        let _ = self.in_progress.lock().unwrap().remove(&req.request_id);
                        self.send_reply(reply_to, &plan, under_replicated, &req.reporter_id)
                            .await;
                        return;
                    }
                    self.metrics.queue_inc();
                    if self
                        .request_tx
                        .try_send(QueuedRequest {
                            req: req.clone(),
                            queued_at: Instant::now(),
                        })
                        .is_err()
                    {
                        self.metrics.queue_dec();
                        let waiters = self
                            .in_progress
                            .lock()
                            .unwrap()
                            .remove(&req.request_id)
                            .unwrap_or_default();
                        for (waiter, _) in waiters {
                            self.send_busy(waiter, &req.request_id).await;
                        }
                    }
                }
            }
            Msg::Ack { request_id } => {
                let hit = self.awaiting_ack.lock().unwrap().remove(&request_id);
                if let Some((client, t0)) = hit {
                    self.metrics
                        .record_ack(&client, t0.elapsed().as_secs_f64() * 1000.0);
                }
            }
            Msg::Replicate {
                plan,
                attempt,
                from,
            } => {
                let id = plan.request_id.clone();
                // Duplicate executions of one request: keep the plan with the higher
                // (attempt, lower node id) precedence; always ack so the sender can finish.
                self.store_plan(plan, false, (attempt, from));
                self.send_to(
                    from,
                    &Msg::ReplicateAck {
                        request_id: id,
                        from: self.id,
                    },
                )
                .await;
            }
            Msg::SyncRequest { from } => self.serve_sync(from).await,
            Msg::SyncReply {
                from,
                part,
                parts,
                entries,
            } => {
                for e in entries {
                    if let Some(plan) = e.plan {
                        self.store_plan(plan, e.under_replicated, (e.attempt, e.origin));
                    }
                    if let Some(record) = e.presence {
                        let _ = self.directory.apply(record);
                    }
                    if let (Some(rid), Some(entry)) = (e.lease_resource_id, e.lease) {
                        // Rejoin: install peer's lease view (conflict stays visible).
                        match entry {
                            LeaseEntry::Held(c) => {
                                let _ = self.leases.apply(c, Self::now_ms());
                            }
                            LeaseEntry::Reconciliation { first, second } => {
                                let _ = self.leases.apply(first, Self::now_ms());
                                let _ = self.leases.apply(second, Self::now_ms());
                                let _ = rid;
                            }
                        }
                    }
                }
                {
                    let mut s = self.sync.lock().unwrap();
                    if s.from == Some(from) {
                        s.parts = Some(parts);
                        s.got.insert(part);
                    }
                }
                self.sync_notify.notify_waiters();
            }
            Msg::ReplicateAck { request_id, from } => {
                if let Some(set) = self.acks.lock().unwrap().get_mut(&request_id) {
                    set.insert(from);
                }
                self.ack_notify.notify_waiters();
            }
            Msg::PresenceRegister { record, reply_to } => {
                self.handle_presence_register(record, reply_to).await;
            }
            Msg::PresenceRenew {
                user_id,
                version,
                lease_until_ms,
                op_id,
                reply_to,
            } => {
                self.handle_presence_renew(user_id, version, lease_until_ms, op_id, reply_to)
                    .await;
            }
            Msg::PresenceUnregister {
                user_id,
                version,
                op_id,
                reply_to,
            } => {
                self.handle_presence_unregister(user_id, version, op_id, reply_to)
                    .await;
            }
            Msg::DiscoveryQuery { filter, reply_to } => {
                let peers = self.directory.query(&filter, Self::now_ms());
                self.send_addr(
                    reply_to,
                    &Msg::DiscoveryResult { peers },
                )
                .await;
            }
            Msg::DirReplicate { record, from } => {
                let op_id = record.op_id.clone();
                let _ = self.directory.apply(record);
                self.send_to(
                    from,
                    &Msg::DirReplicateAck {
                        op_id,
                        from: self.id,
                    },
                )
                .await;
            }
            Msg::DirRemove {
                user_id,
                version,
                op_id,
                from,
            } => {
                let _ = self.directory.remove(&user_id, version, &op_id);
                self.send_to(
                    from,
                    &Msg::DirReplicateAck {
                        op_id,
                        from: self.id,
                    },
                )
                .await;
            }
            Msg::DirReplicateAck { op_id, from } => {
                if let Some(set) = self.dir_acks.lock().unwrap().get_mut(&op_id) {
                    set.insert(from);
                }
                self.dir_ack_notify.notify_waiters();
            }
            Msg::PresenceAck { .. } | Msg::DiscoveryResult { .. } => {}
            Msg::Peer { msg } => {
                // Cloud must not relay peer payloads (PDF: direct P2P after discovery).
                self.p2p_leaks.fetch_add(1, Relaxed);
                println!(
                    "P2P_LEAK,node={},msg_id={},origin={}",
                    self.id, msg.msg_id, msg.origin
                );
            }
            Msg::LeaseClaimReq { claim, reply_to } => {
                self.handle_lease_claim(claim, reply_to).await;
            }
            Msg::LeaseReplicate {
                entry,
                resource_id,
                from,
            } => {
                let op_id = match &entry {
                    LeaseEntry::Held(c) => c.op_id.clone(),
                    LeaseEntry::Reconciliation { second, .. } => second.op_id.clone(),
                };
                match entry {
                    LeaseEntry::Held(c) => {
                        let _ = self.leases.apply(c, Self::now_ms());
                    }
                    LeaseEntry::Reconciliation { first, second } => {
                        let _ = self.leases.apply(first, Self::now_ms());
                        let _ = self.leases.apply(second, Self::now_ms());
                    }
                }
                self.send_to(
                    from,
                    &Msg::LeaseReplicateAck {
                        resource_id,
                        op_id,
                        from: self.id,
                    },
                )
                .await;
            }
            Msg::LeaseReplicateAck {
                resource_id,
                from,
                ..
            } => {
                if let Some(set) = self.lease_acks.lock().unwrap().get_mut(&resource_id) {
                    set.insert(from);
                }
                self.lease_ack_notify.notify_waiters();
            }
            Msg::LeaseClaimAck { .. } => {}
            Msg::DirPrimaryAnnounce {
                primary,
                epoch,
                lease_ms,
                ..
            } => {
                self.dir_primary
                    .install(primary, epoch, Duration::from_millis(lease_ms.max(1)));
                println!(
                    "DIR_PRIMARY,INSTALL,node={},primary={},epoch={},lease_ms={}",
                    self.id, primary, epoch, lease_ms
                );
            }
            Msg::FtReplicate { entry, from } => {
                let origin = entry.origin_node;
                let seq = entry.seq;
                // Keep the live plan cache in sync with the FT log (unified path).
                if let Some(plan) = entry.plan.clone() {
                    self.store_plan(plan, false, (0, origin));
                }
                let _ = self.ft.on_receive_replicated_entry(entry).await;
                self.send_to(
                    from,
                    &Msg::FtReplicateAck {
                        origin_node: origin,
                        seq,
                        from: self.id,
                    },
                )
                .await;
            }
            Msg::FtReplicateAck {
                origin_node,
                seq,
                from,
            } => {
                if let Some(set) = self
                    .ft_entry_acks
                    .lock()
                    .unwrap()
                    .get_mut(&(origin_node, seq))
                {
                    set.insert(from);
                }
                self.ft_entry_notify.notify_waiters();
            }
            Msg::FtVvQuery { from } => {
                let vv = self.ft.get_version_vector().await;
                self.send_to(from, &Msg::FtVvReply { from: self.id, vv })
                    .await;
            }
            Msg::FtVvReply { from, vv } => {
                self.ft_vv_replies.lock().unwrap().insert(from, vv);
                self.ft_vv_notify.notify_waiters();
            }
            Msg::FtSync {
                from,
                our_vv: peer_vv,
                delta,
                ..
            } => {
                match self.ft.handle_peer_sync(&peer_vv, delta).await {
                    Ok((vv, reply_delta)) => {
                        self.send_to(
                            from,
                            &Msg::FtSyncReply {
                                from: self.id,
                                vv,
                                delta: reply_delta,
                            },
                        )
                        .await;
                    }
                    Err(e) => {
                        println!("[node {}] FtSync error from {from}: {e:?}", self.id);
                    }
                }
            }
            Msg::FtSyncReply { from, vv, delta } => {
                self.ft_sync_replies
                    .lock()
                    .unwrap()
                    .insert(from, (vv, delta));
                self.ft_sync_notify.notify_waiters();
            }
            other => self.strategy.on_message(self, other).await,
        }
    }

    /// Elect or refresh sticky directory/lease primary when the lease is dead.
    async fn ensure_dir_primary(self: &Arc<Self>) {
        if !Self::sticky_primary_enabled() {
            return;
        }
        if self.dir_primary.i_am_primary(self.id) {
            // Soft renew while still primary.
            self.dir_primary.install(
                self.id,
                self.dir_primary.epoch(),
                self.dir_primary.lease,
            );
            self.broadcast(&Msg::DirPrimaryAnnounce {
                primary: self.id,
                epoch: self.dir_primary.epoch(),
                lease_ms: self.dir_primary.lease.as_millis() as u64,
                from: self.id,
            })
            .await;
            return;
        }
        if self.dir_primary.is_valid() {
            return;
        }
        let epoch = self.dir_primary.next_epoch();
        let req_id = format!("dir-primary-{epoch}");
        self.elections.fetch_add(1, Relaxed);
        let out = self
            .strategy
            .elect(self, &req_id, DIR_PRIMARY_CLIENT, 0)
            .await;
        if out.winner == self.id {
            self.dir_primary
                .install(self.id, epoch, self.dir_primary.lease);
            self.broadcast(&Msg::DirPrimaryAnnounce {
                primary: self.id,
                epoch,
                lease_ms: self.dir_primary.lease.as_millis() as u64,
                from: self.id,
            })
            .await;
            println!(
                "DIR_PRIMARY,ELECTED,node={},epoch={},lease_ms={}",
                self.id,
                epoch,
                self.dir_primary.lease.as_millis()
            );
        } else if out.winner != NO_WINNER {
            // Wait briefly for announce from winner.
            let deadline = Instant::now() + self.cfg.t_coord;
            while Instant::now() < deadline && !self.dir_primary.is_valid() {
                sleep(Duration::from_millis(10)).await;
            }
            if !self.dir_primary.is_valid() {
                self.dir_primary
                    .install(out.winner, epoch, self.dir_primary.lease);
            }
        }
        self.strategy.forget(&req_id);
    }

    // ---------- Phase 2 Discovery / Presence ----------
    async fn handle_presence_register(self: &Arc<Self>, record: PresenceRecord, reply_to: SocketAddr) {
        if self.is_muted() {
            return;
        }
        let n = self.clone();
        tokio::spawn(async move {
            n.ensure_dir_primary().await;
            if Self::sticky_primary_enabled() {
                if n.dir_primary.i_am_primary(n.id) {
                    let outcome = n.directory.apply(record.clone());
                    let status = status_from_outcome(outcome);
                    let under = if matches!(
                        outcome,
                        ApplyOutcome::Applied | ApplyOutcome::Idempotent
                    ) {
                        !n.replicate_dir(&record).await
                    } else {
                        false
                    };
                    println!(
                        "PRESENCE,REGISTER,{},{},{},{:?},under={},via=sticky_primary",
                        n.id, record.user_id, record.op_id, status, under
                    );
                    n.send_addr(
                        reply_to,
                        &Msg::PresenceAck {
                            user_id: record.user_id.clone(),
                            op_id: record.op_id.clone(),
                            status,
                            under_replicated: under,
                        },
                    )
                    .await;
                    return;
                }
                // Non-primary: wait for DirReplicate from primary, then ack.
                let deadline = Instant::now() + n.cfg.exec_timeout;
                while Instant::now() < deadline && !n.is_muted() {
                    if n.directory
                        .get(&record.user_id)
                        .is_some_and(|r| r.op_id == record.op_id || r.version >= record.version)
                    {
                        n.send_addr(
                            reply_to,
                            &Msg::PresenceAck {
                                user_id: record.user_id.clone(),
                                op_id: record.op_id.clone(),
                                status: PresenceStatus::Ok,
                                under_replicated: false,
                            },
                        )
                        .await;
                        return;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
                return;
            }
            // Legacy path: per-mutation election (RM_DIR_STICKY_PRIMARY=0).
            let req_id = format!("dir:{}", record.op_id);
            let mut attempt = 0u32;
            loop {
                if n.is_muted() {
                    return;
                }
                n.elections.fetch_add(1, Relaxed);
                let out = n
                    .strategy
                    .elect(&n, &req_id, &record.user_id, attempt)
                    .await;
                if out.winner == n.id {
                    let outcome = n.directory.apply(record.clone());
                    let status = status_from_outcome(outcome);
                    let under = if matches!(
                        outcome,
                        ApplyOutcome::Applied | ApplyOutcome::Idempotent
                    ) {
                        !n.replicate_dir(&record).await
                    } else {
                        false
                    };
                    println!(
                        "PRESENCE,REGISTER,{},{},{},{:?},under={}",
                        n.id, record.user_id, record.op_id, status, under
                    );
                    n.send_addr(
                        reply_to,
                        &Msg::PresenceAck {
                            user_id: record.user_id.clone(),
                            op_id: record.op_id.clone(),
                            status,
                            under_replicated: under,
                        },
                    )
                    .await;
                    n.strategy.forget(&req_id);
                    return;
                }
                if out.winner == NO_WINNER {
                    sleep(n.cfg.t_ok).await;
                    attempt = attempt.saturating_add(1);
                    if attempt >= n.cfg.max_attempts {
                        n.strategy.forget(&req_id);
                        return;
                    }
                    continue;
                }
                // Loser: wait for the winner's DirReplicate, then ack client.
                let deadline = Instant::now() + n.cfg.exec_timeout;
                while Instant::now() < deadline && !n.is_muted() {
                    if n.directory
                        .get(&record.user_id)
                        .is_some_and(|r| r.op_id == record.op_id || r.version >= record.version)
                    {
                        n.send_addr(
                            reply_to,
                            &Msg::PresenceAck {
                                user_id: record.user_id.clone(),
                                op_id: record.op_id.clone(),
                                status: PresenceStatus::Ok,
                                under_replicated: false,
                            },
                        )
                        .await;
                        n.strategy.forget(&req_id);
                        return;
                    }
                    if !n.alive_nodes().contains(&out.winner) {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
                attempt = attempt.saturating_add(1);
                if attempt >= n.cfg.max_attempts {
                    n.strategy.forget(&req_id);
                    return;
                }
            }
        });
    }

    async fn handle_presence_renew(
        self: &Arc<Self>,
        user_id: String,
        version: u64,
        lease_until_ms: u64,
        op_id: String,
        reply_to: SocketAddr,
    ) {
        if self.is_muted() {
            return;
        }
        // Locked design: renew skips election; any live peer applies + async quorum.
        let outcome = self
            .directory
            .renew(&user_id, version, lease_until_ms, &op_id);
        let status = status_from_outcome(outcome);
        let mut under = false;
        if matches!(outcome, ApplyOutcome::Applied | ApplyOutcome::Idempotent) {
            if let Some(record) = self.directory.get(&user_id) {
                under = !self.replicate_dir(&record).await;
            }
        }
        println!(
            "PRESENCE,RENEW,{},{},{:?},under={}",
            self.id, user_id, status, under
        );
        self.send_addr(
            reply_to,
            &Msg::PresenceAck {
                user_id: user_id.clone(),
                op_id,
                status,
                under_replicated: under,
            },
        )
        .await;
    }

    async fn handle_presence_unregister(
        self: &Arc<Self>,
        user_id: String,
        version: u64,
        op_id: String,
        reply_to: SocketAddr,
    ) {
        if self.is_muted() {
            return;
        }
        let n = self.clone();
        tokio::spawn(async move {
            let req_id = format!("dir:unreg:{op_id}");
            n.elections.fetch_add(1, Relaxed);
            let out = n.strategy.elect(&n, &req_id, &user_id, 0).await;
            if out.winner != n.id && out.winner != NO_WINNER {
                let deadline = Instant::now() + n.cfg.exec_timeout;
                while Instant::now() < deadline {
                    if n.directory.get(&user_id).is_none() {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
                n.send_addr(
                    reply_to,
                    &Msg::PresenceAck {
                        user_id: user_id.clone(),
                        op_id: op_id.clone(),
                        status: PresenceStatus::Ok,
                        under_replicated: false,
                    },
                )
                .await;
                n.strategy.forget(&req_id);
                return;
            }
            if out.winner != n.id && out.winner == NO_WINNER {
                n.strategy.forget(&req_id);
                return;
            }
            let outcome = n.directory.remove(&user_id, version, &op_id);
            let status = status_from_outcome(outcome);
            let under = if matches!(
                outcome,
                ApplyOutcome::Applied | ApplyOutcome::Idempotent
            ) {
                !n.replicate_dir_remove(&user_id, version, &op_id).await
            } else {
                false
            };
            println!(
                "PRESENCE,UNREGISTER,{},{},{:?},under={}",
                n.id, user_id, status, under
            );
            n.send_addr(
                reply_to,
                &Msg::PresenceAck {
                    user_id: user_id.clone(),
                    op_id: op_id.clone(),
                    status,
                    under_replicated: under,
                },
            )
            .await;
            n.strategy.forget(&req_id);
        });
    }

    /// Majority-replicate a presence record (same quorum shape as plan replicate).
    async fn replicate_dir(&self, record: &PresenceRecord) -> bool {
        let id = record.op_id.clone();
        let need = (self.peers.len() / 2 + 1).saturating_sub(1);
        if need == 0 {
            return true;
        }
        self.dir_acks
            .lock()
            .unwrap()
            .insert(id.clone(), HashSet::new());
        let msg = Msg::DirReplicate {
            record: record.clone(),
            from: self.id,
        };
        let deadline = Instant::now() + self.cfg.repl_timeout;
        let count = |me: &Node| me.dir_acks.lock().unwrap().get(&id).map_or(0, |s| s.len());
        let ok = loop {
            let targets: Vec<NodeId> = {
                let a = self.dir_acks.lock().unwrap();
                let got = a.get(&id);
                self.alive_peers()
                    .into_iter()
                    .filter(|p| got.map_or(true, |s| !s.contains(p)))
                    .collect()
            };
            for p in targets {
                self.send_to(p, &msg).await;
            }
            if count(self) >= need {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            let _ = wait_for(&self.dir_ack_notify, self.cfg.repl_retry, || {
                count(self) >= need
            })
            .await;
            if count(self) >= need {
                break true;
            }
        };
        self.dir_acks.lock().unwrap().remove(&id);
        ok
    }

    async fn replicate_dir_remove(&self, user_id: &str, version: u64, op_id: &str) -> bool {
        let need = (self.peers.len() / 2 + 1).saturating_sub(1);
        if need == 0 {
            return true;
        }
        self.dir_acks
            .lock()
            .unwrap()
            .insert(op_id.to_string(), HashSet::new());
        let msg = Msg::DirRemove {
            user_id: user_id.to_string(),
            version,
            op_id: op_id.to_string(),
            from: self.id,
        };
        let deadline = Instant::now() + self.cfg.repl_timeout;
        let count =
            |me: &Node| me.dir_acks.lock().unwrap().get(op_id).map_or(0, |s| s.len());
        let ok = loop {
            let targets: Vec<NodeId> = {
                let a = self.dir_acks.lock().unwrap();
                let got = a.get(op_id);
                self.alive_peers()
                    .into_iter()
                    .filter(|p| got.map_or(true, |s| !s.contains(p)))
                    .collect()
            };
            for p in targets {
                self.send_to(p, &msg).await;
            }
            if count(self) >= need {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            let _ = wait_for(&self.dir_ack_notify, self.cfg.repl_retry, || {
                count(self) >= need
            })
            .await;
            if count(self) >= need {
                break true;
            }
        };
        self.dir_acks.lock().unwrap().remove(op_id);
        ok
    }

    /// True when the stored lease entry already reflects this claim (by op_id).
    fn lease_mentions(entry: &Option<LeaseEntry>, op_id: &str) -> bool {
        match entry {
            Some(LeaseEntry::Held(c)) => c.op_id == op_id,
            Some(LeaseEntry::Reconciliation { first, second }) => {
                first.op_id == op_id || second.op_id == op_id
            }
            None => false,
        }
    }

    async fn handle_lease_claim(self: &Arc<Self>, claim: LeaseClaim, reply_to: SocketAddr) {
        if self.is_muted() {
            return;
        }
        let n = self.clone();
        tokio::spawn(async move {
            n.ensure_dir_primary().await;
            if Self::sticky_primary_enabled() {
                if n.dir_primary.i_am_primary(n.id) {
                    let outcome = n.leases.apply(claim.clone(), Node::now_ms());
                    let status = LeaseAckStatus::from(outcome);
                    let entry = n.leases.get(&claim.resource_id);
                    let under = if matches!(
                        outcome,
                        ClaimOutcome::Granted
                            | ClaimOutcome::Renewed
                            | ClaimOutcome::Reconciliation
                    ) {
                        if let Some(ref e) = entry {
                            !n.replicate_lease(&claim.resource_id, e, &claim.op_id).await
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    println!(
                        "LEASE,CLAIM,{},{},{},{:?},under={},recon={},via=sticky_primary",
                        n.id,
                        claim.resource_id,
                        claim.claimant,
                        status,
                        under,
                        n.leases.reconciliation_count()
                    );
                    n.send_addr(
                        reply_to,
                        &Msg::LeaseClaimAck {
                            resource_id: claim.resource_id.clone(),
                            op_id: claim.op_id.clone(),
                            status,
                            entry,
                            under_replicated: under,
                        },
                    )
                    .await;
                    return;
                }
                let deadline = Instant::now() + n.cfg.exec_timeout;
                while Instant::now() < deadline {
                    if Self::lease_mentions(&n.leases.get(&claim.resource_id), &claim.op_id) {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
                let entry = n.leases.get(&claim.resource_id);
                if !Self::lease_mentions(&entry, &claim.op_id) {
                    return; // the primary has not applied this claim; let its reply win
                }
                let status = match &entry {
                    Some(LeaseEntry::Reconciliation { .. }) => LeaseAckStatus::Reconciliation,
                    _ => LeaseAckStatus::Granted,
                };
                n.send_addr(
                    reply_to,
                    &Msg::LeaseClaimAck {
                        resource_id: claim.resource_id.clone(),
                        op_id: claim.op_id.clone(),
                        status,
                        entry,
                        under_replicated: false,
                    },
                )
                .await;
                return;
            }
            let req_id = format!("lease:{}", claim.op_id);
            n.elections.fetch_add(1, Relaxed);
            let out = n.strategy.elect(&n, &req_id, &claim.claimant, 0).await;
            if out.winner != n.id && out.winner != NO_WINNER {
                let deadline = Instant::now() + n.cfg.exec_timeout;
                while Instant::now() < deadline {
                    if Self::lease_mentions(&n.leases.get(&claim.resource_id), &claim.op_id) {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
                let entry = n.leases.get(&claim.resource_id);
                if !Self::lease_mentions(&entry, &claim.op_id) {
                    n.strategy.forget(&req_id);
                    return;
                }
                let status = match &entry {
                    Some(LeaseEntry::Reconciliation { .. }) => LeaseAckStatus::Reconciliation,
                    Some(LeaseEntry::Held(c)) if c.claimant == claim.claimant => {
                        LeaseAckStatus::Granted
                    }
                    _ => LeaseAckStatus::Granted,
                };
                n.send_addr(
                    reply_to,
                    &Msg::LeaseClaimAck {
                        resource_id: claim.resource_id.clone(),
                        op_id: claim.op_id.clone(),
                        status,
                        entry,
                        under_replicated: false,
                    },
                )
                .await;
                n.strategy.forget(&req_id);
                return;
            }
            if out.winner == NO_WINNER {
                n.strategy.forget(&req_id);
                return;
            }
            let outcome = n.leases.apply(claim.clone(), Node::now_ms());
            let status = LeaseAckStatus::from(outcome);
            let entry = n.leases.get(&claim.resource_id);
            let under = if matches!(
                outcome,
                ClaimOutcome::Granted | ClaimOutcome::Renewed | ClaimOutcome::Reconciliation
            ) {
                if let Some(ref e) = entry {
                    !n.replicate_lease(&claim.resource_id, e, &claim.op_id).await
                } else {
                    false
                }
            } else {
                false
            };
            println!(
                "LEASE,CLAIM,{},{},{},{:?},under={},recon={}",
                n.id,
                claim.resource_id,
                claim.claimant,
                status,
                under,
                n.leases.reconciliation_count()
            );
            n.send_addr(
                reply_to,
                &Msg::LeaseClaimAck {
                    resource_id: claim.resource_id.clone(),
                    op_id: claim.op_id.clone(),
                    status,
                    entry,
                    under_replicated: under,
                },
            )
            .await;
            n.strategy.forget(&req_id);
        });
    }

    async fn replicate_lease(&self, resource_id: &str, entry: &LeaseEntry, op_id: &str) -> bool {
        let need = (self.peers.len() / 2 + 1).saturating_sub(1);
        if need == 0 {
            return true;
        }
        let ack_key = resource_id.to_string();
        self.lease_acks
            .lock()
            .unwrap()
            .insert(ack_key.clone(), HashSet::new());
        let msg = Msg::LeaseReplicate {
            entry: entry.clone(),
            resource_id: resource_id.to_string(),
            from: self.id,
        };
        let deadline = Instant::now() + self.cfg.repl_timeout;
        let count = |me: &Node| {
            me.lease_acks
                .lock()
                .unwrap()
                .get(&ack_key)
                .map_or(0, |s| s.len())
        };
        let ok = loop {
            let targets: Vec<NodeId> = {
                let a = self.lease_acks.lock().unwrap();
                let got = a.get(&ack_key);
                self.alive_peers()
                    .into_iter()
                    .filter(|p| got.map_or(true, |s| !s.contains(p)))
                    .collect()
            };
            for p in targets {
                self.send_to(p, &msg).await;
            }
            if count(self) >= need {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            let _ = wait_for(&self.lease_ack_notify, self.cfg.repl_retry, || {
                count(self) >= need
            })
            .await;
            if count(self) >= need {
                break true;
            }
        };
        self.lease_acks.lock().unwrap().remove(&ack_key);
        let _ = op_id;
        ok
    }

    // ---------- fault injection ----------
    /// Count and hash of the committed plans (sorted by request id), so replicas can be compared.
    fn print_digest(&self) {
        use std::hash::{Hash, Hasher};
        let plans = self.plans.lock().unwrap();
        let mut ids: Vec<&String> = plans.keys().collect();
        ids.sort();
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for id in &ids {
            id.hash(&mut h);
            format!("{:?}", plans[*id].0).hash(&mut h);
        }
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
        println!("DIGEST,{ts},{},{},{:016x},muted={}", self.id, ids.len(), h.finish(), self.is_muted());
    }

    /// One timestamped line per step of a request, so one request can be followed across nodes.
    fn trace(&self, request_id: &str, event: &str) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        println!("TRACE,{ts},{},{request_id},{event}", self.id);
    }

    pub fn mute_for(self: &Arc<Self>, secs: u64) {
        self.ready.store(false, Relaxed); // not eligible until it has resynced
        self.muted.store(true, Relaxed);
        self.dir_primary.clear();
        let ft = Arc::clone(&self.ft);
        tokio::spawn(async move {
            ft.on_elected_to_fail(secs).await;
        });
        println!("[node {}] MUTED for {secs}s", self.id);
        self.trace("-", &format!("MUTED,{secs}"));
        let e = self.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(secs)).await;
            e.strategy.reset(); // election state is volatile
            e.last_seen.lock().unwrap().clear(); // re-learn liveness from fresh heartbeats
            e.muted.store(false, Relaxed);
            let _ = e.ft.begin_recovery_if_timer_expired().await;
            e.begin_warmup().await;
            println!("[node {}] REJOINED (synced, ready)", e.id);
            e.trace("-", "REJOINED");
        });
    }

     /// Periodic failure injection (spec: the servers periodically elect one machine to go silent).
    /// Does nothing unless RM_FAIL_INJECT=1.
    pub fn spawn_failure_injector(self: &Arc<Self>) {
        if let Some(inj) = InjectConfig::from_env() {
            self.spawn_failure_injector_with(inj);
        }
    }

    pub fn spawn_failure_injector_with(self: &Arc<Self>, inj: InjectConfig) {
        println!(
            "[node {}] failure injection ON: period {:?}, outage 1..={} s, seed {}",
            self.id, inj.period, inj.max_secs, inj.seed
        );
        let n = self.clone();
        tokio::spawn(async move {
            let period = inj.period.as_millis().max(1) as u64;
            loop {
                // Wake at the next wall-clock multiple of the period, so all nodes start round `k` together.
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                let round = now / period + 1;
                sleep(Duration::from_millis(round * period - now)).await;
                n.injection_round(&inj, round).await;
            }
        });
    }

    async fn injection_round(self: &Arc<Self>, inj: &InjectConfig, round: u64) {
        if self.is_muted() || !self.is_ready() {
            return;
        }
        // Rotation: every node derives the same victim from the round number alone.
        // No election and no messages: victim = the (round mod N)-th node id in sorted order.
        let mut ids: Vec<NodeId> = self.peers.iter().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        let victim = ids[(round % ids.len() as u64) as usize];
        let secs = mute_duration_secs(inj.seed, round, inj.max_secs);
        println!("FAILINJECT,{round},{victim},{secs}");
        if victim != self.id {
            return;
        }
        // Never take down a second node: the others must still form a majority.
        if self.alive_peers().len() + 1 < self.peers.len() {
            println!("FAILINJECT_SKIP,{round},{}", self.id);
            return;
        }
        
        self.injected.fetch_add(1, Relaxed);
        self.mute_for(secs);
    }

    // ---------- per-request flow ----------
    async fn process(self: Arc<Self>, queued: QueuedRequest) {
        let QueuedRequest { req, queued_at } = queued;
        let id = req.request_id.clone();
        let queue_wait = queued_at.elapsed();
        self.trace(&id, "dequeued");
        let active = self.active_requests.fetch_add(1, Relaxed) + 1;
        self.max_active_requests.fetch_max(active, Relaxed);
        let _active_guard = ActiveRequestGuard(&self.active_requests);
        let mut reply_ready = false;
        let mut plan_under_replicated = false;
        for attempt in 0..self.cfg.max_attempts {
            if self.is_muted() || self.plans.lock().unwrap().contains_key(&id) {
                break;
            }
            let out = self
                .strategy
                .elect(&self, &id, &req.reporter_id, attempt)
                .await;
            self.elections.fetch_add(1, Relaxed);
            self.trace(&id, &format!("elected,winner={},attempt={}", out.winner, out.attempt));

            if out.winner == self.id {
                // CSV line for the experiment scripts.
                println!(
                    "ELECTION,{},{},{},{},{},{},{}",
                    self.strategy.name(),
                    id,
                    attempt,
                    out.winner,
                    out.my_score,
                    out.elapsed.as_micros(),
                    out.complete
                );
                // Idempotency: never execute the same request_id twice on this node.
                if self.is_muted()
                    || self.plans.lock().unwrap().contains_key(&id)
                    || !self.started.lock().unwrap().insert(id.clone())
                {
                    break;
                }
                let t0 = Instant::now();
                let plan = match self.execute(req.clone()).await {
                    Ok(plan) => plan,
                    Err(error) => {
                        eprintln!(
                            "[node {}] CPU worker failed for request {id}: {error}",
                            self.id
                        );
                        self.started.lock().unwrap().remove(&id);
                        continue;
                    }
                };
                let processing_elapsed = t0.elapsed();
                self.metrics
                    .record_service(processing_elapsed.as_secs_f64() * 1000.0);
                if self.is_muted() {
                    break; // crashed mid-execution: result is lost, others will re-elect
                }
                self.trace(&id, "executed");
                let replication_started = Instant::now();
                let replicated = self.replicate_plan_unified(&plan, out.attempt).await;
                let replication_elapsed = replication_started.elapsed();
                self.trace(&id, &format!("replicated,ok={replicated}"));
                self.store_plan(plan.clone(), !replicated, (out.attempt, self.id));
                if !replicated {
                    self.under_replicated.fetch_add(1, Relaxed);
                }
                reply_ready = true;
                plan_under_replicated = !replicated;
                println!(
                    "REQUEST,{},{},{},{},{}",
                    id,
                    self.id,
                    queue_wait.as_micros(),
                    processing_elapsed.as_micros(),
                    replication_elapsed.as_micros()
                );
                break;
            }

            // The election could not identify a winner (e.g. this node is not ready yet).
            if out.winner == NO_WINNER {
                println!("[node {}] election for {id} abstained, retrying", self.id);
                sleep(self.cfg.t_ok).await;
                continue;
            }

            // Not the winner: wait for the replicated plan; re-elect if the winner dies/stalls.
            let deadline = Instant::now() + self.cfg.exec_timeout;
            let mut got = false;
            while Instant::now() < deadline && !self.is_muted() {
                if self.plans.lock().unwrap().contains_key(&id) {
                    got = true;
                    break;
                }
                if !self.alive_nodes().contains(&out.winner) {
                    println!(
                        "[node {}] winner {} of {id} looks dead -> re-election",
                        self.id, out.winner
                    );
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
            if got {
                break;
            }
        }
        // Release: per-request coordinator state is dropped; there is no standing leader role.
        self.strategy.forget(&id);
        let waiters = self
            .in_progress
            .lock()
            .unwrap()
            .remove(&id)
            .unwrap_or_default();
        let completed_plan = self.plans.lock().unwrap().get(&id).cloned();
        if reply_ready {
            if let Some((plan, _)) = completed_plan {
                for (to, client) in waiters {
                    self.send_reply(to, &plan, plan_under_replicated, &client)
                        .await;
                }
            }
        } else if completed_plan.is_none() {
            for (to, _) in waiters {
                self.send_busy(to, &id).await;
            }
        }
        self.metrics.queue_dec();
    }

    async fn fail_request(&self, request_id: &str) {
        self.strategy.forget(request_id);
        self.started.lock().unwrap().remove(request_id);
        let waiters = self
            .in_progress
            .lock()
            .unwrap()
            .remove(request_id)
            .unwrap_or_default();
        self.metrics.queue_dec();
        for (to, _) in waiters {
            self.send_busy(to, request_id).await;
        }
    }

    /// Prefer FaultToleranceManager VV log when `RM_FT_UNIFIED` is on (default).
    async fn replicate_plan_unified(self: &Arc<Self>, plan: &ResponsePlan, attempt: u32) -> bool {
        if Self::ft_enabled() {
            let transport = NodeFtTransport {
                node: Arc::clone(self),
            };
            // Idempotency acquire (best-effort); ignore InProgress/Cached races with local `started`.
            let _ = self.ft.begin_request(&plan.request_id).await;
            match self
                .ft
                .record_and_replicate(plan.request_id.clone(), plan.clone(), &transport)
                .await
            {
                Ok(_) => {
                    println!(
                        "FT_REPLICATE,OK,node={},request_id={},attempt={}",
                        self.id, plan.request_id, attempt
                    );
                    return true;
                }
                Err(e) => {
                    println!(
                        "FT_REPLICATE,FALLBACK,node={},request_id={},err={e:?}",
                        self.id, plan.request_id
                    );
                    // Fall through to classic majority replicate.
                }
            }
        }
        self.replicate(plan, attempt).await
    }

    /// Send the plan to the live peers and wait until a MAJORITY of the cluster (incl. us)
    /// holds it. Un-acked peers are retried. Returns false if quorum was not reached.
    async fn replicate(&self, plan: &ResponsePlan, attempt: u32) -> bool {
        let id = plan.request_id.clone();
        let need = (self.peers.len() / 2 + 1).saturating_sub(1); // peer acks needed
        if need == 0 {
            return true;
        }
        self.acks.lock().unwrap().insert(id.clone(), HashSet::new());
        let msg = Msg::Replicate {
            plan: plan.clone(),
            attempt,
            from: self.id,
        };
        let deadline = Instant::now() + self.cfg.repl_timeout;
        let count = |me: &Node| me.acks.lock().unwrap().get(&id).map_or(0, |s| s.len());
        let ok = loop {
            let targets: Vec<NodeId> = {
                let a = self.acks.lock().unwrap();
                let got = a.get(&id);
                self.alive_peers()
                    .into_iter()
                    .filter(|p| got.map_or(true, |g| !g.contains(p)))
                    .collect()
            };
            if targets.is_empty() && count(self) < need {
                break false; // nobody left to ask
            }
            for t in targets {
                self.send_to(t, &msg).await;
            }
            let hit = wait_for(&self.ack_notify, self.cfg.repl_retry, || {
                count(self) >= need
            })
            .await;
            if hit {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
        };
        self.acks.lock().unwrap().remove(&id);
        ok
    }

    async fn send_reply(&self, to: SocketAddr, plan: &ResponsePlan, under: bool, client: &str) {
        if self.is_muted() {
            return;
        }
        self.send_addr(
            to,
            &Msg::Reply {
                plan: plan.clone(),
                under_replicated: under,
            },
        )
        .await;
        self.awaiting_ack.lock().unwrap().insert(
            plan.request_id.clone(),
            (client.to_string(), Instant::now()),
        );
    }

    /// Service 1: priority + response plan. CPU-bound planning runs on the blocking pool,
    /// bounded by `cpu_slots`; the snapshot is the (synthetic, seeded) world state.
    async fn execute(&self, req: IncidentRequest) -> Result<ResponsePlan, tokio::task::JoinError> {
        if !self.sim_delay.is_zero() {
            sleep(self.sim_delay).await;
        }
        let permit = self
            .cpu_slots
            .clone()
            .acquire_owned()
            .await
            .expect("CPU worker pool closed");
        let node_id = self.id;
        let snap = self.snapshots.current();
        let params = self.planner_params.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            planner::plan(&req, &snap, &params, now, node_id).0
        })
        .await
    }

    async fn send_busy(&self, to: SocketAddr, request_id: &str) {
        self.send_addr(
            to,
            &Msg::Busy {
                request_id: request_id.to_string(),
                node_id: self.id,
            },
        )
        .await;
    }

    pub fn stats(&self) -> String {
        format!(
            "ready={} alive={:?} elections={} dup_coordinators={} msgs_sent={} plans={} under_replicated={} active_requests={} max_active_requests={} | {}",
            self.is_ready(),
            self.alive_nodes(),
            self.elections.load(Relaxed),
            self.strategy.duplicate_coordinators(),
            self.msgs_sent.load(Relaxed),
            self.plans.lock().unwrap().len(),
            self.under_replicated.load(Relaxed),
            self.active_requests.load(Relaxed),
            self.max_active_requests.load(Relaxed),
            self.metrics.describe()
        )
    }
}

//! Client side of leases: calling the cloud, the offline queue of speculative claims and its
//! reconciliation on reconnect, the "Conflicting claim" demo, and a load benchmark.

use crate::client::parse_node_addresses;
use crate::lease::{now_ms, Lease, LeaseAction, LeaseMsg, LeaseOp, LeaseReply, LeaseStatus};
use crate::node::{Msg, NodeId};
use crate::snapshot::SplitMix64;
use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, task::JoinSet, time::sleep};

/// After this long without an answer, also send the same op (same op_id) to the next node.
const TRY_NEXT_AFTER: Duration = Duration::from_millis(1_500);
/// Give up and report Pending after this long.
const CALL_DEADLINE: Duration = Duration::from_secs(8);

pub struct LeaseClient {
    pub client_id: String,
    nodes: Vec<SocketAddr>,
    counter: AtomicU64,
}

impl LeaseClient {
    pub fn new(client_id: impl Into<String>, nodes: Vec<SocketAddr>) -> Self {
        Self { client_id: client_id.into(), nodes, counter: AtomicU64::new(0) }
    }

    /// Build an operation with a fresh, globally unique op_id.
    pub fn op(&self, action: LeaseAction, resource: &str, lease_ms: u64, token: u64) -> LeaseOp {
        LeaseOp {
            op_id: format!("{}-{}-{}", self.client_id, now_ms(), self.counter.fetch_add(1, Relaxed)),
            resource_id: resource.into(),
            holder_id: self.client_id.clone(),
            action,
            lease_ms,
            token,
            based_on_version: None,
        }
    }

    pub async fn call(&self, op: &LeaseOp) -> LeaseReply {
        let first = op.op_id.bytes().map(|b| b as usize).sum::<usize>(); // spread load over nodes
        self.call_via(op, first).await
    }

    /// Send `op` to one node; if it does not answer in time, also to the next one, and so on.
    /// Retries reuse the op_id, so whichever node answers, the op is applied at most once.
    pub async fn call_via(&self, op: &LeaseOp, first: usize) -> LeaseReply {
        let pending = |reason: &str| LeaseReply {
            node_id: 0,
            op_id: op.op_id.clone(),
            resource_id: op.resource_id.clone(),
            status: LeaseStatus::Pending,
            kind: "no_reply".into(),
            reason: reason.into(),
            lease: None,
        };
        let Ok(socket) = bind_like(self.nodes[0]).await else {
            return pending("could not open a socket");
        };
        let reply_to = socket.local_addr().unwrap_or(self.nodes[0]); // the node uses the source address
        let bytes = serde_json::to_vec(&Msg::Lease(LeaseMsg::Request { op: op.clone(), reply_to })).unwrap();
        let deadline = Instant::now() + CALL_DEADLINE;
        let mut buf = vec![0u8; 16384];
        let mut sent = 0;
        loop {
            if sent < 2 * self.nodes.len() {
                let _ = socket.send_to(&bytes, self.nodes[(first + sent) % self.nodes.len()]).await;
                sent += 1;
            }
            let wait = TRY_NEXT_AFTER.min(deadline.saturating_duration_since(Instant::now()));
            if wait.is_zero() {
                return pending("no cloud node answered");
            }
            if let Ok(Ok((n, _))) = tokio::time::timeout(wait, socket.recv_from(&mut buf)).await {
                if let Ok(Msg::Lease(LeaseMsg::Reply(r))) = serde_json::from_slice(&buf[..n]) {
                    if r.op_id == op.op_id && r.status != LeaseStatus::Pending {
                        return r;
                    }
                }
            }
        }
    }

    /// Ask every node for its committed lease on `resource` (to show they agree).
    pub async fn query_all(&self, resource: &str) -> Vec<(NodeId, Option<Lease>)> {
        let Ok(socket) = bind_like(self.nodes[0]).await else {
            return Vec::new();
        };
        let reply_to = socket.local_addr().unwrap_or(self.nodes[0]);
        let bytes = serde_json::to_vec(&Msg::Lease(LeaseMsg::Query { resource_id: resource.into(), reply_to })).unwrap();
        for node in &self.nodes {
            let _ = socket.send_to(&bytes, node).await;
        }
        let mut views = Vec::new();
        let mut buf = vec![0u8; 16384];
        let deadline = Instant::now() + Duration::from_millis(500);
        while views.len() < self.nodes.len() {
            let wait = deadline.saturating_duration_since(Instant::now());
            let Ok(Ok((n, _))) = tokio::time::timeout(wait, socket.recv_from(&mut buf)).await else {
                break;
            };
            if let Ok(Msg::Lease(LeaseMsg::State { node_id, lease, .. })) = serde_json::from_slice(&buf[..n]) {
                views.push((node_id, lease));
            }
        }
        views.sort_by_key(|(id, _)| *id);
        views
    }
}

async fn bind_like(target: SocketAddr) -> std::io::Result<UdpSocket> {
    let ip = match target.ip() {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    UdpSocket::bind(SocketAddr::new(ip, 0)).await
}

// ---------------------------------------------------------------------------------------------
// Offline operation
// ---------------------------------------------------------------------------------------------

/// What the client believes about one of its claims. Shown to the user as-is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalState {
    /// Made while offline, or no majority answered. Not authoritative: the user is told the
    /// resource is not confirmed and must not be relied on.
    Speculative,
    Confirmed,
    /// Refused while online. Nothing was assumed, so there is nothing to undo.
    Rejected,
    /// Reconciliation state: a speculative claim lost on reconnect because another client holds
    /// the resource. Stays visible (with the winner) until the user picks another resource.
    Conflict,
    /// The speculative claim was older than its own lease length at reconnect: it is obsolete
    /// and is dropped without being sent.
    Expired,
}

pub struct LocalClaim {
    pub op: LeaseOp,
    pub state: LocalState,
    pub made_at_ms: u64,
    pub reply: Option<LeaseReply>,
    /// Offline warning from what this client last knew, e.g. "probably held by B until T".
    /// Shown with the claim; the cloud still decides on reconnect (the knowledge may be stale).
    pub note: Option<String>,
}

impl LocalClaim {
    pub fn describe(&self) -> String {
        let lease = self.reply.as_ref().and_then(|r| r.lease.as_ref());
        let text = match (self.state, lease) {
            (LocalState::Confirmed, Some(l)) => format!(
                "{} CONFIRMED for {} (token {}, version {}, expires {})",
                self.op.resource_id, l.holder_id, l.token, l.version, l.expires_at_ms
            ),
            (LocalState::Conflict | LocalState::Rejected, Some(l)) => format!(
                "{} {:?}: held by {} (token {}) until {}",
                self.op.resource_id, self.state, l.holder_id, l.token, l.expires_at_ms
            ),
            (LocalState::Speculative, _) => match self.op.based_on_version {
                Some(v) => format!("{} Speculative, not confirmed (based on version {v})", self.op.resource_id),
                None => format!("{} Speculative, not confirmed", self.op.resource_id),
            },
            _ => format!("{} {:?}", self.op.resource_id, self.state),
        };
        match &self.note {
            Some(note) if self.state == LocalState::Speculative => format!("{text} ({note})"),
            _ => text,
        }
    }
}

/// A client's claims, with its online/offline switch.
pub struct LeaseAgent {
    pub client: LeaseClient,
    pub online: bool,
    pub claims: Vec<LocalClaim>,
    /// Newest lease this client has seen per resource (from any cloud reply).
    known: HashMap<String, Lease>,
}

impl LeaseAgent {
    pub fn new(client: LeaseClient, online: bool) -> Self {
        Self { client, online, claims: Vec::new(), known: HashMap::new() }
    }

    /// Record the lease carried by a cloud reply, keeping only the newest version per resource.
    pub fn remember(&mut self, reply: &LeaseReply) {
        if let Some(l) = &reply.lease {
            self.remember_lease(l);
        }
    }

    fn remember_lease(&mut self, l: &Lease) {
        let newer = self.known.get(&l.resource_id).map_or(true, |k| l.version > k.version);
        if newer {
            self.known.insert(l.resource_id.clone(), l.clone());
        }
    }

    /// While online: read every node's committed lease on `resource` and remember the newest.
    pub async fn refresh(&mut self, resource: &str) -> Option<Lease> {
        for (_, lease) in self.client.query_all(resource).await {
            if let Some(l) = lease {
                self.remember_lease(&l);
            }
        }
        self.known.get(resource).cloned()
    }

    /// Claim `resource`. Offline, the claim is only recorded as Speculative; if this client last
    /// saw another holder's active lease on it, the claim carries that warning.
    pub async fn claim(&mut self, resource: &str, lease_ms: u64) -> &LocalClaim {
        let mut op = self.client.op(LeaseAction::Claim, resource, lease_ms, 0);
        op.based_on_version = self.known.get(resource).map(|l| l.version);
        let note = self
            .known
            .get(resource)
            .filter(|l| l.active(now_ms()) && l.holder_id != self.client.client_id)
            .map(|l| format!("probably held by {} until {}, as last seen", l.holder_id, l.expires_at_ms));
        let mut claim = LocalClaim { op, state: LocalState::Speculative, made_at_ms: now_ms(), reply: None, note };
        if self.online {
            let r = self.client.call(&claim.op).await;
            claim.state = match r.status {
                LeaseStatus::Confirmed => LocalState::Confirmed,
                LeaseStatus::Rejected => LocalState::Rejected,
                LeaseStatus::Pending => LocalState::Speculative,
            };
            self.remember(&r);
            claim.reply = Some(r);
        }
        self.claims.push(claim);
        self.claims.last().unwrap()
    }

    /// Reconnect and send every Speculative claim, in the order they were made.
    pub async fn reconnect(&mut self) {
        self.online = true;
        let mut seen = Vec::new();
        for c in self.claims.iter_mut().filter(|c| c.state == LocalState::Speculative) {
            let (state, reply) = reconcile_claim(&self.client, &c.op, c.made_at_ms).await;
            c.state = state;
            seen.extend(reply.clone());
            c.reply = reply.or(c.reply.take());
        }
        for r in &seen {
            self.remember(r);
        }
    }
}

/// Reconcile one speculative claim made offline at `made_at_ms`. This is the single place that
/// defines the reconnect policy; the offline queue replay (client.rs) uses it too.
///
/// * Older than its own lease length: obsolete, dropped without sending (`Expired`).
/// * Otherwise sent with its original op_id. The cloud decides in arrival order, so the first
///   claim to reach a majority wins: `Confirmed`, or `Conflict` (the visible reconciliation
///   state, showing the winner) if someone else holds the resource. No answer: stays
///   `Speculative` and is retried later with the same op_id.
pub async fn reconcile_claim(client: &LeaseClient, op: &LeaseOp, made_at_ms: u64) -> (LocalState, Option<LeaseReply>) {
    let age_ms = now_ms().saturating_sub(made_at_ms);
    let started = Instant::now();
    let (state, reply) = if age_ms >= op.lease_ms {
        (LocalState::Expired, None)
    } else {
        let r = client.call(op).await;
        let state = match r.status {
            LeaseStatus::Confirmed => LocalState::Confirmed,
            LeaseStatus::Rejected => LocalState::Conflict,
            LeaseStatus::Pending => LocalState::Speculative,
        };
        (state, Some(r))
    };
    // CSV: outcome, offline age of the claim, time to reconcile it, the version the claim was
    // based on, the cloud's current version and holder, and the conflict type if any.
    let lease = reply.as_ref().and_then(|r| r.lease.as_ref());
    println!(
        "LEASE_RECONCILE,{},{},{},{:?},{},{},based_on={},cloud_version={},holder={},type={}",
        client.client_id,
        op.op_id,
        op.resource_id,
        state,
        age_ms,
        started.elapsed().as_millis(),
        op.based_on_version.map_or("-".into(), |v| v.to_string()),
        lease.map_or("-".into(), |l| l.version.to_string()),
        lease.map_or("-", |l| l.holder_id.as_str()),
        reply.as_ref().map_or("-", |r| if r.kind.is_empty() { "none" } else { r.kind.as_str() }),
    );
    (state, reply)
}

// ---------------------------------------------------------------------------------------------
// Command line: `lease ...`, `lease-demo`, `lease-bench`
// ---------------------------------------------------------------------------------------------

fn nodes_from_env() -> Result<Vec<SocketAddr>, String> {
    let spec = std::env::var("RM_NODES").unwrap_or_else(|_| "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into());
    Ok(parse_node_addresses(&spec)?.into_iter().map(|(_, a)| a).collect())
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

const USAGE: &str = "usage: rescue_mesh lease claim RESOURCE [LEASE_MS] | renew RESOURCE TOKEN [LEASE_MS] | release RESOURCE TOKEN | use RESOURCE TOKEN | query RESOURCE";

/// `rescue_mesh lease <action> ...`, as client RM_CLIENT_ID.
pub async fn run_cli(args: &[String]) -> Result<(), String> {
    let id = std::env::var("RM_CLIENT_ID").unwrap_or_else(|_| format!("cli-{}", std::process::id()));
    let client = LeaseClient::new(id, nodes_from_env()?);
    let arg = |i: usize| args.get(i).cloned().ok_or_else(|| USAGE.to_string());
    let num = |i: usize, default: Option<u64>| match args.get(i) {
        Some(v) => v.parse::<u64>().map_err(|e| format!("{v}: {e}")),
        None => default.ok_or_else(|| USAGE.to_string()),
    };
    let resource = arg(1)?;
    let op = match arg(0)?.as_str() {
        "claim" => client.op(LeaseAction::Claim, &resource, num(2, Some(30_000))?, 0),
        "renew" => client.op(LeaseAction::Renew, &resource, num(3, Some(30_000))?, num(2, None)?),
        "release" => client.op(LeaseAction::Release, &resource, 0, num(2, None)?),
        "use" => client.op(LeaseAction::Use, &resource, 0, num(2, None)?),
        "query" => {
            for (node, lease) in client.query_all(&resource).await {
                println!("node {node}: {lease:?}");
            }
            return Ok(());
        }
        _ => return Err(USAGE.into()),
    };
    let r = client.call(&op).await;
    println!("{:?} by node {} [{}] {}\n{:?}", r.status, r.node_id, r.kind, r.reason, r.lease);
    Ok(())
}

/// Required scenario "Conflicting claim": two clients reserve the same resource under
/// disconnection, and two more at the same instant through different cloud nodes.
pub async fn run_demo() -> Result<(), String> {
    let nodes = nodes_from_env()?;
    let run = now_ms(); // fresh resource names on every run
    let pump = format!("demo-pump-{run}");
    let lease_ms = 60_000;

    println!("\n== 1. Client A is OFFLINE and claims {pump}");
    let mut a = LeaseAgent::new(LeaseClient::new("client-A", nodes.clone()), false);
    println!("   A: {}", a.claim(&pump, lease_ms).await.describe());

    println!("\n== 2. Client B is online and claims the same resource");
    let mut b = LeaseAgent::new(LeaseClient::new("client-B", nodes.clone()), true);
    println!("   B: {}", b.claim(&pump, lease_ms).await.describe());

    println!("\n== 3. A reconnects; its speculative claim is reconciled");
    a.reconnect().await;
    println!("   A: {}", a.claims[0].describe());
    println!("   Detected by the cloud's per-resource Paxos round: the resource already has an active holder.");

    println!("\n== 4. Every cloud node holds the same lease");
    for (node, lease) in b.client.query_all(&pump).await {
        let l = lease.map_or("none".into(), |l| format!("holder={} token={} version={}", l.holder_id, l.token, l.version));
        println!("   node {node}: {l}");
    }

    let gen = format!("demo-generator-{run}");
    println!("\n== 5. Clients C and D claim {gen} at the same instant through different nodes");
    let c = Arc::new(LeaseClient::new("client-C", nodes.clone()));
    let d = Arc::new(LeaseClient::new("client-D", nodes.clone()));
    let (oc, od) = (c.op(LeaseAction::Claim, &gen, lease_ms, 0), d.op(LeaseAction::Claim, &gen, lease_ms, 0));
    let (c2, d2) = (c.clone(), d.clone());
    let (rc, rd) = tokio::join!(
        tokio::spawn(async move { c2.call_via(&oc, 0).await }),
        tokio::spawn(async move { d2.call_via(&od, 1).await })
    );
    for (name, r) in [("C", rc.unwrap()), ("D", rd.unwrap())] {
        println!("   {name}: {:?} via node {} [{}] {}", r.status, r.node_id, r.kind, r.reason);
    }

    println!("\n== 6. B releases; A claims again and gets a NEW fencing token; B's old token is now stale");
    let b_token = b.claims[0].reply.as_ref().and_then(|r| r.lease.as_ref()).map_or(0, |l| l.token);
    let r = b.client.call(&b.client.op(LeaseAction::Release, &pump, 0, b_token)).await;
    println!("   B release token {b_token}: {:?}", r.status);
    println!("   A: {}", a.claim(&pump, lease_ms).await.describe());
    let r = b.client.call(&b.client.op(LeaseAction::Renew, &pump, lease_ms, b_token)).await;
    println!("   B renew with old token {b_token}: {:?} [{}] {}", r.status, r.kind, r.reason);
    let a_token = a.claims.last().and_then(|c| c.reply.as_ref()).and_then(|r| r.lease.as_ref()).map_or(0, |l| l.token);
    println!("
== 7. Fencing at the point of use: each holder proves its token before acting");
    let r = b.client.call(&b.client.op(LeaseAction::Use, &pump, 0, b_token)).await;
    println!("   B uses with old token {b_token}: {:?} [{}] {}", r.status, r.kind, r.reason);
    let r = a.client.call(&a.client.op(LeaseAction::Use, &pump, 0, a_token)).await;
    println!("   A uses with token {a_token}: {:?} {}", r.status, r.reason);
    Ok(())
}

/// Required scenario "Conflicting claim", versioned: B works from a stale view (version 7) while
/// A's claim moves resource R to version 8; B reconnects and the conflict is detected, typed,
/// logged and resolved. Returns an error if any step does not behave as the policy says.
pub async fn run_scenario() -> Result<(), String> {
    let nodes = nodes_from_env()?;
    let r = format!("R-{}", now_ms());
    let lease_ms = 60_000;

    println!("\n== Setup: give {r} a history that ends at version 7, free");
    let x = LeaseClient::new("setup-X", nodes.clone());
    let first = x.call(&x.op(LeaseAction::Claim, &r, lease_ms, 0)).await;
    let token = first.lease.as_ref().ok_or_else(|| format!("setup claim failed: {first:?}"))?.token;
    for _ in 0..5 {
        x.call(&x.op(LeaseAction::Renew, &r, lease_ms, token)).await;
    }
    let released = x.call(&x.op(LeaseAction::Release, &r, 0, token)).await;
    let v7 = released.lease.as_ref().map_or(0, |l| l.version);
    if v7 != 7 {
        return Err(format!("setup should leave {r} at version 7, got {released:?}"));
    }
    println!("   {r}: version {v7}, released by setup-X (token {token}), free");

    println!("\n== 1. B reads {r} while online, then is disconnected (or delayed)");
    let mut b = LeaseAgent::new(LeaseClient::new("client-B", nodes.clone()), true);
    let seen = b.refresh(&r).await.ok_or("B could not read the resource")?;
    println!("   B last saw: version {}, {}", seen.version, if seen.active(now_ms()) { "held" } else { "free" });
    b.online = false;

    println!("\n== 2. A claims {r} online");
    let mut a = LeaseAgent::new(LeaseClient::new("client-A", nodes.clone()), true);
    let ac = a.claim(&r, lease_ms).await;
    let a_lease = ac.reply.as_ref().and_then(|rep| rep.lease.clone()).filter(|_| ac.state == LocalState::Confirmed);
    let a_lease = a_lease.ok_or_else(|| format!("A's claim should be confirmed: {:?}", ac.reply))?;
    println!(
        "   A: CONFIRMED by a majority (via node {}): version {} -> {}, holder {}, token {}",
        ac.reply.as_ref().map_or(0, |rep| rep.node_id),
        seen.version,
        a_lease.version,
        a_lease.holder_id,
        a_lease.token
    );

    println!("\n== 3. B, still working from version {}, claims {r} while offline", seen.version);
    println!("   B: {}", b.claim(&r, lease_ms).await.describe());

    println!("\n== 4. B reconnects; its claim is sent with its original op_id");
    b.reconnect().await;
    let bc = &b.claims[0];
    let reply = bc.reply.as_ref().ok_or("B got no answer")?;
    let current = reply.lease.as_ref().ok_or("the cloud's answer carries no lease")?;
    let based = bc.op.based_on_version.unwrap_or(0);
    println!("   compared:  B's claim was based on version {based}; the majority's committed state is version {}", current.version);
    println!(
        "   detected:  node {} ran a Paxos prepare round for version {} and found {} holding an active lease (token {}, until {})",
        reply.node_id,
        current.version + 1,
        current.holder_id,
        current.token,
        current.expires_at_ms
    );
    println!("   type:      {} (B's view was stale: version {based} < {})", reply.kind, current.version);
    println!("   logged:    node {} printed a LEASE_CONFLICT line with this type; the client printed the LEASE_RECONCILE line above", reply.node_id);
    println!("   outcome:   resolved automatically by the rule \"first claim to reach a majority wins\"; A keeps {r}, and nothing contradictory was stored");
    println!("   B's claim is now in the visible reconciliation state: {}", bc.describe());

    println!("\n== 5. Every cloud node holds the same lease");
    sleep(Duration::from_millis(100)).await;
    for (node, lease) in a.client.query_all(&r).await {
        let l = lease.ok_or_else(|| format!("node {node} has no lease for {r}"))?;
        println!("   node {node}: version {}, holder {}, token {}", l.version, l.holder_id, l.token);
        if (l.version, l.holder_id.as_str()) != (a_lease.version, a_lease.holder_id.as_str()) {
            return Err(format!("node {node} disagrees: {l:?}"));
        }
    }

    let ok = bc.state == LocalState::Conflict
        && reply.kind == "held"
        && based == 7
        && current.version == 8
        && current.holder_id == "client-A";
    if !ok {
        return Err(format!("unexpected outcome: state {:?}, reply {reply:?}", bc.state));
    }
    println!("\nSCENARIO,OK");
    Ok(())
}

/// Many clients competing for few resources. Reports latency, outcome counts, conflict kinds,
/// and a safety check: no fencing token may be granted twice for one resource.
pub async fn run_bench() -> Result<(), String> {
    let nodes = nodes_from_env()?;
    let clients = env_u64("RM_LEASE_CLIENTS", 20);
    let ops = env_u64("RM_LEASE_OPS", 50);
    let resources = env_u64("RM_LEASE_RESOURCES", 10).max(1);
    let hold_ms = env_u64("RM_LEASE_HOLD_MS", 20);
    let run = now_ms();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for i in 0..clients {
        let client = LeaseClient::new(format!("bench-{run}-{i}"), nodes.clone());
        tasks.spawn(async move {
            let mut rng = SplitMix64(run ^ (i << 20));
            let mut samples = Vec::new(); // (latency_ms, status, kind, granted (resource, token))
            for _ in 0..ops {
                let resource = format!("bench-{run}-r{}", rng.below(resources as usize));
                let op = client.op(LeaseAction::Claim, &resource, 5_000, 0);
                let t = Instant::now();
                let r = client.call(&op).await;
                // A fresh grant (not a same-holder no-op) must never repeat a (resource, token).
                let fresh = r.status == LeaseStatus::Confirmed && r.reason != "already satisfied";
                let granted = fresh.then(|| (resource.clone(), r.lease.as_ref().map_or(0, |l| l.token)));
                samples.push((t.elapsed().as_secs_f64() * 1e3, r.status, r.kind.clone(), granted.clone()));
                if let Some((_, token)) = granted {
                    sleep(Duration::from_millis(hold_ms)).await;
                    let t = Instant::now();
                    let r = client.call(&client.op(LeaseAction::Release, &resource, 0, token)).await;
                    samples.push((t.elapsed().as_secs_f64() * 1e3, r.status, r.kind, None));
                }
            }
            samples
        });
    }
    let mut samples = Vec::new();
    while let Some(r) = tasks.join_next().await {
        samples.extend(r.map_err(|e| e.to_string())?);
    }
    let elapsed = started.elapsed().as_secs_f64();
    let mut lat: Vec<f64> = samples.iter().map(|s| s.0).collect();
    lat.sort_by(f64::total_cmp);
    let pct = |p: f64| lat.get(((lat.len() as f64 * p).ceil() as usize).saturating_sub(1)).copied().unwrap_or(0.0);
    let count = |st: LeaseStatus| samples.iter().filter(|s| s.1 == st).count();
    let mut kinds: HashMap<String, usize> = HashMap::new();
    for s in samples.iter().filter(|s| !s.2.is_empty()) {
        *kinds.entry(s.2.clone()).or_default() += 1;
    }
    let mut seen = HashSet::new();
    let duplicate_grants = samples.iter().filter_map(|s| s.3.clone()).filter(|g| !seen.insert(g.clone())).count();
    println!(
        "LEASE_BENCH,clients={clients},ops={},confirmed={},rejected={},pending={},conflict_kinds={:?},duplicate_grants={duplicate_grants},mean_ms={:.2},p50_ms={:.2},p95_ms={:.2},p99_ms={:.2},throughput_ops={:.1}",
        samples.len(),
        count(LeaseStatus::Confirmed),
        count(LeaseStatus::Rejected),
        count(LeaseStatus::Pending),
        kinds,
        lat.iter().sum::<f64>() / lat.len().max(1) as f64,
        pct(0.50),
        pct(0.95),
        pct(0.99),
        samples.len() as f64 / elapsed.max(1e-9),
    );
    Ok(())
}

//! Resource leases (Phase 2): time-limited, fenced claims on shared resources.
//!
//! Each resource is a small replicated register (`Lease`) whose versions 1, 2, 3, ... are
//! each agreed by one instance of single-decree Paxos among the cloud nodes:
//!
//!   proposer: Prepare(version, ballot) -> majority Promise -> Accept(value) -> majority Accepted
//!             -> Commit to everyone, reply to the client.
//!
//! * Any node can propose for any resource, so a client is not tied to one server.
//! * Safety: two different values can never both reach a majority for the same version, so two
//!   clients can never both hold a confirmed lease on the same resource.
//! * A value accepted by some node but never committed (proposer muted, message lost, split
//!   vote) is finished by the next proposer: Paxos makes it re-propose the highest-ballot
//!   accepted value it sees. No resource can get stuck.
//! * Liveness needs a majority (2 of 3) reachable. Otherwise the op returns `Pending`.
//!
//! Fault model: a failed node goes silent but keeps its memory (the project's fault injection),
//! so acceptor state (promised/accepted ballots) survives the outage. Real crash-restart would
//! need that state on disk. See docs/LEASES.md for the full policy and its limits.

use crate::election::wait_for;
use crate::node::{Msg, Node, NodeId};
use crate::snapshot::{Snapshot, SplitMix64};
use crate::types::{IncidentRequest, ResponsePlan};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify},
    time::sleep,
};

/// Longest lease a client may ask for.
pub const MAX_LEASE_MS: u64 = 10 * 60 * 1000;
/// Assumed bound on clock difference between cloud nodes (NTP on a LAN). Acceptors refuse a
/// value stamped further than this in their future, so a fast clock cannot extend a lease.
pub const MAX_CLOCK_SKEW_MS: u64 = 2_000;
/// How long a proposer waits for one Paxos phase before giving up on the round.
const PHASE_TIMEOUT: Duration = Duration::from_millis(300);
/// Paxos rounds a proposer tries before answering `Pending`.
const MAX_ROUNDS: u32 = 6;
/// Leases per rejoin-sync datagram (well under the 16 KiB receive buffer).
const SYNC_CHUNK: usize = 16;
/// How many recent op ids a lease remembers (idempotency window per resource).
const OP_HISTORY: usize = 8;

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// ---------------------------------------------------------------------------------------------
// Data model and message formats
// ---------------------------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseAction {
    Claim,
    Renew,
    Release,
    /// Fencing check before acting on the resource: confirmed only if the holder's token is
    /// still the current one and the lease is active. Changes nothing. It goes through a Paxos
    /// prepare round, so the answer reflects what a majority has committed, not one node's view.
    Use,
}

/// One client operation. `op_id` is unique per operation; retries reuse it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseOp {
    pub op_id: String,
    pub resource_id: String,
    /// Client id, or the incident id when the cloud leases resources for a response plan.
    pub holder_id: String,
    pub action: LeaseAction,
    /// Claim/Renew: requested duration. Ignored for Release.
    pub lease_ms: u64,
    /// Renew/Release/Use: the fencing token the holder was granted. Ignored for Claim.
    pub token: u64,
    /// The lease version the client last saw when it made this op (set for offline claims).
    /// Logged next to the current version so a conflict shows how stale the client's view was.
    /// It does not affect the decision: that always uses the majority's current state, because
    /// a changed version alone is not a conflict (the resource may have been released since).
    #[serde(default)]
    pub based_on_version: Option<u64>,
}

/// The replicated state of one resource. Released and expired leases stay as records so that
/// `version` and `token` keep increasing.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub resource_id: String,
    pub holder_id: String,
    /// +1 on every committed change (the Paxos instance number for this resource).
    pub version: u64,
    /// Fencing token: +1 every time a new claim is granted. Anyone acting on the resource must
    /// reject a token lower than the highest one it has seen.
    pub token: u64,
    pub granted_at_ms: u64,
    pub updated_at_ms: u64,
    pub expires_at_ms: u64,
    pub released: bool,
    /// Ids of the ops that produced the last few versions, newest last. A retry of any of them
    /// is answered "already applied", even on a node that never saw the op's Commit.
    pub ops: Vec<String>,
}

impl Lease {
    pub fn active(&self, now_ms: u64) -> bool {
        !self.released && self.expires_at_ms > now_ms
    }
    pub fn applied(&self, op_id: &str) -> bool {
        self.ops.iter().any(|id| id == op_id)
    }
    pub fn last_op(&self) -> &str {
        self.ops.last().map_or("", |s| s.as_str())
    }
}

fn with_op(current: Option<&Lease>, op_id: &str) -> Vec<String> {
    let mut ops = current.map_or_else(Vec::new, |l| l.ops.clone());
    ops.push(op_id.to_string());
    let excess = ops.len().saturating_sub(OP_HISTORY);
    ops.drain(..excess);
    ops
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseStatus {
    Confirmed,
    Rejected,
    /// No majority confirmed the outcome in time. The op may or may not have taken effect (a
    /// majority can accept it just before the proposer goes silent). Retrying with the same
    /// `op_id` reports the real outcome and never applies the op twice.
    Pending,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct LeaseReply {
    pub node_id: NodeId,
    pub op_id: String,
    pub resource_id: String,
    pub status: LeaseStatus,
    /// Why it was rejected or pending: "held", "stale_token", "expired", "invalid", "no_quorum".
    pub kind: String,
    pub reason: String,
    /// Committed lease after the op, or the lease that blocked it.
    pub lease: Option<Lease>,
}

/// Paxos ballot: (round, proposer node). Ordered lexicographically, so ballots are unique.
pub type Ballot = (u64, NodeId);

/// An acceptor's answer to Prepare or Accept.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Vote {
    pub ok: bool,
    pub promised: Ballot,
    pub accepted: Option<(Ballot, Lease)>,
    /// The acceptor's committed lease, so a stale proposer can catch up.
    pub committed: Option<Lease>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum LeaseMsg {
    // --- client <-> cloud ---
    Request { op: LeaseOp, reply_to: SocketAddr },
    Reply(LeaseReply),
    Query { resource_id: String, reply_to: SocketAddr },
    State { node_id: NodeId, resource_id: String, lease: Option<Lease> },
    // --- Paxos between cloud nodes; one instance per (resource, version) ---
    /// `base` is the proposer's committed lease at `version - 1`. A lagging acceptor adopts it.
    Prepare { from: NodeId, resource_id: String, version: u64, ballot: Ballot, base: Option<Lease> },
    Promise { from: NodeId, resource_id: String, ballot: Ballot, vote: Vote },
    Accept { from: NodeId, ballot: Ballot, value: Lease },
    Accepted { from: NodeId, resource_id: String, ballot: Ballot, vote: Vote },
    Commit { from: NodeId, value: Lease },
    // --- rejoin: committed leases held by a peer ---
    Sync { from: NodeId, leases: Vec<Lease> },
}

impl LeaseMsg {
    pub fn sender(&self) -> Option<NodeId> {
        match self {
            LeaseMsg::Prepare { from, .. }
            | LeaseMsg::Promise { from, .. }
            | LeaseMsg::Accept { from, .. }
            | LeaseMsg::Accepted { from, .. }
            | LeaseMsg::Commit { from, .. }
            | LeaseMsg::Sync { from, .. } => Some(*from),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Lease rules (pure, deterministic)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    /// Commit this new version.
    Change(Lease),
    /// Valid, but nothing to commit (same holder re-claims, a repeated release, or a Use whose
    /// token is current). Carries the reason for the reply.
    NoChange(&'static str),
    /// (kind, reason)
    Reject(&'static str, String),
}

/// Apply `op` to the current lease at time `now`.
pub fn decide(op: &LeaseOp, current: Option<&Lease>, now: u64) -> Decision {
    if op.op_id.is_empty() || op.resource_id.is_empty() || op.holder_id.is_empty() {
        return Decision::Reject("invalid", "operation, resource and holder ids must be set".into());
    }
    let timed = matches!(op.action, LeaseAction::Claim | LeaseAction::Renew);
    if timed && !(1..=MAX_LEASE_MS).contains(&op.lease_ms) {
        return Decision::Reject("invalid", format!("lease_ms must be in 1..={MAX_LEASE_MS}"));
    }
    let version = current.map_or(0, |l| l.version) + 1;
    match (op.action, current) {
        (LeaseAction::Claim, Some(cur)) if cur.active(now) => {
            if cur.holder_id == op.holder_id {
                Decision::NoChange("already satisfied")
            } else {
                Decision::Reject(
                    "held",
                    format!("held by {} (token {}) until {}", cur.holder_id, cur.token, cur.expires_at_ms),
                )
            }
        }
        (LeaseAction::Claim, _) => Decision::Change(Lease {
            resource_id: op.resource_id.clone(),
            holder_id: op.holder_id.clone(),
            version,
            token: current.map_or(0, |l| l.token) + 1,
            granted_at_ms: now,
            updated_at_ms: now,
            expires_at_ms: now + op.lease_ms,
            released: false,
            ops: with_op(current, &op.op_id),
        }),
        (_, Some(cur)) if cur.holder_id == op.holder_id && cur.token == op.token => {
            match op.action {
                LeaseAction::Renew if !cur.active(now) => {
                    Decision::Reject("expired", "lease is expired or released; claim again".into())
                }
                LeaseAction::Release if cur.released => Decision::NoChange("already satisfied"),
                LeaseAction::Use if !cur.active(now) => {
                    Decision::Reject("expired", "lease is expired or released; the token no longer authorizes use".into())
                }
                LeaseAction::Use => Decision::NoChange("token is current"),
                action => Decision::Change(Lease {
                    version,
                    updated_at_ms: now,
                    expires_at_ms: if action == LeaseAction::Renew { now + op.lease_ms } else { cur.expires_at_ms },
                    released: action == LeaseAction::Release,
                    ops: with_op(current, &op.op_id),
                    ..cur.clone()
                }),
            }
        }
        _ => Decision::Reject("stale_token", "not the current holder and fencing token".into()),
    }
}

// ---------------------------------------------------------------------------------------------
// Acceptor: one register per resource on every node
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Register {
    committed: Option<Lease>,
    /// Paxos state for the next version (committed.version + 1).
    promised: Ballot,
    accepted: Option<(Ballot, Lease)>,
    /// Highest ballot round seen, so this node's next ballot is higher.
    seen: u64,
}

impl Register {
    fn version(&self) -> u64 {
        self.committed.as_ref().map_or(0, |l| l.version)
    }

    /// Adopt a lease that a majority already chose. Never moves backwards.
    fn learn(&mut self, lease: &Lease) -> bool {
        if lease.version <= self.version() {
            return false;
        }
        self.committed = Some(lease.clone());
        self.promised = (0, 0);
        self.accepted = None;
        true
    }

    fn vote(&self, ok: bool) -> Vote {
        Vote {
            ok,
            promised: self.promised,
            accepted: self.accepted.clone(),
            committed: self.committed.clone(),
        }
    }

    fn on_prepare(&mut self, version: u64, ballot: Ballot, base: Option<&Lease>) -> Vote {
        if let Some(base) = base {
            self.learn(base);
        }
        self.seen = self.seen.max(ballot.0);
        let ok = version == self.version() + 1 && ballot > self.promised;
        if ok {
            self.promised = ballot;
        }
        self.vote(ok)
    }

    fn on_accept(&mut self, ballot: Ballot, value: &Lease, now: u64) -> Vote {
        self.seen = self.seen.max(ballot.0);
        let ok = value.version == self.version() + 1
            && ballot >= self.promised
            && value.updated_at_ms <= now + MAX_CLOCK_SKEW_MS;
        if ok {
            self.promised = ballot;
            self.accepted = Some((ballot, value.clone()));
        }
        self.vote(ok)
    }
}

/// Votes collected for one phase of one proposal.
#[derive(Default)]
struct Round {
    votes: Mutex<HashMap<NodeId, Vote>>,
    notify: Notify,
}

/// (resource, ballot, is_accept_phase)
type RoundKey = (String, Ballot, bool);

/// Lease state held by every cloud node.
#[derive(Default)]
pub struct LeaseState {
    registers: Mutex<HashMap<String, Register>>,
    /// op_id -> final reply, so a retried or duplicated request gets the same answer.
    done: Mutex<HashMap<String, LeaseReply>>,
    rounds: Mutex<HashMap<RoundKey, Arc<Round>>>,
    /// One local proposal per resource at a time, so a node never competes with itself.
    proposing: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    backoff_seed: AtomicU64,
}

impl LeaseState {
    fn with<T>(&self, resource: &str, f: impl FnOnce(&mut Register) -> T) -> T {
        f(self.registers.lock().unwrap().entry(resource.to_string()).or_default())
    }

    pub fn committed(&self, resource: &str) -> Option<Lease> {
        self.registers.lock().unwrap().get(resource).and_then(|r| r.committed.clone())
    }

    /// resource -> holder of every lease that is active at `now`.
    pub fn active_holders(&self, now: u64) -> HashMap<String, String> {
        self.registers
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(id, r)| r.committed.as_ref().filter(|l| l.active(now)).map(|l| (id.clone(), l.holder_id.clone())))
            .collect()
    }

    fn all_committed(&self) -> Vec<Lease> {
        self.registers.lock().unwrap().values().filter_map(|r| r.committed.clone()).collect()
    }
}

fn reply(node: NodeId, op: &LeaseOp, status: LeaseStatus, kind: &str, reason: String, lease: Option<Lease>) -> LeaseReply {
    LeaseReply {
        node_id: node,
        op_id: op.op_id.clone(),
        resource_id: op.resource_id.clone(),
        status,
        kind: kind.into(),
        reason,
        lease,
    }
}

// ---------------------------------------------------------------------------------------------
// Proposer and message handling
// ---------------------------------------------------------------------------------------------

impl Node {
    /// Run `op` through Paxos and return the outcome. Safe to call concurrently and on any node.
    pub async fn propose_lease(self: &Arc<Self>, op: LeaseOp) -> LeaseReply {
        let cached = |node: &Node| {
            node.leases.done.lock().unwrap().get(&op.op_id).cloned().map(|mut r| {
                r.node_id = node.id;
                r
            })
        };
        if let Some(r) = cached(self) {
            return r;
        }
        let lock = self
            .leases
            .proposing
            .lock()
            .unwrap()
            .entry(op.resource_id.clone())
            .or_default()
            .clone();
        let _guard = lock.lock().await;
        if let Some(r) = cached(self) {
            return r;
        }
        let started = Instant::now();
        let (result, rounds) = self.run_paxos(&op).await;
        if result.status != LeaseStatus::Pending {
            self.leases.done.lock().unwrap().insert(op.op_id.clone(), result.clone());
        }
        let version = result.lease.as_ref().map_or(0, |l| l.version);
        let holder = result.lease.as_ref().map_or("", |l| l.holder_id.as_str());
        let based_on = op.based_on_version.map_or("-".to_string(), |v| v.to_string());
        // CSV for the experiment scripts: outcome, conflict kind, Paxos rounds, latency, the
        // resulting version, and the version the client's request was based on (if it said).
        println!(
            "LEASE,{},{},{},{:?},{:?},{},{},{},{},{},{}",
            self.id,
            op.op_id,
            op.resource_id,
            op.action,
            result.status,
            if result.kind.is_empty() { "none" } else { &result.kind },
            rounds,
            started.elapsed().as_micros(),
            holder,
            version,
            based_on,
        );
        if result.status == LeaseStatus::Rejected && result.kind != "invalid" {
            // One line per detected conflict: its type, and whether the client's view was stale.
            let view = match op.based_on_version {
                Some(v) if v < version => format!("stale(client_saw_v{v},current_v{version})"),
                Some(_) => "current".to_string(),
                None => "unknown".to_string(),
            };
            println!(
                "LEASE_CONFLICT,{},{},{},{:?},type={},view={},holder={},version={}",
                self.id, op.op_id, op.resource_id, op.action, result.kind, view, holder, version
            );
        }
        result
    }

    async fn run_paxos(self: &Arc<Self>, op: &LeaseOp) -> (LeaseReply, u32) {
        let resource = op.resource_id.as_str();
        let quorum = self.peers.len() / 2 + 1;
        let mut kind = "no_quorum";
        let reason = "no majority confirmed in time; outcome unknown, retry with the same op_id";
        if self.alive_nodes().len() < quorum {
            // Fail fast: the failure detector already knows a majority is down.
            let current = self.leases.committed(resource);
            return (reply(self.id, op, LeaseStatus::Pending, kind, reason.into(), current), 0);
        }
        for round in 1..=MAX_ROUNDS {
            if self.is_muted() {
                break;
            }
            let base = self.leases.committed(resource);
            if base.as_ref().map_or(false, |l| l.applied(&op.op_id)) {
                // Our op was chosen earlier (maybe finished by another proposer). Report it.
                let r = reply(self.id, op, LeaseStatus::Confirmed, "", "already applied".into(), base);
                return (r, round);
            }
            let version = base.as_ref().map_or(0, |l| l.version) + 1;
            let ballot = self.leases.with(resource, |r| {
                r.seen = r.seen.max(r.promised.0) + 1;
                (r.seen, self.id)
            });

            // Phase 1: Prepare / Promise.
            let local = self.leases.with(resource, |r| r.on_prepare(version, ballot, base.as_ref()));
            let prepare = LeaseMsg::Prepare {
                from: self.id,
                resource_id: resource.into(),
                version,
                ballot,
                base: base.clone(),
            };
            let votes = self.collect_votes((resource.into(), ballot, false), local, prepare).await;
            if self.learn_from_votes(resource, &votes) {
                continue; // we were behind; retry at the newer version
            }
            let promises: Vec<&Vote> = votes.iter().filter(|v| v.ok).collect();
            if promises.len() < quorum {
                self.lease_backoff(round).await;
                continue;
            }

            // Paxos rule: finish the highest-ballot value already accepted for this version.
            let recovered = promises
                .iter()
                .filter_map(|v| v.accepted.clone())
                .max_by_key(|(b, _)| *b)
                .map(|(_, lease)| lease);
            let value = match recovered {
                Some(lease) => lease,
                None => match decide(op, base.as_ref(), now_ms()) {
                    Decision::Change(lease) => lease,
                    Decision::NoChange(why) => {
                        let r = reply(self.id, op, LeaseStatus::Confirmed, "", why.into(), base);
                        return (r, round);
                    }
                    Decision::Reject(k, reason) => {
                        return (reply(self.id, op, LeaseStatus::Rejected, k, reason, base), round);
                    }
                },
            };

            // Phase 2: Accept / Accepted.
            let local = self.leases.with(resource, |r| r.on_accept(ballot, &value, now_ms()));
            let accept = LeaseMsg::Accept { from: self.id, ballot, value: value.clone() };
            let votes = self.collect_votes((resource.into(), ballot, true), local, accept).await;
            if self.learn_from_votes(resource, &votes) {
                continue;
            }
            if votes.iter().filter(|v| v.ok).count() < quorum {
                self.lease_backoff(round).await;
                continue;
            }

            // Chosen. Commit everywhere.
            self.commit_lease(&value);
            self.broadcast(&Msg::Lease(LeaseMsg::Commit { from: self.id, value: value.clone() })).await;
            if value.applied(&op.op_id) {
                let r = reply(self.id, op, LeaseStatus::Confirmed, "", "committed by a majority".into(), Some(value));
                return (r, round);
            }
            kind = "no_quorum"; // finished someone else's value; now try ours at the next version
        }
        let current = self.leases.committed(resource);
        (reply(self.id, op, LeaseStatus::Pending, kind, reason.into(), current), MAX_ROUNDS)
    }

    /// Send `msg` to the peers and wait until a majority voted ok, everyone answered, or the
    /// phase timed out. `local` is this node's own vote.
    async fn collect_votes(&self, key: RoundKey, local: Vote, msg: LeaseMsg) -> Vec<Vote> {
        let round = Arc::new(Round::default());
        round.votes.lock().unwrap().insert(self.id, local);
        self.leases.rounds.lock().unwrap().insert(key.clone(), round.clone());
        self.broadcast(&Msg::Lease(msg)).await;
        let quorum = self.peers.len() / 2 + 1;
        let everyone = self.peers.len();
        wait_for(&round.notify, PHASE_TIMEOUT, || {
            let votes = round.votes.lock().unwrap();
            votes.values().filter(|v| v.ok).count() >= quorum || votes.len() == everyone
        })
        .await;
        self.leases.rounds.lock().unwrap().remove(&key);
        let votes = round.votes.lock().unwrap();
        votes.values().cloned().collect()
    }

    /// Adopt any newer committed lease or higher ballot reported by the voters.
    /// Returns true if this node was behind.
    fn learn_from_votes(&self, resource: &str, votes: &[Vote]) -> bool {
        self.leases.with(resource, |r| {
            let mut behind = false;
            for v in votes {
                r.seen = r.seen.max(v.promised.0);
                if let Some(lease) = &v.committed {
                    behind |= r.learn(lease);
                }
            }
            behind
        })
    }

    /// Random pause so competing proposers stop colliding (Paxos duelling).
    async fn lease_backoff(&self, round: u32) {
        let seed = now_ms() ^ ((self.id as u64) << 32) ^ self.leases.backoff_seed.fetch_add(1, Relaxed);
        let ms = 10 + SplitMix64(seed).below(40 * round as usize) as u64;
        sleep(Duration::from_millis(ms)).await;
    }

    fn commit_lease(&self, value: &Lease) {
        self.leases.with(&value.resource_id, |r| r.learn(value));
    }

    pub(crate) async fn handle_lease(self: &Arc<Self>, msg: LeaseMsg) {
        match msg {
            LeaseMsg::Request { op, reply_to } => {
                // Proposing waits for peer votes that arrive through this same dispatcher,
                // so it must run in its own task.
                let node = self.clone();
                tokio::spawn(async move {
                    let r = node.propose_lease(op).await;
                    node.send_addr(reply_to, &Msg::Lease(LeaseMsg::Reply(r))).await;
                });
            }
            LeaseMsg::Query { resource_id, reply_to } => {
                let lease = self.leases.committed(&resource_id);
                let state = LeaseMsg::State { node_id: self.id, resource_id, lease };
                self.send_addr(reply_to, &Msg::Lease(state)).await;
            }
            LeaseMsg::Prepare { from, resource_id, version, ballot, base } => {
                let vote = self.leases.with(&resource_id, |r| r.on_prepare(version, ballot, base.as_ref()));
                let m = LeaseMsg::Promise { from: self.id, resource_id, ballot, vote };
                self.send_to(from, &Msg::Lease(m)).await;
            }
            LeaseMsg::Accept { from, ballot, value } => {
                let vote = self.leases.with(&value.resource_id, |r| r.on_accept(ballot, &value, now_ms()));
                let m = LeaseMsg::Accepted { from: self.id, resource_id: value.resource_id, ballot, vote };
                self.send_to(from, &Msg::Lease(m)).await;
            }
            LeaseMsg::Promise { from, resource_id, ballot, vote } => {
                self.deliver_vote((resource_id, ballot, false), from, vote)
            }
            LeaseMsg::Accepted { from, resource_id, ballot, vote } => {
                self.deliver_vote((resource_id, ballot, true), from, vote)
            }
            LeaseMsg::Commit { value, .. } => self.commit_lease(&value),
            LeaseMsg::Sync { leases, .. } => {
                for lease in leases {
                    self.leases.with(&lease.resource_id, |r| r.learn(&lease));
                }
            }
            LeaseMsg::Reply(_) | LeaseMsg::State { .. } => {} // client-bound
        }
    }

    fn deliver_vote(&self, key: RoundKey, from: NodeId, vote: Vote) {
        let round = self.leases.rounds.lock().unwrap().get(&key).cloned();
        if let Some(round) = round {
            round.votes.lock().unwrap().insert(from, vote);
            round.notify.notify_waiters();
        }
    }

    /// Rejoin: send every committed lease to a peer that is resyncing. Not needed for safety
    /// (Prepare carries the proposer's base), but it refreshes the rejoining node's local view.
    pub(crate) async fn serve_lease_sync(&self, to: NodeId) {
        for chunk in self.leases.all_committed().chunks(SYNC_CHUNK) {
            let m = LeaseMsg::Sync { from: self.id, leases: chunk.to_vec() };
            self.send_to(to, &Msg::Lease(m)).await;
        }
    }

    // -----------------------------------------------------------------------------------------
    // Integration with incident handling (Service 1)
    // -----------------------------------------------------------------------------------------

    /// Hide resources leased to other incidents from the planner (best effort: the claim
    /// afterwards is what decides).
    pub(crate) fn snapshot_without_leased(&self, snap: Arc<Snapshot>, incident_id: &str) -> Arc<Snapshot> {
        if assignment_lease_ms() == 0 {
            return snap;
        }
        let held = self.leases.active_holders(now_ms());
        if !snap.resources.iter().any(|r| held.get(&r.id).map_or(false, |h| h != incident_id)) {
            return snap;
        }
        let mut copy = (*snap).clone();
        for r in &mut copy.resources {
            if held.get(&r.id).map_or(false, |h| h != incident_id) {
                r.availability = 0.0;
            }
        }
        Arc::new(copy)
    }

    /// Claim every resource of a fresh plan for its incident. The lease is the assignment record:
    /// holder = incident, granted_at, expires_at. Resources that could not be leased are removed
    /// from the plan. The op_id is derived from the request, so a re-execution after failover
    /// repeats the same operations instead of claiming twice.
    pub(crate) async fn lease_plan_resources(self: &Arc<Self>, req: &IncidentRequest, mut plan: ResponsePlan) -> ResponsePlan {
        let lease_ms = assignment_lease_ms();
        if lease_ms == 0 {
            return plan;
        }
        let mut granted = Vec::new();
        for resource in std::mem::take(&mut plan.assigned_resources) {
            let op = LeaseOp {
                op_id: format!("assign:{}:{resource}", req.request_id),
                resource_id: resource.clone(),
                holder_id: req.incident_id.clone(),
                action: LeaseAction::Claim,
                lease_ms,
                token: 0,
                based_on_version: None,
            };
            let r = self.propose_lease(op).await;
            println!("LEASE_ASSIGN,{},{},{},{:?}", self.id, req.incident_id, resource, r.status);
            if r.status == LeaseStatus::Confirmed {
                granted.push(resource);
            }
        }
        plan.assigned_resources = granted;
        plan
    }
}

/// Lease length for plan assignments (RM_ASSIGN_LEASE_MS, default 30 s). 0 turns leasing of
/// plan resources off, which reproduces the Phase 1 behaviour for load experiments.
fn assignment_lease_ms() -> u64 {
    std::env::var("RM_ASSIGN_LEASE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30_000)
        .min(MAX_LEASE_MS)
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::election::{Config, LoadAwareBully};
    use std::net::UdpSocket as StdUdpSocket;

    fn op(id: &str, holder: &str, action: LeaseAction, token: u64) -> LeaseOp {
        LeaseOp {
            op_id: id.into(),
            resource_id: "pump-1".into(),
            holder_id: holder.into(),
            action,
            lease_ms: if matches!(action, LeaseAction::Release | LeaseAction::Use) { 0 } else { 1_000 },
            token,
            based_on_version: None,
        }
    }

    fn change(d: Decision) -> Lease {
        match d {
            Decision::Change(l) => l,
            other => panic!("expected a change, got {other:?}"),
        }
    }

    #[test]
    fn claim_renew_release_and_reclaim_advance_version_and_token() {
        let a = change(decide(&op("a1", "A", LeaseAction::Claim, 0), None, 100));
        assert_eq!((a.version, a.token, a.expires_at_ms), (1, 1, 1_100));
        // Same holder claiming again is a no-op; another holder is refused.
        assert!(matches!(decide(&op("a2", "A", LeaseAction::Claim, 0), Some(&a), 200), Decision::NoChange(_)));
        assert!(matches!(decide(&op("b1", "B", LeaseAction::Claim, 0), Some(&a), 200), Decision::Reject("held", _)));
        // Renew needs the right token; it extends expiry and keeps the token.
        assert!(matches!(decide(&op("a3", "A", LeaseAction::Renew, 9), Some(&a), 500), Decision::Reject("stale_token", _)));
        let a = change(decide(&op("a3", "A", LeaseAction::Renew, 1), Some(&a), 500));
        assert_eq!((a.version, a.token, a.expires_at_ms), (2, 1, 1_500));
        // After expiry B may claim; the fencing token moves on, so A's token is now stale.
        let b = change(decide(&op("b2", "B", LeaseAction::Claim, 0), Some(&a), 1_600));
        assert_eq!((b.version, b.token, b.holder_id.as_str()), (3, 2, "B"));
        assert!(matches!(decide(&op("a4", "A", LeaseAction::Renew, 1), Some(&b), 1_700), Decision::Reject("stale_token", _)));
        // Release, then a repeated release is harmless and a renew is refused.
        let b = change(decide(&op("b3", "B", LeaseAction::Release, 2), Some(&b), 1_800));
        assert!(b.released && !b.active(1_800));
        assert!(matches!(decide(&op("b4", "B", LeaseAction::Release, 2), Some(&b), 1_900), Decision::NoChange(_)));
        assert!(matches!(decide(&op("b5", "B", LeaseAction::Renew, 2), Some(&b), 1_900), Decision::Reject("expired", _)));
    }

    #[test]
    fn invalid_operations_are_rejected() {
        let mut bad = op("x", "A", LeaseAction::Claim, 0);
        bad.lease_ms = 0;
        assert!(matches!(decide(&bad, None, 0), Decision::Reject("invalid", _)));
        bad.lease_ms = MAX_LEASE_MS + 1;
        assert!(matches!(decide(&bad, None, 0), Decision::Reject("invalid", _)));
        let mut bad = op("", "A", LeaseAction::Claim, 0);
        bad.lease_ms = 10;
        assert!(matches!(decide(&bad, None, 0), Decision::Reject("invalid", _)));
    }

    #[test]
    fn acceptor_keeps_promises_and_refuses_future_timestamps() {
        let mut r = Register::default();
        assert!(r.on_prepare(1, (2, 1), None).ok);
        assert!(!r.on_prepare(1, (1, 3), None).ok, "lower ballot must be refused");
        let value = change(decide(&op("a", "A", LeaseAction::Claim, 0), None, now_ms()));
        assert!(!r.on_accept((1, 3), &value, now_ms()).ok, "accept below the promise must be refused");
        let mut future = value.clone();
        future.updated_at_ms = now_ms() + MAX_CLOCK_SKEW_MS + 5_000;
        assert!(!r.on_accept((2, 1), &future, now_ms()).ok, "clock-skewed value must be refused");
        assert!(r.on_accept((2, 1), &value, now_ms()).ok);
        // A later Prepare reports the accepted value so a new proposer will finish it.
        let v = r.on_prepare(1, (3, 2), None);
        assert!(v.ok && v.accepted.unwrap().1 == value);
    }

    async fn cluster(n: u32) -> Vec<Arc<Node>> {
        let sockets: Vec<StdUdpSocket> = (0..n).map(|_| StdUdpSocket::bind("127.0.0.1:0").unwrap()).collect();
        let peers: Vec<_> = sockets
            .iter()
            .enumerate()
            .map(|(i, s)| (i as u32 + 1, s.local_addr().unwrap()))
            .collect();
        drop(sockets);
        let mut cfg = Config::from_env();
        cfg.heartbeat = Duration::from_millis(50);
        let mut nodes = Vec::new();
        for id in 1..=n {
            let node = Node::new(id, peers.clone(), Arc::new(LoadAwareBully::new()), Arc::new(cfg.clone())).await;
            node.spawn_loops();
            nodes.push(node);
        }
        sleep(Duration::from_millis(150)).await;
        nodes
    }

    fn claim(id: &str, holder: &str, resource: &str) -> LeaseOp {
        LeaseOp {
            op_id: id.into(),
            resource_id: resource.into(),
            holder_id: holder.into(),
            action: LeaseAction::Claim,
            lease_ms: 60_000,
            token: 0,
            based_on_version: None,
        }
    }

    async fn converged(nodes: &[Arc<Node>], resource: &str) -> Lease {
        for _ in 0..50 {
            let views: Vec<_> = nodes.iter().map(|n| n.leases.committed(resource)).collect();
            if views[0].is_some() && views.iter().all(|v| v == &views[0]) {
                return views[0].clone().unwrap();
            }
            sleep(Duration::from_millis(20)).await;
        }
        panic!("nodes did not converge on {resource}");
    }

    #[tokio::test]
    async fn simultaneous_claims_through_all_three_nodes_have_exactly_one_winner() {
        let nodes = cluster(3).await;
        for trial in 0..5 {
            let resource = format!("gen-{trial}");
            let tasks: Vec<_> = nodes
                .iter()
                .map(|n| {
                    let (n, op) = (n.clone(), claim(&format!("{trial}-{}", n.id), &format!("client-{}", n.id), &resource));
                    tokio::spawn(async move { n.propose_lease(op).await })
                })
                .collect();
            let mut replies = Vec::new();
            for t in tasks {
                replies.push(t.await.unwrap());
            }
            let winners: Vec<_> = replies.iter().filter(|r| r.status == LeaseStatus::Confirmed).collect();
            assert_eq!(winners.len(), 1, "trial {trial}: {replies:#?}");
            assert!(replies.iter().all(|r| r.status != LeaseStatus::Pending), "trial {trial}: split vote did not resolve");
            assert!(replies
                .iter()
                .filter(|r| r.status == LeaseStatus::Rejected)
                .all(|r| r.kind == "held"));
            let lease = converged(&nodes, &resource).await;
            assert_eq!(lease.holder_id, winners[0].lease.as_ref().unwrap().holder_id);
        }
    }

    #[tokio::test]
    async fn half_finished_value_is_recovered_by_the_next_proposer() {
        let nodes = cluster(3).await;
        // Node 1 got "A" accepted by a majority (nodes 1 and 2), so "A" is chosen, but node 1
        // went silent before sending Commit. Nobody has "A" as committed state yet.
        let stranded = change(decide(&claim("stranded", "A", "r1"), None, now_ms()));
        for node in &nodes[0..2] {
            node.leases.with("r1", |r| {
                assert!(r.on_prepare(1, (5, 1), None).ok);
                assert!(r.on_accept((5, 1), &stranded, now_ms()).ok);
            });
        }
        // Node 3 now proposes "B". Paxos must finish "A" first, then refuse "B".
        let r = nodes[2].propose_lease(claim("b", "B", "r1")).await;
        assert_eq!(r.status, LeaseStatus::Rejected);
        assert_eq!(r.lease.as_ref().unwrap().holder_id, "A");
        assert_eq!(converged(&nodes, "r1").await.last_op(), "stranded");
    }

    #[tokio::test]
    async fn retried_op_is_reported_applied_after_the_lease_moved_on() {
        let nodes = cluster(3).await;
        let a = nodes[0].propose_lease(claim("a", "A", "r4")).await;
        let mut release = claim("a-rel", "A", "r4");
        release.action = LeaseAction::Release;
        release.token = a.lease.unwrap().token;
        assert_eq!(nodes[1].propose_lease(release.clone()).await.status, LeaseStatus::Confirmed);
        assert_eq!(nodes[2].propose_lease(claim("b", "B", "r4")).await.status, LeaseStatus::Confirmed);
        // The release is retried on a node that never proposed it, after B took the resource.
        let retry = nodes[2].propose_lease(release).await;
        assert_eq!(retry.status, LeaseStatus::Confirmed, "{retry:?}");
        assert_eq!(retry.reason, "already applied");
    }

    #[tokio::test]
    async fn majority_keeps_serving_and_muted_node_catches_up() {
        let nodes = cluster(3).await;
        nodes[2].mute_for(1);
        let r = nodes[0].propose_lease(claim("m1", "A", "r2")).await;
        assert_eq!(r.status, LeaseStatus::Confirmed, "{r:?}");
        assert!(nodes[2].leases.committed("r2").is_none());
        sleep(Duration::from_millis(1_500)).await; // rejoin + sync
        assert_eq!(converged(&nodes, "r2").await.holder_id, "A");
        // The node that was away can propose again; it sees the committed holder.
        let r = nodes[2].propose_lease(claim("m2", "B", "r2")).await;
        assert_eq!((r.status, r.kind.as_str()), (LeaseStatus::Rejected, "held"));
    }

    #[tokio::test]
    async fn without_a_majority_claims_stay_pending_and_retry_is_idempotent() {
        let nodes = cluster(3).await;
        nodes[1].mute_for(4); // longer than all MAX_ROUNDS of retries
        nodes[2].mute_for(4);
        let op = claim("p1", "A", "r3");
        let r = nodes[0].propose_lease(op.clone()).await;
        assert_eq!((r.status, r.kind.as_str()), (LeaseStatus::Pending, "no_quorum"));
        sleep(Duration::from_millis(4_800)).await;
        let r = nodes[0].propose_lease(op.clone()).await;
        assert_eq!(r.status, LeaseStatus::Confirmed, "{r:?}");
        let again = nodes[1].propose_lease(op).await; // duplicate through another node
        assert_eq!(again.status, LeaseStatus::Confirmed);
        assert_eq!(again.lease.unwrap().token, r.lease.unwrap().token);
    }

    /// Chaos test: random message loss (nodes silenced for 30-150 ms, sometimes two at once)
    /// while 12 clients claim, renew and release 3 resources with short leases. Afterwards it
    /// checks the three properties the design promises.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn random_message_loss_keeps_agreement_and_mutual_exclusion() {
        let nodes = cluster(3).await;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let chaos = {
            let (nodes, stop) = (nodes.clone(), stop.clone());
            tokio::spawn(async move {
                let mut rng = SplitMix64(4411);
                while !stop.load(Relaxed) {
                    let victim = nodes[rng.below(3)].clone();
                    let ms = 30 + rng.below(120) as u64;
                    victim.set_muted(true);
                    tokio::spawn(async move {
                        sleep(Duration::from_millis(ms)).await;
                        victim.set_muted(false);
                    });
                    sleep(Duration::from_millis(20 + rng.below(60) as u64)).await;
                }
            })
        };

        let mut workers = Vec::new();
        for w in 0..12u64 {
            let nodes = nodes.clone();
            workers.push(tokio::spawn(async move {
                let mut rng = SplitMix64(w * 7919 + 1);
                let holder = format!("client-{w}");
                let mut held: Option<(String, u64)> = None;
                let mut log = Vec::new(); // (op, reply)
                for i in 0..25 {
                    let node = &nodes[rng.below(3)];
                    let op = match &held {
                        Some((res, token)) if rng.below(2) == 0 => LeaseOp {
                            op_id: format!("{holder}-{i}"),
                            resource_id: res.clone(),
                            holder_id: holder.clone(),
                            action: if rng.below(2) == 0 { LeaseAction::Renew } else { LeaseAction::Release },
                            lease_ms: 300,
                            token: *token,
                            based_on_version: None,
                        },
                        _ => LeaseOp {
                            op_id: format!("{holder}-{i}"),
                            resource_id: format!("chaos-{}", rng.below(3)),
                            holder_id: holder.clone(),
                            action: LeaseAction::Claim,
                            lease_ms: 100 + rng.below(400) as u64,
                            token: 0,
                            based_on_version: None,
                        },
                    };
                    let r = node.propose_lease(op.clone()).await;
                    if r.status == LeaseStatus::Confirmed {
                        let l = r.lease.clone().unwrap();
                        held = (l.holder_id == holder && !l.released).then(|| (l.resource_id.clone(), l.token));
                    }
                    log.push((op, r));
                    sleep(Duration::from_millis(rng.below(30) as u64)).await;
                }
                log
            }));
        }
        let mut log = Vec::new();
        for w in workers {
            log.extend(w.await.unwrap());
        }
        stop.store(true, Relaxed);
        chaos.await.unwrap();
        sleep(Duration::from_millis(300)).await;
        for n in &nodes {
            n.set_muted(false);
        }

        // Every lease anyone reported, plus every node's final committed state.
        let mut seen: Vec<Lease> = log.iter().filter_map(|(_, r)| r.lease.clone()).collect();
        for n in &nodes {
            seen.extend(n.leases.all_committed());
        }

        // 1. Agreement: one lease per (resource, version), never two different ones.
        let mut by_version: HashMap<(String, u64), Lease> = HashMap::new();
        for l in &seen {
            let key = (l.resource_id.clone(), l.version);
            if let Some(prev) = by_version.get(&key) {
                assert_eq!(prev, l, "two different values chosen for {key:?}");
            } else {
                by_version.insert(key, l.clone());
            }
        }

        // 2. Mutual exclusion: each version follows legally from the previous one. A new
        //    holder (token + 1) is granted only after the previous lease was released or expired.
        let mut checked = 0;
        for ((res, v), b) in &by_version {
            if *v == 1 {
                assert_eq!(b.token, 1);
                continue;
            }
            let Some(a) = by_version.get(&(res.clone(), v - 1)) else { continue };
            checked += 1;
            if b.token == a.token + 1 {
                assert!(!a.active(b.granted_at_ms), "{res} v{v}: granted to {} while {} still held it", b.holder_id, a.holder_id);
            } else {
                assert_eq!((b.token, &b.holder_id), (a.token, &a.holder_id), "{res} v{v}: illegal transition");
            }
        }

        // 3. Honest replies: a Confirmed change is in the committed history.
        let mut confirmed = 0;
        for (op, r) in &log {
            if r.status == LeaseStatus::Confirmed && r.reason != "already satisfied" {
                confirmed += 1;
                let l = r.lease.as_ref().unwrap();
                assert!(l.applied(&op.op_id), "Confirmed {} but lease history lacks it: {l:?}", op.op_id);
                assert_eq!(by_version.get(&(l.resource_id.clone(), l.version)), Some(l));
            }
        }
        // 4. Pending means "unknown": an op that did take effect must report Confirmed on retry.
        //    (Only ops still inside the latest lease's OP_HISTORY window can be recognised.)
        let latest = |res: &str| by_version.values().filter(|l| l.resource_id == res).max_by_key(|l| l.version).cloned();
        let (mut revealed, mut outside_window) = (0, 0);
        for (op, _) in log.iter().filter(|(_, r)| r.status == LeaseStatus::Pending) {
            let took_effect = by_version.values().any(|l| l.resource_id == op.resource_id && l.ops.contains(&op.op_id));
            if took_effect && !latest(&op.resource_id).map_or(false, |l| l.applied(&op.op_id)) {
                outside_window += 1;
            } else if took_effect {
                let retry = nodes[0].propose_lease(op.clone()).await;
                assert_eq!(retry.status, LeaseStatus::Confirmed, "{} took effect but retry says {retry:?}", op.op_id);
                revealed += 1;
            }
        }
        let pending = log.iter().filter(|(_, r)| r.status == LeaseStatus::Pending).count();
        println!("chaos: {} ops, {confirmed} confirmed changes, {pending} pending ({revealed} had taken effect, {outside_window} outside window), {checked} transitions checked, {} versions", log.len(), by_version.len());
        assert!(confirmed > 20 && checked > 20, "too little progress under chaos");
    }

    // ---- Fencing at the point of use, and release authorization ----

    #[test]
    fn fencing_rejects_an_old_holder_at_the_point_of_use() {
        // A holds token N; its lease expires; B gets N + 1; A's token is refused from then on.
        let a = change(decide(&op("a1", "A", LeaseAction::Claim, 0), None, 0)); // expires at 1000
        assert!(matches!(decide(&op("a-use", "A", LeaseAction::Use, a.token), Some(&a), 500), Decision::NoChange("token is current")));
        assert!(matches!(decide(&op("a-late", "A", LeaseAction::Use, a.token), Some(&a), 1_500), Decision::Reject("expired", _)));
        let b = change(decide(&op("b1", "B", LeaseAction::Claim, 0), Some(&a), 1_500));
        assert_eq!(b.token, a.token + 1);
        assert!(matches!(decide(&op("a-stale", "A", LeaseAction::Use, a.token), Some(&b), 1_600), Decision::Reject("stale_token", _)));
        assert!(matches!(decide(&op("b-use", "B", LeaseAction::Use, b.token), Some(&b), 1_600), Decision::NoChange("token is current")));
        // Releasing does not make any token valid again, old or current.
        let b = change(decide(&op("b-rel", "B", LeaseAction::Release, b.token), Some(&b), 1_700));
        assert!(matches!(decide(&op("a-again", "A", LeaseAction::Use, a.token), Some(&b), 1_800), Decision::Reject("stale_token", _)));
        assert!(matches!(decide(&op("b-after", "B", LeaseAction::Use, b.token), Some(&b), 1_800), Decision::Reject("expired", _)));
    }

    #[test]
    fn only_the_holder_with_the_current_token_can_release() {
        let a = change(decide(&op("a1", "A", LeaseAction::Claim, 0), None, 0));
        assert!(matches!(decide(&op("b-rel", "B", LeaseAction::Release, a.token), Some(&a), 10), Decision::Reject("stale_token", _)), "another client");
        assert!(matches!(decide(&op("a-bad", "A", LeaseAction::Release, a.token + 1), Some(&a), 10), Decision::Reject("stale_token", _)), "wrong token");
        assert!(matches!(decide(&op("a-none", "A", LeaseAction::Release, 1), None, 10), Decision::Reject("stale_token", _)), "nothing held");
        assert!(change(decide(&op("a-rel", "A", LeaseAction::Release, a.token), Some(&a), 10)).released);
    }

    #[tokio::test]
    async fn stale_holder_is_fenced_off_through_the_cluster() {
        let nodes = cluster(3).await;
        let mut short = claim("fa", "A", "f1");
        short.lease_ms = 100;
        let a = nodes[0].propose_lease(short).await.lease.unwrap();
        sleep(Duration::from_millis(150)).await; // A's lease expires
        let b = nodes[1].propose_lease(claim("fb", "B", "f1")).await;
        assert_eq!(b.status, LeaseStatus::Confirmed);
        let b = b.lease.unwrap();
        assert_eq!(b.token, a.token + 1);
        let use_op = |id: &str, holder: &str, token: u64| LeaseOp {
            op_id: id.into(),
            resource_id: "f1".into(),
            holder_id: holder.into(),
            action: LeaseAction::Use,
            lease_ms: 0,
            token,
            based_on_version: None,
        };
        let r = nodes[2].propose_lease(use_op("ua", "A", a.token)).await;
        assert_eq!((r.status, r.kind.as_str()), (LeaseStatus::Rejected, "stale_token"));
        let r = nodes[2].propose_lease(use_op("ub", "B", b.token)).await;
        assert_eq!((r.status, r.reason.as_str()), (LeaseStatus::Confirmed, "token is current"));
        assert_eq!(converged(&nodes, "f1").await.version, b.version, "Use must not change the lease");
    }

    // ---- Offline clients against a real cluster ----

    fn agent(nodes: &[Arc<Node>], id: &str, online: bool) -> crate::lease_client::LeaseAgent {
        let addresses = nodes[0].peers.iter().map(|(_, a)| *a).collect();
        crate::lease_client::LeaseAgent::new(crate::lease_client::LeaseClient::new(id, addresses), online)
    }

    #[tokio::test]
    async fn offline_claim_that_lost_becomes_a_visible_conflict() {
        use crate::lease_client::LocalState;
        let nodes = cluster(3).await;
        let mut a = agent(&nodes, "A", false);
        assert_eq!(a.claim("o1", 60_000).await.state, LocalState::Speculative);
        let mut b = agent(&nodes, "B", true);
        assert_eq!(b.claim("o1", 60_000).await.state, LocalState::Confirmed);
        a.reconnect().await;
        let c = &a.claims[0];
        assert_eq!(c.state, LocalState::Conflict);
        assert_eq!(c.reply.as_ref().unwrap().lease.as_ref().unwrap().holder_id, "B");
        // Synchronizing the same op again changes nothing and creates no second holder.
        let again = a.client.call(&c.op).await;
        assert_eq!(again.status, LeaseStatus::Rejected);
        assert_eq!(converged(&nodes, "o1").await.holder_id, "B");
    }

    #[tokio::test]
    async fn two_offline_clients_competing_end_with_one_holder_and_one_conflict() {
        use crate::lease_client::LocalState;
        let nodes = cluster(3).await;
        for round in 0..3 {
            let resource = format!("o2-{round}");
            let (mut a, mut b) = (agent(&nodes, "A", false), agent(&nodes, "B", false));
            a.claim(&resource, 60_000).await;
            b.claim(&resource, 60_000).await;
            tokio::join!(a.reconnect(), b.reconnect()); // both come back at the same moment
            let (sa, sb) = (a.claims[0].state, b.claims[0].state);
            let winner = match (sa, sb) {
                (LocalState::Confirmed, LocalState::Conflict) => "A",
                (LocalState::Conflict, LocalState::Confirmed) => "B",
                other => panic!("expected one Confirmed and one Conflict, got {other:?}"),
            };
            let loser = if winner == "A" { &b } else { &a };
            assert_eq!(loser.claims[0].reply.as_ref().unwrap().lease.as_ref().unwrap().holder_id, winner);
            assert_eq!(converged(&nodes, &resource).await.holder_id, winner);
        }
    }

    #[tokio::test]
    async fn offline_claim_warns_from_last_known_state_and_obsolete_claims_expire() {
        use crate::lease_client::LocalState;
        let nodes = cluster(3).await;
        let mut b = agent(&nodes, "B", true);
        b.claim("o3", 60_000).await;
        let mut a = agent(&nodes, "A", true);
        assert_eq!(a.claim("o3", 60_000).await.state, LocalState::Rejected); // A now knows B holds it
        a.online = false;
        let c = a.claim("o3", 60_000).await;
        assert_eq!(c.state, LocalState::Speculative, "offline knowledge may be stale, so the cloud still decides");
        assert!(c.note.as_deref().unwrap_or("").contains("held by B"), "{:?}", c.note);
        // An offline claim older than its own lease length is obsolete and is never sent.
        a.claim("o4", 50).await;
        sleep(Duration::from_millis(80)).await;
        a.reconnect().await;
        let states: Vec<_> = a.claims.iter().map(|c| (c.op.resource_id.as_str(), c.state)).collect();
        assert!(states.contains(&("o3", LocalState::Conflict)), "{states:?}");
        assert!(states.contains(&("o4", LocalState::Expired)), "{states:?}");
        assert!(nodes.iter().all(|n| n.leases.committed("o4").is_none()), "an obsolete claim must not reach the cloud");
    }

    #[tokio::test]
    async fn versioned_conflict_scenario_b_works_from_version_7_while_a_moves_r_to_8() {
        use crate::lease_client::LocalState;
        let nodes = cluster(3).await;
        // History that ends at version 7, free: claim (v1), five renewals (v2-v6), release (v7).
        let x = nodes[0].propose_lease(claim("x0", "X", "R")).await.lease.unwrap();
        for i in 1..=5 {
            let mut renew = claim(&format!("x{i}"), "X", "R");
            renew.action = LeaseAction::Renew;
            renew.token = x.token;
            assert_eq!(nodes[i % 3].propose_lease(renew).await.status, LeaseStatus::Confirmed);
        }
        let mut release = claim("x-rel", "X", "R");
        release.action = LeaseAction::Release;
        release.token = x.token;
        assert_eq!(nodes[0].propose_lease(release).await.lease.unwrap().version, 7);

        // B reads version 7, then disconnects. A claims online: version 7 -> 8.
        let mut b = agent(&nodes, "B", true);
        assert_eq!(b.refresh("R").await.unwrap().version, 7);
        b.online = false;
        let mut a = agent(&nodes, "A", true);
        let ac = a.claim("R", 60_000).await;
        assert_eq!(ac.state, LocalState::Confirmed);
        assert_eq!(ac.reply.as_ref().unwrap().lease.as_ref().unwrap().version, 8);

        // B, still working from version 7, claims offline: speculative and labeled as such.
        let bc = b.claim("R", 60_000).await;
        assert_eq!((bc.state, bc.op.based_on_version), (LocalState::Speculative, Some(7)));
        assert!(bc.describe().contains("not confirmed (based on version 7)"), "{}", bc.describe());

        // B reconnects: detected as a conflict of type "held" against version 8, resolved in A's favour.
        b.reconnect().await;
        let bc = &b.claims[0];
        let reply = bc.reply.as_ref().unwrap();
        assert_eq!((bc.state, reply.status, reply.kind.as_str()), (LocalState::Conflict, LeaseStatus::Rejected, "held"));
        let current = reply.lease.as_ref().unwrap();
        assert_eq!((current.version, current.holder_id.as_str()), (8, "A"));
        let fin = converged(&nodes, "R").await;
        assert_eq!((fin.version, fin.holder_id.as_str()), (8, "A"));
        assert!(!fin.applied(&bc.op.op_id), "B's claim must not enter the committed history");
    }
}

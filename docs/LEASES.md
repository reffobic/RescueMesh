# Resource Leases and Conflict Handling

Code: `src/lease.rs` (cloud side, about 450 lines plus tests) and `src/lease_client.rs` (client, offline queue, demo, benchmark). All of it is our own code. The only libraries used are `tokio` (async UDP and timers) and `serde_json` (message encoding).

## 1. What a lease is

Every claimable item has one replicated record, `Lease`. That covers resources (a pump, generator, med kit, and so on) and response tasks alike: a responder claims a task by leasing an id such as `task:<incident_id>`, with the same rules. When the cloud plans an incident, it leases the plan's resources to that incident; see section 5.

| field | meaning |
|---|---|
| `holder_id` | client id, or the incident id when the cloud assigns the resource to a response plan |
| `version` | +1 on every committed change |
| `token` | fencing token, +1 on every new grant |
| `granted_at_ms`, `expires_at_ms` | when the assignment was created and when it expires |
| `released` | set by an explicit release |
| `ops` | ids of the last 8 operations applied, used for idempotent retries |

Operations are `Claim`, `Renew`, `Release` and `Use`. Each has a client-chosen unique `op_id`, and retries reuse it.

Rules (the pure function `decide` in `lease.rs`):

* **Claim:** granted if the resource has no active lease. If the same holder already holds it, the claim succeeds without changes. If another holder has an active lease, the claim is rejected with kind `held`.
* **Renew** and **Release:** only the current holder with the current fencing token may renew or release. Otherwise the request is rejected with kind `stale_token`. Renewing an expired lease is rejected with kind `expired`.
* Re-claiming after expiry or release gives a new, higher fencing token, so a stale former holder can no longer renew, release or act on the resource.
* **Use** (the fencing check): before acting on a resource, the holder presents its token. The answer is `Confirmed` only if that token is the current one and the lease is active. Otherwise it is rejected with kind `stale_token` (someone else was granted the resource since) or `expired`. `Use` changes nothing, but it still runs a Paxos prepare round, so the answer reflects what a majority has committed rather than one node's possibly stale copy. Example: A holds token 1, its lease expires, B claims and gets token 2, and from then on A's `Use` with token 1 is refused.

## 2. How the cloud agrees: one Paxos instance per resource version

The three cloud nodes must never commit two different holders for the same version. Each version `v` of each resource is decided by one run of single-decree Paxos:

1. The node that received the request (any node) picks a ballot `(round, node_id)` higher than any it has seen and sends `Prepare(v, ballot, base)` to all nodes. `base` is its committed lease at `v-1`.
2. Each node promises not to accept lower ballots for `v`, and reports any value it has already accepted for `v`.
3. With promises from a majority (2 of 3):
   * If some node already accepted a value, the proposer must re-propose the value with the highest ballot. This is how a half-finished decision gets completed.
   * Otherwise it applies `decide` to `base`. A rejection is answered at once, because nothing changes.
4. It sends `Accept(ballot, value)`. Once a majority accepts, the value is chosen. The proposer commits it, broadcasts `Commit`, and replies to the client.

**Why this resolves conflicts.** Any two majorities of 3 nodes share at least one node. That node tells the later proposer about the earlier value, so two claims can never both be chosen for the same version. When two clients claim the same resource at the same time through different nodes, exactly one wins and the other gets `Rejected: held by <winner>`.

**Split votes and stuck proposals.** If three proposers collide, or a proposer goes silent after getting some accepts, nothing gets stuck. The next proposer uses a higher ballot, and step 3 makes it finish any value that may already have been chosen. Competing proposers back off randomly between rounds.

**Detecting conflicts.** A conflict is detected at step 3. The claim is checked against the committed state, which a majority has confirmed is current. An offline claim also carries `based_on_version`, the version its client last saw. The cloud logs it next to the current version, so a conflict shows how stale the client's view was. It does not change the decision: a changed version alone is not a conflict, because the resource may have been released since.

Conflict types: `held` (another holder has an active lease), `stale_token` (not the current holder and token), `expired` (the lease ran out), `invalid` (bad request), and, for unresolved operations, `no_quorum`.

## 3. Message formats, timeouts and retries

All lease traffic is JSON over UDP inside `Msg::Lease(LeaseMsg)`.

| Message | From → to | Contents | Answer |
|---|---|---|---|
| `Request` | client → any node | `LeaseOp`: op_id, resource, holder, action, lease_ms, token, based_on_version | `Reply(LeaseReply)`: status, kind, reason, current lease |
| `Query` | client → node | resource | `State`: that node's committed lease |
| `Prepare` | proposer → all nodes | resource, version, ballot, proposer's committed lease (`base`) | `Promise`: ok, promised ballot, accepted value, committed lease |
| `Accept` | proposer → all nodes | ballot, new lease value | `Accepted`: same fields as `Promise` |
| `Commit` | proposer → all nodes | chosen lease | none; lost commits are recovered by later rounds or sync |
| `Sync` | node → rejoining node | committed leases, 16 per datagram | none |

| Timeout or limit | Value | What happens when it runs out |
|---|---|---|
| Paxos phase wait | 300 ms | the round fails; the proposer backs off for a random 10–(40 × round) ms and retries with a higher ballot |
| Paxos rounds per op | 6 | the answer is `Pending` (outcome unknown); the client retries with the same op_id |
| Failure detector says fewer than a majority alive | before round 1 | `Pending` at once, instead of waiting out 6 rounds |
| Client wait per node | 1.5 s | the same op is also sent to the next node |
| Client deadline | 8 s | the client reports `Pending` locally |
| Clock skew between nodes | 2 s | a node refuses a value timestamped further in its future |
| Op-id history per lease | last 8 ops | an older retry is evaluated again (harmless for Claim and Release) |

**Duplicate handling:** each node caches its final answer per op_id. Every lease also records its last 8 op ids, so a retry reaching any node is answered "already applied" instead of being applied twice. Votes are counted per node id, so a duplicated vote counts once.

**State ownership:** no node owns a resource. The lease of each resource belongs to the cluster: any node may propose a change, and only a majority can commit one.

## 4. Client policy, including offline use

The client sends an op to one node. If that node gives no answer within 1.5 s, the client also sends it to the next node with the same `op_id`, so the client does not need to know which server it talks to. Duplicates are harmless:

* A node that has already answered an op replies from its cache.
* Any node can recognise an op that is recorded in the lease's `ops` history and answers `Confirmed: already applied`.

States shown to the user (`LocalState` in `lease_client.rs`):

| state | meaning |
|---|---|
| `Speculative` | made while offline, or no majority answered. **Not authoritative**: the user is told the resource is not confirmed. If the client's last view showed another holder's active lease on the resource, the claim also shows the warning "probably held by X until T, as last seen". The cloud still decides on reconnect, because that view may be out of date. |
| `Confirmed` | committed by a majority |
| `Rejected` | refused while online. Nothing was assumed, so there is nothing to undo. |
| `Conflict` | **reconciliation state**: a speculative claim that lost on reconnect. It stays visible, with the winner's id and expiry, until the user picks another resource. |
| `Expired` | a speculative claim older than its own lease length at reconnect. It is obsolete and is dropped without being sent. |

**Reconciliation policy: first to reach a majority wins.** On reconnect, speculative claims are sent in the order they were made, and the cloud decides them in arrival order.

**Limitation:** an earlier offline claim can lose to a later online one. We accept this because offline claims cannot be verified by anyone, and using the time a claim was made offline would let any client with a wrong clock take resources.

Each reconciliation prints `LEASE_RECONCILE,client,op,resource,outcome,offline_age_ms,reconcile_ms,based_on=,cloud_version=,holder=,type=`. The cloud prints one `LEASE_CONFLICT,node,op,resource,action,type=,view=,holder=,version=` line per detected conflict, where `view` is `stale(client_saw_vN,current_vM)` when the client's view was out of date. Every outcome is also logged as `LEASE,node,op,resource,action,status,kind,rounds,latency_us,holder,version,based_on`.

## 5. Integration with incident handling

When a node wins the election for an incident, it plans as before (Phase 1). The planner skips resources leased to other incidents. Before replying, the node claims every planned resource for the incident through the protocol above. The op id is `assign:<request_id>:<resource>`, which is the same on every node, so re-execution after a failover does not claim twice. Resources that cannot be leased are dropped from the plan. The lease is the assignment record: the incident, when it was created, and when it expires.

`RM_ASSIGN_LEASE_MS` sets the assignment lease (default 30 s). Setting it to 0 turns plan leasing off, which reproduces the Phase 1 load experiments exactly.

## 6. Assumptions and limits

* **Availability:** a majority (2 of 3 nodes) is needed. With two nodes down, every lease operation returns `Pending`. `Pending` means the outcome is unknown, not that nothing happened: a majority can accept an op just before its proposer goes silent. The client retries with the same `op_id`, which reports the real outcome and never applies the op twice. We chose consistency over availability on purpose. With one node down, which is the project's fault model, service continues.
* **Fault model:** this design tolerates crash faults, not Byzantine ones. It assumes a fixed set of trusted cloud nodes that follow the protocol. Messages are not authenticated: a node is identified by the configured membership and the sender id inside each message, not by cryptographic signatures. A node that lies, or a forged packet, could break the guarantees. An injected failure makes a node silent, but it keeps its memory, so its Paxos promises survive the outage. A real crash-restart would require saving the promised and accepted state to disk before replying. We left this out because the specified failure is non-responsiveness.
* **No contradictory committed state:** because each version is chosen by a majority, the cloud can never hold two conflicting committed leases, so there is no cloud-side "unresolvable conflict" state to clean up. The visible reconciliation state is on the client: a speculative claim that lost becomes `Conflict`, showing the winner, until the user resolves it.
* **Clocks:** expiry uses the proposing node's clock. Nodes refuse a value timestamped more than `MAX_CLOCK_SKEW_MS` (2 s) in their future, so a fast clock cannot extend a lease. A lease can still end up to that bound early or late, so holders should renew well before expiry. Fencing tokens keep `Renew` and `Release` correct regardless of clocks.
* **Rejoin:** a node that comes back catches up two ways. Peers send their committed leases during the normal rejoin sync, and every `Prepare` carries the proposer's latest committed lease. Paxos safety does not depend on the rejoin sync.
* **Idempotency window:** the cross-node "already applied" check covers the last 8 operations per resource. An op retried after 8 or more newer changes to the same resource is evaluated again. For `Claim` and `Release` that is harmless, because they are idempotent by meaning.

## 7. Alternatives considered

* **Last-writer-wins with timestamps or vector clocks:** this detects conflicts only after both clients believe they hold the resource. Rejected because leases need mutual exclusion, not merging.
* **A single lease leader chosen by election:** simpler to explain, but after a failover two nodes can both believe they are leader. Making that safe needs epoch numbers, which leads back to Paxos ballots.
* **Our first version: signed votes, vote certificates and durable journals (about 5,600 lines):** it defended against forged messages and crash-restart, neither of which is in our fault model. It was too large for every team member to explain, and its split-vote handling was unclear. It was replaced by this design.

## 8. How to run it

```bash
# start the three nodes as usual, then:
cargo run -- lease-scenario              # "Conflicting claim": B works from version 7 while A moves R to 8
cargo run -- conflict                    # two clients claim one resource at the same instant
cargo run -- lease-demo                  # offline claim, fencing tokens, all nodes agree, step by step
cargo run -- lease claim pump-7 30000    # manual claim (RM_CLIENT_ID sets the holder)
cargo run -- lease use pump-7 1          # fencing check: is token 1 still current?
cargo run -- lease query pump-7          # every node's view of the lease
RM_LEASE_CLIENTS=30 RM_LEASE_OPS=40 RM_LEASE_RESOURCES=5 cargo run -- lease-bench
```

`lease-bench` prints latency percentiles, counts of Confirmed, Rejected and Pending, conflicts by kind, and `duplicate_grants`. That is a safety check: the number of times a fencing token was granted twice for the same resource, which must be 0.

Measured on one machine with 3 nodes (debug build): 30 clients competing for 5 resources gave 1,331 ops, p50 3.7 ms, p99 104 ms, and 0 duplicate grants. With fault injection muting a node every 8 s: 3,339 ops, 0 Pending, 0 duplicate grants, and p99 1.5 s (the client waiting out its timeout before trying another node).

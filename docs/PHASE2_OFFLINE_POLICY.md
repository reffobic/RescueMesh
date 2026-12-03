# RescueMesh Offline Operation and Reconnection Policy

Phase 2, best-effort offline policy. Dec 3, 2026.

## Purpose and scope

A client is offline when it cannot reach any cloud node, meaning that its presence renewal or request receives no acknowledgement. This policy is best-effort: it states which updates a disconnected client may keep, how long they are kept, and how they are applied after reconnection. The goal is that state differences become visible as reconciliation entries instead of being merged silently or lost without a trace.

The cloud side stays authoritative for the presence directory and the lease table. Peers that remain reachable by direct P2P may receive updates during the outage, and a peer may hold pending updates for another peer that is unreachable.

## Operations allowed and not allowed offline

While offline, a client may record incident summaries in its local queue and send them best-effort to peers it can still reach. In the current implementation the queue carries two kinds of items: incident summaries (`OfflineOp::Summary`) and speculative resource claims (`OfflineOp::SpeculativeClaim`).

A new resource or task lease is never treated as authoritative offline. An offline claim is queued with `speculative` set to true, and the client shows it as pending confirmation, because only the cloud lease table can grant it.

## Local queue: order, limits and the obsolete rule

Every queued item receives an increasing sequence number (`seq`), and replay follows that order.

- Size limit: at most 64 items (`RM_OFFLINE_CAP`). When the queue is full, the oldest item is dropped to make room.
- Age limit: at most 60 s (`RM_OFFLINE_MAX_AGE_MS`), measured on the client's own clock from the time the item was queued. Older items are dropped as obsolete when a new item is queued and again when the queue is drained. The value is two presence lease periods (the default lease is 30 s, `RM_PRESENCE_LEASE_MS`). This is a design choice and has not been tuned by measurement.
- Obsolete rule: a newer item replaces an older one with the same key. The key is the incident id for a summary and the resource id for a claim, so only the latest update about the same incident or resource is replayed. The number of replaced items is counted (`superseded`).

## Reconnection and replay

After reconnection the client replays its queue in this order:

1. It renews its presence lease with a cloud node (`renew_presence`).
2. It drains the queue. Items older than the age limit are discarded, and the rest are returned in `seq` order.
3. A summary is sent directly to the target peer. A claim is sent to the cloud as a lease claim.
4. The cloud answers each claim with one status: `Granted` (the resource is free or its lease has expired), `Renewed` (same claimant, same or newer version), `RejectedStale` (older version) or `Reconciliation` (a different claimant holds a live lease).

Replayed items are safe to deliver twice. The lease table treats a repeated claim with the same `op_id` as idempotent, and the dissemination layer keeps the `message_id` unchanged when an update is delivered late, so a duplicate is ignored.

## Peer-held pending updates

When a peer is unreachable, an update addressed to it is held in a per-peer pending queue (`PeerPendingQueue`, which implements the dissemination `OfflineDeliveryHook`).

- Each peer has at most 64 pending updates (`RM_PENDING_CAP`). When the queue is full, the oldest is dropped.
- On reconnection, an update is delivered only if it has not passed the earlier of its own expiry time and 60 s after its creation (`RM_PENDING_RETENTION_MS`). Expired updates are discarded and counted.
- A newer version of the same entity replaces an older pending version, and an update whose `message_id` is already pending is ignored.

Status: `PeerPendingQueue` passes its unit tests and is used by dissemination demo Scenario E (offline peer, pending delivery, expiration and reconnection). The other demo scenarios and the dissemination unit tests still use `MockOfflineQueue`, and wider integration is handled by the dissemination owner.

## Conflicts and what is not guaranteed

When two different claimants hold claims on one resource while the first lease is still valid, the lease table stores a `Reconciliation` entry that keeps both claims (first and second). Neither claim is dropped and nothing is merged silently. The offline demo shows this case: bob claims `valve-3` online and is granted it, then the replay of alice's offline claim on `valve-3` returns `Reconciliation`. How a `Reconciliation` entry is finally resolved belongs to the lease and reservation component and is outside this policy.

The policy does not guarantee the following.

- Items dropped by the size limit, the age limit or the obsolete rule are lost.
- Replay sends each item once. The queue is emptied when it is drained, so a failure in the middle of a replay loses the items not yet sent.
- Order is kept per client only, and not across clients.
- Age limits use wall clocks. The client queue uses the client's own clock. Peer pending updates use the creation time stamped by the sender, so clock skew between machines can shorten or lengthen their retention.

## Metrics reported

The offline demo prints these values on every run.

- `RECONCILE_MS`: time from the start of replay (after presence renewal) to the reply for the last replayed item. This is the offline reconciliation delay. On a single machine with three local nodes it ranged from 1.5 ms to 8.7 ms across runs on two machines, so it reflects loopback networking only and is not representative of the lab.
- `REPLAYED`: number of items replayed.
- `SUPERSEDED`: number of items replaced by the obsolete rule.
- `CONFLICTS`: number of replayed claims that ended in `Reconciliation` (the demo expects exactly 1).

The peer pending queue exposes its own counters: superseded, dropped because the queue was full, and expired.

## Rule to code map

| Rule | Where | Setting | Test or demo |
| --- | --- | --- | --- |
| Size and age limits | `src/offline.rs`, `OfflineQueue::enqueue` and `drain_ready` | `RM_OFFLINE_CAP`, `RM_OFFLINE_MAX_AGE_MS` | `cap_evicts_oldest`, `old_items_are_dropped_as_obsolete` |
| Obsolete rule | `src/offline.rs`, `OfflineQueue::enqueue` | none | `newer_item_for_same_incident_supersedes_older` |
| Replay order | `src/offline.rs`, `seq` in `push_summary` and `push_speculative_claim` | none | `drain_returns_items_in_seq_order` |
| Speculative label | `src/offline.rs`, `push_speculative_claim` | none | `speculative_claim_flagged` |
| Replay on reconnect | `src/client.rs`, `run_offline_demo` | `RM_PRESENCE_LEASE_MS`, `RM_CLIENT_TIMEOUT_MS` | offline demo |
| Conflict becomes Reconciliation | `src/leases.rs`, `LeaseTable::apply`; `src/node.rs`, `handle_lease_claim` | none | `dual_claim_enters_reconciliation`, offline demo (`CONFLICTS=1`) |
| Peer pending updates | `src/offline.rs`, `PeerPendingQueue` | `RM_PENDING_CAP`, `RM_PENDING_RETENTION_MS` | `pending_newer_version_supersedes_older_and_cap_drops_oldest`, `pending_expired_items_are_discarded_on_drain` |

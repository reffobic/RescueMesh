# RescueMesh — Phase 2: P2P Incident/Resource Dissemination, Duplicate Suppression & Bounded Forwarding

This document describes the Phase 2 P2P dissemination module implemented on branch `phase2-p2p-dissemination` under [`src/dissemination/`](file:///c:/Users/farid/RescueMesh/src/dissemination/mod.rs).

---

## 1. Scope and Phase 1 Preservation

- **Unmodified Phase 1 core**: `node` and `client` modes, `LoadAwareBully`, `planner::plan`, `SnapshotSource`, `FaultToleranceManager`, and all Phase 1 `Msg` variants remain intact.
- **Zero cloud payload relay**: Once peers discover one another through `PeerDirectory`, all `P2pMsg` datagrams travel directly between persistent peer UDP sockets (`P2pNode`).
- **Modular integration boundaries** ([`src/dissemination/interfaces.rs`](file:///c:/Users/farid/RescueMesh/src/dissemination/interfaces.rs)):
  - `PeerDirectory`: Integration seam for the Discovery/Presence service (`query_relevant`, `get_peer`, `list_online_peers`). `MockPeerDirectory` is included for isolated tests and local demonstrations.
  - `OfflineDeliveryHook`: Integration seam for offline/best-effort pending delivery (`enqueue_pending`, `drain_pending_for`). `MockOfflineQueue` (bounded, TTL-aware) is included for tests and Scenario E.
  - `ConsistencyHook`: Integration seam for the shared Phase 2 lease/consistency module (`on_entity_update`). Authoritative lease ownership and resolution rules remain in the consistency module.

---

## 2. Identifiers and Message Protocol

Every disseminated update separates four independent identifiers ([`src/dissemination/types.rs`](file:///c:/Users/farid/RescueMesh/src/dissemination/types.rs)):

| Identifier | Purpose |
|---|---|
| `request_id` | Phase 1 cloud request correlation ID (untouched). |
| `message_id` | Globally distinguishable ID for one P2P update (`<origin_peer>:<boot_nonce>:<seq>`), preserved across retries, multi-hop forwarding, and delayed offline delivery. |
| `entity_id` | Underlying `incident_id` or `resource_id`. Multiple updates to the same entity share `entity_id` but carry distinct `message_id`s. |
| `version` | Monotonic per-entity `u64` version used to detect stale updates and concurrent conflicts. |

Supported `P2pPayload` variants:
- **Incidents**: `IncidentAnnounce`, `IncidentStatusUpdate`, `IncidentSummary`, `IncidentAck`, `IncidentResolved`
- **Resources**: `ResourceOffer` (reusing `types::Resource`), `ResourceAvailabilityUpdate`, `ResourceOfferWithdrawn`, `ResourceAck`, `ResourceAssignmentUpdate` (carrying `lease_id` and `speculative` flag)
- **Conflicts**: `ConflictNotice`

---

## 3. Duplicate Suppression (`DuplicateCache`)

Implemented in [`src/dissemination/dedup.rs`](file:///c:/Users/farid/RescueMesh/src/dissemination/dedup.rs):

- Keyed by `message_id` using a `HashMap<String, DedupEntry>` and FIFO `VecDeque<String>` guarded by a single `Mutex`.
- **Atomic check-and-insert** runs before processing or forwarding so concurrent arrivals of the same `message_id` cannot race past deduplication.
- **TTL-aware retention**: Entries are retained for at least `min_retention` (`max_ttl_secs + 30s` by default, clamped to `max_retention`) using monotonic `Instant`, so still-valid messages cannot expire from the cache while they remain valid on the network.
- **Bounded capacity**: Defaults to `RM_P2P_DEDUP_CAP` (`10,000`). Expired entries are swept before capacity eviction; if still full, the oldest entry is evicted (`capacity_evictions += 1`).
- **Known limitation**: If sustained traffic exceeds `max_entries` within a single retention window, FIFO capacity eviction removes the oldest `message_id`, which may allow a late retransmission of that specific evicted message to be accepted again (still subject to envelope `ttl_secs` expiration).

---

## 4. Bounded Forwarding and Acknowledgments

Implemented in [`src/dissemination/mod.rs`](file:///c:/Users/farid/RescueMesh/src/dissemination/mod.rs):

- **Policy**: Bounded relevance-filtered flooding (`RM_P2P_MAX_HOPS`, default `3`, optional `RM_P2P_MAX_FANOUT`).
- **Four loop/storm guards**:
  1. **Hop limit**: `hop_limit` is decremented on every forward; forwarding stops when `hop_limit == 0` (`hop_limit_stopped += 1`).
  2. **Duplicate suppression**: Already-seen `message_id`s are discarded without forwarding.
  3. **Sender & path exclusion**: Excludes `origin_peer`, `forwarded_by`, `self.peer_id`, and any peer in bounded `visited_peers`.
  4. **Zone & relevance filtering**: Selects only peers matching subscribed `zone`, `involved_entities`, or (when enabled) matching capabilities/resource interests.
- **Acknowledgments**:
  - `P2pAck` (`AcceptedNew`, `DuplicateIgnored`, `RejectedExpired`, `RejectedInvalid`) is sent point-to-point to the immediate sender only and is never forwarded or acknowledged.
  - Per-peer sends and retries (`RM_P2P_MAX_RETRIES`, `RM_P2P_ACK_TIMEOUT_MS`) execute concurrently in a `JoinSet`, reusing the original `message_id`. Offline or unreachable peers do not block delivery to online peers.

---

## 5. Conflict Awareness and Entity Versioning

Implemented in [`src/dissemination/state.rs`](file:///c:/Users/farid/RescueMesh/src/dissemination/state.rs):

- `EntityVersionTracker` preserves newer versions against stale updates (`env.version < existing.version` increments `stale_updates_ignored` without overwriting).
- Preserves `speculative` flags on resource offers/assignments.
- Flags same-version conflicting updates from different origins (`ConcurrentConflict`) and notifies `ConsistencyHook`, allowing `ConflictNotice` dissemination without implementing a separate authoritative lease manager.

---

## 6. Running Tests and Demonstrations

```powershell
# Run all unit and integration tests (Phase 1 + Phase 2)
cargo test

# Run all Phase 2 demonstration scenarios (A through G)
cargo run -- p2p-demo all

# Run a single scenario (A, B, C, D, E, F, or G)
cargo run -- p2p-demo D
```

Configuration environment variables:
- `RM_P2P_MAX_HOPS` (default `3`)
- `RM_P2P_MAX_FANOUT` (unset by default)
- `RM_P2P_MAX_TTL_SECS` (default `300`)
- `RM_P2P_CLOCK_SKEW_MS` (default `30000`)
- `RM_P2P_MAX_VISITED` (default `32`)
- `RM_P2P_ACK_TIMEOUT_MS` (default `250`)
- `RM_P2P_MAX_RETRIES` (default `2`)
- `RM_P2P_DEDUP_CAP` (default `10000`)
- `RM_P2P_LOG=1` (enables verbose `P2P_DISSEM` logs)

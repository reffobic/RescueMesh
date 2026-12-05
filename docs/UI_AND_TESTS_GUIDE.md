# RescueMesh — 6-PC Control Center UI & Complete Testing Guide

This guide explains how to run the **RescueMesh 6-PC Control Center & Client Portal**, how to connect multiple lab PCs using the **Cluster Pairing Code**, and documents **every single test** (Phase 1 + Phase 2 unit tests, live demos, and automated parameter sweeps) along with where their CSVs/results are saved.

---

## 1. How the 6-PC UI Architecture Works

**Yes — you only run the UI server on ONE main PC out of the 6.**

- **Main / Host PC (e.g., PC 1 or PC 4):** Runs `python3 gui/dashboard.py`. It serves the web UI on port `8080` (`http://<host-LAN-IP>:8080`) and generates a compact **Cluster Pairing Code** (e.g. `RM-BIUC-B4Q7-SA3UW`).
- **Other Cloud PCs (PC 2, PC 3 — and PC 1 if Host is a Client PC):** Connect to the Host using **one command** (`--join <PAIR_CODE> --role node --slot <1|2|3>`). This automatically registers their LAN IP into the shared `RM_NODES` topology and launches the local Rust `rescue_mesh node` process.
- **Client PCs (PC 4, PC 5, PC 6):** Either open `http://<host-LAN-IP>:8080` directly in their browser (switching to the **Campus User / Client Portal** tab) or run `--join <PAIR_CODE> --role client --slot <4|5|6>` to mark themselves as paired in the top **6-PC Fleet Strip**.
- **Running Tests:** You can launch **every demo, unit test, and Phase 2 parameter sweep** directly from the **one main PC running the UI** (or from any other PC viewing `http://<host-LAN-IP>:8080` in its browser). All tests automatically target the synced `RM_NODES` 3-node cloud cluster!

---

## 2. Quick Start

### Option A — Single-PC Local Mode (Testing on Your Laptop)
```bash
cargo build
python3 gui/dashboard.py
```
1. Open **`http://127.0.0.1:8080`** in your browser.
2. Click **Start 3-Node Cloud** (top right) — spawns Nodes 1, 2, and 3 on `127.0.0.1:7001..7003`.
3. Click any **Demo Scenario** or **Phase 2 Parameter Sweep** card, or switch to **Campus User / Client Portal** to register `alice`, `bob`, `charlie` and test live incidents, direct P2P, Paxos leases, and offline reconciliation.

### Option B — 6-PC Physical Lab Mode
Make sure all PCs have pulled `main` and built the Rust binary (`cargo build --release` or `cargo build`).

1. **On the Main Dashboard PC (e.g., PC 4 — Client / Controller PC):**
   ```bash
   python3 gui/dashboard.py
   ```
   Copy the **Pairing Code** printed in the terminal (or click the **6-PC Code** pill in the top header of `http://127.0.0.1:8080`).

2. **On Cloud Node PCs (PC 1, PC 2, PC 3):**
   ```bash
   # On PC 1:
   python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 1
   # On PC 2:
   python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 2
   # On PC 3:
   python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 3
   ```
   *(Prefer manual IP entry? Click the **6-PC Code** pill in the UI, assign which PCs are Cloud Nodes vs Client PCs, type their IPs/ports, and click **Save 6-PC Assignments**.)*

3. **On Client PCs (PC 5, PC 6):**
   - Open `http://<host-LAN-IP>:8080` in Chrome/Firefox to use the **Campus User / Client Portal** tab live!
   - *(Optional)* Register the PC in the fleet strip via:
     ```bash
     python3 gui/dashboard.py --join <PAIR_CODE> --role client --slot 5
     ```

4. **Important for Lab Sweeps:**
   - Before clicking **Run All 5 Phase 2 Sweeps** (or individual sweeps), **uncheck `Quick Mode`** in the **Phase 2 Parameter Sweeps** header so it runs the full lab configuration (20–100 users, hops 1–3, 5x offline/E2E repeats, 10–30 Paxos clients).

---

## 3. Using the Two UI Tabs

### Tab 1: Cloud & Demo Control
- **Top 6-PC Fleet Strip:** Live status of PC 1–PC 6 (`ONLINE`, `MUTED`, `SYNCING`, `OFFLINE`, `PAIRED`, `IDLE`, `STOPPED`). Click any Cloud tile to open the 6-PC Role/Pairing modal; click any Client tile to jump to that client PC in the User Portal.
- **3-Node Cloud Mesh SVG:** Visualizes live links between Nodes 1, 2, and 3; highlights muted/syncing nodes during failure injection.
- **Cluster Knobs:** Election policy (`weighted`, `cpu_only`, `queue_only`), `Auto Failure Injection` (`RM_FAIL_INJECT=1`, period, max mute duration), and `CPU Burn` (`RM_PLAN_WORK_ITERS`).
- **Required Phase 1 & Phase 2 Demo Scenarios:** One-click buttons for every required scenario + **Run 75 Unit Tests**.
- **Phase 2 Parameter Sweeps:** Run each of the 5 Phase 2 sweeps **individually** (`P2-A` through `P2-E`) or **All 5 Together**, in either `Quick Mode` or `Full Lab Mode`.
- **Live Run Metrics & Terminal:** Displays duration, throughput (RPS), P95 latency, pass/fail outcome, election win-share bar chart, raw output, and a live event audit feed.

### Tab 2: Campus User / Client Portal
- **Identity & Presence:** Register multiple live users (e.g., `alice` on PC 4, `bob` on PC 5, `charlie` on PC 6). Each user gets a real bound UDP socket for direct P2P reception.
- **Go Offline / Reconnect & Replay:** Toggle a user offline to queue P2P summaries (superseding duplicate incident updates) and `SPECULATIVE` lease claims locally; toggle back online to renew presence, replay P2P messages, and reconcile Paxos lease conflicts.
- **1. Report Emergency Incident:** Multicasts a real `Msg::Request` to the 3 cloud nodes and displays the elected node, priority score, responders, resources, and route.
- **2. Resource Lease & Conflict Reconciliation:** Run Paxos `Claim`, `Use` (fencing check), `Release`, and `Query All 3 Nodes`.
- **3. Discover Online Peers & Send Direct P2P:** Queries the replicated Discovery Service (`All`, `Zone`, or `Capability`), selects a peer endpoint, and sends a direct UDP `Msg::Peer` packet (bypassing the cloud).
- **4. Direct P2P Inbox:** Shows incoming direct P2P messages in real time for the selected user, including hop count, source IP:port, and duplicate suppression count.

---

## 4. Complete Catalog of All Tests

### A. Automated Unit & Integration Tests (`cargo test` — 75 Tests)
Run via CLI (`cargo test`) or UI (**Run 75 Unit Tests** button):
- **Planner & Snapshot (`planner::tests`, `snapshot::tests` — 14 tests):** Priority scoring (severity/age/category), Hungarian optimal assignment vs brute-force, capability/distance/availability preference, greedy resource consumption, Dijkstra routing, deterministic snapshots.
- **Election & Load Balancing (`election::tests` — 10 tests):** Weighted score monotonicity, bucketed transitivity, FNV-1a tie-breaking, Bully election behavior, saturation penalties.
- **Node, Concurrency & Fault Tolerance (`node::tests`, `client::tests`, `fault_tolerance::tests` — 14 tests):** Concurrent request correlation, queue backpressure (`Msg::Busy`), duplicate-plan precedence `(attempt, node_id)`, periodic failure injection & recovery, version-vector delta sync, rollback, tombstones.
- **Discovery, Direct P2P & Offline Queue (`directory::tests`, `p2p::tests`, `offline::tests` — 12 tests):** Presence register/renew/expire/stale-version rejection, zone/capability filtering, `SeenCache` duplicate suppression, bounded forwarding (`hop`/`ttl`/`fanout`), offline queue capping, obsolescence, superseding.
- **P2P Dissemination Engine (`dissemination::tests` — 5 tests):** Retransmission & dual-path dedup, zone filtering, hop-limit termination, non-blocking ACK retry & offline reconnection, malformed datagram safety.
- **Paxos Resource Leases (`lease::tests` — 20 tests):** Acceptor promise safety, claim/renew/release/reclaim version & fencing token advancement, fencing check at point of use, simultaneous 3-node claims (single winner), majority-loss pending & idempotent retry, random message loss safety, half-finished value recovery, offline v7-vs-v8 stale-view conflict reconciliation.

### B. Phase 1 Stress & Lab Tests (`stress/`)
- `stress/report/run_phase1_suite.py` & `stress/report/run_phase1_experiments.py`:
  - **E1 (`e1_ramp`):** Concurrency ramp (`c=1, 5, 10, 25, 50, 100`) — latency (mean/median/p95/p99), throughput, win-share.
  - **E2 (`e2_imbalance`):** Balanced vs overloaded node load-shift measurement.
  - **E3 (`e3_policies`):** Policy comparison (`weighted`, `cpu_only`, `queue_only`, `random`).
  - **E4 (`e4_failure`):** Failure injection & failover latency + interrupted-request trace (`docs/evidence/interrupted_request_trace.txt`).
  - **E5 (`e5_rejoin`):** Returning-node recovery & replica digest convergence (`docs/evidence/replica_digest.txt`).
  - **E6 (`run_election_overhead.sh`):** Election frequency, duration, and message overhead.

### C. Phase 2 Live Demo Scenarios (CLI + UI Tab 1)
| Scenario | UI Card | CLI Command | What It Verifies |
|---|---|---|---|
| **Full E2E (P1 + P2)** | `Full End-to-End Flow` | `./demo.sh e2e` or `rescue_mesh e2e` | Presence register & zone discovery → Phase 1 cloud plan → P2P duplicate suppression + bounded hop forwarding → Paxos lease + 3-node convergence → offline queue, P2P replay & conflict reconciliation |
| **Cloud Load Balance** | `Normal Cloud & Load Balance` | `rescue_mesh client` | Concurrent incident submissions, p95/p99 latency, throughput, election win-share |
| **Peer Discovery** | `Peer Discovery & Presence` | `./demo.sh discover` | Registers 12 users, queries by zone, capability, and all |
| **P2P Scenarios A–G** | `P2P Dissemination (A–G)` | `rescue_mesh p2p-demo all` | Direct P2P, zone filter, stale protection, dual-path dedup, 4-hop TTL bound, offline pending delivery, conflict preservation, 120-msg scale benchmark |
| **Offline Reconnect** | `Offline Queue & Reconcile` | `./demo.sh offline` | Disconnect, supersede stale summary, queue speculative claims, reconnect, P2P replay, reconcile conflict |
| **Concurrent Conflict** | `Concurrent Lease Conflict` | `./demo.sh conflict` | Two clients race via different cloud nodes; Paxos picks 1 winner, rejects loser as `held`, verifies all 3 nodes match |
| **Stale-View Conflict** | `Stale-View Conflict (v7 vs v8)` | `./demo.sh lease-scenario` | Client B works offline from v7 while A advances to v8; detects stale-view conflict & verifies all 3 nodes hold v8 |
| **Paxos Lease Bench** | `Paxos Lease Benchmark` | `./demo.sh lease-bench` | Multi-client Paxos contention benchmark + `duplicate_grants = 0` safety invariant |

### D. Phase 2 Automated Stress & Parameter Sweep Suite (`stress/run_phase2_suite.py`)
Run **individually** or **all together** from the UI (**Phase 2 Parameter Sweeps** section) or CLI. Saves per-run CSVs and a formatted **`PHASE2_SUMMARY.md`** under `stress/results/phase2_<tag>_<timestamp>/`:

| Sweep ID | UI Card | CLI Command (Lab Mode) | CSV Saved | Metrics Collected |
|---|---|---|---|---|
| **P2-A** | `Discovery & Convergence Sweep` | `python3 stress/run_phase2_suite.py --only discovery --nodes "$RM_NODES"` | `discovery_runs.csv` | Reg mean/p95, query mean/median/p95/p99 across 20–100 users, **3-node presence-table equality %** |
| **P2-B** | `P2P Hop & Peer Sweep` | `python3 stress/run_phase2_suite.py --only p2p --nodes "$RM_NODES"` | `p2p_sweep.csv` | Sweeps `RM_P2P_MAX_HOPS` (1, 2, 3) × `RM_P2P_PEERS` (8, 16): delivery rate, duplicate rate, forwarding overhead, mean & p95 latency |
| **P2-C** | `Offline & Conflict Sweep` | `python3 stress/run_phase2_suite.py --only offline --nodes "$RM_NODES"` | `offline_reconcile.csv` | 5x repeats of `offline`, `conflict`, `lease-scenario`: reconciliation delay (mean/p95), superseded count, conflict count & types (`held`) |
| **P2-D** | `Paxos Lease Contention Sweep` | `python3 stress/run_phase2_suite.py --only lease --nodes "$RM_NODES"` | `lease_bench_sweep.csv` | Sweeps `(10,10), (20,10), (30,5)` clients×resources: ops/s, mean/p50/p95/p99 latency, conflict kinds, **`duplicate_grants = 0` invariant** |
| **P2-E** | `Full E2E Convergence Sweep` | `python3 stress/run_phase2_suite.py --only e2e --nodes "$RM_NODES"` | `e2e_runs.csv` | 5x repeats of full Phase 1+2 E2E flow + 3-node committed-state convergence rate |
| **ALL** | `Run All 5 Phase 2 Sweeps` | `python3 stress/run_phase2_suite.py --nodes "$RM_NODES"` | All 5 CSVs + `PHASE2_SUMMARY.md` | Complete Phase 2 experimental report bundle |

*(Add `--quick` for a fast ~25-second verification run, and `--auto-cloud` when testing locally without pre-started nodes.)*

---

## 5. Project Requirements Verification Checklist (`RescueMesh_Term_Project_v2.pdf`)

| Requirement | Status | Implementation & Evidence |
|---|---|---|
| 3-peer cloud + Incident Processing & Coordination (severity, age, location, availability, capability) | Met | `src/node.rs`, `src/planner.rs` (Hungarian + Dijkstra), `src/snapshot.rs` |
| Distributed work election & measurable load balancing | Met | `src/election.rs` (`LoadAwareBully`, weighted/cpu/queue policies, 2% bucketing + FNV-1a tie-breaking) |
| Fault injection (up to 20s mute), transparent failover & state recovery/convergence | Met | `src/node.rs`, `src/fault_tolerance.rs` (wired live), `docs/evidence/interrupted_request_trace.txt`, `docs/evidence/replica_digest.txt` |
| Replicated Discovery / Presence Service (leases, zone/cap queries, stale rejection, 3-node consistency) | Met | `src/directory.rs`, `src/dir_primary.rs`, `src/node.rs`, `P2-A` 3-node convergence sweep |
| Direct P2P peer communication after discovery (cloud out of data path) | Met | `src/p2p.rs`, `src/client.rs` (`Msg::Peer` dropped by cloud), UI Client Portal direct UDP sockets |
| Incident/resource dissemination with duplicate suppression & bounded forwarding | Met | `src/dissemination/` (Scenarios A–G), `P2-B` hop/peer sweep, `docs/PHASE2_P2P_DISSEMINATION.md` |
| Client disconnection/reconnection & documented best-effort offline policy | Met | `src/offline.rs`, `src/client.rs`, `docs/PHASE2_OFFLINE_POLICY.md`, `P2-C` sweep |
| Time-limited leases/reservations & conflict detection/reconciliation | Met | `src/lease.rs` (Paxos per resource version + fencing tokens), `src/lease_client.rs`, `docs/LEASES.md`, `P2-D` sweep |
| End-to-end Phase 1 + Phase 2 integration & 6-PC frontend | Met | `src/client.rs::run_e2e_demo`, `gui/dashboard.py`, `gui/index.html`, `P2-E` sweep |
| Large-scale automated experiments & statistical analysis | Ready for Lab | Phase 1: `stress/results/` (`E1–E6`); Phase 2: `stress/run_phase2_suite.py` (ready to run on the 6 lab PCs) |

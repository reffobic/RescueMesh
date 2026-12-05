#!/usr/bin/env python3
"""
RescueMesh Phase 2 Automated Stress & Parameter Sweep Runner.
Zero external dependencies (Python 3 stdlib only).

Collects repeated CSVs + a ready-to-use Markdown summary table covering all
Phase 2 measurements required by RescueMesh_Term_Project_v2.pdf (Page 5):
  1. Discovery query latency (mean/median/p95/p99) & 3-node presence-table convergence
  2. P2P delivery latency, duplicate-message rate & forwarding overhead (hop/peer sweep)
  3. Offline reconciliation delay, conflict counts/types & 3-node lease convergence
  4. Paxos resource-lease contention sweep (throughput, p50/p95/p99, duplicate_grants=0 invariant)
  5. Full Phase 1 + Phase 2 End-to-End convergence repeats

Usage:
  Quick local verification (auto-starts 3 local nodes):
      python3 stress/run_phase2_suite.py --quick --auto-cloud
  Full lab sweep against 3 physical cloud PCs:
      python3 stress/run_phase2_suite.py --nodes "1@10.40.32.242:7001,2@10.40.2.29:7002,3@10.40.0.73:7003"
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import pathlib
import re
import socket
import statistics
import subprocess
import sys
import time

REPO = pathlib.Path(__file__).resolve().parent.parent
RESULTS_ROOT = REPO / "stress" / "results"


def now_ms() -> int:
    return int(time.time() * 1000)


def detect_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def parse_nodes(rm_nodes: str) -> list[tuple[int, str, int]]:
    out = []
    for part in rm_nodes.split(","):
        part = part.strip()
        if not part:
            continue
        nid_s, hp = part.split("@", 1)
        host, port_s = hp.rsplit(":", 1)
        out.append((int(nid_s), host.strip(), int(port_s)))
    return out


def resolve_binary() -> pathlib.Path:
    candidates: list[pathlib.Path] = []
    for rel in ("target/debug/rescue_mesh", "target/release/rescue_mesh"):
        for suffix in ("", ".exe"):
            p = REPO / f"{rel}{suffix}"
            if p.exists():
                candidates.append(p)
    if candidates:
        candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
        return candidates[0]
    proc = subprocess.run(["cargo", "build"], cwd=str(REPO), capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"cargo build failed:\n{proc.stderr[-1500:]}")
    return REPO / "target/debug/rescue_mesh"


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = max(0, min(len(s) - 1, int((len(s) * p) + 0.999999) - 1))
    return s[idx]


def udp_rpc(
    sock: socket.socket,
    targets: list[tuple[str, int]],
    payload: dict,
    expected_key: str,
    timeout_s: float = 3.0,
    matcher=None,
) -> tuple[dict | None, float]:
    raw = json.dumps(payload).encode("utf-8")
    t0 = time.perf_counter()
    for addr in targets:
        try:
            sock.sendto(raw, addr)
        except Exception:
            pass
    deadline = time.perf_counter() + timeout_s
    while True:
        rem = deadline - time.perf_counter()
        if rem <= 0:
            return None, (time.perf_counter() - t0) * 1000.0
        sock.settimeout(rem)
        try:
            data, _ = sock.recvfrom(65535)
        except socket.timeout:
            return None, (time.perf_counter() - t0) * 1000.0
        except Exception:
            continue
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        if expected_key in msg and (matcher is None or matcher(msg[expected_key])):
            return msg[expected_key], (time.perf_counter() - t0) * 1000.0


def run_discovery_sweep(
    nodes: list[tuple[int, str, int]],
    user_counts: list[int],
    repeats: int,
    advertise_ip: str,
) -> list[dict]:
    """P2-A: Registration latency, Discovery query latency (All/Zone/Cap), and 3-node presence convergence."""
    print(f"\n[P2-A] Running Discovery & 3-Node Presence Convergence Sweep (users={user_counts}, repeats={repeats})...")
    targets = [(h, p) for _, h, p in nodes]
    caps = ["Medical", "Logistics", "Security", "Network"]
    rows = []

    for n_users in user_counts:
        for rep in range(1, repeats + 1):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("0.0.0.0", 0))
            reply_to = f"{advertise_ip}:{sock.getsockname()[1]}"
            base = now_ms()
            prefix = f"sw-u{n_users}-r{rep}-{base}"

            reg_lats: list[float] = []
            reg_ok = 0
            expected_ids: set[str] = set()
            for i in range(n_users):
                uid = f"{prefix}-{i}"
                expected_ids.add(uid)
                op_id = f"op-{uid}"
                rec = {
                    "user_id": uid,
                    "role": "VolunteerResponder" if i % 2 == 0 else "CampusClient",
                    "zone": i % 4,
                    "capabilities": [caps[i % len(caps)]],
                    "resources": [],
                    "endpoint": f"{advertise_ip}:{30000 + (i % 10000)}",
                    "lease_until_ms": now_ms() + 90_000,
                    "version": 1,
                    "op_id": op_id,
                }
                ack, lat = udp_rpc(
                    sock,
                    targets,
                    {"PresenceRegister": {"record": rec, "reply_to": reply_to}},
                    "PresenceAck",
                    timeout_s=3.0,
                    matcher=lambda a, u=uid, o=op_id: a.get("user_id") == u and a.get("op_id") == o,
                )
                if ack and ack.get("status") == "Ok":
                    reg_ok += 1
                    reg_lats.append(lat)

            # Give DirReplicate a brief settle window, then run repeated discovery queries
            time.sleep(0.20)
            query_lats: list[float] = []
            filters = [{"Zone": 0}, {"Zone": 1}, {"Zone": 2}, {"Zone": 3}, {"Capability": "Medical"}, {"Capability": "Network"}]
            for q_idx in range(20):
                flt = filters[q_idx % len(filters)]
                qsock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                qsock.bind(("0.0.0.0", 0))
                q_reply_to = f"{advertise_ip}:{qsock.getsockname()[1]}"
                res, qlat = udp_rpc(
                    qsock,
                    targets,
                    {"DiscoveryQuery": {"filter": flt, "reply_to": q_reply_to}},
                    "DiscoveryResult",
                    timeout_s=3.0,
                )
                qsock.close()
                if res is not None:
                    query_lats.append(qlat)

            # 3-node presence-table convergence check: query EACH node per zone (avoids UDP MTU/9KB EMSGSIZE)
            per_node_sets: list[set[str]] = []
            for nid, host, port in nodes:
                found: set[str] = set()
                for z in range(4):
                    csock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    csock.bind(("0.0.0.0", 0))
                    c_reply_to = f"{advertise_ip}:{csock.getsockname()[1]}"
                    res, _ = udp_rpc(
                        csock,
                        [(host, port)],
                        {"DiscoveryQuery": {"filter": {"Zone": z}, "reply_to": c_reply_to}},
                        "DiscoveryResult",
                        timeout_s=3.0,
                    )
                    csock.close()
                    if res:
                        for p in res.get("peers", []):
                            uid = p.get("user_id", "")
                            if uid.startswith(prefix):
                                found.add(uid)
                per_node_sets.append(found)
            sock.close()

            all_equal = len(per_node_sets) == len(nodes) and all(s == expected_ids for s in per_node_sets)
            counts = [len(s) for s in per_node_sets]
            row = {
                "users": n_users,
                "repeat": rep,
                "reg_ok": reg_ok,
                "reg_mean_ms": round(statistics.mean(reg_lats), 2) if reg_lats else 0.0,
                "reg_p95_ms": round(percentile(reg_lats, 0.95), 2),
                "query_count": len(query_lats),
                "query_mean_ms": round(statistics.mean(query_lats), 2) if query_lats else 0.0,
                "query_median_ms": round(statistics.median(query_lats), 2) if query_lats else 0.0,
                "query_p95_ms": round(percentile(query_lats, 0.95), 2),
                "query_p99_ms": round(percentile(query_lats, 0.99), 2),
                "node_counts": "/".join(str(c) for c in counts),
                "converged": 1 if all_equal else 0,
            }
            rows.append(row)
            print(
                f"  users={n_users:3d} rep={rep}: reg_ok={reg_ok}/{n_users} "
                f"query_mean={row['query_mean_ms']}ms p95={row['query_p95_ms']}ms "
                f"3node_counts={row['node_counts']} converged={bool(row['converged'])}"
            )
    return rows


def run_p2p_sweep(
    bin_path: pathlib.Path,
    hops_list: list[int],
    peers_list: list[int],
    updates_per_peer: int,
    repeats: int,
) -> list[dict]:
    """P2-B: P2P delivery latency, duplicate-message rate & forwarding overhead sweep."""
    print(f"\n[P2-B] Running P2P Dissemination Sweep (hops={hops_list}, peers={peers_list}, repeats={repeats})...")
    rows = []
    for hops in hops_list:
        for peer_cnt in peers_list:
            for rep in range(1, repeats + 1):
                env = os.environ.copy()
                env["RM_P2P_MAX_HOPS"] = str(hops)
                env["RM_P2P_PEERS"] = str(peer_cnt)
                env["RM_P2P_UPDATES"] = str(updates_per_peer)
                proc = subprocess.run(
                    [str(bin_path), "p2p-demo", "G"],
                    cwd=str(REPO),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                parsed: dict = {}
                for line in proc.stdout.splitlines():
                    if line.startswith("SCALE_METRICS,"):
                        for k, v in re.findall(r"(\w+)=([0-9.]+)", line):
                            parsed[k] = float(v) if "." in v else int(v)
                row = {
                    "max_hops": hops,
                    "peers": peer_cnt,
                    "updates_per_peer": updates_per_peer,
                    "repeat": rep,
                    "ok": 1 if proc.returncode == 0 and parsed else 0,
                    "elapsed_ms": parsed.get("elapsed_ms", 0),
                    "generated": parsed.get("generated", 0),
                    "received": parsed.get("received", 0),
                    "forwarded": parsed.get("forwarded", 0),
                    "duplicates": parsed.get("duplicates", 0),
                    "dup_rate": parsed.get("dup_rate", 0.0),
                    "delivery_rate": parsed.get("delivery_rate", 0.0),
                    "mean_p2p_latency_ms": parsed.get("mean_p2p_latency_ms", 0.0),
                    "max_p95_latency_ms": parsed.get("max_p95_latency_ms", 0.0),
                    "fwd_overhead": parsed.get("fwd_overhead", 0.0),
                    "discarded_expired_or_hop": parsed.get("discarded_expired_or_hop", 0),
                }
                rows.append(row)
                print(
                    f"  hops={hops} peers={peer_cnt:2d} rep={rep}: gen={row['generated']} "
                    f"deliv={row['delivery_rate']:.3f} dup_rate={row['dup_rate']:.3f} "
                    f"fwd_overhead={row['fwd_overhead']:.2f} mean_lat={row['mean_p2p_latency_ms']}ms"
                )
    return rows


def run_offline_and_conflicts(
    bin_path: pathlib.Path,
    rm_nodes: str,
    advertise_ip: str,
    repeats: int,
) -> list[dict]:
    """P2-C: Offline reconciliation delay, superseded updates, conflict counts/types & 3-node convergence."""
    print(f"\n[P2-C] Running Offline Reconciliation & Conflict Detection Repeats (repeats={repeats})...")
    env = os.environ.copy()
    env["RM_NODES"] = rm_nodes
    env["RM_CLIENT_BIND"] = advertise_ip
    env["RM_ADVERTISE_HOST"] = advertise_ip
    rows = []

    for rep in range(1, repeats + 1):
        # 1. Offline reconnect + speculative conflict
        p_off = subprocess.run([str(bin_path), "offline"], cwd=str(REPO), env=env, capture_output=True, text=True, timeout=30)
        reconcile_ms = 0.0
        replayed = superseded = conflicts = 0
        conflict_types: list[str] = []
        for line in p_off.stdout.splitlines():
            if line.startswith("OFFLINE_DEMO,RECONCILE_MS="):
                reconcile_ms = float(line.split("=")[1])
            elif line.startswith("OFFLINE_DEMO,REPLAYED="):
                for k, v in re.findall(r"(\w+)=([0-9]+)", line):
                    if k == "REPLAYED":
                        replayed = int(v)
                    elif k == "SUPERSEDED":
                        superseded = int(v)
                    elif k == "CONFLICTS":
                        conflicts = int(v)
            elif line.startswith("LEASE_RECONCILE,") and "Conflict" in line:
                m = re.search(r"type=(\w+)", line)
                if m:
                    conflict_types.append(m.group(1))

        # 2. Concurrent conflict + 3-node view check
        p_conf = subprocess.run([str(bin_path), "conflict"], cwd=str(REPO), env=env, capture_output=True, text=True, timeout=30)
        # 3. Versioned stale-view conflict (v7 vs v8)
        p_scen = subprocess.run([str(bin_path), "lease-scenario"], cwd=str(REPO), env=env, capture_output=True, text=True, timeout=30)

        row = {
            "repeat": rep,
            "offline_ok": 1 if p_off.returncode == 0 else 0,
            "reconcile_ms": round(reconcile_ms, 3),
            "replayed": replayed,
            "superseded": superseded,
            "conflicts": conflicts,
            "conflict_types": ";".join(conflict_types) or "none",
            "concurrent_conflict_ok": 1 if p_conf.returncode == 0 else 0,
            "stale_view_v7_v8_ok": 1 if p_scen.returncode == 0 else 0,
        }
        rows.append(row)
        print(
            f"  rep={rep}: offline_ok={row['offline_ok']} reconcile_ms={row['reconcile_ms']} "
            f"replayed={replayed} superseded={superseded} conflicts={conflicts}({row['conflict_types']}) "
            f"concurrent_ok={row['concurrent_conflict_ok']} v7_v8_ok={row['stale_view_v7_v8_ok']}"
        )
    return rows


def run_lease_bench_sweep(
    bin_path: pathlib.Path,
    rm_nodes: str,
    configs: list[tuple[int, int, int]],
    repeats: int,
) -> list[dict]:
    """P2-D: Paxos resource-lease contention sweep (clients, resources, ops/client)."""
    print(f"\n[P2-D] Running Paxos Lease Contention Sweep (configs={configs}, repeats={repeats})...")
    rows = []
    for clients, resources, ops in configs:
        for rep in range(1, repeats + 1):
            env = os.environ.copy()
            env["RM_NODES"] = rm_nodes
            env["RM_LEASE_CLIENTS"] = str(clients)
            env["RM_LEASE_RESOURCES"] = str(resources)
            env["RM_LEASE_OPS"] = str(ops)
            env["RM_LEASE_HOLD_MS"] = "10"
            proc = subprocess.run(
                [str(bin_path), "lease-bench"],
                cwd=str(REPO),
                env=env,
                capture_output=True,
                text=True,
                timeout=90,
            )
            parsed: dict = {}
            kinds_str = ""
            for line in proc.stdout.splitlines():
                if line.startswith("LEASE_BENCH,"):
                    km = re.search(r"conflict_kinds=(\{[^}]*\})", line)
                    if km:
                        kinds_str = km.group(1)
                    for k, v in re.findall(r"(\w+)=([0-9.]+)", line):
                        parsed[k] = float(v) if "." in v else int(v)
            row = {
                "clients": clients,
                "resources": resources,
                "ops_per_client": ops,
                "repeat": rep,
                "ok": 1 if proc.returncode == 0 and parsed else 0,
                "total_ops": parsed.get("ops", 0),
                "confirmed": parsed.get("confirmed", 0),
                "rejected": parsed.get("rejected", 0),
                "pending": parsed.get("pending", 0),
                "duplicate_grants": parsed.get("duplicate_grants", -1),
                "mean_ms": parsed.get("mean_ms", 0.0),
                "p50_ms": parsed.get("p50_ms", 0.0),
                "p95_ms": parsed.get("p95_ms", 0.0),
                "p99_ms": parsed.get("p99_ms", 0.0),
                "throughput_ops": parsed.get("throughput_ops", 0.0),
                "conflict_kinds": kinds_str,
            }
            rows.append(row)
            print(
                f"  clients={clients:2d} res={resources:2d} rep={rep}: ops={row['total_ops']} "
                f"conf={row['confirmed']} rej={row['rejected']} dup_grants={row['duplicate_grants']} "
                f"p95={row['p95_ms']}ms rps={row['throughput_ops']}/s"
            )
    return rows


def run_e2e_repeats(bin_path: pathlib.Path, rm_nodes: str, advertise_ip: str, repeats: int) -> list[dict]:
    """P2-E: Full Phase 1 + Phase 2 End-to-End Flow Repeats."""
    print(f"\n[P2-E] Running Full Phase 1+2 E2E Convergence Repeats (repeats={repeats})...")
    env = os.environ.copy()
    env["RM_NODES"] = rm_nodes
    env["RM_CLIENT_BIND"] = advertise_ip
    env["RM_ADVERTISE_HOST"] = advertise_ip
    rows = []
    for rep in range(1, repeats + 1):
        t0 = time.perf_counter()
        proc = subprocess.run([str(bin_path), "e2e"], cwd=str(REPO), env=env, capture_output=True, text=True, timeout=30)
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        row = {
            "repeat": rep,
            "ok": 1 if proc.returncode == 0 and "E2E_DEMO,OK" in proc.stdout else 0,
            "duration_ms": dur_ms,
            "converged_3_nodes": 1 if "E2E_DEMO,CONVERGENCE,nodes=3" in proc.stdout else 0,
        }
        rows.append(row)
        print(f"  rep={rep}: ok={bool(row['ok'])} duration={dur_ms}ms converged_3_nodes={bool(row['converged_3_nodes'])}")
    return rows


def write_csv(path: pathlib.Path, rows: list[dict]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def build_summary_md(
    out_dir: pathlib.Path,
    rm_nodes: str,
    disc_rows: list[dict],
    p2p_rows: list[dict],
    off_rows: list[dict],
    lease_rows: list[dict],
    e2e_rows: list[dict],
) -> str:
    lines = [
        "# RescueMesh Phase 2 Stress & Parameter Sweep Summary",
        "",
        f"- **Timestamp:** `{time.strftime('%Y-%m-%d %H:%M:%S')}`",
        f"- **Cloud Cluster (`RM_NODES`):** `{rm_nodes}`",
        f"- **Artifacts Directory:** `{out_dir}`",
        "",
        "## 1. Discovery Query Latency & 3-Node Presence Convergence (`discovery_runs.csv`)",
        "",
        "| Users | Repeats | Reg Mean (ms) | Query Mean (ms) | Query Median (ms) | Query P95 (ms) | Query P99 (ms) | 3-Node Convergence |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for u in sorted({r["users"] for r in disc_rows}):
        sub = [r for r in disc_rows if r["users"] == u]
        conv = sum(r["converged"] for r in sub)
        lines.append(
            f"| {u} | {len(sub)} | {statistics.mean(r['reg_mean_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['query_mean_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['query_median_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['query_p95_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['query_p99_ms'] for r in sub):.2f} "
            f"| {conv}/{len(sub)} ({100.0*conv/len(sub):.0f}%) |"
        )

    lines += [
        "",
        "## 2. P2P Dissemination Latency, Duplicate Rate & Forwarding Overhead (`p2p_sweep.csv`)",
        "",
        "| Max Hops | Peers | Repeats | Delivery Rate | Dup Rate | Fwd Overhead | Mean Latency (ms) | Max P95 (ms) |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key in sorted({(r["max_hops"], r["peers"]) for r in p2p_rows}):
        sub = [r for r in p2p_rows if (r["max_hops"], r["peers"]) == key]
        lines.append(
            f"| {key[0]} | {key[1]} | {len(sub)} "
            f"| {statistics.mean(r['delivery_rate'] for r in sub):.3f} "
            f"| {statistics.mean(r['dup_rate'] for r in sub):.3f} "
            f"| {statistics.mean(r['fwd_overhead'] for r in sub):.2f} "
            f"| {statistics.mean(r['mean_p2p_latency_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['max_p95_latency_ms'] for r in sub):.2f} |"
        )

    lines += [
        "",
        "## 3. Offline Reconciliation Delay & Conflict Detection (`offline_reconcile.csv`)",
        "",
        "| Repeats | Offline Pass | Mean Reconcile (ms) | P95 Reconcile (ms) | Superseded/Run | Conflicts/Run | Concurrent Conflict Pass | Stale-View (v7 vs v8) Pass |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    if off_rows:
        rec_vals = [r["reconcile_ms"] for r in off_rows]
        lines.append(
            f"| {len(off_rows)} | {sum(r['offline_ok'] for r in off_rows)}/{len(off_rows)} "
            f"| {statistics.mean(rec_vals):.2f} | {percentile(rec_vals, 0.95):.2f} "
            f"| {statistics.mean(r['superseded'] for r in off_rows):.1f} "
            f"| {statistics.mean(r['conflicts'] for r in off_rows):.1f} "
            f"| {sum(r['concurrent_conflict_ok'] for r in off_rows)}/{len(off_rows)} "
            f"| {sum(r['stale_view_v7_v8_ok'] for r in off_rows)}/{len(off_rows)} |"
        )

    lines += [
        "",
        "## 4. Paxos Resource-Lease Contention & Safety Invariant (`lease_bench_sweep.csv`)",
        "",
        "| Clients | Resources | Repeats | Total Ops/Run | Confirmed | Rejected | Duplicate Grants (Invariant=0) | Mean (ms) | P95 (ms) | P99 (ms) | Throughput (ops/s) |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key in sorted({(r["clients"], r["resources"]) for r in lease_rows}):
        sub = [r for r in lease_rows if (r["clients"], r["resources"]) == key]
        lines.append(
            f"| {key[0]} | {key[1]} | {len(sub)} "
            f"| {statistics.mean(r['total_ops'] for r in sub):.0f} "
            f"| {statistics.mean(r['confirmed'] for r in sub):.0f} "
            f"| {statistics.mean(r['rejected'] for r in sub):.0f} "
            f"| {sum(r['duplicate_grants'] for r in sub)} "
            f"| {statistics.mean(r['mean_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['p95_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['p99_ms'] for r in sub):.2f} "
            f"| {statistics.mean(r['throughput_ops'] for r in sub):.1f} |"
        )

    lines += [
        "",
        "## 5. Full Phase 1 + Phase 2 End-to-End Convergence (`e2e_runs.csv`)",
        "",
        f"- **E2E Pass Rate:** `{sum(r['ok'] for r in e2e_rows)}/{len(e2e_rows)}`",
        f"- **3-Node Lease Convergence Verified:** `{sum(r['converged_3_nodes'] for r in e2e_rows)}/{len(e2e_rows)}`",
        f"- **Mean E2E Duration:** `{statistics.mean(r['duration_ms'] for r in e2e_rows):.1f} ms`" if e2e_rows else "",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="RescueMesh Phase 2 Stress & Parameter Sweep Suite")
    parser.add_argument(
        "--nodes",
        default=os.environ.get("RM_NODES", "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003"),
        help="Cloud nodes string (RM_NODES format)",
    )
    parser.add_argument("--quick", action="store_true", help="Fast verification sweep (fewer repeats/users)")
    parser.add_argument("--auto-cloud", action="store_true", help="Start and stop 3 local cloud nodes automatically")
    parser.add_argument(
        "--only",
        choices=("all", "discovery", "p2p", "offline", "lease", "e2e"),
        default="all",
        help="Run a single Phase 2 sweep category or all (default: all)",
    )
    parser.add_argument("--out", default="", help="Optional output directory name under stress/results/")
    args = parser.parse_args()

    bin_path = resolve_binary()
    nodes = parse_nodes(args.nodes)
    advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for _, h, _ in nodes) else detect_lan_ip()

    tag = f"{args.only}_" if args.only != "all" else ""
    stamp = args.out or f"phase2_{tag}{'quick_' if args.quick else 'lab_'}{time.strftime('%Y%m%d_%H%M%S')}"
    out_dir = RESULTS_ROOT / stamp
    out_dir.mkdir(parents=True, exist_ok=True)

    local_procs: list[subprocess.Popen] = []
    if args.auto_cloud:
        print(f"[Suite] Starting 3 local cloud nodes using {bin_path}...")
        env = os.environ.copy()
        env["RM_NODES"] = args.nodes
        for nid, _, _ in nodes:
            nenv = env.copy()
            nenv["RM_NODE_ID"] = str(nid)
            lf = open(out_dir / f"node{nid}.log", "w", encoding="utf-8")
            local_procs.append(subprocess.Popen([str(bin_path), "node"], cwd=str(REPO), env=nenv, stdout=lf, stderr=subprocess.STDOUT))
        time.sleep(2.5)

    try:
        run_all = args.only == "all"
        disc_rows: list[dict] = []
        p2p_rows: list[dict] = []
        off_rows: list[dict] = []
        lease_rows: list[dict] = []
        e2e_rows: list[dict] = []

        if run_all or args.only == "discovery":
            disc_rows = run_discovery_sweep(
                nodes, [10, 25] if args.quick else [20, 50, 100], repeats=2 if args.quick else 3, advertise_ip=advertise_ip
            )
        if run_all or args.only == "p2p":
            p2p_rows = run_p2p_sweep(
                bin_path,
                hops_list=[1, 3] if args.quick else [1, 2, 3],
                peers_list=[8] if args.quick else [8, 16],
                updates_per_peer=10 if args.quick else 20,
                repeats=2 if args.quick else 3,
            )
        if run_all or args.only == "offline":
            off_rows = run_offline_and_conflicts(bin_path, args.nodes, advertise_ip, repeats=2 if args.quick else 5)
        if run_all or args.only == "lease":
            lease_rows = run_lease_bench_sweep(
                bin_path,
                args.nodes,
                configs=[(8, 8, 15), (16, 4, 15)] if args.quick else [(10, 10, 40), (20, 10, 40), (30, 5, 40)],
                repeats=2 if args.quick else 3,
            )
        if run_all or args.only == "e2e":
            e2e_rows = run_e2e_repeats(bin_path, args.nodes, advertise_ip, repeats=2 if args.quick else 5)

        write_csv(out_dir / "discovery_runs.csv", disc_rows)
        write_csv(out_dir / "p2p_sweep.csv", p2p_rows)
        write_csv(out_dir / "offline_reconcile.csv", off_rows)
        write_csv(out_dir / "lease_bench_sweep.csv", lease_rows)
        write_csv(out_dir / "e2e_runs.csv", e2e_rows)

        summary_md = build_summary_md(out_dir, args.nodes, disc_rows, p2p_rows, off_rows, lease_rows, e2e_rows)
        (out_dir / "PHASE2_SUMMARY.md").write_text(summary_md, encoding="utf-8")
        (out_dir / "meta.json").write_text(
            json.dumps({"rm_nodes": args.nodes, "quick": args.quick, "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S")}, indent=2),
            encoding="utf-8",
        )

        print("\n" + "=" * 72)
        print(summary_md)
        print("=" * 72)
        print(f"PHASE2_SUITE,OK,out_dir={out_dir}")
    finally:
        for p in local_procs:
            try:
                p.terminate()
                p.wait(timeout=2)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass


if __name__ == "__main__":
    main()

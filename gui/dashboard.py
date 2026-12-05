#!/usr/bin/env python3
"""
RescueMesh 6-PC Mission Control Center, Remote Agent & Continuous Campaign Runner.
Zero external dependencies (Python 3 stdlib only).

Usage:
  Host PC (e.g. PC 4 — serves Web UI + Campaign Controller + local Client 1 agent):
      python3 gui/dashboard.py [--port 8080]
  Cloud Server PCs (PC 1, PC 2, PC 3):
      python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 1
      python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 2
      python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 3
  Client Generator PCs (PC 5, PC 6 — run real load & P2 tests on those physical PCs!):
      python3 gui/dashboard.py --join <PAIR_CODE> --role client --slot 5
      python3 gui/dashboard.py --join <PAIR_CODE> --role client --slot 6
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import math
import os
import pathlib
import random
import re
import signal
import socket
import statistics
import string
import struct
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

REPO = pathlib.Path(__file__).resolve().parent.parent
GUI_DIR = pathlib.Path(__file__).resolve().parent
LOG_DIR = REPO / "demo_logs"
RESULTS_ROOT = REPO / "stress" / "results"
LOG_DIR.mkdir(exist_ok=True)
RESULTS_ROOT.mkdir(parents=True, exist_ok=True)


def now_ms() -> int:
    return int(time.time() * 1000)


def detect_lan_ip(target_ip: str = "8.8.8.8", target_port: int = 80) -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((target_ip, target_port))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def encode_pair_code(ip: str, port: int, pin: str) -> str:
    raw = socket.inet_aton(ip) + struct.pack("!H", port) + pin[:2].encode("ascii")
    b32 = base64.b32encode(raw).decode("ascii").rstrip("=")
    return f"RM-{b32[:4]}-{b32[4:8]}-{b32[8:]}"


def decode_pair_code(code: str) -> tuple[str, int, str]:
    clean = code.strip().upper().replace("-", "")
    if clean.startswith("RM"):
        clean = clean[2:]
    pad = "=" * ((8 - len(clean) % 8) % 8)
    raw = base64.b32decode(clean + pad)
    ip = socket.inet_ntoa(raw[:4])
    port = struct.unpack("!H", raw[4:6])[0]
    pin = raw[6:8].decode("ascii")
    return ip, port, pin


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
    return REPO / "target/debug/rescue_mesh"


def ensure_built() -> tuple[bool, str]:
    bin_path = resolve_binary()
    if bin_path.exists():
        return True, str(bin_path)
    proc = subprocess.run(["cargo", "build"], cwd=str(REPO), capture_output=True, text=True)
    if proc.returncode != 0:
        return False, proc.stderr[-2000:]
    return True, str(resolve_binary())


def udp_exchange(
    sock: socket.socket,
    targets: list[tuple[str, int]],
    payload: dict,
    expected_key: str,
    timeout_s: float = 3.0,
    matcher=None,
) -> dict | None:
    raw = json.dumps(payload).encode("utf-8")
    for addr in targets:
        try:
            sock.sendto(raw, addr)
        except Exception:
            pass
    deadline = time.perf_counter() + timeout_s
    while True:
        rem = deadline - time.perf_counter()
        if rem <= 0:
            return None
        sock.settimeout(rem)
        try:
            data, _ = sock.recvfrom(65535)
        except socket.timeout:
            return None
        except Exception:
            continue
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        if expected_key in msg and (matcher is None or matcher(msg[expected_key])):
            return msg[expected_key]


def probe_node_presence(host: str, port: int, advertise_ip: str) -> tuple[bool, int, str]:
    """Query one cloud node across zones 0..3; return (reachable, online_count, hex_digest)."""
    ids: set[str] = set()
    any_ok = False
    for z in range(4):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.bind(("0.0.0.0", 0))
            reply_to = f"{advertise_ip}:{s.getsockname()[1]}"
            res = udp_exchange(
                s,
                [(host, port)],
                {"DiscoveryQuery": {"filter": {"Zone": z}, "reply_to": reply_to}},
                "DiscoveryResult",
                timeout_s=0.45,
            )
            if res is not None:
                any_ok = True
                for p in res.get("peers", []):
                    uid = p.get("user_id")
                    if uid:
                        ids.add(f"{uid}:v{p.get('version', 1)}:z{p.get('zone', 0)}")
        finally:
            s.close()
    if not any_ok:
        return False, 0, "—"
    h = hashlib.sha256(",".join(sorted(ids)).encode("utf-8")).hexdigest()[:8]
    return True, len(ids), f"0x{h}"


def read_host_cpu_pct() -> int:
    try:
        if os.path.exists("/proc/stat"):
            def _read():
                with open("/proc/stat", "r", encoding="utf-8") as f:
                    parts = [int(x) for x in f.readline().split()[1:8]]
                return parts[3] + parts[4], sum(parts)
            i1, t1 = _read()
            time.sleep(0.08)
            i2, t2 = _read()
            dt = max(1, t2 - t1)
            return int(round(100.0 * (1.0 - (i2 - i1) / dt)))
        load1 = os.getloadavg()[0]
        cpus = os.cpu_count() or 4
        return min(100, int(round((load1 / cpus) * 100.0)))
    except Exception:
        return 0


def burn_cpu_background(seconds: int) -> None:
    """Create genuine multi-thread CPU load on this server PC for load-imbalance tests."""
    end = time.time() + max(1, seconds)
    workers = max(2, min(4, (os.cpu_count() or 2)))

    def _spin():
        x = 1.0001
        while time.time() < end:
            for _ in range(10000):
                x = math.sqrt(x * x + 1.00001) % 1e6

    for _ in range(workers):
        threading.Thread(target=_spin, daemon=True).start()


def parse_scenario_metrics(scenario: str, text: str) -> dict:
    m: dict = {}
    for line in text.splitlines():
        if line.startswith("CLIENT_METRICS,"):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0]] = float(kv[1]) if "." in kv[1] else int(kv[1])
            pn = re.search(r"per_node=\{([^}]*)\}", line)
            if pn:
                per_node = {}
                for pair in pn.group(1).split(","):
                    if ":" in pair:
                        k, v = pair.split(":", 1)
                        per_node[k.strip()] = int(v.strip())
                m["per_node"] = per_node
        elif line.startswith("CLIENT_RETRY,"):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0]] = float(kv[1]) if "." in kv[1] else int(kv[1])
        elif line.startswith("LEASE_BENCH,"):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0]] = float(kv[1]) if "." in kv[1] else int(kv[1])
        elif line.startswith("SCALE_METRICS,"):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0]] = float(kv[1]) if "." in kv[1] else int(kv[1])
        elif line.startswith("OFFLINE_DEMO,RECONCILE_MS="):
            m["reconcile_ms"] = float(line.split("=")[1])
        elif line.startswith("OFFLINE_DEMO,REPLAYED="):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0].lower()] = int(kv[1])
        elif "test result: ok." in line:
            tm = re.search(r"(\d+) passed; (\d+) failed", line)
            if tm:
                m["tests_passed"] = int(tm.group(1))
                m["tests_failed"] = int(tm.group(2))
    return m


def execute_rust_task(bin_path: str, task: str, rm_nodes: str, advertise_ip: str, params: dict | None = None) -> tuple[bool, float, str, dict]:
    params = params or {}
    env = os.environ.copy()
    env["RM_NODES"] = rm_nodes
    env["RM_CLIENT_BIND"] = "127.0.0.1" if "127.0.0.1" in rm_nodes else advertise_ip
    env["RM_ADVERTISE_HOST"] = env["RM_CLIENT_BIND"]
    timeout_s = 90

    if task == "client":
        env["RM_SIMULATED_USERS"] = str(params.get("users", 12))
        env["RM_REQUESTS_PER_USER"] = str(params.get("reqs_per_user", 5))
        env["RM_MAX_IN_FLIGHT"] = str(params.get("max_in_flight", 16))
        cmd = [bin_path, "client"]
    elif task == "p2p-demo":
        cmd = [bin_path, "p2p-demo", str(params.get("sub", "all"))]
    elif task == "cargo-test":
        cmd = ["cargo", "test"]
    elif task == "phase2-suite-quick":
        timeout_s = 240
        cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--quick", "--nodes", rm_nodes]
    elif task == "phase2-suite-lab":
        timeout_s = 600
        cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--nodes", rm_nodes]
    elif task.startswith("p2-sweep-"):
        only = task.replace("p2-sweep-", "", 1)
        quick_flag = ["--quick"] if params.get("quick") else []
        timeout_s = 360
        cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--only", only, *quick_flag, "--nodes", rm_nodes]
    elif task in ("discover", "p2p", "offline", "conflict", "e2e", "lease-scenario", "lease-demo", "lease-bench"):
        if task == "lease-bench":
            env["RM_LEASE_CLIENTS"] = str(params.get("lease_clients", 20))
            env["RM_LEASE_OPS"] = str(params.get("lease_ops", 40))
            env["RM_LEASE_RESOURCES"] = str(params.get("lease_resources", 10))
        cmd = [bin_path, task]
    else:
        return False, 0.0, f"Unknown task: {task}", {}

    t0 = time.perf_counter()
    try:
        proc = subprocess.run(cmd, cwd=str(REPO), env=env, capture_output=True, text=True, timeout=timeout_s)
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        out = ((proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")).strip()
        metrics = parse_scenario_metrics(task, out)
        return proc.returncode == 0, dur_ms, out, metrics
    except subprocess.TimeoutExpired:
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return False, dur_ms, f"Timed out after {timeout_s}s", {}
    except Exception as e:
        dur_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return False, dur_ms, f"Error: {e}", {}


class ClientSession:
    """Interactive Campus User with a live UDP P2P listener + local offline queue."""

    def __init__(self, user_id: str, pc_slot: int, role: str, zone: int, capabilities: list[str], advertise_ip: str):
        self.user_id = user_id
        self.pc_slot = pc_slot
        self.role = role
        self.zone = zone
        self.capabilities = capabilities
        self.version = 1
        self.online = True
        self.registered = False
        self.offline_queue: list[dict] = []
        self.superseded_count = 0
        self.inbox: list[dict] = []
        self.plans: list[dict] = []
        self.lease_history: list[dict] = []
        self.seen_msg_ids: set[str] = set()
        self.dup_suppressed = 0
        self.lock = threading.Lock()

        self.p2p_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.p2p_sock.bind(("0.0.0.0", 0))
        self.p2p_port = self.p2p_sock.getsockname()[1]
        self.endpoint = f"{advertise_ip}:{self.p2p_port}"
        self._stop = False
        threading.Thread(target=self._p2p_listener, daemon=True).start()

    def _p2p_listener(self) -> None:
        self.p2p_sock.settimeout(0.5)
        while not self._stop:
            try:
                data, src = self.p2p_sock.recvfrom(65535)
            except socket.timeout:
                continue
            except Exception:
                break
            try:
                wire = json.loads(data.decode("utf-8"))
            except Exception:
                continue
            if "Peer" not in wire:
                continue
            msg = wire["Peer"]["msg"]
            mid = msg.get("msg_id", "")
            with self.lock:
                if not self.online:
                    continue
                if mid in self.seen_msg_ids:
                    self.dup_suppressed += 1
                    continue
                self.seen_msg_ids.add(mid)
                self.inbox.insert(
                    0,
                    {
                        "ts": time.strftime("%H:%M:%S"),
                        "msg_id": mid,
                        "from": msg.get("from_user", "?"),
                        "origin": msg.get("origin", "?"),
                        "zone": msg.get("zone", 0),
                        "hop": msg.get("hop", 0),
                        "ttl_hops": msg.get("ttl_hops", 0),
                        "src": f"{src[0]}:{src[1]}",
                        "payload": msg.get("payload", {}),
                    },
                )
                self.inbox = self.inbox[:40]

    def to_dict(self) -> dict:
        with self.lock:
            return {
                "user_id": self.user_id,
                "pc_slot": self.pc_slot,
                "role": self.role,
                "zone": self.zone,
                "capabilities": list(self.capabilities),
                "endpoint": self.endpoint,
                "version": self.version,
                "online": self.online,
                "registered": self.registered,
                "offline_queue": list(self.offline_queue),
                "superseded_count": self.superseded_count,
                "dup_suppressed": self.dup_suppressed,
                "inbox": list(self.inbox[:20]),
                "plans": list(self.plans[:10]),
                "lease_history": list(self.lease_history[:12]),
            }


class LocalClientWorker:
    """Continuous load generator running on a Client PC (either in-process on PC 4 or via --join on PC 5/6)."""

    def __init__(self, slot: int, advertise_ip: str):
        self.slot = slot
        self.advertise_ip = advertise_ip
        self.lock = threading.Lock()
        self.running = False
        self.rm_nodes = ""
        self.users = 8
        self.reqs_per_user = 10
        self.max_in_flight = 12
        self.req_s = 0.0
        self.p50_ms = 0.0
        self.p95_ms = 0.0
        self.total_ok = 0
        self.total_fail = 0
        self.retried = 0
        self.last_task = ""
        self.last_task_ok: bool | None = None
        self.last_task_ms = 0.0
        self._thread: threading.Thread | None = None

    def start(self, rm_nodes: str, users: int = 8, reqs_per_user: int = 10, max_in_flight: int = 12) -> None:
        with self.lock:
            self.rm_nodes = rm_nodes
            self.users = max(1, users)
            self.reqs_per_user = max(1, reqs_per_user)
            self.max_in_flight = max(1, max_in_flight)
            if self.running:
                return
            self.running = True
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        with self.lock:
            self.running = False

    def reset_stats(self) -> None:
        with self.lock:
            self.req_s = 0.0
            self.p50_ms = 0.0
            self.p95_ms = 0.0
            self.total_ok = 0
            self.total_fail = 0
            self.retried = 0

    def _loop(self) -> None:
        ok, bin_path = ensure_built()
        if not ok:
            self.stop()
            return
        while True:
            with self.lock:
                if not self.running:
                    break
                rm_nodes = self.rm_nodes
                params = {"users": self.users, "reqs_per_user": self.reqs_per_user, "max_in_flight": self.max_in_flight}
            _, _, _, m = execute_rust_task(bin_path, "client", rm_nodes, self.advertise_ip, params)
            with self.lock:
                if m:
                    self.req_s = round(float(m.get("throughput_rps", 0.0)), 1)
                    self.p50_ms = round(float(m.get("median_ms", 0.0)), 1)
                    self.p95_ms = round(float(m.get("p95_ms", 0.0)), 1)
                    self.total_ok += int(m.get("succeeded", 0))
                    self.total_fail += int(m.get("failed", 0))
                    self.retried += int(m.get("retried", 0))
            time.sleep(0.2)

    def telemetry(self) -> dict:
        with self.lock:
            return {
                "status": "sending" if self.running else "idle",
                "req_s": self.req_s,
                "p50_ms": self.p50_ms,
                "p95_ms": self.p95_ms,
                "total_ok": self.total_ok,
                "total_fail": self.total_fail,
                "retried": self.retried,
                "last_task": self.last_task,
                "last_task_ok": self.last_task_ok,
                "last_task_ms": self.last_task_ms,
            }


class ClusterManager:
    def __init__(self, host_ip: str, http_port: int) -> None:
        self.lock = threading.Lock()
        self.host_ip = host_ip
        self.http_port = http_port
        self.pin = "".join(random.choices(string.ascii_uppercase + string.digits, k=2))
        self.pair_code = encode_pair_code(host_ip, http_port, self.pin)

        # 6-PC Fleet: PC 1..3 = Cloud Servers, PC 4..6 = Client Generators
        self.fleet: dict[int, dict] = {
            1: self._make_slot(1, "node", 1, "127.0.0.1", 7001),
            2: self._make_slot(2, "node", 2, "127.0.0.1", 7002),
            3: self._make_slot(3, "node", 3, "127.0.0.1", 7003),
            4: self._make_slot(4, "client", None, host_ip, 0),
            5: self._make_slot(5, "client", None, "127.0.0.1", 0),
            6: self._make_slot(6, "client", None, "127.0.0.1", 0),
        }
        self.fleet[4]["status"] = "idle"
        self.fleet[4]["mode"] = "host"
        self.fleet[4]["last_event"] = "Host UI + Client 1 ready"

        self.procs: dict[int, subprocess.Popen] = {}
        self.log_files: dict[int, object] = {}
        self.muted_until: dict[int, float] = {}
        self.agent_cmds: dict[int, list[dict]] = {i: [] for i in range(1, 7)}
        self.agent_task_results: dict[str, dict] = {}
        self.clients: dict[str, ClientSession] = {}
        self.local_client_worker = LocalClientWorker(4, host_ip)

        self.settings = {
            "policy": "weighted",
            "fail_inject": False,
            "fail_period_s": 10,
            "fail_max_s": 4,
            "work_iters": 0,
            "load_users": 8,
            "load_reqs": 10,
        }

        self.runs: list[dict] = []
        self.events: list[dict] = []
        self.active_run: dict | None = None
        self.scenario_results: dict[str, dict] = {}

        # Continuous Campaign state
        self.campaign: dict = {
            "running": False,
            "cycle": 0,
            "stage": "idle",
            "duration_min": 150,
            "started_at": 0.0,
            "ends_at": 0.0,
            "pass_count": 0,
            "fail_count": 0,
            "out_dir": "",
            "history": [],
            "total_lease_ops": 0,
            "total_dup_grants": 0,
        }
        self._campaign_stop = threading.Event()

        # Background probe thread for live 3-node presence digests & convergence
        self.convergence = {
            "servers_ready": 0,
            "clients_active": 1,
            "presence_converged": False,
            "leases_safe": True,
        }
        threading.Thread(target=self._monitor_loop, daemon=True).start()

    @staticmethod
    def _make_slot(slot: int, role: str, node_id: int | None, host: str, port: int) -> dict:
        return {
            "slot": slot,
            "label": f"PC {slot}",
            "role": role,
            "node_id": node_id,
            "host": host,
            "port": port,
            "mode": "local",
            "status": "stopped" if role == "node" else "idle",
            "pid": None,
            "cpu_pct": 0,
            "p2_online": 0,
            "pres_digest": "—",
            "mute_left_s": 0,
            "req_s": 0.0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "total_ok": 0,
            "total_fail": 0,
            "retried": 0,
            "last_task": "",
            "last_task_ok": None,
            "last_task_ms": 0.0,
            "last_event": "",
            "last_hb": 0.0,
        }

    def cloud_slots(self) -> list[dict]:
        nodes = [f for f in self.fleet.values() if f["role"] == "node"]
        nodes.sort(key=lambda x: x.get("node_id") or x["slot"])
        return nodes[:3]

    def client_slots(self) -> list[dict]:
        cls = [f for f in self.fleet.values() if f["role"] == "client"]
        cls.sort(key=lambda x: x["slot"])
        return cls

    def cloud_targets(self) -> list[tuple[str, int]]:
        with self.lock:
            return [(n["host"], int(n["port"])) for n in self.cloud_slots()]

    def rm_nodes_str(self) -> str:
        nodes = self.cloud_slots()
        return ",".join(f"{n['node_id'] or idx+1}@{n['host']}:{n['port']}" for idx, n in enumerate(nodes))

    def push_event(self, kind: str, source: str, message: str, level: str = "info") -> None:
        with self.lock:
            self.events.append(
                {"ts": time.strftime("%H:%M:%S"), "kind": kind, "source": source, "message": message, "level": level}
            )
            if len(self.events) > 250:
                self.events = self.events[-250:]

    def _monitor_loop(self) -> None:
        """Periodically probe all 3 cloud servers for presence count, digest, and convergence."""
        while True:
            try:
                with self.lock:
                    cloud = [dict(c) for c in self.cloud_slots()]
                    local_t = self.local_client_worker.telemetry()
                    self.fleet[4].update(local_t)
                    self.fleet[4]["last_hb"] = time.time()

                adv_ip = "127.0.0.1" if all(c["host"] == "127.0.0.1" for c in cloud) else self.host_ip
                digests = []
                ready_cnt = 0
                for c in cloud:
                    slot = c["slot"]
                    nid = c.get("node_id") or slot
                    with self.lock:
                        p = self.procs.get(nid)
                        is_local = self.fleet[slot]["mode"] == "local"
                        mute_left = max(0, int(round(self.muted_until.get(slot, 0) - time.time())))
                        if is_local:
                            self.fleet[slot]["pid"] = p.pid if (p and p.poll() is None) else None
                            self.fleet[slot]["mute_left_s"] = mute_left

                    if mute_left > 0:
                        with self.lock:
                            self.fleet[slot]["status"] = "muted"
                        continue

                    reachable, p2_cnt, dig = probe_node_presence(c["host"], int(c["port"]), adv_ip)
                    with self.lock:
                        if reachable:
                            ready_cnt += 1
                            digests.append(dig)
                            if self.fleet[slot]["status"] != "muted":
                                self.fleet[slot]["status"] = "ready"
                            self.fleet[slot]["p2_online"] = p2_cnt
                            self.fleet[slot]["pres_digest"] = dig
                            if is_local:
                                self.fleet[slot]["cpu_pct"] = read_host_cpu_pct()
                        else:
                            if is_local:
                                alive = p is not None and p.poll() is None
                                self.fleet[slot]["status"] = "muted" if alive else "stopped"
                            elif time.time() - self.fleet[slot]["last_hb"] > 8 and self.fleet[slot]["status"] == "ready":
                                self.fleet[slot]["status"] = "muted"
                            self.fleet[slot]["pres_digest"] = "—"

                with self.lock:
                    cl_online = sum(
                        1
                        for f in self.client_slots()
                        if f["mode"] == "host" or (time.time() - f.get("last_hb", 0) < 10)
                    )
                    self.convergence = {
                        "servers_ready": ready_cnt,
                        "clients_active": max(1, cl_online),
                        "presence_converged": ready_cnt == 3 and len(set(digests)) == 1,
                        "leases_safe": self.campaign["total_dup_grants"] == 0,
                    }
            except Exception:
                pass
            time.sleep(2.0)

    # -------- Pairing & Remote Agent Heartbeat --------

    def register_remote_pc(self, pin: str, slot: int, role: str, host: str, port: int) -> tuple[bool, str]:
        with self.lock:
            if pin.strip().upper() != self.pin:
                return False, "Invalid cluster PIN"
            if slot not in self.fleet:
                return False, "slot must be 1..6"
            role = "node" if role == "node" else "client"
            node_id = None
            if role == "node":
                used = {f["node_id"] for s, f in self.fleet.items() if s != slot and f["role"] == "node" and f["node_id"]}
                cur = self.fleet[slot].get("node_id")
                node_id = cur if cur in (1, 2, 3) else next((i for i in (1, 2, 3) if i not in used), 1)
                port = port or (7000 + node_id)
            self.fleet[slot].update(
                {
                    "role": role,
                    "node_id": node_id,
                    "host": host,
                    "port": port,
                    "mode": "remote",
                    "status": "paired" if role == "node" else "idle",
                    "last_hb": time.time(),
                    "last_event": f"Paired {host} as {role}" + (f" #{node_id}" if node_id else ""),
                }
            )
            rm_nodes = self.rm_nodes_str()
        self.push_event("PAIR", f"PC {slot}", f"Paired {host} as {role}" + (f" (Server {node_id})" if node_id else ""), "ok")
        return True, rm_nodes

    def handle_agent_heartbeat(self, body: dict) -> dict:
        slot = int(body.get("slot", 0))
        with self.lock:
            if slot in self.fleet:
                f = self.fleet[slot]
                f["last_hb"] = time.time()
                for k in (
                    "pid", "status", "cpu_pct", "mute_left_s", "last_event",
                    "req_s", "p50_ms", "p95_ms", "total_ok", "total_fail", "retried",
                    "last_task", "last_task_ok", "last_task_ms",
                ):
                    if k in body and body[k] is not None:
                        f[k] = body[k]
            if "task_result" in body and body["task_result"]:
                tr = body["task_result"]
                self.agent_task_results[tr["task_id"]] = tr
            cmds = list(self.agent_cmds.get(slot, []))
            self.agent_cmds[slot] = []
            rm_nodes = self.rm_nodes_str()
        return {"ok": True, "commands": cmds, "rm_nodes": rm_nodes}

    def queue_server_action(self, slot: int, action: str, seconds: int = 0) -> tuple[bool, str]:
        with self.lock:
            if slot not in self.fleet or self.fleet[slot]["role"] != "node":
                return False, f"PC {slot} is not a cloud server"
            is_local = self.fleet[slot]["mode"] == "local"
            nid = self.fleet[slot].get("node_id") or slot
            rm_nodes = self.rm_nodes_str()
            cfg = dict(self.settings)

        if not is_local:
            cmd = {"cmd": action, "seconds": seconds, "rm_nodes": rm_nodes, "policy": cfg["policy"], "fail_inject": cfg["fail_inject"]}
            with self.lock:
                self.agent_cmds[slot].append(cmd)
                if action == "mute":
                    self.muted_until[slot] = time.time() + seconds
                    self.fleet[slot]["status"] = "muted"
                    self.fleet[slot]["mute_left_s"] = seconds
                    self.fleet[slot]["last_event"] = f"MUTED for {seconds}s (SIGSTOP)"
                elif action == "kill":
                    self.fleet[slot]["status"] = "stopped"
                    self.fleet[slot]["last_event"] = "Killed via dashboard"
            self.push_event("FAULT", f"PC {slot}", f"Sent {action} ({seconds}s) to remote Server {nid}", "warn")
            return True, f"Sent {action} to PC {slot}"

        # Local node action
        if action == "mute":
            threading.Thread(target=self._local_mute_node, args=(slot, nid, seconds), daemon=True).start()
            return True, f"Muted local Node {nid} for {seconds}s"
        elif action == "cpu":
            burn_cpu_background(seconds or 25)
            self.push_event("LOAD", f"PC {slot}", f"Injected CPU burn ({seconds}s) on Node {nid}", "warn")
            return True, f"CPU burn {seconds}s started"
        elif action == "kill":
            with self.lock:
                p = self.procs.pop(nid, None)
                if p:
                    try:
                        p.kill()
                    except Exception:
                        pass
                self.fleet[slot]["status"] = "stopped"
                self.fleet[slot]["pid"] = None
                self.fleet[slot]["last_event"] = "Killed via dashboard"
            self.push_event("FAULT", f"PC {slot}", f"Killed local Node {nid}", "err")
            return True, f"Killed Node {nid}"
        elif action == "restart":
            ok, bin_or_err = ensure_built()
            if not ok:
                return False, bin_or_err
            self._start_single_local_node(slot, nid, bin_or_err, rm_nodes, cfg)
            self.push_event("CLUSTER", f"PC {slot}", f"Restarted local Node {nid}", "ok")
            return True, f"Restarted Node {nid}"
        return False, f"Unknown action {action}"

    def _local_mute_node(self, slot: int, nid: int, seconds: int) -> None:
        with self.lock:
            p = self.procs.get(nid)
            if not p or p.poll() is not None:
                return
            self.muted_until[slot] = time.time() + seconds
            self.fleet[slot]["status"] = "muted"
            self.fleet[slot]["mute_left_s"] = seconds
            self.fleet[slot]["last_event"] = f"MUTED for {seconds}s (SIGSTOP)"
        self.push_event("FAULT", f"PC {slot}", f"Server {nid} frozen (SIGSTOP) for {seconds}s", "warn")
        try:
            os.kill(p.pid, signal.SIGSTOP)
        except Exception:
            return
        time.sleep(max(1, seconds))
        try:
            os.kill(p.pid, signal.SIGCONT)
        except Exception:
            pass
        with self.lock:
            self.muted_until.pop(slot, None)
            self.fleet[slot]["mute_left_s"] = 0
            self.fleet[slot]["status"] = "ready"
            self.fleet[slot]["last_event"] = "Revived (SIGCONT) & syncing"
        self.push_event("RECOVER", f"PC {slot}", f"Server {nid} revived (SIGCONT) after {seconds}s mute", "ok")

    def _start_single_local_node(self, slot: int, nid: int, bin_path: str, rm_nodes: str, cfg: dict) -> None:
        with self.lock:
            old = self.procs.pop(nid, None)
            if old:
                try:
                    old.terminate()
                    old.wait(timeout=1.5)
                except Exception:
                    try:
                        old.kill()
                    except Exception:
                        pass
            env = os.environ.copy()
            env["RM_NODES"] = rm_nodes
            env["RM_NODE_ID"] = str(nid)
            env["RM_POLICY"] = str(cfg.get("policy", "weighted"))
            env["RM_PLAN_WORK_ITERS"] = str(cfg.get("work_iters", 0))
            if cfg.get("fail_inject"):
                env["RM_FAIL_INJECT"] = "1"
                env["RM_FAIL_PERIOD_S"] = str(cfg.get("fail_period_s", 10))
                env["RM_FAIL_MAX_S"] = str(cfg.get("fail_max_s", 4))
            lf = open(LOG_DIR / f"node{nid}.log", "w", encoding="utf-8")
            p = subprocess.Popen([bin_path, "node"], cwd=str(REPO), env=env, stdout=lf, stderr=subprocess.STDOUT)
            self.procs[nid] = p
            self.log_files[nid] = lf
            self.fleet[slot].update({"status": "ready", "pid": p.pid, "last_event": f"Listening :{self.fleet[slot]['port']}"})

    def update_fleet(self, items: list[dict]) -> None:
        with self.lock:
            next_nid = 1
            for item in items:
                slot = int(item["slot"])
                if slot not in self.fleet:
                    continue
                role = "node" if item.get("role") == "node" else "client"
                host = str(item.get("host", "127.0.0.1")).strip() or "127.0.0.1"
                port = int(item.get("port", 0))
                node_id = None
                if role == "node":
                    node_id = int(item.get("node_id") or next_nid)
                    next_nid += 1
                    if port == 0:
                        port = 7000 + node_id
                self.fleet[slot].update({"label": str(item.get("label") or f"PC {slot}"), "role": role, "node_id": node_id, "host": host, "port": port})
        self.push_event("FLEET", "cluster", f"Updated 6-PC topology · RM_NODES={self.rm_nodes_str()}", "info")

    def start_local_cluster(self, settings: dict | None = None) -> tuple[bool, str]:
        ok, bin_or_err = ensure_built()
        if not ok:
            return False, f"Build failed:\n{bin_or_err}"
        self.stop_local_cluster()
        with self.lock:
            if settings:
                self.settings.update(settings)
            for idx, entry in enumerate(self.cloud_slots()):
                nid = entry["node_id"] or (idx + 1)
                entry["node_id"] = nid
                entry["host"] = "127.0.0.1"
                entry["port"] = 7000 + nid
                entry["mode"] = "local"
            rm_nodes = self.rm_nodes_str()
            cfg = dict(self.settings)
            cloud = [(e["slot"], e["node_id"]) for e in self.cloud_slots()]

        for slot, nid in cloud:
            self._start_single_local_node(slot, nid, bin_or_err, rm_nodes, cfg)
        self.push_event("CLUSTER", "host", f"Started 3 local cloud nodes (policy={cfg['policy']})", "ok")
        return True, "3 local cloud nodes started"

    def stop_local_cluster(self) -> None:
        with self.lock:
            for nid, p in list(self.procs.items()):
                try:
                    p.terminate()
                    p.wait(timeout=1.5)
                except Exception:
                    try:
                        p.kill()
                    except Exception:
                        pass
            self.procs.clear()
            for lf in self.log_files.values():
                try:
                    lf.close()
                except Exception:
                    pass
            self.log_files.clear()
            for entry in self.fleet.values():
                if entry["role"] == "node" and entry["mode"] == "local":
                    entry["status"] = "stopped"
                    entry["pid"] = None
        self.push_event("CLUSTER", "host", "Stopped local cloud nodes", "warn")

    def restart_all_servers(self, settings: dict | None = None) -> tuple[bool, str]:
        with self.lock:
            if settings:
                self.settings.update(settings)
            slots = [c["slot"] for c in self.cloud_slots()]
        for s in slots:
            self.queue_server_action(s, "restart")
        return True, "Restart command dispatched to all 3 cloud servers"

    def start_all_clients(self, users: int = 8, reqs: int = 10) -> tuple[bool, str]:
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, err
        with self.lock:
            rm_nodes = self.rm_nodes_str()
            self.settings["load_users"] = users
            self.settings["load_reqs"] = reqs
            c_slots = [dict(c) for c in self.client_slots()]
        for c in c_slots:
            if c["mode"] == "host":
                self.local_client_worker.start(rm_nodes, users, reqs, max(users, 12))
            elif c["mode"] == "remote":
                with self.lock:
                    self.agent_cmds[c["slot"]].append({"cmd": "start_load", "users": users, "reqs_per_user": reqs, "max_in_flight": max(users, 12), "rm_nodes": rm_nodes})
        self.push_event("LOAD", "clients", f"Started continuous load on all active Client PCs ({users} users × {reqs} reqs/batch)", "ok")
        return True, "Started all clients"

    def stop_all_clients(self) -> None:
        self.local_client_worker.stop()
        with self.lock:
            for c in self.client_slots():
                if c["mode"] == "remote":
                    self.agent_cmds[c["slot"]].append({"cmd": "stop_load"})
        self.push_event("LOAD", "clients", "Stopped continuous client load", "warn")

    def reset_client_stats(self) -> None:
        self.local_client_worker.reset_stats()
        with self.lock:
            for c in self.client_slots():
                c.update({"req_s": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "total_ok": 0, "total_fail": 0, "retried": 0})
                if c["mode"] == "remote":
                    self.agent_cmds[c["slot"]].append({"cmd": "reset_stats"})

    def _ensure_cloud_running(self) -> tuple[bool, str]:
        with self.lock:
            any_running = any(p.poll() is None for p in self.procs.values())
            any_remote = any(f["role"] == "node" and f["mode"] == "remote" for f in self.fleet.values())
        if not any_running and not any_remote:
            ok, msg = self.start_local_cluster()
            if not ok:
                return False, msg
            time.sleep(2.2)
        return True, ""

    # -------- Dispatch Task to a Specific Client PC (PC 4, PC 5, or PC 6) --------

    def dispatch_client_task(self, slot: int, task: str, params: dict | None = None, wait: bool = False) -> tuple[bool, dict]:
        params = params or {}
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, {"error": err}
        with self.lock:
            c = self.fleet.get(slot)
            is_remote = c is not None and c["mode"] == "remote" and (time.time() - c.get("last_hb", 0) < 12)
            rm_nodes = self.rm_nodes_str()

        if is_remote:
            task_id = f"t-{slot}-{now_ms()}"
            with self.lock:
                self.agent_cmds[slot].append({"cmd": "run_task", "task_id": task_id, "task": task, "params": params, "rm_nodes": rm_nodes})
            if not wait:
                self.push_event("CLIENT_TASK", f"PC {slot}", f"Dispatched {task} to remote PC {slot}", "info")
                return True, {"dispatched": True, "task_id": task_id}
            deadline = time.time() + 120
            while time.time() < deadline:
                with self.lock:
                    res = self.agent_task_results.pop(task_id, None)
                if res is not None:
                    return bool(res.get("ok")), res
                time.sleep(0.3)
            return False, {"ok": False, "duration_ms": 120000, "output": f"PC {slot} timed out on {task}", "metrics": {}}

        # Execute on Host PC (PC 4)
        ok_b, bin_path = ensure_built()
        if not ok_b:
            return False, {"ok": False, "duration_ms": 0, "output": bin_path, "metrics": {}}
        adv_ip = "127.0.0.1" if "127.0.0.1" in rm_nodes else self.host_ip
        passed, dur_ms, out, metrics = execute_rust_task(bin_path, task, rm_nodes, adv_ip, params)
        with self.lock:
            if slot in self.fleet:
                self.fleet[slot].update({"last_task": task, "last_task_ok": passed, "last_task_ms": dur_ms})
        return passed, {"ok": passed, "duration_ms": dur_ms, "output": out, "metrics": metrics}

    # -------- Continuous Automated Campaign Engine --------

    def start_campaign(self, duration_min: float = 150.0) -> tuple[bool, str]:
        with self.lock:
            if self.campaign["running"]:
                return False, "Campaign is already running"
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, err

        stamp = f"campaign_{time.strftime('%Y%m%d_%H%M%S')}"
        out_dir = RESULTS_ROOT / stamp
        out_dir.mkdir(parents=True, exist_ok=True)
        now = time.time()
        self._campaign_stop.clear()
        with self.lock:
            self.campaign = {
                "running": True,
                "cycle": 0,
                "stage": "starting",
                "duration_min": duration_min,
                "started_at": now,
                "ends_at": now + duration_min * 60.0,
                "pass_count": 0,
                "fail_count": 0,
                "out_dir": str(out_dir),
                "history": [],
                "total_lease_ops": 0,
                "total_dup_grants": 0,
            }
        threading.Thread(target=self._campaign_loop, args=(out_dir,), daemon=True).start()
        self.push_event("CAMPAIGN", "controller", f"Started continuous campaign ({duration_min} min) -> {out_dir}", "ok")
        return True, str(out_dir)

    def stop_campaign(self) -> None:
        self._campaign_stop.set()
        self.stop_all_clients()
        with self.lock:
            self.campaign["running"] = False
            self.campaign["stage"] = "stopped"
        self.push_event("CAMPAIGN", "controller", "Campaign stopped by user", "warn")

    def _record_stage(self, out_dir: pathlib.Path, cycle: int, stage: str, pc_label: str, dur_ms: float, passed: bool, detail: str) -> None:
        with self.lock:
            conv = dict(self.convergence)
            fleet_txt = f"{conv['servers_ready']}s / {conv['clients_active']}c"
            conv_txt = "YES" if conv["presence_converged"] else "NO"
            entry = {
                "ts": time.strftime("%H:%M:%S"),
                "cycle": cycle,
                "stage": stage,
                "pc": pc_label,
                "duration_ms": round(dur_ms, 1),
                "fleet": fleet_txt,
                "converged": conv_txt,
                "status": "PASS" if passed else "FAIL",
                "detail": detail[:160],
            }
            self.campaign["history"].insert(0, entry)
            self.campaign["history"] = self.campaign["history"][:120]
            if passed:
                self.campaign["pass_count"] += 1
            else:
                self.campaign["fail_count"] += 1
            hist_path = out_dir / "campaign_stages.csv"
            write_header = not hist_path.exists()
            with open(hist_path, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=list(entry.keys()))
                if write_header:
                    w.writeheader()
                w.writerow(entry)
        self.push_event("CAMPAIGN", stage, f"Cycle {cycle} ({pc_label}): {'PASS' if passed else 'FAIL'} ({round(dur_ms)}ms) {detail[:80]}", "ok" if passed else "err")

    def _write_campaign_summary(self, out_dir: pathlib.Path) -> None:
        with self.lock:
            c = dict(self.campaign)
            rm_nodes = self.rm_nodes_str()
            cl = [dict(x) for x in self.client_slots()]
        elapsed_min = round((time.time() - c["started_at"]) / 60.0, 2) if c["started_at"] else 0.0
        total_ok = sum(x["total_ok"] for x in cl)
        total_fail = sum(x["total_fail"] for x in cl)
        md = "\n".join(
            [
                "# RescueMesh Continuous Campaign Summary",
                "",
                f"- **Cluster (`RM_NODES`):** `{rm_nodes}`",
                f"- **Cycles Completed:** `{c['cycle']}` | **Elapsed:** `{elapsed_min} min`",
                f"- **Stage Results:** `PASS={c['pass_count']}`, `FAIL={c['fail_count']}`",
                f"- **Phase 1 Client Requests Completed (PC 4–6):** `total_ok={total_ok}`, `total_fail={total_fail}`",
                f"- **Paxos Lease Ops Executed:** `total_ops={c['total_lease_ops']}`, `duplicate_grants={c['total_dup_grants']}` (Safety Invariant = 0)",
                f"- **Stage CSV:** `{out_dir / 'campaign_stages.csv'}`",
                "",
            ]
        )
        (out_dir / "CAMPAIGN_SUMMARY.md").write_text(md, encoding="utf-8")

    def _campaign_loop(self, out_dir: pathlib.Path) -> None:
        try:
            # Start continuous background load on all connected client PCs
            self.start_all_clients(self.settings["load_users"], self.settings["load_reqs"])
            cycle = 0
            while not self._campaign_stop.is_set():
                with self.lock:
                    if time.time() >= self.campaign["ends_at"]:
                        break
                    cycle += 1
                    self.campaign["cycle"] = cycle
                    active_clients = [
                        f["slot"] for f in self.client_slots()
                        if f["mode"] == "host" or (time.time() - f.get("last_hb", 0) < 12)
                    ] or [4]
                    server_slots = [f["slot"] for f in self.cloud_slots()]

                def pick_client(offset: int) -> int:
                    return active_clients[(cycle + offset) % len(active_clients)]

                # Stage 1: Discovery & 3-Node Presence Convergence Sweep
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p2-discovery"
                pc = pick_client(0)
                ok, res = self.dispatch_client_task(pc, "p2-sweep-discovery", {"quick": True}, wait=True)
                self._record_stage(out_dir, cycle, "p2-discovery", f"PC {pc}", res.get("duration_ms", 0), ok, "20/25 users 3-node presence convergence")

                # Stage 2: Direct P2P Exchange
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p2-direct-p2p"
                pc = pick_client(1)
                ok, res = self.dispatch_client_task(pc, "p2p", {}, wait=True)
                self._record_stage(out_dir, cycle, "p2-direct-p2p", f"PC {pc}", res.get("duration_ms", 0), ok, "Direct UDP P2P peer exchange")

                # Stage 3: P2P Bounded Dissemination & Dedup (A-G)
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p2-dissemination"
                pc = pick_client(2)
                ok, res = self.dispatch_client_task(pc, "p2p-demo", {"sub": "all"}, wait=True)
                m = res.get("metrics", {})
                detail = f"deliv={m.get('delivery_rate', 1.0)} dup_rate={m.get('dup_rate', 0)} fwd_ovh={m.get('fwd_overhead', 0)}"
                self._record_stage(out_dir, cycle, "p2-dissemination", f"PC {pc}", res.get("duration_ms", 0), ok, detail)

                # Stage 4: Paxos Lease Contention Bench (simultaneously across active Client PCs!)
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p2-lease-bench"
                pc = pick_client(0)
                ok, res = self.dispatch_client_task(pc, "lease-bench", {"lease_clients": 25, "lease_ops": 40, "lease_resources": 8}, wait=True)
                m = res.get("metrics", {})
                with self.lock:
                    self.campaign["total_lease_ops"] += int(m.get("ops", 0))
                    self.campaign["total_dup_grants"] += int(m.get("duplicate_grants", 0))
                detail = f"ops={m.get('ops', 0)} rps={m.get('throughput_ops', 0)}/s p95={m.get('p95_ms', 0)}ms dup_grants={m.get('duplicate_grants', 0)}"
                self._record_stage(out_dir, cycle, "p2-lease-bench", f"PC {pc}", res.get("duration_ms", 0), ok and int(m.get("duplicate_grants", 0)) == 0, detail)

                # Stage 5: Offline Queue & Conflict Reconciliation + Stale View v7 vs v8
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p2-offline-conflict"
                pc = pick_client(1)
                ok1, r1 = self.dispatch_client_task(pc, "offline", {}, wait=True)
                ok2, r2 = self.dispatch_client_task(pc, "lease-scenario", {}, wait=True)
                m1 = r1.get("metrics", {})
                self._record_stage(
                    out_dir, cycle, "p2-offline-conflict", f"PC {pc}",
                    r1.get("duration_ms", 0) + r2.get("duration_ms", 0),
                    ok1 and ok2,
                    f"reconcile={m1.get('reconcile_ms', 0)}ms conflicts={m1.get('conflicts', 0)} v7_vs_v8={'ok' if ok2 else 'fail'}",
                )

                # Stage 6: Server Mute Failover (12s real SIGSTOP freeze) + Quorum Survival + Recovery
                if self._campaign_stop.is_set():
                    break
                victim = server_slots[(cycle - 1) % len(server_slots)]
                with self.lock:
                    self.campaign["stage"] = f"mute-failover (PC {victim})"
                t0 = time.perf_counter()
                self.queue_server_action(victim, "mute", 12)
                time.sleep(2.5)  # let peers detect mute
                pc = pick_client(2)
                ok_surv, r_surv = self.dispatch_client_task(pc, "lease-bench", {"lease_clients": 10, "lease_ops": 20, "lease_resources": 5}, wait=True)
                ms = r_surv.get("metrics", {})
                with self.lock:
                    self.campaign["total_lease_ops"] += int(ms.get("ops", 0))
                    self.campaign["total_dup_grants"] += int(ms.get("duplicate_grants", 0))
                # Wait for victim to unmute & rejoin
                rem_mute = max(1.0, 14.5 - (time.perf_counter() - t0))
                self._campaign_stop.wait(rem_mute)
                dur_ms = (time.perf_counter() - t0) * 1000.0
                self._record_stage(
                    out_dir, cycle, "mute-12s-failover", f"PC {victim}", dur_ms,
                    ok_surv and int(ms.get("duplicate_grants", 0)) == 0,
                    f"victim=PC{victim} survived_ops={ms.get('ops', 0)} dup_grants={ms.get('duplicate_grants', 0)}",
                )

                # Stage 7: Full Phase 1 + Phase 2 End-to-End Convergence Check
                if self._campaign_stop.is_set():
                    break
                with self.lock:
                    self.campaign["stage"] = "p1+p2-full-e2e"
                pc = pick_client(0)
                ok, res = self.dispatch_client_task(pc, "e2e", {}, wait=True)
                self._record_stage(out_dir, cycle, "p1+p2-full-e2e", f"PC {pc}", res.get("duration_ms", 0), ok, "Full 5-stage E2E + 3-node convergence")

                self._write_campaign_summary(out_dir)
                self._campaign_stop.wait(2.0)
        finally:
            self.stop_all_clients()
            self._write_campaign_summary(out_dir)
            with self.lock:
                self.campaign["running"] = False
                self.campaign["stage"] = "completed"
            self.push_event("CAMPAIGN", "controller", f"Campaign finished · Summary saved to {out_dir / 'CAMPAIGN_SUMMARY.md'}", "ok")

    # -------- Interactive Campus Client Portal APIs --------

    def client_register(self, body: dict) -> tuple[bool, dict]:
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, {"error": err}
        user_id = str(body.get("user_id", "")).strip() or f"user-{now_ms()%10000}"
        pc_slot = int(body.get("pc_slot", 4))
        role = str(body.get("role", "VolunteerResponder"))
        zone = int(body.get("zone", 0))
        caps = body.get("capabilities") or ["Medical"]
        targets = self.cloud_targets()
        advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for h, _ in targets) else self.host_ip

        with self.lock:
            sess = self.clients.get(user_id)
            if sess is None:
                sess = ClientSession(user_id, pc_slot, role, zone, caps, advertise_ip)
                self.clients[user_id] = sess
            else:
                sess.pc_slot = pc_slot
                sess.role = role
                sess.zone = zone
                sess.capabilities = caps
                sess.version += 1
                sess.online = True

        t = now_ms()
        op_id = f"reg-{user_id}-{t}"
        req_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        req_sock.bind(("0.0.0.0", 0))
        reply_to = f"{advertise_ip}:{req_sock.getsockname()[1]}"
        record = {
            "user_id": user_id, "role": role, "zone": zone, "capabilities": caps,
            "resources": [], "endpoint": sess.endpoint, "lease_until_ms": t + 120_000,
            "version": sess.version, "op_id": op_id,
        }
        ack = udp_exchange(
            req_sock, targets, {"PresenceRegister": {"record": record, "reply_to": reply_to}},
            "PresenceAck", timeout_s=4.0, matcher=lambda a: a.get("user_id") == user_id and a.get("op_id") == op_id,
        )
        req_sock.close()
        if not ack:
            return False, {"error": "Timed out waiting for PresenceAck from cloud"}
        with sess.lock:
            sess.registered = True
        self.push_event("PRESENCE", user_id, f"Registered on PC {pc_slot} · Zone {zone} · {ack.get('status')}", "ok")
        return True, {"status": ack.get("status"), "client": sess.to_dict()}

    def client_toggle_offline(self, user_id: str, go_online: bool) -> tuple[bool, dict]:
        with self.lock:
            sess = self.clients.get(user_id)
        if not sess:
            return False, {"error": f"Client '{user_id}' not registered yet"}
        if not go_online:
            with sess.lock:
                sess.online = False
            self.push_event("OFFLINE", user_id, "Disconnected — queuing locally", "warn")
            return True, {"replayed": [], "client": sess.to_dict()}

        with sess.lock:
            sess.online = True
            queued = list(sess.offline_queue)
            sess.offline_queue.clear()
        targets = self.cloud_targets()
        advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for h, _ in targets) else self.host_ip
        req_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        req_sock.bind(("0.0.0.0", 0))
        reply_to = f"{advertise_ip}:{req_sock.getsockname()[1]}"
        op_id = f"renew-{user_id}-{now_ms()}"
        ack = udp_exchange(
            req_sock, targets,
            {"PresenceRenew": {"user_id": user_id, "version": sess.version, "lease_until_ms": now_ms() + 120_000, "op_id": op_id, "reply_to": reply_to}},
            "PresenceAck", timeout_s=3.5, matcher=lambda a: a.get("user_id") == user_id and a.get("op_id") == op_id,
        )
        req_sock.close()
        replayed = []
        for item in queued:
            if item["kind"] == "p2p":
                ok_p, res_p = self.client_send_p2p(user_id, item["target_endpoint"], item["incident_id"], item["text"], item["zone"], force_online=True)
                replayed.append({"kind": "p2p", "ok": ok_p, "detail": res_p})
            elif item["kind"] == "lease_claim":
                ok_l, res_l = self.client_lease(user_id, "claim", item["resource"], 60000, 0, force_online=True)
                replayed.append({"kind": "lease_claim", "resource": item["resource"], "ok": ok_l, "detail": res_l})
        self.push_event("RECONNECT", user_id, f"Reconnected, replayed {len(replayed)} queued ops", "ok")
        return True, {"renew": ack, "replayed": replayed, "client": sess.to_dict()}

    def client_report_incident(self, body: dict) -> tuple[bool, dict]:
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, {"error": err}
        user_id = str(body.get("user_id", "campus-user"))
        category = str(body.get("category", "MedicalTechnicalAssistance"))
        zone = int(body.get("zone", 0))
        severity = max(1, min(5, int(body.get("severity", 4))))
        t = now_ms()
        req_id = f"ui-{user_id}-{t}"
        inc_id = str(body.get("incident_id") or f"inc-{t % 100000}")
        targets = self.cloud_targets()
        advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for h, _ in targets) else self.host_ip
        req_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        req_sock.bind(("0.0.0.0", 0))
        reply_to = f"{advertise_ip}:{req_sock.getsockname()[1]}"
        req = {"request_id": req_id, "incident_id": inc_id, "reporter_id": user_id, "category": category, "location_zone": zone, "severity": severity, "timestamp_ms": t, "status": "Open", "ttl_secs": 600}
        t0 = time.perf_counter()
        reply = udp_exchange(req_sock, targets, {"Request": {"req": req, "reply_to": reply_to}}, "Reply", timeout_s=6.0, matcher=lambda r: r.get("plan", {}).get("request_id") == req_id)
        lat_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        if reply:
            ack_raw = json.dumps({"Ack": {"request_id": req_id}}).encode("utf-8")
            for addr in targets:
                try:
                    req_sock.sendto(ack_raw, addr)
                except Exception:
                    pass
        req_sock.close()
        if not reply:
            return False, {"error": "Cloud timed out waiting for ResponsePlan"}
        plan = reply["plan"]
        entry = {"ts": time.strftime("%H:%M:%S"), "latency_ms": lat_ms, "under_replicated": reply.get("under_replicated", False), "plan": plan}
        self.push_event("INCIDENT", user_id, f"{inc_id} -> Node {plan.get('processed_by_node')} ({lat_ms}ms)", "ok")
        return True, entry

    def client_discover(self, filter_kind: str, filter_val: str) -> tuple[bool, dict]:
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, {"error": err}
        flt = {"Zone": int(filter_val or 0)} if filter_kind == "Zone" else ({"Capability": filter_val or "Medical"} if filter_kind == "Capability" else "All")
        targets = self.cloud_targets()
        advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for h, _ in targets) else self.host_ip
        req_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        req_sock.bind(("0.0.0.0", 0))
        reply_to = f"{advertise_ip}:{req_sock.getsockname()[1]}"
        t0 = time.perf_counter()
        res = udp_exchange(req_sock, targets, {"DiscoveryQuery": {"filter": flt, "reply_to": reply_to}}, "DiscoveryResult", timeout_s=4.0)
        lat_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        req_sock.close()
        if not res:
            return False, {"error": "Discovery query timed out"}
        return True, {"peers": res.get("peers", []), "latency_ms": lat_ms}

    def client_send_p2p(self, user_id: str, target_endpoint: str, incident_id: str, text: str, zone: int, force_online: bool = False) -> tuple[bool, dict]:
        with self.lock:
            sess = self.clients.get(user_id)
        if sess and not sess.online and not force_online:
            with sess.lock:
                before = len(sess.offline_queue)
                sess.offline_queue = [x for x in sess.offline_queue if not (x["kind"] == "p2p" and x["incident_id"] == incident_id)]
                if len(sess.offline_queue) < before:
                    sess.superseded_count += 1
                sess.offline_queue.append({"kind": "p2p", "target_endpoint": target_endpoint, "incident_id": incident_id, "text": text, "zone": zone, "ts": time.strftime("%H:%M:%S")})
            return True, {"queued": True, "client": sess.to_dict()}
        host, port_s = target_endpoint.rsplit(":", 1)
        t = now_ms()
        msg_id = f"p2p-{user_id}-{incident_id}-{t}"
        wire = {"Peer": {"msg": {"msg_id": msg_id, "origin": user_id, "from_user": user_id, "hop": 0, "ttl_hops": 2, "zone": zone, "sent_ms": t, "payload": {"Summary": {"incident_id": incident_id, "text": text}}}}}
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.sendto(json.dumps(wire).encode("utf-8"), (host, int(port_s)))
        s.close()
        self.push_event("P2P", user_id, f"Direct P2P -> {target_endpoint}", "ok")
        return True, {"sent": True, "msg_id": msg_id}

    def client_lease(self, user_id: str, action: str, resource: str, lease_ms: int = 60000, token: int = 0, force_online: bool = False) -> tuple[bool, dict]:
        with self.lock:
            sess = self.clients.get(user_id)
        if sess and not sess.online and action == "claim" and not force_online:
            with sess.lock:
                sess.offline_queue = [x for x in sess.offline_queue if not (x["kind"] == "lease_claim" and x["resource"] == resource)]
                sess.offline_queue.append({"kind": "lease_claim", "resource": resource, "state": "Speculative", "ts": time.strftime("%H:%M:%S")})
            return True, {"speculative": True, "output": f"SPECULATIVE claim queued for {resource} (offline)", "client": sess.to_dict()}
        ok, bin_or_err = ensure_built()
        if not ok:
            return False, {"error": bin_or_err}
        ok2, err2 = self._ensure_cloud_running()
        if not ok2:
            return False, {"error": err2}
        with self.lock:
            rm_nodes = self.rm_nodes_str()
        env = os.environ.copy()
        env["RM_NODES"] = rm_nodes
        env["RM_CLIENT_ID"] = user_id
        args = (
            [bin_or_err, "lease", "claim", resource, str(lease_ms)] if action == "claim"
            else [bin_or_err, "lease", "release", resource, str(token)] if action == "release"
            else [bin_or_err, "lease", "use", resource, str(token)] if action == "use"
            else [bin_or_err, "lease", "query", resource]
        )
        proc = subprocess.run(args, cwd=str(REPO), env=env, capture_output=True, text=True, timeout=15)
        out = ((proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")).strip()
        is_conflict = "Rejected" in out or "held" in out.lower()
        self.push_event("LEASE", user_id, f"{action.upper()} {resource}: {out.splitlines()[0] if out else 'done'}", "warn" if is_conflict else "ok")
        return proc.returncode == 0, {"output": out, "conflict": is_conflict}

    # -------- Single Scenario Runner --------

    def run_scenario(self, scenario: str, params: dict | None = None, slot: int = 4) -> tuple[bool, str]:
        params = params or {}
        with self.lock:
            if self.active_run and self.active_run.get("status") == "running":
                return False, f"Another run ({self.active_run['scenario']}) is currently active"
            run_obj = {"id": f"run-{now_ms()}", "scenario": scenario, "slot": slot, "status": "running", "started_at": time.strftime("%H:%M:%S"), "duration_ms": 0, "output": "", "metrics": {}}
            self.active_run = run_obj

        def _worker():
            passed, res = self.dispatch_client_task(slot, scenario, params, wait=True)
            run_obj["status"] = "passed" if passed else "failed"
            run_obj["duration_ms"] = res.get("duration_ms", 0)
            run_obj["output"] = res.get("output", "")
            run_obj["metrics"] = res.get("metrics", {})
            with self.lock:
                self.scenario_results[scenario] = dict(run_obj)
            self.push_event("SCENARIO", f"PC {slot} · {scenario}", f"{'PASSED' if passed else 'FAILED'} in {run_obj['duration_ms']}ms", "ok" if passed else "err")

        threading.Thread(target=_worker, daemon=True).start()
        return True, run_obj["id"]

    def snapshot_state(self) -> dict:
        with self.lock:
            fleet = [dict(self.fleet[s]) for s in (1, 2, 3, 4, 5, 6)]
            cloud = [f for f in fleet if f["role"] == "node"]
            cloud.sort(key=lambda x: x.get("node_id") or x["slot"])
            cl = [f for f in fleet if f["role"] == "client"]
            cl.sort(key=lambda x: x["slot"])
            camp = dict(self.campaign)
            now = time.time()
            camp["elapsed_s"] = int(max(0, now - camp["started_at"])) if camp["running"] and camp["started_at"] else 0
            camp["left_s"] = int(max(0, camp["ends_at"] - now)) if camp["running"] and camp["ends_at"] else 0
            return {
                "host_ip": self.host_ip,
                "http_port": self.http_port,
                "pin": self.pin,
                "pair_code": self.pair_code,
                "rm_nodes": self.rm_nodes_str(),
                "settings": dict(self.settings),
                "convergence": dict(self.convergence),
                "fleet": fleet,
                "nodes": cloud[:3],
                "client_pcs": cl[:3],
                "clients": [c.to_dict() for c in self.clients.values()],
                "campaign": camp,
                "active_run": dict(self.active_run) if self.active_run else None,
                "scenario_results": dict(self.scenario_results),
                "events": list(self.events[-80:]),
            }


def make_handler(manager: ClusterManager):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _send_json(self, code: int, payload: dict) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0"))
            return json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}

        def do_GET(self):
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                html = (GUI_DIR / "index.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
            elif path == "/api/state":
                self._send_json(200, manager.snapshot_state())
            else:
                self._send_json(404, {"error": "not found"})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                body = self._read_json()
            except Exception as e:
                self._send_json(400, {"error": f"bad json: {e}"})
                return

            if path == "/api/cluster/start":
                ok, msg = manager.start_local_cluster(body.get("settings"))
                self._send_json(200 if ok else 500, {"ok": ok, "message": msg})
            elif path == "/api/cluster/stop":
                manager.stop_local_cluster()
                self._send_json(200, {"ok": True})
            elif path == "/api/cluster/restart_all":
                ok, msg = manager.restart_all_servers(body.get("settings"))
                self._send_json(200 if ok else 500, {"ok": ok, "message": msg})
            elif path == "/api/server/action":
                ok, msg = manager.queue_server_action(int(body.get("slot", 1)), str(body.get("action", "")), int(body.get("seconds", 0)))
                self._send_json(200 if ok else 400, {"ok": ok, "message": msg})
            elif path == "/api/clients/start_all":
                ok, msg = manager.start_all_clients(int(body.get("users", 8)), int(body.get("reqs", 10)))
                self._send_json(200 if ok else 500, {"ok": ok, "message": msg})
            elif path == "/api/clients/stop_all":
                manager.stop_all_clients()
                self._send_json(200, {"ok": True})
            elif path == "/api/clients/reset":
                manager.reset_client_stats()
                self._send_json(200, {"ok": True})
            elif path == "/api/campaign/start":
                ok, info = manager.start_campaign(float(body.get("duration_min", 150)))
                self._send_json(200 if ok else 409, {"ok": ok, "info": info})
            elif path == "/api/campaign/stop":
                manager.stop_campaign()
                self._send_json(200, {"ok": True})
            elif path == "/api/fleet":
                manager.update_fleet(body.get("fleet", []))
                self._send_json(200, {"ok": True, "rm_nodes": manager.rm_nodes_str()})
            elif path == "/api/pair":
                reported = str(body.get("host") or "").strip()
                client_ip = self.client_address[0]
                use_host = client_ip if (not reported or reported.startswith("127.")) else reported
                ok, res = manager.register_remote_pc(
                    pin=str(body.get("pin", "")), slot=int(body.get("slot") or body.get("node_id") or 2),
                    role=str(body.get("role", "node")), host=use_host, port=int(body.get("port", 0)),
                )
                self._send_json(200 if ok else 400, {"ok": ok, "rm_nodes": res if ok else "", "your_ip": use_host, "error": "" if ok else res})
            elif path == "/api/agent/heartbeat":
                self._send_json(200, manager.handle_agent_heartbeat(body))
            elif path == "/api/run":
                ok, info = manager.run_scenario(str(body.get("scenario", "")), body.get("params"), int(body.get("slot", 4)))
                self._send_json(200 if ok else 409, {"ok": ok, "info": info})
            elif path == "/api/client/register":
                ok, res = manager.client_register(body)
                self._send_json(200 if ok else 500, {"ok": ok, **res})
            elif path == "/api/client/offline":
                ok, res = manager.client_toggle_offline(str(body.get("user_id", "")), bool(body.get("online", True)))
                self._send_json(200 if ok else 400, {"ok": ok, **res})
            elif path == "/api/client/incident":
                ok, res = manager.client_report_incident(body)
                self._send_json(200 if ok else 500, {"ok": ok, **res})
            elif path == "/api/client/discover":
                ok, res = manager.client_discover(str(body.get("filter_kind", "All")), str(body.get("filter_val", "")))
                self._send_json(200 if ok else 500, {"ok": ok, **res})
            elif path == "/api/client/p2p":
                ok, res = manager.client_send_p2p(
                    str(body.get("user_id", "")), str(body.get("target_endpoint", "")),
                    str(body.get("incident_id", "inc-p2p")), str(body.get("text", "")), int(body.get("zone", 0)),
                )
                self._send_json(200 if ok else 400, {"ok": ok, **res})
            elif path == "/api/client/lease":
                ok, res = manager.client_lease(
                    str(body.get("user_id", "alice")), str(body.get("action", "claim")),
                    str(body.get("resource", "generator-1")), int(body.get("lease_ms", 60000)), int(body.get("token", 0)),
                )
                self._send_json(200 if ok else 500, {"ok": ok, **res})
            else:
                self._send_json(404, {"error": "not found"})

    return Handler


def post_json(url: str, payload: dict, timeout: float = 5.0) -> dict:
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_join_agent(code: str, role: str, slot: int, udp_port: int | None) -> None:
    """Supervised Remote Agent on PC 1..3 (Cloud Server) or PC 5..6 (Client Generator)."""
    host_ip, http_port, pin = decode_pair_code(code)
    my_ip = detect_lan_ip(host_ip, http_port)
    my_port = udp_port or ((7000 + slot) if role == "node" else 0)
    base_url = f"http://{host_ip}:{http_port}"

    print(f"[RescueMesh Agent] Connecting PC {slot} ({role}, {my_ip}:{my_port}) to {base_url}...")
    data = post_json(f"{base_url}/api/pair", {"pin": pin, "slot": slot, "role": role, "host": my_ip, "port": my_port}, timeout=8)
    if not data.get("ok"):
        raise SystemExit(f"Pairing rejected: {data.get('error')}")
    if data.get("your_ip") and not str(data["your_ip"]).startswith("127."):
        my_ip = str(data["your_ip"])
    rm_nodes = data["rm_nodes"]
    ok, bin_path = ensure_built()
    if not ok:
        raise SystemExit(f"Build failed:\n{bin_path}")

    if role == "client":
        print(f"[RescueMesh Agent] Paired Client PC {slot}! Waiting for load/test commands from {base_url} ...")
        worker = LocalClientWorker(slot, my_ip)
        pending_res: list[dict] = []

        def _run_remote_task(cmd: dict):
            passed, dur_ms, out, metrics = execute_rust_task(bin_path, cmd["task"], cmd.get("rm_nodes", rm_nodes), my_ip, cmd.get("params"))
            with worker.lock:
                worker.last_task = cmd["task"]
                worker.last_task_ok = passed
                worker.last_task_ms = dur_ms
            pending_res.append({"task_id": cmd["task_id"], "ok": passed, "duration_ms": dur_ms, "output": out, "metrics": metrics})

        while True:
            try:
                hb = {"slot": slot, **worker.telemetry()}
                if pending_res:
                    hb["task_result"] = pending_res.pop(0)
                reply = post_json(f"{base_url}/api/agent/heartbeat", hb)
                rm_nodes = reply.get("rm_nodes", rm_nodes)
                for cmd in reply.get("commands", []):
                    c = cmd.get("cmd")
                    if c == "start_load":
                        worker.start(cmd.get("rm_nodes", rm_nodes), int(cmd.get("users", 8)), int(cmd.get("reqs_per_user", 10)), int(cmd.get("max_in_flight", 12)))
                    elif c == "stop_load":
                        worker.stop()
                    elif c == "reset_stats":
                        worker.reset_stats()
                    elif c == "run_task":
                        threading.Thread(target=_run_remote_task, args=(cmd,), daemon=True).start()
            except KeyboardInterrupt:
                worker.stop()
                return
            except Exception as e:
                print(f"[RescueMesh Agent] Heartbeat retry ({e})...")
            time.sleep(1.0)

    # Cloud Server Agent: wait in 3/3 pairing barrier before launching rescue_mesh node
    while "127.0.0.1" in rm_nodes:
        try:
            with urllib.request.urlopen(f"{base_url}/api/state", timeout=5) as resp:
                st = json.loads(resp.read().decode("utf-8"))
            rm_nodes = st.get("rm_nodes", rm_nodes)
            ready = sum(1 for n in st.get("nodes", []) if n.get("host") != "127.0.0.1")
            if "127.0.0.1" not in rm_nodes:
                break
            print(f"[RescueMesh Agent] Waiting for all 3 cloud PCs to pair ({ready}/3 ready)...")
        except Exception:
            pass
        time.sleep(1.0)

    nid = slot if slot in (1, 2, 3) else 1
    proc: subprocess.Popen | None = None
    mute_until = 0.0
    last_event = f"Listening on :{my_port}"

    def spawn_node(cur_rm: str, policy: str = "weighted", fail_inject: bool = False):
        nonlocal proc, last_event
        if proc and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=1.5)
            except Exception:
                proc.kill()
        env = os.environ.copy()
        env["RM_NODE_ID"] = str(nid)
        env["RM_NODES"] = cur_rm
        env["RM_POLICY"] = policy
        if fail_inject:
            env["RM_FAIL_INJECT"] = "1"
        lf = open(LOG_DIR / f"node{nid}.log", "w", encoding="utf-8")
        proc = subprocess.Popen([bin_path, "node"], cwd=str(REPO), env=env, stdout=lf, stderr=subprocess.STDOUT)
        last_event = f"Node {nid} running (pid {proc.pid})"
        print(f"[RescueMesh Agent] Started Rust Node {nid} (pid={proc.pid}) RM_NODES={cur_rm}")

    spawn_node(rm_nodes)

    def do_mute(secs: int):
        nonlocal mute_until, last_event
        if not proc or proc.poll() is not None:
            return
        mute_until = time.time() + secs
        last_event = f"MUTED {secs}s (SIGSTOP)"
        print(f"[RescueMesh Agent] Muting Node {nid} for {secs}s...")
        try:
            os.kill(proc.pid, signal.SIGSTOP)
        except Exception:
            return
        time.sleep(max(1, secs))
        try:
            os.kill(proc.pid, signal.SIGCONT)
        except Exception:
            pass
        mute_until = 0.0
        last_event = "Revived (SIGCONT) & syncing"
        print(f"[RescueMesh Agent] Revived Node {nid}!")

    try:
        while True:
            alive = proc is not None and proc.poll() is None
            m_left = max(0, int(round(mute_until - time.time())))
            status = "muted" if m_left > 0 else ("ready" if alive else "stopped")
            try:
                reply = post_json(
                    f"{base_url}/api/agent/heartbeat",
                    {"slot": slot, "pid": proc.pid if alive else None, "status": status, "cpu_pct": read_host_cpu_pct(), "mute_left_s": m_left, "last_event": last_event},
                )
                rm_nodes = reply.get("rm_nodes", rm_nodes)
                for cmd in reply.get("commands", []):
                    c = cmd.get("cmd")
                    if c == "mute":
                        threading.Thread(target=do_mute, args=(int(cmd.get("seconds", 10)),), daemon=True).start()
                    elif c == "cpu":
                        burn_cpu_background(int(cmd.get("seconds", 25)))
                        last_event = f"CPU burn ({cmd.get('seconds', 25)}s)"
                    elif c == "kill":
                        if proc and proc.poll() is None:
                            proc.kill()
                        last_event = "Killed by dashboard"
                    elif c == "restart":
                        spawn_node(cmd.get("rm_nodes", rm_nodes), str(cmd.get("policy", "weighted")), bool(cmd.get("fail_inject", False)))
            except Exception:
                pass
            time.sleep(1.0)
    except KeyboardInterrupt:
        if proc and proc.poll() is None:
            proc.terminate()


def main() -> None:
    parser = argparse.ArgumentParser(description="RescueMesh 6-PC Mission Control Center")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument("--join", type=str, default="", help="Join Host using its RM-... pairing code")
    parser.add_argument("--role", choices=("node", "client"), default="node", help="Role when using --join")
    parser.add_argument("--slot", "--node-id", dest="slot", type=int, default=2, help="PC slot (1..6)")
    parser.add_argument("--udp-port", type=int, default=0, help="Override UDP port when using --join")
    args = parser.parse_args()

    if args.join:
        run_join_agent(args.join, args.role, args.slot, args.udp_port or None)
        return

    lan_ip = detect_lan_ip()
    manager = ClusterManager(lan_ip, args.port)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(manager))

    def shutdown(_sig, _frame):
        print("\nShutting down RescueMesh Mission Control...")
        manager.stop_campaign()
        manager.stop_local_cluster()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print("=" * 72)
    print("  RescueMesh 6-PC Mission Control Center & Campaign Runner")
    print(f"  Local URL:        http://127.0.0.1:{args.port}")
    print(f"  LAN URL (6 PCs):  http://{lan_ip}:{args.port}")
    print(f"  Pairing Code:     {manager.pair_code}")
    print(f"  Cloud Server PC:  python3 gui/dashboard.py --join {manager.pair_code} --role node --slot 1")
    print(f"  Client Gen PC:    python3 gui/dashboard.py --join {manager.pair_code} --role client --slot 5")
    print("=" * 72)
    server.serve_forever()


if __name__ == "__main__":
    main()

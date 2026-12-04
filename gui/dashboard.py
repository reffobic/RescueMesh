#!/usr/bin/env python3
"""
RescueMesh Modern Control Dashboard & Multi-PC Cluster Pairing Bridge.
Zero external dependencies (Python 3 stdlib only).

Usage:
  Host / Local demo:
      python3 gui/dashboard.py [--port 8080]
  Join from another PC using the pairing code shown on the Host UI:
      python3 gui/dashboard.py --join <PAIR_CODE> --node-id 2
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import pathlib
import random
import re
import signal
import socket
import string
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

REPO = pathlib.Path(__file__).resolve().parent.parent
GUI_DIR = pathlib.Path(__file__).resolve().parent
LOG_DIR = REPO / "demo_logs"
LOG_DIR.mkdir(exist_ok=True)


def detect_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def encode_pair_code(ip: str, port: int, pin: str) -> str:
    """Pack IPv4 (4B) + port (2B) + 2-char PIN (2B) into a compact 13-char code like RM-XXXX-XXXX-XXXXX."""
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
    for rel in ("target/release/rescue_mesh", "target/debug/rescue_mesh"):
        p = REPO / rel
        if p.exists():
            return p
        p_exe = REPO / f"{rel}.exe"
        if p_exe.exists():
            return p_exe
    return REPO / "target/debug/rescue_mesh"


def ensure_built() -> tuple[bool, str]:
    bin_path = resolve_binary()
    if bin_path.exists():
        return True, str(bin_path)
    proc = subprocess.run(
        ["cargo", "build"],
        cwd=str(REPO),
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return False, proc.stderr[-2000:]
    return True, str(resolve_binary())


class ClusterManager:
    def __init__(self, host_ip: str, http_port: int) -> None:
        self.lock = threading.Lock()
        self.host_ip = host_ip
        self.http_port = http_port
        self.pin = "".join(random.choices(string.ascii_uppercase + string.digits, k=2))
        self.pair_code = encode_pair_code(host_ip, http_port, self.pin)

        # Default local 3-node cluster topology
        self.nodes: dict[int, dict] = {
            1: {"id": 1, "host": "127.0.0.1", "port": 7001, "mode": "local", "status": "stopped"},
            2: {"id": 2, "host": "127.0.0.1", "port": 7002, "mode": "local", "status": "stopped"},
            3: {"id": 3, "host": "127.0.0.1", "port": 7003, "mode": "local", "status": "stopped"},
        }
        self.procs: dict[int, subprocess.Popen] = {}
        self.log_files: dict[int, object] = {}

        # Fault-injection & election settings
        self.settings = {
            "policy": "weighted",
            "fail_inject": False,
            "fail_period_s": 10,
            "fail_max_s": 4,
            "work_iters": 0,
        }

        # Active & completed scenario runs
        self.runs: list[dict] = []
        self.events: list[dict] = []
        self.active_run: dict | None = None
        self.scenario_results: dict[str, dict] = {}

    def rm_nodes_str(self) -> str:
        parts = []
        for nid in (1, 2, 3):
            n = self.nodes[nid]
            parts.append(f"{nid}@{n['host']}:{n['port']}")
        return ",".join(parts)

    def push_event(self, kind: str, source: str, message: str, level: str = "info") -> None:
        with self.lock:
            self.events.append(
                {
                    "ts": time.strftime("%H:%M:%S"),
                    "kind": kind,
                    "source": source,
                    "message": message,
                    "level": level,
                }
            )
            if len(self.events) > 250:
                self.events = self.events[-250:]

    def register_remote_node(self, pin: str, node_id: int, host: str, port: int) -> tuple[bool, str]:
        with self.lock:
            if pin.strip().upper() != self.pin:
                return False, "Invalid cluster PIN"
            if node_id not in (1, 2, 3):
                return False, "node_id must be 1, 2, or 3"
            self.nodes[node_id] = {
                "id": node_id,
                "host": host,
                "port": port,
                "mode": "remote",
                "status": "paired",
                "last_seen": time.time(),
            }
            rm_nodes = self.rm_nodes_str()
        self.push_event("PAIR", f"node-{node_id}", f"Paired PC {host}:{port} into cluster", "ok")
        return True, rm_nodes

    def update_topology(self, nodes_cfg: list[dict]) -> None:
        with self.lock:
            for item in nodes_cfg:
                nid = int(item["id"])
                if nid in (1, 2, 3):
                    self.nodes[nid]["host"] = str(item["host"]).strip()
                    self.nodes[nid]["port"] = int(item["port"])
        self.push_event("TOPOLOGY", "cluster", f"Updated RM_NODES={self.rm_nodes_str()}", "info")

    def start_local_cluster(self, settings: dict | None = None) -> tuple[bool, str]:
        ok, bin_or_err = ensure_built()
        if not ok:
            return False, f"Build failed:\n{bin_or_err}"
        self.stop_local_cluster()
        with self.lock:
            if settings:
                self.settings.update(settings)
            for nid in (1, 2, 3):
                self.nodes[nid]["host"] = "127.0.0.1"
                self.nodes[nid]["port"] = 7000 + nid
                self.nodes[nid]["mode"] = "local"
            rm_nodes = self.rm_nodes_str()
            cfg = dict(self.settings)

        env = os.environ.copy()
        env["RM_NODES"] = rm_nodes
        env["RM_POLICY"] = str(cfg.get("policy", "weighted"))
        env["RM_PLAN_WORK_ITERS"] = str(cfg.get("work_iters", 0))
        if cfg.get("fail_inject"):
            env["RM_FAIL_INJECT"] = "1"
            env["RM_FAIL_PERIOD_S"] = str(cfg.get("fail_period_s", 10))
            env["RM_FAIL_MAX_S"] = str(cfg.get("fail_max_s", 4))
        else:
            env.pop("RM_FAIL_INJECT", None)

        with self.lock:
            for nid in (1, 2, 3):
                log_path = LOG_DIR / f"node{nid}.log"
                lf = open(log_path, "w", encoding="utf-8")
                node_env = env.copy()
                node_env["RM_NODE_ID"] = str(nid)
                p = subprocess.Popen(
                    [bin_or_err, "node"],
                    cwd=str(REPO),
                    env=node_env,
                    stdout=lf,
                    stderr=subprocess.STDOUT,
                )
                self.procs[nid] = p
                self.log_files[nid] = lf
                self.nodes[nid]["status"] = "online"

        self.push_event(
            "CLUSTER",
            "host",
            f"Started 3 local nodes (policy={cfg['policy']}, fail_inject={cfg['fail_inject']})",
            "ok",
        )
        return True, "3 local cloud nodes started"

    def stop_local_cluster(self) -> None:
        with self.lock:
            for nid, p in list(self.procs.items()):
                try:
                    p.terminate()
                    p.wait(timeout=2)
                except Exception:
                    try:
                        p.kill()
                    except Exception:
                        pass
                self.nodes[nid]["status"] = "stopped"
            self.procs.clear()
            for lf in self.log_files.values():
                try:
                    lf.close()
                except Exception:
                    pass
            self.log_files.clear()
        self.push_event("CLUSTER", "host", "Stopped local cloud nodes", "warn")

    def parse_node_logs(self) -> dict[int, dict]:
        states: dict[int, dict] = {}
        with self.lock:
            nodes_copy = {k: dict(v) for k, v in self.nodes.items()}
            procs_copy = dict(self.procs)

        for nid in (1, 2, 3):
            info = nodes_copy[nid]
            p = procs_copy.get(nid)
            alive = p is not None and p.poll() is None
            if info["mode"] == "local":
                state = "online" if alive else "stopped"
            else:
                state = info.get("status", "paired")

            log_path = LOG_DIR / f"node{nid}.log"
            tail_lines: list[str] = []
            muted = False
            syncing = False
            last_event = ""
            if log_path.exists():
                try:
                    text = log_path.read_text(errors="ignore")
                    lines = text.splitlines()
                    tail_lines = lines[-12:]
                    for line in lines[-60:]:
                        if "MUTED for" in line:
                            muted = True
                            last_event = line.strip()
                        elif "REJOINED" in line:
                            muted = False
                            syncing = False
                            last_event = line.strip()
                        elif line.startswith("SYNC,"):
                            syncing = True
                            last_event = line.strip()
                        elif line.startswith(("FAILINJECT,", "LEASE_CONFLICT,", "DIR_PRIMARY,")):
                            last_event = line.strip()
                except Exception:
                    pass

            if state == "online" and muted:
                state = "muted"
            elif state == "online" and syncing:
                state = "syncing"

            states[nid] = {
                "id": nid,
                "host": info["host"],
                "port": info["port"],
                "mode": info["mode"],
                "status": state,
                "last_event": last_event,
                "tail": tail_lines,
            }
        return states

    def run_scenario(self, scenario: str, params: dict | None = None) -> tuple[bool, str]:
        params = params or {}
        with self.lock:
            if self.active_run and self.active_run.get("status") == "running":
                return False, f"Another scenario ({self.active_run['scenario']}) is currently running"
            run_id = f"run-{int(time.time() * 1000)}"
            run_obj = {
                "id": run_id,
                "scenario": scenario,
                "status": "running",
                "started_at": time.strftime("%H:%M:%S"),
                "duration_ms": 0,
                "output": "",
                "metrics": {},
            }
            self.active_run = run_obj

        t = threading.Thread(
            target=self._execute_scenario, args=(run_obj, scenario, params), daemon=True
        )
        t.start()
        return True, run_id

    def _execute_scenario(self, run_obj: dict, scenario: str, params: dict) -> None:
        t0 = time.time()
        ok, bin_or_err = ensure_built()
        if not ok:
            self._finish_run(run_obj, False, f"Build failed:\n{bin_or_err}", {}, t0)
            return

        # Scenarios requiring running cloud nodes
        needs_cloud = scenario in (
            "client",
            "discover",
            "p2p",
            "offline",
            "conflict",
            "e2e",
            "lease-scenario",
            "lease-demo",
            "lease-bench",
        )
        with self.lock:
            any_running = any(p.poll() is None for p in self.procs.values())
            any_remote = any(n["mode"] == "remote" for n in self.nodes.values())
            rm_nodes = self.rm_nodes_str()

        if needs_cloud and not any_running and not any_remote:
            self.push_event("CLUSTER", "auto", "Auto-starting 3 local cloud nodes for scenario...", "info")
            started, msg = self.start_local_cluster()
            if not started:
                self._finish_run(run_obj, False, msg, {}, t0)
                return
            time.sleep(2.2)
            with self.lock:
                rm_nodes = self.rm_nodes_str()

        env = os.environ.copy()
        env["RM_NODES"] = rm_nodes
        env["RM_CLIENT_BIND"] = "127.0.0.1" if "127.0.0.1" in rm_nodes else self.host_ip
        env["RM_ADVERTISE_HOST"] = env["RM_CLIENT_BIND"]

        if scenario == "client":
            env["RM_SIMULATED_USERS"] = str(params.get("users", 12))
            env["RM_REQUESTS_PER_USER"] = str(params.get("reqs_per_user", 5))
            env["RM_MAX_IN_FLIGHT"] = str(params.get("max_in_flight", 16))
            cmd = [bin_or_err, "client"]
        elif scenario == "p2p-demo":
            cmd = [bin_or_err, "p2p-demo", str(params.get("sub", "all"))]
        elif scenario == "cargo-test":
            cmd = ["cargo", "test"]
        elif scenario in (
            "discover",
            "p2p",
            "offline",
            "conflict",
            "e2e",
            "lease-scenario",
            "lease-demo",
            "lease-bench",
        ):
            cmd = [bin_or_err, scenario]
        else:
            self._finish_run(run_obj, False, f"Unknown scenario: {scenario}", {}, t0)
            return

        self.push_event("SCENARIO", scenario, f"Running: {' '.join(cmd)}", "info")
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(REPO),
                env=env,
                capture_output=True,
                text=True,
                timeout=90,
            )
            combined = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
            metrics = parse_scenario_metrics(scenario, combined)
            passed = proc.returncode == 0
            self._finish_run(run_obj, passed, combined.strip(), metrics, t0)
        except subprocess.TimeoutExpired:
            self._finish_run(run_obj, False, "Scenario timed out after 90s", {}, t0)
        except Exception as e:
            self._finish_run(run_obj, False, f"Execution error: {e}", {}, t0)

    def _finish_run(
        self, run_obj: dict, passed: bool, output: str, metrics: dict, t0: float
    ) -> None:
        dur = round((time.time() - t0) * 1000.0, 1)
        run_obj["status"] = "passed" if passed else "failed"
        run_obj["duration_ms"] = dur
        run_obj["output"] = output
        run_obj["metrics"] = metrics
        with self.lock:
            self.scenario_results[run_obj["scenario"]] = dict(run_obj)
            self.runs.insert(0, dict(run_obj))
            self.runs = self.runs[:25]
        level = "ok" if passed else "err"
        self.push_event(
            "SCENARIO",
            run_obj["scenario"],
            f"{'PASSED' if passed else 'FAILED'} in {dur} ms",
            level,
        )

    def snapshot_state(self) -> dict:
        node_states = self.parse_node_logs()
        with self.lock:
            return {
                "host_ip": self.host_ip,
                "http_port": self.http_port,
                "pin": self.pin,
                "pair_code": self.pair_code,
                "rm_nodes": self.rm_nodes_str(),
                "settings": dict(self.settings),
                "nodes": [node_states[1], node_states[2], node_states[3]],
                "active_run": dict(self.active_run) if self.active_run else None,
                "scenario_results": dict(self.scenario_results),
                "events": list(self.events[-80:]),
            }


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
        elif line.startswith("SCALE_METRICS,"):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0]] = float(kv[1]) if "." in kv[1] else int(kv[1])
        elif line.startswith("OFFLINE_DEMO,RECONCILE_MS="):
            m["reconcile_ms"] = float(line.split("=")[1])
        elif line.startswith("OFFLINE_DEMO,REPLAYED="):
            for kv in re.findall(r"(\w+)=([0-9.]+)", line):
                m[kv[0].lower()] = int(kv[1])
        elif line.startswith("E2E_DEMO,CONVERGENCE,"):
            m["convergence"] = line.split("E2E_DEMO,CONVERGENCE,", 1)[1]
        elif line.startswith("E2E_DEMO,P2P_DISSEM,"):
            m["p2p_dissem"] = line.split("E2E_DEMO,P2P_DISSEM,", 1)[1]
        elif line.startswith("E2E_DEMO,OFFLINE_OK,"):
            m["offline_ok"] = line.split("E2E_DEMO,OFFLINE_OK,", 1)[1]
        elif "test result: ok." in line:
            tm = re.search(r"(\d+) passed; (\d+) failed", line)
            if tm:
                m["tests_passed"] = int(tm.group(1))
                m["tests_failed"] = int(tm.group(2))
    return m


def make_handler(manager: ClusterManager):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass  # keep terminal clean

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
            if length <= 0:
                return {}
            body = self.rfile.read(length)
            return json.loads(body.decode("utf-8"))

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
            elif path == "/api/cluster/topology":
                manager.update_topology(body.get("nodes", []))
                self._send_json(200, {"ok": True, "rm_nodes": manager.rm_nodes_str()})
            elif path == "/api/pair":
                ok, res = manager.register_remote_node(
                    pin=str(body.get("pin", "")),
                    node_id=int(body.get("node_id", 0)),
                    host=str(body.get("host") or self.client_address[0]),
                    port=int(body.get("port", 7000 + int(body.get("node_id", 1)))),
                )
                self._send_json(200 if ok else 400, {"ok": ok, "rm_nodes": res if ok else "", "error": "" if ok else res})
            elif path == "/api/run":
                scenario = str(body.get("scenario", ""))
                ok, info = manager.run_scenario(scenario, body.get("params"))
                self._send_json(200 if ok else 409, {"ok": ok, "info": info})
            else:
                self._send_json(404, {"error": "not found"})

    return Handler


def run_join_agent(code: str, node_id: int, udp_port: int | None) -> None:
    """Run on Node 2 / Node 3 PCs: decode pairing code, register with Host, and start rescue_mesh node."""
    host_ip, http_port, pin = decode_pair_code(code)
    my_ip = detect_lan_ip()
    my_port = udp_port or (7000 + node_id)
    url = f"http://{host_ip}:{http_port}/api/pair"
    payload = json.dumps(
        {"pin": pin, "node_id": node_id, "host": my_ip, "port": my_port}
    ).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"}, method="POST"
    )
    print(f"[RescueMesh Pair] Connecting to host {host_ip}:{http_port} as Node {node_id} ({my_ip}:{my_port})...")
    with urllib.request.urlopen(req, timeout=8) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise SystemExit(f"Pairing rejected: {data.get('error')}")
    rm_nodes = data["rm_nodes"]
    print(f"[RescueMesh Pair] Paired! Cluster topology: RM_NODES={rm_nodes}")
    ok, bin_or_err = ensure_built()
    if not ok:
        raise SystemExit(f"Build failed:\n{bin_or_err}")
    env = os.environ.copy()
    env["RM_NODE_ID"] = str(node_id)
    env["RM_NODES"] = rm_nodes
    print(f"[RescueMesh Pair] Starting local node {node_id}...")
    os.execvpe(bin_or_err, [bin_or_err, "node"], env)


def main() -> None:
    parser = argparse.ArgumentParser(description="RescueMesh Modern Control Dashboard")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument("--join", type=str, default="", help="Join an existing Host using its RM-... pairing code")
    parser.add_argument("--node-id", type=int, default=2, help="Node ID when using --join (1, 2, or 3)")
    parser.add_argument("--udp-port", type=int, default=0, help="Override UDP port when using --join")
    args = parser.parse_args()

    if args.join:
        run_join_agent(args.join, args.node_id, args.udp_port or None)
        return

    lan_ip = detect_lan_ip()
    manager = ClusterManager(lan_ip, args.port)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(manager))

    def shutdown(_sig, _frame):
        print("\nShutting down RescueMesh Dashboard...")
        manager.stop_local_cluster()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print("=" * 64)
    print("  RescueMesh Control Center (Phase 1 + Phase 2)")
    print(f"  Local URL:    http://127.0.0.1:{args.port}")
    print(f"  LAN URL:      http://{lan_ip}:{args.port}")
    print(f"  Pairing Code: {manager.pair_code}  (PIN: {manager.pin})")
    print(f"  Join another PC: python3 gui/dashboard.py --join {manager.pair_code} --node-id 2")
    print("=" * 64)
    server.serve_forever()


if __name__ == "__main__":
    main()

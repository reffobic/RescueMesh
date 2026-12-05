#!/usr/bin/env python3
"""
RescueMesh Unified 6-PC Control Center & Interactive Client Frontend.
Zero external dependencies (Python 3 stdlib only).

Usage:
  Host PC (runs web dashboard for all 6 PCs):
      python3 gui/dashboard.py [--port 8080]
  Pair another PC as a Cloud Node (slots 1..3):
      python3 gui/dashboard.py --join <PAIR_CODE> --role node --slot 2
  Pair another PC as a Client Frontend (slots 4..6):
      python3 gui/dashboard.py --join <PAIR_CODE> --role client --slot 4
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
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

REPO = pathlib.Path(__file__).resolve().parent.parent
GUI_DIR = pathlib.Path(__file__).resolve().parent
LOG_DIR = REPO / "demo_logs"
LOG_DIR.mkdir(exist_ok=True)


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
    timeout_s: float = 4.0,
    matcher=None,
) -> dict | None:
    """Broadcast a JSON Msg to targets and wait for a reply carrying expected_key."""
    raw = json.dumps(payload).encode("utf-8")
    for addr in targets:
        try:
            sock.sendto(raw, addr)
        except Exception:
            pass
    deadline = time.time() + timeout_s
    while True:
        rem = deadline - time.time()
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
        if expected_key in msg:
            if matcher is None or matcher(msg[expected_key]):
                return msg[expected_key]


class ClientSession:
    """A live interactive campus user/responder with a real UDP P2P listener + offline queue."""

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

        # Bind dedicated P2P UDP socket so other peers can message this client directly
        self.p2p_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.p2p_sock.bind(("0.0.0.0", 0))
        self.p2p_port = self.p2p_sock.getsockname()[1]
        self.endpoint = f"{advertise_ip}:{self.p2p_port}"
        self._stop = False
        self._thread = threading.Thread(target=self._p2p_listener, daemon=True)
        self._thread.start()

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


class ClusterManager:
    def __init__(self, host_ip: str, http_port: int) -> None:
        self.lock = threading.Lock()
        self.host_ip = host_ip
        self.http_port = http_port
        self.pin = "".join(random.choices(string.ascii_uppercase + string.digits, k=2))
        self.pair_code = encode_pair_code(host_ip, http_port, self.pin)

        # 6-PC Fleet: PC 1..3 = Cloud Nodes, PC 4..6 = Client Frontends (all reassignable!)
        self.fleet: dict[int, dict] = {
            1: {"slot": 1, "label": "PC 1", "role": "node", "node_id": 1, "host": "127.0.0.1", "port": 7001, "mode": "local", "status": "stopped", "last_event": ""},
            2: {"slot": 2, "label": "PC 2", "role": "node", "node_id": 2, "host": "127.0.0.1", "port": 7002, "mode": "local", "status": "stopped", "last_event": ""},
            3: {"slot": 3, "label": "PC 3", "role": "node", "node_id": 3, "host": "127.0.0.1", "port": 7003, "mode": "local", "status": "stopped", "last_event": ""},
            4: {"slot": 4, "label": "PC 4", "role": "client", "node_id": None, "host": "127.0.0.1", "port": 0, "mode": "local", "status": "idle", "last_event": "Ready for campus users"},
            5: {"slot": 5, "label": "PC 5", "role": "client", "node_id": None, "host": "127.0.0.1", "port": 0, "mode": "local", "status": "idle", "last_event": "Ready for campus users"},
            6: {"slot": 6, "label": "PC 6", "role": "client", "node_id": None, "host": "127.0.0.1", "port": 0, "mode": "local", "status": "idle", "last_event": "Ready for campus users"},
        }
        self.procs: dict[int, subprocess.Popen] = {}
        self.log_files: dict[int, object] = {}
        self.clients: dict[str, ClientSession] = {}

        self.settings = {
            "policy": "weighted",
            "fail_inject": False,
            "fail_period_s": 10,
            "fail_max_s": 4,
            "work_iters": 0,
        }

        self.runs: list[dict] = []
        self.events: list[dict] = []
        self.active_run: dict | None = None
        self.scenario_results: dict[str, dict] = {}

    def cloud_slots(self) -> list[dict]:
        """Return the 3 fleet entries assigned as cloud nodes, ordered by node_id (1, 2, 3)."""
        nodes = [f for f in self.fleet.values() if f["role"] == "node"]
        nodes.sort(key=lambda x: x.get("node_id") or x["slot"])
        return nodes[:3]

    def cloud_targets(self) -> list[tuple[str, int]]:
        with self.lock:
            return [(n["host"], int(n["port"])) for n in self.cloud_slots()]

    def rm_nodes_str(self) -> str:
        nodes = self.cloud_slots()
        return ",".join(f"{n['node_id'] or idx+1}@{n['host']}:{n['port']}" for idx, n in enumerate(nodes))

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
                node_id = self.fleet[slot].get("node_id") if self.fleet[slot].get("node_id") in (1, 2, 3) else next((i for i in (1, 2, 3) if i not in used), 1)
                port = port or (7000 + node_id)
            self.fleet[slot].update(
                {
                    "role": role,
                    "node_id": node_id,
                    "host": host,
                    "port": port,
                    "mode": "remote",
                    "status": "paired",
                    "last_event": f"Paired as {role}" + (f" #{node_id}" if node_id else ""),
                }
            )
            rm_nodes = self.rm_nodes_str()
        self.push_event("PAIR", f"PC {slot}", f"Paired {host} as {role}" + (f" (Node {node_id})" if node_id else ""), "ok")
        return True, rm_nodes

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
                self.fleet[slot].update(
                    {
                        "label": str(item.get("label") or f"PC {slot}"),
                        "role": role,
                        "node_id": node_id,
                        "host": host,
                        "port": port,
                    }
                )
        self.push_event("FLEET", "cluster", f"Updated 6-PC assignments · RM_NODES={self.rm_nodes_str()}", "info")

    def start_local_cluster(self, settings: dict | None = None) -> tuple[bool, str]:
        ok, bin_or_err = ensure_built()
        if not ok:
            return False, f"Build failed:\n{bin_or_err}"
        self.stop_local_cluster()
        with self.lock:
            if settings:
                self.settings.update(settings)
            cloud = self.cloud_slots()
            for idx, entry in enumerate(cloud):
                nid = entry["node_id"] or (idx + 1)
                entry["node_id"] = nid
                entry["host"] = "127.0.0.1"
                entry["port"] = 7000 + nid
                entry["mode"] = "local"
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
            for entry in self.cloud_slots():
                nid = entry["node_id"]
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
                entry["status"] = "online"
                entry["last_event"] = f"Listening on :{entry['port']}"

        self.push_event(
            "CLUSTER",
            "host",
            f"Started 3 cloud nodes (policy={cfg['policy']}, fail_inject={cfg['fail_inject']})",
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
        self.push_event("CLUSTER", "host", "Stopped local cloud nodes", "warn")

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

    # -------- Interactive Campus Client APIs (Real UDP + Paxos CLI) --------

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
            "user_id": user_id,
            "role": role,
            "zone": zone,
            "capabilities": caps,
            "resources": [],
            "endpoint": sess.endpoint,
            "lease_until_ms": t + 120_000,
            "version": sess.version,
            "op_id": op_id,
        }
        ack = udp_exchange(
            req_sock,
            targets,
            {"PresenceRegister": {"record": record, "reply_to": reply_to}},
            "PresenceAck",
            timeout_s=4.0,
            matcher=lambda a: a.get("user_id") == user_id and a.get("op_id") == op_id,
        )
        req_sock.close()
        if not ack:
            return False, {"error": "Timed out waiting for PresenceAck from cloud"}

        with sess.lock:
            sess.registered = True
        with self.lock:
            if pc_slot in self.fleet and self.fleet[pc_slot]["role"] == "client":
                self.fleet[pc_slot]["status"] = "online"
                self.fleet[pc_slot]["last_event"] = f"{user_id} (Z{zone}, {role})"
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
            with self.lock:
                if sess.pc_slot in self.fleet and self.fleet[sess.pc_slot]["role"] == "client":
                    self.fleet[sess.pc_slot]["status"] = "offline"
                    self.fleet[sess.pc_slot]["last_event"] = f"{user_id} disconnected (queueing)"
            self.push_event("OFFLINE", user_id, "Disconnected — subsequent updates/claims queued locally", "warn")
            return True, {"replayed": [], "client": sess.to_dict()}

        # Reconnect: renew presence + replay OfflineQueue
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
            req_sock,
            targets,
            {
                "PresenceRenew": {
                    "user_id": user_id,
                    "version": sess.version,
                    "lease_until_ms": now_ms() + 120_000,
                    "op_id": op_id,
                    "reply_to": reply_to,
                }
            },
            "PresenceAck",
            timeout_s=3.5,
            matcher=lambda a: a.get("user_id") == user_id and a.get("op_id") == op_id,
        )
        req_sock.close()

        replayed = []
        for item in queued:
            if item["kind"] == "p2p":
                ok_p, res_p = self.client_send_p2p(
                    user_id, item["target_endpoint"], item["incident_id"], item["text"], item["zone"], force_online=True
                )
                replayed.append({"kind": "p2p", "ok": ok_p, "detail": res_p})
            elif item["kind"] == "lease_claim":
                ok_l, res_l = self.client_lease(user_id, "claim", item["resource"], 60000, 0, force_online=True)
                replayed.append({"kind": "lease_claim", "resource": item["resource"], "ok": ok_l, "detail": res_l})

        with self.lock:
            if sess.pc_slot in self.fleet and self.fleet[sess.pc_slot]["role"] == "client":
                self.fleet[sess.pc_slot]["status"] = "online"
                self.fleet[sess.pc_slot]["last_event"] = f"{user_id} reconnected ({len(replayed)} replayed)"
        self.push_event(
            "RECONNECT",
            user_id,
            f"Reconnected (renew={ack.get('status') if ack else 'timeout'}), replayed {len(replayed)} queued ops",
            "ok",
        )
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
        req = {
            "request_id": req_id,
            "incident_id": inc_id,
            "reporter_id": user_id,
            "category": category,
            "location_zone": zone,
            "severity": severity,
            "timestamp_ms": t,
            "status": "Open",
            "ttl_secs": 600,
        }
        t0 = time.time()
        reply = udp_exchange(
            req_sock,
            targets,
            {"Request": {"req": req, "reply_to": reply_to}},
            "Reply",
            timeout_s=6.0,
            matcher=lambda r: r.get("plan", {}).get("request_id") == req_id,
        )
        lat_ms = round((time.time() - t0) * 1000.0, 1)
        if reply:
            # Send Ack back so RTT/reliability metrics stay accurate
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
        with self.lock:
            sess = self.clients.get(user_id)
        if sess:
            with sess.lock:
                sess.plans.insert(0, entry)
        self.push_event(
            "INCIDENT",
            user_id,
            f"{inc_id} ({category}, sev {severity}, Z{zone}) -> Node {plan.get('processed_by_node')} in {lat_ms}ms",
            "ok",
        )
        return True, entry

    def client_discover(self, filter_kind: str, filter_val: str) -> tuple[bool, dict]:
        ok, err = self._ensure_cloud_running()
        if not ok:
            return False, {"error": err}
        if filter_kind == "Zone":
            flt = {"Zone": int(filter_val or 0)}
        elif filter_kind == "Capability":
            flt = {"Capability": filter_val or "Medical"}
        else:
            flt = "All"
        targets = self.cloud_targets()
        advertise_ip = "127.0.0.1" if all(h == "127.0.0.1" for h, _ in targets) else self.host_ip
        req_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        req_sock.bind(("0.0.0.0", 0))
        reply_to = f"{advertise_ip}:{req_sock.getsockname()[1]}"
        t0 = time.time()
        res = udp_exchange(
            req_sock,
            targets,
            {"DiscoveryQuery": {"filter": flt, "reply_to": reply_to}},
            "DiscoveryResult",
            timeout_s=4.0,
        )
        lat_ms = round((time.time() - t0) * 1000.0, 1)
        req_sock.close()
        if not res:
            return False, {"error": "Discovery query timed out"}
        peers = res.get("peers", [])
        self.push_event("DISCOVERY", "client", f"Query {flt} returned {len(peers)} peers in {lat_ms}ms", "info")
        return True, {"peers": peers, "latency_ms": lat_ms}

    def client_send_p2p(
        self,
        user_id: str,
        target_endpoint: str,
        incident_id: str,
        text: str,
        zone: int,
        force_online: bool = False,
    ) -> tuple[bool, dict]:
        with self.lock:
            sess = self.clients.get(user_id)
        if sess and not sess.online and not force_online:
            with sess.lock:
                # Supersede older queued summary for same incident_id
                before = len(sess.offline_queue)
                sess.offline_queue = [
                    x for x in sess.offline_queue if not (x["kind"] == "p2p" and x["incident_id"] == incident_id)
                ]
                if len(sess.offline_queue) < before:
                    sess.superseded_count += 1
                sess.offline_queue.append(
                    {
                        "kind": "p2p",
                        "target_endpoint": target_endpoint,
                        "incident_id": incident_id,
                        "text": text,
                        "zone": zone,
                        "ts": time.strftime("%H:%M:%S"),
                    }
                )
            self.push_event("OFFLINE_Q", user_id, f"Queued P2P summary for {incident_id} (offline)", "warn")
            return True, {"queued": True, "client": sess.to_dict()}

        host, port_s = target_endpoint.rsplit(":", 1)
        t = now_ms()
        msg_id = f"p2p-{user_id}-{incident_id}-{t}"
        wire = {
            "Peer": {
                "msg": {
                    "msg_id": msg_id,
                    "origin": user_id,
                    "from_user": user_id,
                    "hop": 0,
                    "ttl_hops": 2,
                    "zone": zone,
                    "sent_ms": t,
                    "payload": {"Summary": {"incident_id": incident_id, "text": text}},
                }
            }
        }
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.sendto(json.dumps(wire).encode("utf-8"), (host, int(port_s)))
        s.close()
        self.push_event("P2P", user_id, f"Direct P2P -> {target_endpoint} ({incident_id})", "ok")
        return True, {"sent": True, "msg_id": msg_id, "target": target_endpoint}

    def client_lease(
        self,
        user_id: str,
        action: str,
        resource: str,
        lease_ms: int = 60000,
        token: int = 0,
        force_online: bool = False,
    ) -> tuple[bool, dict]:
        with self.lock:
            sess = self.clients.get(user_id)
        if sess and not sess.online and action == "claim" and not force_online:
            with sess.lock:
                sess.offline_queue = [
                    x for x in sess.offline_queue if not (x["kind"] == "lease_claim" and x["resource"] == resource)
                ]
                sess.offline_queue.append(
                    {
                        "kind": "lease_claim",
                        "resource": resource,
                        "state": "Speculative",
                        "ts": time.strftime("%H:%M:%S"),
                    }
                )
            self.push_event("OFFLINE_Q", user_id, f"Queued SPECULATIVE lease claim on {resource}", "warn")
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

        if action == "claim":
            args = [bin_or_err, "lease", "claim", resource, str(lease_ms)]
        elif action == "release":
            args = [bin_or_err, "lease", "release", resource, str(token)]
        elif action == "use":
            args = [bin_or_err, "lease", "use", resource, str(token)]
        elif action == "query":
            args = [bin_or_err, "lease", "query", resource]
        else:
            return False, {"error": f"Unknown lease action: {action}"}

        proc = subprocess.run(args, cwd=str(REPO), env=env, capture_output=True, text=True, timeout=15)
        out = ((proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")).strip()
        is_conflict = "Rejected" in out or "held" in out.lower()
        entry = {
            "ts": time.strftime("%H:%M:%S"),
            "action": action,
            "resource": resource,
            "output": out,
            "conflict": is_conflict,
        }
        if sess:
            with sess.lock:
                sess.lease_history.insert(0, entry)
        self.push_event(
            "LEASE",
            user_id,
            f"{action.upper()} {resource}: {out.splitlines()[0] if out else 'done'}",
            "warn" if is_conflict else "ok",
        )
        return proc.returncode == 0, entry

    # -------- Existing Log Parsing & Scenario Execution --------

    def parse_fleet_states(self) -> list[dict]:
        with self.lock:
            fleet_copy = [dict(self.fleet[s]) for s in (1, 2, 3, 4, 5, 6)]
            procs_copy = dict(self.procs)

        for item in fleet_copy:
            if item["role"] != "node":
                continue
            nid = item.get("node_id") or item["slot"]
            p = procs_copy.get(nid)
            alive = p is not None and p.poll() is None
            state = ("online" if alive else "stopped") if item["mode"] == "local" else item.get("status", "paired")
            log_path = LOG_DIR / f"node{nid}.log"
            muted = False
            syncing = False
            last_event = item.get("last_event", "")
            if log_path.exists():
                try:
                    lines = log_path.read_text(errors="ignore").splitlines()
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
            item["status"] = state
            item["last_event"] = last_event
        return fleet_copy

    def run_scenario(self, scenario: str, params: dict | None = None) -> tuple[bool, str]:
        params = params or {}
        with self.lock:
            if self.active_run and self.active_run.get("status") == "running":
                return False, f"Another scenario ({self.active_run['scenario']}) is currently running"
            run_id = f"run-{now_ms()}"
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

        threading.Thread(
            target=self._execute_scenario, args=(run_obj, scenario, params), daemon=True
        ).start()
        return True, run_id

    def _execute_scenario(self, run_obj: dict, scenario: str, params: dict) -> None:
        t0 = time.time()
        ok, bin_or_err = ensure_built()
        if not ok:
            self._finish_run(run_obj, False, f"Build failed:\n{bin_or_err}", {}, t0)
            return

        needs_cloud = scenario in (
            "client", "discover", "p2p", "offline", "conflict", "e2e",
            "lease-scenario", "lease-demo", "lease-bench",
            "phase2-suite-quick", "phase2-suite-lab",
            "p2-sweep-discovery", "p2-sweep-offline", "p2-sweep-lease", "p2-sweep-e2e",
        )
        if needs_cloud:
            ok2, err2 = self._ensure_cloud_running()
            if not ok2:
                self._finish_run(run_obj, False, err2, {}, t0)
                return

        with self.lock:
            rm_nodes = self.rm_nodes_str()
        env = os.environ.copy()
        env["RM_NODES"] = rm_nodes
        env["RM_CLIENT_BIND"] = "127.0.0.1" if "127.0.0.1" in rm_nodes else self.host_ip
        env["RM_ADVERTISE_HOST"] = env["RM_CLIENT_BIND"]

        timeout_s = 90
        if scenario == "client":
            env["RM_SIMULATED_USERS"] = str(params.get("users", 12))
            env["RM_REQUESTS_PER_USER"] = str(params.get("reqs_per_user", 5))
            env["RM_MAX_IN_FLIGHT"] = str(params.get("max_in_flight", 16))
            cmd = [bin_or_err, "client"]
        elif scenario == "p2p-demo":
            cmd = [bin_or_err, "p2p-demo", str(params.get("sub", "all"))]
        elif scenario == "cargo-test":
            cmd = ["cargo", "test"]
        elif scenario == "phase2-suite-quick":
            timeout_s = 240
            cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--quick", "--nodes", rm_nodes]
        elif scenario == "phase2-suite-lab":
            timeout_s = 600
            cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--nodes", rm_nodes]
        elif scenario.startswith("p2-sweep-"):
            only = scenario.replace("p2-sweep-", "", 1)
            quick_flag = ["--quick"] if params.get("quick") else []
            timeout_s = 360
            cmd = [sys.executable, str(REPO / "stress" / "run_phase2_suite.py"), "--only", only, *quick_flag, "--nodes", rm_nodes]
        elif scenario in ("discover", "p2p", "offline", "conflict", "e2e", "lease-scenario", "lease-demo", "lease-bench"):
            cmd = [bin_or_err, scenario]
        else:
            self._finish_run(run_obj, False, f"Unknown scenario: {scenario}", {}, t0)
            return

        self.push_event("SCENARIO", scenario, f"Running: {' '.join(cmd)}", "info")
        try:
            proc = subprocess.run(cmd, cwd=str(REPO), env=env, capture_output=True, text=True, timeout=timeout_s)
            combined = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
            metrics = parse_scenario_metrics(scenario, combined)
            self._finish_run(run_obj, proc.returncode == 0, combined.strip(), metrics, t0)
        except subprocess.TimeoutExpired:
            self._finish_run(run_obj, False, f"Scenario timed out after {timeout_s}s", {}, t0)
        except Exception as e:
            self._finish_run(run_obj, False, f"Execution error: {e}", {}, t0)

    def _finish_run(self, run_obj: dict, passed: bool, output: str, metrics: dict, t0: float) -> None:
        dur = round((time.time() - t0) * 1000.0, 1)
        run_obj["status"] = "passed" if passed else "failed"
        run_obj["duration_ms"] = dur
        run_obj["output"] = output
        run_obj["metrics"] = metrics
        with self.lock:
            self.scenario_results[run_obj["scenario"]] = dict(run_obj)
            self.runs.insert(0, dict(run_obj))
            self.runs = self.runs[:25]
        self.push_event("SCENARIO", run_obj["scenario"], f"{'PASSED' if passed else 'FAILED'} in {dur} ms", "ok" if passed else "err")

    def snapshot_state(self) -> dict:
        fleet = self.parse_fleet_states()
        cloud_nodes = [f for f in fleet if f["role"] == "node"]
        cloud_nodes.sort(key=lambda x: x.get("node_id") or x["slot"])
        with self.lock:
            clients_list = [c.to_dict() for c in self.clients.values()]
            return {
                "host_ip": self.host_ip,
                "http_port": self.http_port,
                "pin": self.pin,
                "pair_code": self.pair_code,
                "rm_nodes": self.rm_nodes_str(),
                "settings": dict(self.settings),
                "fleet": fleet,
                "nodes": cloud_nodes[:3],
                "clients": clients_list,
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
        elif "test result: ok." in line:
            tm = re.search(r"(\d+) passed; (\d+) failed", line)
            if tm:
                m["tests_passed"] = int(tm.group(1))
                m["tests_failed"] = int(tm.group(2))
    return m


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
            elif path == "/api/fleet":
                manager.update_fleet(body.get("fleet", []))
                self._send_json(200, {"ok": True, "rm_nodes": manager.rm_nodes_str()})
            elif path == "/api/pair":
                ok, res = manager.register_remote_pc(
                    pin=str(body.get("pin", "")),
                    slot=int(body.get("slot") or body.get("node_id") or 2),
                    role=str(body.get("role", "node")),
                    host=str(body.get("host") or self.client_address[0]),
                    port=int(body.get("port", 0)),
                )
                self._send_json(200 if ok else 400, {"ok": ok, "rm_nodes": res if ok else "", "error": "" if ok else res})
            elif path == "/api/run":
                ok, info = manager.run_scenario(str(body.get("scenario", "")), body.get("params"))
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
                    str(body.get("user_id", "")),
                    str(body.get("target_endpoint", "")),
                    str(body.get("incident_id", "inc-p2p")),
                    str(body.get("text", "")),
                    int(body.get("zone", 0)),
                )
                self._send_json(200 if ok else 400, {"ok": ok, **res})
            elif path == "/api/client/lease":
                ok, res = manager.client_lease(
                    str(body.get("user_id", "alice")),
                    str(body.get("action", "claim")),
                    str(body.get("resource", "generator-1")),
                    int(body.get("lease_ms", 60000)),
                    int(body.get("token", 0)),
                )
                self._send_json(200 if ok else 500, {"ok": ok, **res})
            else:
                self._send_json(404, {"error": "not found"})

    return Handler


def run_join_agent(code: str, role: str, slot: int, udp_port: int | None) -> None:
    """Run on PC 2..6: decode pairing code, register with Host, wait for all 3 cloud PCs, and start node."""
    host_ip, http_port, pin = decode_pair_code(code)
    my_ip = detect_lan_ip()
    my_port = udp_port or ((7000 + slot) if role == "node" else 0)
    pair_url = f"http://{host_ip}:{http_port}/api/pair"
    state_url = f"http://{host_ip}:{http_port}/api/state"
    payload = json.dumps(
        {"pin": pin, "slot": slot, "role": role, "host": my_ip, "port": my_port}
    ).encode("utf-8")
    req = urllib.request.Request(pair_url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    print(f"[RescueMesh Pair] Connecting PC {slot} ({role}, {my_ip}:{my_port}) to {host_ip}:{http_port}...")
    with urllib.request.urlopen(req, timeout=8) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not data.get("ok"):
        raise SystemExit(f"Pairing rejected: {data.get('error')}")
    rm_nodes = data["rm_nodes"]
    print(f"[RescueMesh Pair] Paired! Current RM_NODES={rm_nodes}")
    if role == "client":
        print(f"[RescueMesh Pair] Open the Client Portal in your browser: http://{host_ip}:{http_port}")
        return

    # Barrier: wait until all 3 cloud nodes have real (non-loopback) IPs so every node launches with the exact same RM_NODES!
    while "127.0.0.1" in rm_nodes:
        try:
            with urllib.request.urlopen(state_url, timeout=5) as resp:
                st = json.loads(resp.read().decode("utf-8"))
            rm_nodes = st.get("rm_nodes", rm_nodes)
            ready = sum(1 for n in st.get("nodes", []) if n.get("host") != "127.0.0.1")
            if "127.0.0.1" not in rm_nodes:
                break
            print(f"[RescueMesh Pair] Waiting for all 3 cloud PCs to pair ({ready}/3 ready)... RM_NODES={rm_nodes}")
        except Exception as e:
            print(f"[RescueMesh Pair] Polling host ({e})...")
        time.sleep(1.0)

    print(f"[RescueMesh Pair] All 3 cloud PCs paired! Final RM_NODES={rm_nodes}")
    ok, bin_or_err = ensure_built()
    if not ok:
        raise SystemExit(f"Build failed:\n{bin_or_err}")
    env = os.environ.copy()
    env["RM_NODE_ID"] = str(slot if slot in (1, 2, 3) else 1)
    env["RM_NODES"] = rm_nodes
    print(f"[RescueMesh Pair] Launching local Rust cloud node {env['RM_NODE_ID']}...")
    os.execvpe(bin_or_err, [bin_or_err, "node"], env)


def main() -> None:
    parser = argparse.ArgumentParser(description="RescueMesh Unified 6-PC Control Center")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument("--join", type=str, default="", help="Join Host using its RM-... pairing code")
    parser.add_argument("--role", choices=("node", "client"), default="node", help="Role when using --join")
    parser.add_argument("--slot", "--node-id", dest="slot", type=int, default=2, help="PC slot (1..6) when using --join")
    parser.add_argument("--udp-port", type=int, default=0, help="Override UDP port when using --join")
    args = parser.parse_args()

    if args.join:
        run_join_agent(args.join, args.role, args.slot, args.udp_port or None)
        return

    lan_ip = detect_lan_ip()
    manager = ClusterManager(lan_ip, args.port)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(manager))

    def shutdown(_sig, _frame):
        print("\nShutting down RescueMesh Control Center...")
        manager.stop_local_cluster()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print("=" * 68)
    print("  RescueMesh Unified 6-PC Control Center & Client Portal")
    print(f"  Local URL:       http://127.0.0.1:{args.port}")
    print(f"  LAN URL (6 PCs): http://{lan_ip}:{args.port}")
    print(f"  Pairing Code:    {manager.pair_code}")
    print(f"  Join Cloud PC:   python3 gui/dashboard.py --join {manager.pair_code} --role node --slot 2")
    print(f"  Join Client PC:  python3 gui/dashboard.py --join {manager.pair_code} --role client --slot 4")
    print("=" * 68)
    server.serve_forever()


if __name__ == "__main__":
    main()

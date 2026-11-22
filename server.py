import base64
import collections
import hashlib
import json
import os
import re
import socket
import ssl
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "panel_config.json")
EXAMPLE_CONFIG_FILE = os.path.join(BASE_DIR, "panel_config.example.json")
_PARENT_PEAK = os.path.join(os.path.dirname(BASE_DIR), "clasher_peak_stats.json")
PEAK_FILE = _PARENT_PEAK if os.path.exists(_PARENT_PEAK) else os.path.join(BASE_DIR, "clasher_peak_stats.json")
LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = 8766

CONFIG_LOCK = threading.Lock()
STATE_LOCK = threading.Lock()
PEAK_LOCK = threading.Lock()

ANSI_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
MC_COLOR_RE = re.compile(r"§(?:#[0-9a-fA-F]{6}|.)")

# In-memory rolling history & chat buffers
SERVER_METRICS: dict[str, dict] = {}
SERVER_HISTORY: dict[str, collections.deque] = {}
SERVER_LIMITS: dict[str, dict] = {}
LAST_NET_PING: dict = {}
NET_PING_FAILS: int = 0
CHAT_LOG: collections.deque = collections.deque(maxlen=250)
RAW_CONSOLE_LOG: collections.deque = collections.deque(maxlen=300)
WS_STATUS: dict[str, str] = {"survival": "disconnected"}
WS_STOP_EVENTS: dict[str, threading.Event] = {}


def load_config() -> dict:
    with CONFIG_LOCK:
        if not os.path.exists(CONFIG_FILE) and os.path.exists(EXAMPLE_CONFIG_FILE):
            with open(EXAMPLE_CONFIG_FILE, "r", encoding="utf-8") as src, open(CONFIG_FILE, "w", encoding="utf-8") as dst:
                dst.write(src.read())
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            return json.load(f)


def save_config(cfg: dict) -> None:
    with CONFIG_LOCK:
        tmp = CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2)
        os.replace(tmp, CONFIG_FILE)


# -----------------------------------------------------------------------------
# All-time peak storage (shared with clasher_peak_stats.json)
# -----------------------------------------------------------------------------

def load_peak() -> dict:
    try:
        if os.path.exists(PEAK_FILE):
            with open(PEAK_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
                return {
                    "all_time_peak": int(d.get("all_time_peak", 81)),
                    "all_time_peak_at": str(d.get("all_time_peak_at", "Historical record")),
                }
    except Exception:
        pass
    return {"all_time_peak": 81, "all_time_peak_at": "Historical record"}


def update_peak(online_now: int) -> dict:
    with PEAK_LOCK:
        stats = load_peak()
        if online_now > stats["all_time_peak"]:
            stats["all_time_peak"] = online_now
            stats["all_time_peak_at"] = datetime.now().strftime("%d %b %Y, %I:%M %p")
            tmp = PEAK_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(stats, f, indent=2)
            os.replace(tmp, PEAK_FILE)
        return stats


# -----------------------------------------------------------------------------
# Direct Minecraft TCP Server List Ping (0-second cache)
# -----------------------------------------------------------------------------

def _pack_varint(val: int) -> bytes:
    out = bytearray()
    while True:
        part = val & 0x7F
        val >>= 7
        if val:
            out.append(part | 0x80)
        else:
            out.append(part)
            break
    return bytes(out)


def _read_varint(sock: socket.socket) -> int:
    num = 0
    for i in range(5):
        b = sock.recv(1)
        if not b:
            raise EOFError("EOF reading varint")
        byte = b[0]
        num |= (byte & 0x7F) << (7 * i)
        if not (byte & 0x80):
            return num
    raise ValueError("VarInt overflow")


def _recv_exact(sock: socket.socket, length: int) -> bytes:
    buf = bytearray()
    while len(buf) < length:
        chunk = sock.recv(length - len(buf))
        if not chunk:
            raise EOFError("EOF reading payload")
        buf.extend(chunk)
    return bytes(buf)


def ping_minecraft(host: str, port: int, timeout: float = 3.5) -> dict:
    t0 = time.perf_counter()
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            hb = host.encode("utf-8")
            hs = _pack_varint(0x00) + _pack_varint(767) + _pack_varint(len(hb)) + hb + struct.pack(">H", port) + _pack_varint(1)
            sock.sendall(_pack_varint(len(hs)) + hs)
            sock.sendall(b"\x01\x00")
            _read_varint(sock)
            if _read_varint(sock) != 0x00:
                raise ValueError("Unexpected packet id")
            jlen = _read_varint(sock)
            raw = json.loads(_recv_exact(sock, jlen).decode("utf-8", errors="replace"))
            ms = int((time.perf_counter() - t0) * 1000)
            players = raw.get("players", {})
            online_now = int(players.get("online", 0))
            peak = update_peak(online_now)
            return {
                "online": True,
                "players_online": online_now,
                "players_max": int(players.get("max", 0)),
                "latency_ms": ms,
                "all_time_peak": peak["all_time_peak"],
                "all_time_peak_at": peak["all_time_peak_at"],
                "version": raw.get("version", {}).get("name", ""),
                "icon": raw.get("favicon", ""),
            }
    except Exception as exc:
        peak = load_peak()
        return {
            "online": False,
            "players_online": 0,
            "players_max": 0,
            "latency_ms": None,
            "all_time_peak": peak["all_time_peak"],
            "all_time_peak_at": peak["all_time_peak_at"],
            "error": str(exc),
        }


# -----------------------------------------------------------------------------
# Pterodactyl Client API helpers (zero external dependencies)
# -----------------------------------------------------------------------------

def ptero_request(panel_url: str, api_key: str, path: str, method: str = "GET", payload: dict | None = None) -> dict:
    base = panel_url.rstrip("/")
    url = f"{base}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "WebPanelControl/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=6) as resp:
        body = resp.read().decode("utf-8", errors="replace")
        return json.loads(body) if body.strip() else {}


def fetch_server_limits(srv: dict) -> dict:
    try:
        res = ptero_request(srv["panel_url"], srv["api_key"], f"/api/client/servers/{srv['server_id']}")
        attrs = res.get("attributes", {})
        limits = attrs.get("limits", {})
        return {
            "memory_limit_mb": limits.get("memory", 0),
            "disk_limit_mb": limits.get("disk", 0),
            "cpu_limit_pct": limits.get("cpu", 0),
            "name": attrs.get("name", srv["label"]),
        }
    except Exception:
        return {"memory_limit_mb": 0, "disk_limit_mb": 0, "cpu_limit_pct": 0, "name": srv["label"]}


def poll_all_servers_loop():
    """Polls direct-TCP (mc_ping) servers every 5s. Pterodactyl servers receive live stats over WebSocket (zero HTTP polling)."""
    ping_peaks: dict[str, int] = {}
    while True:
        cfg = load_config()
        for srv in cfg.get("servers", []):
            key = srv["key"]
            mode = srv.get("mode", "pterodactyl")
            if mode != "mc_ping":
                api_key = (srv.get("api_key") or "").strip()
                panel_url = (srv.get("panel_url") or "").strip()
                server_id = (srv.get("server_id") or "").strip()
                if not api_key or not panel_url or not server_id:
                    with STATE_LOCK:
                        SERVER_METRICS[key] = {
                            "key": key,
                            "label": srv["label"],
                            "mode": "pterodactyl",
                            "accent": srv.get("accent", "#38bdf8"),
                            "configured": False,
                            "state": "unconfigured",
                            "message": "Paste your Ateex.Cloud Client API key in ⚙ Panel Settings to unlock live CPU/RAM graphs & Survival chat.",
                        }
                continue

            mc_host = (srv.get("mc_host") or "").strip()
            mc_port = int(srv.get("mc_port", 25565))
            ping = ping_minecraft(mc_host, mc_port)
            if not ping.get("online"):
                with STATE_LOCK:
                    prev = SERVER_METRICS.get(key)
                    if prev and prev.get("state") == "running" and prev.get("_fails", 0) < 2:
                        prev["_fails"] = prev.get("_fails", 0) + 1
                        continue
            online_now = ping.get("players_online", 0)
            ping_peaks[key] = max(ping_peaks.get(key, 0), online_now)
            point = {"t": int(time.time()), "players": online_now, "latency_ms": ping.get("latency_ms") or 0}
            with STATE_LOCK:
                hist = SERVER_HISTORY.setdefault(key, collections.deque(maxlen=60))
                hist.append(point)
                SERVER_METRICS[key] = {
                    "key": key,
                    "label": srv["label"],
                    "mode": "mc_ping",
                    "accent": srv.get("accent", "#f59e0b"),
                    "configured": True,
                    "state": "running" if ping.get("online") else "offline",
                    "mc_address": f"{mc_host}:{mc_port}",
                    "players_online": online_now,
                    "players_max": ping.get("players_max", 0),
                    "session_peak": ping_peaks[key],
                    "latency_ms": ping.get("latency_ms"),
                    "version": ping.get("version", ""),
                    "history": list(hist),
                    "error": None if ping.get("online") else ping.get("error"),
                    "_fails": 0,
                }
        time.sleep(5)


# -----------------------------------------------------------------------------
# Pure-Python RFC 6455 WebSocket Client for Live Survival Chat Stream
# -----------------------------------------------------------------------------

def _ws_send_frame(sock: socket.socket, text: str) -> None:
    payload = text.encode("utf-8")
    mask_key = os.urandom(4)
    header = bytearray([0x81])
    length = len(payload)
    if length < 126:
        header.append(0x80 | length)
    elif length < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack(">H", length))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack(">Q", length))
    masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    sock.sendall(bytes(header) + mask_key + masked)


def _ws_recv_frame(sock: socket.socket) -> tuple[int, bytes]:
    hdr = _recv_exact(sock, 2)
    opcode = hdr[0] & 0x0F
    masked = bool(hdr[1] & 0x80)
    length = hdr[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", _recv_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", _recv_exact(sock, 8))[0]
    mask = _recv_exact(sock, 4) if masked else b""
    data = _recv_exact(sock, length) if length else b""
    if masked:
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return opcode, data


def _clean_line(raw: str) -> str:
    return MC_COLOR_RE.sub("", ANSI_RE.sub("", raw)).strip()


def _is_chat_line(line: str) -> bool:
    if not line:
        return False
    lower = line.lower()
    noise_terms = (
        "issued server command:", "uuid of player", "logged in with entity id",
        "lost connection:", "exception", "at com.", "at net.", "at org.", "at java.",
        "saving chunks", "saving worlds", "can't keep up", "moved too quickly",
        "moved wrongly", "anticheat", "websocket", "[essentials] console"
    )
    if any(noise in lower for noise in noise_terms):
        return False
    if "[async chat thread" in lower or "[chat]" in lower or "[not secure]" in lower:
        return True
    if re.search(r"INFO\]:\s*<[^>]{2,24}>\s+.+", line):
        return True
    if re.search(r"INFO\]:\s*(?:\[[^\]]+\]\s*)*[^\s:]{2,24}\s*(?:»|›|->|:|>)\s+.+", line):
        return True
    return False


def _console_ws_worker(srv: dict, stop_event: threading.Event, start_delay: float = 0.0):
    key = srv["key"]
    label = srv["label"]
    stream_chat = bool(srv.get("stream_chat", False))
    last_hist_at = 0.0
    if start_delay > 0:
        stop_event.wait(start_delay)

    while not stop_event.is_set():
        api_key = (srv.get("api_key") or "").strip()
        panel_url = (srv.get("panel_url") or "").strip()
        server_id = (srv.get("server_id") or "").strip()
        if not api_key or not panel_url or not server_id:
            WS_STATUS[key] = "unconfigured"
            stop_event.wait(5)
            continue
        try:
            WS_STATUS[key] = "connecting"
            if key not in SERVER_LIMITS or not SERVER_LIMITS[key].get("memory_limit_mb"):
                SERVER_LIMITS[key] = fetch_server_limits(srv)
                time.sleep(0.6)
            ws_info = ptero_request(panel_url, api_key, f"/api/client/servers/{server_id}/websocket")
            token = ws_info["data"]["token"]
            ws_url = ws_info["data"]["socket"]
            parsed = urllib.parse.urlparse(ws_url)
            use_tls = parsed.scheme == "wss"
            host = parsed.hostname
            port = parsed.port or (443 if use_tls else 80)
            path = parsed.path + (f"?{parsed.query}" if parsed.query else "")

            raw_sock = socket.create_connection((host, port), timeout=10)
            sock = ssl.create_default_context().wrap_socket(raw_sock, server_hostname=host) if use_tls else raw_sock
            sock.settimeout(30)

            ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
            origin = panel_url.rstrip("/")
            handshake = (
                f"GET {path} HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                f"Origin: {origin}\r\n"
                f"Upgrade: websocket\r\n"
                f"Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {ws_key}\r\n"
                f"Sec-WebSocket-Version: 13\r\n\r\n"
            )
            sock.sendall(handshake.encode("utf-8"))
            resp = b""
            while b"\r\n\r\n" not in resp:
                chunk = sock.recv(1024)
                if not chunk:
                    raise EOFError("WebSocket handshake closed")
                resp += chunk
            if b"101 " not in resp.split(b"\r\n", 1)[0]:
                raise RuntimeError("WebSocket upgrade rejected")

            _ws_send_frame(sock, json.dumps({"event": "auth", "args": [token]}))

            while not stop_event.is_set():
                try:
                    opcode, data = _ws_recv_frame(sock)
                except socket.timeout:
                    continue
                if opcode == 0x08:
                    break
                if opcode == 0x09:
                    continue
                if opcode != 0x01:
                    continue
                msg = json.loads(data.decode("utf-8", errors="replace"))
                ev = msg.get("event")
                args = msg.get("args", [])
                if ev == "auth success":
                    WS_STATUS[key] = "connected"
                    _ws_send_frame(sock, json.dumps({"event": "send stats", "args": [None]}))
                    if stream_chat:
                        _ws_send_frame(sock, json.dumps({"event": "send logs", "args": [None]}))
                elif ev == "token expiring":
                    refreshed = ptero_request(panel_url, api_key, f"/api/client/servers/{server_id}/websocket")
                    _ws_send_frame(sock, json.dumps({"event": "auth", "args": [refreshed["data"]["token"]]}))
                elif ev == "stats" and args:
                    st = json.loads(args[0]) if isinstance(args[0], str) else args[0]
                    cpu = round(float(st.get("cpu_absolute", 0.0)), 1)
                    ram_mb = round(float(st.get("memory_bytes", 0)) / (1024 * 1024), 1)
                    ram_lim_ws = round(float(st.get("memory_limit_bytes", 0)) / (1024 * 1024), 1)
                    disk_gb = round(float(st.get("disk_bytes", 0)) / (1024 * 1024 * 1024), 2)
                    net_obj = st.get("network", {}) or {}
                    rx_mb = round(float(net_obj.get("rx_bytes", 0)) / (1024 * 1024), 1)
                    tx_mb = round(float(net_obj.get("tx_bytes", 0)) / (1024 * 1024), 1)
                    uptime_ms = int(st.get("uptime", 0))
                    state = st.get("state", "running")
                    limits = SERVER_LIMITS.get(key, {})
                    ram_limit_mb = limits.get("memory_limit_mb") or ram_lim_ws
                    now_t = time.time()
                    with STATE_LOCK:
                        hist = SERVER_HISTORY.setdefault(key, collections.deque(maxlen=60))
                        if now_t - last_hist_at >= 4.0 or not hist:
                            hist.append({"t": int(now_t), "cpu": cpu, "ram_mb": ram_mb})
                            last_hist_at = now_t
                        SERVER_METRICS[key] = {
                            "key": key,
                            "label": label,
                            "mode": "pterodactyl",
                            "accent": srv.get("accent", "#38bdf8"),
                            "configured": True,
                            "state": state,
                            "cpu": cpu,
                            "cpu_limit": limits.get("cpu_limit_pct", 0),
                            "ram_mb": ram_mb,
                            "ram_limit_mb": ram_limit_mb,
                            "disk_gb": disk_gb,
                            "disk_limit_gb": round(limits.get("disk_limit_mb", 0) / 1024.0, 1),
                            "rx_mb": rx_mb,
                            "tx_mb": tx_mb,
                            "uptime_sec": uptime_ms // 1000,
                            "history": list(hist),
                            "error": None,
                        }
                elif ev == "status" and args:
                    with STATE_LOCK:
                        if key in SERVER_METRICS:
                            SERVER_METRICS[key]["state"] = str(args[0])
                elif ev == "console output" and args and stream_chat:
                    for raw_line in str(args[0]).splitlines():
                        clean = _clean_line(raw_line)
                        if not clean:
                            continue
                        ts = datetime.now().strftime("%H:%M:%S")
                        entry = {"time": ts, "server": label, "text": clean}
                        with STATE_LOCK:
                            RAW_CONSOLE_LOG.append(entry)
                            if _is_chat_line(clean):
                                CHAT_LOG.append(entry)
            sock.close()
        except Exception as exc:
            WS_STATUS[key] = f"reconnecting ({exc})"
            if stream_chat:
                with STATE_LOCK:
                    RAW_CONSOLE_LOG.append({"time": datetime.now().strftime("%H:%M:%S"), "server": label, "text": f"[WebSocket reconnecting: {exc}]"})
            stop_event.wait(8)


def restart_chat_streams():
    for ev in WS_STOP_EVENTS.values():
        ev.set()
    WS_STOP_EVENTS.clear()
    cfg = load_config()
    delay = 0.0
    for srv in cfg.get("servers", []):
        if srv.get("mode", "pterodactyl") == "pterodactyl":
            stop_ev = threading.Event()
            WS_STOP_EVENTS[srv["key"]] = stop_ev
            t = threading.Thread(target=_console_ws_worker, args=(srv, stop_ev, delay), daemon=True)
            t.start()
            delay += 2.0


# -----------------------------------------------------------------------------
# HTTP Server
# -----------------------------------------------------------------------------

class AdminHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, obj: dict, code: int = 200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            with open(os.path.join(BASE_DIR, "index.html"), "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/api/dashboard":
            global LAST_NET_PING, NET_PING_FAILS
            cfg = load_config()
            net = cfg.get("network", {})
            mc = ping_minecraft(net.get("mc_host", "play.clashernetwork.fun"), int(net.get("mc_port", 25565)))
            if mc.get("online"):
                LAST_NET_PING = mc
                NET_PING_FAILS = 0
            else:
                NET_PING_FAILS += 1
                if LAST_NET_PING.get("online") and NET_PING_FAILS < 3:
                    mc = LAST_NET_PING
            with STATE_LOCK:
                servers = [SERVER_METRICS.get(s["key"], {"key": s["key"], "label": s["label"], "mode": s.get("mode", "pterodactyl"), "configured": True, "state": "starting"}) for s in cfg.get("servers", [])]
                chat = list(CHAT_LOG)[-120:]
                raw = list(RAW_CONSOLE_LOG)[-150:]
            self._send_json({"network": mc, "servers": servers, "chat": chat, "console": raw, "ws_status": WS_STATUS.get("survival", "disconnected")})
            return

        if path == "/api/config":
            cfg = load_config()
            # Mask API keys slightly when sending back? Keep editable locally on 127.0.0.1 only
            self._send_json(cfg)
            return

        self.send_error(404, "Not found")

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8", errors="replace") if length else "{}"
        try:
            payload = json.loads(body)
        except Exception:
            self._send_json({"ok": False, "error": "Invalid JSON"}, 400)
            return

        if path == "/api/config":
            save_config(payload)
            restart_chat_streams()
            self._send_json({"ok": True})
            return

        if path == "/api/command":
            server_key = payload.get("server_key", "survival")
            command = (payload.get("command") or "").strip()
            if not command:
                self._send_json({"ok": False, "error": "Empty command"}, 400)
                return
            cfg = load_config()
            srv = next((s for s in cfg.get("servers", []) if s["key"] == server_key), None)
            if not srv or not srv.get("api_key"):
                self._send_json({"ok": False, "error": "Server API key not configured"}, 400)
                return
            try:
                ptero_request(srv["panel_url"], srv["api_key"], f"/api/client/servers/{srv['server_id']}/command", method="POST", payload={"command": command})
                self._send_json({"ok": True})
            except Exception as exc:
                self._send_json({"ok": False, "error": str(exc)}, 500)
            return

        self.send_error(404, "Not found")


if __name__ == "__main__":
    threading.Thread(target=poll_all_servers_loop, daemon=True).start()
    restart_chat_streams()
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), AdminHandler)
    print(f"Clasher Network Admin Dashboard running at http://{LISTEN_HOST}:{LISTEN_PORT}/", flush=True)
    server.serve_forever()

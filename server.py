import base64
import collections
import json
import os
import re
import socket
import sqlite3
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
METRICS_DB_FILE = os.path.join(BASE_DIR, "metrics_history.db")
LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = 8766

CONFIG_LOCK = threading.Lock()
STATE_LOCK = threading.Lock()
PEAK_LOCK = threading.Lock()
DB_LOCK = threading.Lock()

ANSI_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
MC_COLOR_RE = re.compile(r"§(?:#[0-9a-fA-F]{6}|.)")

DEFAULT_ALERTS = {
    "discord_webhook": "",
    "cpu_percent_threshold": 95,
    "disk_percent_threshold": 90,
    "highlight_keywords": ["hacker", "hack", "scam", "dupe", "lag", "admin", "staff"],
}

# In-memory rolling live buffers
SERVER_METRICS: dict[str, dict] = {}
SERVER_HISTORY: dict[str, collections.deque] = {}
SERVER_LIMITS: dict[str, dict] = {}
NETWORK_HISTORY: collections.deque = collections.deque(maxlen=60)
LAST_NET_PING: dict = {}
NET_PING_FAILS: int = 0
CHAT_LOG: collections.deque = collections.deque(maxlen=300)
SURVIVAL_CONSOLE_LOG: collections.deque = collections.deque(maxlen=300)
PROXY_CONSOLE_LOG: collections.deque = collections.deque(maxlen=300)
ALERTS_LOG: collections.deque = collections.deque(maxlen=50)
ALERT_COOLDOWNS: dict[str, float] = {}
WS_STATUS: dict[str, str] = {"survival": "disconnected", "proxy": "disconnected"}
WS_STOP_EVENTS: dict[str, threading.Event] = {}


def load_config() -> dict:
    with CONFIG_LOCK:
        if not os.path.exists(CONFIG_FILE) and os.path.exists(EXAMPLE_CONFIG_FILE):
            with open(EXAMPLE_CONFIG_FILE, "r", encoding="utf-8") as src, open(CONFIG_FILE, "w", encoding="utf-8") as dst:
                dst.write(src.read())
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            cfg = json.load(f)
        alerts = cfg.setdefault("alerts", {})
        for k, v in DEFAULT_ALERTS.items():
            alerts.setdefault(k, v)
        return cfg


def save_config(cfg: dict) -> None:
    with CONFIG_LOCK:
        tmp = CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2)
        os.replace(tmp, CONFIG_FILE)


# -----------------------------------------------------------------------------
# SQLite 24-Hour Persistent Metrics Store
# -----------------------------------------------------------------------------

def init_metrics_db():
    with DB_LOCK:
        conn = sqlite3.connect(METRICS_DB_FILE)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS samples (
                    server_key TEXT NOT NULL,
                    ts INTEGER NOT NULL,
                    online INTEGER NOT NULL,
                    cpu REAL DEFAULT 0,
                    ram_mb REAL DEFAULT 0,
                    players INTEGER DEFAULT 0,
                    latency_ms INTEGER DEFAULT 0
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_samples_key_ts ON samples(server_key, ts)")
            conn.commit()
        finally:
            conn.close()


def insert_metric_sample(server_key: str, online: bool, cpu: float = 0.0, ram_mb: float = 0.0, players: int = 0, latency_ms: int = 0):
    now = int(time.time())
    cutoff = now - 86400
    with DB_LOCK:
        conn = sqlite3.connect(METRICS_DB_FILE)
        try:
            conn.execute(
                "INSERT INTO samples(server_key, ts, online, cpu, ram_mb, players, latency_ms) VALUES(?,?,?,?,?,?,?)",
                (server_key, now, 1 if online else 0, cpu, ram_mb, players, latency_ms),
            )
            if now % 300 < 35:
                conn.execute("DELETE FROM samples WHERE ts < ?", (cutoff,))
            conn.commit()
        finally:
            conn.close()


def query_history(server_key: str, seconds: int) -> tuple[list[dict], float]:
    cutoff = int(time.time()) - seconds
    with DB_LOCK:
        conn = sqlite3.connect(METRICS_DB_FILE)
        try:
            rows = conn.execute(
                "SELECT ts, online, cpu, ram_mb, players, latency_ms FROM samples WHERE server_key=? AND ts>=? ORDER BY ts ASC",
                (server_key, cutoff),
            ).fetchall()
        finally:
            conn.close()
    if not rows:
        return [], 100.0
    uptime_pct = round((sum(r[1] for r in rows) / len(rows)) * 100.0, 1)
    # Downsample to <= 80 points for smooth canvas rendering
    step = max(1, len(rows) // 80)
    sampled = rows[::step]
    if sampled[-1] != rows[-1]:
        sampled.append(rows[-1])
    pts = [
        {"t": r[0], "online": bool(r[1]), "cpu": r[2], "ram_mb": r[3], "players": r[4], "latency_ms": r[5]}
        for r in sampled
    ]
    return pts, uptime_pct


def metrics_recorder_loop():
    """Persists a snapshot every 30s to SQLite for 15m / 1h / 6h / 24h graphs and uptime %."""
    while True:
        time.sleep(30)
        try:
            with STATE_LOCK:
                net = dict(LAST_NET_PING)
                servers = {k: dict(v) for k, v in SERVER_METRICS.items()}
            if net:
                insert_metric_sample(
                    "network",
                    bool(net.get("online")),
                    players=int(net.get("players_online", 0)),
                    latency_ms=int(net.get("latency_ms") or 0),
                )
            for key, s in servers.items():
                if not s.get("configured"):
                    continue
                is_up = s.get("state") == "running"
                insert_metric_sample(
                    key,
                    is_up,
                    cpu=float(s.get("cpu") or 0.0),
                    ram_mb=float(s.get("ram_mb") or 0.0),
                    players=int(s.get("players_online") or 0),
                    latency_ms=int(s.get("latency_ms") or 0),
                )
        except Exception:
            pass


# -----------------------------------------------------------------------------
# Smart Alerts + Optional Discord Webhook
# -----------------------------------------------------------------------------

def trigger_alert(alert_id: str, level: str, title: str, message: str, cooldown_sec: int = 300):
    now = time.time()
    with STATE_LOCK:
        last = ALERT_COOLDOWNS.get(alert_id, 0.0)
        if now - last < cooldown_sec:
            return
        ALERT_COOLDOWNS[alert_id] = now
        entry = {
            "id": f"{alert_id}-{int(now)}",
            "time": datetime.now().strftime("%H:%M:%S"),
            "level": level,
            "title": title,
            "message": message,
        }
        ALERTS_LOG.appendleft(entry)

    webhook = (load_config().get("alerts", {}).get("discord_webhook") or "").strip()
    if webhook.startswith("https://"):
        threading.Thread(target=_send_discord_webhook, args=(webhook, level, title, message), daemon=True).start()


def _send_discord_webhook(url: str, level: str, title: str, message: str):
    color = {"danger": 0xEF4444, "warn": 0xF59E0B, "success": 0x10B981}.get(level, 0x38BDF8)
    payload = {
        "username": "Web Panel Control",
        "embeds": [{
            "title": title,
            "description": message,
            "color": color,
            "footer": {"text": f"Clasher Network • {datetime.now().strftime('%d %b %Y, %I:%M %p')}"},
        }],
    }
    try:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json", "User-Agent": "WebPanelControl/1.1"},
        )
        with urllib.request.urlopen(req, timeout=6):
            pass
    except Exception:
        pass


# -----------------------------------------------------------------------------
# All-time peak storage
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
            old_peak = stats["all_time_peak"]
            stats["all_time_peak"] = online_now
            stats["all_time_peak_at"] = datetime.now().strftime("%d %b %Y, %I:%M %p")
            tmp = PEAK_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(stats, f, indent=2)
            os.replace(tmp, PEAK_FILE)
            trigger_alert(
                "new-peak",
                "success",
                f"🎉 New All-Time Peak: {online_now} Players!",
                f"Clasher Network broke the previous record of {old_peak} players!",
                cooldown_sec=60,
            )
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
# Pterodactyl Client API helpers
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
            "User-Agent": "WebPanelControl/1.1",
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
    """Polls direct-TCP (mc_ping) servers & top-level network every 5s."""
    global LAST_NET_PING, NET_PING_FAILS
    ping_peaks: dict[str, int] = {}
    while True:
        cfg = load_config()
        net_cfg = cfg.get("network", {})
        mc = ping_minecraft(net_cfg.get("mc_host", "play.clashernetwork.fun"), int(net_cfg.get("mc_port", 25565)))
        if mc.get("online"):
            if NET_PING_FAILS >= 3:
                trigger_alert("net-status", "success", "✅ Network Back Online", f"{net_cfg.get('mc_host')} is reachable again ({mc['players_online']} players).", cooldown_sec=60)
            LAST_NET_PING = mc
            NET_PING_FAILS = 0
            with STATE_LOCK:
                NETWORK_HISTORY.append({"t": int(time.time()), "players": mc["players_online"], "latency_ms": mc["latency_ms"] or 0})
        else:
            NET_PING_FAILS += 1
            if NET_PING_FAILS == 3:
                trigger_alert("net-offline", "danger", "🔴 Network Unreachable!", f"{net_cfg.get('mc_host')} failed 3 consecutive pings.")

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
                            "message": "Paste your Pterodactyl Client API key in ⚙ Panel Settings.",
                        }
                continue

            mc_host = (srv.get("mc_host") or "").strip()
            mc_port = int(srv.get("mc_port", 25565))
            ping = ping_minecraft(mc_host, mc_port)
            if not ping.get("online"):
                with STATE_LOCK:
                    prev = SERVER_METRICS.get(key)
                    fails = (prev.get("_fails", 0) + 1) if prev else 1
                    if prev and prev.get("state") == "running" and fails < 3:
                        prev["_fails"] = fails
                        continue
                if fails == 3:
                    trigger_alert(f"offline-{key}", "danger", f"🔴 {srv['label']} Offline!", f"{mc_host}:{mc_port} stopped responding to pings.")
            else:
                with STATE_LOCK:
                    prev = SERVER_METRICS.get(key)
                    if prev and prev.get("state") == "offline":
                        trigger_alert(f"online-{key}", "success", f"✅ {srv['label']} Back Online", f"{mc_host}:{mc_port} is back online.", cooldown_sec=60)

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
                    "_fails": 0 if ping.get("online") else 3,
                }
        time.sleep(5)


# -----------------------------------------------------------------------------
# Pure-Python RFC 6455 WebSocket Client for Pterodactyl Stats & Live Console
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
                    cpu_limit = limits.get("cpu_limit_pct", 0)
                    ram_limit_mb = limits.get("memory_limit_mb") or ram_lim_ws
                    disk_limit_gb = round(limits.get("disk_limit_mb", 0) / 1024.0, 1)

                    # Threshold alerts
                    alerts_cfg = load_config().get("alerts", DEFAULT_ALERTS)
                    cpu_thresh = float(alerts_cfg.get("cpu_percent_threshold", 95))
                    disk_thresh = float(alerts_cfg.get("disk_percent_threshold", 90))
                    if cpu_limit > 0 and (cpu / cpu_limit) * 100.0 >= cpu_thresh:
                        trigger_alert(f"cpu-{key}", "warn", f"⚠️ High CPU on {label}", f"CPU hit {cpu}% (limit {cpu_limit}%).")
                    if disk_limit_gb > 0 and (disk_gb / disk_limit_gb) * 100.0 >= disk_thresh:
                        trigger_alert(f"disk-{key}", "danger", f"⚠️ Disk Almost Full on {label}", f"Disk at {disk_gb} GB / {disk_limit_gb} GB.")
                    if state == "offline":
                        trigger_alert(f"offline-{key}", "danger", f"🔴 {label} Offline!", f"Server state reported offline.")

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
                            "cpu_limit": cpu_limit,
                            "ram_mb": ram_mb,
                            "ram_limit_mb": ram_limit_mb,
                            "disk_gb": disk_gb,
                            "disk_limit_gb": disk_limit_gb,
                            "rx_mb": rx_mb,
                            "tx_mb": tx_mb,
                            "uptime_sec": uptime_ms // 1000,
                            "history": list(hist),
                            "error": None,
                        }
                elif ev == "status" and args:
                    new_state = str(args[0])
                    with STATE_LOCK:
                        if key in SERVER_METRICS:
                            SERVER_METRICS[key]["state"] = new_state
                    if new_state == "offline":
                        trigger_alert(f"offline-{key}", "danger", f"🔴 {label} Stopped / Crashed", f"Server transitioned to offline.")
                elif ev == "console output" and args:
                    for raw_line in str(args[0]).splitlines():
                        clean = _clean_line(raw_line)
                        if not clean:
                            continue
                        ts = datetime.now().strftime("%H:%M:%S")
                        entry = {"time": ts, "server": label, "text": clean}
                        with STATE_LOCK:
                            if key == "proxy":
                                PROXY_CONSOLE_LOG.append(entry)
                            elif stream_chat or key == "survival":
                                SURVIVAL_CONSOLE_LOG.append(entry)
                                if _is_chat_line(clean):
                                    CHAT_LOG.append(entry)
            sock.close()
        except Exception as exc:
            WS_STATUS[key] = f"reconnecting"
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

RANGE_SECONDS = {"live": 0, "15m": 900, "1h": 3600, "6h": 21600, "24h": 86400}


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
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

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
            rng = qs.get("range", ["live"])[0]
            range_sec = RANGE_SECONDS.get(rng, 0)
            cfg = load_config()
            with STATE_LOCK:
                net = dict(LAST_NET_PING) if LAST_NET_PING else {"online": False, "players_online": 0, "players_max": 100, **load_peak()}
                net_hist = list(NETWORK_HISTORY)
                servers = []
                for s in cfg.get("servers", []):
                    base_m = dict(SERVER_METRICS.get(s["key"], {"key": s["key"], "label": s["label"], "mode": s.get("mode", "pterodactyl"), "configured": True, "state": "starting"}))
                    servers.append(base_m)
                chat = list(CHAT_LOG)[-150:]
                surv_console = list(SURVIVAL_CONSOLE_LOG)[-150:]
                proxy_console = list(PROXY_CONSOLE_LOG)[-150:]
                alerts = list(ALERTS_LOG)[:25]
                ws_status = dict(WS_STATUS)

            if range_sec > 0:
                db_net_hist, net_uptime = query_history("network", range_sec)
                if db_net_hist:
                    net_hist = db_net_hist
                net["uptime_pct"] = net_uptime
                for srv in servers:
                    db_hist, up_pct = query_history(srv["key"], range_sec)
                    if db_hist:
                        srv["history"] = db_hist
                    srv["uptime_pct"] = up_pct
            else:
                _, net["uptime_pct"] = query_history("network", 86400)
                for srv in servers:
                    _, srv["uptime_pct"] = query_history(srv["key"], 86400)

            net["history"] = net_hist
            self._send_json({
                "network": net,
                "servers": servers,
                "chat": chat,
                "survival_console": surv_console,
                "proxy_console": proxy_console,
                "alerts": alerts,
                "ws_status": ws_status,
                "highlight_keywords": cfg.get("alerts", {}).get("highlight_keywords", DEFAULT_ALERTS["highlight_keywords"]),
            })
            return

        if path == "/api/config":
            self._send_json(load_config())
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

        if path == "/api/power":
            server_key = payload.get("server_key", "")
            signal = payload.get("signal", "")
            if signal not in ("start", "restart", "stop"):
                self._send_json({"ok": False, "error": "Invalid power signal"}, 400)
                return
            cfg = load_config()
            srv = next((s for s in cfg.get("servers", []) if s["key"] == server_key), None)
            if not srv or not srv.get("api_key"):
                self._send_json({"ok": False, "error": "Server API key not configured"}, 400)
                return
            try:
                ptero_request(srv["panel_url"], srv["api_key"], f"/api/client/servers/{srv['server_id']}/power", method="POST", payload={"signal": signal})
                trigger_alert(f"power-{server_key}-{signal}", "warn", f"⚡ Admin Action: {signal.upper()} {srv['label']}", f"Power signal '{signal}' sent from Web Panel Control.", cooldown_sec=5)
                self._send_json({"ok": True})
            except Exception as exc:
                self._send_json({"ok": False, "error": str(exc)}, 500)
            return

        self.send_error(404, "Not found")


if __name__ == "__main__":
    init_metrics_db()
    threading.Thread(target=poll_all_servers_loop, daemon=True).start()
    threading.Thread(target=metrics_recorder_loop, daemon=True).start()
    restart_chat_streams()
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), AdminHandler)
    print(f"Web Panel Control v1.1.0 running at http://{LISTEN_HOST}:{LISTEN_PORT}/", flush=True)
    server.serve_forever()

import collections
import concurrent.futures
import json
import queue
import random
import socket
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

from wpc import __version__
from wpc.alerts import AlertManager
from wpc.config import ConfigStore, PeakStore
from wpc.diagnostics import LogAnalyzer, strip_colors
from wpc.mc_ping import ping_minecraft
from wpc.storage import MetricsStore
from wpc.ws_client import RFC6455Client

RANGE_SECONDS = {
    "live": 0,
    "15m": 900,
    "1h": 3600,
    "6h": 21600,
    "24h": 86400,
}


def ptero_request(
    panel_url: str,
    api_key: str,
    path: str,
    method: str = "GET",
    payload: dict | None = None,
    timeout: float = 7.0,
) -> dict:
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
            "User-Agent": f"WebPanelControl/{__version__}",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", errors="replace")
        return json.loads(body) if body.strip() else {}


class EventBus:
    """Thread-safe Server-Sent Events pub/sub bus with drop-oldest backpressure."""

    def __init__(self, queue_size: int = 150):
        self._lock = threading.RLock()
        self._subscribers: set[queue.Queue] = set()
        self._queue_size = queue_size

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=self._queue_size)
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            self._subscribers.discard(q)

    def publish(self, event_type: str, data: dict) -> None:
        item = (event_type, data)
        with self._lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait(item)
            except queue.Full:
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
                try:
                    q.put_nowait(item)
                except queue.Full:
                    pass

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)


class PanelController:
    """Central runtime controller coordinating polling, Pterodactyl WebSockets,
    SQLite recording, log intelligence, alerts, and live SSE streaming.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        peak_store: PeakStore,
        metrics_store: MetricsStore,
    ):
        self.config_store = config_store
        self.peak_store = peak_store
        self.metrics_store = metrics_store
        self.events = EventBus()
        self.analyzer = LogAnalyzer(max_items=80)
        self.alerts = AlertManager(
            config_store,
            metrics_store,
            on_alert=lambda entry: self.events.publish("alert", entry),
        )

        self._state_lock = threading.RLock()
        self._stop_all = threading.Event()
        self._ws_stop_events: dict[str, threading.Event] = {}
        self._active_ws: dict[str, RFC6455Client] = {}
        self._ws_status: dict[str, str] = {}
        self._ws_errors: dict[str, str | None] = {}

        self.server_metrics: dict[str, dict] = {}
        self.server_history: dict[str, collections.deque] = {}
        self.server_limits: dict[str, dict] = {}
        self.network_history: collections.deque = collections.deque(maxlen=90)
        self.last_net_ping: dict = {}
        self._net_ping_fails: int = 0
        self._ping_peaks: dict[str, int] = {}

        self.chat_log: collections.deque = collections.deque(maxlen=400)
        self.console_logs: dict[str, collections.deque] = {}
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="wpc-ping"
        )

        # Hydrate recent audit log from SQLite across restarts
        for ev in reversed(self.metrics_store.query_events(kind="audit", limit=30)):
            self.analyzer.audit.appendleft(
                {
                    "ts": ev["ts"],
                    "time": ev["time"],
                    "server_key": ev["server_key"],
                    "server": ev["title"],
                    "actor": "Dashboard",
                    "command": ev["message"],
                }
            )

    def start(self) -> None:
        self._stop_all.clear()
        threading.Thread(target=self._poll_loop, daemon=True, name="wpc-poller").start()
        threading.Thread(target=self._recorder_loop, daemon=True, name="wpc-recorder").start()
        self.restart_ws_workers()

    def stop(self) -> None:
        self._stop_all.set()
        for ev in list(self._ws_stop_events.values()):
            ev.set()
        with self._state_lock:
            for ws in list(self._active_ws.values()):
                ws.close()
            self._active_ws.clear()
        self._executor.shutdown(wait=False)
        self.metrics_store.close()

    # ------------------------------------------------------------------
    # Parallel Direct-TCP Minecraft Ping Loop
    # ------------------------------------------------------------------

    def _poll_once(self) -> None:
        cfg = self.config_store.get()
        net_cfg = cfg.get("network", {})
        net_host = net_cfg.get("mc_host", "play.clashernetwork.fun")
        net_port = int(net_cfg.get("mc_port", 25565))

        futures: dict[str, concurrent.futures.Future] = {
            "__network__": self._executor.submit(ping_minecraft, net_host, net_port)
        }
        mc_servers: dict[str, dict] = {}
        ptero_tcp_fallback: dict[str, dict] = {}
        for srv in cfg.get("servers", []):
            key = srv["key"]
            mode = srv.get("mode", "pterodactyl")
            if mode == "mc_ping":
                host = (srv.get("mc_host") or "").strip()
                port = int(srv.get("mc_port", 25565))
                if host:
                    mc_servers[key] = srv
                    futures[key] = self._executor.submit(ping_minecraft, host, port)
                else:
                    with self._state_lock:
                        self.server_metrics[key] = {
                            "key": key,
                            "label": srv["label"],
                            "mode": "mc_ping",
                            "accent": srv.get("accent", "#f59e0b"),
                            "configured": False,
                            "state": "unconfigured",
                            "message": "Set Server IP/Host in ⚙ Settings.",
                        }
            else:
                if not (srv.get("api_key") and srv.get("panel_url") and srv.get("server_id")):
                    with self._state_lock:
                        self.server_metrics[key] = {
                            "key": key,
                            "label": srv["label"],
                            "mode": "pterodactyl",
                            "accent": srv.get("accent", "#38bdf8"),
                            "configured": False,
                            "state": "unconfigured",
                            "message": "Paste your Pterodactyl Client API key in ⚙ Settings.",
                        }
                else:
                    # If Panel WebSocket isn't connected yet & mc_host is configured, probe direct TCP for graceful liveness fallback
                    with self._state_lock:
                        ws_up = self._ws_status.get(key) == "connected"
                    fb_host = (srv.get("mc_host") or "").strip()
                    if not ws_up and fb_host:
                        ptero_tcp_fallback[key] = srv
                        futures[f"fb:{key}"] = self._executor.submit(
                            ping_minecraft, fb_host, int(srv.get("mc_port", 25565))
                        )

        # Top-level Network result
        try:
            mc = futures["__network__"].result(timeout=6.0)
        except Exception as exc:
            mc = {"online": False, "players_online": 0, "players_max": 0, "latency_ms": None, "error": str(exc)}

        if mc.get("online"):
            peak_stats, broke, old_peak = self.peak_store.update(mc["players_online"])
            if broke:
                self.alerts.trigger(
                    "new-peak",
                    "success",
                    f"🎉 New All-Time Peak: {mc['players_online']} Players!",
                    f"{net_cfg.get('name', 'Network')} broke the previous record of {old_peak} players!",
                    server_key="network",
                    cooldown_sec=60,
                )
            if self._net_ping_fails >= 3:
                self.alerts.trigger(
                    "net-status",
                    "success",
                    "✅ Network Back Online",
                    f"{net_host} is reachable again ({mc['players_online']} players).",
                    server_key="network",
                    cooldown_sec=60,
                )
            self._net_ping_fails = 0
            mc.update(peak_stats)
            with self._state_lock:
                self.last_net_ping = mc
                self.network_history.append(
                    {"t": int(time.time()), "players": mc["players_online"], "latency_ms": mc["latency_ms"] or 0}
                )
        else:
            self._net_ping_fails += 1
            peak_stats = self.peak_store.load()
            if self._net_ping_fails >= 3:
                mc.update(peak_stats)
                with self._state_lock:
                    self.last_net_ping = mc
            if self._net_ping_fails == 3:
                self.alerts.trigger(
                    "net-offline",
                    "danger",
                    "🔴 Network Unreachable!",
                    f"{net_host}:{net_port} failed 3 consecutive TCP pings.",
                    server_key="network",
                )

        # Direct TCP mc_ping servers
        for key, srv in mc_servers.items():
            try:
                ping = futures[key].result(timeout=6.0)
            except Exception as exc:
                ping = {"online": False, "players_online": 0, "players_max": 0, "latency_ms": None, "error": str(exc)}

            mc_host = srv["mc_host"]
            mc_port = int(srv.get("mc_port", 25565))
            if not ping.get("online"):
                with self._state_lock:
                    prev = self.server_metrics.get(key)
                    fails = (prev.get("_fails", 0) + 1) if prev else 1
                    if prev and prev.get("state") == "running" and fails < 3:
                        prev["_fails"] = fails
                        continue
                if fails == 3:
                    self.alerts.trigger(
                        f"offline-{key}",
                        "danger",
                        f"🔴 {srv['label']} Offline!",
                        f"{mc_host}:{mc_port} stopped responding to pings.",
                        server_key=key,
                    )
            else:
                with self._state_lock:
                    prev = self.server_metrics.get(key)
                    was_offline = bool(prev and prev.get("state") == "offline")
                if was_offline:
                    self.alerts.trigger(
                        f"online-{key}",
                        "success",
                        f"✅ {srv['label']} Back Online",
                        f"{mc_host}:{mc_port} is responding again ({ping.get('players_online', 0)} players).",
                        server_key=key,
                        cooldown_sec=60,
                    )

            online_now = int(ping.get("players_online", 0))
            self._ping_peaks[key] = max(self._ping_peaks.get(key, 0), online_now)
            point = {"t": int(time.time()), "players": online_now, "latency_ms": ping.get("latency_ms") or 0}
            with self._state_lock:
                hist = self.server_history.setdefault(key, collections.deque(maxlen=90))
                hist.append(point)
                self.server_metrics[key] = {
                    "key": key,
                    "label": srv["label"],
                    "mode": "mc_ping",
                    "accent": srv.get("accent", "#f59e0b"),
                    "configured": True,
                    "state": "running" if ping.get("online") else "offline",
                    "mc_address": f"{mc_host}:{mc_port}",
                    "players_online": online_now,
                    "players_max": int(ping.get("players_max", 0)),
                    "session_peak": self._ping_peaks[key],
                    "latency_ms": ping.get("latency_ms"),
                    "version": ping.get("version", ""),
                    "motd": ping.get("motd", ""),
                    "sample_players": ping.get("sample_players", []),
                    "history": list(hist),
                    "error": None if ping.get("online") else ping.get("error"),
                    "_fails": 0 if ping.get("online") else 3,
                }

        # Graceful TCP liveness fallback for Pterodactyl nodes while panel WS is down/403
        for key, srv in ptero_tcp_fallback.items():
            try:
                fb = futures[f"fb:{key}"].result(timeout=6.0)
            except Exception:
                continue
            if not fb.get("online"):
                continue
            with self._state_lock:
                if self._ws_status.get(key) == "connected":
                    continue
                cur = self.server_metrics.setdefault(
                    key,
                    {
                        "key": key,
                        "label": srv["label"],
                        "mode": "pterodactyl",
                        "accent": srv.get("accent", "#38bdf8"),
                        "configured": True,
                        "state": "running",
                    },
                )
                cur["tcp_fallback"] = {
                    "online": True,
                    "players_online": int(fb.get("players_online", 0)),
                    "players_max": int(fb.get("players_max", 0)),
                    "latency_ms": fb.get("latency_ms"),
                    "version": fb.get("version", ""),
                }
                if cur.get("state") in ("starting", "reconnecting"):
                    cur["state"] = "running"

        self.events.publish("tick", {"ts": int(time.time())})

    def _poll_loop(self) -> None:
        while not self._stop_all.is_set():
            try:
                self._poll_once()
            except Exception:
                pass
            self._stop_all.wait(5.0)

    # ------------------------------------------------------------------
    # Batched 30s SQLite Recorder
    # ------------------------------------------------------------------

    def _record_snapshot_now(self) -> None:
        now = int(time.time())
        rows: list[tuple[str, int, int, float, float, int, int]] = []
        with self._state_lock:
            net = dict(self.last_net_ping)
            servers = {k: dict(v) for k, v in self.server_metrics.items()}
        if net:
            rows.append(
                (
                    "network",
                    now,
                    1 if net.get("online") else 0,
                    0.0,
                    0.0,
                    int(net.get("players_online") or 0),
                    int(net.get("latency_ms") or 0),
                )
            )
        for key, s in servers.items():
            if not s.get("configured"):
                continue
            if s.get("mode") == "pterodactyl" and s.get("cpu") is None:
                continue
            rows.append(
                (
                    key,
                    now,
                    1 if s.get("state") == "running" else 0,
                    float(s.get("cpu") or 0.0),
                    float(s.get("ram_mb") or 0.0),
                    int(s.get("players_online") or 0),
                    int(s.get("latency_ms") or 0),
                )
            )
        if rows:
            self.metrics_store.insert_samples_batch(rows)

    def _recorder_loop(self) -> None:
        # Capture first snapshot quickly after initial poll so 15m/24h tabs populate fast
        if self._stop_all.wait(8.0):
            return
        while not self._stop_all.is_set():
            try:
                self._record_snapshot_now()
            except Exception:
                pass
            self._stop_all.wait(30.0)

    # ------------------------------------------------------------------
    # Pterodactyl Wings WebSocket Workers (Zero HTTP Polling!)
    # ------------------------------------------------------------------

    def _fetch_server_limits(self, srv: dict) -> dict:
        try:
            res = ptero_request(
                srv["panel_url"], srv["api_key"], f"/api/client/servers/{srv['server_id']}"
            )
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

    def _ws_worker(self, srv: dict, stop_event: threading.Event, start_delay: float = 0.0) -> None:
        key = srv["key"]
        label = srv["label"]
        stream_chat = bool(srv.get("stream_chat", False))
        last_hist_at = 0.0
        backoff = 2.0

        if start_delay > 0 and stop_event.wait(start_delay):
            return

        while not stop_event.is_set() and not self._stop_all.is_set():
            api_key = (srv.get("api_key") or "").strip()
            panel_url = (srv.get("panel_url") or "").strip()
            server_id = (srv.get("server_id") or "").strip()
            if not api_key or not panel_url or not server_id:
                with self._state_lock:
                    self._ws_status[key] = "unconfigured"
                stop_event.wait(5.0)
                continue

            client: RFC6455Client | None = None
            try:
                with self._state_lock:
                    self._ws_status[key] = "connecting"

                if key not in self.server_limits or not self.server_limits[key].get("memory_limit_mb"):
                    self.server_limits[key] = self._fetch_server_limits(srv)
                    if stop_event.wait(0.6):
                        break

                ws_info = ptero_request(
                    panel_url, api_key, f"/api/client/servers/{server_id}/websocket"
                )
                token = ws_info["data"]["token"]
                ws_url = ws_info["data"]["socket"]

                client = RFC6455Client.connect(
                    ws_url, origin=panel_url, timeout=10.0, read_timeout=25.0
                )
                client.send_text(json.dumps({"event": "auth", "args": [token]}))

                with self._state_lock:
                    self._active_ws[key] = client

                idle_timeouts = 0
                while not stop_event.is_set() and not self._stop_all.is_set():
                    try:
                        text, closed = client.recv_message()
                        idle_timeouts = 0
                    except socket.timeout:
                        idle_timeouts += 1
                        if idle_timeouts >= 3:
                            break
                        try:
                            client.send_ping()
                        except Exception:
                            break
                        continue

                    if closed or text is None:
                        break

                    try:
                        msg = json.loads(text)
                    except ValueError:
                        continue

                    ev = msg.get("event")
                    args = msg.get("args", [])

                    if ev == "auth success":
                        backoff = 2.0  # Reset exponential backoff on healthy auth
                        with self._state_lock:
                            self._ws_status[key] = "connected"
                            self._ws_errors[key] = None
                        client.send_text(json.dumps({"event": "send stats", "args": [None]}))
                        client.send_text(json.dumps({"event": "send logs", "args": [None]}))
                        self.events.publish("ws_status", {"key": key, "status": "connected"})

                    elif ev in ("token expiring", "token expired"):
                        try:
                            refreshed = ptero_request(
                                panel_url, api_key, f"/api/client/servers/{server_id}/websocket"
                            )
                            client.send_text(
                                json.dumps({"event": "auth", "args": [refreshed["data"]["token"]]})
                            )
                        except Exception:
                            if ev == "token expired":
                                break

                    elif ev == "stats" and args:
                        self._handle_ws_stats(srv, args[0], last_hist_at)
                        now_t = time.time()
                        if now_t - last_hist_at >= 4.0:
                            last_hist_at = now_t

                    elif ev == "status" and args:
                        new_state = str(args[0])
                        with self._state_lock:
                            prev_state = self.server_metrics.get(key, {}).get("state")
                            if key in self.server_metrics:
                                self.server_metrics[key]["state"] = new_state
                        if new_state == "offline" and prev_state != "offline":
                            self.alerts.trigger(
                                f"offline-{key}",
                                "danger",
                                f"🔴 {label} Stopped / Crashed",
                                "Server transitioned to offline state.",
                                server_key=key,
                            )
                        elif new_state == "running" and prev_state == "offline":
                            self.alerts.trigger(
                                f"online-{key}",
                                "success",
                                f"✅ {label} Started",
                                "Server is back in running state.",
                                server_key=key,
                                cooldown_sec=60,
                            )

                    elif ev == "console output" and args:
                        self._handle_console_output(key, label, stream_chat, str(args[0]))

            except urllib.error.HTTPError as exc:
                code = exc.code
                if code == 403:
                    reason = "Panel returned HTTP 403 (WAF / rate-limit) — backing off politely"
                    backoff = max(backoff, 20.0)
                elif code == 401:
                    reason = "HTTP 401 Unauthorized — verify Client API key in ⚙ Settings"
                    backoff = max(backoff, 30.0)
                elif code == 429:
                    reason = "HTTP 429 Rate Limited — cooling down"
                    backoff = max(backoff, 25.0)
                else:
                    reason = f"Panel HTTP {code}: {exc.reason}"
                with self._state_lock:
                    self._ws_status[key] = f"http {code}"
                    self._ws_errors[key] = reason
                    if key not in self.server_metrics:
                        self.server_metrics[key] = {
                            "key": key,
                            "label": label,
                            "mode": "pterodactyl",
                            "accent": srv.get("accent", "#38bdf8"),
                            "configured": True,
                            "state": "reconnecting",
                            "error": reason,
                        }
                    else:
                        self.server_metrics[key]["error"] = reason
                self.events.publish("ws_status", {"key": key, "status": f"http {code}", "error": reason})
            except Exception as exc:
                reason = str(exc) or "WebSocket connection interrupted"
                with self._state_lock:
                    self._ws_status[key] = "reconnecting"
                    self._ws_errors[key] = reason
                    if key in self.server_metrics:
                        self.server_metrics[key]["error"] = reason
                self.events.publish("ws_status", {"key": key, "status": "reconnecting", "error": reason})
            finally:
                with self._state_lock:
                    if self._active_ws.get(key) is client:
                        self._active_ws.pop(key, None)
                if client is not None:
                    client.close()

            if stop_event.is_set() or self._stop_all.is_set():
                break
            wait_s = min(120.0, backoff) + random.uniform(0.0, 2.0)
            backoff = min(120.0, backoff * 2.0)
            stop_event.wait(wait_s)

    def _handle_ws_stats(self, srv: dict, raw_arg, last_hist_at: float) -> None:
        key = srv["key"]
        label = srv["label"]
        st = json.loads(raw_arg) if isinstance(raw_arg, str) else raw_arg
        if not isinstance(st, dict):
            return

        cpu = round(float(st.get("cpu_absolute", 0.0)), 1)
        ram_mb = round(float(st.get("memory_bytes", 0)) / (1024 * 1024), 1)
        ram_lim_ws = round(float(st.get("memory_limit_bytes", 0)) / (1024 * 1024), 1)
        disk_gb = round(float(st.get("disk_bytes", 0)) / (1024 * 1024 * 1024), 2)
        net_obj = st.get("network", {}) or {}
        rx_mb = round(float(net_obj.get("rx_bytes", 0)) / (1024 * 1024), 1)
        tx_mb = round(float(net_obj.get("tx_bytes", 0)) / (1024 * 1024), 1)
        uptime_ms = int(st.get("uptime", 0))
        state = str(st.get("state", "running"))

        limits = self.server_limits.get(key, {})
        cpu_limit = limits.get("cpu_limit_pct", 0)
        ram_limit_mb = limits.get("memory_limit_mb") or ram_lim_ws
        disk_limit_gb = round(limits.get("disk_limit_mb", 0) / 1024.0, 1)

        alerts_cfg = self.config_store.get().get("alerts", {})
        cpu_thresh = float(alerts_cfg.get("cpu_percent_threshold", 95))
        disk_thresh = float(alerts_cfg.get("disk_percent_threshold", 90))
        if cpu_limit > 0 and (cpu / cpu_limit) * 100.0 >= cpu_thresh:
            self.alerts.trigger(
                f"cpu-{key}",
                "warn",
                f"⚠️ High CPU on {label}",
                f"CPU hit {cpu}% (limit {cpu_limit}%).",
                server_key=key,
            )
        if disk_limit_gb > 0 and (disk_gb / disk_limit_gb) * 100.0 >= disk_thresh:
            self.alerts.trigger(
                f"disk-{key}",
                "danger",
                f"⚠️ Disk Almost Full on {label}",
                f"Disk at {disk_gb} GB / {disk_limit_gb} GB.",
                server_key=key,
            )
        if state == "offline":
            self.alerts.trigger(
                f"offline-{key}",
                "danger",
                f"🔴 {label} Offline!",
                "Server state reported offline.",
                server_key=key,
            )

        now_t = time.time()
        with self._state_lock:
            hist = self.server_history.setdefault(key, collections.deque(maxlen=90))
            if now_t - last_hist_at >= 4.0 or not hist:
                hist.append({"t": int(now_t), "cpu": cpu, "ram_mb": ram_mb})
            metric = {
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
            self.server_metrics[key] = metric

        self.events.publish("stats", {"key": key, "metric": metric})

    def _handle_console_output(self, key: str, label: str, stream_chat: bool, chunk: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        for raw_line in chunk.splitlines():
            clean = strip_colors(raw_line)
            if not clean:
                continue
            findings = self.analyzer.analyze_line(key, label, clean)
            entry = {
                "time": ts,
                "server_key": key,
                "server": label,
                "text": clean,
                "severity": findings["severity"],
            }
            with self._state_lock:
                buf = self.console_logs.setdefault(key, collections.deque(maxlen=400))
                buf.append(entry)
                if (stream_chat or key == "survival") and findings["is_chat"]:
                    self.chat_log.append(entry)

            self.events.publish(
                "console",
                {"key": key, "entry": entry, "is_chat": bool((stream_chat or key == "survival") and findings["is_chat"])},
            )
            if findings["alert_trigger"]:
                lvl, title, detail = findings["alert_trigger"]
                self.alerts.trigger(f"diag-{key}-{title}", lvl, title, detail, server_key=key, cooldown_sec=120)

    def restart_ws_workers(self) -> None:
        for ev in list(self._ws_stop_events.values()):
            ev.set()
        self._ws_stop_events.clear()
        with self._state_lock:
            for ws in list(self._active_ws.values()):
                ws.close()
            self._active_ws.clear()

        cfg = self.config_store.get()
        delay = 0.0
        for srv in cfg.get("servers", []):
            if srv.get("mode", "pterodactyl") == "pterodactyl":
                key = srv["key"]
                with self._state_lock:
                    self.console_logs.setdefault(key, collections.deque(maxlen=400))
                stop_ev = threading.Event()
                self._ws_stop_events[key] = stop_ev
                threading.Thread(
                    target=self._ws_worker,
                    args=(srv, stop_ev, delay),
                    daemon=True,
                    name=f"wpc-ws-{key}",
                ).start()
                delay += 1.5

    # ------------------------------------------------------------------
    # Commands & Power Actions (WebSocket-first to bypass WAF 403!)
    # ------------------------------------------------------------------

    def send_command(self, server_key: str, command: str) -> tuple[bool, str]:
        cmd = (command or "").strip()
        if not cmd:
            return False, "Empty command"
        cfg = self.config_store.get()
        srv = next((s for s in cfg.get("servers", []) if s["key"] == server_key), None)
        if not srv or srv.get("mode") != "pterodactyl":
            return False, "Target is not a Pterodactyl server"

        sent_via = None
        with self._state_lock:
            ws = self._active_ws.get(server_key)
        if ws and ws.is_open:
            try:
                ws.send_text(json.dumps({"event": "send command", "args": [cmd]}))
                sent_via = "websocket"
            except Exception:
                sent_via = None

        if not sent_via:
            if not srv.get("api_key"):
                return False, "Server API key not configured"
            try:
                ptero_request(
                    srv["panel_url"],
                    srv["api_key"],
                    f"/api/client/servers/{srv['server_id']}/command",
                    method="POST",
                    payload={"command": cmd},
                )
                sent_via = "http"
            except Exception as exc:
                return False, str(exc)

        self.analyzer.record_admin_audit(server_key, srv["label"], "Dashboard", f"/{cmd.lstrip('/')}")
        self.metrics_store.record_event("audit", "info", server_key, srv["label"], f"/{cmd.lstrip('/')}")
        return True, f"Sent via {sent_via}"

    def send_power(self, server_key: str, signal: str) -> tuple[bool, str]:
        if signal not in ("start", "restart", "stop"):
            return False, "Invalid power signal"
        cfg = self.config_store.get()
        srv = next((s for s in cfg.get("servers", []) if s["key"] == server_key), None)
        if not srv or srv.get("mode") != "pterodactyl":
            return False, "Target is not a Pterodactyl server"

        sent_via = None
        with self._state_lock:
            ws = self._active_ws.get(server_key)
        if ws and ws.is_open:
            try:
                ws.send_text(json.dumps({"event": "set state", "args": [signal]}))
                sent_via = "websocket"
            except Exception:
                sent_via = None

        if not sent_via:
            if not srv.get("api_key"):
                return False, "Server API key not configured"
            try:
                ptero_request(
                    srv["panel_url"],
                    srv["api_key"],
                    f"/api/client/servers/{srv['server_id']}/power",
                    method="POST",
                    payload={"signal": signal},
                )
                sent_via = "http"
            except Exception as exc:
                return False, str(exc)

        self.analyzer.record_admin_audit(server_key, srv["label"], "Dashboard", f"POWER:{signal.upper()}")
        self.metrics_store.record_event("audit", "warn", server_key, srv["label"], f"POWER:{signal.upper()}")
        self.alerts.trigger(
            f"power-{server_key}-{signal}",
            "warn",
            f"⚡ Admin Action: {signal.upper()} {srv['label']}",
            f"Power signal '{signal}' sent via {sent_via}.",
            server_key=server_key,
            cooldown_sec=5,
        )
        return True, f"Power '{signal}' sent via {sent_via}"

    # ------------------------------------------------------------------
    # Dashboard Snapshot & Export
    # ------------------------------------------------------------------

    def _compute_health_score(self, net: dict, servers: list[dict], intel: dict) -> int:
        score = 100
        if not net.get("online"):
            score -= 30
        configured = [s for s in servers if s.get("configured")]
        for s in configured:
            if s.get("state") in ("offline", "error"):
                score -= 20
            if s.get("mode") == "pterodactyl":
                cpu_lim = s.get("cpu_limit") or 0
                if cpu_lim > 0 and (s.get("cpu", 0) / cpu_lim) >= 0.95:
                    score -= 10
                disk_lim = s.get("disk_limit_gb") or 0
                if disk_lim > 0 and (s.get("disk_gb", 0) / disk_lim) >= 0.90:
                    score -= 10
        for tps_info in intel.get("tps", {}).values():
            if tps_info.get("m1", 20.0) < 16.0:
                score -= 10
        return max(0, min(100, score))

    def get_dashboard_snapshot(self, rng: str = "live") -> dict:
        range_sec = RANGE_SECONDS.get(rng, 0)
        cfg = self.config_store.get()
        net_cfg = cfg.get("network", {})
        intel = self.analyzer.snapshot()

        with self._state_lock:
            net = (
                dict(self.last_net_ping)
                if self.last_net_ping
                else {"online": False, "players_online": 0, "players_max": 100, **self.peak_store.load()}
            )
            net["name"] = net_cfg.get("name", "Clasher Network")
            net["mc_host"] = net_cfg.get("mc_host", "play.clashernetwork.fun")
            net["mc_port"] = net_cfg.get("mc_port", 25565)
            net_hist = list(self.network_history)

            servers = []
            consoles: dict[str, list[dict]] = {}
            for s in cfg.get("servers", []):
                key = s["key"]
                base_m = dict(
                    self.server_metrics.get(
                        key,
                        {
                            "key": key,
                            "label": s["label"],
                            "mode": s.get("mode", "pterodactyl"),
                            "accent": s.get("accent", "#38bdf8"),
                            "configured": True,
                            "state": "starting",
                        },
                    )
                )
                if key in intel["tps"]:
                    base_m["tps"] = intel["tps"][key]
                base_m["lag_spikes"] = intel["lag_spikes"].get(key, 0)
                base_m["ws_status"] = self._ws_status.get(key)
                base_m["ws_error"] = self._ws_errors.get(key)
                servers.append(base_m)
                if s.get("mode", "pterodactyl") == "pterodactyl":
                    consoles[key] = list(self.console_logs.get(key, []))[-200:]

            chat = list(self.chat_log)[-200:]
            ws_status = dict(self._ws_status)

        query_span = range_sec if range_sec > 0 else 86400
        db_net_hist, net_uptime, net_summary = self.metrics_store.query_history("network", query_span)
        if range_sec > 0 and db_net_hist:
            net_hist = db_net_hist
        elif range_sec == 0 and len(net_hist) < 2:
            recent_net, _, _ = self.metrics_store.query_history("network", 3600)
            if len(recent_net) >= 2:
                net_hist = recent_net
            elif db_net_hist:
                net_hist = db_net_hist
        net["uptime_pct"] = net_uptime
        net["summary"] = net_summary
        net["history"] = net_hist

        for srv in servers:
            db_hist, up_pct, summary = self.metrics_store.query_history(srv["key"], query_span)
            if range_sec > 0 and db_hist:
                srv["history"] = db_hist
            elif range_sec == 0 and len(srv.get("history") or []) < 2:
                recent_srv, _, _ = self.metrics_store.query_history(srv["key"], 3600)
                cand = recent_srv if len(recent_srv) >= 2 else db_hist
                if srv.get("mode") == "pterodactyl" and cand:
                    non_zero = [p for p in cand if (p.get("cpu") or 0) > 0 or (p.get("ram_mb") or 0) > 0]
                    if len(non_zero) >= 2:
                        cand = non_zero
                if cand:
                    srv["history"] = cand
            srv["uptime_pct"] = up_pct
            srv["summary"] = summary

        alerts = self.alerts.recent(limit=30)
        heatmap = self.metrics_store.query_hourly_heatmap("network", hours=24)
        health_score = self._compute_health_score(net, servers, intel)

        return {
            "version": __version__,
            "range": rng,
            "health_score": health_score,
            "network": net,
            "servers": servers,
            "chat": chat,
            "consoles": consoles,
            # Backward-compatible keys for external scripts
            "survival_console": consoles.get("survival", []),
            "proxy_console": consoles.get("proxy", []),
            "alerts": alerts,
            "diagnostics": intel["diagnostics"],
            "activity": intel["activity"],
            "audit": intel["audit"],
            "heatmap": heatmap,
            "ws_status": ws_status,
            "highlight_keywords": cfg.get("alerts", {}).get("highlight_keywords", []),
            "sse_clients": self.events.subscriber_count,
        }

    def export_stream_text(self, stream: str) -> str:
        with self._state_lock:
            if stream == "chat":
                lines = list(self.chat_log)
            elif stream.startswith("console:"):
                key = stream.split(":", 1)[1]
                lines = list(self.console_logs.get(key, []))
            elif stream == "alerts":
                return "\n".join(
                    f"[{a['time']}] [{a['level'].upper()}] {a['title']} — {a['message']}"
                    for a in self.alerts.recent(limit=200)
                )
            elif stream == "audit":
                return "\n".join(
                    f"[{a['time']}] [{a['server']}] {a['actor']}: {a['command']}"
                    for a in self.analyzer.snapshot()["audit"]
                )
            else:
                lines = []
        return "\n".join(f"[{l['time']}] [{l['server']}] {l['text']}" for l in lines)

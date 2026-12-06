import base64
import hashlib
import json
import os
import socket
import struct
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from server import create_server
from wpc.config import ConfigStore, PeakStore, normalize_keywords
from wpc.diagnostics import LogAnalyzer, is_chat_line, strip_colors
from wpc.mc_ping import extract_motd, pack_varint, ping_minecraft, read_varint, recv_exact
from wpc.storage import MetricsStore
from wpc.ws_client import RFC6455Client, WS_GUID


def _build_unmasked_ws_frame(opcode: int, payload: bytes, fin: bool = True) -> bytes:
    first = (0x80 if fin else 0x00) | (opcode & 0x0F)
    hdr = bytearray([first])
    n = len(payload)
    if n < 126:
        hdr.append(n)
    elif n < 65536:
        hdr.append(126)
        hdr.extend(struct.pack(">H", n))
    else:
        hdr.append(127)
        hdr.extend(struct.pack(">Q", n))
    return bytes(hdr) + payload


def _read_masked_ws_frame(sock: socket.socket) -> tuple[int, bytes]:
    hdr = recv_exact(sock, 2)
    opcode = hdr[0] & 0x0F
    masked = bool(hdr[1] & 0x80)
    n = hdr[1] & 0x7F
    if n == 126:
        n = struct.unpack(">H", recv_exact(sock, 2))[0]
    elif n == 127:
        n = struct.unpack(">Q", recv_exact(sock, 8))[0]
    mask = recv_exact(sock, 4) if masked else b""
    data = recv_exact(sock, n) if n else b""
    if masked and data:
        data = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
    return opcode, data


class TestMCPing(unittest.TestCase):
    def test_live_mock_minecraft_slp(self):
        payload_json = json.dumps(
            {
                "version": {"name": "§aPaper 1.21.11", "protocol": 767},
                "players": {
                    "max": 100,
                    "online": 42,
                    "sample": [{"name": "§ePranjal", "id": "0000"}],
                },
                "description": {"text": "§bClasher ", "extra": [{"text": "§6Network"}]},
            }
        ).encode("utf-8")

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.listen(1)

        def _serve():
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(3.0)
                hs_len = read_varint(conn)
                _ = recv_exact(conn, hs_len)
                req_len = read_varint(conn)
                _ = recv_exact(conn, req_len)
                body = pack_varint(0x00) + pack_varint(len(payload_json)) + payload_json
                conn.sendall(pack_varint(len(body)) + body)

        t = threading.Thread(target=_serve, daemon=True)
        t.start()
        try:
            res = ping_minecraft("127.0.0.1", port, timeout=3.0)
        finally:
            t.join(timeout=3.0)
            srv.close()

        self.assertTrue(res["online"])
        self.assertEqual(res["players_online"], 42)
        self.assertEqual(res["players_max"], 100)
        self.assertEqual(res["version"], "Paper 1.21.11")
        self.assertEqual(res["motd"], "Clasher Network")
        self.assertEqual(res["sample_players"], ["Pranjal"])
        self.assertIsInstance(res["latency_ms"], int)

    def test_offline_port_returns_clean_error(self):
        # Grab an unbound ephemeral port
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        dead_port = s.getsockname()[1]
        s.close()

        res = ping_minecraft("127.0.0.1", dead_port, timeout=1.0)
        self.assertFalse(res["online"])
        self.assertEqual(res["players_online"], 0)
        self.assertIsNone(res["latency_ms"])
        self.assertTrue(bool(res["error"]))

    def test_extract_motd_variants(self):
        self.assertEqual(extract_motd("§aHello   §bWorld"), "Hello World")
        self.assertEqual(extract_motd(["§cA", {"text": " §dB"}]), "A B")


class TestRFC6455Client(unittest.TestCase):
    def test_pipelined_handshake_fragmentation_ping_pong_and_send(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.listen(1)

        server_seen = {}

        def _ws_server():
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(4.0)
                req = b""
                while b"\r\n\r\n" not in req:
                    req += conn.recv(2048)
                key = ""
                for line in req.decode("latin-1").split("\r\n"):
                    if line.lower().startswith("sec-websocket-key:"):
                        key = line.split(":", 1)[1].strip()
                accept = base64.b64encode(
                    hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
                ).decode("ascii")

                # Pipeline an early text frame in the EXACT same TCP write as HTTP 101!
                early = _build_unmasked_ws_frame(0x01, b'{"event":"auth success"}', fin=True)
                handshake_resp = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                ).encode("ascii")
                conn.sendall(handshake_resp + early)

                # Send a fragmented message with an interleaved Ping control frame
                part1 = _build_unmasked_ws_frame(0x01, b'{"event":"console ', fin=False)
                ping = _build_unmasked_ws_frame(0x09, b"hb-42", fin=True)
                part2 = _build_unmasked_ws_frame(0x00, b'output","args":["hi"]}', fin=True)
                conn.sendall(part1 + ping + part2)

                # Expect Pong reply + client text message
                op1, d1 = _read_masked_ws_frame(conn)
                server_seen["pong"] = (op1, d1)

                op2, d2 = _read_masked_ws_frame(conn)
                server_seen["client_msg"] = (op2, d2.decode("utf-8"))

                # Close cleanly
                conn.sendall(_build_unmasked_ws_frame(0x08, struct.pack(">H", 1000), fin=True))

        t = threading.Thread(target=_ws_server, daemon=True)
        t.start()
        try:
            client = RFC6455Client.connect(f"ws://127.0.0.1:{port}/ws", origin="http://127.0.0.1")
            msg1, closed1 = client.recv_message()
            self.assertFalse(closed1)
            self.assertEqual(msg1, '{"event":"auth success"}')

            msg2, closed2 = client.recv_message()
            self.assertFalse(closed2)
            self.assertEqual(msg2, '{"event":"console output","args":["hi"]}')

            client.send_text('{"event":"send command","args":["tps"]}')

            msg3, closed3 = client.recv_message()
            self.assertTrue(closed3)
            self.assertIsNone(msg3)
            self.assertFalse(client.is_open)
        finally:
            t.join(timeout=4.0)
            srv.close()

        self.assertEqual(server_seen.get("pong"), (0x0A, b"hb-42"))
        self.assertEqual(
            server_seen.get("client_msg"),
            (0x01, '{"event":"send command","args":["tps"]}'),
        )


class TestStorage(unittest.TestCase):
    def test_peak_preserving_downsampling_uptime_heatmap_and_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = MetricsStore(os.path.join(tmp, "test.db"))
            try:
                now = int(time.time())
                rows = []
                # 150 samples; inject a sharp 195% CPU spike at sample 75 and 15 offline points
                for i in range(150):
                    ts = now - (150 - i) * 30
                    online = 0 if i < 15 else 1
                    cpu = 195.0 if i == 75 else 25.0
                    players = 64 if i == 100 else 18
                    rows.append(("survival", ts, online, cpu, 4096.0, players, 45))
                db.insert_samples_batch(rows)

                pts, uptime, summary = db.query_history("survival", 86400, max_points=30, now_ts=now)
                self.assertEqual(uptime, 90.0)
                self.assertLessEqual(len(pts), 30)
                # Peak-preserving downsampling MUST NOT lose the 195% spike or 64 players!
                self.assertEqual(max(p["cpu"] for p in pts), 195.0)
                self.assertEqual(max(p["players"] for p in pts), 64)
                self.assertEqual(summary["max_cpu"], 195.0)
                self.assertEqual(summary["avg_latency_ms"], 45)

                # Hourly heatmap
                heat = db.query_hourly_heatmap("survival", hours=24, now_ts=now)
                self.assertEqual(len(heat), 24)
                self.assertEqual(max(h["peak_players"] for h in heat), 64)

                # Persistent events
                db.record_event("alert", "danger", "survival", "Crash", "OOM", ts=now)
                db.record_event("audit", "info", "survival", "Survival", "/tps", ts=now)
                self.assertEqual(len(db.query_events("alert")), 1)
                self.assertEqual(len(db.query_events("audit")), 1)
                self.assertEqual(db.clear_events("alert"), 1)
                self.assertEqual(len(db.query_events("alert")), 0)
                self.assertEqual(len(db.query_events("audit")), 1)
            finally:
                db.close()


class TestDiagnostics(unittest.TestCase):
    def test_log_intelligence_rules(self):
        an = LogAnalyzer()

        # Color stripping
        self.assertEqual(strip_colors("\x1b[32m§aHello\x1b[0m"), "Hello")

        # Chat vs Noise
        self.assertTrue(is_chat_line("[22:13:31 INFO]: [Not Secure] MEMBER yash: hello all"))
        self.assertTrue(is_chat_line("[12:00:00 INFO]: <Pranjal> gg"))
        self.assertFalse(is_chat_line("[12:00:00 INFO]: Pranjal issued server command: /tps"))
        self.assertFalse(is_chat_line("[12:00:00 WARN]: Can't keep up!"))

        # TPS parser (low TPS triggers diagnostic)
        f_tps = an.analyze_line("survival", "Survival", "TPS from last 1m, 5m, 15m: *15.4, 18.2, 19.8")
        self.assertEqual(f_tps["tps"]["m1"], 15.4)
        self.assertIsNotNone(f_tps["diagnostic"])

        # OOM crash detection
        f_oom = an.analyze_line("survival", "Survival", "java.lang.OutOfMemoryError: Java heap space")
        self.assertEqual(f_oom["severity"], "critical")
        self.assertIsNotNone(f_oom["alert_trigger"])

        # Lag spike
        f_lag = an.analyze_line("survival", "Survival", "Can't keep up! Is the server overloaded? Running 4250ms or 85 ticks behind")
        self.assertEqual(an.lag_spikes["survival"], 1)
        self.assertIsNotNone(f_lag["diagnostic"])

        # Anti-cheat
        f_ac = an.analyze_line("survival", "Survival", "ANTICHEAT > PlayerX failed BedrockSpeed (x3)")
        self.assertEqual(f_ac["severity"], "anticheat")
        self.assertEqual(an.anticheat_hits["survival"], 1)

        # Join / Velocity switch / Admin audit
        f_join = an.analyze_line("survival", "Survival", "[12:00:01 INFO]: Steve joined the game")
        self.assertEqual(f_join["activity"]["type"], "join")
        self.assertEqual(f_join["activity"]["player"], "Steve")

        f_sw = an.analyze_line("proxy", "Proxy", "[connected player] Alex (/1.2.3.4) has connected to server boxpvp")
        self.assertEqual(f_sw["activity"]["type"], "switch")

        f_cmd = an.analyze_line("survival", "Survival", "[12:00:05 INFO]: Pranjal issued server command: /ban Cheater123")
        self.assertIsNotNone(f_cmd["audit"])
        self.assertEqual(f_cmd["audit"]["actor"], "Pranjal")


class TestConfigAndPeak(unittest.TestCase):
    def test_config_and_peak_persistence(self):
        self.assertEqual(normalize_keywords("a, b , c"), ["a", "b", "c"])
        with tempfile.TemporaryDirectory() as tmp:
            cfg_path = os.path.join(tmp, "panel_config.json")
            peak_path = os.path.join(tmp, "peak.json")

            cs = ConfigStore(cfg_path)
            saved = cs.save(
                {
                    "network": {"name": "TestNet", "mc_host": "localhost", "mc_port": "25565"},
                    "alerts": {"highlight_keywords": "hack, dupe, lag"},
                    "servers": [{"key": "Proxy 1", "label": "Proxy", "mode": "pterodactyl"}],
                }
            )
            self.assertEqual(saved["network"]["mc_port"], 25565)
            self.assertEqual(saved["alerts"]["highlight_keywords"], ["hack", "dupe", "lag"])
            self.assertEqual(saved["servers"][0]["key"], "proxy_1")
            self.assertEqual(cs.get()["network"]["name"], "TestNet")

            ps = PeakStore(peak_path, default_peak=81)
            st, broke, old = ps.update(50)
            self.assertFalse(broke)
            self.assertEqual(st["all_time_peak"], 81)

            st2, broke2, old2 = ps.update(95)
            self.assertTrue(broke2)
            self.assertEqual(old2, 81)
            self.assertEqual(st2["all_time_peak"], 95)
            self.assertEqual(ps.load()["all_time_peak"], 95)


class TestHTTPAndSSEIntegration(unittest.TestCase):
    def test_endpoints_and_live_sse_stream(self):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with tempfile.TemporaryDirectory() as tmp:
            httpd, ctrl = create_server(
                host="127.0.0.1",
                port=0,
                config_path=os.path.join(tmp, "cfg.json"),
                example_path=os.path.join(ROOT, "panel_config.example.json"),
                peak_path=os.path.join(tmp, "peak.json"),
                db_path=os.path.join(tmp, "metrics.db"),
                start_workers=False,
            )
            port = httpd.server_address[1]
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            base = f"http://127.0.0.1:{port}"
            try:
                # 1. Health & HTML
                with opener.open(f"{base}/api/health", timeout=3) as r:
                    health = json.loads(r.read().decode("utf-8"))
                    self.assertTrue(health["ok"])
                    self.assertEqual(health["version"], "2.0.0")

                with opener.open(f"{base}/", timeout=3) as r:
                    html = r.read().decode("utf-8")
                    self.assertIn("Web Panel Control", html)

                # 2. Dashboard snapshot
                with opener.open(f"{base}/api/dashboard?range=24h", timeout=3) as r:
                    snap = json.loads(r.read().decode("utf-8"))
                    self.assertEqual(snap["version"], "2.0.0")
                    self.assertIn("heatmap", snap)
                    self.assertEqual(len(snap["heatmap"]), 24)
                    self.assertIn("health_score", snap)

                # 3. Live SSE stream receives hello + pushed alert
                sse_lines = []
                sse_ready = threading.Event()

                def _read_sse():
                    with opener.open(f"{base}/api/stream", timeout=4) as r:
                        for raw in r:
                            line = raw.decode("utf-8", errors="replace").strip()
                            if line:
                                sse_lines.append(line)
                            if "event: hello" in line:
                                sse_ready.set()
                            if "Test SSE Alert" in line:
                                break

                sse_t = threading.Thread(target=_read_sse, daemon=True)
                sse_t.start()
                self.assertTrue(sse_ready.wait(timeout=3.0))
                ctrl.alerts.trigger("sse-test", "warn", "Test SSE Alert", "Instant push!", cooldown_sec=1)
                sse_t.join(timeout=3.0)
                self.assertTrue(any("Test SSE Alert" in ln for ln in sse_lines))

                # 4. Validation on invalid power signal returns 400
                req = urllib.request.Request(
                    f"{base}/api/power",
                    data=json.dumps({"server_key": "survival", "signal": "nuke"}).encode("utf-8"),
                    method="POST",
                    headers={"Content-Type": "application/json"},
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    opener.open(req, timeout=3)
                self.assertEqual(ctx.exception.code, 400)
                ctx.exception.close()

                # 5. WebSocket-first command & power dispatch (zero HTTP call needed!)
                ws_sent = []

                class _FakeWS:
                    is_open = True

                    def send_text(self, text: str):
                        ws_sent.append(json.loads(text))

                    def close(self):
                        self.is_open = False

                ctrl._active_ws["survival"] = _FakeWS()
                ok_cmd, msg_cmd = ctrl.send_command("survival", "tps")
                self.assertTrue(ok_cmd)
                self.assertIn("websocket", msg_cmd)
                ok_pwr, msg_pwr = ctrl.send_power("survival", "restart")
                self.assertTrue(ok_pwr)
                self.assertIn("websocket", msg_pwr)
                self.assertEqual(ws_sent[0], {"event": "send command", "args": ["tps"]})
                self.assertEqual(ws_sent[1], {"event": "set state", "args": ["restart"]})

                # 6. Clear alerts
                req_clr = urllib.request.Request(f"{base}/api/alerts/clear", data=b"{}", method="POST")
                with opener.open(req_clr, timeout=3) as r:
                    clr = json.loads(r.read().decode("utf-8"))
                    self.assertTrue(clr["ok"])
            finally:
                ctrl.stop()
                httpd.shutdown()
                httpd.server_close()

    def test_live_history_fallback_filters_zero_pterodactyl_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            httpd, ctrl = create_server(
                host="127.0.0.1",
                port=0,
                config_path=os.path.join(tmp, "cfg.json"),
                example_path=os.path.join(ROOT, "panel_config.example.json"),
                peak_path=os.path.join(tmp, "peak.json"),
                db_path=os.path.join(tmp, "metrics.db"),
                start_workers=False,
            )
            try:
                now = int(time.time())
                ctrl.metrics_store.insert_samples_batch(
                    [
                        ("survival", now - 300, 1, 0.0, 0.0, 0, None),
                        ("survival", now - 240, 1, 42.5, 2048.0, 12, None),
                        ("survival", now - 180, 1, 55.0, 2100.0, 15, None),
                    ]
                )
                snap = ctrl.get_dashboard_snapshot(rng="live")
                srv = next(s for s in snap["servers"] if s["key"] == "survival")
                self.assertEqual(len(srv["history"]), 2)
                self.assertTrue(all((pt.get("cpu") or 0) > 0 for pt in srv["history"]))
            finally:
                ctrl.stop()
                httpd.server_close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

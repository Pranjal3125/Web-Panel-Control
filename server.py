import json
import os
import queue
import signal
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from wpc import __version__
from wpc.config import ConfigStore, PeakStore
from wpc.hub import PanelController
from wpc.storage import MetricsStore

CONFIG_FILE = os.path.join(BASE_DIR, "panel_config.json")
EXAMPLE_CONFIG_FILE = os.path.join(BASE_DIR, "panel_config.example.json")
_PARENT_PEAK = os.path.join(os.path.dirname(BASE_DIR), "clasher_peak_stats.json")
PEAK_FILE = _PARENT_PEAK if os.path.exists(_PARENT_PEAK) else os.path.join(BASE_DIR, "clasher_peak_stats.json")
METRICS_DB_FILE = os.path.join(BASE_DIR, "metrics_history.db")
LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = 8766


class WPCServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, handler_cls, controller: PanelController, index_path: str):
        self.controller = controller
        self.index_path = index_path
        super().__init__(server_address, handler_cls)


class AdminHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        return

    @property
    def controller(self) -> PanelController:
        return self.server.controller  # type: ignore[attr-defined]

    def _send_json(self, obj: dict, code: int = 200) -> None:
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, text: str, filename: str | None = None, code: int = 200) -> None:
        body = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        if filename:
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _handle_sse(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        q = self.controller.events.subscribe()
        try:
            hello = f'event: hello\ndata: {json.dumps({"version": __version__})}\n\n'
            self.wfile.write(hello.encode("utf-8"))
            self.wfile.flush()

            while not self.controller._stop_all.is_set():
                try:
                    ev_type, data = q.get(timeout=15.0)
                    chunk = f"event: {ev_type}\ndata: {json.dumps(data)}\n\n"
                    self.wfile.write(chunk.encode("utf-8"))
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            self.controller.events.unsubscribe(q)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            index_path = self.server.index_path  # type: ignore[attr-defined]
            with open(index_path, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/api/stream":
            self._handle_sse()
            return

        if path == "/api/dashboard":
            rng = qs.get("range", ["live"])[0]
            self._send_json(self.controller.get_dashboard_snapshot(rng=rng))
            return

        if path == "/api/config":
            self._send_json(self.controller.config_store.get())
            return

        if path == "/api/export":
            stream = qs.get("stream", ["chat"])[0]
            text = self.controller.export_stream_text(stream)
            safe_name = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in stream)
            self._send_text(text, filename=f"wpc-{safe_name}.txt")
            return

        if path == "/api/health":
            self._send_json({"ok": True, "version": __version__})
            return

        self._send_json({"ok": False, "error": "Not found"}, 404)

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length > 2_000_000:
            self._send_json({"ok": False, "error": "Payload too large"}, 413)
            return
        body = self.rfile.read(length).decode("utf-8", errors="replace") if length > 0 else "{}"
        try:
            payload = json.loads(body) if body.strip() else {}
        except Exception:
            self._send_json({"ok": False, "error": "Invalid JSON"}, 400)
            return

        if path == "/api/config":
            if not isinstance(payload, dict):
                self._send_json({"ok": False, "error": "Config must be an object"}, 400)
                return
            saved = self.controller.config_store.save(payload)
            self.controller.restart_ws_workers()
            self._send_json({"ok": True, "config": saved})
            return

        if path == "/api/command":
            server_key = str(payload.get("server_key") or "survival")
            command = str(payload.get("command") or "").strip()
            ok, msg = self.controller.send_command(server_key, command)
            self._send_json({"ok": ok, "message": msg if ok else None, "error": None if ok else msg}, 200 if ok else 400)
            return

        if path == "/api/power":
            server_key = str(payload.get("server_key") or "")
            signal_name = str(payload.get("signal") or "")
            ok, msg = self.controller.send_power(server_key, signal_name)
            self._send_json({"ok": ok, "message": msg if ok else None, "error": None if ok else msg}, 200 if ok else 400)
            return

        if path == "/api/alerts/clear":
            cleared = self.controller.alerts.clear()
            self._send_json({"ok": True, "cleared": cleared})
            return

        if path == "/api/webhook/test":
            url = str(payload.get("url") or "")
            ok, msg = self.controller.alerts.test_webhook(url)
            self._send_json({"ok": ok, "message": msg if ok else None, "error": None if ok else msg}, 200 if ok else 400)
            return

        self._send_json({"ok": False, "error": "Not found"}, 404)


def create_server(
    host: str = LISTEN_HOST,
    port: int = LISTEN_PORT,
    config_path: str = CONFIG_FILE,
    example_path: str = EXAMPLE_CONFIG_FILE,
    peak_path: str = PEAK_FILE,
    db_path: str = METRICS_DB_FILE,
    index_path: str | None = None,
    start_workers: bool = True,
) -> tuple[WPCServer, PanelController]:
    cfg_store = ConfigStore(config_path, example_path)
    peak_store = PeakStore(peak_path)
    metrics_store = MetricsStore(db_path)
    controller = PanelController(cfg_store, peak_store, metrics_store)
    if start_workers:
        controller.start()
    idx = index_path or os.path.join(BASE_DIR, "index.html")
    httpd = WPCServer((host, port), AdminHandler, controller, idx)
    return httpd, controller


def main() -> None:
    httpd, controller = create_server()

    def _shutdown(signum, frame):
        print("\nShutting down Web Panel Control cleanly...", flush=True)
        controller.stop()
        raise SystemExit(0)

    signal.signal(signal.SIGINT, _shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _shutdown)

    print(
        f"Web Panel Control v{__version__} running at http://{LISTEN_HOST}:{LISTEN_PORT}/",
        flush=True,
    )
    try:
        httpd.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        controller.stop()
        httpd.server_close()


if __name__ == "__main__":
    main()

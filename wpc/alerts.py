import json
import threading
import time
import urllib.request
from datetime import datetime

from wpc.config import ConfigStore
from wpc.storage import MetricsStore


class AlertManager:
    """Cooldown-protected Smart Alert manager with SQLite persistence & Discord Webhook."""

    def __init__(self, config_store: ConfigStore, metrics_store: MetricsStore, on_alert=None):
        self.config_store = config_store
        self.metrics_store = metrics_store
        self.on_alert = on_alert
        self._lock = threading.RLock()
        self._cooldowns: dict[str, float] = {}

    def trigger(
        self,
        alert_id: str,
        level: str,
        title: str,
        message: str,
        server_key: str = "network",
        cooldown_sec: int = 300,
    ) -> dict | None:
        now = time.time()
        with self._lock:
            last = self._cooldowns.get(alert_id, 0.0)
            if now - last < cooldown_sec:
                return None
            self._cooldowns[alert_id] = now

        entry = self.metrics_store.record_event("alert", level, server_key, title, message, ts=int(now))
        if self.on_alert:
            try:
                self.on_alert(entry)
            except Exception:
                pass

        cfg = self.config_store.get()
        webhook = (cfg.get("alerts", {}).get("discord_webhook") or "").strip()
        net_name = cfg.get("network", {}).get("name", "Web Panel Control")
        if webhook.startswith("https://"):
            threading.Thread(
                target=self._send_discord_webhook,
                args=(webhook, net_name, level, title, message),
                daemon=True,
            ).start()
        return entry

    def recent(self, limit: int = 30) -> list[dict]:
        return self.metrics_store.query_events(kind="alert", limit=limit)

    def clear(self) -> int:
        with self._lock:
            self._cooldowns.clear()
        return self.metrics_store.clear_events(kind="alert")

    @staticmethod
    def _build_embed(net_name: str, level: str, title: str, message: str) -> dict:
        color = {
            "danger": 0xEF4444,
            "warn": 0xF59E0B,
            "success": 0x10B981,
        }.get(level, 0x38BDF8)
        return {
            "username": "Web Panel Control",
            "embeds": [
                {
                    "title": title,
                    "description": message,
                    "color": color,
                    "footer": {
                        "text": f"{net_name} • {datetime.now().strftime('%d %b %Y, %I:%M %p')}"
                    },
                }
            ],
        }

    def _send_discord_webhook(self, url: str, net_name: str, level: str, title: str, message: str) -> None:
        payload = self._build_embed(net_name, level, title, message)
        try:
            req = urllib.request.Request(
                url,
                data=json.dumps(payload).encode("utf-8"),
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "WebPanelControl/2.0",
                },
            )
            with urllib.request.urlopen(req, timeout=6):
                pass
        except Exception:
            pass

    def test_webhook(self, url: str) -> tuple[bool, str]:
        cleaned = (url or "").strip()
        if not cleaned.startswith("https://"):
            return False, "Webhook URL must start with https://"
        net_name = self.config_store.get().get("network", {}).get("name", "Web Panel Control")
        payload = self._build_embed(
            net_name,
            "success",
            "✅ Web Panel Control v2.0 Webhook Connected",
            "Test alert delivered successfully! You will receive crash, spike, and All-Time Peak notifications here.",
        )
        try:
            req = urllib.request.Request(
                cleaned,
                data=json.dumps(payload).encode("utf-8"),
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "WebPanelControl/2.0",
                },
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                code = getattr(resp, "status", 200)
                if 200 <= code < 300:
                    return True, "Test message sent to Discord!"
                return False, f"Unexpected HTTP {code}"
        except Exception as exc:
            return False, str(exc)

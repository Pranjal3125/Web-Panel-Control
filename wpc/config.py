import copy
import json
import os
import threading
from datetime import datetime

DEFAULT_ALERTS = {
    "discord_webhook": "",
    "cpu_percent_threshold": 95,
    "disk_percent_threshold": 90,
    "highlight_keywords": [
        "ANTICHEAT",
        "hacker",
        "hack",
        "scam",
        "dupe",
        "lag",
        "admin",
        "staff",
        "ERROR",
        "WARN",
    ],
}

DEFAULT_NETWORK = {
    "name": "Clasher Network",
    "mc_host": "play.clashernetwork.fun",
    "mc_port": 25565,
}


def normalize_keywords(val) -> list[str]:
    if isinstance(val, str):
        return [item.strip() for item in val.split(",") if item.strip()]
    if isinstance(val, list):
        return [str(item).strip() for item in val if str(item).strip()]
    return list(DEFAULT_ALERTS["highlight_keywords"])


def _safe_int(val, default: int, min_val: int | None = None, max_val: int | None = None) -> int:
    try:
        out = int(val)
    except (TypeError, ValueError):
        out = default
    if min_val is not None:
        out = max(min_val, out)
    if max_val is not None:
        out = min(max_val, out)
    return out


def normalize_config(raw: dict | None) -> dict:
    cfg = copy.deepcopy(raw) if isinstance(raw, dict) else {}

    net = cfg.get("network") if isinstance(cfg.get("network"), dict) else {}
    cfg["network"] = {
        "name": str(net.get("name") or DEFAULT_NETWORK["name"]).strip(),
        "mc_host": str(net.get("mc_host") or DEFAULT_NETWORK["mc_host"]).strip(),
        "mc_port": _safe_int(net.get("mc_port"), DEFAULT_NETWORK["mc_port"], 1, 65535),
    }

    alerts = cfg.get("alerts") if isinstance(cfg.get("alerts"), dict) else {}
    cfg["alerts"] = {
        "discord_webhook": str(alerts.get("discord_webhook") or "").strip(),
        "cpu_percent_threshold": _safe_int(
            alerts.get("cpu_percent_threshold"),
            DEFAULT_ALERTS["cpu_percent_threshold"],
            10,
            500,
        ),
        "disk_percent_threshold": _safe_int(
            alerts.get("disk_percent_threshold"),
            DEFAULT_ALERTS["disk_percent_threshold"],
            10,
            100,
        ),
        "highlight_keywords": normalize_keywords(
            alerts.get("highlight_keywords", DEFAULT_ALERTS["highlight_keywords"])
        ),
    }

    servers_in = cfg.get("servers") if isinstance(cfg.get("servers"), list) else []
    servers_out: list[dict] = []
    seen_keys: set[str] = set()
    for idx, srv in enumerate(servers_in):
        if not isinstance(srv, dict):
            continue
        raw_key = str(srv.get("key") or f"server_{idx + 1}").strip().lower()
        clean_key = "".join(ch if (ch.isalnum() or ch in ("_", "-")) else "_" for ch in raw_key) or f"server_{idx + 1}"
        while clean_key in seen_keys:
            clean_key = f"{clean_key}_{idx + 1}"
        seen_keys.add(clean_key)

        mode = str(srv.get("mode") or "pterodactyl").strip().lower()
        if mode not in ("pterodactyl", "mc_ping"):
            mode = "pterodactyl"

        item = {
            "key": clean_key,
            "label": str(srv.get("label") or clean_key.title()).strip(),
            "mode": mode,
            "accent": str(srv.get("accent") or ("#38bdf8" if mode == "pterodactyl" else "#f59e0b")).strip(),
            "stream_chat": bool(srv.get("stream_chat", False)),
            "mc_host": str(srv.get("mc_host") or "").strip(),
            "mc_port": _safe_int(srv.get("mc_port"), 25565, 1, 65535),
        }
        if mode == "pterodactyl":
            item["panel_url"] = str(srv.get("panel_url") or "").strip()
            item["server_id"] = str(srv.get("server_id") or "").strip()
            item["api_key"] = str(srv.get("api_key") or "").strip()
        servers_out.append(item)

    cfg["servers"] = servers_out
    return cfg


class ConfigStore:
    """Thread-safe, in-memory cached JSON configuration store with atomic writes."""

    def __init__(self, config_path: str, example_path: str | None = None):
        self.config_path = config_path
        self.example_path = example_path
        self._lock = threading.RLock()
        self._cache: dict | None = None
        self._mtime: float = -1.0

    def _ensure_exists(self) -> None:
        if not os.path.exists(self.config_path):
            if self.example_path and os.path.exists(self.example_path):
                with open(self.example_path, "r", encoding="utf-8") as src:
                    content = src.read()
                tmp = self.config_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as dst:
                    dst.write(content)
                os.replace(tmp, self.config_path)
            else:
                self.save({"network": dict(DEFAULT_NETWORK), "alerts": dict(DEFAULT_ALERTS), "servers": []})

    def get(self) -> dict:
        with self._lock:
            self._ensure_exists()
            try:
                mtime = os.path.getmtime(self.config_path)
            except OSError:
                mtime = -1.0
            if self._cache is None or mtime != self._mtime:
                with open(self.config_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                self._cache = normalize_config(raw)
                self._mtime = mtime
            return copy.deepcopy(self._cache)

    def save(self, raw_cfg: dict) -> dict:
        normalized = normalize_config(raw_cfg)
        with self._lock:
            parent = os.path.dirname(self.config_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            tmp = self.config_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(normalized, f, indent=2)
            os.replace(tmp, self.config_path)
            self._cache = copy.deepcopy(normalized)
            try:
                self._mtime = os.path.getmtime(self.config_path)
            except OSError:
                self._mtime = -1.0
            return copy.deepcopy(normalized)


class PeakStore:
    """Thread-safe atomic store for network All-Time Peak player count."""

    def __init__(self, peak_path: str, default_peak: int = 81):
        self.peak_path = peak_path
        self.default_peak = default_peak
        self._lock = threading.RLock()

    def load(self) -> dict:
        with self._lock:
            try:
                if os.path.exists(self.peak_path):
                    with open(self.peak_path, "r", encoding="utf-8") as f:
                        d = json.load(f)
                    return {
                        "all_time_peak": int(d.get("all_time_peak", self.default_peak)),
                        "all_time_peak_at": str(d.get("all_time_peak_at", "Historical record")),
                    }
            except Exception:
                pass
            return {"all_time_peak": self.default_peak, "all_time_peak_at": "Historical record"}

    def update(self, online_now: int) -> tuple[dict, bool, int]:
        """Updates peak if online_now exceeds record. Returns (stats, broke_record, old_peak)."""
        with self._lock:
            stats = self.load()
            old_peak = stats["all_time_peak"]
            if online_now > old_peak:
                stats["all_time_peak"] = int(online_now)
                stats["all_time_peak_at"] = datetime.now().strftime("%d %b %Y, %I:%M %p")
                parent = os.path.dirname(self.peak_path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                tmp = self.peak_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(stats, f, indent=2)
                os.replace(tmp, self.peak_path)
                return stats, True, old_peak
            return stats, False, old_peak

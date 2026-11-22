import collections
import re
import threading
import time
from datetime import datetime

ANSI_RE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
MC_COLOR_RE = re.compile(r"§(?:#[0-9a-fA-F]{6}|.)")

# TPS formats: Paper/Spigot "TPS from last 1m, 5m, 15m: *20.0, *20.0, 19.98" or Spark "20.0, 20.0, 19.9"
TPS_RE = re.compile(
    r"TPS(?:\s+from\s+last[^:]*|:)[^\d]*\*?(\d{1,2}(?:\.\d+)?)\s*,\s*\*?(\d{1,2}(?:\.\d+)?)\s*,\s*\*?(\d{1,2}(?:\.\d+)?)",
    re.IGNORECASE,
)
LAG_RE = re.compile(r"Can't keep up!.*?Running\s+(\d+)ms\s+or\s+(\d+)\s+ticks?\s+behind", re.IGNORECASE)
JOIN_RE = re.compile(r"(?:\]:\s+|\s)([A-Za-z0-9_.\-]{2,20})\s+joined the game", re.IGNORECASE)
LEAVE_RE = re.compile(r"(?:\]:\s+|\s)([A-Za-z0-9_.\-]{2,20})\s+left the game", re.IGNORECASE)
VELOCITY_CONNECT_RE = re.compile(
    r"\[connected player\]\s+([A-Za-z0-9_.\-]{2,20})\s+\([^)]+\)\s+has connected(?:\s+to\s+server\s+([A-Za-z0-9_\-]+))?",
    re.IGNORECASE,
)
VELOCITY_DISCONNECT_RE = re.compile(
    r"\[connected player\]\s+([A-Za-z0-9_.\-]{2,20})\s+\([^)]+\)\s+has disconnected",
    re.IGNORECASE,
)
CMD_ISSUED_RE = re.compile(
    r"(?:\]:\s+|\s)([A-Za-z0-9_.\-]{2,24})\s+issued server command:\s+(/\S.*)",
    re.IGNORECASE,
)

ADMIN_CMD_PREFIXES = (
    "/op", "/deop", "/ban", "/tempban", "/unban", "/pardon", "/kick", "/mute",
    "/stop", "/restart", "/reload", "/gamemode", "/gm", "/give", "/eco",
    "/lp", "/luckperms", "/whitelist", "/tp", "/tphere", "/vanish", "/v",
    "/worldedit", "//set", "//replace", "/spark", "/timings", "/plugman",
)

NOISE_TERMS = (
    "issued server command:",
    "uuid of player",
    "logged in with entity id",
    "lost connection:",
    "exception",
    "at com.",
    "at net.",
    "at org.",
    "at java.",
    "saving chunks",
    "saving worlds",
    "can't keep up",
    "moved too quickly",
    "moved wrongly",
    "anticheat",
    "websocket",
    "[essentials] console",
    "has connected",
    "has disconnected",
)


def strip_colors(raw: str) -> str:
    return MC_COLOR_RE.sub("", ANSI_RE.sub("", raw)).strip()


def is_chat_line(line: str) -> bool:
    if not line:
        return False
    lower = line.lower()
    if any(noise in lower for noise in NOISE_TERMS):
        return False
    if "[async chat thread" in lower or "[chat]" in lower or "[not secure]" in lower:
        return True
    if re.search(r"INFO\]:\s*<[^>]{2,24}>\s+.+", line):
        return True
    if re.search(r"INFO\]:\s*(?:\[[^\]]+\]\s*)*[^\s:]{2,24}\s*(?:»|›|->|:|>)\s+.+", line):
        return True
    return False


def classify_severity(line: str) -> str:
    lower = line.lower()
    if (
        "outofmemoryerror" in lower
        or "java heap space" in lower
        or "stackoverflowerror" in lower
        or "the server has stopped responding" in lower
        or "watchdog" in lower
        or "fatal" in lower
    ):
        return "critical"
    if "anticheat" in lower or ("failed " in lower and "(x" in lower):
        return "anticheat"
    if " error]" in lower or "[error]" in lower or " severe]" in lower or "exception" in lower:
        return "error"
    if " warn]" in lower or "[warn]" in lower or "can't keep up" in lower:
        return "warn"
    return "info"


class LogAnalyzer:
    """Real-time Minecraft/Velocity console intelligence engine.

    Detects TPS, crashes (OOM/Watchdog/StackOverflow), lag spikes, anti-cheat alerts,
    player joins/leaves/switches, and staff/admin commands.
    """

    def __init__(self, max_items: int = 80):
        self._lock = threading.RLock()
        self.tps_by_server: dict[str, dict] = {}
        self.lag_spikes: dict[str, int] = collections.defaultdict(int)
        self.anticheat_hits: dict[str, int] = collections.defaultdict(int)
        self.diagnostics: collections.deque = collections.deque(maxlen=max_items)
        self.activity: collections.deque = collections.deque(maxlen=max_items)
        self.audit: collections.deque = collections.deque(maxlen=max_items)
        self._last_diag_ts: dict[str, float] = {}

    def _add_diag(self, dedup_key: str, level: str, server_key: str, label: str, title: str, detail: str, cooldown: float = 30.0) -> dict | None:
        now = time.time()
        with self._lock:
            if now - self._last_diag_ts.get(dedup_key, 0.0) < cooldown:
                return None
            self._last_diag_ts[dedup_key] = now
            item = {
                "ts": int(now),
                "time": datetime.fromtimestamp(now).strftime("%H:%M:%S"),
                "level": level,
                "server_key": server_key,
                "server": label,
                "title": title,
                "message": detail,
            }
            self.diagnostics.appendleft(item)
            return item

    def record_admin_audit(self, server_key: str, label: str, actor: str, command: str) -> dict:
        now = time.time()
        item = {
            "ts": int(now),
            "time": datetime.fromtimestamp(now).strftime("%H:%M:%S"),
            "server_key": server_key,
            "server": label,
            "actor": actor,
            "command": command,
        }
        with self._lock:
            self.audit.appendleft(item)
        return item

    def analyze_line(self, server_key: str, label: str, clean_line: str) -> dict:
        """Analyzes one cleaned console line and returns structured findings."""
        now = time.time()
        ts_str = datetime.fromtimestamp(now).strftime("%H:%M:%S")
        severity = classify_severity(clean_line)
        chat = is_chat_line(clean_line)
        findings: dict = {
            "severity": severity,
            "is_chat": chat,
            "diagnostic": None,
            "activity": None,
            "audit": None,
            "tps": None,
            "alert_trigger": None,
        }

        lower = clean_line.lower()

        # 1. TPS Parsing
        tps_m = TPS_RE.search(clean_line)
        if tps_m:
            t1, t5, t15 = float(tps_m.group(1)), float(tps_m.group(2)), float(tps_m.group(3))
            if t1 <= 25.0 and t5 <= 25.0:
                tps_info = {"m1": round(t1, 2), "m5": round(t5, 2), "m15": round(t15, 2), "ts": int(now), "time": ts_str}
                with self._lock:
                    self.tps_by_server[server_key] = tps_info
                findings["tps"] = tps_info
                if t1 < 17.5:
                    diag = self._add_diag(
                        f"tps-{server_key}",
                        "warn" if t1 >= 14.0 else "danger",
                        server_key,
                        label,
                        f"Low TPS on {label}: {t1:.1f}",
                        f"1m={t1:.1f}, 5m={t5:.1f}, 15m={t15:.1f} — check /spark profiler or entity counts.",
                        cooldown=60.0,
                    )
                    findings["diagnostic"] = diag

        # 2. Critical Crash / Hang Detection
        if "outofmemoryerror" in lower or "java heap space" in lower:
            diag = self._add_diag(
                f"oom-{server_key}",
                "danger",
                server_key,
                label,
                f"OutOfMemoryError on {label}",
                "JVM heap exhausted! Increase RAM limit or inspect memory-leaking plugins/chunks.",
                cooldown=60.0,
            )
            findings["diagnostic"] = diag
            findings["alert_trigger"] = ("danger", f"💥 OutOfMemoryError on {label}", clean_line[:220])
        elif "the server has stopped responding" in lower or ("watchdog" in lower and "dump" in lower):
            diag = self._add_diag(
                f"watchdog-{server_key}",
                "danger",
                server_key,
                label,
                f"Watchdog Freeze on {label}",
                "Main thread stalled! Inspect plugin stacktrace in console logs.",
                cooldown=60.0,
            )
            findings["diagnostic"] = diag
            findings["alert_trigger"] = ("danger", f"🧊 Watchdog Freeze on {label}", clean_line[:220])
        elif "stackoverflowerror" in lower:
            diag = self._add_diag(
                f"so-{server_key}",
                "danger",
                server_key,
                label,
                f"StackOverflowError on {label}",
                "Infinite recursion triggered in a plugin or datapack.",
                cooldown=60.0,
            )
            findings["diagnostic"] = diag

        # 3. Lag Spikes ("Can't keep up!")
        lag_m = LAG_RE.search(clean_line)
        if lag_m:
            lag_ms = int(lag_m.group(1))
            ticks = int(lag_m.group(2))
            with self._lock:
                self.lag_spikes[server_key] += 1
            if lag_ms >= 3000:
                diag = self._add_diag(
                    f"lag-{server_key}",
                    "warn",
                    server_key,
                    label,
                    f"Lag Spike on {label} ({lag_ms}ms)",
                    f"Server ran {lag_ms}ms ({ticks} ticks) behind.",
                    cooldown=45.0,
                )
                findings["diagnostic"] = diag

        # 4. Anti-cheat flags
        if severity == "anticheat":
            with self._lock:
                self.anticheat_hits[server_key] += 1
            diag = self._add_diag(
                f"ac-{server_key}",
                "warn",
                server_key,
                label,
                f"Anti-Cheat Trigger on {label}",
                clean_line[:180],
                cooldown=20.0,
            )
            if diag:
                findings["diagnostic"] = diag

        # 5. Player Join / Leave / Proxy Switch Activity
        act = None
        m = JOIN_RE.search(clean_line)
        if m:
            act = {"type": "join", "player": m.group(1), "detail": f"joined {label}"}
        else:
            m = LEAVE_RE.search(clean_line)
            if m:
                act = {"type": "leave", "player": m.group(1), "detail": f"left {label}"}
            else:
                m = VELOCITY_CONNECT_RE.search(clean_line)
                if m:
                    target = m.group(2)
                    act = {
                        "type": "switch" if target else "join",
                        "player": m.group(1),
                        "detail": f"switched → {target}" if target else f"connected to {label}",
                    }
                else:
                    m = VELOCITY_DISCONNECT_RE.search(clean_line)
                    if m:
                        act = {"type": "leave", "player": m.group(1), "detail": f"disconnected from {label}"}

        if act:
            act_entry = {
                "ts": int(now),
                "time": ts_str,
                "server_key": server_key,
                "server": label,
                **act,
            }
            with self._lock:
                self.activity.appendleft(act_entry)
            findings["activity"] = act_entry

        # 6. Admin/Staff Command Audit
        cmd_m = CMD_ISSUED_RE.search(clean_line)
        if cmd_m:
            actor = cmd_m.group(1)
            cmd = cmd_m.group(2).strip()
            cmd_lower = cmd.lower()
            if any(cmd_lower == p or cmd_lower.startswith(p + " ") for p in ADMIN_CMD_PREFIXES):
                findings["audit"] = self.record_admin_audit(server_key, label, actor, cmd)

        return findings

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "tps": dict(self.tps_by_server),
                "lag_spikes": dict(self.lag_spikes),
                "anticheat_hits": dict(self.anticheat_hits),
                "diagnostics": list(self.diagnostics)[:30],
                "activity": list(self.activity)[:30],
                "audit": list(self.audit)[:30],
            }

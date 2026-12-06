import sqlite3
import threading
import time
from datetime import datetime


class MetricsStore:
    """Thread-safe SQLite WAL persistent metrics, events, audit, and heatmap store."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False, timeout=10.0)
        self._last_prune = 0.0
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute(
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
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_samples_key_ts ON samples(server_key, ts)"
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    level TEXT NOT NULL,
                    server_key TEXT NOT NULL,
                    title TEXT NOT NULL,
                    message TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_kind_ts ON events(kind, ts)"
            )
            self._conn.commit()

    def insert_samples_batch(
        self,
        rows: list[tuple[str, int, int, float, float, int, int]],
    ) -> None:
        if not rows:
            return
        now = time.time()
        with self._lock:
            self._conn.executemany(
                "INSERT INTO samples(server_key, ts, online, cpu, ram_mb, players, latency_ms) "
                "VALUES(?,?,?,?,?,?,?)",
                rows,
            )
            if now - self._last_prune >= 300.0:
                self._conn.execute("DELETE FROM samples WHERE ts < ?", (int(now) - 86400,))
                self._conn.execute("DELETE FROM events WHERE ts < ?", (int(now) - 7 * 86400,))
                self._last_prune = now
            self._conn.commit()

    def query_history(
        self,
        server_key: str,
        seconds: int,
        max_points: int = 90,
        now_ts: int | None = None,
    ) -> tuple[list[dict], float, dict]:
        """Queries history over `seconds`, using peak-preserving bucketed downsampling.

        Returns:
            (points, uptime_pct, summary)
        """
        now_val = int(now_ts if now_ts is not None else time.time())
        cutoff = now_val - seconds
        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, online, cpu, ram_mb, players, latency_ms "
                "FROM samples WHERE server_key=? AND ts>=? ORDER BY ts ASC",
                (server_key, cutoff),
            ).fetchall()

        if not rows:
            return [], 100.0, {"avg_latency_ms": None, "max_players": 0, "max_cpu": 0.0, "samples": 0}

        total = len(rows)
        uptime_pct = round((sum(1 for r in rows if r[1]) / total) * 100.0, 1)
        lat_vals = [r[5] for r in rows if r[1] and r[5] is not None and r[5] > 0]
        summary = {
            "avg_latency_ms": round(sum(lat_vals) / len(lat_vals)) if lat_vals else None,
            "max_players": max(int(r[4] or 0) for r in rows),
            "max_cpu": round(max(float(r[2] or 0.0) for r in rows), 1),
            "samples": total,
        }

        if total <= max_points:
            pts = [
                {
                    "t": r[0],
                    "online": bool(r[1]),
                    "cpu": round(float(r[2] or 0.0), 1),
                    "ram_mb": round(float(r[3] or 0.0), 1),
                    "players": int(r[4] or 0),
                    "latency_ms": int(r[5] or 0),
                }
                for r in rows
            ]
            return pts, uptime_pct, summary

        # Peak-preserving bucket aggregation so brief spikes are never hidden
        bucket_size = total / max_points
        pts = []
        for i in range(max_points):
            lo = int(i * bucket_size)
            hi = int((i + 1) * bucket_size)
            if hi <= lo:
                hi = lo + 1
            chunk = rows[lo:hi]
            if not chunk:
                continue
            # Keep peak cpu and peak players inside each bucket while using end timestamp
            pts.append(
                {
                    "t": chunk[-1][0],
                    "online": any(r[1] for r in chunk),
                    "cpu": round(max(float(r[2] or 0.0) for r in chunk), 1),
                    "ram_mb": round(sum(float(r[3] or 0.0) for r in chunk) / len(chunk), 1),
                    "players": int(max(int(r[4] or 0) for r in chunk)),
                    "latency_ms": int(round(sum(int(r[5] or 0) for r in chunk) / len(chunk))),
                }
            )
        return pts, uptime_pct, summary

    def query_hourly_heatmap(
        self, server_key: str = "network", hours: int = 24, now_ts: int | None = None
    ) -> list[dict]:
        """Returns 24 hourly peak/average buckets for the Peak Hours Heatmap."""
        now_val = int(now_ts if now_ts is not None else time.time())
        current_hour_start = now_val - (now_val % 3600)
        start_ts = current_hour_start - (hours - 1) * 3600

        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, players, cpu FROM samples WHERE server_key=? AND ts>=? ORDER BY ts ASC",
                (server_key, start_ts),
            ).fetchall()

        buckets: dict[int, list[tuple[int, float]]] = {}
        for ts, players, cpu in rows:
            h_start = ts - (ts % 3600)
            buckets.setdefault(h_start, []).append((int(players), float(cpu)))

        out = []
        for idx in range(hours):
            h_ts = start_ts + idx * 3600
            entries = buckets.get(h_ts, [])
            dt = datetime.fromtimestamp(h_ts)
            out.append(
                {
                    "hour": dt.strftime("%H:00"),
                    "epoch": h_ts,
                    "peak_players": max((e[0] for e in entries), default=0),
                    "avg_players": round(sum(e[0] for e in entries) / len(entries), 1) if entries else 0.0,
                    "samples": len(entries),
                }
            )
        return out

    def record_event(
        self,
        kind: str,
        level: str,
        server_key: str,
        title: str,
        message: str,
        ts: int | None = None,
    ) -> dict:
        ts_val = int(ts if ts is not None else time.time())
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO events(ts, kind, level, server_key, title, message) VALUES(?,?,?,?,?,?)",
                (ts_val, kind, level, server_key, title, message),
            )
            self._conn.commit()
            row_id = cur.lastrowid
        return {
            "id": row_id,
            "ts": ts_val,
            "time": datetime.fromtimestamp(ts_val).strftime("%H:%M:%S"),
            "kind": kind,
            "level": level,
            "server_key": server_key,
            "title": title,
            "message": message,
        }

    def query_events(self, kind: str | None = None, limit: int = 40) -> list[dict]:
        with self._lock:
            if kind:
                rows = self._conn.execute(
                    "SELECT id, ts, kind, level, server_key, title, message "
                    "FROM events WHERE kind=? ORDER BY ts DESC, id DESC LIMIT ?",
                    (kind, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT id, ts, kind, level, server_key, title, message "
                    "FROM events ORDER BY ts DESC, id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [
            {
                "id": r[0],
                "ts": r[1],
                "time": datetime.fromtimestamp(r[1]).strftime("%H:%M:%S"),
                "kind": r[2],
                "level": r[3],
                "server_key": r[4],
                "title": r[5],
                "message": r[6],
            }
            for r in rows
        ]

    def clear_events(self, kind: str = "alert") -> int:
        with self._lock:
            cur = self._conn.execute("DELETE FROM events WHERE kind=?", (kind,))
            self._conn.commit()
            return cur.rowcount

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

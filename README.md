<div align="center">

![Web Panel Control v2.0 Showcase](assets/banner.jpg)

# Web Panel Control `v2.0.0`

### Zero-Dependency Real-Time Multi-Host Minecraft Network Control Center

A local-first, modular observability and administration suite for multi-host Minecraft networks — built with **zero external dependencies** using Python's standard library, **Server-Sent Events (SSE) real-time push**, **RFC 6455 compliant Pterodactyl WebSockets**, **SQLite WAL 24-hour analytics & heatmaps**, **automated crash/lag/TPS log intelligence**, and **0-second-cache direct TCP pings**.

[![Live Demo](https://img.shields.io/badge/Live%20Demo-GitHub%20Pages-10b981?style=for-the-badge&logo=github)](https://pranjal3125.github.io/Web-Panel-Control/)

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Dependencies](https://img.shields.io/badge/External%20Deps-Zero-brightgreen)
![Realtime](https://img.shields.io/badge/Realtime-SSE%20%2B%20RFC%206455%20WS-38bdf8)
![Storage](https://img.shields.io/badge/Storage-SQLite%20WAL%2024h-0ea5e9)
![Tests](https://img.shields.io/badge/Tests-unittest%20Passing-10b981)
![License](https://img.shields.io/badge/License-MIT-blue)

[**Live Interactive Demo**](https://pranjal3125.github.io/Web-Panel-Control/) · [Source](https://github.com/Pranjal3125/Web-Panel-Control) · [Issues](https://github.com/Pranjal3125/Web-Panel-Control/issues) · [Releases](https://github.com/Pranjal3125/Web-Panel-Control/releases)

</div>

---

## What's New in v2.0.0

- **Modular Zero-Dependency Architecture (`wpc/`)**: Refactored into clean, unit-tested modules (`config.py`, `mc_ping.py`, `ws_client.py`, `storage.py`, `diagnostics.py`, `alerts.py`, `hub.py`) with `server.py` as the drop-in entrypoint.
- **Real-Time Server-Sent Events (`/api/stream`)**: Live chat, console lines, CPU/RAM stats, and alerts push to the browser in **<50ms** instead of waiting for polling intervals.
- **Full RFC 6455 WebSocket Client**:
  - Leftover-buffer safe HTTP `101` handshake + `Sec-WebSocket-Accept` verification.
  - Fragmented multi-frame reassembly (`FIN=0` + continuation `0x00`) with interleaved control frames.
  - Automatic masked `Pong` replies + client heartbeat + jittered exponential backoff (`2s → 30s`, polite `20s → 120s` on HTTP 403/429 WAF).
  - **WebSocket-First Commands & Power Actions**: Sends `send command` and `set state` directly over the authenticated Wings WebSocket (bypassing panel HTTP rate limits), with automatic HTTP fallback.
  - **Direct TCP Liveness Fallback**: If a Pterodactyl node's web panel is temporarily unreachable or rate-limited (`403`), displays live Direct TCP reachability while backing off politely.
- **Smart Log Intelligence (`wpc/diagnostics.py`)**:
  - Automatic **TPS parsing** from Paper/Spigot/Spark console output (shown as live TPS pill on server cards).
  - **Crash & Hang Diagnostics**: Auto-detects `OutOfMemoryError`, `Watchdog` freezes, `StackOverflowError`, `Can't keep up!` lag spikes, and anti-cheat triggers.
  - **Live Player Activity & Staff Command Audit**: Tracks player joins, leaves, Velocity server switches, and admin/staff commands (persisted across restarts).
- **Peak-Preserving SQLite Analytics & 24h Peak Hours Heatmap**:
  - Persistent WAL-mode SQLite store with batched 30s writes, automatic 1-hour SQLite history fallback on cold Live starts (filtering uninitialized zero telemetry), and peak-preserving bucket downsampling (`Live | 15m | 1h | 6h | 24h`) so brief spikes are never hidden.
  - Built-in **24-Hour Peak Hours Heatmap** highlighting your network's busiest hours.
- **Executive Zero-Flicker UI & Multi-Theme Engine**:
  - Three built-in zero-CDN themes (**Obsidian Neon**, **Clasher Forge**, and **Arctic Pro**), collapsible navigation sidebar, resizable live terminal, and smart **Jump to Live** scroll pill.
  - In-place DOM reconciliation (never destroys cards/canvases on refresh), **drag-and-drop server card reordering**, **vertical crosshair hover guides**, **multi-series chart toggles** (`CPU+RAM / CPU / RAM`, `+ Ping ms`), **`Ctrl+K` Command Palette**, **↑/↓ terminal command history**, **Quick Macro chips**, **Regex + Severity log filtering**, **Web Audio synthesized chimes**, **Browser Desktop Notifications**, and **Test Discord Webhook** button.

---

## Quick Start

### Requirements
- Python **3.10+** (zero `pip install` needed)

### Run on Windows
```bash
git clone https://github.com/Pranjal3125/Web-Panel-Control.git
cd Web-Panel-Control
start.bat
```
Your browser opens automatically at `http://127.0.0.1:8766/`. Open **⚙ Settings** to configure your network, Discord Webhook (with 1-click **⚡ Send Test Alert**), and add/edit Pterodactyl or direct-TCP `mc_ping` servers.

### Run on Linux / macOS
```bash
chmod +x start.sh
./start.sh
```

### Run Automated Test Suite
```bash
python -m unittest discover -s tests -v
```

---

## Architecture

| Module | Responsibility |
|---|---|
| `server.py` | Local `127.0.0.1:8766` HTTP + SSE (`/api/stream`) server, REST API, graceful shutdown |
| `wpc/config.py` | Cached thread-safe `ConfigStore` & atomic `PeakStore` (`clasher_peak_stats.json`) |
| `wpc/mc_ping.py` | Pure-Python Minecraft Java TCP SLP client (protocol 767, 0s cache, JSON MOTD parser) |
| `wpc/ws_client.py` | Pure-Python RFC 6455 TLS WebSocket client (fragmentation, Ping/Pong, leftover-safe handshake) |
| `wpc/storage.py` | Persistent SQLite WAL `MetricsStore` (batched writes, peak-preserving downsampling, events, 24h heatmap) |
| `wpc/diagnostics.py` | Real-time `LogAnalyzer` (TPS parser, OOM/Watchdog/Lag detector, player activity & command audit) |
| `wpc/alerts.py` | Cooldown-protected `AlertManager` + async Discord Webhook embeds + live webhook tester |
| `wpc/hub.py` | `PanelController` & SSE `EventBus` coordinating parallel TCP polls, WS workers, and snapshots |
| `index.html` | Single-file zero-CDN dark observability dashboard with interactive canvases & `Ctrl+K` palette |
| `tests/test_wpc.py` | End-to-end `unittest` suite with mock MC SLP server, mock RFC 6455 WS server, SQLite & SSE tests |

---

## Keyboard Shortcuts

| Shortcut | Action |
|---|---|
| `Ctrl+K` / `Cmd+K` | Open Quick Command Palette |
| `1` – `4` | Switch live chat / console stream tabs |
| `↑` / `↓` (in command input) | Browse terminal command history |
| `Esc` | Close active modal or palette |

---

## Security & Privacy

- Binds strictly to `127.0.0.1` (localhost only).
- `panel_config.json`, `clasher_peak_stats.json`, and `metrics_history.db*` are `.gitignore`d so API keys, Discord Webhooks, and runtime data are never committed.

## License

MIT — see [LICENSE](LICENSE).

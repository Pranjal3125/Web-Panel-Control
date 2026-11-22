<div align="center">

# Web Panel Control

### Zero-Dependency Multi-Host Minecraft Network Admin Control Center

A lightweight, local-first real-time monitoring & control dashboard for multi-host Minecraft networks — combining **Pterodactyl Wings WebSocket live telemetry**, **24-hour SQLite metrics history**, **Smart Alerts + Discord Webhooks**, **direct 0-second-cache Minecraft TCP pings**, **3-tab live chat/console streams**, and **safe quick admin actions** in one unified dark UI.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Dependencies](https://img.shields.io/badge/External%20Deps-Zero-brightgreen)
![Protocol](https://img.shields.io/badge/Protocol-MC%20SLP%20%2B%20RFC%206455%20WS-38bdf8)
![Storage](https://img.shields.io/badge/History-SQLite%20WAL%2024h-0ea5e9)
![License](https://img.shields.io/badge/License-MIT-blue)

[Source](https://github.com/Pranjal3125/Web-Panel-Control) · [Issues](https://github.com/Pranjal3125/Web-Panel-Control/issues) · [Releases](https://github.com/Pranjal3125/Web-Panel-Control/releases)

</div>

---

## Features

- **Unified Multi-Host Monitoring**: Monitor servers hosted across completely different providers (e.g., Pterodactyl panels + Discord Game Servers / standalone hosts) on a single screen.
- **Dual Monitoring Modes**:
  - **`pterodactyl` mode (Pure WebSocket Streaming)**: Streams live **CPU %**, **RAM**, **Disk** (with automatic >80%/90% health warnings), **Uptime**, and **Network RX/TX** directly over Pterodactyl's native Wings WebSocket `stats` events — zero HTTP `/resources` polling and zero WAF/Cloudflare rate-limit `403` errors.
  - **`mc_ping` mode**: Zero-API-key **direct Minecraft Server List Ping (TCP SLP)** every 5 seconds for real-time player counts, direct ping latency (`ms`), session peak, and live player graphs.
- **24-Hour SQLite Metrics History & Interactive Graphs**:
  - Built-in `sqlite3` (WAL mode) recorder stores snapshots every 30 seconds in `metrics_history.db` (auto-pruned at 24h) with **Uptime %** tracking.
  - Switch graphs between **`Live | 15m | 1h | 6h | 24h`** in one click.
  - Hover over any canvas graph to inspect exact timestamped values via floating tooltips.
- **Smart Alerts & Optional Discord Webhook**:
  - Live **Alerts Panel** flags server offline/crash transitions, CPU/Disk threshold spikes, and new All-Time Peak records.
  - Optional **Discord Webhook** integration (configurable in **⚙ Panel Settings**) with automatic 5-minute cooldown to prevent spam.
- **3-Tab Live Chat & Console Stream**:
  - Pure-Python RFC 6455 TLS WebSocket clients stream **Survival Chat**, **Survival Console**, and **Proxy Console** simultaneously.
  - Configurable **keyword highlighting** (e.g., `ANTICHEAT, ban, kick, ERROR, WARN`), instant search filter, and 1-click **`Export .txt`** log download.
- **Safe Quick Admin Actions**:
  - Safety-locked **Admin Actions** toggle prevents accidental clicks.
  - When unlocked: send console commands directly to Survival or Proxy, run 1-click **Check TPS**, or trigger a confirmation-guarded **Restart** via Pterodactyl `/power`.
- **Network Player Trend, Distribution Bar & All-Time Peak**:
  - Top-level **Network Player Trend** chart + **Live Player Distribution** bar across all nodes, with atomic **All-Time Peak** persistence in `clasher_peak_stats.json`.
- **Zero External Dependencies & Local-First Security**:
  - Runs strictly on `127.0.0.1:8766` using only the Python standard library (`sqlite3`, `socket`, `ssl`, `http.server`, `urllib`, `struct`, `json`). Your `panel_config.json`, `metrics_history.db`, and `clasher_peak_stats.json` stay 100% local and are `.gitignore`d.

## Quick Start

### Requirements
- Python **3.10+** (no `pip install` needed!)

### Run on Windows
1. Clone the repository:
   ```bash
   git clone https://github.com/Pranjal3125/Web-Panel-Control.git
   cd Web-Panel-Control
   ```
2. Double-click **`start.bat`** (or run `python server.py`).
3. Your browser opens automatically at `http://127.0.0.1:8766/`.
4. Click **⚙ Panel Settings** in the top-right to enter your Pterodactyl Panel URL, Server IDs, Client API keys, Discord Webhook URL, alert thresholds, and highlight keywords.

### Run on Linux / macOS
```bash
chmod +x start.sh
./start.sh
```

## Configuration

On first launch, `server.py` automatically copies `panel_config.example.json` to `panel_config.json` (which is ignored by Git). You can edit it via the in-app **⚙ Panel Settings** modal or directly in `panel_config.json`:

```json
{
  "network": {
    "name": "Clasher Network",
    "mc_host": "play.clashernetwork.fun",
    "mc_port": 25565
  },
  "alerts": {
    "discord_webhook": "",
    "cpu_percent_threshold": 95,
    "disk_percent_threshold": 90,
    "highlight_keywords": "ANTICHEAT,failed,ban,kick,ERROR,WARN,crash"
  },
  "servers": [
    {
      "key": "proxy",
      "label": "Proxy (Velocity)",
      "mode": "pterodactyl",
      "panel_url": "https://panel.example.com",
      "server_id": "PROXY_SERVER_ID",
      "api_key": "ptlc_...",
      "stream_chat": false,
      "accent": "#38bdf8"
    },
    {
      "key": "boxpvp",
      "label": "BoxPvP",
      "mode": "mc_ping",
      "mc_host": "boxpvp.example.com",
      "mc_port": 25565,
      "stream_chat": false,
      "accent": "#f59e0b"
    }
  ]
}
```

## Architecture

| Component | Role |
|---|---|
| `server.py` | Local HTTP server (`127.0.0.1:8766`), SQLite WAL 24h history engine, Smart Alert + Discord Webhook dispatcher, pure-Python MC SLP TCP pinger, and pure-Python RFC 6455 TLS WebSocket stats & console streamer |
| `index.html` | Single-file dark SaaS dashboard with high-DPI interactive Bezier graphs + hover tooltips, timeframe switcher, Network Player Trend, Alerts panel, 3-tab console + `.txt` export, unlockable Admin Actions, and settings modal |
| `panel_config.example.json` | Sanitized multi-host configuration template (copied to local `panel_config.json` on first run) |

## Security Notes

- The server binds exclusively to `127.0.0.1` (localhost) — never exposed to the public internet.
- `panel_config.json`, `clasher_peak_stats.json`, and `metrics_history.db*` are excluded via `.gitignore` so API keys, webhooks, and local stats are never committed.

## License

MIT — see [LICENSE](LICENSE).

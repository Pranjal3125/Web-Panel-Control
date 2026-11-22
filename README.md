<div align="center">

# Web Panel Control

### Zero-Dependency Multi-Host Minecraft Network Admin Control Center

A lightweight, local-first real-time monitoring dashboard for multi-host Minecraft networks — combining **Pterodactyl Client API metrics**, **live console/chat WebSockets**, **direct 0-second-cache Minecraft TCP pings**, and **persistent all-time peak tracking** in one unified dark UI.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Dependencies](https://img.shields.io/badge/External%20Deps-Zero-brightgreen)
![Protocol](https://img.shields.io/badge/Protocol-MC%20SLP%20%2B%20RFC%206455%20WS-38bdf8)
![License](https://img.shields.io/badge/License-MIT-blue)

[Source](https://github.com/Pranjal3125/Web-Panel-Control) · [Issues](https://github.com/Pranjal3125/Web-Panel-Control/issues) · [Releases](https://github.com/Pranjal3125/Web-Panel-Control/releases)

</div>

---

## Features

- **Unified Multi-Host Monitoring**: Monitor servers hosted across completely different providers (e.g., Pterodactyl panels + standalone/Discord Game Servers) on a single screen.
- **Dual Monitoring Modes**:
  - **`pterodactyl` mode**: Polls `/api/client/servers/{id}/resources` every 5 seconds for live **CPU %**, **RAM**, **Disk** (with automatic >80%/90% health warnings), **Uptime**, and **Network RX/TX** with smooth glowing Bezier curves.
  - **`mc_ping` mode**: Zero-API-key **direct Minecraft Server List Ping (TCP SLP)** every 5 seconds for real-time player counts, direct ping latency (`ms`), session peak, and live player graphs.
- **Live Chat & Console Stream**: Pure-Python RFC 6455 TLS WebSocket client connects to Pterodactyl's console socket, replays recent logs immediately on auth, and provides a 1-click **Chat Only** vs **Raw Console** toggle, keyword search, and a safety-locked **Admin Input** command bar.
- **Player Distribution Bar & All-Time Peak**: Visualizes live player split across servers and atomically persists your network's **All-Time Peak** (with timestamp) to `clasher_peak_stats.json`.
- **Zero External Dependencies & Local-First Security**: Runs strictly on `127.0.0.1:8766` using only the Python standard library (`socket`, `ssl`, `http.server`, `urllib`, `struct`, `json`). Your `panel_config.json` API keys stay 100% local and are `.gitignore`d.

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
4. Click **⚙ Panel Settings** in the top-right to enter your Pterodactyl Panel URL, Server IDs, and Client API keys (or direct IP:Port for `mc_ping` servers).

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
| `server.py` | Local HTTP server (`127.0.0.1:8766`), background Pterodactyl resource poller, pure-Python MC SLP TCP pinger, and pure-Python RFC 6455 TLS WebSocket console streamer |
| `index.html` | Single-file dark SaaS dashboard with high-DPI Bezier canvas graphs, progress indicators, player distribution strip, live chat filter, and settings modal |
| `panel_config.example.json` | Sanitized multi-host configuration template (copied to local `panel_config.json` on first run) |

## Security Notes

- The server binds exclusively to `127.0.0.1` (localhost) — never exposed to the public internet.
- `panel_config.json` and `clasher_peak_stats.json` are excluded via `.gitignore` so API keys are never committed.

## License

MIT — see [LICENSE](LICENSE).

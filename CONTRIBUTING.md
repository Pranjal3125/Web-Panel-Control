# Contributing to Web Panel Control

Thank you for your interest in contributing to **Web Panel Control**!

## Project Principles

- **Zero External Dependencies**: Keep the backend (`server.py`, `wpc/`) strictly on Python 3.10+ standard library modules and keep the frontend (`index.html`) zero-CDN.
- **Local-First Security**: Bind only to `127.0.0.1` and never commit runtime config, credentials, or telemetry files (`panel_config.json`, `clasher_peak_stats.json`, `metrics_history.db*`).

## Local Setup & Testing

```bash
git clone https://github.com/Pranjal3125/Web-Panel-Control.git
cd Web-Panel-Control
python -m unittest discover -s tests -v
```

## Pull Request Guidelines

1. Branch from `main` with a descriptive branch name (e.g. `fix/ws-reconnect`, `feat/theme-polish`).
2. Keep changes focused and include or update unit tests in `tests/` for behavioral changes.
3. Verify the full test suite passes (`python -m unittest discover -s tests -v`) before opening a PR.
4. Clearly summarize what changed and why in the pull request description.

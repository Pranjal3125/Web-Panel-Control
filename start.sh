#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
echo "Starting Web Panel Control on http://127.0.0.1:8766/ ..."
python3 "$SCRIPT_DIR/server.py"

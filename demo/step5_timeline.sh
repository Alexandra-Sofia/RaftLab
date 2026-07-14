#!/usr/bin/env bash
# Demo Step 5 — Generate and open the timeline visualiser

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

echo "=== Fetching logs from containers ==="
rm -f logs/*.log

echo "=== Generating timeline ==="
python3 scripts/visualise.py --logs logs --out timeline.html

echo "=== Opening timeline ==="
explorer.exe timeline.html

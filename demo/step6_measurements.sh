#!/usr/bin/env bash
# Demo Step 6 — Open the measurement report

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

if [ ! -f "report.html" ]; then
  echo "=== Generating report from results.json ==="
  python3 scripts/generate_report.py results.json --out report.html
fi

echo "=== Opening measurement report ==="
explorer.exe report.html

#!/usr/bin/env bash
# run_crash_test.sh — Leader crash and recovery test (C3)
#
# Starts the cluster, kills the leader mid-operation, measures
# re-election time, and verifies no committed entry is lost.
#
# Usage:
#   ./scripts/run_crash_test.sh
#
# Requirements:
#   - Docker and Docker Compose available on PATH
#   - httpx installed: pip install httpx
#   - Run from the project root (raftlab/)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "=== RaftLab — Leader Crash Test (C3) ==="
echo ""

cd "$PROJECT_ROOT"

echo "[*] Ensuring cluster is up..."
docker compose up --build -d
sleep 3

echo "[*] Running crash test..."
python3 scripts/crash_test.py

EXIT_CODE=$?
if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "PASSED"
else
    echo ""
    echo "FAILED (exit code $EXIT_CODE)"
    exit $EXIT_CODE
fi

#!/usr/bin/env bash
# run_partition_test.sh — Network partition test (S4)
#
# Disconnects the current leader from the Docker network, verifies
# the majority elects a new leader, verifies writes succeed on the
# new leader, heals the partition, and verifies the old leader
# steps down and the rejoined node catches up.
#
# Usage:
#   ./scripts/run_partition_test.sh [--base-url http://localhost]
#
# Requirements:
#   - Cluster must already be running: docker compose up -d
#   - Docker network commands must be available on the host
#   - httpx installed: pip install httpx
#   - Run from the project root (raftlab/)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "=== RaftLab — Network Partition Test (S4) ==="
echo ""

cd "$PROJECT_ROOT"

echo "[*] Checking cluster health..."
curl -sf http://localhost:8001/status > /dev/null || { echo "ERROR: node1 not responding. Is the cluster running?"; exit 1; }
curl -sf http://localhost:8002/status > /dev/null || { echo "ERROR: node2 not responding. Is the cluster running?"; exit 1; }
curl -sf http://localhost:8003/status > /dev/null || { echo "ERROR: node3 not responding. Is the cluster running?"; exit 1; }
echo "[*] Cluster is healthy."
echo ""

python3 scripts/partition_test.py "$@"

EXIT_CODE=$?
if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "PASSED"
else
    echo ""
    echo "FAILED (exit code $EXIT_CODE)"
    exit $EXIT_CODE
fi

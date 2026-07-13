#!/usr/bin/env bash
# run_all_tests.sh — Run the full RaftLab test suite.
#
# Runs in order:
#   1. Unit tests (no Docker)
#   2. Leader crash test (C3)   — starts and stops the cluster
#   3. Follower rejoin test (S1) — cluster must be running after step 2
#   4. Partition test (S4)
#   5. Measurements (M1–M5)
#
# Usage:
#   ./scripts/run_all_tests.sh
#
# Requirements:
#   - Docker and Docker Compose available on PATH
#   - httpx installed: pip install httpx
#   - Run from the project root (raftlab/)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

PASS=0
FAIL=0

run_step() {
    local name="$1"
    local cmd="$2"
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  $name"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    if eval "$cmd"; then
        echo "  → PASSED"
        PASS=$((PASS + 1))
    else
        echo "  → FAILED"
        FAIL=$((FAIL + 1))
    fi
}

echo ""
echo "╔═══════════════════════════════════════════╗"
echo "║       RaftLab — Full Test Suite           ║"
echo "╚═══════════════════════════════════════════╝"

# 1. Unit tests
run_step "Unit Tests" "python3 tests/test_unit.py"

# 2. Crash test (manages its own cluster lifecycle)
run_step "Leader Crash Test (C3)" "bash scripts/run_crash_test.sh"

# 3. Ensure cluster is up for remaining tests
echo ""
echo "[*] Starting cluster for integration tests..."
docker compose up -d
sleep 3

# 4. Follower rejoin
run_step "Follower Rejoin Test (S1)" "bash scripts/run_follower_rejoin_test.sh"

# 5. Partition test
run_step "Network Partition Test (S4)" "bash scripts/run_partition_test.sh"

# 6. Measurements
run_step "Measurements (M1-M5)" "python3 scripts/measure_simple.py"

# Summary
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Results: $PASS passed, $FAIL failed"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

echo ""
echo "[*] Stopping cluster..."
docker compose down

if [ $FAIL -gt 0 ]; then
    exit 1
fi

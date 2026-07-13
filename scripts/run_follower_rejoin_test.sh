#!/usr/bin/env bash
# run_follower_rejoin_test.sh — Follower crash and rejoin test (S1)
#
# Stops a follower, writes entries while it is down, restarts it,
# and verifies it catches up to the current commit index.
#
# Usage:
#   ./scripts/run_follower_rejoin_test.sh [node1|node2|node3]
#
# Requirements:
#   - Cluster must already be running: docker compose up -d
#   - curl available on PATH
#   - Run from the project root (raftlab/)

set -euo pipefail

FOLLOWER="${1:-node2}"
PORTS=("8001" "8002" "8003")
NODES=("node1" "node2" "node3")

echo "=== RaftLab — Follower Crash and Rejoin Test (S1) ==="
echo ""

# Find the leader
find_leader() {
    for port in "${PORTS[@]}"; do
        role=$(curl -sf "http://localhost:$port/status" 2>/dev/null | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('role',''))" 2>/dev/null || true)
        if [ "$role" = "leader" ]; then
            echo "$port"
            return
        fi
    done
    echo ""
}

LEADER_PORT=$(find_leader)
if [ -z "$LEADER_PORT" ]; then
    echo "ERROR: No leader found. Is the cluster running?"
    exit 1
fi
echo "[1] Leader is on port $LEADER_PORT"

# Make sure the follower to stop is not the leader
LEADER_ID=$(curl -sf "http://localhost:$LEADER_PORT/status" | python3 -c "import sys,json; print(json.load(sys.stdin).get('leader_id',''))")
if [ "$FOLLOWER" = "$LEADER_ID" ]; then
    # Pick a different node
    for node in "${NODES[@]}"; do
        if [ "$node" != "$LEADER_ID" ]; then
            FOLLOWER="$node"
            break
        fi
    done
    echo "[*] Adjusted: will stop $FOLLOWER instead (leader is $LEADER_ID)"
fi

# Get the follower's port
FOLLOWER_PORT=""
for i in "${!NODES[@]}"; do
    if [ "${NODES[$i]}" = "$FOLLOWER" ]; then
        FOLLOWER_PORT="${PORTS[$i]}"
        break
    fi
done

echo "[2] Stopping follower: $FOLLOWER (port $FOLLOWER_PORT)"
docker compose stop "$FOLLOWER"
sleep 1

echo "[3] Writing 10 entries while $FOLLOWER is down..."
for i in $(seq 1 10); do
    curl -sf -X POST "http://localhost:$LEADER_PORT/put" \
        -H "Content-Type: application/json" \
        -d "{\"key\": \"rejoin_key_$i\", \"value\": \"$i\"}" > /dev/null
    echo "    PUT rejoin_key_$i=$i"
done

COMMIT_INDEX=$(curl -sf "http://localhost:$LEADER_PORT/status" | python3 -c "import sys,json; print(json.load(sys.stdin).get('commit_index','?'))")
echo "[4] Leader commit_index: $COMMIT_INDEX"

echo "[5] Restarting $FOLLOWER..."
docker compose start "$FOLLOWER"

echo "[6] Waiting for $FOLLOWER to catch up..."
DEADLINE=$((SECONDS + 15))
while [ $SECONDS -lt $DEADLINE ]; do
    FOLLOWER_CI=$(curl -sf "http://localhost:$FOLLOWER_PORT/status" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('commit_index',0))" 2>/dev/null || echo "0")
    if [ "$FOLLOWER_CI" -ge "$COMMIT_INDEX" ] 2>/dev/null; then
        echo "    $FOLLOWER caught up (commit_index=$FOLLOWER_CI)"
        break
    fi
    sleep 0.5
done

echo "[7] Verifying data on rejoined node..."
PASS=true
for i in $(seq 1 10); do
    VALUE=$(curl -sf "http://localhost:$FOLLOWER_PORT/local_get?key=rejoin_key_$i" | python3 -c "import sys,json; print(json.load(sys.stdin).get('value',''))" 2>/dev/null || echo "")
    if [ "$VALUE" = "$i" ]; then
        echo "    rejoin_key_$i=$VALUE ✓"
    else
        echo "    rejoin_key_$i=$VALUE ✗ (expected $i)"
        PASS=false
    fi
done

echo ""
if [ "$PASS" = true ]; then
    echo "PASSED — $FOLLOWER rejoined and caught up correctly."
else
    echo "FAILED — some keys missing or incorrect."
    exit 1
fi

#!/usr/bin/env bash
# Demo Step 4 — Network partition (isolate the leader)

NETWORK="raftlab_default"

# Find current leader
LEADER_ID=""
LEADER_PORT=""
for port in 8001 8002 8003 8004 8005; do
  status=$(curl -s http://localhost:$port/status 2>/dev/null)
  role=$(echo $status | python3 -c "import sys,json; print(json.load(sys.stdin).get('role',''))" 2>/dev/null)
  if [ "$role" = "leader" ]; then
    LEADER_ID=$(echo $status | python3 -c "import sys,json; print(json.load(sys.stdin).get('leader_id',''))" 2>/dev/null)
    LEADER_PORT=$port
    break
  fi
done

echo "=== Current leader: $LEADER_ID (port $LEADER_PORT) ==="
echo ""
echo "=== Disconnecting $LEADER_ID from network... ==="
docker network disconnect $NETWORK $LEADER_ID
echo ""

echo "=== Waiting for majority to elect new leader... ==="
sleep 2

echo "=== Majority partition status ==="
for port in 8001 8002 8003 8004 8005; do
  if [ "$port" != "$LEADER_PORT" ]; then
    echo "node (port $port):"
    curl -s http://localhost:$port/status | python3 -m json.tool
    echo ""
  fi
done

echo "=== Writing to new leader during partition ==="
for port in 8001 8002 8003 8004 8005; do
  if [ "$port" != "$LEADER_PORT" ]; then
    result=$(curl -s -X POST http://localhost:$port/put \
      -H "Content-Type: application/json" \
      -d '{"key": "during_partition", "value": "yes"}' 2>/dev/null)
    if echo "$result" | python3 -c "import sys,json; d=json.load(sys.stdin); exit(0 if d.get('success') else 1)" 2>/dev/null; then
      echo "Write succeeded on port $port: $result"
      break
    fi
  fi
done

echo ""
echo "=== Healing partition — reconnecting $LEADER_ID ==="
docker network connect $NETWORK $LEADER_ID
sleep 3

echo ""
echo "=== $LEADER_ID status after reconnect (should be follower) ==="
curl -s http://localhost:$LEADER_PORT/status | python3 -m json.tool

echo ""
echo "=== Verifying $LEADER_ID caught up ==="
curl -s "http://localhost:$LEADER_PORT/get?key=during_partition" | python3 -m json.tool

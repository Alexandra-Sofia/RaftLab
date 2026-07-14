#!/usr/bin/env bash
# Demo Step 3 — Kill the leader and observe re-election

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
echo "=== Killing $LEADER_ID... ==="
docker kill $LEADER_ID
echo ""

echo "=== Waiting for new election... ==="
sleep 2

echo "=== New cluster status ==="
for port in 8001 8002 8003 8004 8005; do
  echo "node (port $port):"
  curl -s http://localhost:$port/status | python3 -m json.tool 2>/dev/null || echo "  (not responding — killed)"
  echo ""
done

echo "=== Verifying committed data survived ==="
for port in 8001 8002 8003 8004 8005; do
  result=$(curl -s "http://localhost:$port/get?key=city" 2>/dev/null)
  if [ -n "$result" ]; then
    echo "node (port $port): $result"
  fi
done

echo ""
echo "=== Restarting $LEADER_ID ==="
docker start $LEADER_ID
sleep 3
echo "node (port $LEADER_PORT) after restart:"
curl -s http://localhost:$LEADER_PORT/status | python3 -m json.tool

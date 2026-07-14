#!/usr/bin/env bash
# Demo Step 2 — Write a value and read it back from all nodes

# Find leader port
LEADER_PORT=""
for port in 8001 8002 8003 8004 8005; do
  role=$(curl -s http://localhost:$port/status | python3 -c "import sys,json; print(json.load(sys.stdin).get('role',''))" 2>/dev/null)
  if [ "$role" = "leader" ]; then
    LEADER_PORT=$port
    break
  fi
done

if [ -z "$LEADER_PORT" ]; then
  echo "ERROR: no leader found"
  exit 1
fi

echo "=== Writing to leader (port $LEADER_PORT) ==="
curl -s -X POST http://localhost:$LEADER_PORT/put \
  -H "Content-Type: application/json" \
  -d '{"key": "city", "value": "Athens"}' | python3 -m json.tool

echo ""
echo "=== Reading from all nodes ==="
for port in 8001 8002 8003 8004 8005; do
  echo "node (port $port):"
  curl -s "http://localhost:$port/get?key=city" | python3 -m json.tool
  echo ""
done

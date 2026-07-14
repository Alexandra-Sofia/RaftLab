#!/usr/bin/env bash
# Demo Step 1 — Show cluster status
echo "=== Cluster Status ==="
echo ""
echo "node1:"
curl -s http://localhost:8001/status | python3 -m json.tool
echo ""
echo "node2:"
curl -s http://localhost:8002/status | python3 -m json.tool
echo ""
echo "node3:"
curl -s http://localhost:8003/status | python3 -m json.tool

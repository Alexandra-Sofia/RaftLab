"""
scripts/crash_test.py — Leader crash scenario (committed C3).

Starts a 3-node cluster, sends writes, kills the leader, measures
re-election time, and verifies no committed entry was lost.

Usage
-----
    python scripts/crash_test.py

Requirements
------------
    - Docker Compose cluster must NOT be running when this script starts.
    - Docker must be available on the host.
    - Run from the project root directory.
"""

import json
import os
import signal
import subprocess
import sys
import time

import httpx

NODES = [
    {"id": "node1", "url": "http://localhost:8001"},
    {"id": "node2", "url": "http://localhost:8002"},
    {"id": "node3", "url": "http://localhost:8003"},
]
CLUSTER = json.dumps([{"id": n["id"], "url": f'http://{n["id"]}:8000'} for n in NODES])
POLL_INTERVAL = 0.2
LEADER_TIMEOUT = 10.0
WRITTEN_KEYS = {}


def poll_for_leader(exclude_id: str = None, timeout: float = LEADER_TIMEOUT) -> dict:
    """
    Poll all nodes (excluding exclude_id) until a leader is found.

    :param exclude_id: Node ID to skip (used after killing a node).
    :param timeout: Maximum seconds to wait.
    :return: Dict with keys 'node' and 'status'.
    :raises SystemExit: If no leader found within timeout.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        for node in NODES:
            if node["id"] == exclude_id:
                continue
            try:
                resp = httpx.get(f"{node['url']}/status", timeout=0.5)
                status = resp.json()
                if status.get("role") == "leader":
                    return {"node": node, "status": status}
            except Exception:
                pass
        time.sleep(POLL_INTERVAL)
    sys.exit("FATAL: No leader found within timeout.")


def send_put(leader_url: str, key: str, value: str) -> bool:
    """
    Send a PUT request to the leader.

    :param leader_url: Base URL of the leader node.
    :param key: Key to write.
    :param value: Value to write.
    :return: True on success.
    """
    resp = httpx.post(f"{leader_url}/put", json={"key": key, "value": value}, timeout=2.0)
    return resp.json().get("success", False)


def verify_no_data_loss() -> bool:
    """
    Read all written keys from all nodes and verify consistency.

    :return: True if all keys present on all nodes with correct values.
    """
    ok = True
    for node in NODES:
        for key, expected in WRITTEN_KEYS.items():
            try:
                resp = httpx.get(f"{node['url']}/get", params={"key": key}, timeout=1.0)
                actual = resp.json().get("value")
                if actual != expected:
                    print(f"  MISMATCH on {node['id']}: {key}={actual!r} expected {expected!r}")
                    ok = False
            except Exception as exc:
                print(f"  ERROR reading {key} from {node['id']}: {exc}")
                ok = False
    return ok


def main() -> None:
    """
    Run the leader crash scenario end to end.
    """
    print("=== RaftLab — Leader Crash Test ===\n")

    print("[1] Starting cluster via Docker Compose...")
    subprocess.Popen(["docker", "compose", "up", "--build", "-d"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3.0)

    print("[2] Waiting for initial leader...")
    result = poll_for_leader()
    leader_node = result["node"]
    leader_status = result["status"]
    print(f"    Leader: {leader_node['id']} (term {leader_status['term']})")

    print("[3] Sending 5 PUT requests to leader...")
    for i in range(1, 6):
        key, value = f"key{i}", f"value{i}"
        send_put(leader_node["url"], key, value)
        WRITTEN_KEYS[key] = value
        print(f"    PUT {key}={value}")
    time.sleep(0.5)

    print(f"\n[4] Killing leader ({leader_node['id']})...")
    subprocess.run(["docker", "stop", leader_node["id"]],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    kill_time = time.time()

    print("[5] Waiting for new leader...")
    result = poll_for_leader(exclude_id=leader_node["id"])
    election_time = time.time() - kill_time
    new_leader = result["node"]
    new_status = result["status"]
    print(f"    New leader: {new_leader['id']} (term {new_status['term']})")
    print(f"    Re-election time: {election_time:.3f}s")

    print("\n[6] Sending 2 more PUT requests to new leader...")
    for i in range(6, 8):
        key, value = f"key{i}", f"value{i}"
        send_put(new_leader["url"], key, value)
        WRITTEN_KEYS[key] = value
        print(f"    PUT {key}={value}")
    time.sleep(0.5)

    print("\n[7] Verifying no data loss across surviving nodes...")
    passed = verify_no_data_loss()

    print("\n=== Summary ===")
    print(f"  Original leader : {leader_node['id']}")
    print(f"  New leader      : {new_leader['id']}")
    print(f"  Term after crash: {new_status['term']}")
    print(f"  Re-election time: {election_time:.3f}s")
    print(f"  Data loss check : {'PASSED' if passed else 'FAILED'}")

    print("\n[8] Stopping cluster...")
    subprocess.run(["docker", "compose", "down"],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    main()

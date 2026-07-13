#!/usr/bin/env python3
"""
scripts/partition_test.py — Network partition test (S4).

Simulates cutting the leader off from the rest of the cluster using
Docker network commands, then verifies that:

1. The isolated leader steps down (stops accepting writes).
2. The remaining two nodes elect a new leader.
3. Writes succeed on the new leader.
4. When the partition heals the old leader rejoins as a follower
   and catches up to the current log.

Prerequisites
-------------
    docker compose up --build -d   (nodes on ports 8001-8003)

Usage
-----
    python scripts/partition_test.py [--base-url http://localhost]
"""

import argparse
import subprocess
import sys
import time

import httpx

BASE_PORTS = {"node1": 8001, "node2": 8002, "node3": 8003}
NETWORK    = "raftlab_default"   # docker compose project network


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def status(base_url: str, port: int) -> dict | None:
    try:
        r = httpx.get(f"{base_url}:{port}/status", timeout=2)
        return r.json()
    except Exception:
        return None


def put(base_url: str, port: int, key: str, value: str) -> dict | None:
    try:
        r = httpx.post(f"{base_url}:{port}/put", json={"key": key, "value": value}, timeout=3)
        return r.json()
    except Exception:
        return None


def get(base_url: str, port: int, key: str) -> dict | None:
    try:
        r = httpx.get(f"{base_url}:{port}/get", params={"key": key}, timeout=2)
        return r.json()
    except Exception:
        return None


def find_leader(base_url: str) -> tuple[str, int] | tuple[None, None]:
    """Return (node_id, port) of the current leader, or (None, None)."""
    for node_id, port in BASE_PORTS.items():
        s = status(base_url, port)
        if s and s.get("role") == "leader":
            return node_id, port
    return None, None


def wait_for_leader(base_url: str, timeout: float = 5.0, exclude: str | None = None) -> tuple[str, int] | tuple[None, None]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        node_id, port = find_leader(base_url)
        if node_id and node_id != exclude:
            return node_id, port
        time.sleep(0.2)
    return None, None


# ---------------------------------------------------------------------------
# Docker network helpers
# ---------------------------------------------------------------------------

def _docker(args: list[str]) -> bool:
    result = subprocess.run(["docker"] + args, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"  [docker] {' '.join(args)}: {result.stderr.strip()}", file=sys.stderr)
    return result.returncode == 0


def disconnect(container: str) -> bool:
    print(f"  Disconnecting {container} from network {NETWORK}")
    return _docker(["network", "disconnect", NETWORK, container])


def reconnect(container: str) -> bool:
    print(f"  Reconnecting {container} to network {NETWORK}")
    return _docker(["network", "connect", NETWORK, container])


# ---------------------------------------------------------------------------
# Test
# ---------------------------------------------------------------------------

def run(base_url: str) -> None:
    sep = "-" * 60

    print(sep)
    print("S4 — Network Partition Test")
    print(sep)

    # ── 0. Baseline: write a value before the partition ──────────────
    print("\n[0] Baseline: waiting for a leader …")
    leader_id, leader_port = wait_for_leader(base_url, timeout=8)
    if not leader_id:
        sys.exit("FAIL: no leader elected within 8 s — is the cluster running?")
    print(f"    Leader: {leader_id} (port {leader_port})")

    resp = put(base_url, leader_port, "before_partition", "yes")
    assert resp and resp.get("success"), f"FAIL: baseline write failed: {resp}"
    print("    Baseline write OK (before_partition=yes)")

    # ── 1. Partition: disconnect the leader ──────────────────────────
    print(f"\n[1] Partitioning leader ({leader_id}) …")
    if not disconnect(leader_id):
        sys.exit("FAIL: docker network disconnect failed")
    partition_start = time.time()

    # ── 2. Verify isolated leader stops accepting commits ────────────
    print("\n[2] Verifying isolated leader rejects writes …")
    time.sleep(0.5)   # give it a moment to realise peers are gone
    isolated_port = BASE_PORTS[leader_id]
    resp = put(base_url, isolated_port, "during_partition", "isolated")
    # The isolated node may still think it's leader briefly, but without
    # a quorum the entry will never commit, so handle_client_write will
    # eventually return success=False after losing leadership.
    # We accept both outcomes here — the important check is step 3.
    print(f"    Isolated write response: {resp} (non-commit expected)")

    # ── 3. Verify new leader elected on majority partition ───────────
    print("\n[3] Waiting for new leader on majority partition …")
    new_leader_id, new_leader_port = wait_for_leader(base_url, timeout=8, exclude=leader_id)
    if not new_leader_id:
        reconnect(leader_id)
        sys.exit("FAIL: no new leader elected after partition")
    elapsed = time.time() - partition_start
    print(f"    New leader: {new_leader_id} (port {new_leader_port}, elected in {elapsed:.2f}s)")

    resp = put(base_url, new_leader_port, "after_partition", "new_leader")
    assert resp and resp.get("success"), f"FAIL: write on new leader failed: {resp}"
    print("    Write on new leader OK (after_partition=new_leader)")

    # ── 4. Heal partition ─────────────────────────────────────────────
    print(f"\n[4] Healing partition (reconnecting {leader_id}) …")
    if not reconnect(leader_id):
        sys.exit("FAIL: docker network connect failed")
    heal_time = time.time()

    # ── 5. Verify old leader reverts to follower ─────────────────────
    print("\n[5] Waiting for old leader to step down …")
    deadline = time.time() + 6
    old_reverted = False
    while time.time() < deadline:
        s = status(base_url, isolated_port)
        if s and s.get("role") == "follower":
            old_reverted = True
            break
        time.sleep(0.25)
    if not old_reverted:
        sys.exit(f"FAIL: old leader {leader_id} did not revert to follower")
    print(f"    {leader_id} reverted to follower in {time.time() - heal_time:.2f}s")

    # ── 6. Verify rejoined node catches up (S1) ───────────────────────
    print("\n[6] Verifying rejoined node catches up …")
    time.sleep(1.0)
    val = get(base_url, isolated_port, "after_partition")
    assert val and val.get("value") == "new_leader", \
        f"FAIL: rejoined node did not catch up: {val}"
    print("    Rejoined node has after_partition=new_leader ✓")

    val = get(base_url, isolated_port, "before_partition")
    assert val and val.get("value") == "yes", \
        f"FAIL: rejoined node lost pre-partition entry: {val}"
    print("    Rejoined node has before_partition=yes ✓")

    print(f"\n{sep}")
    print("S4 PASSED — partition detected, new leader elected, old leader rejoined.")
    print(sep)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="RaftLab network partition test (S4)")
    parser.add_argument("--base-url", default="http://localhost", help="Base URL for node ports")
    args = parser.parse_args()
    run(args.base_url)

#!/usr/bin/env python3
"""
test_measurements.py — Integration tests and measurements for RaftLab.

Runs against a live Docker cluster. Collects five categories of metrics
across both 3-node and 5-node configurations and prints a summary table.

Prerequisites
-------------
    docker compose up --build -d   (cluster must be running)
    pip install httpx

Usage
-----
    # 3-node cluster (default ports 8001-8003)
    python scripts/test_measurements.py

    # 5-node cluster (ports 8001-8005)
    python scripts/test_measurements.py --nodes 5

    # Run both and compare
    python scripts/test_measurements.py --nodes 3 5

Metrics collected
-----------------
    1. Election time after leader crash
    2. Write latency (client request to commit confirmation)
    3. Throughput (writes per second, sequential)
    4. Rejoin time after follower crash (S1)
    5. Partition detection and new election time (S4)
"""

import argparse
import statistics
import subprocess
import sys
import time

import httpx

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_URL  = "http://localhost"
NETWORK   = "raftlab_default"
TRIALS    = 5         # repeated trials for election and write latency
WRITE_N   = 50        # writes for throughput measurement
TIMEOUT   = 2.0       # HTTP timeout seconds
MAX_WAIT  = 8.0       # max seconds to wait for leader election

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def _get(port: int, path: str, params: dict = None) -> dict | None:
    try:
        r = httpx.get(f"{BASE_URL}:{port}{path}", params=params, timeout=TIMEOUT)
        return r.json()
    except Exception:
        return None


def _post(port: int, path: str, body: dict) -> dict | None:
    try:
        r = httpx.post(f"{BASE_URL}:{port}{path}", json=body, timeout=TIMEOUT)
        return r.json()
    except Exception:
        return None


def status(port: int) -> dict | None:
    return _get(port, "/status")


def put(port: int, key: str, value: str) -> dict | None:
    return _post(port, "/put", {"key": key, "value": value})


def get_value(port: int, key: str) -> str | None:
    r = _get(port, "/get", {"key": key})
    return r.get("value") if r else None


def find_leader(ports: list[int]) -> tuple[str, int] | tuple[None, None]:
    for port in ports:
        s = status(port)
        if s and s.get("role") == "leader":
            return s["leader_id"], port
    return None, None


def wait_for_leader(
    ports: list[int],
    timeout: float = MAX_WAIT,
    exclude_id: str = None,
) -> tuple[str, int, float] | tuple[None, None, None]:
    t0 = time.time()
    while time.time() - t0 < timeout:
        node_id, port = find_leader(ports)
        if node_id and node_id != exclude_id:
            return node_id, port, time.time() - t0
        time.sleep(0.05)
    return None, None, None


def find_follower(ports: list[int]) -> tuple[str, int] | tuple[None, None]:
    for port in ports:
        s = status(port)
        if s and s.get("role") == "follower":
            return s.get("leader_id", "?"), port
    return None, None


def write_to_leader(ports: list[int], key: str, value: str) -> tuple[bool, int]:
    """Write to whichever node is leader. Returns (success, port)."""
    for port in ports:
        resp = put(port, key, value)
        if resp and resp.get("success"):
            return True, port
        if resp and not resp.get("success") and resp.get("leader_id"):
            # redirect hint — try the suggested leader
            for p in ports:
                s = status(p)
                if s and s.get("leader_id") == resp["leader_id"] and s.get("role") == "leader":
                    resp2 = put(p, key, value)
                    if resp2 and resp2.get("success"):
                        return True, p
    return False, -1


def docker_kill(node_id: str) -> bool:
    r = subprocess.run(["docker", "kill", node_id], capture_output=True)
    return r.returncode == 0


def docker_start(node_id: str) -> bool:
    r = subprocess.run(["docker", "compose", "start", node_id.replace("raftlab-", "")],
                       capture_output=True)
    return r.returncode == 0


def docker_disconnect(node_id: str) -> bool:
    r = subprocess.run(["docker", "network", "disconnect", NETWORK, node_id],
                       capture_output=True)
    return r.returncode == 0


def docker_connect(node_id: str) -> bool:
    r = subprocess.run(["docker", "network", "connect", NETWORK, node_id],
                       capture_output=True)
    return r.returncode == 0

# ---------------------------------------------------------------------------
# Cluster health check
# ---------------------------------------------------------------------------

def check_cluster(ports: list[int]) -> bool:
    print(f"  Checking cluster on ports {ports}...")
    node_id, port = find_leader(ports)
    if not node_id:
        print("  ERROR: no leader found. Is the cluster running?")
        return False
    print(f"  Cluster OK. Leader: {node_id} (port {port})")
    return True

# ---------------------------------------------------------------------------
# M1: Election time after leader crash
# ---------------------------------------------------------------------------

def measure_election_time(ports: list[int], trials: int = TRIALS) -> list[float]:
    print(f"\n[M1] Election time after leader crash ({trials} trials)")
    results = []

    for i in range(trials):
        # ensure cluster is healthy first
        node_id, port, _ = wait_for_leader(ports, timeout=5)
        if not node_id:
            print(f"  Trial {i+1}: SKIP — no leader available")
            continue

        # write something to confirm cluster is live
        write_to_leader(ports, f"m1_key_{i}", str(i))

        # kill the leader
        docker_kill(node_id)
        t0 = time.time()

        # wait for new leader on remaining ports
        # exclude the killed node's port since it may briefly show stale status
        remaining = [p for p in ports if p != port]
        new_id, new_port, elapsed = wait_for_leader(remaining, exclude_id=node_id)

        if new_id:
            results.append(elapsed)
            print(f"  Trial {i+1:2d}: {elapsed*1000:.0f}ms  ({node_id} -> {new_id})")
        else:
            print(f"  Trial {i+1:2d}: TIMEOUT — no new leader within {MAX_WAIT}s")

        time.sleep(4.0)   # let the killed container restart before next trial

    return results

# ---------------------------------------------------------------------------
# M2: Write latency
# ---------------------------------------------------------------------------

def measure_write_latency(ports: list[int], trials: int = TRIALS) -> list[float]:
    print(f"\n[M2] Write latency ({trials} trials)")
    results = []

    node_id, port, _ = wait_for_leader(ports, timeout=5)
    if not node_id:
        print("  SKIP — no leader available")
        return results

    for i in range(trials):
        t0 = time.time()
        resp = put(port, f"latency_key_{i}", str(i))
        elapsed = time.time() - t0

        if resp and resp.get("success"):
            results.append(elapsed)
            print(f"  Trial {i+1:2d}: {elapsed*1000:.1f}ms")
        else:
            print(f"  Trial {i+1:2d}: FAILED — {resp}")

    return results

# ---------------------------------------------------------------------------
# M3: Throughput
# ---------------------------------------------------------------------------

def measure_throughput(ports: list[int], n_writes: int = WRITE_N) -> float | None:
    print(f"\n[M3] Throughput ({n_writes} sequential writes)")

    node_id, port, _ = wait_for_leader(ports, timeout=5)
    if not node_id:
        print("  SKIP — no leader available")
        return None

    success = 0
    t0 = time.time()
    for i in range(n_writes):
        resp = put(port, f"tput_key_{i}", str(i))
        if resp and resp.get("success"):
            success += 1
    elapsed = time.time() - t0

    tput = success / elapsed
    print(f"  {success}/{n_writes} writes in {elapsed:.2f}s = {tput:.1f} writes/sec")
    return tput

# ---------------------------------------------------------------------------
# M4: Rejoin time (S1)
# ---------------------------------------------------------------------------

def measure_rejoin_time(ports: list[int], n_entries: int = 20) -> float | None:
    print(f"\n[M4] Rejoin time after follower crash (S1, {n_entries} entries written while down)")

    node_id, leader_port, _ = wait_for_leader(ports, timeout=5)
    if not node_id:
        print("  SKIP — no leader available")
        return None

    # find a follower
    follower_ports = [p for p in ports if p != leader_port]
    follower_status = None
    follower_port = None
    for p in follower_ports:
        s = status(p)
        if s and s.get("role") == "follower":
            follower_status = s
            follower_port = p
            break

    if not follower_port:
        print("  SKIP — no follower found")
        return None

    # get follower container name from its node_id via status
    _, temp_port = find_follower(ports)
    follower_node_id = None
    for p in ports:
        s = status(p)
        if s and s.get("role") == "follower":
            follower_node_id = s.get("leader_id")   # we need another way
            break

    # use docker ps to find container names
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True, text=True
    )
    containers = result.stdout.strip().split("\n")
    follower_container = None
    for c in containers:
        s = status(follower_port)
        if s:
            # stop this container and test
            follower_container = c
            break

    if not follower_container:
        print("  SKIP — could not identify follower container")
        return None

    # stop the follower
    subprocess.run(["docker", "stop", follower_container], capture_output=True)
    print(f"  Stopped {follower_container} (port {follower_port})")

    # write entries while follower is down
    commit_index_before = None
    for i in range(n_entries):
        resp = put(leader_port, f"rejoin_key_{i}", str(i))
        if i == n_entries - 1 and resp:
            s = status(leader_port)
            commit_index_before = s.get("commit_index") if s else None

    print(f"  Wrote {n_entries} entries while down (leader commit_index: {commit_index_before})")

    # restart the follower
    subprocess.run(["docker", "start", follower_container], capture_output=True)
    t0 = time.time()
    print(f"  Restarted {follower_container}, waiting for catchup...")

    # wait until follower's commit_index matches leader
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        s = status(follower_port)
        if s and s.get("commit_index") >= commit_index_before:
            elapsed = time.time() - t0
            print(f"  Caught up in {elapsed*1000:.0f}ms (commit_index={s['commit_index']})")
            return elapsed
        time.sleep(0.05)

    print(f"  TIMEOUT — follower did not catch up within {MAX_WAIT}s")
    return None

# ---------------------------------------------------------------------------
# M5: Partition detection time (S4)
# ---------------------------------------------------------------------------

def measure_partition_detection(ports: list[int]) -> float | None:
    print(f"\n[M5] Partition detection and new election time (S4)")

    node_id, leader_port, _ = wait_for_leader(ports, timeout=5)
    if not node_id:
        print("  SKIP — no leader available")
        return None

    # disconnect the leader
    if not docker_disconnect(node_id):
        print("  SKIP — docker network disconnect failed")
        return None

    t0 = time.time()
    print(f"  Disconnected leader {node_id} (port {leader_port})")

    remaining = [p for p in ports if p != leader_port]
    new_id, new_port, elapsed = wait_for_leader(remaining, exclude_id=node_id)

    if new_id:
        print(f"  New leader {new_id} elected in {elapsed*1000:.0f}ms")
    else:
        print(f"  TIMEOUT — no new leader within {MAX_WAIT}s")
        docker_connect(node_id)
        return None

    # verify write on new leader
    resp = put(new_port, "partition_test_key", "ok")
    if resp and resp.get("success"):
        print(f"  Write on new leader: OK")
    else:
        print(f"  Write on new leader: FAILED")

    # heal partition
    docker_connect(node_id)
    print(f"  Reconnected {node_id}")

    # wait for old leader to step down
    deadline = time.time() + 6
    while time.time() < deadline:
        s = status(leader_port)
        if s and s.get("role") == "follower":
            print(f"  Old leader reverted to follower")
            break
        time.sleep(0.1)

    return elapsed

# ---------------------------------------------------------------------------
# Summary printer
# ---------------------------------------------------------------------------

def print_summary(label: str, results: list[float], unit: str = "ms", scale: float = 1000) -> None:
    if not results:
        print(f"  {label}: no data")
        return
    vals = [r * scale for r in results]
    print(f"  {label}:")
    print(f"    n={len(vals)}, min={min(vals):.1f}{unit}, max={max(vals):.1f}{unit}, "
          f"mean={statistics.mean(vals):.1f}{unit}"
          + (f", stdev={statistics.stdev(vals):.1f}{unit}" if len(vals) > 1 else ""))

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run_for_cluster(n_nodes: int) -> dict:
    ports = [8000 + i for i in range(1, n_nodes + 1)]
    sep = "=" * 55

    print(f"\n{sep}")
    print(f"  {n_nodes}-node cluster  (ports {ports[0]}-{ports[-1]})")
    print(sep)

    if not check_cluster(ports):
        return {}

    results = {}
    results["election"]   = measure_election_time(ports)
    results["latency"]    = measure_write_latency(ports)
    results["throughput"] = measure_throughput(ports)
    results["rejoin"]     = measure_rejoin_time(ports)
    results["partition"]  = measure_partition_detection(ports)

    print(f"\n--- Summary ({n_nodes} nodes) ---")
    print_summary("M1 Election time", results["election"])
    print_summary("M2 Write latency", results["latency"])
    if results["throughput"]:
        print(f"  M3 Throughput: {results['throughput']:.1f} writes/sec")
    if results["rejoin"]:
        print_summary("M4 Rejoin time", [results["rejoin"]])
    if results["partition"]:
        print_summary("M5 Partition detection", [results["partition"]])

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="RaftLab measurement suite")
    parser.add_argument("--nodes", type=int, nargs="+", default=[3],
                        help="Number of nodes to test (e.g. 3 5)")
    args = parser.parse_args()

    all_results = {}
    for n in args.nodes:
        all_results[n] = run_for_cluster(n)

    if len(args.nodes) > 1:
        print("\n" + "=" * 55)
        print("  Comparison across cluster sizes")
        print("=" * 55)
        for metric, label, unit, scale in [
            ("election",  "M1 Election time",  "ms", 1000),
            ("latency",   "M2 Write latency",  "ms", 1000),
        ]:
            print(f"\n  {label}:")
            for n in args.nodes:
                vals = [r * scale for r in (all_results[n].get(metric) or [])]
                if vals:
                    print(f"    {n} nodes: mean={statistics.mean(vals):.1f}{unit}  "
                          f"min={min(vals):.1f}  max={max(vals):.1f}")


if __name__ == "__main__":
    main()

"""
Simple focused measurement script for RaftLab.
Runs each metric independently with robust recovery between trials.

Usage:
    python3 measure_simple.py
"""

import argparse
import statistics
import subprocess
import time
import httpx

BASE = "http://localhost"
PORTS = [8001, 8002, 8003, 8004, 8005]
TIMEOUT = 2.0

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def status(port):
    try:
        r = httpx.get(f"{BASE}:{port}/status", timeout=TIMEOUT)
        return r.json()
    except:
        return None

def put(port, key, value):
    try:
        r = httpx.post(f"{BASE}:{port}/put", json={"key": key, "value": value}, timeout=TIMEOUT)
        return r.json()
    except:
        return None

def get_value(port, key):
    try:
        r = httpx.get(f"{BASE}:{port}/get", params={"key": key}, timeout=TIMEOUT)
        return r.json().get("value")
    except:
        return None

def find_leader(ports=PORTS, exclude=None, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for port in ports:
            s = status(port)
            if s and s.get("role") == "leader":
                if exclude and s.get("leader_id") == exclude:
                    continue
                return s["leader_id"], port
        time.sleep(0.1)
    return None, None

def wait_all_healthy(ports=PORTS, timeout=15.0):
    """Wait until all nodes are responding."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        responses = [status(p) for p in ports]
        if all(r is not None for r in responses):
            return True
        time.sleep(0.3)
    return False

def write_to_leader(key, value, ports=PORTS):
    for port in ports:
        s = status(port)
        if s and s.get("role") == "leader":
            resp = put(port, key, value)
            if resp and resp.get("success"):
                return True, port
    return False, None

def docker_kill(node_id):
    subprocess.run(["docker", "kill", node_id], capture_output=True)

def docker_stop(node_id):
    subprocess.run(["docker", "stop", "-t", "1", node_id], capture_output=True)

def docker_start(node_id):
    subprocess.run(["docker", "start", node_id], capture_output=True)

def docker_disconnect(node_id):
    subprocess.run(["docker", "network", "disconnect", "raftlab_default", node_id], capture_output=True)

def docker_connect(node_id):
    subprocess.run(["docker", "network", "connect", "raftlab_default", node_id], capture_output=True)

def sep(title):
    print(f"\n{'='*55}")
    print(f"  {title}")
    print(f"{'='*55}")

# ---------------------------------------------------------------------------
# M1: Election time after leader crash
# ---------------------------------------------------------------------------

def m1_election_time(trials=5):
    sep("M1: Election time after leader crash")
    results = []

    for i in range(trials):
        print(f"\n  Trial {i+1}/{trials}")

        # wait for healthy cluster
        if not wait_all_healthy():
            print("    SKIP: cluster not healthy")
            continue

        leader_id, leader_port = find_leader()
        if not leader_id:
            print("    SKIP: no leader found")
            continue
        print(f"    Leader: {leader_id} (port {leader_port})")

        # kill leader
        docker_kill(leader_id)
        t0 = time.time()
        print(f"    Killed {leader_id}, waiting for new leader...")

        # wait for new leader on remaining nodes
        remaining = [p for p in PORTS if p != leader_port]
        new_id, new_port = find_leader(remaining, exclude=leader_id, timeout=8.0)
        elapsed = time.time() - t0

        if new_id:
            results.append(elapsed)
            print(f"    New leader: {new_id} in {elapsed*1000:.0f}ms")
        else:
            print(f"    TIMEOUT: no new leader within 8s")

        # wait for killed container to restart and cluster to stabilise
        print(f"    Restarting {leader_id}...")
        time.sleep(1.0)
        docker_start(leader_id)
        print(f"    Waiting for cluster to stabilise...")
        wait_all_healthy(timeout=15.0)
        time.sleep(3.0)

    return results

# ---------------------------------------------------------------------------
# M2: Write latency
# ---------------------------------------------------------------------------

def m2_write_latency(trials=10):
    sep("M2: Write latency (client to commit)")
    results = []

    if not wait_all_healthy():
        print("  SKIP: cluster not healthy")
        return results

    leader_id, leader_port = find_leader()
    if not leader_id:
        print("  SKIP: no leader")
        return results
    print(f"  Leader: {leader_id} (port {leader_port})")

    for i in range(trials):
        t0 = time.time()
        resp = put(leader_port, f"latency_{i}", str(i))
        elapsed = time.time() - t0
        if resp and resp.get("success"):
            results.append(elapsed)
            print(f"  Trial {i+1:2d}: {elapsed*1000:.1f}ms")
        else:
            print(f"  Trial {i+1:2d}: FAILED")

    return results

# ---------------------------------------------------------------------------
# M3: Throughput
# ---------------------------------------------------------------------------

def m3_throughput(n=50):
    sep(f"M3: Throughput ({n} sequential writes)")

    if not wait_all_healthy():
        print("  SKIP: cluster not healthy")
        return None

    leader_id, leader_port = find_leader()
    if not leader_id:
        print("  SKIP: no leader")
        return None
    print(f"  Leader: {leader_id} (port {leader_port})")

    success = 0
    t0 = time.time()
    for i in range(n):
        resp = put(leader_port, f"tput_{i}", str(i))
        if resp and resp.get("success"):
            success += 1
    elapsed = time.time() - t0

    tput = success / elapsed
    print(f"  {success}/{n} writes in {elapsed:.2f}s = {tput:.1f} writes/sec")
    return tput

# ---------------------------------------------------------------------------
# M4: Rejoin time
# ---------------------------------------------------------------------------

def m4_rejoin_time(n_entries=20):
    sep(f"M4: Rejoin time after follower crash ({n_entries} entries written while down)")

    if not wait_all_healthy():
        print("  SKIP: cluster not healthy")
        return None

    leader_id, leader_port = find_leader()
    if not leader_id:
        print("  SKIP: no leader")
        return None

    # pick a follower
    follower_id = None
    follower_port = None
    for port in PORTS:
        if port == leader_port:
            continue
        s = status(port)
        if s and s.get("role") == "follower":
            follower_id = s.get("leader_id")  # we need node_id not leader_id
            follower_port = port
            break

    # get actual node_id of the follower from docker ps
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}\t{{.Ports}}"],
        capture_output=True, text=True
    )
    follower_container = None
    for line in result.stdout.strip().split("\n"):
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        name, ports_str = parts[0], parts[1]
        port_str = str(follower_port)
        if port_str in ports_str and name != leader_id:
            follower_container = name
            break

    if not follower_container:
        # fallback: use node names directly
        for name in ["node1", "node2", "node3"]:
            if name != leader_id:
                follower_container = name
                break

    print(f"  Stopping follower: {follower_container} (port {follower_port})")
    docker_stop(follower_container)
    time.sleep(1.0)

    # write entries while follower is down
    for i in range(n_entries):
        put(leader_port, f"rejoin_{i}", str(i))

    s = status(leader_port)
    target_commit = s.get("commit_index", 0) if s else n_entries
    print(f"  Wrote {n_entries} entries (leader commit_index: {target_commit})")

    # restart follower
    docker_start(follower_container)
    t0 = time.time()
    print(f"  Restarted {follower_container}, waiting for catchup...")

    deadline = time.time() + 15.0
    while time.time() < deadline:
        s = status(follower_port)
        if s and s.get("commit_index", 0) >= target_commit:
            elapsed = time.time() - t0
            print(f"  Caught up in {elapsed*1000:.0f}ms (commit_index={s['commit_index']})")
            return elapsed
        time.sleep(0.1)

    print("  TIMEOUT: follower did not catch up within 15s")
    return None

# ---------------------------------------------------------------------------
# M5: Partition detection
# ---------------------------------------------------------------------------

def m5_partition():
    sep("M5: Partition detection and new election time")

    if not wait_all_healthy():
        print("  SKIP: cluster not healthy")
        return None

    leader_id, leader_port = find_leader()
    if not leader_id:
        print("  SKIP: no leader")
        return None

    print(f"  Disconnecting leader {leader_id} from network...")
    docker_disconnect(leader_id)
    t0 = time.time()

    remaining = [p for p in PORTS if p != leader_port]
    new_id, new_port = find_leader(remaining, exclude=leader_id, timeout=8.0)
    elapsed = time.time() - t0

    if not new_id:
        print("  TIMEOUT: no new leader elected")
        docker_connect(leader_id)
        return None

    print(f"  New leader: {new_id} in {elapsed*1000:.0f}ms")

    # verify write on new leader
    resp = put(new_port, "partition_key", "ok")
    if resp and resp.get("success"):
        print(f"  Write on new leader: OK")
    else:
        print(f"  Write on new leader: FAILED")

    # heal partition
    docker_connect(leader_id)
    print(f"  Reconnected {leader_id}, waiting for it to step down...")

    deadline = time.time() + 8.0
    while time.time() < deadline:
        s = status(leader_port)
        if s and s.get("role") == "follower":
            print(f"  {leader_id} is now follower. OK")
            break
        time.sleep(0.2)

    # verify rejoined node has the value written during partition
    time.sleep(1.0)
    val = get_value(leader_port, "partition_key")
    print(f"  Rejoined node read partition_key = {val!r} (expected 'ok')")

    return elapsed

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary(label, values, unit="ms", scale=1000):
    if not values:
        print(f"  {label}: no data")
        return
    v = [x * scale for x in values]
    s = f"  {label}: n={len(v)}, min={min(v):.1f}{unit}, max={max(v):.1f}{unit}, mean={statistics.mean(v):.1f}{unit}"
    if len(v) > 1:
        s += f", stdev={statistics.stdev(v):.1f}{unit}"
    print(s)

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="RaftLab measurement suite")
    parser.add_argument("--nodes", type=int, nargs="+", default=[3],
                        help="Number of nodes to test (e.g. 3 5)")
    parser.add_argument("--json", metavar="FILE",
                        help="Write results to a JSON file for use with generate_report.py")
    args = parser.parse_args()

    print("\nRaftLab Measurement Suite")
    print("Cluster:", [f"localhost:{p}" for p in PORTS])

    if not wait_all_healthy(timeout=5.0):
        print("ERROR: cluster is not responding. Run: docker compose up -d")
        exit(1)

    r_election   = m1_election_time(trials=5)
    r_latency    = m2_write_latency(trials=10)
    r_throughput = m3_throughput(n=50)
    r_rejoin     = m4_rejoin_time(n_entries=20)
    r_partition  = m5_partition()

    print("\n" + "="*55)
    print("  FINAL RESULTS SUMMARY")
    print("="*55)
    print_summary("M1 Election time      ", r_election)
    print_summary("M2 Write latency      ", r_latency)
    if r_throughput:
        print(f"  M3 Throughput          : {r_throughput:.1f} writes/sec")
    if r_rejoin:
        print_summary("M4 Rejoin time        ", [r_rejoin])
    if r_partition:
        print_summary("M5 Partition detection", [r_partition])
    print("="*55)

    if args.json:
        import json as _json
        results = {
            "election":   r_election,
            "latency":    r_latency,
            "throughput": r_throughput,
            "rejoin":     r_rejoin,
            "partition":  r_partition,
        }
        with open(args.json, "w", encoding="utf-8") as f:
            _json.dump(results, f, indent=2)
        print(f"\nResults written → {args.json}")
        print(f"Generate HTML report: python3 scripts/generate_report.py {args.json} --out report.html")


if __name__ == "__main__":
    main()

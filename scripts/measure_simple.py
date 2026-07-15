#!/usr/bin/env python3
"""RaftLab measurement suite used by the dashboard visual report.

The suite runs against the live Docker cluster described by CLUSTER. It restores
nodes/network links after each fault-injection measurement so the dashboard is
left in a usable state.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

CLUSTER = json.loads(os.environ.get("CLUSTER", "[]"))
NODES = {n["id"]: n["url"] for n in CLUSTER}
HTTP_TIMEOUT = 2.0
LEADER_WAIT = 20.0


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["docker", *args], capture_output=True, text=True, timeout=45
    )
    output = result.stdout.strip() or result.stderr.strip()
    if check and result.returncode != 0:
        raise RuntimeError(output or f"docker {' '.join(args)} failed")
    return output


def discover_network(node_id: str) -> str:
    configured = os.environ.get("RAFT_NETWORK")
    if configured:
        return configured
    raw = docker("inspect", "--format", "{{json .NetworkSettings.Networks}}", node_id)
    networks = json.loads(raw)
    if not networks:
        raise RuntimeError(f"No Docker network found for {node_id}")
    return next(iter(networks))


def get_json(url: str, path: str, *, params: dict[str, Any] | None = None, timeout: float = HTTP_TIMEOUT) -> dict[str, Any] | None:
    try:
        response = httpx.get(f"{url}{path}", params=params, timeout=timeout)
        return response.json()
    except Exception:
        return None


def post_json(url: str, path: str, body: dict[str, Any], *, timeout: float = 8.0) -> dict[str, Any] | None:
    try:
        response = httpx.post(f"{url}{path}", json=body, timeout=timeout)
        return response.json()
    except Exception:
        return None


def statuses() -> dict[str, dict[str, Any] | None]:
    return {node_id: get_json(url, "/status") for node_id, url in NODES.items()}


def wait_for_leader(*, exclude: set[str] | None = None, timeout: float = LEADER_WAIT) -> tuple[str, dict[str, Any]]:
    excluded = exclude or set()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders: list[tuple[str, dict[str, Any]]] = []
        for node_id, status in statuses().items():
            if node_id in excluded or not status:
                continue
            if status.get("role") == "leader":
                leaders.append((node_id, status))
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.2)
    raise RuntimeError("No single leader elected before timeout")


def wait_all_reachable(timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if all(status is not None for status in statuses().values()):
            return
        time.sleep(0.25)
    raise RuntimeError("Not all nodes became reachable before timeout")


def write(node_id: str, key: str, value: str, request_id: int | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"key": key, "value": value}
    if request_id is not None:
        body.update({"client_id": "measurement-suite", "request_id": request_id})
    response = post_json(NODES[node_id], "/put", body)
    if not response or not response.get("success"):
        raise RuntimeError(f"Write through {node_id} failed: {response}")
    return response


def local_value(node_id: str, key: str) -> Any:
    response = get_json(NODES[node_id], "/local_get", params={"key": key})
    return response.get("value") if response else None


def stats(values: list[float]) -> dict[str, Any]:
    result: dict[str, Any] = {
        "samples": values,
        "n": len(values),
        "min": min(values),
        "max": max(values),
        "mean": statistics.mean(values),
        "median": statistics.median(values),
    }
    if len(values) > 1:
        result["stdev"] = statistics.stdev(values)
    return result


def measure_election(trials: int = 3) -> dict[str, Any]:
    samples: list[float] = []
    transitions: list[str] = []
    for trial in range(trials):
        old_leader, _ = wait_for_leader()
        write(old_leader, f"m1_pre_{trial}", str(trial), int(time.time_ns()))
        docker("kill", old_leader)
        started = time.perf_counter()
        new_leader, _ = wait_for_leader(exclude={old_leader})
        elapsed_ms = (time.perf_counter() - started) * 1000
        samples.append(elapsed_ms)
        transitions.append(f"{old_leader} → {new_leader}")
        docker("start", old_leader, check=False)
        wait_all_reachable()
        time.sleep(0.8)
    result = stats(samples)
    result["transitions"] = transitions
    return result


def measure_write_latency(trials: int = 10) -> dict[str, Any]:
    samples: list[float] = []
    for trial in range(trials):
        leader, _ = wait_for_leader()
        started = time.perf_counter()
        write(leader, f"m2_latency_{trial}", str(trial), int(time.time_ns()))
        samples.append((time.perf_counter() - started) * 1000)
    return stats(samples)


def measure_throughput(writes: int = 50) -> dict[str, Any]:
    leader, _ = wait_for_leader()
    started = time.perf_counter()
    for index in range(writes):
        write(leader, f"m3_tput_{index}", str(index), int(time.time_ns()))
    duration = time.perf_counter() - started
    return {
        "writes": writes,
        "duration_s": duration,
        "ops_s": writes / duration,
        "mode": "sequential",
    }


def measure_rejoin(missed_writes: int = 20) -> dict[str, Any]:
    leader, _ = wait_for_leader()
    follower = next(node_id for node_id in NODES if node_id != leader)
    docker("stop", follower)
    try:
        final_value = ""
        for index in range(missed_writes):
            leader, _ = wait_for_leader(exclude={follower})
            final_value = f"catchup_{index}_{int(time.time_ns())}"
            write(leader, "m4_rejoin_probe", final_value, int(time.time_ns()))
        started = time.perf_counter()
        docker("start", follower)
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            if local_value(follower, "m4_rejoin_probe") == final_value:
                return {
                    "node": follower,
                    "missed_writes": missed_writes,
                    "rejoin_ms": (time.perf_counter() - started) * 1000,
                }
            time.sleep(0.2)
        raise RuntimeError(f"{follower} did not catch up before timeout")
    finally:
        docker("start", follower, check=False)


def measure_partition() -> dict[str, Any]:
    old_leader, _ = wait_for_leader()
    network = discover_network(old_leader)
    docker("network", "disconnect", network, old_leader)
    try:
        started = time.perf_counter()
        new_leader, _ = wait_for_leader(exclude={old_leader})
        elapsed_ms = (time.perf_counter() - started) * 1000
        write(new_leader, "m5_partition_probe", f"ok_{int(time.time())}", int(time.time_ns()))
        return {
            "old_leader": old_leader,
            "new_leader": new_leader,
            "network": network,
            "election_ms": elapsed_ms,
        }
    finally:
        docker("network", "connect", network, old_leader, check=False)
        time.sleep(1.0)


def measure_full_restart() -> dict[str, Any]:
    leader, _ = wait_for_leader()
    value = f"restart_{int(time.time_ns())}"
    write(leader, "m6_restart_probe", value, int(time.time_ns()))
    started = time.perf_counter()
    for node_id in NODES:
        docker("restart", node_id)
    new_leader, _ = wait_for_leader(timeout=30.0)
    deadline = time.monotonic() + 25.0
    observed = None
    while time.monotonic() < deadline:
        response = get_json(NODES[new_leader], "/get", params={"key": "m6_restart_probe"}, timeout=3.0)
        if response and response.get("success"):
            observed = response.get("value")
            if observed == value:
                break
        time.sleep(0.25)
    if observed != value:
        raise RuntimeError(f"Full restart recovery failed: expected {value!r}, observed {observed!r}")
    return {
        "new_leader": new_leader,
        "recovery_ms": (time.perf_counter() - started) * 1000,
        "value_survived": True,
    }


def run_suite() -> dict[str, Any]:
    if not NODES:
        raise RuntimeError("CLUSTER environment variable is empty")
    leader, leader_status = wait_for_leader()
    cluster_size = len(NODES)
    result: dict[str, Any] = {
        "schema_version": 2,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "cluster": {
            "size": cluster_size,
            "quorum": cluster_size // 2 + 1,
            "initial_leader": leader,
            "initial_term": leader_status.get("term"),
            "persistence": "WAL + fsync",
            "read_model": "leader-based linearizable reads",
        },
        "metrics": {},
    }
    measurements = [
        ("m1_election", measure_election),
        ("m2_write_latency", measure_write_latency),
        ("m3_throughput", measure_throughput),
        ("m4_rejoin", measure_rejoin),
        ("m5_partition", measure_partition),
        ("m6_full_restart", measure_full_restart),
    ]
    for metric_id, function in measurements:
        started = time.perf_counter()
        try:
            value = function()
            result["metrics"][metric_id] = {
                "status": "pass",
                "duration_s": time.perf_counter() - started,
                **value,
            }
        except Exception as exc:
            result["metrics"][metric_id] = {
                "status": "failed",
                "duration_s": time.perf_counter() - started,
                "error": str(exc),
            }
            # Restore every container before continuing/reporting.
            for node_id in NODES:
                docker("start", node_id, check=False)
            time.sleep(1.0)
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", dest="json_path")
    args = parser.parse_args()
    result = run_suite()
    rendered = json.dumps(result, indent=2)
    print(rendered)
    if args.json_path:
        Path(args.json_path).write_text(rendered, encoding="utf-8")
    return 0 if all(m.get("status") == "pass" for m in result["metrics"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())

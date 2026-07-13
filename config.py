"""
config.py — Cluster configuration loader.

Reads NODE_ID and CLUSTER from environment variables and exposes
helper functions used by all other modules.

Environment variables
---------------------
NODE_ID : str
    Unique identifier for this node (e.g. "node1").
CLUSTER : str
    JSON array of all nodes in the cluster, including self.
    Format: [{"id": "node1", "url": "http://node1:8000"}, ...]
LOG_FILE : str, optional
    Path to the structured JSON log file. Defaults to ./raftlab.log.
"""

import json
import os
import sys
from typing import Optional


def _load() -> tuple[str, list[dict]]:
    """
    Load and validate NODE_ID and CLUSTER from environment.

    :return: Tuple of (node_id, cluster_list).
    :raises SystemExit: If either variable is missing or malformed.
    """
    node_id = os.environ.get("NODE_ID", "").strip()
    if not node_id:
        sys.exit("FATAL: NODE_ID environment variable is not set.")

    raw_cluster = os.environ.get("CLUSTER", "").strip()
    if not raw_cluster:
        sys.exit("FATAL: CLUSTER environment variable is not set.")

    try:
        cluster = json.loads(raw_cluster)
    except json.JSONDecodeError as exc:
        sys.exit(f"FATAL: CLUSTER is not valid JSON. {exc}")

    if not isinstance(cluster, list) or not cluster:
        sys.exit("FATAL: CLUSTER must be a non-empty JSON array.")

    for entry in cluster:
        if "id" not in entry or "url" not in entry:
            sys.exit(f"FATAL: Each cluster entry must have 'id' and 'url'. Got: {entry}")

    return node_id, cluster


_NODE_ID, _CLUSTER = _load()


def get_node_id() -> str:
    """
    Return the ID of this node.

    :return: Node ID string (e.g. "node1").
    """
    return _NODE_ID


def get_peers() -> list[dict]:
    """
    Return all cluster nodes except self.

    :return: List of dicts with keys 'id' and 'url'.
    """
    return [entry for entry in _CLUSTER if entry["id"] != _NODE_ID]


def get_peer_url(node_id: str) -> Optional[str]:
    """
    Return the URL for a given node ID.

    :param node_id: The node ID to look up.
    :return: URL string or None if not found.
    """
    for entry in _CLUSTER:
        if entry["id"] == node_id:
            return entry["url"]
    return None


def get_log_file() -> str:
    """
    Return the path to the structured JSON log file.

    :return: File path string. Defaults to ./raftlab.log.
    """
    return os.environ.get("LOG_FILE", "./raftlab.log").strip()

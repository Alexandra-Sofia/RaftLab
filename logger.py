"""
logger.py — Structured JSON event logger.

Writes one JSON line per event to a log file. Every line contains
a timestamp, the node ID, the event type, and any additional data
passed by the caller.

Usage
-----
    from logger import log_event

    log_event("state_transition", {"old_role": "follower", "new_role": "candidate", "term": 2})

Event types
-----------
    state_transition
    vote_granted
    vote_denied
    append_entries_sent
    append_entries_received
    append_entries_success
    append_entries_failure
    commit
    client_write
    client_redirect
"""

import json
import threading
from datetime import datetime, timezone

import config


_lock = threading.Lock()
_log_file = config.get_log_file()
_node_id = config.get_node_id()


def log_event(event_type: str, data: dict) -> None:
    """
    Write a structured JSON event line to the log file.

    The output line always contains:
    - ``timestamp``: ISO 8601 UTC timestamp
    - ``node_id``: ID of the node producing the event
    - ``event_type``: caller-supplied event type string
    - All key-value pairs from ``data``

    :param event_type: Short string identifying the event category.
    :param data: Arbitrary dict of additional fields to include.
    """
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "node_id": _node_id,
        "event_type": event_type,
        **data,
    }
    line = json.dumps(record, default=str)
    with _lock:
        with open(_log_file, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")

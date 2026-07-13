"""
client.py — Async HTTP client for Raft RPCs.

Sends the two RPC types required by the basic consensus algorithm (§5.1):
  - RequestVote  — initiated by candidates during elections (§5.2).
  - AppendEntries — initiated by leaders to replicate log entries and as
                    heartbeats (§5.3).

The paper states "Servers retry RPCs if they do not receive a response in
a timely manner, and they issue RPCs in parallel for best performance"
(§5.1). Retrying is handled by the heartbeat loop in node.py (each tick
retries any peer that did not respond). Parallelism is achieved via
asyncio.gather() in _start_election and _run_heartbeat_loop.

All network errors return None — the node state machine never sees
transport exceptions, and a non-responsive peer is simply treated as
though its vote/acknowledgement was not received.
"""

from typing import Optional

import httpx

import logger

_TIMEOUT = 0.1


async def send_request_vote(target_url: str, payload: dict) -> Optional[dict]:
    """
    Send a RequestVote RPC to one peer (§5.2, Figure 2).

    Payload fields match the RequestVote RPC spec in Figure 2:
      term, candidateId, lastLogIndex, lastLogTerm.

    :param target_url: Base URL of the target node e.g. "http://node2:8000".
    :param payload: Dict with keys term, candidate_id, last_log_index, last_log_term.
    :return: Parsed response dict (keys: term, vote_granted) or None on failure.
    """
    return await _post(
        url=f"{target_url}/request_vote",
        payload=payload,
        event_type_send="request_vote_sent",
        event_type_recv="request_vote_received",
    )


async def send_append_entries(target_url: str, payload: dict) -> Optional[dict]:
    """
    Send an AppendEntries RPC to one peer (§5.3, Figure 2).

    Used both for log replication (entries[] non-empty) and heartbeats
    (entries[] empty). The paper requires leaders to send heartbeats
    periodically to prevent election timeouts (§5.2).

    Payload fields match the AppendEntries RPC spec in Figure 2:
      term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit.

    :param target_url: Base URL of the target node e.g. "http://node2:8000".
    :param payload: Dict with keys term, leader_id, prev_log_index, prev_log_term,
                    entries, leader_commit.
    :return: Parsed response dict (keys: term, success) or None on failure.
    """
    return await _post(
        url=f"{target_url}/append_entries",
        payload=payload,
        event_type_send="append_entries_sent",
        event_type_recv="append_entries_received",
    )


async def _post(
    url: str,
    payload: dict,
    event_type_send: str,
    event_type_recv: str,
) -> Optional[dict]:
    """
    POST a JSON payload, log the call and response, return parsed JSON or None.

    Timeout is set well below the election timeout floor (100ms vs 150ms)
    so a slow peer does not block the heartbeat loop long enough to cause
    a spurious election — consistent with the timing requirement
    broadcastTime << electionTimeout (§5.6).

    :param url: Full endpoint URL.
    :param payload: Request body.
    :param event_type_send: Logger event type for the outgoing call.
    :param event_type_recv: Logger event type for the response or failure.
    :return: Parsed JSON response or None on any error.
    """
    logger.log_event(event_type_send, {"url": url, "payload": payload})
    try:
        async with httpx.AsyncClient(timeout=_TIMEOUT) as client:
            response = await client.post(url, json=payload)
            data = response.json()
            logger.log_event(event_type_recv, {"url": url, "response": data})
            return data
    except (httpx.TimeoutException, httpx.ConnectError, httpx.HTTPError) as exc:
        logger.log_event(event_type_recv, {"url": url, "error": str(exc)})
        return None

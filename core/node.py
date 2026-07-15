"""
node.py — Raft consensus state machine.

Roles
-----
    follower  — waits for heartbeats from a leader.
    candidate — solicits votes after an election timeout.
    leader    — replicates log entries and sends periodic heartbeats.

Persistence (S2): hard state and log entries are written to WAL before
every RPC response so a node can recover its state after a crash.

Recovery (S1): on startup the node replays WAL state, then receives
AppendEntries backfill from the leader for any missed entries.
"""

import asyncio
import os
import random
import time
from typing import Optional

import config
import logger
from core.log import RaftLog
from persistence.wal import WAL

ELECTION_TIMEOUT_MIN = 0.150
ELECTION_TIMEOUT_MAX = 0.300
HEARTBEAT_INTERVAL   = 0.050
LINEARIZABLE_READ_TIMEOUT = 1.0

ROLE_FOLLOWER  = "follower"
ROLE_CANDIDATE = "candidate"
ROLE_LEADER    = "leader"


class Node:
    """
    Raft consensus node (Figure 2, Ongaro & Ousterhout 2014).

    State variables mirror the paper exactly:
      Persistent : current_term, voted_for, log  (§5.1, Figure 2)
      Volatile   : commit_index, last_applied     (§5.1, Figure 2)
      Leader only: next_index, match_index        (§5.3, Figure 2)
    """

    def __init__(self) -> None:
        self._node_id = config.get_node_id()
        self._peers   = config.get_peers()
        self._wal     = self._init_wal()

        hard_state, recovered_entries = self._wal.recover()

        self.current_term: int        = hard_state["term"]
        self.voted_for: Optional[str] = hard_state["voted_for"]

        self.role: str         = ROLE_FOLLOWER
        recovered_commit = min(int(hard_state.get("commit_index", 0)), len(recovered_entries))
        self.commit_index: int = recovered_commit
        self.last_applied: int = 0
        self.votes_received: set = set()
        self.next_index: dict  = {}
        self.match_index: dict = {}
        self.leader_id: Optional[str] = None
        self.store: dict       = {}
        self.client_sessions: dict = {}

        self._leader_noop_index: Optional[int] = None
        self.log = RaftLog(wal=self._wal, recovered_entries=recovered_entries)
        self._rebuild_state_machine()

        self._election_timer_reset = asyncio.Event()
        self._lock                 = asyncio.Lock()

        if recovered_entries:
            logger.log_event("node_recovered", {
                "term": self.current_term,
                "voted_for": self.voted_for,
                "log_entries": len(recovered_entries),
            })

    def _init_wal(self) -> WAL:
        """Initialise the WAL directory relative to the configured log file."""
        log_file = config.get_log_file()
        wal_dir  = os.path.join(os.path.dirname(log_file) or ".", "wal", self._node_id)
        return WAL(wal_dir)

    # ------------------------------------------------------------------
    # State helpers
    # ------------------------------------------------------------------

    def _save_hard_state(self) -> None:
        """
        Persist current_term and voted_for before responding to any RPC.

        Required by Figure 2: updated on stable storage before responding.
        """
        self._wal.save_hard_state(self.current_term, self.voted_for, self.commit_index)

    def _reset_election_timer(self) -> None:
        self._election_timer_reset.set()

    def _random_timeout(self) -> float:
        """
        Random election timeout drawn from [150, 300] ms (§5.2, §9.3).

        Randomisation spreads timeouts across nodes so only one typically
        fires first, avoiding split votes.
        """
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _quorum(self) -> int:
        """
        Minimum number of nodes needed for a majority (§5.2, §5.3).

        For N nodes: floor(N/2) + 1.
        """
        return (len(self._peers) + 1) // 2 + 1

    def _transition_to(self, role: str) -> None:
        """Transition to a new role and emit a structured log event."""
        old_role  = self.role
        self.role = role
        if role != ROLE_LEADER:
            self._leader_noop_index = None
        logger.log_event("state_transition", {
            "old_role": old_role,
            "new_role": role,
            "term":     self.current_term,
        })

    def _step_down_to_follower(self, new_term: int) -> None:
        """
        Step down to follower on seeing a higher term (§5.1, Figure 2).

        Called whenever any RPC — request or response — carries a term
        greater than current_term. Persists new state before returning.
        """
        self.current_term = new_term
        self.voted_for    = None
        self._save_hard_state()
        self._transition_to(ROLE_FOLLOWER)

    def _is_candidate_log_current(self, candidate_last_term: int, candidate_last_index: int) -> bool:
        """
        Log up-to-date check from §5.4.1 (Election Restriction).

        A candidate's log is at least as up-to-date as ours if its last
        term is higher, or its last term equals ours and its log is at
        least as long. This enforces the Leader Completeness Property.
        """
        if candidate_last_term != self.log.last_term():
            return candidate_last_term > self.log.last_term()
        return candidate_last_index >= self.log.last_index()

    def get_status(self) -> dict:
        """Return protocol state used by diagnostics and the demo dashboard."""
        return {
            "node_id":         self._node_id,
            "role":            self.role,
            "term":            self.current_term,
            "leader_id":       self.leader_id,
            "commit_index":    self.commit_index,
            "last_applied":    self.last_applied,
            "last_log_index":  self.log.last_index(),
            "last_log_term":   self.log.last_term(),
            "voted_for":       self.voted_for,
            "quorum":          self._quorum(),
            "next_index":      dict(self.next_index) if self.role == ROLE_LEADER else {},
            "match_index":     dict(self.match_index) if self.role == ROLE_LEADER else {},
            "client_sessions": len(self.client_sessions),
            # Diagnostic snapshot for the dashboard. The copy prevents callers
            # from mutating the live state machine.
            "state_machine":   dict(self.store),
        }

    def _rebuild_state_machine(self) -> None:
        """Replay committed WAL entries after restart.

        commitIndex is persisted as an implementation extension. The KV store,
        lastApplied, and client deduplication table are reconstructed by replaying
        exactly the committed prefix of the recovered log.
        """
        for index in range(1, self.commit_index + 1):
            entry = self.log.get(index)
            self._apply_to_state_machine(entry["command"])
            self.last_applied = index
        if self.commit_index:
            logger.log_event("state_machine_rebuilt", {
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "keys": len(self.store),
            })

    # ------------------------------------------------------------------
    # Election timer
    # ------------------------------------------------------------------

    async def run_election_timer(self) -> None:
        """
        Drive the election timeout loop (§5.2, Figure 2 — Followers rules).

        Resets on every valid heartbeat or granted vote. Fires an election
        when neither occurs within the randomised timeout window.
        """
        while True:
            self._election_timer_reset.clear()
            try:
                await asyncio.wait_for(
                    self._election_timer_reset.wait(),
                    timeout=self._random_timeout(),
                )
            except asyncio.TimeoutError:
                await self._start_election()

    # ------------------------------------------------------------------
    # Leader election
    # ------------------------------------------------------------------

    async def _start_election(self) -> None:
        """
        Start a new election (§5.2, Figure 2 — Candidates rules).

        Snapshots election state under the lock, releases it while RPCs
        are in flight, then reacquires to process responses. This keeps
        the node responsive to incoming RPCs during the election.
        """
        payload, term_at_start = await self._prepare_election()
        if payload is None:
            return

        responses = await self._request_votes_from_all_peers(payload)

        async with self._lock:
            await self._process_vote_responses(responses, term_at_start)

    async def _prepare_election(self) -> tuple[Optional[dict], int]:
        """
        Transition to candidate and build the RequestVote payload.

        Returns (payload, term) on success, or (None, 0) if already leader.
        """
        async with self._lock:
            if self.role == ROLE_LEADER:
                return None, 0

            self.current_term += 1
            self._transition_to(ROLE_CANDIDATE)
            self.voted_for     = self._node_id
            self._save_hard_state()
            self.votes_received = {self._node_id}

            term = self.current_term
            logger.log_event("election_started", {"term": term})

            payload = {
                "term":           term,
                "candidate_id":   self._node_id,
                "last_log_index": self.log.last_index(),
                "last_log_term":  self.log.last_term(),
            }
            return payload, term

    async def _request_votes_from_all_peers(self, payload: dict) -> list:
        """Send RequestVote RPCs to all peers in parallel (§5.2)."""
        return await asyncio.gather(
            *[self._send_request_vote_to_peer(peer, payload) for peer in self._peers],
            return_exceptions=True,
        )

    async def _process_vote_responses(self, responses: list, term_at_start: int) -> None:
        """
        Tally vote responses and become leader on quorum (§5.2).

        Must be called while holding self._lock.
        """
        for resp in responses:
            if not isinstance(resp, dict):
                continue
            if self._response_has_higher_term(resp):
                return
            if self.role != ROLE_CANDIDATE or self.current_term != term_at_start:
                return
            if resp.get("vote_granted"):
                self.votes_received.add(resp.get("voter_id", ""))

        if (self.role == ROLE_CANDIDATE
                and self.current_term == term_at_start
                and len(self.votes_received) >= self._quorum()):
            await self._become_leader()

    def _response_has_higher_term(self, resp: dict) -> bool:
        """
        Step down if a response carries a higher term (§5.1, Figure 2).

        Returns True if we stepped down, False otherwise.
        """
        if resp.get("term", 0) > self.current_term:
            self._step_down_to_follower(resp["term"])
            return True
        return False

    async def _send_request_vote_to_peer(self, peer: dict, payload: dict) -> Optional[dict]:
        """Send a RequestVote RPC to one peer and tag the response with voter_id (§5.2)."""
        from network import client as raft_client
        resp = await raft_client.send_request_vote(peer["url"], dict(payload))
        if resp is not None:
            resp["voter_id"] = peer["id"]
        return resp

    async def _become_leader(self) -> None:
        """
        Initialise leader state and start the heartbeat loop (§5.3, §8, Figure 2).

        nextIndex is set to last_log_index + 1 for every peer.
        matchIndex is set to 0 for every peer.
        A blank no-op entry is appended so the leader can commit an entry
        from its own term, enabling safe linearizable reads (§8).
        """
        self._transition_to(ROLE_LEADER)
        self.leader_id = self._node_id

        noop_index              = self.log.append(self.current_term, {"op": "noop"})
        self._leader_noop_index = noop_index
        logger.log_event("leader_noop_appended", {"index": noop_index, "term": self.current_term})

        last = self.log.last_index()
        for peer in self._peers:
            self.next_index[peer["id"]]  = last + 1
            self.match_index[peer["id"]] = 0

        await self._advance_commit_index()

        logger.log_event("became_leader", {"term": self.current_term})
        asyncio.get_event_loop().create_task(self._run_heartbeat_loop())

    # ------------------------------------------------------------------
    # Heartbeat / AppendEntries — leader side
    # ------------------------------------------------------------------

    async def _run_heartbeat_loop(self) -> None:
        """
        Send AppendEntries to all peers every HEARTBEAT_INTERVAL (§5.2, §5.6).

        Heartbeats prevent followers from timing out and starting elections.
        The paper requires broadcastTime << electionTimeout.
        """
        while self.role == ROLE_LEADER:
            await asyncio.gather(
                *[self._send_append_entries_to_peer(peer) for peer in self._peers],
                return_exceptions=True,
            )
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    async def _send_append_entries_to_peer(self, peer: dict) -> bool:
        """
        Send AppendEntries to one peer and process the response (§5.3, Figure 2).

        Returns True when the peer acknowledged leadership in the current term.
        """
        payload, ni = await self._build_append_entries_payload(peer)
        if payload is None:
            return False

        resp = await self._send_append_entries_rpc(peer["url"], payload)
        if resp is None:
            return False

        return await self._process_append_entries_response(peer["id"], resp, ni, payload)

    async def _build_append_entries_payload(self, peer: dict) -> tuple[Optional[dict], int]:
        """
        Snapshot the AppendEntries payload for one peer under the lock.

        Returns (payload, ni) or (None, 0) if no longer leader.
        """
        async with self._lock:
            if self.role != ROLE_LEADER:
                return None, 0
            peer_id        = peer["id"]
            ni             = self.next_index.get(peer_id, self.log.last_index() + 1)
            prev_log_index = ni - 1
            prev_log_term  = self.log.term_at(prev_log_index) if prev_log_index >= 0 else 0
            payload = {
                "term":           self.current_term,
                "leader_id":      self._node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term":  prev_log_term,
                "entries":        self.log.slice(ni),
                "leader_commit":  self.commit_index,
            }
            return payload, ni

    async def _send_append_entries_rpc(self, url: str, payload: dict) -> Optional[dict]:
        """Send the AppendEntries HTTP request and return the parsed response."""
        from network import client as raft_client
        return await raft_client.send_append_entries(url, payload)

    async def _process_append_entries_response(
        self, peer_id: str, resp: dict, ni: int, payload: dict
    ) -> bool:
        """
        Update leader state based on an AppendEntries response (§5.3, Figure 2).

        On success: advance matchIndex, nextIndex, and try to commit.
        On failure: decrement nextIndex for the next retry.
        On higher term: step down to follower.
        """
        async with self._lock:
            if self._response_has_higher_term(resp):
                return False
            if self.role != ROLE_LEADER:
                return False
            if self.current_term != payload["term"]:
                return False

            if resp.get("success"):
                return self._on_append_entries_success(peer_id, ni, len(payload["entries"]))
            else:
                self._on_append_entries_failure(peer_id, ni)
                return False

    def _on_append_entries_success(self, peer_id: str, ni: int, n_entries: int) -> bool:
        """Advance matchIndex and nextIndex after a successful replication."""
        new_match = ni - 1 + n_entries
        self.match_index[peer_id] = max(self.match_index.get(peer_id, 0), new_match)
        self.next_index[peer_id]  = self.match_index[peer_id] + 1
        asyncio.get_event_loop().create_task(self._advance_commit_index_task())
        return True

    def _on_append_entries_failure(self, peer_id: str, ni: int) -> None:
        """Back off nextIndex by one on a consistency check failure (§5.3)."""
        if self.next_index.get(peer_id, 1) == ni and ni > 1:
            self.next_index[peer_id] -= 1

    async def _advance_commit_index_task(self) -> None:
        """Wrapper to call _advance_commit_index while holding the lock."""
        async with self._lock:
            await self._advance_commit_index()

    async def _advance_commit_index(self) -> None:
        """
        Advance commitIndex to the highest safely replicated index (§5.3, §5.4.2).

        Implements the final Leaders rule from Figure 2:
          If N > commitIndex, matchIndex[i] >= N for a majority, and
          log[N].term == currentTerm: set commitIndex = N.

        The term check is the §5.4.2 safety constraint: entries from
        previous terms are committed indirectly via the Log Matching
        Property, never directly by counting replicas.
        """
        for n in range(self.log.last_index(), self.commit_index, -1):
            if self._is_replicated_on_quorum(n) and self.log.term_at(n) == self.current_term:
                self.commit_index = n
                self._save_hard_state()
                logger.log_event("commit", {"index": n, "term": self.current_term})
                break

    def _is_replicated_on_quorum(self, index: int) -> bool:
        """Return True if a majority of nodes have replicated up to index."""
        count = 1 + sum(1 for mid in self.match_index.values() if mid >= index)
        return count >= self._quorum()

    # ------------------------------------------------------------------
    # Apply loop
    # ------------------------------------------------------------------

    async def run_apply_loop(self) -> None:
        """
        Apply committed entries to the state machine in order (§5.3, Figure 2).

        Implements the all-servers rule: if commitIndex > lastApplied,
        increment lastApplied and apply log[lastApplied] to the state machine.
        Combined with the State Machine Safety Property (§5.4.3) this
        guarantees all nodes execute the same commands in the same order.
        """
        while True:
            async with self._lock:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log.get(self.last_applied)
                    self._apply_to_state_machine(entry["command"])
                    logger.log_event("applied", {
                        "index":   self.last_applied,
                        "command": entry["command"],
                    })
            await asyncio.sleep(0.01)

    def _apply_to_state_machine(self, command: dict) -> dict:
        """Apply one KV command with optional exactly-once deduplication.

        Commands carrying client_id and request_id follow the paper's client
        serial-number scheme. Replayed or retried requests return the cached
        response and are not executed a second time.
        """
        client_id = command.get("client_id")
        request_id = command.get("request_id")
        if client_id is not None and request_id is not None:
            previous = self.client_sessions.get(client_id)
            if previous is not None and request_id <= previous["request_id"]:
                logger.log_event("duplicate_client_command", {
                    "client_id": client_id,
                    "request_id": request_id,
                })
                return dict(previous["response"])

        op = command.get("op")
        if op == "put":
            self.store[command["key"]] = command["value"]
            response = {"success": True, "value": command["value"]}
        elif op == "delete":
            existed = command["key"] in self.store
            self.store.pop(command["key"], None)
            response = {"success": True, "deleted": existed}
        else:
            response = {"success": True}

        if client_id is not None and request_id is not None:
            self.client_sessions[client_id] = {
                "request_id": request_id,
                "response": dict(response),
            }
        return response

    # ------------------------------------------------------------------
    # RPC handlers
    # ------------------------------------------------------------------

    async def handle_request_vote(self, payload: dict) -> dict:
        """
        Receiver implementation of RequestVote RPC (§5.2, §5.4.1, Figure 2).

        Rules (Figure 2):
          1. Reply false if term < currentTerm.
          2. Grant vote if votedFor is null or candidateId, and the
             candidate's log is at least as up-to-date as ours (§5.4.1).
        """
        async with self._lock:
            term         = payload["term"]
            candidate_id = payload["candidate_id"]

            if term > self.current_term:
                self._step_down_to_follower(term)

            if self._vote_should_be_rejected(term, candidate_id, payload):
                return {"term": self.current_term, "vote_granted": False}

            return self._grant_vote(term, candidate_id)

    def _vote_should_be_rejected(self, term: int, candidate_id: str, payload: dict) -> bool:
        """Return True if this RequestVote must be denied."""
        if term < self.current_term:
            logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "stale_term"})
            return True
        if self._already_voted_for_another(candidate_id):
            logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "already_voted"})
            return True
        if not self._is_candidate_log_current(payload["last_log_term"], payload["last_log_index"]):
            logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "log_not_up_to_date"})
            return True
        return False

    def _already_voted_for_another(self, candidate_id: str) -> bool:
        """Return True if we have already voted for a different candidate this term."""
        return self.voted_for is not None and self.voted_for != candidate_id

    def _grant_vote(self, term: int, candidate_id: str) -> dict:
        """Record the vote, persist it, reset the election timer, and return the response."""
        self.voted_for = candidate_id
        self._save_hard_state()
        self._reset_election_timer()
        logger.log_event("vote_granted", {"candidate": candidate_id, "term": term})
        return {"term": self.current_term, "vote_granted": True}

    async def handle_append_entries(self, payload: dict) -> dict:
        """
        Receiver implementation of AppendEntries RPC (§5.2, §5.3, Figure 2).

        Rules (Figure 2):
          1. Reply false if term < currentTerm.
          2. Reply false if log is inconsistent at prevLogIndex/prevLogTerm.
          3. Delete conflicting entries (same index, different term).
          4. Append new entries.
          5. Advance commitIndex.
        """
        async with self._lock:
            term = payload["term"]

            if self._append_entries_term_is_stale(term):
                return {"term": self.current_term, "success": False}

            self._accept_leader(term, payload["leader_id"])

            if not self._log_is_consistent(payload):
                return self._reject_append_entries(payload)

            self._merge_entries(payload)
            self._update_commit_index(payload["leader_commit"])

            logger.log_event("append_entries_success", {
                "leader":       payload["leader_id"],
                "term":         term,
                "num_entries":  len(payload["entries"]),
                "commit_index": self.commit_index,
            })
            return {"term": self.current_term, "success": True}

    def _append_entries_term_is_stale(self, term: int) -> bool:
        """Return True if the AppendEntries sender's term is behind ours (Rule 1)."""
        return term < self.current_term

    def _accept_leader(self, term: int, leader_id: str) -> None:
        """Accept a valid leader: reset timer, update term if needed, record leader (§5.2)."""
        self._reset_election_timer()
        if term > self.current_term:
            self._step_down_to_follower(term)
        if self.role != ROLE_FOLLOWER:
            self._transition_to(ROLE_FOLLOWER)
        self.leader_id = leader_id

    def _log_is_consistent(self, payload: dict) -> bool:
        """AppendEntries consistency check — Rule 2 (§5.3)."""
        return self.log.is_consistent(payload["prev_log_index"], payload["prev_log_term"])

    def _reject_append_entries(self, payload: dict) -> dict:
        """Log and return a consistency-check failure response (Rule 2)."""
        logger.log_event("append_entries_failure", {
            "leader":          payload["leader_id"],
            "prev_log_index":  payload["prev_log_index"],
            "prev_log_term":   payload["prev_log_term"],
        })
        return {"term": self.current_term, "success": False}

    def _merge_entries(self, payload: dict) -> None:
        """Apply Rules 3 and 4: truncate conflicts then append new entries (§5.3)."""
        for i, entry in enumerate(payload["entries"]):
            pos = payload["prev_log_index"] + 1 + i
            if pos <= self.log.last_index():
                if self.log.term_at(pos) != entry["term"]:
                    self.log.truncate(pos)
                    self.log.append(entry["term"], entry["command"])
            else:
                self.log.append(entry["term"], entry["command"])

    def _update_commit_index(self, leader_commit: int) -> None:
        """Advance commitIndex to match the leader's if it is ahead (Rule 5)."""
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self.log.last_index())
            self._save_hard_state()

    # ------------------------------------------------------------------
    # Client handlers
    # ------------------------------------------------------------------

    async def handle_client_write(self, command: dict) -> dict:
        """
        Process a client write (§5.3, §8).

        Leaders append to the log and wait for the entry to be applied.
        Non-leaders redirect to the known leader.
        """
        async with self._lock:
            if self.role != ROLE_LEADER:
                logger.log_event("client_redirect", {"leader_id": self.leader_id})
                return {"success": False, "leader_id": self.leader_id}

            client_id = command.get("client_id")
            request_id = command.get("request_id")
            if client_id is not None and request_id is not None:
                previous = self.client_sessions.get(client_id)
                if previous is not None and request_id <= previous["request_id"]:
                    return {**previous["response"], "deduplicated": True}

            index = self.log.append(self.current_term, command)
            logger.log_event("client_write", {"index": index, "command": command})
            await self._advance_commit_index()

        return await self._wait_for_apply(index, command)

    async def _wait_for_apply(self, index: int, command: Optional[dict] = None) -> dict:
        """Block until the log entry at index is applied or leadership is lost."""
        while True:
            async with self._lock:
                if self.last_applied >= index:
                    if command is not None:
                        client_id = command.get("client_id")
                        request_id = command.get("request_id")
                        session = self.client_sessions.get(client_id) if client_id is not None else None
                        if session is not None and request_id is not None and session["request_id"] >= request_id:
                            return dict(session["response"])
                    return {"success": True}
                if self.role != ROLE_LEADER:
                    return {"success": False, "leader_id": self.leader_id}
            await asyncio.sleep(0.01)

    async def handle_client_read(self, key: str) -> dict:
        """
        Serve a linearizable read (§8).

        Followers redirect to the leader. Leaders run the read barrier:
        wait for the current-term no-op to commit, confirm quorum, wait
        for apply, then read from the local store.
        """
        read_index = await self._linearizable_read_barrier()
        if read_index is None:
            async with self._lock:
                return {"success": False, "leader_id": self.leader_id, "value": None}

        async with self._lock:
            if self.role != ROLE_LEADER:
                return {"success": False, "leader_id": self.leader_id, "value": None}
            value = self.store.get(key)
            logger.log_event("linearizable_read", {"key": key, "read_index": read_index})
            return {"success": True, "leader_id": self.leader_id, "value": value}

    def handle_local_read(self, key: str) -> dict:
        """
        Diagnostic read from local state — not linearizable (§8).

        Used only by tests and demos to inspect follower catch-up state
        without weakening /get semantics.
        """
        return {"value": self.store.get(key)}

    # ------------------------------------------------------------------
    # Linearizable read barrier (§8)
    # ------------------------------------------------------------------

    async def _linearizable_read_barrier(self) -> Optional[int]:
        """
        Return a safe read index, or None if a linearizable read is unsafe (§8).

        Two precautions from the paper:
          1. Wait until the leader's current-term no-op is committed, so the
             leader knows which earlier entries are safe to apply.
          2. Confirm leadership with an AppendEntries quorum, so a deposed
             leader does not serve stale data.
        """
        deadline = time.monotonic() + LINEARIZABLE_READ_TIMEOUT

        read_index = await self._wait_for_noop_commit(deadline)
        if read_index is None:
            return None

        return await self._wait_for_apply_index(read_index, deadline)

    async def _wait_for_noop_commit(self, deadline: float) -> Optional[int]:
        """
        Wait until the current-term no-op is committed and quorum is confirmed (§8).

        Returns the safe read index, or None on timeout or loss of leadership.
        """
        while True:
            async with self._lock:
                if self.role != ROLE_LEADER:
                    return None
                noop_index = self._leader_noop_index
                if noop_index is None:
                    logger.log_event("linearizable_read_rejected", {"reason": "leader_noop_missing"})
                    return None

            quorum_confirmed = await self._confirm_current_leadership()

            async with self._lock:
                if self.role != ROLE_LEADER:
                    return None
                if quorum_confirmed and self.commit_index >= noop_index:
                    return self.commit_index

            if time.monotonic() >= deadline:
                logger.log_event("linearizable_read_rejected", {"reason": "read_barrier_timeout"})
                return None
            await asyncio.sleep(0.01)

    async def _wait_for_apply_index(self, read_index: int, deadline: float) -> Optional[int]:
        """
        Wait until the state machine has applied up to read_index (§8).

        Returns read_index when applied, or None on timeout or loss of leadership.
        """
        while True:
            async with self._lock:
                if self.role != ROLE_LEADER:
                    return None
                if self.last_applied >= read_index:
                    return read_index
            if time.monotonic() >= deadline:
                logger.log_event("linearizable_read_rejected", {"reason": "apply_timeout", "read_index": read_index})
                return None
            await asyncio.sleep(0.01)

    async def _confirm_current_leadership(self) -> bool:
        """
        Confirm this node is still leader by reaching a quorum (§8).

        Sends AppendEntries in parallel and counts acknowledgements.
        Steps down if any response carries a higher term.
        """
        async with self._lock:
            if self.role != ROLE_LEADER:
                return False
            term_at_start = self.current_term

        responses = await asyncio.gather(
            *[self._send_append_entries_to_peer(peer) for peer in self._peers],
            return_exceptions=True,
        )

        successes = 1 + sum(1 for r in responses if r is True)
        async with self._lock:
            return (
                self.role == ROLE_LEADER
                and self.current_term == term_at_start
                and successes >= self._quorum()
            )

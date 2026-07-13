"""
node.py — Raft consensus state machine.

Roles
-----
    follower  — default role; waits for heartbeats from a leader.
    candidate — triggered by election timeout; solicits votes.
    leader    — replicates log entries; sends periodic heartbeats.

S2 (WAL): hard state (term, voted_for) and log entries are persisted
          to disk via wal.WAL so a node can recover after a crash.

S1 (rejoin): on startup Node.recover() replays WAL state, then the
             normal AppendEntries backfill catches the node up with
             any entries committed while it was down.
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

        # S2: set up WAL in the same directory as the log file, under wal/<node_id>/
        log_file = config.get_log_file()
        wal_dir  = os.path.join(os.path.dirname(log_file) or ".", "wal", self._node_id)
        self._wal = WAL(wal_dir)

        # S1/S2: recover durable state before initialising anything else.
        hard_state, recovered_entries = self._wal.recover()

        # Persistent state — must survive crashes (Figure 2, "Persistent state on all servers").
        self.current_term: int           = hard_state["term"]
        self.voted_for: Optional[str]    = hard_state["voted_for"]

        # Volatile state (Figure 2, "Volatile state on all servers").
        self.role: str                   = ROLE_FOLLOWER
        self.commit_index: int           = 0
        self.last_applied: int           = 0
        self.votes_received: set         = set()

        # Volatile leader state — reinitialised after every election (Figure 2).
        self.next_index: dict            = {}
        self.match_index: dict           = {}

        self.leader_id: Optional[str]    = None
        self.store: dict                 = {}

        # Index of the blank entry appended when this node became leader.
        # A leader must commit an entry from its own term before serving
        # linearizable reads (§8). None means this node is not currently a
        # normal leader created through _become_leader().
        self._leader_noop_index: Optional[int] = None

        # Log — pass WAL and any recovered entries.
        self.log = RaftLog(wal=self._wal, recovered_entries=recovered_entries)

        self._election_timer_reset = asyncio.Event()
        self._lock                 = asyncio.Lock()

        if recovered_entries:
            logger.log_event("node_recovered", {
                "term": self.current_term,
                "voted_for": self.voted_for,
                "log_entries": len(recovered_entries),
            })

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _save_hard_state(self) -> None:
        """
        Persist current_term and voted_for before responding to any RPC.

        The paper requires persistent state to be written to stable storage
        before responding (Figure 2, "Updated on stable storage before
        responding to RPCs"). S2 implements this via WAL.
        """
        self._wal.save_hard_state(self.current_term, self.voted_for)

    def _reset_election_timer(self) -> None:
        self._election_timer_reset.set()

    def _random_timeout(self) -> float:
        """
        Return a random election timeout in [150, 300] ms.

        Randomisation is the mechanism Raft uses to avoid split votes:
        servers time out at different times so only one typically starts
        an election (§5.2, §9.3).
        """
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _transition_to(self, role: str) -> None:
        old_role   = self.role
        self.role  = role
        if role != ROLE_LEADER:
            self._leader_noop_index = None
        logger.log_event("state_transition", {
            "old_role": old_role,
            "new_role": role,
            "term": self.current_term,
        })

    def _quorum(self) -> int:
        """
        Minimum votes needed to win an election or commit an entry.

        Raft requires a majority of the full cluster (§5.2, §5.3).
        For N servers: floor(N/2) + 1.
        """
        total = len(self._peers) + 1
        return total // 2 + 1

    def get_status(self) -> dict:
        return {
            "role":         self.role,
            "term":         self.current_term,
            "leader_id":    self.leader_id,
            "commit_index": self.commit_index,
        }

    # ------------------------------------------------------------------
    # Election timer (runs forever as asyncio task)
    # ------------------------------------------------------------------

    async def run_election_timer(self) -> None:
        """
        Drive the election timeout loop (§5.2, "Followers" rules, Figure 2).

        A follower that receives no AppendEntries or grants no vote within
        the election timeout converts to candidate and starts an election.
        Resets on every valid heartbeat or granted vote.
        """
        while True:
            timeout = self._random_timeout()
            self._election_timer_reset.clear()
            try:
                await asyncio.wait_for(self._election_timer_reset.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                # Do not hold the Raft lock while election RPCs are in flight.
                # _start_election snapshots the term/log state under the lock,
                # releases it for network I/O, then reacquires it to process
                # responses. This keeps AppendEntries/RequestVote handlers
                # responsive while a candidate waits for votes.
                await self._start_election()

    # ------------------------------------------------------------------
    # Leader election
    # ------------------------------------------------------------------

    async def _start_election(self) -> None:
        """
        Start a new election (§5.2, "Candidates" rules, Figure 2).

        Network RequestVote RPCs are sent outside the main Raft lock. The
        method first snapshots the term and log metadata while holding the
        lock, releases the lock while waiting for peer responses, and then
        reacquires it to process those responses only if the node is still a
        candidate in the same term.
        """
        async with self._lock:
            if self.role == ROLE_LEADER:
                return

            self.current_term += 1
            self._transition_to(ROLE_CANDIDATE)
            self.voted_for = self._node_id
            self._save_hard_state()           # persist before sending RPCs (Figure 2)
            self.votes_received = {self._node_id}

            term_at_start = self.current_term
            request_payload = {
                "term":           term_at_start,
                "candidate_id":   self._node_id,
                "last_log_index": self.log.last_index(),
                "last_log_term":  self.log.last_term(),
            }

            logger.log_event("election_started", {"term": term_at_start})

        responses = await asyncio.gather(
            *[self._send_request_vote_to_peer(peer, request_payload) for peer in self._peers],
            return_exceptions=True,
        )

        async with self._lock:
            for resp in responses:
                if not isinstance(resp, dict):
                    continue

                # "If RPC response contains term T > currentTerm: convert to follower" (Figure 2).
                if resp.get("term", 0) > self.current_term:
                    self.current_term = resp["term"]
                    self.voted_for    = None
                    self._save_hard_state()
                    self._transition_to(ROLE_FOLLOWER)
                    return

                # Ignore stale vote responses if this node moved on while
                # the RPCs were in flight.
                if self.role != ROLE_CANDIDATE or self.current_term != term_at_start:
                    return

                if resp.get("vote_granted"):
                    self.votes_received.add(resp.get("voter_id", ""))

            if (self.role == ROLE_CANDIDATE
                    and self.current_term == term_at_start
                    and len(self.votes_received) >= self._quorum()):
                await self._become_leader()

    async def _send_request_vote_to_peer(self, peer: dict, payload: dict) -> Optional[dict]:
        """
        Send a RequestVote RPC to one peer (§5.2).

        Payload fields match the RPC specification in Figure 2:
        term, candidateId, lastLogIndex, lastLogTerm. The payload is a
        snapshot of candidate state taken at the start of the election.
        """
        from network import client as raft_client
        resp = await raft_client.send_request_vote(peer["url"], dict(payload))
        if resp is not None:
            resp["voter_id"] = peer["id"]
        return resp

    async def _become_leader(self) -> None:
        """
        Initialise leader state after winning an election (§5.3, Figure 2).

        nextIndex  — initialised to last_log_index + 1 for every peer.
        matchIndex — initialised to 0 for every peer.
        Both are reinitialized after every election (Figure 2,
        "Volatile state on leaders").

        The leader also appends a blank no-op entry in its own term. This is
        the standard Raft step that lets a new leader commit an entry from
        its current term and thereby learn which earlier entries are safe to
        apply before serving stronger read semantics (§8).
        """
        self._transition_to(ROLE_LEADER)
        self.leader_id = self._node_id

        noop_index = self.log.append(self.current_term, {"op": "noop"})
        self._leader_noop_index = noop_index
        logger.log_event("leader_noop_appended", {"index": noop_index, "term": self.current_term})

        last = self.log.last_index()
        for peer in self._peers:
            self.next_index[peer["id"]]  = last + 1
            self.match_index[peer["id"]] = 0

        # In a single-node cluster, the leader itself is already a quorum.
        # In larger clusters this usually does nothing until followers ack.
        await self._advance_commit_index()

        logger.log_event("became_leader", {"term": self.current_term})
        asyncio.get_event_loop().create_task(self._run_heartbeat_loop())

    # ------------------------------------------------------------------
    # Heartbeat / AppendEntries (leader side)
    # ------------------------------------------------------------------

    async def _run_heartbeat_loop(self) -> None:
        """
        Send AppendEntries to all peers every HEARTBEAT_INTERVAL seconds (§5.2).

        Empty AppendEntries (heartbeats) prevent followers from timing out
        and starting elections. The paper requires heartbeats at a rate much
        less than the election timeout: broadcastTime << electionTimeout (§5.6).
        """
        while self.role == ROLE_LEADER:
            await asyncio.gather(
                *[self._send_append_entries_to_peer(peer) for peer in self._peers],
                return_exceptions=True,
            )
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    async def _send_append_entries_to_peer(self, peer: dict) -> bool:
        """
        Send an AppendEntries RPC to one peer and process the response (§5.3).

        Implements the "Leaders" rules from Figure 2:
          - Send entries starting at nextIndex[peer].
          - On success: advance matchIndex and nextIndex, then try to
            advance commitIndex.
          - On failure (log inconsistency): decrement nextIndex and retry
            on the next heartbeat tick.
          - On higher term in response: revert to follower (§5.1).

        Payload fields match the RPC spec in Figure 2:
        term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit.

        :return: True only when this peer acknowledged the current leader
                 state in the current term; False otherwise.
        """
        from network import client as raft_client

        async with self._lock:
            if self.role != ROLE_LEADER:
                return False
            peer_id        = peer["id"]
            ni             = self.next_index.get(peer_id, self.log.last_index() + 1)
            prev_log_index = ni - 1
            prev_log_term  = self.log.term_at(prev_log_index) if prev_log_index >= 0 else 0
            entries        = self.log.slice(ni)
            term_at_send   = self.current_term
            payload = {
                "term":           term_at_send,
                "leader_id":      self._node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term":  prev_log_term,
                "entries":        entries,
                "leader_commit":  self.commit_index,
            }

        resp = await raft_client.send_append_entries(peer["url"], payload)
        if resp is None:
            return False

        async with self._lock:
            if resp.get("term", 0) > self.current_term:
                self.current_term = resp["term"]
                self.voted_for    = None
                self._save_hard_state()
                self._transition_to(ROLE_FOLLOWER)
                return False
            if self.role != ROLE_LEADER:
                return False

            # Ignore delayed responses that belong to an older leadership
            # attempt. A response with a higher term was handled above; any
            # other response from a previous term must not update nextIndex,
            # matchIndex, or commitIndex for the current leader state.
            if self.current_term != term_at_send:
                return False

            if resp.get("success"):
                new_match = prev_log_index + len(entries)
                self.match_index[peer_id] = max(self.match_index.get(peer_id, 0), new_match)
                self.next_index[peer_id]  = self.match_index[peer_id] + 1
                await self._advance_commit_index()
                return True
            else:
                # Consistency check failed — decrement nextIndex and retry (§5.3).
                # Only apply the rejection if it still refers to the current
                # nextIndex for this peer; otherwise it is an older failure and
                # the peer may already have caught up.
                if self.next_index.get(peer_id, 1) == ni and self.next_index.get(peer_id, 1) > 1:
                    self.next_index[peer_id] -= 1
                return False

    async def _advance_commit_index(self) -> None:
        """
        Advance commitIndex to the highest index safely committed (§5.3, §5.4.2).

        Implements the final "Leaders" rule from Figure 2:
          "If there exists an N such that N > commitIndex, a majority of
           matchIndex[i] >= N, and log[N].term == currentTerm: set
           commitIndex = N."

        The term check (log[N].term == currentTerm) is the key safety
        constraint from §5.4.2: a leader must not commit entries from
        previous terms by counting replicas. Only current-term entries are
        committed directly; older entries are committed indirectly via the
        Log Matching Property once a current-term entry is committed.
        """
        last = self.log.last_index()
        for n in range(last, self.commit_index, -1):
            replicated = 1 + sum(1 for mid in self.match_index.values() if mid >= n)
            if replicated >= self._quorum() and self.log.term_at(n) == self.current_term:
                self.commit_index = n
                logger.log_event("commit", {"index": n, "term": self.current_term})
                break

    # ------------------------------------------------------------------
    # Apply loop (runs forever as asyncio task)
    # ------------------------------------------------------------------

    async def run_apply_loop(self) -> None:
        """
        Apply committed entries to the state machine in order (§5.3, Figure 2).

        Implements the rule common to all servers:
          "If commitIndex > lastApplied: increment lastApplied, apply
           log[lastApplied] to state machine."

        Applied in log-index order, which combined with the State Machine
        Safety Property (§5.4.3) guarantees all nodes execute the same
        commands in the same order.
        """
        while True:
            async with self._lock:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log.get(self.last_applied)
                    self._apply_command(entry["command"])
                    logger.log_event("applied", {
                        "index":   self.last_applied,
                        "command": entry["command"],
                    })
            await asyncio.sleep(0.01)

    def _apply_command(self, command: dict) -> None:
        """Apply a single KV command to the in-memory state machine."""
        op = command.get("op")
        if op == "put":
            self.store[command["key"]] = command["value"]
        elif op == "delete":
            self.store.pop(command["key"], None)

    # ------------------------------------------------------------------
    # RPC handlers
    # ------------------------------------------------------------------

    async def handle_request_vote(self, payload: dict) -> dict:
        """
        Receiver implementation of RequestVote RPC (§5.2, §5.4.1, Figure 2).

        Rules (from Figure 2):
          1. Reply false if term < currentTerm (§5.1).
          2. If votedFor is null or candidateId, AND candidate's log is at
             least as up-to-date as receiver's log, grant vote (§5.2, §5.4).

        The log up-to-date check (§5.4.1) compares last log term first,
        then log length — this is the Election Restriction that enforces
        the Leader Completeness Property (Figure 3).
        """
        async with self._lock:
            term         = payload["term"]
            candidate_id = payload["candidate_id"]

            # "If RPC request contains term T > currentTerm: update term,
            #  convert to follower" (Figure 2, all-servers rule).
            if term > self.current_term:
                self.current_term = term
                self.voted_for    = None
                self._save_hard_state()
                self._transition_to(ROLE_FOLLOWER)

            # Rule 1: reject stale term.
            if term < self.current_term:
                logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "stale_term"})
                return {"term": self.current_term, "vote_granted": False}

            # Rule 2a: already voted for a different candidate this term.
            already_voted = self.voted_for is not None and self.voted_for != candidate_id
            if already_voted:
                logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "already_voted"})
                return {"term": self.current_term, "vote_granted": False}

            # Rule 2b: log up-to-date check (§5.4.1).
            # Candidate is up-to-date if its last term is higher, or same
            # term with equal or longer log.
            log_ok = (
                payload["last_log_term"] > self.log.last_term()
                or (payload["last_log_term"] == self.log.last_term()
                    and payload["last_log_index"] >= self.log.last_index())
            )
            if not log_ok:
                logger.log_event("vote_denied", {"candidate": candidate_id, "term": term, "reason": "log_not_up_to_date"})
                return {"term": self.current_term, "vote_granted": False}

            self.voted_for = candidate_id
            self._save_hard_state()       # persist vote before responding (Figure 2)
            self._reset_election_timer()
            logger.log_event("vote_granted", {"candidate": candidate_id, "term": term})
            return {"term": self.current_term, "vote_granted": True}

    async def handle_append_entries(self, payload: dict) -> dict:
        """
        Receiver implementation of AppendEntries RPC (§5.2, §5.3, Figure 2).

        Rules (from Figure 2):
          1. Reply false if term < currentTerm (§5.1).
          2. Reply false if log doesn't contain entry at prevLogIndex
             with term == prevLogTerm (§5.3).
          3. If existing entry conflicts with new one (same index, different
             term): delete it and all that follow (§5.3).
          4. Append any new entries not already in the log.
          5. If leaderCommit > commitIndex: set commitIndex =
             min(leaderCommit, index of last new entry).

        Steps 3–4 implement log repair: the leader drives nextIndex back
        until prevLogIndex matches, then forwards the follower's log to
        match its own (§5.3). This convergence ensures the Log Matching
        Property (Figure 3).
        """
        async with self._lock:
            term           = payload["term"]
            leader_id      = payload["leader_id"]
            prev_log_index = payload["prev_log_index"]
            prev_log_term  = payload["prev_log_term"]
            entries        = payload["entries"]
            leader_commit  = payload["leader_commit"]

            # Rule 1.
            if term < self.current_term:
                return {"term": self.current_term, "success": False}

            # Valid AppendEntries from current leader — reset election timer (§5.2).
            self._reset_election_timer()
            if term > self.current_term:
                self.current_term = term
                self.voted_for    = None
                self._save_hard_state()
            if self.role != ROLE_FOLLOWER:
                self._transition_to(ROLE_FOLLOWER)

            self.leader_id = leader_id

            # Rule 2.
            if not self.log.is_consistent(prev_log_index, prev_log_term):
                logger.log_event("append_entries_failure", {
                    "leader": leader_id,
                    "prev_log_index": prev_log_index,
                    "prev_log_term": prev_log_term,
                })
                return {"term": self.current_term, "success": False}

            # Rules 3 & 4: merge entries.
            for i, entry in enumerate(entries):
                pos = prev_log_index + 1 + i
                if pos <= self.log.last_index():
                    if self.log.term_at(pos) != entry["term"]:
                        self.log.truncate(pos)
                        self.log.append(entry["term"], entry["command"])
                else:
                    self.log.append(entry["term"], entry["command"])

            # Rule 5.
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, self.log.last_index())

            logger.log_event("append_entries_success", {
                "leader":       leader_id,
                "term":         term,
                "num_entries":  len(entries),
                "commit_index": self.commit_index,
            })
            return {"term": self.current_term, "success": True}

    async def handle_client_write(self, command: dict) -> dict:
        """
        Process a client write request (§5.3, §8).

        If leader: append to log and block until the entry has been both
        committed and applied to the local state machine. Returning after
        apply matches the paper's client semantics: the leader responds after
        executing the committed command. If not leader: redirect to current
        leader so the client can retry (§8, "Clients send requests to the leader").
        """
        async with self._lock:
            if self.role != ROLE_LEADER:
                logger.log_event("client_redirect", {"leader_id": self.leader_id})
                return {"success": False, "leader_id": self.leader_id}
            index = self.log.append(self.current_term, command)
            logger.log_event("client_write", {"index": index, "command": command})
            await self._advance_commit_index()

        while True:
            async with self._lock:
                if self.last_applied >= index:
                    return {"success": True}
                if self.role != ROLE_LEADER:
                    return {"success": False, "leader_id": self.leader_id}
            await asyncio.sleep(0.01)

    async def _confirm_current_leadership(self) -> bool:
        """
        Confirm that this node is still leader by contacting a quorum (§8).

        This is the heartbeat/read-index side of linearizable reads. The
        leader sends AppendEntries in parallel, counts only successful
        responses for the same term, and steps down if any response carries
        a higher term. A successful quorum means no newer leader was known
        to a majority at the time of the check.
        """
        async with self._lock:
            if self.role != ROLE_LEADER:
                return False
            term_at_start = self.current_term

        responses = await asyncio.gather(
            *[self._send_append_entries_to_peer(peer) for peer in self._peers],
            return_exceptions=True,
        )

        successes = 1 + sum(1 for resp in responses if resp is True)
        async with self._lock:
            return (
                self.role == ROLE_LEADER
                and self.current_term == term_at_start
                and successes >= self._quorum()
            )

    async def _linearizable_read_barrier(self) -> Optional[int]:
        """
        Return a safe read index, or None if a linearizable read is unsafe.

        Raft §8 requires two precautions before serving a read without
        appending the read itself to the log:
          1. The leader must know which entries are committed. This
             implementation waits until the leader's current-term no-op is
             committed.
          2. The leader must check it has not been deposed. This
             implementation confirms leadership with an AppendEntries quorum.

        The returned read index is then applied locally before the read is
        served, so the returned value includes all operations committed before
        the leadership check.
        """
        deadline = time.monotonic() + LINEARIZABLE_READ_TIMEOUT

        while True:
            async with self._lock:
                if self.role != ROLE_LEADER:
                    return None
                noop_index = self._leader_noop_index
                if noop_index is None:
                    logger.log_event("linearizable_read_rejected", {"reason": "leader_noop_missing"})
                    return None

            quorum_ok = await self._confirm_current_leadership()

            async with self._lock:
                if self.role != ROLE_LEADER:
                    return None
                if quorum_ok and self.commit_index >= noop_index:
                    read_index = self.commit_index
                    break

            if time.monotonic() >= deadline:
                logger.log_event("linearizable_read_rejected", {"reason": "read_barrier_timeout"})
                return None
            await asyncio.sleep(0.01)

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

    async def handle_client_read(self, key: str) -> dict:
        """
        Serve a linearizable client read (§8).

        Followers do not serve reads; they redirect to the known leader. A
        leader first performs a read barrier: commit its current-term no-op,
        confirm it still has quorum leadership, and wait until its local state
        machine has applied through the safe read index. Only then does it
        read from the local KV store.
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
        Diagnostic local read used by tests/demos to inspect follower state.

        This endpoint is intentionally not linearizable. It exists only for
        observing catch-up/rejoin behaviour without weakening /get semantics.
        """
        return {"value": self.store.get(key)}

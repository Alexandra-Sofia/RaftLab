"""
wal.py — Write-Ahead Log for durable Raft state (S2).

Implements the paper's requirement that persistent state be written to
stable storage *before* responding to any RPC (Figure 2, "Persistent
state on all servers: Updated on stable storage before responding to RPCs").

The two pieces of persistent state from Figure 2 are stored separately:

1. Hard state  — current_term and voted_for.
   File: <wal_dir>/hard_state.json
   Written atomically on every term increment, vote grant, or step-down.

2. Log entries — one JSON line per entry, append-only.
   File: <wal_dir>/raft_log.jsonl
   Appended on every RaftLog.append(); truncated on RaftLog.truncate().

Recovery
--------
    wal = WAL("/logs/wal")
    hard_state, entries = wal.recover()
    # hard_state: {"term": int, "voted_for": str | None}
    # entries:    list of {"index": int, "term": int, "command": dict}

Usage
-----
    wal.save_hard_state(term=3, voted_for="node2")
    wal.append_entry({"index": 4, "term": 3, "command": {...}})
    wal.truncate_from(4)   # removes entries with index >= 4
"""

import json
import os
import threading


class WAL:
    """
    Durable write-ahead log backed by two files on disk.

    Fulfils the paper's durability requirement: persistent state
    (currentTerm, votedFor, log[]) must survive crashes and be
    recoverable on restart (Figure 2, §5.5).
    """

    HARD_STATE_FILE = "hard_state.json"
    LOG_FILE        = "raft_log.jsonl"

    def __init__(self, wal_dir: str) -> None:
        """
        Initialise the WAL, creating wal_dir if it does not exist.

        :param wal_dir: Directory where WAL files are stored.
        """
        self._dir  = wal_dir
        self._lock = threading.Lock()
        os.makedirs(wal_dir, exist_ok=True)

    # ------------------------------------------------------------------
    # Paths
    # ------------------------------------------------------------------


    def _fsync_dir(self) -> None:
        """
        Best-effort fsync of the WAL directory.

        Atomic rename protects against torn files, but on POSIX systems the
        directory entry created by os.replace() is only durable after the
        parent directory is fsynced. Some platforms/filesystems do not allow
        directory fsync, so unsupported cases are ignored.
        """
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        try:
            fd = os.open(self._dir, flags)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _hard_state_path(self) -> str:
        return os.path.join(self._dir, self.HARD_STATE_FILE)

    def _log_path(self) -> str:
        return os.path.join(self._dir, self.LOG_FILE)

    # ------------------------------------------------------------------
    # Hard state
    # ------------------------------------------------------------------

    def save_hard_state(self, term: int, voted_for, commit_index: int = 0) -> None:
        """
        Atomically persist current_term, voted_for, and the latest known commit index.

        currentTerm and votedFor are required persistent Raft state. commitIndex is
        persisted as an implementation extension so the state machine can be
        rebuilt safely after a full-cluster restart.
        Must be called before responding to any RPC that changes them —
        specifically: on every term increment (§5.1), every vote grant
        (§5.2), and every step-down triggered by a higher term (§5.1).

        Uses write-then-rename so a crash mid-write never leaves a
        partial file — the rename is atomic on POSIX systems. The temp
        file is fsynced before the rename, and the parent directory is
        fsynced after the rename where the platform supports it.

        :param term: Current Raft term.
        :param voted_for: Node ID voted for this term, or None.
        :param commit_index: Highest log index known to be committed.
        """
        tmp  = self._hard_state_path() + ".tmp"
        data = json.dumps({"term": term, "voted_for": voted_for, "commit_index": commit_index})
        with self._lock:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._hard_state_path())
            self._fsync_dir()

    def _load_hard_state(self) -> dict:
        path = self._hard_state_path()
        if not os.path.exists(path):
            return {"term": 0, "voted_for": None, "commit_index": 0}
        with open(path, encoding="utf-8") as f:
            state = json.load(f)
            state.setdefault("commit_index", 0)
            return state

    # ------------------------------------------------------------------
    # Log entries
    # ------------------------------------------------------------------

    def append_entry(self, entry: dict) -> None:
        """
        Durably append one log entry (Figure 2, log[] persistent state).

        Called by RaftLog.append() before returning the new index.
        fsync() ensures the entry survives a crash before the RPC
        response is sent — required by the paper (Figure 2 note).

        :param entry: Dict with keys index, term, command.
        """
        line = json.dumps(entry, default=str)
        path = self._log_path()
        with self._lock:
            created = not os.path.exists(path)
            with open(path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())
            if created:
                self._fsync_dir()

    def truncate_from(self, from_index: int) -> None:
        """
        Remove all entries with index >= from_index (§5.3, Figure 2 rule 3).

        Called by RaftLog.truncate() when a follower detects a conflicting
        entry during log repair — same index, different term means the
        follower must delete that entry and everything after it before
        accepting the leader's version. Rewrites the log file to keep
        only entries with index < from_index.

        :param from_index: First index to discard.
        """
        path = self._log_path()
        if not os.path.exists(path):
            return

        kept = []
        with self._lock:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entry = json.loads(line)
                        if entry.get("index", 0) < from_index:
                            kept.append(line)
                    except json.JSONDecodeError:
                        continue

            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                for line in kept:
                    f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            self._fsync_dir()

    def _load_entries(self) -> list:
        path = self._log_path()
        if not os.path.exists(path):
            return []
        entries = []
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        entries.sort(key=lambda e: e.get("index", 0))
        return entries

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------

    def recover(self) -> tuple[dict, list]:
        """
        Read all persisted state from disk on node restart (§5.5, S1/S2).

        The paper notes that servers "may later recover from state on
        stable storage and rejoin the cluster" (§2). This method provides
        that recovery: the returned hard_state is loaded directly into
        Node.current_term and Node.voted_for; the returned entries are
        passed to RaftLog as recovered_entries so the in-memory log is
        fully restored before the node processes any RPCs.

        :return: Tuple of (hard_state_dict, list_of_entries).
                 hard_state_dict keys: 'term' (int), 'voted_for' (str|None).
                 list_of_entries sorted by index.
        """
        hard_state = self._load_hard_state()
        entries    = self._load_entries()
        return hard_state, entries

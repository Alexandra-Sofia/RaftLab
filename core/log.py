"""
log.py — Replicated Raft log with optional WAL persistence (S2).

Stores log entries as a 1-based list. Index 0 is a sentinel entry
with term 0 that simplifies boundary conditions in the consistency
check and term lookups.

The paper requires (Figure 2, "Persistent state on all servers"):
    log[] — log entries; each entry contains a command for the state
            machine and the term when the entry was received by the
            leader. First index is 1.

Entry format
------------
    {"index": int, "term": int, "command": dict}
"""


class RaftLog:
    """
    Append-only replicated log with 1-based indexing (§5.3, Figure 2).

    Entries are never overwritten by the leader (Leader Append-Only
    Property, Figure 3). Followers may have conflicting entries truncated
    via truncate() during log repair (§5.3).
    """

    def __init__(self, wal=None, recovered_entries: list | None = None) -> None:
        """
        Initialise the log with a sentinel entry at index 0.

        :param wal: Optional WAL instance for durability (S2).
        :param recovered_entries: Entries loaded from WAL on restart (S1/S2).
        """
        self._entries: list[dict] = [{"index": 0, "term": 0, "command": {}}]
        self.commit_index: int = 0
        self._wal = wal

        if recovered_entries:
            for entry in recovered_entries:
                self._entries.append(entry)

    def append(self, term: int, command: dict) -> int:
        """
        Append a new entry to the log (§5.3).

        Called by the leader when it receives a client command, and by
        followers during log repair (handle_append_entries rules 3–4).

        :param term: Term in which the entry was created.
        :param command: KV command dict.
        :return: 1-based index of the new entry.
        """
        index = len(self._entries)
        entry = {"index": index, "term": term, "command": command}
        self._entries.append(entry)
        if self._wal:
            self._wal.append_entry(entry)
        return index

    def get(self, index: int) -> dict:
        """
        Return the entry at the given 1-based index.

        :raises IndexError: If index is out of range.
        """
        if index < 0 or index >= len(self._entries):
            raise IndexError(f"Log index {index} out of range (log length {len(self._entries)})")
        return self._entries[index]

    def slice(self, from_index: int) -> list[dict]:
        """
        Return all entries from from_index onward (inclusive).

        Used by the leader to build the entries[] field of AppendEntries
        when last_log_index >= nextIndex[peer] (§5.3, Figure 2 "Leaders" rules).

        :param from_index: 1-based start index.
        :return: List of entry dicts. Empty if from_index > last_index.
        """
        if from_index >= len(self._entries):
            return []
        return list(self._entries[from_index:])

    def last_index(self) -> int:
        """
        Index of the last entry (0 if log contains only the sentinel).

        Used to build lastLogIndex in RequestVote (§5.4.1) and to
        initialise nextIndex after an election (§5.3).
        """
        return len(self._entries) - 1

    def last_term(self) -> int:
        """
        Term of the last entry (0 if log contains only the sentinel).

        Used to build lastLogTerm in RequestVote for the log
        up-to-date comparison (§5.4.1).
        """
        return self._entries[-1]["term"]

    def term_at(self, index: int) -> int:
        """
        Return the term of the entry at the given index.

        Used for:
          - prevLogTerm in AppendEntries payloads (§5.3).
          - Conflict detection during log repair (handle_append_entries rule 3).
          - The current-term guard in _advance_commit_index (§5.4.2).

        :raises IndexError: If index is out of range.
        """
        if index < 0 or index >= len(self._entries):
            raise IndexError(f"Log index {index} out of range (log length {len(self._entries)})")
        return self._entries[index]["term"]

    def is_consistent(self, prev_log_index: int, prev_log_term: int) -> bool:
        """
        AppendEntries consistency check (§5.3, Figure 2 rule 2).

        Returns True if the log contains an entry at prev_log_index whose
        term matches prev_log_term (or prev_log_index == 0, meaning no
        preceding entry is required).

        This check is the inductive step that maintains the Log Matching
        Property (Figure 3): if two logs agree at index N, they agree on
        all entries up to N.

        :param prev_log_index: Index immediately before the new entries.
        :param prev_log_term: Expected term at that index.
        :return: True if consistent, False otherwise.
        """
        if prev_log_index == 0:
            return True
        if prev_log_index >= len(self._entries):
            return False
        return self._entries[prev_log_index]["term"] == prev_log_term

    def truncate(self, from_index: int) -> None:
        """
        Delete the entry at from_index and all that follow (§5.3, Figure 2 rule 3).

        Called during log repair when an existing entry conflicts with a
        new one from the leader (same index, different term). The leader
        never calls this on itself — truncation is follower-only, preserving
        the Leader Append-Only Property (Figure 3).

        :param from_index: First index to remove (1-based). Sentinel is never removed.
        """
        if from_index < 1:
            return
        del self._entries[from_index:]
        if self._wal:
            self._wal.truncate_from(from_index)

    def commit(self, index: int) -> None:
        """
        Advance commit_index monotonically.

        commit_index "increases monotonically" (Figure 2). Never decreases.

        :param index: New commit index.
        """
        if index > self.commit_index:
            self.commit_index = index

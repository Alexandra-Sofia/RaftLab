"""
core — Raft consensus state machine and replicated log.

Modules
-------
    node : RaftNode — election, replication, commit, apply, client handlers.
    log  : RaftLog  — 1-based append-only log with WAL integration.
"""

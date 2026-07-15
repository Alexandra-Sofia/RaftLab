"""
test_unit.py — Unit tests for RaftLab core logic.

Tests run without Docker or any network. All Raft state machine logic,
log operations, and WAL behaviour is tested in isolation.

Usage
-----
    cd raftlab/
    PYTHONPATH=. python scripts/test_unit.py
"""

import asyncio
import json
import os
import sys
import tempfile

# Allow running from the raftlab/ root or from tests/ directly.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ---------------------------------------------------------------------------
# Environment setup — must happen before any raftlab imports
# ---------------------------------------------------------------------------

TMPDIR = tempfile.mkdtemp()

os.environ["NODE_ID"]  = "node1"
os.environ["CLUSTER"]  = json.dumps([
    {"id": "node1", "url": "http://node1:8000"},
    {"id": "node2", "url": "http://node2:8000"},
    {"id": "node3", "url": "http://node3:8000"},
])
os.environ["LOG_FILE"] = os.path.join(TMPDIR, "node1.log")

from core.log import RaftLog
from persistence.wal import WAL
from core.node import Node, ROLE_FOLLOWER, ROLE_CANDIDATE, ROLE_LEADER

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

PASS = 0
FAIL = 0

def ok(name):
    global PASS
    PASS += 1
    print(f"  PASS  {name}")

def fail(name, reason):
    global FAIL
    FAIL += 1
    print(f"  FAIL  {name}: {reason}")

def section(name):
    print(f"\n{name}")
    print("-" * len(name))

# ---------------------------------------------------------------------------
# RaftLog
# ---------------------------------------------------------------------------

def test_log():
    section("RaftLog")
    log = RaftLog()

    try:
        assert log.last_index() == 0 and log.last_term() == 0
        ok("empty log: last_index=0, last_term=0")
    except AssertionError as e:
        fail("empty log", str(e))

    try:
        i1 = log.append(term=1, command={"op": "put", "key": "x", "value": "1"})
        i2 = log.append(term=1, command={"op": "put", "key": "y", "value": "2"})
        i3 = log.append(term=2, command={"op": "delete", "key": "x"})
        assert i1 == 1 and i2 == 2 and i3 == 3
        assert log.last_index() == 3 and log.last_term() == 2
        ok("append: indices and last_index/term correct")
    except AssertionError as e:
        fail("append", str(e))

    try:
        e = log.get(2)
        assert e["index"] == 2 and e["term"] == 1 and e["command"]["key"] == "y"
        ok("get: correct entry returned")
    except AssertionError as e:
        fail("get", str(e))

    try:
        assert log.term_at(0) == 0
        assert log.term_at(1) == 1
        assert log.term_at(3) == 2
        ok("term_at: sentinel and real entries correct")
    except AssertionError as e:
        fail("term_at", str(e))

    try:
        sl = log.slice(2)
        assert len(sl) == 2 and sl[0]["index"] == 2 and sl[1]["index"] == 3
        assert log.slice(99) == []
        ok("slice: correct range and empty beyond end")
    except AssertionError as e:
        fail("slice", str(e))

    try:
        assert log.is_consistent(0, 0)  == True
        assert log.is_consistent(2, 1)  == True
        assert log.is_consistent(2, 2)  == False
        assert log.is_consistent(99, 1) == False
        ok("is_consistent: all cases correct")
    except AssertionError as e:
        fail("is_consistent", str(e))

    try:
        log.truncate(3)
        assert log.last_index() == 2 and log.last_term() == 1
        log.truncate(0)
        assert log.last_index() == 2
        ok("truncate: correct and sentinel preserved")
    except AssertionError as e:
        fail("truncate", str(e))

    try:
        log.commit(1)
        assert log.commit_index == 1
        log.commit(2)
        assert log.commit_index == 2
        log.commit(1)
        assert log.commit_index == 2
        ok("commit: monotonic, no rollback")
    except AssertionError as e:
        fail("commit", str(e))

    try:
        log.get(99)
        fail("IndexError on out-of-range get", "no exception raised")
    except IndexError:
        ok("IndexError raised on out-of-range get")

# ---------------------------------------------------------------------------
# WAL
# ---------------------------------------------------------------------------

def test_wal():
    section("WAL")
    wal_dir = os.path.join(TMPDIR, "wal_test")
    wal = WAL(wal_dir)

    try:
        wal.save_hard_state(term=5, voted_for="node2")
        hs, _ = wal.recover()
        assert hs["term"] == 5 and hs["voted_for"] == "node2"
        ok("save_hard_state / recover: round-trip correct")
    except AssertionError as e:
        fail("hard state round-trip", str(e))

    try:
        wal.append_entry({"index": 1, "term": 1, "command": {"op": "put", "key": "a", "value": "1"}})
        wal.append_entry({"index": 2, "term": 2, "command": {"op": "put", "key": "b", "value": "2"}})
        wal.append_entry({"index": 3, "term": 3, "command": {"op": "delete", "key": "a"}})
        _, entries = wal.recover()
        assert len(entries) == 3 and entries[2]["term"] == 3
        ok("append_entry / recover: entries correct")
    except AssertionError as e:
        fail("append entries", str(e))

    try:
        wal.truncate_from(3)
        _, entries = wal.recover()
        assert len(entries) == 2 and entries[-1]["index"] == 2
        ok("truncate_from: entries after cutoff removed")
    except AssertionError as e:
        fail("truncate", str(e))

    try:
        wal2 = WAL(os.path.join(TMPDIR, "wal_log_test"))
        log = RaftLog(wal=wal2)
        idx = log.append(term=1, command={"op": "put", "key": "x", "value": "1"})
        assert idx == 1
        _, persisted = wal2.recover()
        assert len(persisted) == 1 and persisted[0]["term"] == 1
        ok("RaftLog.append persists to WAL")
    except AssertionError as e:
        fail("RaftLog WAL integration", str(e))

    try:
        wal3 = WAL(os.path.join(TMPDIR, "wal_recovery_test"))
        wal3.save_hard_state(term=7, voted_for="node3")
        wal3.append_entry({"index": 1, "term": 7, "command": {"op": "put", "key": "z", "value": "9"}})
        hs, entries = wal3.recover()
        log2 = RaftLog(wal=wal3, recovered_entries=entries)
        assert log2.last_index() == 1 and log2.last_term() == 7
        assert log2.get(1)["command"]["key"] == "z"
        ok("RaftLog recovery from WAL: state restored correctly")
    except AssertionError as e:
        fail("RaftLog recovery", str(e))

    try:
        fsync_calls = 0
        original_fsync = os.fsync

        def counted_fsync(fd):
            nonlocal fsync_calls
            fsync_calls += 1
            return original_fsync(fd)

        os.fsync = counted_fsync
        wal4 = WAL(os.path.join(TMPDIR, "wal_fsync_test"))
        wal4.save_hard_state(term=8, voted_for="node1")
        wal4.append_entry({"index": 1, "term": 8, "command": {"op": "put", "key": "d", "value": "1"}})
        wal4.append_entry({"index": 2, "term": 8, "command": {"op": "put", "key": "e", "value": "2"}})
        wal4.truncate_from(2)
        assert fsync_calls >= 7
        ok("WAL durability: hard-state, log, and rename directory fsyncs performed")
    except AssertionError as e:
        fail("WAL fsync coverage", str(e))
    finally:
        os.fsync = original_fsync

# ---------------------------------------------------------------------------
# Node logic
# ---------------------------------------------------------------------------

def test_node():
    section("Node logic")

    async def run():
        try:
            n = Node()
            n._apply_to_state_machine({"op": "put", "key": "x", "value": "42"})
            assert n.store["x"] == "42"
            n._apply_to_state_machine({"op": "delete", "key": "x"})
            assert "x" not in n.store
            ok("_apply_command: put and delete correct")
        except AssertionError as e:
            fail("_apply_command", str(e))

        try:
            n = Node()
            n.store["k"] = "v"
            assert n.handle_local_read("k")       == {"value": "v"}
            assert n.handle_local_read("missing") == {"value": None}
            ok("handle_local_read: diagnostic hit and miss correct")
        except AssertionError as e:
            fail("handle_local_read", str(e))

        try:
            n = Node()
            n.leader_id = "node2"
            resp = await n.handle_client_read("k")
            assert resp == {"success": False, "leader_id": "node2", "value": None}
            ok("handle_client_read: follower redirects instead of serving stale read")
        except AssertionError as e:
            fail("handle_client_read follower redirect", str(e))

        try:
            n = Node()
            resp = await n.handle_client_write({"op": "put", "key": "a", "value": "1"})
            assert resp["success"] is False and "leader_id" in resp
            ok("handle_client_write: non-leader redirects")
        except AssertionError as e:
            fail("handle_client_write non-leader", str(e))

        try:
            n = Node()
            n.current_term = 5
            resp = await n.handle_request_vote({
                "term": 3, "candidate_id": "node2",
                "last_log_index": 0, "last_log_term": 0,
            })
            assert resp["vote_granted"] is False
            ok("handle_request_vote: stale term rejected")
        except AssertionError as e:
            fail("handle_request_vote stale term", str(e))

        try:
            n = Node()
            n.current_term = 1
            n.voted_for = None
            resp = await n.handle_request_vote({
                "term": 2, "candidate_id": "node2",
                "last_log_index": 0, "last_log_term": 0,
            })
            assert resp["vote_granted"] is True
            assert n.voted_for == "node2" and n.current_term == 2
            ok("handle_request_vote: vote granted correctly")
        except AssertionError as e:
            fail("handle_request_vote grant", str(e))

        try:
            resp = await n.handle_request_vote({
                "term": 2, "candidate_id": "node3",
                "last_log_index": 0, "last_log_term": 0,
            })
            assert resp["vote_granted"] is False
            ok("handle_request_vote: already voted — denied")
        except AssertionError as e:
            fail("handle_request_vote already voted", str(e))

        try:
            n = Node()
            n.current_term = 3
            n.voted_for = None
            n.log.append(term=3, command={"op": "put", "key": "z", "value": "1"})
            resp = await n.handle_request_vote({
                "term": 3, "candidate_id": "node2",
                "last_log_index": 0, "last_log_term": 0,
            })
            assert resp["vote_granted"] is False
            ok("handle_request_vote: log not up-to-date — denied (§5.4.1)")
        except AssertionError as e:
            fail("handle_request_vote log check", str(e))

        try:
            n = Node()
            n.current_term = 10
            resp = await n.handle_append_entries({
                "term": 5, "leader_id": "node2",
                "prev_log_index": 0, "prev_log_term": 0,
                "entries": [], "leader_commit": 0,
            })
            assert resp["success"] is False
            ok("handle_append_entries: stale term rejected")
        except AssertionError as e:
            fail("handle_append_entries stale", str(e))

        try:
            n = Node()
            n.current_term = 1
            resp = await n.handle_append_entries({
                "term": 1, "leader_id": "node2",
                "prev_log_index": 0, "prev_log_term": 0,
                "entries": [], "leader_commit": 0,
            })
            assert resp["success"] is True and n.leader_id == "node2"
            ok("handle_append_entries: heartbeat accepted")
        except AssertionError as e:
            fail("handle_append_entries heartbeat", str(e))

        try:
            n = Node()
            n.current_term = 1
            resp = await n.handle_append_entries({
                "term": 1, "leader_id": "node2",
                "prev_log_index": 0, "prev_log_term": 0,
                "entries": [{"index": 1, "term": 1, "command": {"op": "put", "key": "k", "value": "v"}}],
                "leader_commit": 1,
            })
            assert resp["success"] is True
            assert n.log.last_index() == 1 and n.commit_index == 1
            ok("handle_append_entries: entries appended and commit_index advanced")
        except AssertionError as e:
            fail("handle_append_entries append+commit", str(e))

        try:
            n = Node()
            n.current_term = 1
            resp = await n.handle_append_entries({
                "term": 1, "leader_id": "node2",
                "prev_log_index": 5, "prev_log_term": 1,
                "entries": [], "leader_commit": 0,
            })
            assert resp["success"] is False
            ok("handle_append_entries: consistency check failure (§5.3 rule 2)")
        except AssertionError as e:
            fail("handle_append_entries consistency", str(e))

        try:
            n = Node()
            assert n._quorum() == 2
            ok("_quorum: correct for 3-node cluster")
        except AssertionError as e:
            fail("_quorum", str(e))

        try:
            n = Node()
            n.current_term = 1
            n._transition_to(ROLE_LEADER)
            n.leader_id = "node1"
            n.next_index  = {"node2": 1, "node3": 1}
            n.match_index = {"node2": 0, "node3": 0}
            n.log.append(term=1, command={"op": "put", "key": "a", "value": "1"})
            n.match_index["node2"] = 1
            await n._advance_commit_index()
            assert n.commit_index == 1
            ok("_advance_commit_index: commits on quorum with current-term guard (§5.4.2)")
        except AssertionError as e:
            fail("_advance_commit_index", str(e))

        try:
            n = Node()
            n.log.truncate(1)
            n.commit_index = 0
            n.last_applied = 0
            n.current_term = 2
            n._transition_to(ROLE_LEADER)
            n.leader_id = "node1"
            n.next_index  = {"node2": 1, "node3": 1}
            n.match_index = {"node2": 1, "node3": 1}
            n.log.append(term=1, command={"op": "put", "key": "old", "value": "x"})
            await n._advance_commit_index()
            assert n.commit_index == 0
            ok("_advance_commit_index: does not commit previous-term entries directly (§5.4.2)")
        except AssertionError as e:
            fail("_advance_commit_index previous-term guard", str(e))

        try:
            from network import client as raft_client
            original_send_request_vote = raft_client.send_request_vote

            n = Node()
            async def fake_heartbeat_loop():
                return None
            n._run_heartbeat_loop = fake_heartbeat_loop

            lock_states = []
            async def fake_request_vote(url, payload):
                lock_states.append(n._lock.locked())
                return {"term": payload["term"], "vote_granted": True}

            raft_client.send_request_vote = fake_request_vote
            await n._start_election()
            assert lock_states and all(state is False for state in lock_states)
            assert n.role == ROLE_LEADER
            ok("_start_election: RequestVote RPCs happen outside main lock")
        except AssertionError as e:
            fail("_start_election lock discipline", str(e))
        finally:
            raft_client.send_request_vote = original_send_request_vote

        try:
            n = Node()
            async def fake_heartbeat_loop():
                return None
            n._run_heartbeat_loop = fake_heartbeat_loop
            n.current_term = 42
            before = n.log.last_index()
            await n._become_leader()
            entry = n.log.get(before + 1)
            assert n.role == ROLE_LEADER
            assert entry["term"] == 42 and entry["command"] == {"op": "noop"}
            assert all(idx == n.log.last_index() + 1 for idx in n.next_index.values())
            ok("_become_leader: appends current-term no-op and initializes leader indexes")
        except AssertionError as e:
            fail("_become_leader no-op", str(e))

        try:
            from network import client as raft_client
            original_send_append_entries = raft_client.send_append_entries

            n = Node()
            async def fake_heartbeat_loop():
                return None
            n._run_heartbeat_loop = fake_heartbeat_loop
            n.current_term = 11
            await n._become_leader()

            async def fake_append_entries(url, payload):
                return {"term": payload["term"], "success": True}

            raft_client.send_append_entries = fake_append_entries
            apply_task = asyncio.create_task(n.run_apply_loop())
            try:
                resp = await asyncio.wait_for(n.handle_client_read("missing"), timeout=0.5)
            finally:
                apply_task.cancel()
                try:
                    await apply_task
                except asyncio.CancelledError:
                    pass
            assert resp == {"success": True, "leader_id": "node1", "value": None}
            assert n.commit_index >= n._leader_noop_index
            assert n.last_applied >= n._leader_noop_index
            ok("handle_client_read: leader read waits for no-op commit, quorum confirmation, and apply")
        except AssertionError as e:
            fail("handle_client_read linearizable barrier", str(e))
        finally:
            raft_client.send_append_entries = original_send_append_entries

        try:
            from network import client as raft_client
            original_send_append_entries = raft_client.send_append_entries

            n = Node()
            n.current_term = 12
            n._transition_to(ROLE_LEADER)
            n.leader_id = "node1"
            n._leader_noop_index = 0

            async def higher_term_response(url, payload):
                return {"term": payload["term"] + 1, "success": False}

            raft_client.send_append_entries = higher_term_response
            resp = await n.handle_client_read("k")
            assert resp["success"] is False
            assert n.role == ROLE_FOLLOWER
            ok("handle_client_read: higher-term heartbeat response rejects read and steps down")
        except AssertionError as e:
            fail("handle_client_read higher-term guard", str(e))
        finally:
            raft_client.send_append_entries = original_send_append_entries

        try:
            from network import client as raft_client
            original_send_append_entries = raft_client.send_append_entries

            n = Node()
            n.current_term = 7
            n._transition_to(ROLE_LEADER)
            n.leader_id = "node1"
            n.log.append(term=7, command={"op": "put", "key": "s", "value": "old"})
            n.next_index = {"node2": 1, "node3": 1}
            n.match_index = {"node2": 0, "node3": 0}

            async def delayed_stale_success(url, payload):
                n.current_term = payload["term"] + 1
                return {"term": payload["term"], "success": True}

            raft_client.send_append_entries = delayed_stale_success
            await n._send_append_entries_to_peer({"id": "node2", "url": "mock://node2"})
            assert n.match_index["node2"] == 0
            assert n.next_index["node2"] == 1
            ok("_send_append_entries_to_peer: ignores stale same/older-term responses")
        except AssertionError as e:
            fail("AppendEntries stale response guard", str(e))
        finally:
            raft_client.send_append_entries = original_send_append_entries

        try:
            n = Node()
            n.current_term = 9
            n._transition_to(ROLE_LEADER)
            n.leader_id = "node1"

            write_task = asyncio.create_task(
                n.handle_client_write({"op": "put", "key": "wait", "value": "applied"})
            )
            await asyncio.sleep(0.02)
            async with n._lock:
                written_index = n.log.last_index()
                n.commit_index = written_index
                n.last_applied = written_index - 1
            await asyncio.sleep(0.02)
            assert not write_task.done()
            async with n._lock:
                n.last_applied = written_index
            resp = await asyncio.wait_for(write_task, timeout=0.2)
            assert resp == {"success": True}
            ok("handle_client_write: returns after local apply, not merely commit")
        except AssertionError as e:
            fail("handle_client_write wait-for-apply", str(e))

    asyncio.run(run())

# ---------------------------------------------------------------------------
# Node WAL recovery
# ---------------------------------------------------------------------------

def test_node_wal():
    section("Node WAL / recovery (S1, S2)")

    recovery_dir = tempfile.mkdtemp()
    os.environ["LOG_FILE"] = os.path.join(recovery_dir, "node1.log")

    wal_dir = os.path.join(recovery_dir, "wal", "node1")
    wal = WAL(wal_dir)
    wal.save_hard_state(term=4, voted_for="node2")
    wal.append_entry({"index": 1, "term": 4, "command": {"op": "put", "key": "restored", "value": "yes"}})

    try:
        import importlib
        from core import node as node_mod
        importlib.reload(node_mod)
        n = node_mod.Node()
        assert n.current_term == 4, f"expected 4 got {n.current_term}"
        assert n.voted_for == "node2"
        assert n.log.last_index() == 1
        assert n.log.get(1)["command"]["key"] == "restored"
        ok("Node warm-start: term, voted_for, and log restored from WAL")
    except AssertionError as e:
        fail("Node WAL recovery", str(e))
    finally:
        os.environ["LOG_FILE"] = os.path.join(TMPDIR, "node1.log")


# ---------------------------------------------------------------------------
# Client deduplication and full-restart replay
# ---------------------------------------------------------------------------

def test_client_dedup_and_replay():
    section("Client retry deduplication / committed replay (§8)")
    try:
        n = Node()
        command = {
            "op": "put", "key": "dedup", "value": "once",
            "client_id": "client-A", "request_id": 7,
        }
        first = n._apply_to_state_machine(command)
        second = n._apply_to_state_machine(command)
        assert first == second
        assert n.store["dedup"] == "once"
        assert n.client_sessions["client-A"]["request_id"] == 7
        ok("duplicate client command returns cached result without a second execution")
    except AssertionError as e:
        fail("client deduplication", str(e))

    recovery_dir = tempfile.mkdtemp()
    old_log_file = os.environ.get("LOG_FILE")
    try:
        os.environ["LOG_FILE"] = os.path.join(recovery_dir, "node1.log")
        wal = WAL(os.path.join(recovery_dir, "wal", "node1"))
        wal.append_entry({"index": 1, "term": 3, "command": {
            "op": "put", "key": "survives", "value": "yes",
            "client_id": "client-R", "request_id": 1,
        }})
        wal.save_hard_state(term=3, voted_for=None, commit_index=1)
        n = Node()
        assert n.commit_index == 1 and n.last_applied == 1
        assert n.store.get("survives") == "yes"
        assert n.client_sessions["client-R"]["request_id"] == 1
        ok("full restart rebuilds KV state and client sessions from committed WAL prefix")
    except AssertionError as e:
        fail("committed state-machine replay", str(e))
    finally:
        if old_log_file is None:
            os.environ.pop("LOG_FILE", None)
        else:
            os.environ["LOG_FILE"] = old_log_file

# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    print("=" * 50)
    print("RaftLab Unit Test Suite")
    print("=" * 50)

    test_log()
    test_wal()
    test_node()
    test_node_wal()
    test_client_dedup_and_replay()

    print(f"\n{'=' * 50}")
    print(f"Results: {PASS} passed, {FAIL} failed")
    print("=" * 50)

    if FAIL > 0:
        sys.exit(1)

if __name__ == "__main__":
    main()

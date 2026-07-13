# RaftLab

From-scratch implementation of the Raft consensus protocol in Python,
running as a replicated key-value store across a three-node Docker cluster.
Based on Ongaro & Ousterhout, *In Search of an Understandable Consensus
Algorithm* (Extended Version, 2014).

---

## Project structure

```
raftlab/
├── core/
│   ├── node.py               — Raft state machine (election, replication, commit, apply)
│   └── log.py                — Replicated log with 1-based indexing and WAL integration
├── persistence/
│   └── wal.py                — Write-ahead log for hard state and log entry durability
├── network/
│   ├── client.py             — Async HTTP client for RequestVote and AppendEntries RPCs
│   └── rpc.py                — FastAPI server exposing all Raft and client endpoints
├── tests/
│   ├── test_unit.py          — Unit tests (no Docker required)
│   └── test_measurements.py  — Integration measurements against live cluster
├── scripts/
│   ├── crash_test.py         — Leader crash scenario (C3)
│   ├── partition_test.py     — Network partition test (S4)
│   ├── visualise.py          — Interactive HTML timeline visualiser (S3)
│   ├── measure_simple.py     — Measurement suite (M1–M5)
│   ├── generate_report.py    — HTML measurement report generator
│   ├── run_crash_test.sh     — Shell wrapper for crash test
│   ├── run_partition_test.sh — Shell wrapper for partition test
│   ├── run_follower_rejoin_test.sh — Shell wrapper for follower rejoin test
│   └── run_all_tests.sh      — Run full test suite end to end
├── config.py                 — Cluster configuration loader
├── logger.py                 — Structured JSON event logger
├── main.py                   — Node entrypoint
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Prerequisites

- Docker and Docker Compose
- Python 3.11+
- `httpx` for scripts that run on the host

```bash
pip install httpx
```

---

## Running the cluster

```bash
docker compose up --build -d
```

Three containers start on ports `8001`, `8002`, and `8003`. Within one
election timeout (150–300ms) one node wins an election and becomes leader.

```bash
curl http://localhost:8001/status
curl http://localhost:8002/status
curl http://localhost:8003/status
```

One node reports `"role": "leader"`. The others report `"role": "follower"`.

```bash
docker compose down        # stop, keep logs
docker compose down -v     # stop and delete log volume
```

---

## Client API

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/put` | Write a key-value pair |
| `GET` | `/get?key=<key>` | Linearizable read (leader only) |
| `GET` | `/local_get?key=<key>` | Diagnostic local read (any node, not linearizable) |
| `DELETE` | `/delete` | Delete a key |
| `GET` | `/status` | Node role, term, leader, commit index |

**Write:**
```bash
curl -X POST http://localhost:8001/put \
  -H "Content-Type: application/json" \
  -d '{"key": "x", "value": "hello"}'
```

**Linearizable read** (send to leader, or follow the `leader_id` redirect):
```bash
curl "http://localhost:8001/get?key=x"
```

Non-leaders return `{"success": false, "leader_id": "node1", "value": null}`.

---

## Unit tests

```bash
python tests/test_unit.py
```

37 tests covering `RaftLog`, `WAL`, and all `Node` RPC handlers.
No Docker required. Runs in under 5 seconds.

---

## Test scripts

### C3 — Leader crash test
```bash
./scripts/run_crash_test.sh
```
Writes entries, kills the leader, measures re-election time, verifies
no committed entry is lost.

### S1 — Follower crash and rejoin
```bash
./scripts/run_follower_rejoin_test.sh        # stops node2 by default
./scripts/run_follower_rejoin_test.sh node3  # stop a specific node
```
Stops a follower, writes entries while it is down, restarts it, and
verifies it catches up to the current commit index.

### S4 — Network partition test
```bash
./scripts/run_partition_test.sh
```
Disconnects the leader from the Docker network, verifies the majority
elects a new leader, heals the partition, verifies the old leader steps
down and the rejoined node catches up.

### Run everything
```bash
./scripts/run_all_tests.sh
```
Runs unit tests, crash test, follower rejoin, partition test, and
measurements in sequence. Starts and stops the cluster automatically.

---

## Measurements

```bash
python3 scripts/measure_simple.py --json results.json
```

Collects five metrics against the live cluster:

| ID | Metric |
|---|---|
| M1 | Election time after leader crash |
| M2 | Write latency (client to commit) |
| M3 | Throughput (sequential writes/sec) |
| M4 | Rejoin time after follower crash |
| M5 | Partition detection and new election time |

---

## HTML reports

**Timeline visualiser** (S3) — reads the structured JSON logs and renders
an interactive per-node event timeline:

```bash
LOGS=$(docker volume inspect raftlab_logs -f '{{.Mountpoint}}')
python3 scripts/visualise.py --logs $LOGS --out timeline.html
open timeline.html
```

**Measurement report** — renders the collected metrics as charts:

```bash
python3 scripts/generate_report.py results.json --out report.html
open report.html
```

---

## Write-ahead log (S2)

The WAL runs automatically. Hard state is written atomically with fsync
before every RPC response. Log entries are fsynced on every append.

```bash
LOGS=$(docker volume inspect raftlab_logs -f '{{.Mountpoint}}')
cat $LOGS/wal/node1/hard_state.json
cat $LOGS/wal/node1/raft_log.jsonl
```

---

## Timing constants

```python
ELECTION_TIMEOUT_MIN = 0.150   # 150ms
ELECTION_TIMEOUT_MAX = 0.300   # 300ms
HEARTBEAT_INTERVAL   = 0.050   # 50ms
```

Satisfies the Raft timing requirement from §5.6 of the paper:
`broadcastTime << electionTimeout << MTBF`

---

## Paper mapping (Figure 2)

| Paper concept | Location |
|---|---|
| Persistent state: `currentTerm`, `votedFor` | `core/node.py` |
| Persistent state: `log[]` | `core/log.py`, `persistence/wal.py` |
| Volatile state: `commitIndex`, `lastApplied` | `core/node.py` |
| Leader volatile: `nextIndex[]`, `matchIndex[]` | `core/node.py` — `_become_leader` |
| Election timeout → candidate (§5.2) | `run_election_timer` |
| RequestVote RPC (§5.2, §5.4.1) | `_start_election`, `handle_request_vote` |
| AppendEntries RPC (§5.3) | `_send_append_entries_to_peer`, `handle_append_entries` |
| Commit rule with current-term guard (§5.4.2) | `_advance_commit_index` |
| Apply loop (§5.3) | `run_apply_loop` |
| Leader no-op on election (§8) | `_become_leader` |
| Quorum check before read (§8) | `_confirm_current_leadership` |
| Linearizable read barrier (§8) | `_linearizable_read_barrier`, `handle_client_read` |
| WAL durability requirement (Figure 2) | `persistence/wal.py` |

**Not implemented:** §6 membership changes, §7 log compaction,
§8 client session deduplication.

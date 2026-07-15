# RaftLab - A Raft Consensus Implementation in Python

RaftLab is a from-scratch Python implementation of the core Raft consensus algorithm described by Diego Ongaro and John Ousterhout. It runs as a fixed five-node cluster and uses a replicated key-value state machine to demonstrate how Raft elects a leader, replicates an ordered log, commits entries through a quorum, applies committed commands, and recovers from failures.

The project intentionally includes an observability dashboard. The dashboard is not part of the Raft protocol itself; it combines live node status, structured JSON events, persistent WAL data, applied state-machine contents, fault-injection controls, and measurement reports.

## Current implementation

### Core Raft protocol

- follower, candidate, and leader roles
- randomized election timeouts
- `RequestVote` RPC and one durable vote per term
- candidate log up-to-date check from Section 5.4.1
- `AppendEntries` heartbeats and log replication
- `prevLogIndex` / `prevLogTerm` consistency checks
- conflicting-suffix truncation and follower log repair
- leader-side `nextIndex[]` and `matchIndex[]`
- quorum commitment
- current-term commit restriction from Section 5.4.2
- ordered application of committed commands to the state machine
- current-term no-op entry when a leader is elected
- stale-term and stale-response handling

### Client behavior

- leader-only writes
- leader-based linearizable reads
- diagnostic local reads for inspecting follower state
- `put` and `delete` commands
- client retry deduplication using `client_id` and monotonic `request_id`
- writes return success only after the entry is committed and locally applied

### Persistence and recovery

- write-ahead log (WAL) for `currentTerm`, `votedFor`, and `log[]`
- persisted committed-prefix index as an implementation extension
- file and directory `fsync` where supported
- atomic hard-state replacement
- recovery after a node restart
- full-cluster restart recovery
- reconstruction of the KV state machine and client-session table by replaying committed entries

### Failure scenarios

- leader crash and re-election
- follower crash, restart, and catch-up
- leader network partition and healing
- loss-of-quorum safety demonstration
- duplicate-client retry demonstration
- full-cluster restart

### Observability and evaluation

- structured JSON event logging
- protocol timeline with pagination
- human-readable UTC event timestamps with millisecond precision
- live cluster-health and quorum summary
- persistent WAL viewer
- live Raft state page
- applied state-machine contents for every node
- state-machine convergence check
- visual measurement report

## Architecture

```text
Client
  |
  v
Leader
  |
  | AppendEntries
  v
Replicated logs on a quorum
  |
  v
Commit
  |
  v
Apply in log order
  |
  v
Local key-value state machines converge
```

The dashboard obtains information through three paths:

1. **HTTP `/status` from every node** for live in-memory state such as role, term, commit index, last applied index, log position, leader replication maps, and the local state-machine snapshot.
2. **Structured JSON log files** in the shared `/logs` volume for protocol history and timeline rendering.
3. **WAL files** in `/logs/wal/<node-id>` for durable hard state and replicated log entries.

## Cluster configuration

The supplied Docker Compose configuration starts five nodes:

| Node | Host port | Container URL |
|---|---:|---|
| node1 | 8001 | `http://node1:8000` |
| node2 | 8002 | `http://node2:8000` |
| node3 | 8003 | `http://node3:8000` |
| node4 | 8004 | `http://node4:8000` |
| node5 | 8005 | `http://node5:8000` |

For five nodes, quorum is three. The cluster can continue with two unavailable nodes, but it cannot commit new entries with only two available nodes.

## Start the cluster

```bash
docker compose up --build -d
```

Open:

- Dashboard: `http://localhost:9000`
- Node APIs: `http://localhost:8001` through `http://localhost:8005`

Check containers:

```bash
docker compose ps
```

## Reset the cluster completely

A normal restart preserves the WAL because it is stored in the named `logs` volume. To start from an empty term, empty log, and empty state machine, delete the volume:

```bash
docker compose down -v
docker compose up --build -d
```

## Dashboard pages

### Overview

Shows cluster health, current leader, current term, available nodes, quorum, and one status card per node.

### Live Demo

Provides the recommended scenarios in presentation order:

1. normal replication and consistency
2. leader crash
3. follower catch-up
4. network partition
5. full-cluster restart
6. duplicate client retry

It also exposes manual write, read, crash, partition, heal, and no-quorum controls.

### Raft State

Shows the state categories from Figure 2:

- persistent: `currentTerm`, `votedFor`, `log[]`
- volatile: `commitIndex`, `lastApplied`
- leader-only: `nextIndex[]`, `matchIndex[]`

The same page also displays WAL contents and each node's applied key-value state machine. Active stores are compared to report whether they have converged.

### Timeline & Measurements

Shows recent structured protocol events and links to the full paginated timeline. Event timestamps are displayed as:

```text
YYYY-MM-DD HH:MM:SS.mmm UTC
```

The page also embeds the latest visual measurement report.

### Scope

Maps the original proposal and stretch goals to the relevant Raft paper sections and clearly lists functionality outside the project scope.

## HTTP API

All endpoints return HTTP 200. Protocol-level rejection, such as contacting a follower for a write or using a stale term, is represented in the JSON response body.

### Client endpoints

#### Write a value

```bash
curl -X POST http://localhost:8001/put \
  -H 'Content-Type: application/json' \
  -d '{"key":"x","value":"5"}'
```

A follower returns `success: false` and its known `leader_id`. Send the request to the leader.

#### Write with retry identity

```bash
curl -X POST http://localhost:8001/put \
  -H 'Content-Type: application/json' \
  -d '{"key":"x","value":"5","client_id":"demo","request_id":1}'
```

Repeating the exact same `(client_id, request_id)` returns the cached result without executing the command again.

#### Linearizable read

```bash
curl 'http://localhost:8001/get?key=x'
```

Normal reads must be served by the leader. The leader confirms current leadership through a quorum before returning the locally applied value.

#### Diagnostic local read

```bash
curl 'http://localhost:8002/local_get?key=x'
```

This reads only that node's local state machine. It is intended for diagnostics and may be stale while a follower is catching up.

#### Delete

```bash
curl -X DELETE http://localhost:8001/delete \
  -H 'Content-Type: application/json' \
  -d '{"key":"x","client_id":"demo","request_id":2}'
```

### Diagnostic endpoint

#### Node status

```bash
curl -s http://localhost:8001/status | jq
```

The response includes fields such as:

```text
node_id
role
term
leader_id
commit_index
last_applied
last_log_index
last_log_term
voted_for
quorum
next_index
match_index
client_sessions
state_machine
```

Inspect all nodes:

```bash
for port in 8001 8002 8003 8004 8005; do
  echo "===== $port ====="
  curl -s "http://localhost:$port/status" | jq
done
```

### Internal Raft RPCs

These endpoints are normally called only by Raft nodes:

- `POST /request_vote`
- `POST /append_entries`

An empty `entries` list in `AppendEntries` acts as a heartbeat.

## Persistent files

Each node stores data in:

```text
/logs/wal/<node-id>/hard_state.json
/logs/wal/<node-id>/raft_log.jsonl
```

`hard_state.json` contains:

```text
term
voted_for
commit_index
```

`raft_log.jsonl` contains one JSON log entry per line.

The instrumentation logs are separate:

```text
/logs/node1.log
...
/logs/node5.log
```

## Event timeline

Each event includes an ISO 8601 UTC timestamp in the JSON log. The dashboard formats it into a human-readable UTC value while retaining milliseconds so closely spaced elections, RPC results, commits, and applies remain distinguishable.

High-signal events include:

- `state_transition`
- `election_started`
- `vote_granted`
- `vote_denied`
- `became_leader`
- `client_write`
- `commit`
- `applied`
- `append_entries_failure`
- `linearizable_read`
- `duplicate_client_command`
- `node_recovered`
- `state_machine_rebuilt`

Very frequent send/receive heartbeat events are filtered from the main dashboard table to reduce noise, but remain present in the underlying JSON files.

Generate the standalone interactive timeline:

```bash
python scripts/visualise.py --logs /path/to/logs --out timeline.html
```

The standalone timeline displays its absolute UTC time range and includes a readable timestamp in every event tooltip.

## Measurements

The live measurement suite generates `results.json` and a visual `report.html` covering:

- M1: election time after leader crash
- M2: client write latency through quorum commit and local apply
- M3: sequential write throughput
- M4: follower catch-up after missing committed writes
- M5: majority recovery after leader partition
- M6: full-cluster restart and state-machine recovery

Run it from the dashboard or directly:

```bash
python scripts/measure_simple.py --json results.json
python scripts/generate_report.py results.json --out report.html
```

The suite deliberately kills, stops, disconnects, and restarts containers. It attempts to restore the cluster after every scenario.

## Tests

Run unit tests:

```bash
python tests/test_unit.py
```

Run the available shell wrapper:

```bash
bash scripts/run_all_tests.sh
```

Individual integration scenarios:

```bash
python scripts/crash_test.py
python scripts/partition_test.py
python scripts/full_restart_test.py
```

These integration tests require a running Docker cluster and access to the Docker socket.

## Important terminology

- **replicated**: an entry exists in more than one node's log
- **committed**: the entry is safe under Raft's quorum and current-term rules
- **applied**: the committed command has executed on a node's state machine
- **consensus**: nodes agree on the ordered log; deterministic state machines then reach the same final state
- **WAL**: durable storage written before protocol state is treated as safely persisted
- **term**: Raft's logical clock, used to identify stale leaders and messages

## Explicitly outside scope

- dynamic membership and joint consensus
- snapshots and `InstallSnapshot`
- log compaction
- Byzantine fault tolerance
- exhaustive model checking of all timing interleavings
- production authentication, encryption, and operational hardening

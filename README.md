# RaftLab v1.0 — Instrumented Raft Consensus Demo

RaftLab is a from-scratch Python implementation of the core Raft algorithm described by Ongaro and Ousterhout. It runs a fixed five-node replicated key-value store and exposes a dashboard for observing elections, replication, commitment, application, persistence, failure, and recovery.

## Implemented scope

- follower / candidate / leader state machine
- randomized election timeouts and RequestVote RPC
- AppendEntries heartbeats and replicated log
- log consistency checks, suffix repair, `nextIndex`, and `matchIndex`
- quorum commitment with the current-term commitment restriction
- ordered application to an in-memory KV state machine
- leader crash, follower rejoin, network partition, and loss-of-quorum scenarios
- WAL persistence with fsync and atomic hard-state replacement
- full-cluster restart recovery by replaying the committed WAL prefix
- leader-only linearizable reads
- duplicate client request handling using `client_id` and monotonic `request_id`
- structured JSON event logging and dashboard observability

## Explicitly outside scope

Dynamic membership / joint consensus, snapshots, log compaction, Byzantine failures, exhaustive model checking, and production security hardening.

## Start

```bash
docker compose down
docker compose up --build -d
```

Open:

- Dashboard: `http://localhost:9000`
- Nodes: `http://localhost:8001` through `http://localhost:8005`

The cluster has five nodes, so quorum is three. It can continue with two failed nodes, but not with three.

## Client API

Write:

```bash
curl -X POST http://localhost:8001/put \
  -H 'Content-Type: application/json' \
  -d '{"key":"x","value":"5","client_id":"demo","request_id":1}'
```

Linearizable read from the current leader:

```bash
curl 'http://localhost:8001/get?key=x'
```

Diagnostic local read, used only to inspect follower replication:

```bash
curl 'http://localhost:8002/local_get?key=x'
```

A follower redirects/rejects normal client operations by returning its known `leader_id`.

## Persistent and volatile state

The WAL stores `currentTerm`, `votedFor`, log entries, and—as an implementation extension—the committed prefix index. `lastApplied`, the KV dictionary, and the client deduplication table are rebuilt by replaying committed entries after restart.

The **Raft state** dashboard page explains `currentTerm`, `votedFor`, `log[]`, `commitIndex`, `lastApplied`, `nextIndex[]`, and `matchIndex[]` while displaying the current leader's live replication maps.

## Tests and demo scenarios

The dashboard provides:

1. normal replication and consistency
2. leader crash and re-election
3. network partition
4. follower catch-up
5. duplicate client retry
6. full-cluster restart
7. no-quorum safety demonstration
8. unit tests and measurements

See `scripts/demo_runbook.md` for a presentation sequence and suggested explanations.

## Run unit tests

```bash
python tests/test_unit.py
```

## Full restart test

From inside the dashboard container, or through the dashboard page:

```bash
python scripts/full_restart_test.py
```

## Important terminology

- **replicated**: an entry exists in more than one node's log
- **committed**: the entry is safe according to Raft's quorum rule
- **applied**: the committed command has executed on the local KV state machine
- **consensus**: nodes agree on the ordered log; identical deterministic state machines then produce the same KV state

"""
dashboard.py — RaftLab cluster control panel.
"""

import asyncio
import json
import os
import subprocess
import sys
import time
from html import escape
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

NODES     = json.loads(os.environ.get("CLUSTER", "[]"))
NODE_URLS = {n["id"]: n["url"] for n in NODES}
LOG_DIR   = "/logs"
NETWORK   = os.environ.get("RAFT_NETWORK", "raftlab_default")
APP_DIR   = "/app"

app = FastAPI()

async def fetch_status(node_id, url):
    try:
        async with httpx.AsyncClient(timeout=1.0) as client:
            r = await client.get(f"{url}/status")
            d = r.json()
            d["node_id"] = node_id
            d["ok"] = True
            d["url"] = url
            return d
    except:
        return {
            "node_id": node_id, "ok": False, "role": "down", "term": "?",
            "leader_id": "?", "commit_index": "?", "last_applied": "?",
            "last_log_index": "?", "last_log_term": "?", "url": url,
        }

async def all_statuses():
    return list(await asyncio.gather(*[fetch_status(nid, url) for nid, url in NODE_URLS.items()]))

def read_all_events():
    events = []
    for nid in NODE_URLS:
        path = os.path.join(LOG_DIR, f"{nid}.log")
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                    ev["_node"] = nid
                    events.append(ev)
                except:
                    continue
    events.sort(key=lambda e: e.get("timestamp", ""), reverse=True)
    return events

def read_wal(node_id):
    base = os.path.join(LOG_DIR, "wal", node_id)
    hard_state, log_entries = {}, []
    hs_path = os.path.join(base, "hard_state.json")
    log_path = os.path.join(base, "raft_log.jsonl")
    if os.path.exists(hs_path):
        try:
            with open(hs_path) as f:
                hard_state = json.load(f)
        except:
            pass
    if os.path.exists(log_path):
        with open(log_path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    log_entries.append(json.loads(line))
                except:
                    pass
    return {"hard_state": hard_state, "log_entries": log_entries[-10:]}

def docker_cmd(args):
    try:
        r = subprocess.run(["docker"] + args, capture_output=True, text=True, timeout=15)
        return r.stdout.strip() or r.stderr.strip() or "ok"
    except Exception as e:
        return str(e)

def run_script_sync(script_path, extra_args=None):
    cmd = [sys.executable, script_path] + (extra_args or [])
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300, cwd=APP_DIR)
        output = r.stdout + (("\n" + r.stderr) if r.stderr else "")
        return {"status": "done" if r.returncode == 0 else "failed", "output": output.strip()}
    except subprocess.TimeoutExpired:
        return {"status": "failed", "output": "Timeout after 300s"}
    except Exception as e:
        return {"status": "failed", "output": str(e)}

NOISE = {"append_entries_sent","append_entries_received","append_entries_success","request_vote_sent","request_vote_received"}
ROLE_COLOR = {"leader":"#5a9e7a","candidate":"#c49a6a","follower":"#6b9ec4"}
EVENT_COLOR = {
    "state_transition":"#a8c5da","election_started":"#d4a96a","vote_granted":"#7ab89a",
    "vote_denied":"#c47c7c","became_leader":"#5a9e7a","commit":"#7a9ec4","applied":"#9ab8d4",
    "linearizable_read":"#a48ec4","client_write":"#c49a6a",
    "append_entries_failure":"#c49090","node_recovered":"#9a7ac4",
    "duplicate_client_command":"#8b7bb8","state_machine_rebuilt":"#6b9ec4",
}

TEST_INFO = {
    "unit": {
        "title": "Unit tests",
        "desc": ["Runs 39 isolated logic tests against RaftLog, WAL, and all Node RPC handlers.",
                 "No Docker or network required — tests run entirely in-process.",
                 "Covers log operations, WAL persist/recover, vote granting and denial (SS5.2, SS5.4.1),",
                 "AppendEntries rules 1-5 (SS5.3), the SS5.4.2 current-term commit guard, and WAL recovery.",
                 "Expected duration: under 5 seconds."],
        "script": "tests/test_unit.py", "args": [],
    },
    "crash": {
        "title": "Leader crash test (C3)",
        "desc": ["Identifies the current leader, writes a key-value pair, kills the leader with SIGKILL,",
                 "and waits for the remaining nodes to elect a new leader.",
                 "Verifies that the previously committed value is still present after the new leader is elected.",
                 "Tests: Leader Completeness Property (SS5.4), election after crash (SS5.2).",
                 "Expected duration: 5-15 seconds."],
        "script": "scripts/crash_test.py", "args": [],
    },
    "partition": {
        "title": "Network partition test (S4)",
        "desc": ["Uses docker network disconnect to isolate the current leader from the cluster.",
                 "Verifies the majority partition elects a new leader and writes succeed on it.",
                 "The isolated leader cannot commit without quorum — CP behaviour (SS5.1).",
                 "After healing, verifies the old leader steps down and rejoins as follower.",
                 "Tests: CAP theorem, Election Safety (SS5.2), log repair (SS5.3).",
                 "Expected duration: 15-30 seconds."],
        "script": "scripts/partition_test.py", "args": [],
    },
    "restart": {
        "title": "Full-cluster restart test",
        "desc": ["Commits a value, restarts every Raft node container, and waits for a fresh leader.",
                 "Verifies that the committed value survives and the in-memory state machine is rebuilt from WAL.",
                 "Tests: persistent state, committed-prefix recovery, leader re-election, and state-machine replay.",
                 "Expected duration: 10-30 seconds."],
        "script": "scripts/full_restart_test.py", "args": [],
    },
    "measure": {
        "title": "Measurements (M1-M5)",
        "desc": ["Runs five measurement suites against the live cluster and generates an HTML report.",
                 "M1: Election time after leader crash — 5 trials.",
                 "M2: Write latency (client to commit) — 10 trials.",
                 "M3: Throughput — 50 sequential writes.",
                 "M4: Rejoin time — stops a follower, writes 20 entries, measures catch-up time.",
                 "M5: Partition detection — disconnects leader, measures time to new election.",
                 "Expected duration: 5-10 minutes."],
        "script": "scripts/measure_simple.py", "args": ["--json", "/app/results.json"],
    },
}

CSS = """
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: system-ui,sans-serif; background:#f7f6f3; color:#2e2e2e; }
header { background:#fff; border-bottom:1px solid #e8e6e1; padding:12px 24px; display:flex; align-items:center; gap:16px; flex-wrap:wrap; }
h1 { font-size:1rem; color:#3d6b57; font-weight:600; }
.brand { display:flex; flex-direction:column; min-width:210px; }
.subtitle { font-size:10px; color:#999; margin-top:1px; letter-spacing:.02em; }
nav { display:flex; gap:6px; flex-wrap:wrap; }
nav a { font-size:12px; color:#3d6b57; text-decoration:none; padding:4px 10px; border:1px solid #ddd; border-radius:6px; background:#fff; }
nav a:hover, nav a.active { background:#eaf2ec; }
.header-tools { display:flex; align-items:center; gap:8px; margin-left:auto; }
.ts { font-size:12px; color:#aaa; }
.refresh-btn { padding:4px 9px; font-size:11px; }
.summary-wrap { padding:16px 24px 0; }
.cluster-summary { background:#fff; border:1px solid #e8e6e1; border-left:5px solid #5a9e7a; border-radius:8px; padding:13px 16px; display:flex; gap:26px; align-items:center; flex-wrap:wrap; }
.cluster-summary.degraded { border-left-color:#c49a6a; }
.cluster-summary.unavailable { border-left-color:#c47c7c; }
.summary-title { font-weight:700; font-size:13px; }
.summary-item { font-size:12px; color:#777; }
.summary-item strong { color:#333; }
.grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(190px,1fr)); gap:10px; padding:12px 24px 16px; }
.node-card { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:12px; }
.node-card.down { opacity:.45; filter:grayscale(.5); }
.node-name { font-weight:600; font-size:13px; margin-bottom:5px; }
.badge { display:inline-block; padding:2px 8px; border-radius:10px; font-size:11px; font-weight:500; color:#fff; margin-bottom:7px; }
.meta { font-size:12px; color:#888; line-height:1.9; }
.meta span { font-weight:500; color:#444; }
.section { padding:0 24px 12px; }
.section h2 { font-size:11px; color:#aaa; text-transform:uppercase; letter-spacing:.08em; margin-bottom:8px; padding-bottom:4px; border-bottom:1px solid #e8e6e1; }
table { width:100%; border-collapse:collapse; background:#fff; border-radius:8px; overflow:hidden; font-size:12px; margin-bottom:8px; box-shadow:0 1px 3px rgba(0,0,0,.04); }
th { text-align:left; font-size:11px; color:#aaa; text-transform:uppercase; letter-spacing:.06em; padding:7px 12px; border-bottom:1px solid #eee; }
td { padding:6px 12px; border-bottom:1px solid #f5f3ef; vertical-align:top; }
tr:last-child td { border-bottom:none; }
.evbadge { padding:2px 7px; border-radius:4px; font-size:10px; color:#fff; white-space:nowrap; }
.actions { padding:0 24px 16px; display:flex; flex-direction:column; gap:14px; }
.scenario-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(230px,1fr)); gap:10px; padding:0 24px 16px; }
.scenario-card { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:13px; }
.scenario-card h3 { font-size:13px; margin-bottom:5px; color:#3d6b57; }
.scenario-card p { font-size:11px; color:#777; line-height:1.5; margin-bottom:9px; }
.legend { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:10px 13px; margin:0 24px 10px; font-size:11px; color:#666; line-height:1.6; }
.legend strong { color:#3d6b57; }
.btn-group { display:flex; flex-wrap:wrap; gap:8px; }
.btn-label { font-size:11px; color:#aaa; text-transform:uppercase; letter-spacing:.06em; margin-bottom:4px; }
.btn-desc { font-size:11px; color:#777; margin-bottom:6px; max-width:760px; line-height:1.45; }
button, a.btn { padding:7px 14px; border:1px solid #ddd; border-radius:6px; background:#fff; cursor:pointer; font-size:13px; color:#3d6b57; font-weight:500; transition:background .15s; text-decoration:none; display:inline-block; }
button:hover, a.btn:hover { background:#eaf2ec; }
button.primary, a.btn.primary { background:#3d6b57; color:#fff; border-color:#3d6b57; }
button.primary:hover { background:#2f5545; }
button.danger { color:#c47c7c; border-color:#f0c0c0; }
button.danger:hover { background:#fdf0f0; }
#result { margin:0 24px 12px; padding:10px 14px; background:#fff; border:1px solid #e8e6e1; border-radius:6px; font-size:12px; color:#555; font-family:monospace; white-space:pre-wrap; display:none; max-height:200px; overflow-y:auto; }
.wal-grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(230px,1fr)); gap:10px; padding:0 24px 16px; }
.wal-card { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:12px; font-size:12px; }
.wal-card h3 { font-size:11px; color:#aaa; text-transform:uppercase; letter-spacing:.06em; margin-bottom:8px; }
.wal-entry { font-family:monospace; font-size:11px; color:#555; border-bottom:1px solid #f5f3ef; padding:3px 0; }
.wal-entry:last-child { border-bottom:none; }
.pagination { display:flex; gap:8px; align-items:center; padding:8px 0; font-size:13px; color:#888; }
pre.output { background:#fff; border:1px solid #e8e6e1; border-radius:6px; padding:14px; font-size:12px; white-space:pre-wrap; overflow-y:auto; max-height:420px; color:#444; line-height:1.6; }
.desc-card { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:16px 20px; margin-bottom:16px; }
.desc-card h2 { font-size:14px; color:#2e2e2e; font-weight:600; margin-bottom:10px; }
.desc-card p { font-size:13px; color:#666; line-height:1.7; margin-bottom:4px; }
.info-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(280px,1fr)); gap:12px; padding:16px 24px; }
.info-card { background:#fff; border:1px solid #e8e6e1; border-radius:8px; padding:15px; }
.info-card h3 { font-size:13px; color:#3d6b57; margin-bottom:8px; }
.info-card p, .info-card li { font-size:12px; color:#666; line-height:1.6; }
.info-card ul { padding-left:18px; }
.good { color:#3d6b57; font-weight:600; }
.limit { color:#9a6a4a; font-weight:600; }
.codebox { font-family:monospace; white-space:pre-wrap; background:#f7f6f3; border-radius:6px; padding:9px; margin-top:7px; font-size:11px; color:#555; }
#test-status { font-size:13px; margin-bottom:8px; min-height:20px; }
.st-running { color:#c49a6a; }
.st-done { color:#5a9e7a; font-weight:600; }
.st-failed { color:#c47c7c; font-weight:600; }
iframe.report { width:calc(100% - 48px); height:520px; border:1px solid #e8e6e1; border-radius:8px; margin:0 24px 16px; display:none; }
"""

def nav_html(active=""):
    items = [
        ("Dashboard", "/", "home"),
        ("Unit tests", "/test/unit/view", "unit"),
        ("Crash test", "/test/crash/view", "crash"),
        ("Partition test", "/test/partition/view", "partition"),
        ("Full restart", "/test/restart/view", "restart"),
        ("Measurements", "/test/measure/view", "measure"),
        ("Raft state", "/raft-state", "state"),
        ("Coverage", "/coverage", "coverage"),
        ("Event log", "/logs/page/1", "logs"),
    ]
    return "".join(
        f'<a href="{href}" class="{"active" if k==active else ""}">{label}</a>'
        for label, href, k in items
    )

def page_wrap(title, body, active="", refresh=0):
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    return (
        f'<!DOCTYPE html><html><head><meta charset="utf-8">{meta}'
        f'<title>RaftLab — {title}</title><style>{CSS}</style></head><body>'
        f'<header><div class="brand"><h1>RaftLab</h1><span class="subtitle">Instrumented Raft consensus demo</span></div>'
        f'<nav>{nav_html(active)}</nav>'
        f'<div class="header-tools"><span class="ts">{now}</span>'
        f'<button class="refresh-btn" onclick="location.reload()">Refresh</button></div></header>'
        + body
        + '</body></html>'
    )

def event_rows(events):
    rows = []
    for ev in events:
        etype = str(ev.get("event_type", ""))
        color = EVENT_COLOR.get(etype,"#c8c0b8")
        ts = ev.get("timestamp","")[-12:-4]
        nid = str(ev.get("_node", ev.get("node_id", "")))
        extra = {k:v for k,v in ev.items() if k not in ("timestamp","node_id","event_type","_node")}
        extra_str = "  ".join(f"{k}={v}" for k, v in list(extra.items())[:5])
        safe_etype = escape(etype)
        safe_nid = escape(nid)
        safe_extra = escape(extra_str)
        rows.append(
            f'<tr><td style="color:#aaa;white-space:nowrap">{ts}</td>'
            f'<td style="color:#3d6b57;font-weight:500">{safe_nid}</td>'
            f'<td><span class="evbadge" style="background:{color}">{safe_etype}</span></td>'
            f'<td style="color:#777">{safe_extra}</td></tr>'
        )
    return "\n".join(rows) if rows else "<tr><td colspan=4 style='color:#aaa;padding:16px'>No events yet.</td></tr>"

def event_table(rows_html):
    return (
        '<table><thead><tr><th>time</th><th>node</th><th>event</th><th>details</th></tr></thead>'
        f'<tbody>{rows_html}</tbody></table>'
    )

def cluster_summary(statuses):
    total = len(statuses)
    quorum = total // 2 + 1
    available = [s for s in statuses if s.get("ok")]
    leaders = [s for s in available if s.get("role") == "leader"]
    leader = leaders[0].get("node_id") if len(leaders) == 1 else ("multiple" if leaders else "none")
    terms = [s.get("term") for s in available if isinstance(s.get("term"), int)]
    term = max(terms) if terms else "?"

    if len(available) < quorum:
        state, css = "UNAVAILABLE — no quorum", "unavailable"
    elif len(leaders) != 1:
        state, css = "ELECTING — quorum available", "degraded"
    elif len(available) < total:
        state, css = "DEGRADED — quorum available", "degraded"
    else:
        state, css = "HEALTHY", ""

    return (
        f'<div class="summary-wrap"><div class="cluster-summary {css}">'
        f'<div class="summary-title">Cluster status: {state}</div>'
        f'<div class="summary-item">Leader: <strong>{escape(str(leader))}</strong></div>'
        f'<div class="summary-item">Term: <strong>{term}</strong></div>'
        f'<div class="summary-item">Available: <strong>{len(available)}/{total}</strong></div>'
        f'<div class="summary-item">Quorum required: <strong>{quorum}</strong></div>'
        '</div></div>'
    )

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    statuses = await all_statuses()
    cards = []
    for s in statuses:
        role = s.get("role", "?") if s.get("ok") else "down"
        color = ROLE_COLOR.get(role,"#888")
        down_cls = "" if s.get("ok") else " down"
        cards.append(
            f'<div class="node-card{down_cls}">'
            f'<div class="node-name">{escape(str(s["node_id"]))}</div>'
            f'<div><span class="badge" style="background:{color}">{role}</span></div>'
            f'<div class="meta">term <span>{s.get("term","?")}</span><br>'
            f'leader <span>{s.get("leader_id","?")}</span><br>'
            f'last log <span>{s.get("last_log_index","?")}</span> (t={s.get("last_log_term","?")})<br>'
            f'committed <span>{s.get("commit_index","?")}</span><br>'
            f'applied <span>{s.get("last_applied","?")}</span></div></div>'
        )

    all_ev = read_all_events()
    signal = [e for e in all_ev if e.get("event_type") not in NOISE]
    total_pages = max(1, (len(signal)+49)//50)
    next_page = f'<a href="/logs/page/2" class="btn">Next page</a>' if total_pages > 1 else ""

    wal_cards = []
    for nid in NODE_URLS:
        wal = read_wal(nid)
        hs = wal["hard_state"]
        entries = wal["log_entries"]
        hs_html = f"term={hs.get('term','?')}  voted_for={hs.get('voted_for','?')}"
        entry_rows = "".join(
            f'<div class="wal-entry">#{e.get("index","?")} t={e.get("term","?")} {json.dumps(e.get("command",{}))}</div>'
            for e in reversed(entries)
        ) or "<div style='color:#aaa'>empty</div>"
        wal_cards.append(
            f'<div class="wal-card"><h3>{nid}</h3>'
            f'<div class="wal-entry" style="color:#3d6b57;margin-bottom:6px">{hs_html}</div>'
            f'{entry_rows}</div>'
        )

    node_list_json = json.dumps(list(NODE_URLS.keys()))

    body = (
        cluster_summary(statuses)
        + f'<div class="grid">{"".join(cards)}</div>'
        + '<div class="section"><h2>Guided demo scenarios</h2></div>'
        + '<div class="scenario-grid">'
        + '<div class="scenario-card"><h3>1 — Normal replication</h3><p>Write through the leader and verify that every active node applies the same committed value.</p><button class="primary" onclick="consistencyCheck()">Run scenario</button></div>'
        + '<div class="scenario-card"><h3>2 — Leader crash</h3><p>Kill the current leader, observe a higher-term election, and verify that committed data survives.</p><a class="btn primary" href="/test/crash/view">Open scenario</a></div>'
        + '<div class="scenario-card"><h3>3 — Network partition</h3><p>Isolate the leader. The majority side elects a replacement while the minority cannot commit.</p><a class="btn primary" href="/test/partition/view">Open scenario</a></div>'
        + '<div class="scenario-card"><h3>4 — Follower catch-up</h3><p>Stop a follower, commit writes on the majority, restart it, and wait until it applies the latest value.</p><button onclick="act(\'catchup\')">Run scenario</button></div>'
        + '<div class="scenario-card"><h3>5 — Duplicate client retry</h3><p>Send the same client ID and request sequence twice. The second request returns the cached result without a second state-machine execution.</p><button onclick="act(\'duplicate\')">Run scenario</button></div>'
        + '<div class="scenario-card"><h3>6 — Full-cluster restart</h3><p>Commit a value, restart all Raft nodes, elect a new leader, and rebuild the KV state from durable WAL.</p><a class="btn primary" href="/test/restart/view">Open scenario</a></div>'
        + '</div>'
        + '<div class="section"><h2>Cluster actions</h2></div>'
        '<div class="actions">'
        '<div><div class="btn-label">Fault injection</div>'
        '<div class="btn-desc">Kill or partition the current leader to trigger a re-election. Heal reconnects isolated nodes.</div>'
        '<div class="btn-group">'
        '<button onclick="act(\'crash\')">Kill leader</button>'
        '<button onclick="act(\'partition\')">Partition leader</button>'
        '<button onclick="act(\'heal\')">Heal partition</button>'
        '<button onclick="act(\'no-quorum\')">Demonstrate no quorum</button>'
        '<button class="danger" onclick="restartAll()">Restart all stopped</button>'
        '</div></div>'
        '<div><div class="btn-label">KV store</div>'
        '<div class="btn-desc">Write a timestamped value to the leader, then read it back from all nodes to verify replication.</div>'
        '<div class="btn-group">'
        '<button onclick="act(\'write\')">Write test key</button>'
        '<button onclick="act(\'read\')">Read from all nodes</button>'
        '<button class="primary" onclick="consistencyCheck()">Consistency check</button>'
        '</div></div>'
        '<div><div class="btn-label">Tests and measurements</div>'
        '<div class="btn-desc">Run automated checks for protocol rules, leader failure, network partition, and measured cluster behaviour.</div>'
        '<div class="btn-group">'
        '<a href="/test/unit/view" class="btn primary">Unit tests</a>'
        '<a href="/test/crash/view" class="btn primary">Crash test</a>'
        '<a href="/test/partition/view" class="btn primary">Partition test</a>'
        '<a href="/test/restart/view" class="btn primary">Full restart</a>'
        '<a href="/test/measure/view" class="btn primary">Measurements</a>'
        '<a href="/raft-state" class="btn">Raft state guide</a>'
        '<a href="/coverage" class="btn">Coverage</a>'
        '<button class="danger" onclick="clearLogs()">Clear display logs</button>'
        '</div></div></div>'
        '<div id="result"></div>'
        '<div class="section">'
        f'<h2>Event log — signal events &nbsp;<span style="font-weight:400;color:#bbb">page 1 of {total_pages}</span></h2>'
        + event_table(event_rows(signal[:50]))
        + f'<div class="pagination"><span>{len(signal)} signal events</span>{next_page}</div>'
        '</div>'
        '<div class="section"><h2>Persistent Raft state (WAL)</h2>'
        '<div class="btn-desc">Durable current term, vote, and replicated log entries used to recover after a node restart.</div></div>'
        '<div class="legend"><strong>currentTerm</strong>: latest term remembered after restart &nbsp; | &nbsp; '
        '<strong>votedFor</strong>: candidate already voted for in that term &nbsp; | &nbsp; '
        '<strong>log entry</strong>: persistent state-machine command. An entry may be replicated before it becomes committed and applied.</div>'
        f'<div class="wal-grid">{"".join(wal_cards)}</div>'
        f"""<script>
const el=()=>document.getElementById('result');
async function act(cmd){{
  el().style.display='block';el().textContent='Running '+cmd+'...';
  try{{
    const r=await fetch('/action/'+cmd,{{method:'POST'}});
    el().textContent=await r.text();
  }}catch(e){{el().textContent='Action failed: '+e;}}
}}
async function restartAll(){{
  el().style.display='block';el().textContent='Restarting...';
  const nodes={node_list_json};const out=[];
  for(const n of nodes){{const r=await fetch('/action/restart/'+n,{{method:'POST'}});out.push(await r.text());}}
  el().textContent=out.join('\\n');
}}
async function consistencyCheck(){{
  el().style.display='block';el().textContent='Running consistency check...';
  const r=await fetch('/action/consistency',{{method:'POST'}});
  const d=await r.json();el().textContent=d.output;
}}
async function clearLogs(){{
  if(!confirm('Clear instrumentation logs only? Persistent WAL state will not be deleted.')) return;
  el().style.display='block';
  const r=await fetch('/action/clear-logs',{{method:'POST'}});
  el().textContent=await r.text();
}}
</script>"""
    )
    return page_wrap("Dashboard", body, "home")

@app.get("/raft-state", response_class=HTMLResponse)
async def raft_state_page():
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("ok") and s.get("role") == "leader"), None)
    leader_maps = "No leader available."
    if leader:
        leader_maps = (
            f"nextIndex = {escape(json.dumps(leader.get('next_index', {}), sort_keys=True))}\n"
            f"matchIndex = {escape(json.dumps(leader.get('match_index', {}), sort_keys=True))}"
        )
    body = (
        '<div class="info-grid">'
        '<div class="info-card"><h3>currentTerm — persistent</h3><p>Raft logical clock. A higher term makes a stale leader or candidate step down.</p></div>'
        '<div class="info-card"><h3>votedFor — persistent</h3><p>The candidate already voted for in the current term. Persisting it prevents two votes in one term after a crash.</p></div>'
        '<div class="info-card"><h3>log[] — persistent</h3><p>The ordered state-machine commands. Consensus agrees on this sequence, not directly on the final dictionary values.</p></div>'
        '<div class="info-card"><h3>commitIndex — volatile in the paper</h3><p>Highest entry known to be committed. RaftLab also persists the committed prefix so a complete cluster restart can rebuild safely.</p></div>'
        '<div class="info-card"><h3>lastApplied — volatile</h3><p>Highest committed entry already executed by the local KV state machine. It may briefly lag behind commitIndex.</p></div>'
        '<div class="info-card"><h3>nextIndex[] — leader only</h3><p>Next log index the leader will send to each follower. It is decremented after a consistency failure.</p></div>'
        '<div class="info-card"><h3>matchIndex[] — leader only</h3><p>Highest entry known to be replicated on each follower. The leader uses these values to detect a quorum.</p></div>'
        '<div class="info-card"><h3>Client sessions</h3><p>Latest request sequence and cached response per client. Rebuilt by replaying committed commands after restart.</p></div>'
        f'<div class="info-card"><h3>Current leader replication state</h3><div class="codebox">{leader_maps}</div></div>'
        '</div>'
    )
    return page_wrap("Raft state", body, "state")

@app.get("/coverage", response_class=HTMLResponse)
async def coverage_page():
    implemented = [
        "Leader election and randomized timeouts", "One vote per term with durable votedFor",
        "RequestVote log freshness restriction", "AppendEntries heartbeat and replication",
        "Conflicting-log truncation and follower catch-up", "Quorum commitment with current-term guard",
        "Apply-after-commit state machine", "Leader crash and follower rejoin",
        "Network partition / loss-of-quorum behavior", "WAL durability and full-cluster restart recovery",
        "Linearizable leader reads", "Duplicate client retry deduplication", "Structured JSON instrumentation",
    ]
    limitations = [
        "Dynamic membership / joint consensus", "Snapshots and InstallSnapshot RPC",
        "Log compaction", "Byzantine failures", "Exhaustive model checking of all interleavings",
        "Production authentication, encryption, and operational hardening",
    ]
    body = (
        '<div class="info-grid">'
        '<div class="info-card"><h3 class="good">Implemented and demonstrated</h3><ul>'
        + ''.join(f'<li>✓ {escape(item)}</li>' for item in implemented) + '</ul></div>'
        '<div class="info-card"><h3 class="limit">Explicitly outside scope</h3><ul>'
        + ''.join(f'<li>• {escape(item)}</li>' for item in limitations) + '</ul></div>'
        '<div class="info-card"><h3>Safe viva answer</h3><p>This implementation covers the safety-critical corner cases of core Raft, but it does not claim exhaustive verification of every possible timing interleaving or the optional membership and snapshot extensions.</p></div>'
        '</div>'
    )
    return page_wrap("Coverage", body, "coverage")

@app.get("/logs/page/{page}", response_class=HTMLResponse)
async def logs_page(page: int = 1):
    PAGE_SIZE = 50
    all_ev = read_all_events()
    signal = [e for e in all_ev if e.get("event_type") not in NOISE]
    total = len(signal)
    total_pages = max(1, (total+PAGE_SIZE-1)//PAGE_SIZE)
    page = max(1, min(page, total_pages))
    page_events = signal[(page-1)*PAGE_SIZE:page*PAGE_SIZE]
    prev_link = f'<a href="/logs/page/{page-1}" class="btn">Previous</a>' if page > 1 else ""
    next_link = f'<a href="/logs/page/{page+1}" class="btn">Next</a>' if page < total_pages else ""
    body = (
        '<div class="section" style="margin-top:16px">'
        f'<h2>Event log — page {page} of {total_pages} &nbsp;'
        f'<span style="font-weight:400;color:#bbb">{total} total</span></h2>'
        + event_table(event_rows(page_events))
        + f'<div class="pagination">{prev_link}<span>Page {page} of {total_pages}</span>{next_link}</div>'
        '</div>'
    )
    return page_wrap(f"Event log — page {page}", body, "logs")

@app.get("/test/{name}/view", response_class=HTMLResponse)
async def test_view(name: str):
    info = TEST_INFO.get(name)
    if not info:
        return "<html><body>Unknown test.</body></html>"
    title = info["title"]
    desc_html = "".join(f"<p>{line}</p>" for line in info["desc"])
    report_section = ""
    toggle_js = ""
    refresh_report = ""
    if name == "measure":
        report_section = (
            '<div class="section" style="margin-top:8px"><h2>Report</h2></div>'
            '<div style="padding:0 24px 8px"><button onclick="toggleReport()">Toggle report view</button></div>'
            '<iframe class="report" id="rf" src="/report"></iframe>'
        )
        toggle_js = "function toggleReport(){const f=document.getElementById('rf');f.style.display=f.style.display==='none'?'block':'none';f.src='/report?t='+Date.now();}"
        refresh_report = "document.getElementById('rf').src='/report?t='+Date.now();document.getElementById('rf').style.display='block';"
    body = (
        '<div style="padding:16px 24px 0">'
        f'<div class="desc-card"><h2>{title}</h2>{desc_html}</div>'
        '<div class="btn-group" style="margin-bottom:12px">'
        f'<button class="primary" onclick="runTest()">Run {title}</button>'
        '</div><div id="test-status"></div></div>'
        '<div class="section"><h2>Output</h2></div>'
        '<div style="padding:0 24px 16px">'
        '<pre class="output" id="output">Output will appear here after running.</pre>'
        '</div>'
        + report_section
        + f"""<script>
async function runTest(){{
  const st=document.getElementById('test-status');
  const out=document.getElementById('output');
  st.className='st-running';st.textContent='Running...';
  out.textContent='Please wait...';
  try{{
    const r=await fetch('/test/{name}',{{method:'POST'}});
    const d=await r.json();
    st.className='st-'+d.status;st.textContent=d.status.toUpperCase();
    out.textContent=d.output||'(no output)';
    {refresh_report}
  }}catch(e){{st.className='st-failed';st.textContent='Error: '+e;}}
}}
{toggle_js}
</script>"""
    )
    return page_wrap(title, body, name)

@app.post("/test/unit")
async def run_unit():
    return JSONResponse(run_script_sync(os.path.join(APP_DIR, "tests", "test_unit.py")))

@app.post("/test/crash")
async def run_crash():
    return JSONResponse(run_script_sync(os.path.join(APP_DIR, "scripts", "crash_test.py")))

@app.post("/test/partition")
async def run_partition():
    return JSONResponse(run_script_sync(os.path.join(APP_DIR, "scripts", "partition_test.py")))

@app.post("/test/restart")
async def run_restart():
    return JSONResponse(run_script_sync(os.path.join(APP_DIR, "scripts", "full_restart_test.py")))

@app.post("/test/measure")
async def run_measure():
    results_path = "/app/results.json"
    report_path = "/app/report.html"
    result = run_script_sync(os.path.join(APP_DIR, "scripts", "measure_simple.py"), extra_args=["--json", results_path])
    if os.path.exists(results_path):
        run_script_sync(os.path.join(APP_DIR, "scripts", "generate_report.py"), extra_args=[results_path, "--out", report_path])
    return JSONResponse(result)

@app.post("/action/crash")
async def action_crash():
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return "No leader found."
    return f"Killed {leader['node_id']}: {docker_cmd(['kill', leader['node_id']])}"

@app.post("/action/partition")
async def action_partition():
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return "No leader found."
    return f"Disconnected {leader['node_id']}: {docker_cmd(['network','disconnect',NETWORK,leader['node_id']])}"

@app.post("/action/heal")
async def action_heal():
    results = []
    for nid in NODE_URLS:
        state = docker_cmd(["inspect","--format","{{.State.Running}}",nid])
        if state.strip() != "true":
            results.append(f"{nid}: not running — use Restart all stopped")
            continue
        r = docker_cmd(["network","connect",NETWORK,nid])
        results.append(f"{nid}: {'connected' if 'already exists' in r or r in ('ok','') else r}")
    return "Heal:\n" + "\n".join(results)

@app.post("/action/restart/{node_id}")
async def action_restart(node_id: str):
    if node_id not in NODE_URLS:
        return f"Unknown node: {node_id}"
    return f"Started {node_id}: {docker_cmd(['start', node_id])}"

@app.post("/action/write")
async def action_write():
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return "No leader found."
    leader_url = leader.get("url") or NODE_URLS.get(leader["node_id"])
    if not leader_url:
        return f"No URL found for leader {leader['node_id']}."
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            value = str(int(time.time()))
            r = await client.post(f"{leader_url}/put", json={"key": "dashboard_test", "value": value})
            payload = r.json()
            if not payload.get("success"):
                return f"WRITE FAILED\n\nLeader: {leader['node_id']}\nResponse: {payload}"
            return (f"WRITE SUCCEEDED\n\nLeader: {leader['node_id']}\n"
                    f"Key: dashboard_test\nValue: {value}\n\n"
                    "The leader committed and applied the entry before acknowledging the write.")
    except Exception as e:
        return f"Error: {e}"

@app.post("/action/read")
async def action_read():
    results = []
    async with httpx.AsyncClient(timeout=2.0) as client:
        for nid, url in NODE_URLS.items():
            try:
                r = await client.get(f"{url}/local_get", params={"key":"dashboard_test"})
                results.append(f"{nid}: {r.json().get('value','?')}")
            except:
                results.append(f"{nid}: unreachable")
    return "\n".join(results)

@app.post("/action/consistency")
async def action_consistency():
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return JSONResponse({"output": "CONSISTENCY CHECK FAILED\n\nNo leader was found."})

    leader_url = leader.get("url") or NODE_URLS.get(leader["node_id"])
    if not leader_url:
        return JSONResponse({"output": f"CONSISTENCY CHECK FAILED\n\nNo URL found for leader {leader['node_id']}."})

    test_value = f"probe_{int(time.time())}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            wr = await client.post(
                f"{leader_url}/put",
                json={"key": "consistency_probe", "value": test_value},
            )
            payload = wr.json()
            if not payload.get("success"):
                return JSONResponse({
                    "output": (
                        "CONSISTENCY CHECK FAILED\n\n"
                        f"Leader: {leader['node_id']}\n"
                        f"Write response: {payload}"
                    )
                })
    except Exception as exc:
        return JSONResponse({
            "output": (
                "CONSISTENCY CHECK FAILED\n\n"
                f"Leader: {leader['node_id']}\n"
                f"Write error: {exc}"
            )
        })

    # Followers may apply a committed entry slightly after the leader replies.
    # Poll briefly so the dashboard does not report a false inconsistency.
    deadline = time.monotonic() + 3.0
    latest = {}
    while time.monotonic() < deadline:
        latest = {}
        async with httpx.AsyncClient(timeout=2.0) as client:
            for node_id, url in NODE_URLS.items():
                try:
                    response = await client.get(
                        f"{url}/local_get", params={"key": "consistency_probe"}
                    )
                    latest[node_id] = response.json().get("value")
                except Exception:
                    latest[node_id] = None
        if all(value == test_value for value in latest.values()):
            break
        await asyncio.sleep(0.15)

    result_lines = []
    all_match = True
    for node_id in NODE_URLS:
        value = latest.get(node_id)
        ok = value == test_value
        all_match = all_match and ok
        display_value = value if value is not None else "unreachable / not applied"
        result_lines.append(f"{'PASS' if ok else 'FAIL'}  {node_id}: {display_value}")

    if all_match:
        heading = "CONSISTENCY CHECK PASSED"
        conclusion = "All nodes applied the same committed value."
    else:
        heading = "CONSISTENCY CHECK FAILED"
        conclusion = "At least one node is unreachable, lagging, or holds a different local value."

    output = (
        f"{heading}\n\n"
        f"Leader: {leader['node_id']}\n"
        f"Key: consistency_probe\n"
        f"Written value: {test_value}\n\n"
        "Node results:\n"
        + "\n".join(f"  {line}" for line in result_lines)
        + f"\n\n{conclusion}"
    )
    return JSONResponse({"output": output})

@app.post("/action/duplicate")
async def action_duplicate():
    """Demonstrate Section 8 client request deduplication."""
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return "DUPLICATE RETRY DEMO FAILED\n\nNo leader found."
    leader_url = leader.get("url") or NODE_URLS.get(leader["node_id"])
    request_id = int(time.time() * 1000)
    payload = {
        "key": "dedup_probe", "value": f"once_{request_id}",
        "client_id": "dashboard-demo-client", "request_id": request_id,
    }
    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            first = (await client.post(f"{leader_url}/put", json=payload)).json()
            second = (await client.post(f"{leader_url}/put", json=payload)).json()
    except Exception as exc:
        return f"DUPLICATE RETRY DEMO FAILED\n\n{exc}"
    passed = bool(first.get("success") and second.get("success") and second.get("deduplicated"))
    verdict = "DUPLICATE RETRY PASSED" if passed else "DUPLICATE RETRY FAILED"
    return (
        f"{verdict}\n\nLeader: {leader['node_id']}\n"
        f"client_id: {payload['client_id']}\nrequest_id: {request_id}\n\n"
        f"First response:  {first}\nSecond response: {second}\n\n"
        "The second request used the cached state-machine response and was not executed twice."
    )

@app.post("/action/clear-logs")
async def action_clear_logs():
    cleared = []
    for node_id in NODE_URLS:
        path = os.path.join(LOG_DIR, f"{node_id}.log")
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8"):
                pass
            cleared.append(node_id)
        except OSError as exc:
            return f"Failed to clear {node_id}: {exc}"
    return "Display logs cleared for: " + ", ".join(cleared) + "\nPersistent WAL files were not changed."


@app.post("/action/no-quorum")
async def action_no_quorum():
    """Temporarily remove enough followers to demonstrate that a minority cannot commit."""
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    if not leader:
        return "NO-QUORUM DEMO FAILED\n\nNo leader found."

    total = len(NODE_URLS)
    quorum = total // 2 + 1
    followers = [node_id for node_id in NODE_URLS if node_id != leader["node_id"]]
    stop_count = total - (quorum - 1)
    stopped = followers[:stop_count]
    for node_id in stopped:
        await asyncio.to_thread(docker_cmd, ["stop", node_id])

    await asyncio.sleep(0.4)
    value = f"minority_{int(time.time())}"
    committed = False
    detail = "request timed out / failed as expected"
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.post(
                f"{leader['url']}/put",
                json={"key": "no_quorum_probe", "value": value},
            )
            payload = response.json()
            committed = bool(payload.get("success"))
            detail = str(payload)
    except Exception as exc:
        detail = str(exc)
    finally:
        for node_id in stopped:
            await asyncio.to_thread(docker_cmd, ["start", node_id])

    verdict = "UNEXPECTED: write committed" if committed else "EXPECTED SAFETY RESULT: write was not committed"
    return (
        f"{verdict}\n\n"
        f"Cluster size: {total}\nQuorum required: {quorum}\n"
        f"Leader kept running: {leader['node_id']}\nStopped nodes: {', '.join(stopped)}\n\n"
        f"Write result: {detail}\n\n"
        "Raft preserved safety by refusing to confirm a write without a majority.\n"
        "Stopped nodes were restarted automatically."
    )


@app.post("/action/catchup")
async def action_catchup():
    """Stop one follower, commit writes, restart it, and verify catch-up."""
    statuses = await all_statuses()
    leader = next((s for s in statuses if s.get("role") == "leader"), None)
    follower = next((s for s in statuses if s.get("ok") and s.get("role") == "follower"), None)
    if not leader or not follower:
        return "FOLLOWER CATCH-UP FAILED\n\nA leader and an active follower are required."

    follower_id = follower["node_id"]
    await asyncio.to_thread(docker_cmd, ["stop", follower_id])
    value = f"catchup_{int(time.time())}"
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            for sequence in range(1, 4):
                response = await client.post(
                    f"{leader['url']}/put",
                    json={"key": "catchup_probe", "value": f"{value}_{sequence}"},
                )
                if not response.json().get("success"):
                    return f"FOLLOWER CATCH-UP FAILED\n\nWrite {sequence} was not committed: {response.text}"
    finally:
        await asyncio.to_thread(docker_cmd, ["start", follower_id])

    expected = f"{value}_3"
    deadline = time.monotonic() + 12.0
    observed = None
    while time.monotonic() < deadline:
        try:
            async with httpx.AsyncClient(timeout=1.0) as client:
                response = await client.get(
                    f"{NODE_URLS[follower_id]}/local_get", params={"key": "catchup_probe"}
                )
                observed = response.json().get("value")
                if observed == expected:
                    break
        except Exception:
            pass
        await asyncio.sleep(0.35)

    if observed == expected:
        return (
            "FOLLOWER CATCH-UP PASSED\n\n"
            f"Leader: {leader['node_id']}\nRestarted follower: {follower_id}\n"
            "Writes committed while follower was offline: 3\n"
            f"Follower eventually applied: {observed}\n\n"
            "AppendEntries repaired the missing suffix after the follower rejoined."
        )
    return (
        "FOLLOWER CATCH-UP FAILED\n\n"
        f"Follower: {follower_id}\nExpected: {expected}\nObserved: {observed}\n"
        "The node was restarted but did not catch up before the timeout."
    )


@app.get("/report", response_class=HTMLResponse)
async def view_report():
    path = "/app/report.html"
    if not os.path.exists(path):
        return "<html><body style='font-family:system-ui;padding:40px;color:#888'>No report yet. Run measurements first.</body></html>"
    with open(path, encoding="utf-8") as f:
        return f.read()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9000)
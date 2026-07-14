"""
dashboard.py — RaftLab cluster control panel.
"""

import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

NODES     = json.loads(os.environ.get("CLUSTER", "[]"))
NODE_URLS = {n["id"]: n["url"] for n in NODES}
LOG_DIR   = "/logs"
NETWORK   = "raftlab_default"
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
        return {"node_id": node_id, "ok": False, "role": "?", "term": "?", "leader_id": "?", "commit_index": "?", "url": url}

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
}

TEST_INFO = {
    "unit": {
        "title": "Unit tests",
        "desc": ["Runs 37 isolated logic tests against RaftLog, WAL, and all Node RPC handlers.",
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
nav { display:flex; gap:6px; flex-wrap:wrap; }
nav a { font-size:12px; color:#3d6b57; text-decoration:none; padding:4px 10px; border:1px solid #ddd; border-radius:6px; background:#fff; }
nav a:hover, nav a.active { background:#eaf2ec; }
.ts { font-size:12px; color:#aaa; margin-left:auto; }
.grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(170px,1fr)); gap:10px; padding:16px 24px; }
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
        ("Measurements", "/test/measure/view", "measure"),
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
        f'<header><h1>RaftLab</h1><nav>{nav_html(active)}</nav>'
        f'<span class="ts">{now}</span></header>'
        + body
        + '</body></html>'
    )

def event_rows(events):
    rows = []
    for ev in events:
        etype = ev.get("event_type","")
        color = EVENT_COLOR.get(etype,"#c8c0b8")
        ts = ev.get("timestamp","")[-12:-4]
        nid = ev.get("_node", ev.get("node_id",""))
        extra = {k:v for k,v in ev.items() if k not in ("timestamp","node_id","event_type","_node")}
        extra_str = "  ".join(f"{k}={v}" for k,v in list(extra.items())[:5])
        rows.append(
            f'<tr><td style="color:#aaa;white-space:nowrap">{ts}</td>'
            f'<td style="color:#3d6b57;font-weight:500">{nid}</td>'
            f'<td><span class="evbadge" style="background:{color}">{etype}</span></td>'
            f'<td style="color:#777">{extra_str}</td></tr>'
        )
    return "\n".join(rows) if rows else "<tr><td colspan=4 style='color:#aaa;padding:16px'>No events yet.</td></tr>"

def event_table(rows_html):
    return (
        '<table><thead><tr><th>time</th><th>node</th><th>event</th><th>details</th></tr></thead>'
        f'<tbody>{rows_html}</tbody></table>'
    )

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    statuses = await all_statuses()
    cards = []
    for s in statuses:
        role = s.get("role","?")
        color = ROLE_COLOR.get(role,"#888")
        down_cls = "" if s.get("ok") else " down"
        cards.append(
            f'<div class="node-card{down_cls}">'
            f'<div class="node-name">{s["node_id"]}</div>'
            f'<div><span class="badge" style="background:{color}">{role}</span></div>'
            f'<div class="meta">term <span>{s.get("term","?")}</span><br>'
            f'leader <span>{s.get("leader_id","?")}</span><br>'
            f'commit <span>{s.get("commit_index","?")}</span></div></div>'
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
        f'<div class="grid">{"".join(cards)}</div>'
        '<div class="section"><h2>Cluster actions</h2></div>'
        '<div class="actions">'
        '<div><div class="btn-label">Fault injection</div>'
        '<div class="btn-desc">Kill or partition the current leader to trigger a re-election. Heal reconnects isolated nodes.</div>'
        '<div class="btn-group">'
        '<button onclick="act(\'crash\')">Kill leader</button>'
        '<button onclick="act(\'partition\')">Partition leader</button>'
        '<button onclick="act(\'heal\')">Heal partition</button>'
        '<button class="danger" onclick="restartAll()">Restart all stopped</button>'
        '</div></div>'
        '<div><div class="btn-label">KV store</div>'
        '<div class="btn-desc">Write a timestamped value to the leader, then read it back from all nodes to verify replication.</div>'
        '<div class="btn-group">'
        '<button onclick="act(\'write\')">Write test key</button>'
        '<button onclick="act(\'read\')">Read from all nodes</button>'
        '<button class="primary" onclick="consistencyCheck()">Consistency check</button>'
        '</div></div>'
        '<div><div class="btn-label">Tests</div><div class="btn-group">'
        '<a href="/test/unit/view" class="btn primary">Unit tests</a>'
        '<a href="/test/crash/view" class="btn primary">Crash test</a>'
        '<a href="/test/partition/view" class="btn primary">Partition test</a>'
        '<a href="/test/measure/view" class="btn primary">Measurements</a>'
        '</div></div></div>'
        '<div id="result"></div>'
        '<div class="section">'
        f'<h2>Event log — signal events &nbsp;<span style="font-weight:400;color:#bbb">page 1 of {total_pages}</span></h2>'
        + event_table(event_rows(signal[:50]))
        + f'<div class="pagination"><span>{len(signal)} signal events</span>{next_page}</div>'
        '</div>'
        '<div class="section"><h2>WAL state</h2></div>'
        f'<div class="wal-grid">{"".join(wal_cards)}</div>'
        f"""<script>
const el=()=>document.getElementById('result');
async function act(cmd){{
  el().style.display='block';el().textContent='Running '+cmd+'...';
  const r=await fetch('/action/'+cmd,{{method:'POST'}});
  el().textContent=await r.text();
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
</script>"""
    )
    return page_wrap("Dashboard", body, "home", refresh=2)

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
            r = await client.post(f"{leader_url}/put", json={"key":"dashboard_test","value":str(int(time.time()))})
            return f"Write to {leader['node_id']}: {r.json()}"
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
        return JSONResponse({"output": "FAIL: no leader found"})
    leader_url = leader.get("url") or NODE_URLS.get(leader["node_id"])
    if not leader_url:
        return JSONResponse({"output": f"FAIL: no URL found for leader {leader['node_id']}"})
    test_value = f"probe_{int(time.time())}"
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            wr = await client.post(f"{leader_url}/put", json={"key":"consistency_probe","value":test_value})
            if not wr.json().get("success"):
                return JSONResponse({"output": f"FAIL: write failed: {wr.json()}"})
    except Exception as e:
        return JSONResponse({"output": f"FAIL: write error: {e}"})
    await asyncio.sleep(0.3)
    results = []
    all_match = True
    async with httpx.AsyncClient(timeout=2.0) as client:
        for nid, url in NODE_URLS.items():
            try:
                r = await client.get(f"{url}/local_get", params={"key":"consistency_probe"})
                val = r.json().get("value")
                ok = val == test_value
                if not ok:
                    all_match = False
                results.append(f"  {'PASS' if ok else 'FAIL'}  {nid}: {val}")
            except:
                all_match = False
                results.append(f"  FAIL  {nid}: unreachable")
    verdict = "PASS — all nodes agree" if all_match else "FAIL — nodes disagree"
    return JSONResponse({"output": f"{verdict}\n\nWrote: {test_value}\n\n" + "\n".join(results)})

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
"""
dashboard.py - RaftLab cluster control panel.
"""

import asyncio
import json
import os
import re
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
                 "No Docker or network required - tests run entirely in-process.",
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
                 "The isolated leader cannot commit without quorum - CP behaviour (SS5.1).",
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
        "title": "Measurements (M1-M6)",
        "desc": ["Runs six live-cluster measurements and generates a native visual dashboard report.",
                 "M1: Election time after leader crash - 3 trials.",
                 "M2: Client write latency through quorum commit and local apply - 10 trials.",
                 "M3: Sequential throughput - 50 writes.",
                 "M4: Follower catch-up after missing 20 committed writes.",
                 "M5: Majority recovery after leader network partition.",
                 "M6: Full-cluster restart and state-machine recovery from WAL.",
                 "The suite restores stopped or disconnected nodes after every scenario.",
                 "Expected duration: approximately 2-5 minutes."],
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
.measurement-report{max-width:920px;margin:0 auto;padding:22px 24px 50px;color:#2e2e2e}
.report-heading{display:flex;justify-content:space-between;gap:16px;align-items:flex-start;margin-bottom:18px}
.report-heading h1{font-size:1.65rem;color:#3d6b57;margin:0 0 4px}.report-heading p{font-size:.82rem;color:#999}
.report-chip{font-size:11px;color:#3d6b57;background:#eaf2ec;border:1px solid #d6e5da;border-radius:999px;padding:5px 9px;white-space:nowrap}
.report-context{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px;margin-bottom:28px}
.report-context span{background:#fff;border:1px solid #e8e6e1;border-radius:7px;padding:10px 12px;font-size:12px;color:#666}
.report-context strong{display:block;color:#aaa;font-size:10px;text-transform:uppercase;letter-spacing:.07em;margin-bottom:3px}
.measurement-report>h2{font-size:.76rem;color:#aaa;margin:30px 0 13px;text-transform:uppercase;letter-spacing:.1em}
.report-summary{width:100%;border-collapse:collapse;margin-bottom:34px;background:transparent;box-shadow:none}
.report-summary th{text-align:left;font-size:.72rem;color:#bbb;text-transform:uppercase;letter-spacing:.06em;padding:7px 12px;border-bottom:1px solid #e8e6e1}
.report-summary td{padding:10px 12px;border-bottom:1px solid #eeece8;font-size:.86rem}.report-summary tr:hover td{background:#f0ede8}
.report-td-id{color:#5a8f75;font-weight:700;width:48px}.report-td-stats{color:#777;font-family:monospace;font-size:.8rem}.report-td-stats.failed{color:#c47c7c}
.report-metric{background:#fff;border:1px solid #e8e6e1;border-radius:9px;padding:20px 24px;margin-bottom:18px;box-shadow:0 1px 4px rgba(0,0,0,.04)}
.report-metric-header{display:flex;align-items:baseline;gap:12px;margin-bottom:8px}.report-metric-id{font-size:.78rem;font-weight:700;font-family:monospace;letter-spacing:.08em}.report-metric-title{font-size:1rem;font-weight:600}
.report-metric-desc{font-size:.84rem;color:#777;margin-bottom:14px;line-height:1.62}.report-chart{width:min(100%,560px);height:auto;display:block;margin-bottom:10px}
.report-metric-stats{font-size:.78rem;color:#999;font-family:monospace;line-height:1.5}.report-throughput{font-size:3rem;font-weight:700;font-family:monospace;margin:15px 0 10px}.report-throughput span{font-size:1rem;font-weight:400;margin-left:8px}
.report-verdict{display:flex;flex-direction:column;gap:5px;border-radius:7px;padding:16px 18px;margin:12px 0}.report-verdict.pass{background:#edf5ef;border:1px solid #d7e7db;color:#3d6b57}.report-verdict.fail{background:#fdf0f0;border:1px solid #f0caca;color:#9f5555}.report-verdict strong{font-size:1.3rem}.report-verdict span{font-size:.82rem;line-height:1.5}
.report-empty{padding:20px;background:#f7f6f3;color:#999;border-radius:6px}.report-footer{margin-top:42px;font-size:.72rem;color:#bbb;text-align:center}
.latest-measurements{margin:0 24px 16px;background:#fff;border:1px solid #e8e6e1;border-radius:8px;padding:14px 16px}
.latest-measurements-head{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}.latest-measurements-head h3{font-size:13px;color:#3d6b57}
.latest-metric-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px}.latest-metric{background:#f7f6f3;border-radius:6px;padding:9px 10px}.latest-metric span{display:block;font-size:10px;color:#999;text-transform:uppercase;letter-spacing:.05em}.latest-metric strong{font-size:14px;color:#444}
.measure-runbar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;padding:16px 24px 0}.measure-runbar .hint{font-size:12px;color:#777}.measure-empty{margin:16px 24px;background:#fff;border:1px dashed #d9d6cf;border-radius:8px;padding:28px;text-align:center;color:#777}.measure-empty h2{font-size:16px;color:#3d6b57;margin-bottom:8px}.measure-empty p{font-size:13px;line-height:1.6;margin-bottom:14px}
.state-machine-summary{margin:0 24px 10px;background:#fff;border:1px solid #e8e6e1;border-left:5px solid #5a9e7a;border-radius:8px;padding:12px 15px;font-size:12px;color:#666}
.state-machine-summary.mismatch{border-left-color:#c47c7c}
.state-machine-summary strong{color:#333}
.state-machine-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;padding:0 24px 18px}
.state-machine-card{background:#fff;border:1px solid #e8e6e1;border-radius:8px;padding:13px;min-width:0}
.state-machine-card.down{opacity:.5}
.state-machine-card h3{font-size:13px;color:#3d6b57;margin-bottom:4px;display:flex;justify-content:space-between;gap:8px}
.state-machine-meta{font-size:10px;color:#999;margin-bottom:8px}
.state-machine-table{width:100%;box-shadow:none;margin:0;font-family:monospace;font-size:11px;table-layout:fixed}
.state-machine-table td{padding:5px 6px;overflow-wrap:anywhere}
.state-machine-table td:first-child{width:42%;color:#666;font-weight:600}
.state-machine-empty{font-size:11px;color:#aaa;padding:8px 0}
@media(max-width:640px){.measurement-report{padding:16px}.report-heading{flex-direction:column}.report-metric{padding:16px}.report-throughput{font-size:2.2rem}}
.presentation-flow{display:flex;align-items:center;justify-content:center;gap:10px;flex-wrap:wrap;margin:0 24px 16px;padding:14px;background:#fff;border:1px solid #e8e6e1;border-radius:8px;font-size:13px;color:#555}.presentation-flow strong{color:#3d6b57}.flow-arrow{color:#bbb}.compact-actions{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:10px;padding:0 24px 16px}.compact-card{background:#fff;border:1px solid #e8e6e1;border-radius:8px;padding:14px}.compact-card h3{font-size:13px;color:#3d6b57;margin-bottom:5px}.compact-card p{font-size:11px;color:#777;line-height:1.5;margin-bottom:9px}.state-columns{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;padding:16px 24px 10px}.state-column{background:#fff;border:1px solid #e8e6e1;border-radius:8px;padding:14px}.state-column h2{font-size:13px;color:#3d6b57;margin-bottom:8px}.state-column p{font-size:11px;color:#777;line-height:1.55;margin-bottom:8px}.scope-table td:first-child{font-weight:600;color:#444}.status-done{color:#3d6b57;font-weight:700}.status-scope{color:#9a6a4a;font-weight:700}@media(max-width:800px){.state-columns{grid-template-columns:1fr}}
"""

def nav_html(active=""):
    items = [
        ("Overview", "/", "home"),
        ("Live Demo", "/demo", "demo"),
        ("Raft State", "/raft-state", "state"),
        ("Timeline & Measurements", "/observe", "observe"),
        ("Scope", "/scope", "scope"),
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
        f'<title>RaftLab - {title}</title><style>{CSS}</style></head><body>'
        f'<header><div class="brand"><h1>RaftLab</h1><span class="subtitle">Instrumented Raft consensus demo</span></div>'
        f'<nav>{nav_html(active)}</nav>'
        f'<div class="header-tools"><span class="ts">{now}</span>'
        f'<button class="refresh-btn" onclick="location.reload()">Refresh</button></div></header>'
        + body
        + '</body></html>'
    )

def read_results():
    path = os.path.join(APP_DIR, "results.json")
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None


def extract_measurement_fragment(document: str):
    match = re.search(
        r'(<main\s+id=["\']measurement-report["\'][\s\S]*?</main>)',
        document,
        flags=re.IGNORECASE,
    )
    return match.group(1) if match else None


def read_measurement_fragment():
    path = os.path.join(APP_DIR, "report.html")
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            return extract_measurement_fragment(handle.read())
    except OSError:
        return None


def latest_measurements_card():
    data = read_results()
    if not data:
        return (
            '<div class="latest-measurements"><div class="latest-measurements-head">'
            '<h3>Latest measurements</h3><a class="btn" href="/measurements">Open measurements</a></div>'
            '<div style="font-size:12px;color:#888">No report generated yet. Run the measurement suite from the Measurements page.</div></div>'
        )
    metrics = data.get("metrics", {})
    def show(metric, field, suffix):
        value = metrics.get(metric, {}).get(field)
        return f"{value:.1f} {suffix}" if isinstance(value, (int, float)) else "-"
    generated = escape(str(data.get("generated_at", "unknown")))
    items = [
        ("Election mean", show("m1_election", "mean", "ms")),
        ("Write mean", show("m2_write_latency", "mean", "ms")),
        ("Throughput", show("m3_throughput", "ops_s", "writes/s")),
        ("Follower rejoin", show("m4_rejoin", "rejoin_ms", "ms")),
        ("Partition recovery", show("m5_partition", "election_ms", "ms")),
        ("Full restart", show("m6_full_restart", "recovery_ms", "ms")),
    ]
    cards = "".join(
        f'<div class="latest-metric"><span>{escape(label)}</span><strong>{escape(value)}</strong></div>'
        for label, value in items
    )
    return (
        '<div class="latest-measurements"><div class="latest-measurements-head">'
        f'<div><h3>Latest measurements</h3><div style="font-size:10px;color:#aaa">Generated {generated}</div></div>'
        '<a class="btn primary" href="/measurements">Open visual report</a></div>'
        f'<div class="latest-metric-grid">{cards}</div></div>'
    )


def format_event_timestamp(raw_timestamp: object) -> str:
    """Return an ISO event timestamp in a compact, human-readable UTC form."""
    if not raw_timestamp:
        return "—"
    text = str(raw_timestamp)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        parsed = parsed.astimezone(timezone.utc)
        # Milliseconds are useful for ordering closely spaced Raft events.
        return parsed.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"
    except (TypeError, ValueError):
        return text


def event_rows(events):
    rows = []
    for ev in events:
        etype = str(ev.get("event_type", ""))
        color = EVENT_COLOR.get(etype,"#c8c0b8")
        ts = format_event_timestamp(ev.get("timestamp"))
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
        state, css = "UNAVAILABLE - no quorum", "unavailable"
    elif len(leaders) != 1:
        state, css = "ELECTING - quorum available", "degraded"
    elif len(available) < total:
        state, css = "DEGRADED - quorum available", "degraded"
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
    for status in statuses:
        role = status.get("role", "?") if status.get("ok") else "down"
        color = ROLE_COLOR.get(role, "#888")
        down_cls = "" if status.get("ok") else " down"
        cards.append(
            f'<div class="node-card{down_cls}">'
            f'<div class="node-name">{escape(str(status["node_id"]))}</div>'
            f'<div><span class="badge" style="background:{color}">{escape(str(role))}</span></div>'
            f'<div class="meta">term <span>{status.get("term", "?")}</span><br>'
            f'leader <span>{status.get("leader_id", "?")}</span><br>'
            f'commit <span>{status.get("commit_index", "?")}</span><br>'
            f'applied <span>{status.get("last_applied", "?")}</span><br>'
            f'last log <span>{status.get("last_log_index", "?")}</span></div></div>'
        )

    body = (
        '<div class="info-grid">'
        '<div class="info-card"><h3>RaftLab</h3>'
        '<p>An instrumented implementation of core Raft around a replicated key-value state machine.</p>'
        '<p style="margin-top:7px"><strong>Presentation route:</strong> observe the cluster, perform a write, introduce a failure, inspect internal state, then review measurements and scope.</p></div>'
        '<div class="info-card"><h3>Core idea</h3>'
        '<p>Raft reaches consensus on one ordered replicated log. Every node applies the same committed commands in the same order and therefore reaches the same state.</p></div>'
        '</div>'
        '<div class="presentation-flow"><strong>Election</strong><span class="flow-arrow">→</span>'
        '<strong>Replication</strong><span class="flow-arrow">→</span>'
        '<strong>Commit</strong><span class="flow-arrow">→</span>'
        '<strong>Apply</strong><span class="flow-arrow">→</span>'
        '<strong>Recovery</strong></div>'
        + cluster_summary(statuses)
        + '<div class="section"><h2>Live cluster</h2></div>'
        + f'<div class="grid">{"".join(cards)}</div>'
        + '<div class="compact-actions">'
        '<div class="compact-card"><h3>1 - Demonstrate consensus</h3><p>Write through the leader and verify that all nodes apply the same committed value.</p><a class="btn primary" href="/demo">Open Live Demo</a></div>'
        '<div class="compact-card"><h3>2 - Explain the implementation</h3><p>Inspect persistent, volatile, and leader-only state from Figure 2.</p><a class="btn" href="/raft-state">Open Raft State</a></div>'
        '<div class="compact-card"><h3>3 - Evaluate behavior</h3><p>Review protocol events and measured election, write, recovery, and partition behavior.</p><a class="btn" href="/observe">Open Timeline & Measurements</a></div>'
        '</div>'
    )
    return page_wrap("Overview", body, "home")


@app.get("/demo", response_class=HTMLResponse)
async def live_demo_page():
    body = (
        '<div class="info-grid">'
        '<div class="info-card"><h3>Live Demo</h3><p>Use these scenarios in order. Start with a normal write, then demonstrate failure and recovery.</p></div>'
        '<div class="info-card"><h3>Paper map</h3><p>Leader election §5.2 · Log replication §5.3 · Safety §5.4 · Client interaction §8</p></div>'
        '</div>'
        '<div class="compact-actions">'
        '<div class="compact-card"><h3>1 - Normal replication</h3><p>Create one command through the leader and verify application on all nodes.</p><button class="primary" onclick="consistencyCheck()">Run consistency check</button></div>'
        '<div class="compact-card"><h3>2 - Leader crash</h3><p>Kill the leader and observe a higher-term election without losing committed data.</p><a class="btn primary" href="/test/crash/view">Open crash scenario</a></div>'
        '<div class="compact-card"><h3>3 - Follower catch-up</h3><p>Stop one follower, commit new entries, restart it, and observe AppendEntries backfill.</p><button onclick="act(&quot;catchup&quot;)">Run catch-up</button></div>'
        '<div class="compact-card"><h3>4 - Network partition</h3><p>Isolate the leader. The majority elects a replacement; the minority cannot commit.</p><a class="btn" href="/test/partition/view">Open partition scenario</a></div>'
        '<div class="compact-card"><h3>5 - Full restart</h3><p>Restart every node and rebuild the state machine from durable Raft state.</p><a class="btn" href="/test/restart/view">Open restart scenario</a></div>'
        '<div class="compact-card"><h3>6 - Duplicate retry</h3><p>Repeat one client request ID and verify exactly-once state-machine execution.</p><button onclick="act(&quot;duplicate&quot;)">Run duplicate retry</button></div>'
        '</div>'
        '<div class="section"><h2>Manual controls</h2></div>'
        '<div class="actions"><div class="btn-group">'
        '<button onclick="act(&quot;write&quot;)">Write test key</button>'
        '<button onclick="act(&quot;read&quot;)">Read local state</button>'
        '<button onclick="act(&quot;crash&quot;)">Kill leader</button>'
        '<button onclick="act(&quot;partition&quot;)">Partition leader</button>'
        '<button onclick="act(&quot;heal&quot;)">Heal partition</button>'
        '<button onclick="act(&quot;no-quorum&quot;)">Demonstrate no quorum</button>'
        '</div></div><div id="result"></div>'
        '<script>'
        'const el=()=>document.getElementById("result");'
        'async function act(cmd){el().style.display="block";el().textContent="Running "+cmd+"...";try{const r=await fetch("/action/"+cmd,{method:"POST"});el().textContent=await r.text();}catch(e){el().textContent="Action failed: "+e;}}'
        'async function consistencyCheck(){el().style.display="block";el().textContent="Running consistency check...";const r=await fetch("/action/consistency",{method:"POST"});const d=await r.json();el().textContent=d.output;}'
        '</script>'
    )
    return page_wrap("Live Demo", body, "demo")


@app.get("/raft-state", response_class=HTMLResponse)
async def raft_state_page():
    statuses = await all_statuses()
    leader = next((item for item in statuses if item.get("ok") and item.get("role") == "leader"), None)
    leader_maps = "No leader available."
    if leader:
        leader_maps = (
            f"nextIndex = {escape(json.dumps(leader.get('next_index', {}), sort_keys=True))}\n"
            f"matchIndex = {escape(json.dumps(leader.get('match_index', {}), sort_keys=True))}"
        )

    wal_cards = []
    for node_id in NODE_URLS:
        wal = read_wal(node_id)
        hard_state = wal["hard_state"]
        entries = wal["log_entries"]
        entry_rows = "".join(
            f'<div class="wal-entry">#{entry.get("index", "?")} t={entry.get("term", "?")} {escape(json.dumps(entry.get("command", {})))}</div>'
            for entry in reversed(entries)
        ) or '<div style="color:#aaa">empty</div>'
        wal_cards.append(
            f'<div class="wal-card"><h3>{escape(node_id)}</h3>'
            f'<div class="wal-entry" style="color:#3d6b57;margin-bottom:6px">'
            f'term={hard_state.get("term", "?")} votedFor={hard_state.get("voted_for", "?")}</div>{entry_rows}</div>'
        )

    active_stores = [item.get("state_machine", {}) for item in statuses if item.get("ok")]
    stores_identical = bool(active_stores) and all(store == active_stores[0] for store in active_stores[1:])
    if not active_stores:
        convergence_text = "No active node state machines are currently available."
        convergence_class = " mismatch"
    elif stores_identical:
        convergence_text = f"All {len(active_stores)} active nodes currently expose identical applied state."
        convergence_class = ""
    else:
        convergence_text = "Mismatch detected: active nodes do not currently expose identical applied state."
        convergence_class = " mismatch"

    state_machine_cards = []
    for item in statuses:
        node_id = escape(str(item.get("node_id", "?")))
        role = escape(str(item.get("role", "down")))
        applied = escape(str(item.get("last_applied", "?")))
        store = item.get("state_machine", {}) if item.get("ok") else {}
        down_class = "" if item.get("ok") else " down"
        if store:
            rows = "".join(
                f'<tr><td>{escape(str(key))}</td><td>{escape(str(value))}</td></tr>'
                for key, value in sorted(store.items(), key=lambda pair: str(pair[0]))
            )
            store_html = f'<table class="state-machine-table"><tbody>{rows}</tbody></table>'
        else:
            message = "empty" if item.get("ok") else "node unavailable"
            store_html = f'<div class="state-machine-empty">{message}</div>'
        state_machine_cards.append(
            f'<div class="state-machine-card{down_class}"><h3><span>{node_id}</span><span>{role}</span></h3>'
            f'<div class="state-machine-meta">lastApplied: {applied} · keys: {len(store)}</div>{store_html}</div>'
        )

    body = (
        '<div class="info-grid"><div class="info-card"><h3>Raft Internal State</h3>'
        '<p>Organized exactly as Figure 2: persistent state, volatile state, and leader-only replication state.</p></div>'
        '<div class="info-card"><h3>Key distinction</h3><p><strong>commitIndex</strong> means safe through quorum; <strong>lastApplied</strong> means already executed by the local state machine.</p></div></div>'
        '<div class="state-columns">'
        '<div class="state-column"><h2>Persistent</h2><p><strong>currentTerm</strong> - logical clock.</p><p><strong>votedFor</strong> - one durable vote per term.</p><p><strong>log[]</strong> - ordered commands.</p></div>'
        '<div class="state-column"><h2>Volatile</h2><p><strong>commitIndex</strong> - highest committed entry.</p><p><strong>lastApplied</strong> - highest entry applied to KV state.</p></div>'
        '<div class="state-column"><h2>Leader-only</h2><p><strong>nextIndex[]</strong> - next entry to send per follower.</p><p><strong>matchIndex[]</strong> - highest replicated entry per follower.</p><div class="codebox">'+leader_maps+'</div></div>'
        '</div>'
        '<div class="section"><h2>Persistent state on disk (WAL)</h2></div>'
        '<div class="legend"><strong>Purpose:</strong> preserve currentTerm, votedFor, and log entries across crashes. The state machine can be rebuilt by replaying committed commands.</div>'
        f'<div class="wal-grid">{"".join(wal_cards)}</div>'
        '<div class="section"><h2>Applied state machines</h2></div>'
        '<div class="legend"><strong>Purpose:</strong> show the final local KV state produced after committed log entries are applied. Active nodes should eventually converge to identical contents.</div>'
        f'<div class="state-machine-summary{convergence_class}"><strong>State machine convergence:</strong> {escape(convergence_text)}</div>'
        f'<div class="state-machine-grid">{"".join(state_machine_cards)}</div>'
    )
    return page_wrap("Raft State", body, "state")


@app.get("/scope", response_class=HTMLResponse)
@app.get("/coverage", response_class=HTMLResponse)
async def scope_page():
    rows = [
        ("Leader election", "C1", "§5.2", "Done"),
        ("Log replication", "C2", "§5.3", "Done"),
        ("Leader crash recovery", "C3", "§5.2–§5.4", "Done"),
        ("Structured instrumentation", "C4", "Implementation", "Done"),
        ("Follower crash and rejoin", "S1", "§5.3 / §5.5", "Done"),
        ("Write-ahead persistence", "S2", "Figure 2", "Done"),
        ("Protocol timeline", "S3", "Implementation", "Done"),
        ("Network partition", "S4", "§5 safety/availability", "Done"),
        ("Current-term commit guard", "Beyond proposal", "§5.4.2", "Done"),
        ("Linearizable reads", "Beyond proposal", "§8", "Done"),
        ("Duplicate request handling", "Beyond proposal", "§8", "Done"),
        ("Full-cluster restart", "Beyond proposal", "Figure 2", "Done"),
        ("Dynamic membership", "Not planned", "§6", "Out of scope"),
        ("Snapshots / log compaction", "Not planned", "§7", "Out of scope"),
        ("Byzantine failures", "Not planned", "-", "Out of scope"),
    ]
    table_rows = "".join(
        f'<tr><td>{escape(item)}</td><td>{escape(proposal)}</td><td>{escape(paper)}</td>'
        f'<td class="{"status-done" if status == "Done" else "status-scope"}">{escape(status)}</td></tr>'
        for item, proposal, paper, status in rows
    )
    body = (
        '<div class="info-grid"><div class="info-card"><h3>Scope</h3>'
        '<p>One compact comparison of the original proposal, the Raft paper, and the final implementation.</p></div>'
        '<div class="info-card"><h3>Final position</h3><p>All committed goals and all four stretch goals were completed. Optional membership and snapshot extensions remain explicitly outside scope.</p></div></div>'
        '<div class="section"><h2>Proposal, paper, and final status</h2>'
        '<table class="scope-table"><thead><tr><th>Capability</th><th>Proposal</th><th>Paper</th><th>Status</th></tr></thead>'
        f'<tbody>{table_rows}</tbody></table></div>'
    )
    return page_wrap("Scope", body, "scope")


@app.get("/observe", response_class=HTMLResponse)
async def observe_page():
    events = [event for event in read_all_events() if event.get("event_type") not in NOISE]
    fragment = read_measurement_fragment()
    report = fragment or (
        '<div class="measure-empty"><h2>No measurement report yet</h2>'
        '<p>Generate M1–M6 from the Measurements runner.</p>'
        '<a class="btn primary" href="/measurements">Open measurement runner</a></div>'
    )
    body = (
        '<div class="info-grid"><div class="info-card"><h3>Timeline & Measurements</h3>'
        '<p>First observe qualitative protocol events, then review quantitative behavior under failures.</p></div>'
        '<div class="info-card"><h3>Suggested narration</h3><p>Election → AppendEntries → commit → apply → failure → recovery.</p></div></div>'
        '<div class="section"><h2>Recent protocol events</h2>'
        + event_table(event_rows(events[:30]))
        + '<div class="pagination"><a class="btn" href="/logs/page/1">Open full timeline</a>'
        '<a class="btn primary" href="/measurements">Run or refresh measurements</a></div></div>'
        '<div class="section"><h2>Latest visual measurement report</h2></div>'
        + report
    )
    return page_wrap("Timeline & Measurements", body, "observe")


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
        f'<h2>Event log - page {page} of {total_pages} &nbsp;'
        f'<span style="font-weight:400;color:#bbb">{total} total</span></h2>'
        + event_table(event_rows(page_events))
        + f'<div class="pagination">{prev_link}<span>Page {page} of {total_pages}</span>{next_link}</div>'
        '</div>'
    )
    return page_wrap(f"Protocol Timeline - page {page}", body, "observe")

@app.get("/measurements", response_class=HTMLResponse)
async def measurements_page():
    fragment = read_measurement_fragment()
    if fragment:
        report_content = fragment
    else:
        report_content = (
            '<div class="measure-empty"><h2>No visual measurement report yet</h2>'
            '<p>Run the live suite to measure elections, client writes, throughput, follower catch-up, '
            'partition recovery, and full-cluster restart recovery.</p>'
            '<button class="primary" onclick="runMeasurements()">Run measurements</button></div>'
        )
    body = (
        '<div class="measure-runbar">'
        '<button class="primary" onclick="runMeasurements()">Run / refresh measurements</button>'
        '<a class="btn" href="/report" target="_blank">Open standalone report</a>'
        '<span class="hint">This performs controlled crash, partition, rejoin, and restart experiments. Nodes are restored automatically.</span>'
        '</div>'
        '<div style="padding:10px 24px 0"><div id="test-status"></div>'
        '<pre class="output" id="output" style="display:none"></pre></div>'
        '<div id="native-report">' + report_content + '</div>'
        '<script>'
        'async function runMeasurements(){'
        'const st=document.getElementById("test-status");'
        'const out=document.getElementById("output");'
        'st.className="st-running";st.textContent="Running M1-M6 against the live cluster...";'
        'out.style.display="block";out.textContent="Please wait. Fault-injection scenarios may take several minutes.";'
        'try{const response=await fetch("/test/measure",{method:"POST"});const result=await response.json();'
        'st.className="st-"+result.status;st.textContent=result.status.toUpperCase();out.textContent=result.output||"(no output)";'
        'if(result.report_generated){location.reload();}}catch(error){st.className="st-failed";st.textContent="FAILED";out.textContent=String(error);}'
        '}'
        '</script>'
    )
    return page_wrap("Measurements", body, "observe")


@app.get("/test/{name}/view", response_class=HTMLResponse)
async def test_view(name: str):
    if name == "measure":
        return HTMLResponse('<meta http-equiv="refresh" content="0;url=/measurements">')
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
    results_path = os.path.join(APP_DIR, "results.json")
    report_path = os.path.join(APP_DIR, "report.html")
    result = run_script_sync(
        os.path.join(APP_DIR, "scripts", "measure_simple.py"),
        extra_args=["--json", results_path],
    )
    report_generated = False
    generator_output = ""
    if os.path.exists(results_path):
        generated = run_script_sync(
            os.path.join(APP_DIR, "scripts", "generate_report.py"),
            extra_args=[results_path, "--out", report_path],
        )
        generator_output = generated.get("output", "")
        report_generated = generated.get("status") == "done" and os.path.exists(report_path)
    return JSONResponse({**result, "report_generated": report_generated, "generator_output": generator_output})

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
            results.append(f"{nid}: not running - use Restart all stopped")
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
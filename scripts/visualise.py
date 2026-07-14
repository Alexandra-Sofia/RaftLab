#!/usr/bin/env python3
"""
scripts/visualise.py — Timeline visualiser for RaftLab JSON logs (S3).

Reads the structured JSON log files produced by all three nodes and
generates a self-contained HTML file with an interactive timeline.

Usage
-----
    python3 scripts/visualise.py --logs logs --out timeline.html
    explorer.exe timeline.html
"""

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

_NOISE_EVENTS = {
    "append_entries_sent",
    "append_entries_received",
    "append_entries_success",
    "request_vote_sent",
    "request_vote_received",
}

ROLE_COLOR = {
    "follower":  "#8fb4d4",
    "candidate": "#d4a96a",
    "leader":    "#7ab89a",
}

EVENT_COLOR = {
    "state_transition":        "#a8c5da",
    "election_started":        "#d4a96a",
    "vote_granted":            "#7ab89a",
    "vote_denied":             "#c47c7c",
    "became_leader":           "#5a9e7a",
    "commit":                  "#7a9ec4",
    "applied":                 "#9ab8d4",
    "linearizable_read":       "#a48ec4",
    "client_write":            "#c49a6a",
    "append_entries_failure":  "#c49090",
    "node_recovered":          "#9a7ac4",
    "append_entries_success":  "#c8dce8",
    "append_entries_sent":     "#dce8c8",
    "append_entries_received": "#dce8c8",
    "request_vote_sent":       "#e8dcc8",
    "request_vote_received":   "#e8dcc8",
}

DEFAULT_COLOR = "#c8c0b8"


def ts_to_ms(ts: str) -> float:
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt.timestamp() * 1000
    except Exception:
        return 0.0


def fetch_logs_from_containers(log_dir: str) -> None:
    nodes = ["node1", "node2", "node3", "node4", "node5"]
    fetched = 0
    for node in nodes:
        src = f"{node}:/logs/{node}.log"
        dst = os.path.join(log_dir, f"{node}.log")
        result = subprocess.run(["docker", "cp", src, dst], capture_output=True, text=True)
        if result.returncode == 0:
            fetched += 1
        else:
            print(f"  [warn] could not copy {src}: {result.stderr.strip()}", file=sys.stderr)
    if fetched > 0:
        print(f"  Copied {fetched} log files from containers.")


def parse_logs(log_dir: str) -> list:
    has_logs = any(f.endswith(".log") for f in os.listdir(log_dir))
    if not has_logs:
        print("  No .log files found locally — fetching from containers...")
        fetch_logs_from_containers(log_dir)

    events = []
    for fname in sorted(os.listdir(log_dir)):
        if not fname.endswith(".log"):
            continue
        path = os.path.join(log_dir, fname)
        with open(path, encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    print(f"  [warn] {fname}:{lineno} — skipping malformed line", file=sys.stderr)
    events.sort(key=lambda e: e.get("timestamp", ""))
    return events


def build_html(events: list, out_path: str) -> None:
    if not events:
        sys.exit("No events found — check --logs path.")

    nodes    = sorted({e.get("node_id", "?") for e in events})
    t0       = ts_to_ms(events[0]["timestamp"])
    t_end    = ts_to_ms(events[-1]["timestamp"])
    duration = max(t_end - t0, 1)

    js_events = []
    for ev in events:
        t     = ts_to_ms(ev["timestamp"]) - t0
        node  = ev.get("node_id", "?")
        etype = ev.get("event_type", "unknown")
        color = EVENT_COLOR.get(etype, DEFAULT_COLOR)
        noise = etype in _NOISE_EVENTS

        label = etype.replace("_", " ")
        if etype == "state_transition":
            label = ev.get("old_role", "?") + " to " + ev.get("new_role", "?")
            color = ROLE_COLOR.get(ev.get("new_role", ""), color)
        elif etype == "vote_granted":
            label = "vote to " + ev.get("candidate", "?")
        elif etype == "vote_denied":
            label = "deny " + ev.get("reason", "")
        elif etype == "commit":
            label = "commit " + str(ev.get("index", "?"))
        elif etype == "applied":
            cmd = ev.get("command", {})
            label = "apply " + cmd.get("op", "") + " " + cmd.get("key", "")
        elif etype == "became_leader":
            label = "leader t=" + str(ev.get("term", "?"))
        elif etype == "election_started":
            label = "election t=" + str(ev.get("term", "?"))
        elif etype == "node_recovered":
            label = "recovered (" + str(ev.get("log_entries", 0)) + ")"
        elif etype == "client_write":
            cmd = ev.get("command", {})
            label = cmd.get("key", "") + "=" + str(cmd.get("value", ""))
        elif etype == "linearizable_read":
            label = "read " + ev.get("key", "")

        tooltip = json.dumps(ev, default=str, indent=2)
        js_events.append({
            "t":       round(t, 1),
            "node":    node,
            "type":    etype,
            "label":   label,
            "color":   color,
            "noise":   noise,
            "tooltip": tooltip,
        })

    legend_items = [
        {"label": k.replace("_", " "), "color": v}
        for k, v in EVENT_COLOR.items()
        if k not in _NOISE_EVENTS
    ]

    data_json   = json.dumps({"nodes": nodes, "events": js_events, "duration_ms": round(duration, 1)})
    legend_json = json.dumps(legend_items)

    # Build HTML without f-strings to avoid JS brace conflicts
    html_parts = []
    html_parts.append("""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>RaftLab — Protocol Timeline</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: "Segoe UI", system-ui, sans-serif; background: #f7f6f3; color: #2e2e2e; }
  h1 { padding: 16px 24px; font-size: 1.1rem; color: #3d6b57; border-bottom: 1px solid #e8e6e1; background: #fff; }
  #controls { display: flex; align-items: center; gap: 20px; padding: 10px 24px; background: #fff; border-bottom: 1px solid #e8e6e1; font-size: 0.83rem; color: #666; }
  #zoom { width: 140px; accent-color: #5a8f75; }
  #zoom-val { color: #3d6b57; font-weight: 600; min-width: 36px; }
  select { border: 1px solid #ddd; border-radius: 4px; padding: 3px 8px; font-size: 0.82rem; background: #fff; color: #444; cursor: pointer; }
  #legend { display: flex; flex-wrap: wrap; gap: 6px 14px; padding: 10px 24px; background: #faf9f6; border-bottom: 1px solid #e8e6e1; font-size: 0.75rem; color: #666; }
  .leg { display: flex; align-items: center; gap: 5px; }
  .leg-dot { width: 10px; height: 10px; border-radius: 50%; flex-shrink: 0; border: 1px solid rgba(0,0,0,0.1); }
  #canvas-wrap { overflow-x: auto; padding: 16px 24px 48px; background: #f7f6f3; }
  canvas { display: block; cursor: crosshair; }
  #tooltip { position: fixed; display: none; background: #fff; border: 1px solid #ddd; border-radius: 6px; padding: 10px 14px; font-size: 0.76rem; max-width: 340px; white-space: pre-wrap; pointer-events: none; z-index: 99; color: #333; box-shadow: 0 4px 16px rgba(0,0,0,0.1); font-family: monospace; }
</style>
</head>
<body>
<h1>RaftLab — Protocol Timeline</h1>
<div id="controls">
  <label>Zoom <input id="zoom" type="range" min="0.2" max="20" value="1" step="0.1"> <span id="zoom-val">1x</span></label>
  <button onclick="resetZoom()" style="padding:3px 10px;font-size:0.8rem;border:1px solid #ddd;border-radius:4px;background:#fff;cursor:pointer;color:#3d6b57;">fit</button>
  <label>Filter
    <select id="filter">
      <option value="signal">signal events (default)</option>
      <option value="">all events</option>
      <option value="election">elections and votes</option>
      <option value="commit">commits and applies</option>
      <option value="replication">replication (noisy)</option>
      <option value="state_transition">role changes only</option>
    </select>
  </label>
</div>
<div id="legend"></div>
<div id="canvas-wrap"><canvas id="c"></canvas></div>
<div id="tooltip"></div>
<script>
""")

    html_parts.append("const DATA = " + data_json + ";\n")
    html_parts.append("const LEGEND = " + legend_json + ";\n")

    html_parts.append("""
const LANE_H = 90;
const PAD_L  = 80;
const PAD_T  = 28;
const DOT_R  = 5;

const canvas   = document.getElementById("c");
const ctx      = canvas.getContext("2d");
const tooltip  = document.getElementById("tooltip");
const zoomEl   = document.getElementById("zoom");
const zoomValEl = document.getElementById("zoom-val");
const filterEl = document.getElementById("filter");
const legendEl = document.getElementById("legend");

LEGEND.forEach(function(item) {
  legendEl.innerHTML += '<div class="leg"><div class="leg-dot" style="background:' + item.color + '"></div>' + item.label + '</div>';
});

let zoom   = 1;
let filter = "signal";
let dots   = [];

function msToX(ms) { return PAD_L + ms * zoom / 100; }
function nodeToY(node) {
  const i = DATA.nodes.indexOf(node);
  return PAD_T + i * LANE_H + LANE_H / 2;
}

function fitZoom() {
  // Fit the full timeline into the visible window width
  const availW = window.innerWidth - PAD_L - 80;
  const z = availW / (DATA.duration_ms / 100);
  zoom = Math.max(0.2, Math.min(20, parseFloat(z.toFixed(2))));
  zoomEl.value = zoom;
  zoomValEl.textContent = zoom.toFixed(1) + "x";
}

function resetZoom() {
  fitZoom();
  draw();
}

function filterEvent(ev) {
  if (filter === "signal")      return !ev.noise;
  if (filter === "")            return true;
  if (filter === "election")    return ["election_started","vote_granted","vote_denied","became_leader"].indexOf(ev.type) >= 0;
  if (filter === "commit")      return ["commit","applied","linearizable_read"].indexOf(ev.type) >= 0;
  if (filter === "replication") return ev.type.indexOf("append_entries") === 0 || ev.type.indexOf("request_vote") === 0;
  return ev.type === filter;
}

function draw() {
  const W = PAD_L + DATA.duration_ms * zoom / 100 + 60;
  const H = PAD_T + DATA.nodes.length * LANE_H + 20;
  canvas.width  = W;
  canvas.height = H;

  ctx.fillStyle = "#f7f6f3";
  ctx.fillRect(0, 0, W, H);

  for (let ms = 0; ms <= DATA.duration_ms; ms += 1000) {
    const x = msToX(ms);
    ctx.beginPath();
    ctx.strokeStyle = "#e0ddd8";
    ctx.lineWidth   = 1;
    ctx.setLineDash([3, 4]);
    ctx.moveTo(x, PAD_T - 8);
    ctx.lineTo(x, H - 8);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle  = "#bbb";
    ctx.font       = "10px system-ui";
    ctx.textAlign  = "center";
    ctx.fillText((ms / 1000).toFixed(1) + "s", x, PAD_T - 4);
  }

  DATA.nodes.forEach(function(node, i) {
    const y = PAD_T + i * LANE_H + LANE_H / 2;
    ctx.fillStyle = i % 2 === 0 ? "rgba(255,255,255,0.5)" : "rgba(240,238,234,0.5)";
    ctx.fillRect(PAD_L, PAD_T + i * LANE_H, W - PAD_L - 10, LANE_H);
    ctx.beginPath();
    ctx.strokeStyle = "#ddd";
    ctx.lineWidth   = 1;
    ctx.moveTo(PAD_L, y);
    ctx.lineTo(W - 10, y);
    ctx.stroke();
    ctx.fillStyle = "#3d6b57";
    ctx.font      = "bold 12px system-ui";
    ctx.textAlign = "right";
    ctx.fillText(node, PAD_L - 8, y + 4);
  });

  dots = [];
  DATA.events.forEach(function(ev) {
    if (!filterEvent(ev)) return;
    const x = msToX(ev.t);
    const y = nodeToY(ev.node);
    ctx.beginPath();
    ctx.arc(x, y, DOT_R, 0, Math.PI * 2);
    ctx.fillStyle   = ev.color;
    ctx.fill();
    ctx.strokeStyle = "rgba(0,0,0,0.12)";
    ctx.lineWidth   = 1;
    ctx.stroke();

    dots.push({ x: x, y: y, ev: ev });
  });
}

canvas.addEventListener("mousemove", function(e) {
  const rect = canvas.getBoundingClientRect();
  const mx = e.clientX - rect.left;
  const my = e.clientY - rect.top;
  let hit = null;
  for (let i = 0; i < dots.length; i++) {
    const d = dots[i];
    if (Math.hypot(mx - d.x, my - d.y) <= DOT_R + 6) { hit = d; break; }
  }
  if (hit) {
    tooltip.style.display = "block";
    tooltip.style.left    = (e.clientX + 14) + "px";
    tooltip.style.top     = (e.clientY - 10) + "px";
    tooltip.textContent   = hit.ev.tooltip;
  } else {
    tooltip.style.display = "none";
  }
});

canvas.addEventListener("mouseleave", function() { tooltip.style.display = "none"; });

zoomEl.addEventListener("input", function() {
  zoom = parseFloat(zoomEl.value);
  zoomValEl.textContent = zoom.toFixed(1) + "x";
  draw();
});

filterEl.addEventListener("change", function() {
  filter = filterEl.value;
  draw();
});

window.addEventListener("load", function() {
  fitZoom();
  draw();
});
</script>
</body>
</html>""")

    html = "".join(html_parts)

    with open(out_path, "w", encoding="utf-8") as f:
        f.write(html)

    signal_count = sum(1 for e in js_events if not e["noise"])
    print(f"Timeline written -> {out_path}")
    print(f"  {len(js_events)} total events, {signal_count} signal events (noise hidden by default)")


def main() -> None:
    parser = argparse.ArgumentParser(description="RaftLab timeline visualiser (S3)")
    parser.add_argument("--logs", required=True, help="Directory containing *.log files")
    parser.add_argument("--out",  default="timeline.html", help="Output HTML file")
    args = parser.parse_args()

    if not os.path.isdir(args.logs):
        sys.exit(f"Error: --logs directory not found: {args.logs!r}")

    print(f"Reading logs from {args.logs!r} ...")
    events = parse_logs(args.logs)
    print(f"  {len(events)} events loaded")
    build_html(events, args.out)


if __name__ == "__main__":
    main()

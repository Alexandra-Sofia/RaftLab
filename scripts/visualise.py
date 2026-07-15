#!/usr/bin/env python3
"""
scripts/visualise.py — Timeline visualiser for RaftLab JSON logs (S3).

Reads the structured JSON log files produced by all three nodes and
generates a self-contained HTML file with an interactive timeline
showing what each node was doing at every step of the experiment.

Events rendered
---------------
    state_transition  — role changes (follower/candidate/leader)
    election_started  — candidate fires election
    vote_granted      — node grants vote to a candidate
    vote_denied       — vote refused (stale term / already voted / log)
    became_leader     — quorum reached
    commit            — entry committed by leader
    applied           — entry applied to state machine
    append_entries_*  — heartbeats and replication messages
    node_recovered    — node restarted from WAL (S2)

Usage
-----
    python scripts/visualise.py --logs /path/to/logs --out timeline.html

    # Using the Docker volume:
    python scripts/visualise.py \\
        --logs $(docker volume inspect raftlab_logs -f '{{.Mountpoint}}') \\
        --out timeline.html
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def parse_logs(log_dir: str) -> list[dict]:
    """Read all *.log files in log_dir, return events sorted by timestamp."""
    events = []
    for fname in os.listdir(log_dir):
        if not fname.endswith(".log"):
            continue
        path = os.path.join(log_dir, fname)
        with open(path, encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                    events.append(ev)
                except json.JSONDecodeError:
                    print(f"  [warn] {fname}:{lineno} — skipping malformed line", file=sys.stderr)

    events.sort(key=lambda e: e.get("timestamp", ""))
    return events


# ---------------------------------------------------------------------------
# HTML generation
# ---------------------------------------------------------------------------

ROLE_COLOR = {
    "follower":  "#6c8ebf",
    "candidate": "#d6a520",
    "leader":    "#5a9e5a",
}

EVENT_COLOR = {
    "election_started":        "#d6a520",
    "vote_granted":            "#5a9e5a",
    "vote_denied":             "#c0392b",
    "became_leader":           "#27ae60",
    "commit":                  "#1a6bb5",
    "applied":                 "#2980b9",
    "append_entries_success":  "#aed6f1",
    "append_entries_failure":  "#f1948a",
    "node_recovered":          "#8e44ad",
    "client_write":            "#e67e22",
    "state_transition":        "#95a5a6",
}


def ts_to_ms(ts: str) -> float:
    """Parse ISO 8601 timestamp to milliseconds since epoch."""
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt.timestamp() * 1000
    except Exception:
        return 0.0


def format_timestamp(ts: str) -> str:
    """Format an event timestamp as YYYY-MM-DD HH:MM:SS.mmm UTC."""
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"
    except Exception:
        return ts


def build_html(events: list[dict], out_path: str) -> None:
    if not events:
        sys.exit("No events found — check --logs path.")

    # Collect nodes and time range.
    nodes     = sorted({e.get("node_id", "?") for e in events})
    t0        = ts_to_ms(events[0]["timestamp"])
    t_end     = ts_to_ms(events[-1]["timestamp"])
    duration  = max(t_end - t0, 1)

    # Build JS event array.
    js_events = []
    for ev in events:
        t    = ts_to_ms(ev["timestamp"]) - t0
        node = ev.get("node_id", "?")
        etype = ev.get("event_type", "unknown")
        color = EVENT_COLOR.get(etype, "#bdc3c7")

        # Human-readable label.
        label = etype
        if etype == "state_transition":
            label = f"{ev.get('old_role','?')} → {ev.get('new_role','?')}"
            color = ROLE_COLOR.get(ev.get("new_role", ""), color)
        elif etype == "vote_granted":
            label = f"vote → {ev.get('candidate','?')}"
        elif etype == "vote_denied":
            label = f"deny ({ev.get('reason','')})"
        elif etype == "commit":
            label = f"commit idx={ev.get('index','?')}"
        elif etype == "applied":
            cmd = ev.get("command", {})
            label = f"apply {cmd.get('op','')} {cmd.get('key','')}"
        elif etype == "became_leader":
            label = f"LEADER term={ev.get('term','?')}"
        elif etype == "election_started":
            label = f"election term={ev.get('term','?')}"
        elif etype == "node_recovered":
            label = f"recovered ({ev.get('log_entries',0)} entries)"
        elif etype == "client_write":
            cmd = ev.get("command", {})
            label = f"write {cmd.get('key','')}={cmd.get('value','')}"

        readable_timestamp = format_timestamp(str(ev.get("timestamp", "")))
        tooltip = f"Time: {readable_timestamp}\n\n" + json.dumps(ev, default=str, indent=2)
        js_events.append({
            "t":       round(t, 1),
            "timestamp": readable_timestamp,
            "node":    node,
            "type":    etype,
            "label":   label,
            "color":   color,
            "tooltip": tooltip,
        })

    js_data = json.dumps({"nodes": nodes, "events": js_events, "duration_ms": round(duration, 1)})

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>RaftLab Timeline</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{ font-family: "Segoe UI", system-ui, sans-serif; background: #1a1a2e; color: #eee; }}
  h1   {{ padding: 16px 24px; font-size: 1.2rem; color: #a8d8ea; border-bottom: 1px solid #333; }}
  #controls {{ display: flex; align-items: center; gap: 16px; padding: 10px 24px; background: #16213e; }}
  #controls label {{ font-size: 0.85rem; color: #aaa; }}
  #zoom  {{ width: 160px; }}
  #canvas-wrap {{ overflow-x: auto; padding: 12px 24px 40px; }}
  canvas {{ display: block; cursor: crosshair; }}
  #tooltip {{
    position: fixed; display: none; background: #0f3460; border: 1px solid #444;
    border-radius: 6px; padding: 10px 14px; font-size: 0.78rem; max-width: 360px;
    white-space: pre-wrap; pointer-events: none; z-index: 99; color: #ddd;
    box-shadow: 0 4px 16px rgba(0,0,0,.6);
  }}
  #legend {{ display: flex; flex-wrap: wrap; gap: 8px; padding: 8px 24px 16px; font-size: 0.78rem; }}
  .leg {{ display: flex; align-items: center; gap: 5px; }}
  .leg-dot {{ width: 12px; height: 12px; border-radius: 3px; flex-shrink: 0; }}
</style>
</head>
<body>
<h1>RaftLab — Protocol Timeline</h1>
<div style="padding:8px 24px 0;color:#aaa;font-size:.8rem">{format_timestamp(events[0]["timestamp"])} → {format_timestamp(events[-1]["timestamp"])} · times shown in UTC</div>
<div id="controls">
  <label>Zoom: <input id="zoom" type="range" min="1" max="20" value="4" step="0.5"></label>
  <span id="zoom-val" style="font-size:.85rem;color:#aaa">4×</span>
  <label style="margin-left:16px">Filter:
    <select id="filter">
      <option value="">all events</option>
      <option value="state_transition">role changes</option>
      <option value="election">elections &amp; votes</option>
      <option value="replication">replication</option>
      <option value="commit">commits &amp; applies</option>
    </select>
  </label>
</div>
<div id="legend"></div>
<div id="canvas-wrap"><canvas id="c"></canvas></div>
<div id="tooltip"></div>

<script>
const DATA = {js_data};

const LANE_H  = 80;
const PAD_L   = 90;
const PAD_T   = 30;
const DOT_R   = 6;

const canvas  = document.getElementById("c");
const ctx     = canvas.getContext("2d");
const tooltip = document.getElementById("tooltip");
const zoomEl  = document.getElementById("zoom");
const zoomVal = document.getElementById("zoom-val");
const filterEl= document.getElementById("filter");

// Legend
const legendEl = document.getElementById("legend");
const LEGEND = __JS_LEGEND__;
LEGEND.forEach(({{label, color}}) => {{
  legendEl.innerHTML += `<div class="leg"><div class="leg-dot" style="background:${{color}}"></div>${{label}}</div>`;
}});

let zoom   = 4;
let filter = "";
let dots   = [];

function msToX(ms) {{ return PAD_L + ms * zoom / 100; }}
function nodeToY(node) {{
  const i = DATA.nodes.indexOf(node);
  return PAD_T + i * LANE_H + LANE_H / 2;
}}

function filterEvent(ev) {{
  if (!filter) return true;
  if (filter === "election")     return ["election_started","vote_granted","vote_denied","became_leader"].includes(ev.type);
  if (filter === "replication")  return ev.type.startsWith("append_entries");
  if (filter === "commit")       return ["commit","applied"].includes(ev.type);
  return ev.type === filter;
}}

function draw() {{
  const W = PAD_L + DATA.duration_ms * zoom / 100 + 60;
  const H = PAD_T + DATA.nodes.length * LANE_H + 20;
  canvas.width  = W;
  canvas.height = H;

  ctx.clearRect(0, 0, W, H);

  // Node lanes
  DATA.nodes.forEach((node, i) => {{
    const y = PAD_T + i * LANE_H + LANE_H / 2;
    ctx.beginPath();
    ctx.strokeStyle = "#2a2a4a";
    ctx.lineWidth   = 1;
    ctx.moveTo(PAD_L, y); ctx.lineTo(W - 10, y);
    ctx.stroke();
    ctx.fillStyle = "#8ab4f8";
    ctx.font      = "bold 12px system-ui";
    ctx.textAlign = "right";
    ctx.fillText(node, PAD_L - 8, y + 4);
  }});

  // Tick marks every second
  for (let ms = 0; ms <= DATA.duration_ms; ms += 1000) {{
    const x = msToX(ms);
    ctx.beginPath();
    ctx.strokeStyle = "#2a2a4a";
    ctx.lineWidth   = 1;
    ctx.setLineDash([4, 4]);
    ctx.moveTo(x, PAD_T - 10); ctx.lineTo(x, H - 10);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = "#555";
    ctx.font      = "10px system-ui";
    ctx.textAlign = "center";
    ctx.fillText((ms / 1000).toFixed(1) + "s", x, PAD_T - 2);
  }}

  // Events
  dots = [];
  DATA.events.forEach(ev => {{
    if (!filterEvent(ev)) return;
    const x = msToX(ev.t);
    const y = nodeToY(ev.node);

    ctx.beginPath();
    ctx.arc(x, y, DOT_R, 0, Math.PI * 2);
    ctx.fillStyle   = ev.color;
    ctx.fill();
    ctx.strokeStyle = "rgba(255,255,255,0.3)";
    ctx.lineWidth   = 1;
    ctx.stroke();

    // Short label above dot
    if (zoom >= 3) {{
      ctx.fillStyle = ev.color;
      ctx.font      = "9px system-ui";
      ctx.textAlign = "center";
      ctx.fillText(ev.label.substring(0, 22), x, y - DOT_R - 3);
    }}

    dots.push({{ x, y, ev }});
  }});
}}

canvas.addEventListener("mousemove", e => {{
  const rect = canvas.getBoundingClientRect();
  const mx = e.clientX - rect.left;
  const my = e.clientY - rect.top;
  let hit = null;
  for (const d of dots) {{
    if (Math.hypot(mx - d.x, my - d.y) <= DOT_R + 4) {{ hit = d; break; }}
  }}
  if (hit) {{
    tooltip.style.display = "block";
    tooltip.style.left    = (e.clientX + 14) + "px";
    tooltip.style.top     = (e.clientY - 10) + "px";
    tooltip.textContent   = hit.ev.tooltip;
  }} else {{
    tooltip.style.display = "none";
  }}
}});

canvas.addEventListener("mouseleave", () => {{ tooltip.style.display = "none"; }});

zoomEl.addEventListener("input", () => {{
  zoom = parseFloat(zoomEl.value);
  zoomVal.textContent = zoom + "×";
  draw();
}});
filterEl.addEventListener("change", () => {{ filter = filterEl.value; draw(); }});

draw();
</script>
</body>
</html>"""

    # Inject legend data
    legend_items = [{"label": k.replace("_", " "), "color": v} for k, v in EVENT_COLOR.items()]
    html = html.replace("__JS_LEGEND__", json.dumps(legend_items))

    with open(out_path, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"Timeline written → {out_path}  ({len(events)} events, {len(nodes)} nodes)")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="RaftLab timeline visualiser (S3)")
    parser.add_argument("--logs", required=True, help="Directory containing *.log files")
    parser.add_argument("--out",  default="timeline.html", help="Output HTML file")
    args = parser.parse_args()

    if not os.path.isdir(args.logs):
        sys.exit(f"Error: --logs directory not found: {args.logs!r}")

    print(f"Reading logs from {args.logs!r} …")
    events = parse_logs(args.logs)
    print(f"  {len(events)} events loaded")
    build_html(events, args.out)


if __name__ == "__main__":
    main()

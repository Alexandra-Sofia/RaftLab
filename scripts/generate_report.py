#!/usr/bin/env python3
"""
scripts/generate_report.py — Generate an HTML measurement report for RaftLab.

Reads a JSON results file produced by measure_simple.py --json and renders
a self-contained HTML page with charts and a summary table.

Usage
-----
    python3 scripts/measure_simple.py --json results.json
    python3 scripts/generate_report.py results.json --out report.html
    open report.html
"""

import argparse
import json
import os
import statistics
import sys
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# HTML builder
# ---------------------------------------------------------------------------

def _bar_chart(values: list[float], unit: str, color: str, label: str) -> str:
    """Render a simple horizontal bar chart as inline SVG."""
    if not values:
        return "<p style='color:#888;font-style:italic'>No data collected.</p>"

    width  = 480
    height = max(60, len(values) * 36 + 20)
    max_v  = max(values) or 1
    bars   = []

    for i, v in enumerate(values):
        bar_w  = int((v / max_v) * (width - 120))
        y      = i * 36 + 10
        bars.append(f'''
  <rect x="80" y="{y}" width="{bar_w}" height="24" fill="{color}" rx="3" opacity="0.85"/>
  <text x="75" y="{y+17}" text-anchor="end" fill="#ccc" font-size="11" font-family="monospace">#{i+1}</text>
  <text x="{80 + bar_w + 6}" y="{y+17}" fill="#eee" font-size="11" font-family="monospace">{v:.1f}{unit}</text>''')

    mean_x = int((statistics.mean(values) / max_v) * (width - 120)) + 80
    bars.append(f'''
  <line x1="{mean_x}" y1="5" x2="{mean_x}" y2="{height-5}" stroke="#f0c040" stroke-width="1.5" stroke-dasharray="4,3"/>
  <text x="{mean_x+4}" y="16" fill="#f0c040" font-size="10" font-family="monospace">mean</text>''')

    return f'''<svg viewBox="0 0 {width} {height}" width="{width}" height="{height}" xmlns="http://www.w3.org/2000/svg">
  <rect width="{width}" height="{height}" fill="#1e1e2e" rx="6"/>
  {''.join(bars)}
</svg>'''


def _stats(values: list[float], unit: str) -> str:
    if not values:
        return "no data"
    v = values
    s = f"n={len(v)}, min={min(v):.1f}{unit}, max={max(v):.1f}{unit}, mean={statistics.mean(v):.1f}{unit}"
    if len(v) > 1:
        s += f", stdev={statistics.stdev(v):.1f}{unit}"
    return s


def generate(results: dict, out_path: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    m1 = [x * 1000 for x in results.get("election", [])]
    m2 = [x * 1000 for x in results.get("latency", [])]
    m3 = results.get("throughput")
    m4 = [results["rejoin"] * 1000] if results.get("rejoin") else []
    m5 = [results["partition"] * 1000] if results.get("partition") else []

    colors = {
        "m1": "#c47c6b",
        "m2": "#6b9ec4",
        "m3": "#6ba88a",
        "m4": "#9a7bb8",
        "m5": "#b8a46b",
    }

    def metric_block(mid, title, description, values, unit, color, extra=""):
        chart = _bar_chart(values, unit, color, title)
        stats = _stats(values, unit)
        return f'''
<div class="metric" id="{mid}">
  <div class="metric-header">
    <span class="metric-id" style="color:{color}">{mid.upper()}</span>
    <span class="metric-title">{title}</span>
  </div>
  <p class="metric-desc">{description}</p>
  <div class="chart-wrap">{chart}</div>
  <p class="metric-stats">{stats}{extra}</p>
</div>'''

    m3_block = f'''
<div class="metric" id="m3">
  <div class="metric-header">
    <span class="metric-id" style="color:{colors["m3"]}">M3</span>
    <span class="metric-title">Throughput</span>
  </div>
  <p class="metric-desc">Sequential writes per second. Each write waits for a quorum commit before the next is sent. This is the lower bound — pipelining would be higher.</p>
  <div class="throughput-display" style="color:{colors["m3"]}">{f"{m3:.1f}" if m3 else "—"}<span class="tput-unit"> writes/sec</span></div>
  <p class="metric-stats">{"50 sequential writes, 2 runs" if m3 else "no data"}</p>
</div>'''

    # Summary table rows
    rows = [
        ("M1", "Election time", _stats(m1, "ms") if m1 else "—"),
        ("M2", "Write latency", _stats(m2, "ms") if m2 else "—"),
        ("M3", "Throughput", f"{m3:.1f} writes/sec" if m3 else "—"),
        ("M4", "Rejoin time", _stats(m4, "ms") if m4 else "—"),
        ("M5", "Partition detection", _stats(m5, "ms") if m5 else "—"),
    ]
    table_rows = "".join(
        f'<tr><td class="td-id">{r[0]}</td><td>{r[1]}</td><td class="td-stats">{r[2]}</td></tr>'
        for r in rows
    )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>RaftLab — Measurement Report</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    font-family: "Segoe UI", system-ui, sans-serif;
    background: #f7f6f3;
    color: #2e2e2e;
    padding: 32px 40px 60px;
    max-width: 860px;
    margin: 0 auto;
  }}
  h1 {{ font-size: 1.6rem; color: #3d6b57; margin-bottom: 4px; }}
  .subtitle {{ font-size: 0.85rem; color: #999; margin-bottom: 36px; }}

  h2 {{ font-size: 0.78rem; color: #aaa; margin: 36px 0 16px;
        text-transform: uppercase; letter-spacing: 0.1em; font-weight: 600; }}

  /* Summary table */
  table {{ width: 100%; border-collapse: collapse; margin-bottom: 40px; }}
  th {{ text-align: left; font-size: 0.75rem; color: #bbb;
        text-transform: uppercase; letter-spacing: 0.06em;
        padding: 6px 12px; border-bottom: 1px solid #e8e6e1; }}
  td {{ padding: 10px 12px; border-bottom: 1px solid #eeece8;
        font-size: 0.88rem; vertical-align: top; }}
  tr:hover td {{ background: #f0ede8; }}
  .td-id {{ color: #5a8f75; font-weight: 600; width: 48px; }}
  .td-stats {{ color: #888; font-family: monospace; font-size: 0.82rem; }}

  /* Metric blocks */
  .metric {{
    background: #ffffff;
    border: 1px solid #e8e6e1;
    border-radius: 8px;
    padding: 20px 24px;
    margin-bottom: 20px;
    box-shadow: 0 1px 4px rgba(0,0,0,0.04);
  }}
  .metric-header {{ display: flex; align-items: baseline; gap: 12px; margin-bottom: 8px; }}
  .metric-id {{ font-size: 0.78rem; font-weight: 700; font-family: monospace;
                letter-spacing: 0.08em; }}
  .metric-title {{ font-size: 1rem; font-weight: 600; color: #2e2e2e; }}
  .metric-desc {{ font-size: 0.84rem; color: #888; margin-bottom: 14px; line-height: 1.6; }}
  .chart-wrap {{ margin-bottom: 10px; }}
  .metric-stats {{ font-size: 0.8rem; color: #aaa; font-family: monospace; }}

  .throughput-display {{
    font-size: 3rem;
    font-weight: 700;
    font-family: monospace;
    margin: 16px 0 8px;
  }}
  .tput-unit {{ font-size: 1.2rem; font-weight: 400; }}

  footer {{ margin-top: 48px; font-size: 0.75rem; color: #bbb; text-align: center; }}
</style>
</head>
<body>

<h1>RaftLab</h1>
<p class="subtitle">Measurement Report &nbsp;·&nbsp; Generated {ts}</p>

<h2>Summary</h2>
<table>
  <thead><tr><th></th><th>Metric</th><th>Result</th></tr></thead>
  <tbody>{table_rows}</tbody>
</table>

<h2>Detailed Results</h2>

{metric_block(
    "m1", "Election time after leader crash",
    "Time from leader container kill to a new leader being observed on the remaining nodes. "
    "The bimodal distribution reflects randomised election timeouts (§5.2): "
    "fast elections occur when a follower was already near expiry; "
    "slow elections occur when both followers had recently reset their timers.",
    m1, "ms", colors["m1"]
)}

{metric_block(
    "m2", "Write latency (client to commit)",
    "Round-trip time from client PUT request to receiving success confirmation. "
    "Covers AppendEntries to a quorum of followers and the commit acknowledgement (§5.3). "
    "The first trial is sometimes higher due to connection warm-up.",
    m2, "ms", colors["m2"]
)}

{m3_block}

{metric_block(
    "m4", "Rejoin time after follower crash",
    "Time from follower container restart to the follower's commit_index matching the leader's. "
    "Covers WAL recovery on startup plus AppendEntries backfill (S1, S2). "
    "Rejoin time grows with the number of entries missed while the node was down.",
    m4, "ms", colors["m4"]
)}

{metric_block(
    "m5", "Partition detection and new election",
    "Time from Docker network disconnect of the leader to a new leader being observed "
    "on the majority partition. Slightly slower than a clean crash because the isolated "
    "leader continues sending RPCs that the others ignore until their timers expire (S4).",
    m5, "ms", colors["m5"]
)}

<footer>
  RaftLab &nbsp;·&nbsp; Ongaro &amp; Ousterhout (2014) &nbsp;·&nbsp; M120 Distributed Systems
</footer>

</body>
</html>"""

    with open(out_path, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"Report written → {out_path}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Generate RaftLab HTML measurement report")
    parser.add_argument("results_json", help="JSON results file from measure_simple.py --json")
    parser.add_argument("--out", default="report.html", help="Output HTML file")
    args = parser.parse_args()

    if not os.path.exists(args.results_json):
        sys.exit(f"Error: results file not found: {args.results_json!r}")

    with open(args.results_json, encoding="utf-8") as f:
        results = json.load(f)

    generate(results, args.out)


if __name__ == "__main__":
    main()

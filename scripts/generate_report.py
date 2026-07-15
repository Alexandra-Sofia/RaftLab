#!/usr/bin/env python3
"""Generate the visual RaftLab measurement report.

The output is a standalone HTML page. The dashboard also extracts the
<main id="measurement-report"> fragment and renders it natively.
"""
from __future__ import annotations

import argparse
import html
import json
import math
from pathlib import Path
from typing import Any

COLORS = {
    "m1": "#c47c6b",
    "m2": "#6b9ec4",
    "m3": "#6ba88a",
    "m4": "#9a7bb8",
    "m5": "#b8a46b",
    "m6": "#5a9e7a",
}


def esc(value: Any) -> str:
    return html.escape(str(value))


def number(value: Any, digits: int = 1) -> str:
    try:
        return f"{float(value):.{digits}f}"
    except (TypeError, ValueError):
        return "—"


def stats_text(metric: dict[str, Any], unit: str) -> str:
    if metric.get("status") != "pass":
        return f"FAILED: {esc(metric.get('error', 'unknown error'))}"
    bits = [f"n={metric.get('n', len(metric.get('samples', [])))}"]
    for key in ("min", "max", "mean", "median", "stdev"):
        if key in metric:
            bits.append(f"{key}={number(metric[key])}{unit}")
    return ", ".join(bits)


def bar_chart(samples: list[float], color: str, unit: str = "ms") -> str:
    if not samples:
        return '<div class="report-empty">No samples available.</div>'
    max_value = max(samples) or 1.0
    row_h = 36
    height = 20 + row_h * len(samples)
    bars = []
    for index, value in enumerate(samples, start=1):
        y = 10 + (index - 1) * row_h
        width = max(4, 350 * value / max_value)
        bars.append(
            f'<rect x="80" y="{y}" width="{width:.1f}" height="24" fill="{color}" rx="3" opacity="0.88"/>'
            f'<text x="72" y="{y+17}" text-anchor="end" fill="#cfcfcf" font-size="11" font-family="monospace">#{index}</text>'
            f'<text x="{min(446, 86+width):.1f}" y="{y+17}" fill="#f1f1f1" font-size="11" font-family="monospace">{value:.1f}{unit}</text>'
        )
    mean = sum(samples) / len(samples)
    mean_x = 80 + 350 * mean / max_value
    return (
        f'<svg class="report-chart" viewBox="0 0 480 {height}" role="img" aria-label="Measurement samples">'
        f'<rect width="480" height="{height}" fill="#1e1e2e" rx="6"/>'
        + "".join(bars)
        + f'<line x1="{mean_x:.1f}" y1="5" x2="{mean_x:.1f}" y2="{height-5}" stroke="#f0c040" stroke-width="1.5" stroke-dasharray="4,3"/>'
        + f'<text x="{min(440, mean_x+4):.1f}" y="14" fill="#f0c040" font-size="10" font-family="monospace">mean</text>'
        + "</svg>"
    )


def metric_card(metric_id: str, title: str, description: str, content: str, footer: str) -> str:
    color = COLORS[metric_id.lower()]
    return (
        f'<section class="report-metric" id="{metric_id.lower()}">'
        '<div class="report-metric-header">'
        f'<span class="report-metric-id" style="color:{color}">{esc(metric_id.upper())}</span>'
        f'<span class="report-metric-title">{esc(title)}</span></div>'
        f'<p class="report-metric-desc">{description}</p>'
        f'{content}'
        f'<p class="report-metric-stats">{footer}</p>'
        '</section>'
    )


def failure_content(metric: dict[str, Any]) -> tuple[str, str]:
    error = esc(metric.get("error", "unknown error"))
    return (
        f'<div class="report-verdict fail"><strong>Measurement failed</strong><span>{error}</span></div>',
        f"status=failed, duration={number(metric.get('duration_s'), 2)}s",
    )


def render_report(data: dict[str, Any]) -> str:
    cluster = data.get("cluster", {})
    metrics = data.get("metrics", {})
    generated = data.get("generated_at", "unknown")

    m1 = metrics.get("m1_election", {})
    m2 = metrics.get("m2_write_latency", {})
    m3 = metrics.get("m3_throughput", {})
    m4 = metrics.get("m4_rejoin", {})
    m5 = metrics.get("m5_partition", {})
    m6 = metrics.get("m6_full_restart", {})

    summary_rows: list[str] = []
    summary_defs = [
        ("M1", "Election time", f"mean {number(m1.get('mean'))} ms" if m1.get("status") == "pass" else "FAILED"),
        ("M2", "Client write latency", f"mean {number(m2.get('mean'))} ms" if m2.get("status") == "pass" else "FAILED"),
        ("M3", "Sequential throughput", f"{number(m3.get('ops_s'))} writes/s" if m3.get("status") == "pass" else "FAILED"),
        ("M4", "Follower catch-up", f"{number(m4.get('rejoin_ms'))} ms" if m4.get("status") == "pass" else "FAILED"),
        ("M5", "Partition recovery", f"{number(m5.get('election_ms'))} ms" if m5.get("status") == "pass" else "FAILED"),
        ("M6", "Full-cluster restart", f"{number(m6.get('recovery_ms'))} ms" if m6.get("status") == "pass" else "FAILED"),
    ]
    for metric_id, label, result in summary_defs:
        status_cls = "ok" if result != "FAILED" else "failed"
        summary_rows.append(
            f'<tr><td class="report-td-id">{metric_id}</td><td>{esc(label)}</td>'
            f'<td class="report-td-stats {status_cls}">{esc(result)}</td></tr>'
        )

    cards: list[str] = []
    if m1.get("status") == "pass":
        content = bar_chart([float(v) for v in m1.get("samples", [])], COLORS["m1"])
        transitions = " · ".join(esc(v) for v in m1.get("transitions", []))
        footer = stats_text(m1, "ms") + (f" · {transitions}" if transitions else "")
    else:
        content, footer = failure_content(m1)
    cards.append(metric_card(
        "M1", "Election time after leader crash",
        "Time from killing the current leader until exactly one replacement leader is observed on the surviving quorum. Variation is expected because election timeouts are randomized (§5.2).",
        content, footer,
    ))

    if m2.get("status") == "pass":
        content = bar_chart([float(v) for v in m2.get("samples", [])], COLORS["m2"])
        footer = stats_text(m2, "ms")
    else:
        content, footer = failure_content(m2)
    cards.append(metric_card(
        "M2", "Client write latency",
        "Round-trip time from PUT submission until the leader has replicated the entry to a quorum, committed it, applied it to the key-value state machine, and returned success.",
        content, footer,
    ))

    if m3.get("status") == "pass":
        content = (
            f'<div class="report-throughput" style="color:{COLORS["m3"]}">{number(m3.get("ops_s"))}'
            '<span>writes/sec</span></div>'
        )
        footer = f"{m3.get('writes', '—')} sequential writes in {number(m3.get('duration_s'), 2)}s"
    else:
        content, footer = failure_content(m3)
    cards.append(metric_card(
        "M3", "Sequential write throughput",
        "Writes are issued one after another, and every write waits for quorum commit and local application. This is intentionally a conservative lower-bound measurement rather than a pipelined benchmark.",
        content, footer,
    ))

    if m4.get("status") == "pass":
        content = (
            f'<div class="report-verdict pass"><strong>{number(m4.get("rejoin_ms"))} ms</strong>'
            f'<span>{esc(m4.get("node"))} caught up after missing {esc(m4.get("missed_writes"))} writes.</span></div>'
        )
        footer = "WAL recovery + AppendEntries backfill"
    else:
        content, footer = failure_content(m4)
    cards.append(metric_card(
        "M4", "Follower catch-up after restart",
        "A follower is stopped while the quorum commits additional entries. The measurement ends when the restarted follower applies the latest probe value.",
        content, footer,
    ))

    if m5.get("status") == "pass":
        content = (
            f'<div class="report-verdict pass"><strong>{number(m5.get("election_ms"))} ms</strong>'
            f'<span>{esc(m5.get("old_leader"))} isolated; majority elected {esc(m5.get("new_leader"))}.</span></div>'
        )
        footer = f"network={esc(m5.get('network'))}"
    else:
        content, footer = failure_content(m5)
    cards.append(metric_card(
        "M5", "Partition detection and majority recovery",
        "The leader is disconnected from the cluster network. Followers stop receiving valid heartbeats, their election timers expire, and the majority partition elects a replacement leader.",
        content, footer,
    ))

    if m6.get("status") == "pass":
        content = (
            f'<div class="report-verdict pass"><strong>{number(m6.get("recovery_ms"))} ms</strong>'
            f'<span>New leader: {esc(m6.get("new_leader"))}; committed value survived: {esc(m6.get("value_survived"))}.</span></div>'
        )
        footer = "All nodes restarted; state machine rebuilt from durable Raft state"
    else:
        content, footer = failure_content(m6)
    cards.append(metric_card(
        "M6", "Full-cluster restart recovery",
        "Every Raft node is restarted after a committed write. Recovery completes when a new leader is elected and the committed value is readable again from the rebuilt state machine.",
        content, footer,
    ))

    context = (
        '<div class="report-context">'
        f'<span><strong>Cluster</strong>{esc(cluster.get("size", "?"))} nodes</span>'
        f'<span><strong>Quorum</strong>{esc(cluster.get("quorum", "?"))}</span>'
        f'<span><strong>Initial leader</strong>{esc(cluster.get("initial_leader", "?"))}</span>'
        f'<span><strong>Persistence</strong>{esc(cluster.get("persistence", "?"))}</span>'
        f'<span><strong>Reads</strong>{esc(cluster.get("read_model", "?"))}</span>'
        '</div>'
    )

    return (
        '<main id="measurement-report" class="measurement-report">'
        '<div class="report-heading"><div><h1>RaftLab</h1>'
        f'<p>Measurement report · Generated {esc(generated)}</p></div>'
        '<span class="report-chip">Live cluster results</span></div>'
        + context
        + '<h2>Summary</h2><table class="report-summary"><thead><tr><th></th><th>Metric</th><th>Result</th></tr></thead>'
        + f'<tbody>{"".join(summary_rows)}</tbody></table>'
        + '<h2>Detailed results</h2>'
        + "".join(cards)
        + '<footer class="report-footer">RaftLab · Ongaro &amp; Ousterhout (2014) · M120 Distributed Systems</footer>'
        + '</main>'
    )


REPORT_CSS = r"""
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
@media(max-width:640px){.measurement-report{padding:16px}.report-heading{flex-direction:column}.report-metric{padding:16px}.report-throughput{font-size:2.2rem}}
"""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("results")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    data = json.loads(Path(args.results).read_text(encoding="utf-8"))
    fragment = render_report(data)
    document = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<title>RaftLab — Measurement Report</title>'
        '<style>*{box-sizing:border-box;margin:0;padding:0}body{font-family:"Segoe UI",system-ui,sans-serif;background:#f7f6f3}'
        + REPORT_CSS
        + '</style></head><body>'
        + fragment
        + '</body></html>'
    )
    Path(args.out).write_text(document, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

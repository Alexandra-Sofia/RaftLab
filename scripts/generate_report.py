#!/usr/bin/env python3
import argparse,html,json
from pathlib import Path
ap=argparse.ArgumentParser();ap.add_argument('results');ap.add_argument('--out',required=True);a=ap.parse_args()
d=json.loads(Path(a.results).read_text())
body=''.join(f'<tr><th>{html.escape(str(k))}</th><td><pre>{html.escape(json.dumps(v,indent=2))}</pre></td></tr>' for k,v in d.items())
Path(a.out).write_text(f'<!doctype html><html><head><meta charset="utf-8"><style>body{{font-family:system-ui;padding:24px}}table{{border-collapse:collapse;width:100%}}th,td{{border:1px solid #ddd;padding:10px;text-align:left}}pre{{margin:0}}</style></head><body><h1>RaftLab measurements</h1><table>{body}</table></body></html>')

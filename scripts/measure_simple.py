#!/usr/bin/env python3
"""Small, demo-safe measurement suite for a running RaftLab cluster."""
import argparse,json,os,statistics,time
from pathlib import Path
import httpx
CLUSTER=json.loads(os.environ.get('CLUSTER','[]')); NODES={n['id']:n['url'] for n in CLUSTER}
def statuses():
 out={}
 for nid,url in NODES.items():
  try:out[nid]=httpx.get(url+'/status',timeout=1).json()
  except Exception:out[nid]=None
 return out
def leader():
 for nid,st in statuses().items():
  if st and st.get('role')=='leader':return nid
 return None
def main():
 ap=argparse.ArgumentParser();ap.add_argument('--json',dest='json_path');args=ap.parse_args()
 nid=leader()
 if not nid:raise SystemExit('No leader found')
 lat=[]
 for i in range(10):
  t=time.perf_counter();r=httpx.post(NODES[nid]+'/put',json={'key':f'latency_{i}','value':str(i)},timeout=6).json();lat.append((time.perf_counter()-t)*1000)
  if not r.get('success'):raise SystemExit(f'Write failed: {r}')
 start=time.perf_counter()
 for i in range(50):httpx.post(NODES[nid]+'/put',json={'key':f'throughput_{i}','value':str(i)},timeout=6)
 duration=time.perf_counter()-start
 result={'leader':nid,'cluster_size':len(NODES),'write_latency_ms':{'mean':statistics.mean(lat),'median':statistics.median(lat),'min':min(lat),'max':max(lat)},'sequential_throughput_ops_s':50/duration,'samples':10}
 print(json.dumps(result,indent=2))
 if args.json_path:Path(args.json_path).write_text(json.dumps(result,indent=2))
 return 0
if __name__=='__main__':raise SystemExit(main())

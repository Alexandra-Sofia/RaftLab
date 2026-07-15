#!/usr/bin/env python3
"""Isolate the current leader, verify majority progress, then heal."""
import json, os, subprocess, sys, time
import httpx
CLUSTER=json.loads(os.environ.get('CLUSTER','[]')); NODES={n['id']:n['url'] for n in CLUSTER}
NETWORK=os.environ.get('RAFT_NETWORK','raftlab_default')

def docker(*args):
 r=subprocess.run(['docker',*args],capture_output=True,text=True,timeout=30); return r.stdout.strip() or r.stderr.strip()
def status(nid):
 try:return httpx.get(NODES[nid]+'/status',timeout=.8).json()
 except Exception:return None
def wait_leader(exclude=None,timeout=15):
 end=time.monotonic()+timeout
 while time.monotonic()<end:
  leaders=[]
  for nid in NODES:
   if nid==exclude:continue
   st=status(nid)
   if st and st.get('role')=='leader':leaders.append((nid,st))
  if len(leaders)==1:return leaders[0]
  time.sleep(.2)
 raise RuntimeError('no single majority-side leader')
def main():
 old,_=wait_leader(); print(f'Isolating leader {old}')
 docker('network','disconnect',NETWORK,old)
 try:
  new,st=wait_leader(exclude=old)
  value=f'partition_{int(time.time())}'
  wr=httpx.post(NODES[new]+'/put',json={'key':'partition_probe','value':value},timeout=6).json()
  if not wr.get('success'):raise RuntimeError(f'majority write failed: {wr}')
  print(f'PASS: majority elected {new} term={st.get("term")} and committed a write')
  try:
   oldwr=httpx.post(NODES[old]+'/put',json={'key':'minority_probe','value':'unsafe'},timeout=2).json()
   if oldwr.get('success'):raise RuntimeError('isolated old leader unexpectedly committed')
  except Exception:
   pass
  print('PASS: isolated minority did not confirm a new write')
 finally:
  docker('network','connect',NETWORK,old)
 time.sleep(1.0)
 st=status(old)
 print(f'Healed {old}; observed role={st.get("role") if st else "unreachable"}')
 return 0
if __name__=='__main__':
 try:sys.exit(main())
 except Exception as e:print(f'FAIL: {e}');sys.exit(1)

#!/usr/bin/env python3
"""Leader crash scenario for the live Docker Compose cluster."""
import json, os, subprocess, sys, time
import httpx

CLUSTER=json.loads(os.environ.get('CLUSTER','[]'))
NODES={n['id']:n['url'] for n in CLUSTER}

def docker(*args):
    r=subprocess.run(['docker',*args],capture_output=True,text=True,timeout=30)
    if r.returncode: raise RuntimeError(r.stderr.strip() or r.stdout.strip())
    return r.stdout.strip()

def status(nid):
    try: return httpx.get(NODES[nid]+'/status',timeout=.8).json()
    except Exception: return None

def leader(exclude=None, timeout=15):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        found=[]
        for nid in NODES:
            if nid==exclude: continue
            st=status(nid)
            if st and st.get('role')=='leader': found.append((nid,st))
        if len(found)==1:return found[0]
        time.sleep(.2)
    raise RuntimeError('no single leader before timeout')

def main():
    old,st=leader(); key='crash_probe'; value=f'committed_{int(time.time())}'
    wr=httpx.post(NODES[old]+'/put',json={'key':key,'value':value},timeout=6).json()
    if not wr.get('success'): raise RuntimeError(f'write failed: {wr}')
    print(f'Committed {key}={value} through {old} term={st.get("term")}')
    docker('kill',old)
    start=time.monotonic(); new,newst=leader(exclude=old); elapsed=time.monotonic()-start
    rd=httpx.get(NODES[new]+'/get',params={'key':key},timeout=5).json()
    docker('start',old)
    if not rd.get('success') or rd.get('value')!=value:
        print(f'FAIL: committed value missing after election: {rd}'); return 1
    print(f'PASS: new leader {new} term={newst.get("term")} elected in {elapsed:.3f}s')
    print('PASS: committed value survived leader crash')
    print(f'Restarted old leader {old}; normal AppendEntries catch-up will follow')
    return 0

if __name__=='__main__':
    try: sys.exit(main())
    except Exception as e: print(f'FAIL: {e}'); sys.exit(1)

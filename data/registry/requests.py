#!/usr/bin/env python3
"""Dataset request queue (data/registry/requests.json).
  requests.py add <requester> "<series wanted>" [--upstream massive|quantum-data|mind|bellwether]
  requests.py list [--open]
  requests.py update <id> <status: open|in_progress|fulfilled|declined> [--path P] [--note N]
Gatekeeper (massive seat) updates status; desks read with `list`."""
import json,sys,os,time
F=os.path.join(os.path.dirname(os.path.abspath(__file__)),'requests.json')
R=json.load(open(F)) if os.path.exists(F) else []
a=sys.argv[1:]
def opt(n):
    return a[a.index(n)+1] if n in a else None
if not a or a[0]=='list':
    for r in R:
        if '--open' in a and r['status'] in ('fulfilled','declined'): continue
        print(f"{r['id']} [{r['status']}] {r['requester']}: {r['series']} (upstream {r.get('upstream','?')}) {r.get('path','')} {r.get('note','')}")
elif a[0]=='add':
    r={'id':f"r{len(R)+1}",'requester':a[1],'series':a[2],'status':'open','created':time.strftime('%Y-%m-%dT%H:%M:%S'),'upstream':opt('--upstream')};R.append(r);print(r['id'])
elif a[0]=='update':
    for r in R:
        if r['id']==a[1]:
            r['status']=a[2]
            for k,o in (('path','--path'),('note','--note')):
                if opt(o): r[k]=opt(o)
            r['updated']=time.strftime('%Y-%m-%dT%H:%M:%S')
json.dump(R,open(F,'w'),indent=1)

"""Publish desk signals from outbox dirs a desk can write (registry dir is not writable from k8s pods).
Each outbox contains <name>.parquet + <name>.json {desk,name,pit,lag,universe,desc,[horizon],[owner]}.
A pair is published when the parquet mtime is newer than state[<desk>__<name>]; publish_signal.py validates (REJECT => reported, state not advanced).
Prints one line per signal. Outboxes listed in OUTBOXES."""
import json,os,subprocess,sys,glob
H=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTBOXES=['/mnt/s7bulk/tradedesk/overflow/fun-model/data/publish_outbox']   # desk moved it off the NAS; old NAS path no longer exists
ST=os.path.join(H,'outbox_state.json');st=json.load(open(ST)) if os.path.exists(ST) else {}
for ob in OUTBOXES:
    for j in sorted(glob.glob(ob+'/*.json')):
        pq=j[:-5]+'.parquet'
        if not os.path.exists(pq):continue
        m=json.load(open(j));k=f"{m['desk']}__{m['name']}";mt=os.path.getmtime(pq)
        if st.get(k,0)>=mt:continue
        a=[sys.executable,os.path.join(H,'publish_signal.py'),'--desk',m['desk'],'--name',m['name'],'--file',pq,'--pit',m['pit'],'--lag',m['lag'],'--universe',m['universe'],'--desc',m['desc']]
        if m.get('horizon'):a+=['--horizon',str(m['horizon'])]
        if m.get('owner'):a+=['--owner',m['owner']]
        r=subprocess.run(a,capture_output=True,text=True)
        print(k,'OK' if r.returncode==0 else 'FAIL',(r.stdout+r.stderr).strip().splitlines()[-1:] )
        if r.returncode==0:st[k]=mt
json.dump(st,open(ST,'w'))

"""test only: old file -> add_column -> puts with `against` under the new entry, read back through the door"""
import json,os,sys,subprocess,time
import pyarrow as pa, pyarrow.parquet as pq
from qfdata.asof import registry as Q
W='/w';N='vbt_panel_bars_v1';d=f'{W}/store/{N}'
r=json.load(open('/live/registry_v0.json')); e=json.load(open('/live/gens/stage-vbtagainst/entry.json')); al=r.get('aliases') or {}
old=[x for x in r['datasets'] if x['name']==N][0]
def reg(x,f,loc):
    x=json.loads(json.dumps(x)); 
    if loc: x['storage']['location']=d
    ds=[x if y['name']==N else y for y in r['datasets']]; t=dict(r,datasets=ds,generation=Q.generation(ds,al)); Q.validate(t); json.dump(t,open(f,'w')); return t['generation']
reg(old,W+'/old.json',1); reg(e,W+'/new.json',1); print('entry',Q.entry_sha256(e),'gen',reg(e,W+'/final.json',0))
R='''
import sys
from qfdata.asof import store_door as D, envelope as E
try:
    t=D.lookup_arrow("vbt_panel_bars_v1",{"panel":["__massive_test__"]},E.Window(1798700000000000000,1798900000000000000),as_of=1798800000000000000)
    t=t[0] if isinstance(t,tuple) else t
    print(t.num_rows,"rows, against" , t.column("against").to_pylist()[:3] if "against" in t.column_names else "no column")
except Exception as x: print("ERR",type(x).__name__,str(x)[:300])
'''
def read(reg,lab):
    p=subprocess.run([sys.executable,'-c',R],env=dict(os.environ,QF_REGISTRY_V0=reg),capture_output=True,text=True); print(lab,':',p.stdout.strip() or p.stderr[-400:])
read(W+'/old.json','old entry, old file'); read(W+'/new.json','new entry, old file')
before=pq.read_table(d+'/versions.parquet')
print(subprocess.run([sys.executable,'/live/gens/stage-vbtagainst/add_column.py',d],capture_output=True,text=True))
read(W+'/old.json','old entry, new file'); read(W+'/new.json','new entry, new file')
os.environ['QF_REGISTRY_V0']=W+'/new.json'
from qfdata.asof import store_put as P, store_door as D, envelope as E, parquet_append as A
o=A.append; used=[]; A.append=lambda *a:(used.append(o(*a)),used[-1])[1]
base=before.to_pylist()[-1]; cols=[c for c in e['schema'] if c!='received_ns']
ty=P._types(); now=time.time_ns(); ns=now//60_000_000_000*60_000_000_000-3600*10**9; n=len(base['names'])
cases=[['']*n, ['SPY' if i%3==0 else '' for i in range(n)], [], ['']*(n-1)+['QQQ']]
def tab(i,c,**k):
    x=dict(base,bar_at=ns+i*60*10**9,against=c,**k); return pa.table({q:pa.array([x.get(q)],ty[e['schema'][q]]) for q in cols if q in x})
for i,c in enumerate(cases):
    h,t=P.parse(P.frame({'store':N,'writer':e['writer']},tab(i,c))); m=P.put(h,t); assert m['written']==1 and not m['refused'],m
m=P.put(h,t); print('same again noop',m['noop'],m['refused'])
print('changed "" ->',P.put({'store':N,'writer':e['writer']},tab(0,[None]+['']*(n-1)))['refused']['code'])
print('without the column ->',P.put({'store':N,'writer':e['writer']},tab(9,[]).drop_columns(['against']))['refused'])
print('block-copy append used',used)
v=pq.read_table(d+'/versions.parquet'); print('old rows unchanged',v.slice(0,before.num_rows).drop_columns(['against']).equals(before), v.num_rows)
time.sleep(2.5)
t=D.lookup_arrow(N,{'panel':['__massive_test__']},E.Window(ns-1,now+10**12),as_of=time.time_ns()); t=t[0] if isinstance(t,tuple) else t
g=sorted(zip(t.column('bar_at').to_pylist(),t.column('against').to_pylist())); print('read back identical',[x[1] for x in g]==cases,len(g))

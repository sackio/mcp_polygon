# available_at = max(snap+1 day 00:00 ET, fetched_at) (quantum-reviewer d8060453 #9, 11-28). Rows written before fetched_at existed carry
# fetched_at NaT and available_at 2026-11-02 09:02:06 ET, the file's mtime then (every snap through 2026-10-31 was in the file by that time).
# Month-end ticker listing snapshot -> appends snap=<last calendar day of previous month> to ticker_snapshots_monthend.parquet.
# Massive /v3/reference/tickers?date=<snap>, market=stocks, active true+false (as-of listing). Idempotent: skips existing snap. Env SNAP=YYYY-MM-DD overrides; DRY=1 compares to existing without writing.
import requests,pandas as pd,os,datetime as D
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','..')
P=R+'/data/refdata/ticker_snapshots_monthend.parquet'
key=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'/.env') if l.startswith('POLYGON_API_KEY=')][0]
H={'Authorization':'Bearer '+key}
snap=os.environ.get('SNAP') or (D.date.today().replace(day=1)-D.timedelta(days=1)).isoformat()
old=pd.read_parquet(P)
if snap in set(old.snap) and not (os.environ.get('DRY')=='1'):print('exists',snap);raise SystemExit
rows=[]
for act in('true','false'):
    url='https://api.massive.com/v3/reference/tickers';p={'market':'stocks','active':act,'date':snap,'limit':1000}
    while url:
        r=requests.get(url,params=p,headers=H,timeout=60);r.raise_for_status();j=r.json();rows+=j.get('results',[])
        url=j.get('next_url');p={}
d=pd.DataFrame(rows).drop_duplicates('ticker')
d['snap']=snap;d['active_flag']=d['active'] if 'active' in d else True
d['fetched_at']=pd.Timestamp.now(tz='UTC');d['available_at']=max(pd.Timestamp(snap,tz='America/New_York')+pd.Timedelta(days=1),d.fetched_at.iloc[0].tz_convert('America/New_York'))
for c in old.columns:
    if c not in d:d[c]=None
d=d[list(old.columns)]
if (os.environ.get('DRY')=='1'):
    o=old[old.snap==snap];print('new',len(d),'old',len(o),d.type.value_counts().head(3).to_dict(),o.type.value_counts().head(3).to_dict());raise SystemExit
last=old[old.snap==old.snap.max()]
assert len(d)>=0.9*len(last),('shrunk',len(d),len(last))
out=pd.concat([old,d],ignore_index=True);out.to_parquet(P+'.tmp',index=False);os.replace(P+'.tmp',P)
print('ticker_snapshots_monthend',snap,len(d),d.type.value_counts().head(4).to_dict())

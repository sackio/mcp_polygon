"""apis federal-reserve-communications (federalreserve.gov indexes) -> refdata/fed_communications.parquet. APPEND-ONLY.
Types: fomcStatement fomcMinutes speech testimony discountRateMinutes monetaryPolicy pressRelease. Key url; a new row is appended when url is new or text hash changed (captured_at = now).
available_at = datetimeUtc (Fed's own release stamp; INFERRED date-level only when time_exact=False i.e. time 00:00/empty). Full text kept in `text`; statements carry fedFundsTargetRange/policyAction/votes/dissents (json in `extra`).
Gateway returns max 100 items per call -> windows split recursively until count<100. First run = backfill from 1993-01-01 (rows backfill=True mean captured later than release); daily run = last 30 days.
Env START overrides the start date."""
import os,re,sys,json,hashlib,requests,pandas as pd,datetime as dt
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fed_communications.parquet'
U='https://api.pushbuild.com/federal-reserve-communications/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
T=["fomcStatement","fomcMinutes","speech","testimony","discountRateMinutes","monetaryPolicy","pressRelease"]
BASE=['type','title','datetime','date','time','timezone','datetimeUtc','speaker','speakerRole','location','pressCategory','note','videoUrl','url','releaseTime','relatedLinks','pdfUrl','wordCount','text']
def q(t,a,b):
    body={'types':[t],'dateFrom':a.isoformat(),'dateTo':b.isoformat(),'maxItems':500,'includeText':True}
    for k in range(4):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=body,timeout=290);r.raise_for_status();return r.json()
        except Exception as e:print('retry',t,a,b,str(e)[:80],flush=True)
    return None
def win(t,a,b,out):
    j=q(t,a,b)
    if j is None:print('FAIL',t,a,b,flush=True);return
    n=len(j['items'])
    if (j.get('truncated') or n>=100) and (b-a).days>=1:
        m=a+(b-a)/2
        win(t,a,m,out);win(t,m+dt.timedelta(days=1),b,out);return
    if j.get('truncated') or n>=100:print('TRUNC',t,a,b,n,flush=True)
    out+=j['items']
old=pd.read_parquet(O) if os.path.exists(O) else None
back=old is None
end=dt.date.today();start=dt.date.fromisoformat(os.environ.get('START','1993-01-01')) if back else end-dt.timedelta(days=30)
rows=[]
for t in T:
    a=start
    while a<=end:
        b=min(dt.date(a.year+4,12,31) if back else end,end)
        got=[];win(t,a,b,got);rows+=got;print(t,a,b,len(got),flush=True)
        a=b+dt.timedelta(days=1)
d=pd.DataFrame(rows)
if d.empty:print('no rows');sys.exit()
ex=[c for c in d.columns if c not in BASE]
for c in BASE:
    if c not in d:d[c]=None
d['extra']=d[ex].apply(lambda r:json.dumps({k:x for k,x in r.items() if x is not None and x==x},default=str),axis=1)
for c in ('relatedLinks',):d[c]=d[c].map(lambda x:json.dumps(x) if isinstance(x,(list,dict)) else x)
d=d[BASE+['extra']].drop_duplicates(['url','type'])
d['text_hash']=d.text.fillna('').map(lambda s:hashlib.sha1(s.encode()).hexdigest())
d['available_at']=pd.to_datetime(d.datetimeUtc,utc=True,errors='coerce')
d['time_exact']=~d.time.fillna('').isin(['','00:00'])
d['captured_at']=pd.Timestamp.now(tz='UTC');d['backfill']=back
if old is not None:
    seen=set(zip(old.url,old.type,old.text_hash));d=d[[k not in seen for k in zip(d.url,d.type,d.text_hash)]]
    d['backfill']=False
out=d if old is None else pd.concat([old,d],ignore_index=True)
out=out.sort_values(['available_at','url']).reset_index(drop=True)
out.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
print('fed_communications',len(out),'new',len(d),out.type.value_counts().to_dict(),out.available_at.min(),out.available_at.max())

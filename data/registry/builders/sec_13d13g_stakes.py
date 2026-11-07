"""SEC Schedule 13D/13G 5%+ stakes (apis sec-13d-13g-stakes, EDGAR XML, Dec 2024+) -> data/refdata/sec_13d13g_stakes.parquet. One row per reporting person per filing.
Cols (from apis): form, kind, amendment(No), issuerName/Cik, cusip, securityClass, eventDate, filedDate, acceptedAt(null in market-wide mode), filerCik, accession, url, purpose, reporting person + shares/percent/voting-dispositive power ...
available_at = acceptedAt if present else filedDate 23:59 America/New_York (INFERRED: market-wide mode has no acceptance time; the true acceptance is <= that). Append-only on value change.
Daily run: last 5 days of filings. START=YYYY-MM-DD env = backfill (full: 2024-12-01). Windows 2d, halved when a call hits 500 rows / 2000 filings."""
import os,sys,datetime as dt,pandas as pd
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));from _apis_util import call,merge,edgar_utc
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sec_13d13g_stakes.parquet'
st=os.environ.get('START');back=bool(st);end=dt.date.today();a=dt.date.fromisoformat(st) if st else end-dt.timedelta(days=5)
rows=[];bad=[]
def pull(x,y):
    j=call('sec-13d-13g-stakes',{'fromDate':x.isoformat(),'toDate':y.isoformat(),'maxItems':500,'maxFilings':2000},tries=6)
    if j is None:bad.append((x,y));return []
    nf=len({i.get('accession') for i in j['items']})
    if j.get('truncated') or j['count']>=500 or nf>=2000:
        if y>x:m=x+(y-x)//2;return pull(x,m)+pull(m+dt.timedelta(days=1),y)
        j=call('sec-13d-13g-stakes',{'fromDate':x.isoformat(),'toDate':y.isoformat(),'maxItems':20000,'maxFilings':20000},tries=6)   # one day can't split further: lift the cap
        if j is None or j.get('truncated'):bad.append(('TRUNC',x));return [] if j is None else j['items']
    return j['items']
import pickle
d=a;n=0
while d<=end:
    e=min(d+dt.timedelta(days=1),end)
    if any((d+dt.timedelta(days=i)).weekday()<5 for i in range((e-d).days+1)):rows+=pull(d,e)
    n+=1
    if n%20==0:
        print('at',d,len(rows),flush=True)
        if n%100==0:pickle.dump((d,rows,bad),open('/tmp/sub/stakes_ckpt.pkl','wb'))
    d=e+dt.timedelta(days=1)
import time
for rnd in range(3):  # source flaps: retry failed windows day by day
    if not bad:break
    todo=[b for b in bad if len(b)==2 and b[0]!='TRUNC'];bad=[b for b in bad if len(b)!=2 or b[0]=='TRUNC'];time.sleep(60)
    for (p,q) in todo:
        dd=p
        while dd<=q:
            if dd.weekday()<5:rows+=pull(dd,dd)
            dd+=dt.timedelta(days=1)
x=pd.DataFrame(rows).drop_duplicates(subset=[c for c in pd.DataFrame(rows).columns if c not in('purpose',)] if rows else None)
x['filedDate']=pd.to_datetime(x.filedDate)
fa=(x.filedDate+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
ac=edgar_utc(x.acceptedAt) if 'acceptedAt' in x else pd.Series(pd.NaT,index=x.index)
x['available_at']=ac.fillna(fa)
for c in('eventDate',):
    if c in x:x[c]=pd.to_datetime(x[c],errors='coerce')
for c in x.columns:
    if x[c].map(lambda v:isinstance(v,(list,dict))).any():x[c]=x[c].map(lambda v:str(v) if isinstance(v,(list,dict)) else v)
print('rows',merge(O,x,back),'range',x.filedDate.min().date(),x.filedDate.max().date(),'bad',bad[:6])

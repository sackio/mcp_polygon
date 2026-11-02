"""nasdaq_noncompliant: daily snapshot of Nasdaq's noncompliant-issuer + suspended/delisted lists (apis nasdaq-noncompliant-issuers)
-> refdata/nasdaq_noncompliant_snapshots_v1.parquet (append-only, one block of rows per capture).
PIT: as of time T use the latest capture with captured_at <= T (available_at = captured_at). A row absent from a capture = off the list.
Cols: captured_at, snap_date (ET date of capture), list (noncompliant|suspended), issuer, symbols (comma-joined), deficiency, market,
notificationDate, reason, status, effectiveDate, form25Date, id (source's row id), firstSeen/removedAt (source's own tracking, started 2026-10-25),
available_at. Runs from refresh_misc (daily 07:00 ET); a second run the same ET day replaces that day's block."""
import os,requests,pandas as pd
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/';O=R+'nasdaq_noncompliant_snapshots_v1.parquet'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').readline().strip().split('=',1)[-1]
j=requests.post('http://192.168.1.168:8091/nasdaq-noncompliant-issuers/run',json={'maxItems':100000},headers={'X-RapidAPI-Proxy-Secret':S},timeout=300).json()
it=j.get('items') or []
if len(it)<50 or j.get('truncated'):raise SystemExit(f'suspicious pull: {len(it)} rows truncated={j.get("truncated")}; existing parquet left unchanged')
now=pd.Timestamp.now(tz='UTC');d=pd.DataFrame(it);d['symbols']=d.symbols.map(lambda s:','.join(s or []))
for c in('deficiency','market','notificationDate','reason','status','effectiveDate','form25Date','removedAt'):
    if c not in d:d[c]=None
d['captured_at']=now;d['available_at']=now;d['snap_date']=now.tz_convert('America/New_York').strftime('%Y-%m-%d')
d=d.astype({c:'string' for c in d.columns if c not in('captured_at','available_at','onList')})
if os.path.exists(O):
    old=pd.read_parquet(O);old=old[old.snap_date!=d.snap_date.iloc[0]];d=pd.concat([old,d],ignore_index=True)
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('nasdaq_noncompliant',len(it),'rows; snapshots',d.snap_date.nunique())

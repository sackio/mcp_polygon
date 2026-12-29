"""US economic release calendar (BLS, BEA, Census, Fed incl. FOMC) via apis us-economic-calendar -> refdata/econ_calendar.parquet
(+ econ_calendar_snapshots.parquet append-only: new/changed rows with captured_at, from 2026-10-15).
Columns: date,time,event_at(UTC),agency,release,referencePeriod,highImpact,sourceUrl. Schedule only, NO actual values.
A run only adds: a row whose event_at has passed is never changed or dropped; a release first listed after its own time goes to the snapshots only.
PIT: event_at is when the release happens; a row for a future date is known only from the capture that first listed it (snapshots.captured_at);
rows before 2026-10-15 are the schedule as of 2026-10-15 (revisions to past schedules not visible). Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd,time
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
def pull(a,b):
    for k in range(4):
        try:
            r=requests.post('http://192.168.1.168:8091/us-economic-calendar/run',headers=H,json={'dateFrom':a,'dateTo':b},timeout=180)
            if r.status_code==200:
                j=r.json()
                if j.get('truncated'):print('TRUNCATED',a,b)
                return j.get('items',[])
        except Exception:pass
        time.sleep(3*(k+1))
    raise SystemExit(f'FAIL no answer for {a}..{b}, files left as they were')   # an empty month would drop its releases
today=pd.Timestamp.today().normalize();p=R+'econ_calendar.parquet'
start=pd.Timestamp('2010-01-01') if not os.path.exists(p) else today-pd.Timedelta(days=60)
rows=[];s=start
while s<=today+pd.Timedelta(days=120):
    e=min(s+pd.offsets.MonthEnd(0),today+pd.Timedelta(days=120))
    rows+=pull(s.date().isoformat(),e.date().isoformat());s=e+pd.Timedelta(days=1)
d=pd.DataFrame(rows);late=None
if len(d):
    d['event_at']=pd.to_datetime(d.datetime,utc=True,errors='coerce')
    d=d[['date','time','event_at','agency','release','referencePeriod','highImpact','sourceUrl']].drop_duplicates(['event_at','agency','release'])
    d['date']=pd.to_datetime(d.date)
    if os.path.exists(p):
        import _keep_held
        now=pd.Timestamp.now('UTC');d,late=_keep_held.calendar(pd.read_parquet(p),d,now)   # 12-29: rows whose time has passed stay as written
        if len(late):print('first listed after their own time, kept only in the snapshots file:',late[['event_at','agency','release']].astype(str).values.tolist())
    d=d.sort_values(['event_at','agency','release']).reset_index(drop=True)
    sp=R+'econ_calendar_snapshots.parquet'
    s2=d[d.date>=today-pd.Timedelta(days=1)].copy()
    if late is not None and len(late):s2=pd.concat([s2,late[s2.columns]],ignore_index=True)
    s2['captured_at']=pd.Timestamp.now('UTC')
    if os.path.exists(sp):
        ol=pd.read_parquet(sp);seen=set(zip(ol.event_at,ol.agency,ol.release,ol.referencePeriod.fillna('')))
        s2=s2[[ (a,b,c,(r or '')) not in seen for a,b,c,r in zip(s2.event_at,s2.agency,s2.release,s2.referencePeriod)]]
        s2=pd.concat([ol,s2],ignore_index=True)
    s2.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp)
    d.to_parquet(p+'.part',index=False);os.replace(p+'.part',p)
    print('rows',len(d),d.date.min().date(),d.date.max().date(),'snap',len(s2))

"""cik_ticker_map: point-in-time CIK <-> ticker map from Massive /v3/reference/tickers?market=stocks&date=D (active=true AND
active=false), the same source as the original monthly build (2003-09-30..2026-09-30, 277 month-end snapshots; probe 11-15: KTII
date=2026-09-30 active=false returns cik 0000000020, as in the map). quantum-data 11-15 (navigator 02:47): it had no builder and froze at
2026-09-30. Daily from 2026-10-01: each date D is fetched once and kept raw in refdata/cik_ticker_snapshots/D.parquet (cik, ticker,
name, type, active), which is the point-in-time history; the summary map is then updated per (cik, ticker):
first_snapshot (first date seen), last_snapshot, n_snapshots, active_last (active flag at last_snapshot), name/type from the latest.
⛔ n_snapshots counts MONTH-END snapshots through 2026-09-30 and DAILY (weekday) snapshots after: do not read it as a duration.
usage: cik_ticker_map.py [--raw] [YYYY-MM-DD ...]   --raw: write cik_ticker_snapshots/D.parquet only (any date), no map update
       cik_ticker_map.py [YYYY-MM-DD ...]   default: today (America/New_York); dates already in cik_ticker_snapshots/ are skipped.
       cik_ticker_map.py --check YYYY-MM-DD  fetch D and compare with the map's rows whose last_snapshot == D; no write."""
import requests,pandas as pd,os,sys,datetime as dt,time
from zoneinfo import ZoneInfo
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','..')
key=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'/.env') if l.startswith('POLYGON_API_KEY=')][0]
H={'Authorization':'Bearer '+key};D=R+'/data/refdata/';M=D+'cik_ticker_map.parquet';SN=D+'cik_ticker_snapshots/'
def snap(day):
    rows=[]
    for act in ('true','false'):
        url='https://api.massive.com/v3/reference/tickers';p={'market':'stocks','active':act,'date':day,'limit':1000}
        while url:
            for i in range(5):
                try:r=requests.get(url,params=p,headers=H,timeout=60);r.raise_for_status();break
                except Exception:
                    if i==4:raise
                    time.sleep(5*(i+1))
            j=r.json();rows+=j.get('results',[]);url=j.get('next_url');p={}
    d=pd.DataFrame(rows)
    for c in ('cik','ticker','name','type','active'):
        if c not in d:d[c]=None
    d=d[d.cik.notna()&(d.cik!='')][['cik','ticker','name','type','active']].drop_duplicates(['cik','ticker'],keep='first').reset_index(drop=True)
    d['active']=d.active.astype(bool);return d
m=pd.read_parquet(M)
if sys.argv[1:2]==['--check']:
    day=sys.argv[2];s=snap(day);o=m[m.last_snapshot==day]
    a=set(zip(o.cik,o.ticker));b=set(zip(s.cik,s.ticker))
    print('check',day,'map pairs with last_snapshot==D',len(a),'| fetched pairs',len(b),'| in both',len(a&b),'| map only',len(a-b),'| fetched only',len(b-a))
    j=o.merge(s,on=['cik','ticker'],suffixes=('_m','_s'));print('active_last agrees',int((j.active_last==j.active).sum()),'of',len(j),'| type agrees',int((j.type_m.fillna('')==j.type_s.fillna('')).sum()))
    print('map only sample',sorted(a-b)[:8]);print('fetched only sample',sorted(b-a)[:8]);sys.exit(0)
RAW='--raw' in sys.argv  # backfill raw snapshot files only (no map update), e.g. month-ends inside the frozen history (thread-tradedesk-20 11-15)
days=[x for x in sys.argv[1:] if x!='--raw'] or [dt.datetime.now(ZoneInfo('America/New_York')).strftime('%Y-%m-%d')]
os.makedirs(SN,exist_ok=True)
for day in sorted(days):
    f=SN+day+'.parquet'
    if os.path.exists(f):print(day,'already snapshotted');continue
    if not RAW and day<=m.last_snapshot.max() and day<='2026-09-30':print(day,'inside the frozen monthly history, skipped');continue
    s=snap(day)
    if len(s)==0:print(day,'cik_ticker_map FAILED: 0 rows fetched',flush=True);sys.exit(1)   # 11-26 quantum-navigator 8ef8896d: a point-in-time snapshot must fail its Job, not write nothing silently
    s.to_parquet(f+'.tmp',index=False);os.replace(f+'.tmp',f)
    if RAW:print(day,'raw snapshot',len(s),'active',int(s.active.sum()));continue
    k=m.merge(s,on=['cik','ticker'],how='outer',suffixes=('','_s'),indicator=True)
    seen=k._merge!='left_only';new=k._merge=='right_only'
    k.loc[new,'first_snapshot']=day;k.loc[new,'n_snapshots']=0
    upd=seen&(k.last_snapshot.fillna('')<day)
    k.loc[upd,'n_snapshots']=k.loc[upd,'n_snapshots']+1;k.loc[upd,'last_snapshot']=day;k.loc[upd,'active_last']=k.loc[upd,'active']
    k.loc[upd,'name']=k.loc[upd,'name_s'];k.loc[upd,'type']=k.loc[upd,'type_s']
    m=k[['cik','ticker','name','type','first_snapshot','last_snapshot','n_snapshots','active_last']+(['cik_basis'] if 'cik_basis' in k else [])].astype({'n_snapshots':'int64','active_last':bool}).sort_values(['cik','ticker']).reset_index(drop=True)
    m.to_parquet(M+'.tmp',index=False);os.replace(M+'.tmp',M)
    print(day,'snapshot',len(s),'pairs (active',int(s.active.sum()),') | new pairs',int(new.sum()),'| map',len(m))
    # CIK gate + recovery (navigator-8 / quantum-navigator 12-07): same operating rule as the month-end lanes; fails the build on a violation
    import cik_ticker_map_gate; cik_ticker_map_gate.main()

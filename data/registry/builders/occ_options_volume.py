"""apis occ-options-volume -> refdata/occ_options_volume.parquet (per underlying per day, top 500 by volume, gateway cap) and
refdata/occ_daily_totals.parquet (market-wide equity/index/futures contracts). Contracts; OCC sides halved. available_at = date 23:59 ET (INFERRED;
apis says same-evening data). Append-only on (date, underlying) with captured_at; nightly re-reads the last 5 days and appends only changed rows.
Backfill start 2024-10-01 (apis returns 0 rows before ~2024-11). Weekend/holiday days return 0 and are skipped."""
import os,re,sys,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
V=R+'occ_options_volume.parquet';T=R+'occ_daily_totals.parquet'
k=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
H={'X-RapidAPI-Proxy-Secret':k};U='http://192.168.1.168:8091/occ-options-volume/run'
def post(b):
    for i in range(3):
        try:
            r=requests.post(U,headers=H,json=b,timeout=250)
            if r.status_code==200:return r.json()
        except Exception:pass
    print('FAIL',b);return None
old=pd.read_parquet(V) if os.path.exists(V) else None
today=pd.Timestamp.today().normalize()
start=pd.Timestamp('2024-10-01') if old is None else today-pd.Timedelta(days=5)
rows=[];nt=0
for d in pd.bdate_range(start,today):
    j=post({'dateFrom':str(d.date()),'dateTo':str(d.date())})
    if j and j.get('items'):
        rows+=j['items']
        if j.get('count',0)>=500 and not j.get('truncated'):pass
for c in range(1):pass
def ap(path,new,key):
    if not len(new):return None
    new['available_at']=(pd.to_datetime(new['date'])+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    new['captured_at']=pd.Timestamp.now('UTC');new['date']=pd.to_datetime(new['date'])
    if 'roots' in new:new['roots']=new.roots.map(lambda v:';'.join(v) if isinstance(v,list) else v)
    o=pd.read_parquet(path) if os.path.exists(path) else None
    if o is not None:
        c=[x for x in new.columns if x not in('available_at','captured_at')]
        m=new.merge(o[c].drop_duplicates(),how='left',on=c,indicator=True);new=new[(m._merge=='left_only').values]
        new=pd.concat([o,new],ignore_index=True)
    new.sort_values(key).reset_index(drop=True).to_parquet(path+'.part',index=False);os.replace(path+'.part',path);return new
v=ap(V,pd.DataFrame(rows),['date','underlying'])
tj=post({'mode':'dailyTotals','dateFrom':str(start.date()),'dateTo':str(today.date())})
t=ap(T,pd.DataFrame(tj['items']),['date']) if tj and tj.get('items') else None
print('occ_options_volume',None if v is None else (len(v),str(v.date.min().date()),str(v.date.max().date())),'totals',None if t is None else len(t))

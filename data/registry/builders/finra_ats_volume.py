"""FINRA OTC transparency weekly ATS / non-ATS volume via apis finra-ats-volume -> refdata/finra_ats_volume.parquet.
level=symbol, one call per (week, venueType ats|otc, tier T1|T2). Upstream caps each call at 500 rows (sorted by shares desc, measured), so this is the TOP-500
symbols by shares per week/venueType/tier, NOT the full market (T1 has ~4-5k symbols/week). History available upstream only from week 2022-01-03 (measured: 2021-09 returns 0).
Cols: weekStartDate, tier, symbol, issueName, venueType, shares, trades, notionalUsd, avgTradeSize, publishedDate, lastUpdateDate, available_at, captured_at.
PIT: available_at = publishedDate 23:59 America/New_York (date only upstream; INFERRED). Append-only on (week,tier,symbol,venueType,lastUpdateDate) so revisions are kept as
separate vintages; use the row with max lastUpdateDate <= your as-of. T1 published ~2w after trade week, T2/OTCE ~4w. Nightly: re-reads the last 10 weeks. Checkpoints per 20 calls.
Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd,time
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
P=R+'finra_ats_volume.parquet'
def pull(w,vt,tier):
    for k in range(4):
        try:
            r=requests.post('http://192.168.1.168:8091/finra-ats-volume/run',headers=H,json={'weekFrom':w,'weekTo':w,'level':'symbol','venueType':vt,'tier':tier},timeout=280)
            if r.status_code==200:return r.json().get('items',[])
        except Exception:pass
        time.sleep(3*(k+1))
    print('FAIL',w,vt,tier);return []
today=pd.Timestamp.today().normalize()
old=pd.read_parquet(P) if os.path.exists(P) else None
first=pd.Timestamp('2022-01-03') if old is None else (today-pd.Timedelta(days=70))
first=first-pd.Timedelta(days=first.weekday())
weeks=pd.date_range(first,today,freq='7D')
K5=['weekStartDate','tier','symbol','venueType','lastUpdateDate']
def save(rows,old):
    d=pd.DataFrame(rows)
    if d.empty:return old
    for c in('weekStartDate','publishedDate','lastUpdateDate'):d[c]=pd.to_datetime(d[c])
    d['available_at']=(d.publishedDate+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d['captured_at']=pd.Timestamp.now('UTC');d=d.drop(columns=[c for c in('mpid','venueName') if c in d])
    if old is not None:
        d=d[~d.set_index(K5).index.isin(old.set_index(K5).index)];d=pd.concat([old,d],ignore_index=True)
    d=d.drop_duplicates(K5).sort_values(['weekStartDate','tier','venueType','symbol']).reset_index(drop=True)
    d.to_parquet(P+'.part',index=False);os.replace(P+'.part',P);return d
FIX=set(os.environ.get('FIX','').split(','))-{''}  # 'YYYY-MM-DD:venue:tier' re-pull of specific failed calls
if FIX:weeks=pd.to_datetime(sorted({f.split(':')[0] for f in FIX}))
rows=[];n=0
for w in weeks:
    for tier in('T1','T2'):
        for vt in('ats','otc'):
            if FIX and f'{w.date()}:{vt}:{tier}' not in FIX:continue
            rows+=pull(str(w.date()),vt,tier);n+=1
            if n%20==0 and rows:old=save(rows,old);rows=[]
old=save(rows,old)
print(len(old),old.groupby('tier').weekStartDate.agg(['min','max']).to_dict('index'),old.venueType.value_counts().to_dict())

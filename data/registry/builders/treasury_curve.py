"""US Treasury daily curves via apis us-treasury-yield-curve (home.treasury.gov) -> refdata/treasury_curve.parquet (+ treasury_curve_snapshots.parquet).
Long format: date, dataset (parYieldCurve 1990+, realYieldCurve 2003+, billRates 2002+), tenor, value (pct), available_at (UTC = date 18:00 America/New_York,
Treasury posts ~18:00 ET; INFERRED, not measured). Spreads (spread2s10s etc.) are NOT stored - derive from tenors.
Values are current-methodology history, NOT as-published vintages. treasury_curve_snapshots.parquet is append-only: each run re-reads the last 30 days and
records new/changed (date,dataset,tenor) values with captured_at (from 2026-10-15), so later revisions become visible.
OVERLAP: parYieldCurve duplicates Massive treasury_yields_daily for 1M-30Y; keep this for realYieldCurve and billRates (+ 6W/4M/20Y not in Massive).
Auth header read in place from apis .env.secret."""
import os,re,requests,pandas as pd,time
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
S=open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()
K=re.search(r'=\s*(\S+)',S).group(1) if '=' in S else S.strip()
H={'X-RapidAPI-Proxy-Secret':K,'Content-Type':'application/json'}
def pull(ds,a,b):
    for k in range(4):
        try:
            r=requests.post('http://192.168.1.168:8091/us-treasury-yield-curve/run',headers=H,json={'dataset':ds,'dateFrom':a,'dateTo':b,'format':'wide'},timeout=180)
            if r.status_code==200:
                j=r.json()
                if j.get('truncated'):print('TRUNCATED',ds,a,b)
                return j.get('items',[])
        except Exception:pass
        time.sleep(3*(k+1))
    raise SystemExit(f'fail {ds} {a} {b}')
P=R+'treasury_curve.parquet';today=pd.Timestamp.today().normalize()
old=pd.read_parquet(P) if os.path.exists(P) else None
FROM={'parYieldCurve':1990,'realYieldCurve':2003,'billRates':2002}
rows=[]
for ds,y0 in FROM.items():
    if old is None:
        for y in range(y0,today.year+1):rows+=pull(ds,f'{y}-01-01',f'{y}-12-31')
    else:rows+=pull(ds,str((today-pd.Timedelta(days=30)).date()),str(today.date()))
d=pd.DataFrame(rows)
d=d.melt(id_vars=['date','dataset'],value_vars=[c for c in d.columns if c not in('date','dataset') and not c.startswith('spread')],var_name='tenor',value_name='value').dropna(subset=['value'])
d['date']=pd.to_datetime(d.date);d['value']=d.value.astype(float)
d['available_at']=(d.date+pd.Timedelta(hours=18)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
k=['date','dataset','tenor']
if old is not None:
    rec=d.merge(old[k+['value']],on=k,how='left',suffixes=('','_o'));ch=rec[rec.value_o.isna()|((rec.value-rec.value_o).abs()>1e-9)].drop(columns='value_o')
    d=pd.concat([old[~old.set_index(k).index.isin(d.set_index(k).index)],d],ignore_index=True)
else:
    ch=d[d.date>=today-pd.Timedelta(days=30)]
d=d.sort_values(k).reset_index(drop=True);d.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
sp=R+'treasury_curve_snapshots.parquet';ch=ch.copy();ch['captured_at']=pd.Timestamp.now('UTC')
if os.path.exists(sp):
    o=pd.read_parquet(sp);last=o.sort_values('captured_at').groupby(k).tail(1)
    m=ch.merge(last[k+['value']],on=k,how='left',suffixes=('','_o'));ch=m[m.value_o.isna()|((m.value-m.value_o).abs()>1e-9)].drop(columns='value_o');ch=pd.concat([o,ch],ignore_index=True)
ch.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp)
print(len(d),d.groupby('dataset').date.agg(['min','max']).to_dict('index'),'snapshots',len(ch))

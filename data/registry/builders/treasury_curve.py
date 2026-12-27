"""US Treasury daily curves via apis us-treasury-yield-curve (home.treasury.gov) -> refdata/treasury_curve.parquet (+ treasury_curve_snapshots.parquet).
Long format: date, dataset (parYieldCurve 1990+, realYieldCurve 2003+, billRates 2002+), tenor, value (pct), available_at (UTC).
available_at (quantum-navigator af4ff16c, plan:P20) = date 21:00 America/New_York, the rule signed for treasury_yields_daily (Treasury posts a date
16:06-19:47 ET that day, measured); a date after 2026-11-13, or a value changed later, is never earlier than when we first held it (captured_at in
treasury_curve_snapshots.parquet). Runs 07:00 ET and 20:30 ET, so a curve posted on time is held before 21:00 live too. Spreads (spread2s10s etc.) are NOT stored - derive from tenors.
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
d['available_at']=pd.Series(pd.NaT,index=d.index,dtype='datetime64[ns, UTC]')   # set by stamp() below, for every row
k=['date','dataset','tenor']
if old is not None:
    rec=d.merge(old[k+['value']],on=k,how='left',suffixes=('','_o'));ch=rec[rec.value_o.isna()|((rec.value-rec.value_o).abs()>1e-9)].drop(columns='value_o')
    d=pd.concat([old[~old.set_index(k).index.isin(d.set_index(k).index)],d],ignore_index=True)
else:
    ch=d[d.date>=today-pd.Timedelta(days=30)]
d=d.sort_values(k).reset_index(drop=True)
sp=R+'treasury_curve_snapshots.parquet';ch=ch.copy();ch['captured_at']=pd.Timestamp.now('UTC')
if os.path.exists(sp):
    o=pd.read_parquet(sp);last=o.sort_values('captured_at').groupby(k).tail(1)
    m=ch.merge(last[k+['value']],on=k,how='left',suffixes=('','_o'));ch=m[m.value_o.isna()|((m.value-m.value_o).abs()>1e-9)].drop(columns='value_o');ch=pd.concat([o,ch],ignore_index=True)
ch.to_parquet(sp+'.part',index=False);os.replace(sp+'.part',sp)
LAST=pd.Timestamp('2026-11-13')   # last date in our first capture (2026-11-14)
def stamp(d,ch):
    base=(d.date+pd.Timedelta(hours=21)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    c=ch.sort_values('captured_at',kind='stable');n=c.groupby(k).cumcount();c=c[(c.date>LAST)|(n>0)].groupby(k).captured_at.last()   # when the value we hold now was first held
    held=pd.to_datetime(pd.Series(c.reindex(pd.MultiIndex.from_frame(d[k])).to_numpy(),index=d.index),utc=True)
    if (miss:=(held.isna()&(d.date>LAST))).any():raise SystemExit(f'REFUSED: {int(miss.sum())} rows after {LAST.date()} with no first-held time')
    return base.where(held.isna()|(held<=base),held).astype('datetime64[ns, UTC]')
d['available_at']=stamp(d,ch);d.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
print(len(d),d.groupby('dataset').date.agg(['min','max']).to_dict('index'),'snapshots',len(ch))

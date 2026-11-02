#!/usr/bin/env python3
"""Publish a desk signal into the registry. Dataset name: sig__<desk>__<signal_name> (data/refdata/).
  python3 publish_signal.py --desk D --name N --file in.parquet --pit "..." --lag "..." --universe "..." --desc "..." [--horizon 5] [--owner O]
Input columns: date, ticker, score, horizon_days (desk/signal_name filled if absent); any EXTRA columns (e.g. pct, session, time) are kept after the standard six. Validates, normalises, atomically replaces
the dataset (prior version kept in refdata/_signal_versions/), writes meta.json entry, regenerates catalog/status."""
import argparse,json,os,re,subprocess,sys,time,shutil
import pandas as pd
R=os.path.dirname(os.path.abspath(__file__));D=os.path.join(R,'..','refdata')
p=argparse.ArgumentParser()
for k in('desk','name','file','pit','lag','universe','desc'):p.add_argument('--'+k,required=True)
p.add_argument('--horizon',type=int);p.add_argument('--owner')
a=p.parse_args()
ident=re.compile(r'^[a-z0-9][a-z0-9_]*$')
for v in(a.desk,a.name):
    if not ident.match(v):sys.exit(f'REJECT: {v!r} must match [a-z0-9_]+ (lowercase)')
x=pd.read_parquet(a.file)
miss=[c for c in('date','ticker','score') if c not in x.columns]
if miss:sys.exit(f'REJECT: missing columns {miss}')
if 'horizon_days' not in x.columns:
    if a.horizon is None:sys.exit('REJECT: no horizon_days column and no --horizon')
    x['horizon_days']=a.horizon
x['date']=pd.to_datetime(x['date']).dt.tz_localize(None).dt.normalize()
x['ticker']=x['ticker'].astype(str).str.upper().str.strip()
x['score']=x['score'].astype('float64')
x['horizon_days']=x['horizon_days'].astype('int32')
x['desk']=a.desk;x['signal_name']=a.name
_std=['date','ticker','score','horizon_days','desk','signal_name']
x=x[_std+[c for c in x.columns if c not in _std]].sort_values(['date','ticker','horizon_days']).reset_index(drop=True)
err=[]
if x['score'].isna().any():err.append(f"{int(x['score'].isna().sum())} NaN scores (drop them; absent row = no signal)")
if not x['score'].map(lambda v:v==v and abs(v)!=float('inf')).all():err.append('inf scores')
dk=['date','ticker','horizon_days']+(['book'] if 'book' in x.columns else [])  # multi-book signals: one row per book
if x.duplicated(dk).any():err.append('duplicate (%s)'%','.join(dk))
if (x['horizon_days']<=0).any():err.append('horizon_days must be >0')
if x['date'].max()>pd.Timestamp.now().normalize():err.append(f"future date {x['date'].max().date()}")
if x['date'].dt.dayofweek.ge(5).any():err.append('weekend date (date must be a trading day)')
if err:sys.exit('REJECT: '+'; '.join(err))
name=f'sig__{a.desk}__{a.name}';dst=os.path.join(D,name+'.parquet')
if os.path.exists(dst):
    V=os.path.join(D,'..','refdata_signal_versions');os.makedirs(V,exist_ok=True)
    shutil.copy2(dst,os.path.join(V,f"{name}.{time.strftime('%Y%m%dT%H%M%S')}.parquet"))
x.to_parquet(dst+'.part',index=False);os.replace(dst+'.part',dst)
mf=os.path.join(R,'meta.json');m=json.load(open(mf))
m[name]={'description':a.desc,'source':f'desk signal ({a.desk})','owner':a.owner or a.desk,'refresh':'desk republishes via publish_signal.py',
 'traps':f"SIGNAL, not market data. date=as-of trading day the score was fully known (known by that day's close; earliest trade = NEXT session open). PIT: {a.pit} | LAG: {a.lag} | UNIVERSE: {a.universe}. score higher=long; scores are only comparable within one signal_name (rank/z them before blending). absent row = no signal.",
 'kind':'signal'}
json.dump(m,open(mf,'w'),indent=1)
subprocess.run([sys.executable,os.path.join(R,'build_catalog.py')],check=True,stdout=subprocess.DEVNULL)
print(f'OK {name}: {len(x)} rows, {x.ticker.nunique()} tickers, {x.date.min().date()}..{x.date.max().date()}')

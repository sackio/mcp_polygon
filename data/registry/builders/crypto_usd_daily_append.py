# Append new UTC days to refdata/crypto_usd_daily_all.parquet from the raw crypto minute lane (X:*-USD only). Day = UTC; window_start epoch ns = bar start.
import pandas as pd,glob,os,datetime as D0
# Env REDO_FROM=YYYY-MM-DD re-derives every day from that date (old rows replaced), e.g. after quantum-data re-lands raw days.
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/';O=R+'crypto_usd_daily_all.parquet'
L='/mnt/store/zpolygon/global_crypto/minute_aggs_v1/'
old=pd.read_parquet(O);last=str(old.date.astype(str).max())[:10];add=[]
RF=os.environ.get('REDO_FROM')   # re-derive days >= REDO_FROM (YYYY-MM-DD) after an upstream re-land; their old rows are dropped
if RF: old=old[old.date.astype(str).str[:10]<RF];last=(D0.date.fromisoformat(RF)-D0.timedelta(1)).isoformat()
import datetime as D
today=D.datetime.now(D.timezone.utc).strftime('%Y-%m-%d')
for f in sorted(glob.glob(L+'*/*/*.parquet')):
    d=os.path.basename(f)[:10]
    if d<=last or d>=today: continue   # only complete UTC days
    x=pd.read_parquet(f);x=x[x.ticker.str.endswith('-USD')].sort_values(['ticker','window_start'])
    g=x.groupby('ticker',sort=False).agg(open=('open','first'),high=('high','max'),low=('low','min'),close=('close','last'),volume=('volume','sum'),transactions=('transactions','sum'),minutes=('close','size')).reset_index()
    g['date']=d;add.append(g)
if not add: print('no new days; last',last);raise SystemExit
n=pd.concat(add)
for c in old.columns:
    if c not in n: n[c]=None
n=n[old.columns];n['date']=n.date.astype(old.date.dtype) if str(old.date.dtype)!='object' else n.date
o=pd.concat([old,n]).drop_duplicates(['ticker','date']).sort_values(['ticker','date'])
o.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);print('added',len(n),'days',len(add),'max',o.date.astype(str).max())

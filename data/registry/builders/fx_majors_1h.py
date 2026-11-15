"""fx_majors_1h_2009: hourly UTC bars for the 7 USD majors, history frozen 2009-09-25..2026-10-09 (one-off 10-10 build, no builder)
extended from the maintained minute series refdata/fx_minute_2024_v2.parquet (CronJob fx-minute-v2, 2024-10-01+).
quantum-data 11-15 (navigator 02:23). Bars: hour START stamp, open=first minute, high/low=max/min, close=last minute,
volume=transactions=sum of minute ticks (the frozen file has volume==transactions). Hours with no minute are absent.
Every run re-derives the last 3 UTC days from minutes and replaces them; older rows are kept as they are.
--check: compare minute-derived bars with the existing file on the whole overlap and exit 1 on any difference (no write)."""
import os,sys,datetime as dt,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
O=R+'fx_majors_1h_2009.parquet';M=R+'fx_minute_2024_v2.parquet'
P={'C:AUD-USD':'AUDUSD','C:EUR-USD':'EURUSD','C:GBP-USD':'GBPUSD','C:NZD-USD':'NZDUSD','C:USD-CAD':'USDCAD','C:USD-CHF':'USDCHF','C:USD-JPY':'USDJPY'}
def hourly(since=None):
    f=[('ticker','in',list(P))]+([('ts','>=',since)] if since is not None else [])
    m=pd.read_parquet(M,filters=f).sort_values(['ticker','ts'])
    m['h']=m.ts.dt.floor('h');g=m.groupby(['ticker','h'])
    b=g.agg(open=('open','first'),high=('high','max'),low=('low','min'),close=('close','last'),volume=('ticks','sum')).reset_index()
    b['transactions']=b.volume;b['pair']=b.ticker.map(P)
    return b.rename(columns={'h':'ts'})[['pair','ts','open','high','low','close','volume','transactions']].astype({'volume':'int64','transactions':'int64'})
old=pd.read_parquet(O)
if '--check' in sys.argv:
    n=hourly();lo,hi=n.ts.min(),old.ts.max();a=old[(old.ts>=lo)&(old.ts<=hi)].sort_values(['pair','ts']).reset_index(drop=True)
    b=n[n.ts<=hi].sort_values(['pair','ts']).reset_index(drop=True)
    print('overlap',lo,hi,'frozen rows',len(a),'derived rows',len(b))
    if len(a)!=len(b) or not (a[['pair','ts']].values==b[['pair','ts']].values).all():
        k=a.merge(b,on=['pair','ts'],how='outer',indicator=True);print('row mismatch',k._merge.value_counts().to_dict());print(k[k._merge!='both'].head(10).to_string());sys.exit(1)
    bad=0
    for c in ['open','high','low','close','volume','transactions']:
        d=(a[c]!=b[c]).sum();print(c,'diff rows',d);bad+=d
    sys.exit(1 if bad else 0)
cut=old.ts.max().floor('D')-pd.Timedelta(days=3)
n=hourly(cut);o=pd.concat([old[old.ts<cut],n]).drop_duplicates(['pair','ts'],keep='last').sort_values(['pair','ts']).reset_index(drop=True)
o.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O);print('fx_majors_1h_2009',len(o),'rows; last',o.ts.max(),'(+',len(o)-len(old),')')

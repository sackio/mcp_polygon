"""fx_majors_1h: hourly UTC bars for the 7 USD majors, rebuilt in full each run from the maintained minute series
refdata/fx_minute_2024_v2.parquet (CronJob fx-minute-v2; 2024-10-01+) -> refdata/fx_majors_1h.parquet.
quantum-data 11-15 (navigator 02:47, option a). Successor to the frozen one-off fx_majors_1h_2009 (2009-09-25..2026-10-09), which is
NOT spliced: on the 2024-10..2026-10 overlap its opens/closes follow another bar definition (open differs on 51% of hours) and its hour
set differs (lacks all of 2026-05-07). Bars: hour START stamp; open = first minute's open, high/low = max/min, close = last minute's
close, volume = transactions = sum of minute ticks (same columns as the frozen file). Hours with no minute are absent (no fill).
Complete UTC days only: the current UTC day is excluded."""
import os,datetime as dt,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
O=R+'fx_majors_1h.parquet';M=R+'fx_minute_2024_v2.parquet'
P={'C:AUD-USD':'AUDUSD','C:EUR-USD':'EURUSD','C:GBP-USD':'GBPUSD','C:NZD-USD':'NZDUSD','C:USD-CAD':'USDCAD','C:USD-CHF':'USDCHF','C:USD-JPY':'USDJPY'}
today=pd.Timestamp(dt.datetime.now(dt.timezone.utc).date(),tz='UTC')
m=pd.read_parquet(M,columns=['ticker','ts','open','high','low','close','ticks'],filters=[('ticker','in',list(P)),('ts','<',today)]).sort_values(['ticker','ts'])
m['h']=m.ts.dt.floor('h');g=m.groupby(['ticker','h'])
b=g.agg(open=('open','first'),high=('high','max'),low=('low','min'),close=('close','last'),volume=('ticks','sum')).reset_index()
b['transactions']=b.volume;b['pair']=b.ticker.map(P)
b=b.rename(columns={'h':'ts'})[['pair','ts','open','high','low','close','volume','transactions']].astype({'volume':'int64','transactions':'int64'}).sort_values(['pair','ts']).reset_index(drop=True)
b.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
for p,x in b.groupby('pair'):print(p,x.ts.min(),x.ts.max(),len(x),flush=True)
print('fx_majors_1h',len(b),'rows; last',b.ts.max())

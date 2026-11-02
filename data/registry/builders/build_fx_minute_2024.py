import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pandas as pd,glob,os
C='/mnt/nas/data/code/forks/mcp_polygon/.cache/flatfiles/'
P=['AUD-NZD','AUD-USD','EUR-AUD','EUR-GBP','EUR-USD','GBP-AUD','GBP-CAD','GBP-JPY','GBP-USD','NZD-USD','USD-CAD','USD-CHF','USD-JPY','XAU-USD','XAG-USD']
keep={'C:'+p for p in P}
out=[]
for f in sorted(glob.glob(C+'global_forex_minute_aggs_v1_*.csv.gz')):
    d=f[-17:-7]
    if d<'2024-10-01': continue
    x=pd.read_csv(f);x=x[x.ticker.isin(keep)]
    if len(x): out.append(x)
o=pd.concat(out);o['ts']=pd.to_datetime(o.window_start,unit='ns',utc=True)
o=o.rename(columns={'transactions':'ticks'}).sort_values(['ticker','ts'])
o[['ticker','ts','open','high','low','close','volume','ticks']].to_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/fx_minute_2024.parquet',index=False);print(len(o),o.ts.min(),o.ts.max(),o.ticker.nunique())

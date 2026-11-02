import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pandas as pd,numpy as np,sys,os
d=sys.argv[1];OUT='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/spxw_0dte_quotes/'
cols=['ticker','ask_exchange','ask_price','ask_size','bid_exchange','bid_price','bid_size','sequence_number','sip_timestamp']
x=pd.read_csv(f'/tmp/qx/raw/{d}.csv',names=cols,header=None)
if not len(x): print(d,'EMPTY');sys.exit(1)
x['cp']=x.ticker.str[-9]; x['strike']=x.ticker.str[-8:].astype(int)/1000
first=x.sort_values('sip_timestamp').groupby(['strike','cp']).head(1)
first=first[(first.bid_price>0)&(first.ask_price>0)]
first=first.assign(mid=(first.bid_price+first.ask_price)/2)
p=first.pivot(index='strike',columns='cp',values='mid').dropna()
s=(p.index+p['C']-p['P']);j=(p['C']-p['P']).abs().idxmin() if len(p) else None
spx=float(np.median(s[(p['C']-p['P']).abs().nsmallest(5).index])) if len(p) else np.nan
x=x[(x.strike>=spx-60)&(x.strike<=spx+60)].drop(columns=['cp'])
x['spx_1230_est']=spx
x.sort_values(['ticker','sip_timestamp']).to_parquet(OUT+d+'.parquet',index=False,compression='zstd')
os.remove(f'/tmp/qx/raw/{d}.csv');print(d,len(x),round(spx,1))

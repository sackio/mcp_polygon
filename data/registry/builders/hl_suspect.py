import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
# Flags vendor bad high/low prints in stock_day_aggs_adj: l < 0.5*min(o,c) (kind=low) or h > 2*max(o,c) (kind=high), v>0. Writes refdata/stock_day_aggs_hl_suspect.parquet (date,ticker,kind).
import pandas as pd,numpy as np,pyarrow.parquet as pq,os
R=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..','refdata')+'/'
out=[]
for b in pq.ParquetFile(R+'stock_day_aggs_adj.parquet').iter_batches(batch_size=2_000_000,columns=['date','ticker','o','h','l','c','v']):
    d=b.to_pandas();lo=d[['o','c']].min(axis=1);hi=d[['o','c']].max(axis=1)
    f=((d.l<0.5*lo)|(d.h>2*hi))&(d.v>0);x=d[f].copy();x['kind']=np.where(x.l<0.5*lo[f],'low','high');out.append(x[['date','ticker','kind']])
x=pd.concat(out);x['date']=x.date.astype(str);x.to_parquet(R+'stock_day_aggs_hl_suspect.parquet',index=False);print(len(x))

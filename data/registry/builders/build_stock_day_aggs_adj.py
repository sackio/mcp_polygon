import os,pyarrow.parquet as pq,pandas as pd,numpy as np
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
d=pq.read_table(D+'stock_day_aggs_unadj.parquet').to_pandas()
s=pq.read_table(D+'splits.parquet').to_pandas()
s['ratio']=s.split_to.astype(float)/s.split_from.astype(float);s=s[s.ratio>0]
s['execution_date']=s.execution_date.astype(str)
# splits.parquet is not unique on (ticker, execution_date): exact dups -> keep one; groups with conflicting ratios -> excluded (ambiguous); |ratio-1|<3% treated as non-split (ADR/stock-dividend noise)
s['ratio']=s.ratio.round(8)
s=s.drop_duplicates(['ticker','execution_date','ratio'])
nr=s.groupby(['ticker','execution_date']).ratio.transform('nunique')
s=s[(nr==1)&((s.ratio-1).abs()>=0.03)]
# + reverse splits Polygon never recorded, confirmed against Alpha Vantage (splits_inferred.py; thread-tradedesk-109 2026-11-01)
inf_f=D+'splits_inferred.parquet';inf=set()
if os.path.exists(inf_f):
    x=pq.read_table(inf_f).to_pandas();x=x[x.confirmed]
    x=x.assign(ratio=(x.split_to/x.split_from).round(8),execution_date=x.jump_date.astype(str))   # applied at the TAPE jump; AV supplies only the ratio (its date can differ, e.g. XOMA 2010)
    x=x[~x.set_index(['ticker','execution_date']).index.isin(s.set_index(['ticker','execution_date']).index)]
    inf=set(x.ticker);s=pd.concat([s,x[['ticker','execution_date','ratio']]],ignore_index=True)
    fi=x.groupby('ticker').execution_date.max()
d['date']=d.date.astype(str)
d=d.sort_values(['ticker','date']).reset_index(drop=True)
d['split_factor']=1.0
s=s[s.execution_date<=d.date.max()]   # 11-16 desk 116: a split not yet executed (RCT 100:1 on 11-17) must not adjust bars already printed
sp={t:g.sort_values('execution_date') for t,g in s.groupby('ticker')}
idx=d.groupby('ticker').indices
for t,g in sp.items():
    if t not in idx: continue
    ii=idx[t];dt=d.date.values[ii]
    f=np.ones(len(ii))
    for ed,r in zip(g.execution_date,g.ratio):
        f=f*np.where(dt<ed,1.0/r,1.0)   # prices before the split date divided by ratio
    d.loc[ii,'split_factor']=f
d['split_inferred']=False   # True on rows whose split_factor includes an AV-confirmed split missing from Polygon
if inf:d['split_inferred']=d.ticker.map(fi).fillna('').gt(d.date)
for c in ('o','h','l','c'): d[c+'_adj']=d[c]*d.split_factor
d['v_adj']=d.v/d.split_factor
d.to_parquet(D+'stock_day_aggs_adj.parquet.part',index=False);os.replace(D+'stock_day_aggs_adj.parquet.part',D+'stock_day_aggs_adj.parquet');print(len(d),(d.split_factor!=1).mean())

# Daily % of SPY constituents above 50d SMA (split-adjusted closes). Membership = latest valid (>=490 names) SPY holdings snapshot <= day.
# Step 1 appends new SPY snapshots from Mongo qf_feed.etf_constituents; step 2 recomputes the series from 2019-02. Output: data/refdata/spy_breadth50_daily.parquet
import pandas as pd,numpy as np,pymongo,os,datetime as D
R='/mnt/nas/data/code/forks/mcp_polygon/';REF=R+'data/refdata/'
H=REF+'spy_ivv_holdings_history.parquet'
h=pd.read_parquet(H);have=set(h[h.composite_ticker=='SPY'].effective_date.astype(str))
u=[l.split('=',1)[1].strip().strip('"\'') for l in open(R+'.env') if l.startswith('QF_MONGO_URI=')][0]
col=pymongo.MongoClient(u,serverSelectionTimeoutMS=8000)['qf_feed']['etf_constituents']
new=pd.DataFrame(list(col.find({'composite_ticker':{'$in':['SPY','IVV']},'effective_date':{'$gt':max(have)}},{'_id':0,'composite_ticker':1,'constituent_ticker':1,'weight':1,'effective_date':1,'snapshot_at':1})))
if len(new):
    _n=new.groupby(['composite_ticker','effective_date']).constituent_ticker.transform('size');new=new[_n>=400]  # skip partial upstream snapshots (SPY 2026-08-13 had 10 rows)
if len(new):
    new['snapshot_at']=new.snapshot_at.astype(str);h=pd.concat([h,new]).drop_duplicates(['composite_ticker','effective_date','constituent_ticker'],keep='last').sort_values(['composite_ticker','effective_date','constituent_ticker'])
    h.to_parquet(H+'.tmp',index=False);os.replace(H+'.tmp',H)
s=h[(h.composite_ticker=='SPY')&(h.constituent_ticker!='')]
cnt=s.groupby('effective_date').size();ok=cnt[cnt>=490].index
mem={d:set(g.constituent_ticker) for d,g in s[s.effective_date.isin(ok)].groupby('effective_date')}
snaps=sorted(mem)
tick=set().union(*mem.values())
px=pd.read_parquet(REF+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c'],filters=[('date','>=','2018-09-01'),('ticker','in',sorted(tick))])
px['date']=px.date.astype(str);P=px.pivot(index='date',columns='ticker',values='c').sort_index()
sp=pd.read_parquet(REF+'splits.parquet');sp=sp[sp.ticker.isin(tick)&(sp.execution_date.astype(str)>='2018-09-01')].copy()
sp['r']=sp.split_to/sp.split_from;sp['execution_date']=sp.execution_date.astype(str)
sp=sp.drop_duplicates(['ticker','execution_date','r']);sp=sp[~sp.duplicated(['ticker','execution_date'],keep=False)]
sp=sp[(sp.r-1).abs()>=0.03]
A=P.copy()
for t,g in sp.groupby('ticker'):
    if t not in A: continue
    for _,r in g.iterrows(): A.loc[A.index<r.execution_date,t]=A.loc[A.index<r.execution_date,t]/r.r
sma=A.rolling(50,min_periods=50).mean();above=(A>sma)&sma.notna()&A.notna()
out=[];idx=np.array(snaps)
for d in A.index:
    if d<snaps[0]: continue
    m=mem[snaps[np.searchsorted(idx,d,side='right')-1]]
    cols=[c for c in m if c in A.columns];valid=sma.loc[d,cols].notna()&A.loc[d,cols].notna()
    n=int(valid.sum())
    out.append({'date':d,'n_constituents':len(m),'n_with_sma':n,'n_above_50d':int(above.loc[d,cols][valid].sum()),'snapshot_used':snaps[np.searchsorted(idx,d,side='right')-1]})
o=pd.DataFrame(out);o['snap_age_d']=(pd.to_datetime(o.date)-pd.to_datetime(o.snapshot_used)).dt.days;o=o[(o.n_with_sma>=400)&(o.snap_age_d<=100)].reset_index(drop=True);o['pct_above_50d']=o.n_above_50d/o.n_with_sma*100;o['written_at']=D.datetime.now(D.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
o.to_parquet(REF+'spy_breadth50_daily.parquet.tmp',index=False);os.replace(REF+'spy_breadth50_daily.parquet.tmp',REF+'spy_breadth50_daily.parquet')
print(len(o),o.date.min(),o.date.max(),o.n_with_sma.min(),o.pct_above_50d.describe()[['min','50%','max']].round(1).tolist())

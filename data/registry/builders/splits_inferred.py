"""splits_inferred: REVERSE splits missing from splits.parquet (Polygon), found from the unadjusted tape and confirmed against Alpha Vantage SPLITS.
thread-tradedesk-109 2026-11-01: STEM 2016-05-09 1:12 and GALE 2016-11-14 1:20 absent from Polygon -> fake short losses in replays.
Detect: overnight open/prev-close >=4 AND 5d-median close ratio >=4 AND 20d-median volume falls >=2x, no Polygon split within 7d,
prior bar <=60 calendar days back (longer = ticker reuse), test tickers/warrants/rights/units dropped.
Confirm: AV SPLITS for the ticker has a split within 45d of the jump whose ratio is within 30% of the observed one -> AV's date+ratio used.
Output data/refdata/splits_inferred.parquet: ticker, execution_date, split_from, split_to (Polygon convention: ratio=split_to/split_from, reverse <1),
obs_ratio (post/pre price level), vol_ratio, gap_days, confirmed (AV match), av_date. Unconfirmed rows are SUSPECTS only (bankruptcy
reorgs, e.g. CIT 2009, look identical); build_stock_day_aggs_adj applies confirmed rows only. Detection is forward/backward-looking: research flag, not PIT.
AV key shared with av_historical_options (70/min of 75): this runs at 4/min. Usage: splits_inferred.py"""
import re,time,requests,pyarrow.parquet as pq,pandas as pd,numpy as np,os
R='/mnt/nas/data/code/forks/mcp_polygon/';D=R+'data/refdata/';O=D+'splits_inferred.parquet'
KEY=re.search(r'^ALPHAVANTAGE_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
d=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','o','c','v']).to_pandas()
d['date']=d.date.astype(str);d=d.sort_values(['ticker','date']).reset_index(drop=True)
g=d.groupby('ticker',sort=False)
pc=g.c.shift(1);pdt=g.date.shift(1)
pre=g.c.transform(lambda x:x.shift(1).rolling(5,min_periods=3).median())
post=g.c.transform(lambda x:x[::-1].rolling(5,min_periods=3).median()[::-1])
vpre=g.v.transform(lambda x:x.shift(1).rolling(20,min_periods=5).median())
vpost=g.v.transform(lambda x:x[::-1].rolling(20,min_periods=5).median()[::-1])
c=d.assign(obs_ratio=post/pre,gap=d.o/pc,vol_ratio=vpre/vpost,prev_date=pdt)
c=c[(c.obs_ratio>=4)&(c.gap>=4)&(c.vol_ratio>=2)].copy();del d
c['gap_days']=(pd.to_datetime(c.date)-pd.to_datetime(c.prev_date)).dt.days
c=c[(c.gap_days<=60)&~c.ticker.str.match(r'^Z[A-Z]ZZT$|.*\.|^.{4}[WRU]$|.*WS')]
s=pq.read_table(D+'splits.parquet',columns=['ticker','execution_date']).to_pandas();s['ed']=pd.to_datetime(s.execution_date.astype(str))
c['dt']=pd.to_datetime(c.date)
m=c[['ticker','date','dt']].merge(s,on='ticker',how='left');m['near']=(m.ed-m.dt).abs()<=pd.Timedelta(days=7)
c=c[~c.set_index(['ticker','date']).index.isin(m[m.near].set_index(['ticker','date']).index)]
print('suspects',len(c),'tickers',c.ticker.nunique(),flush=True)
av={}
for t in sorted(c.ticker.unique()):
    for k in range(5):
        time.sleep(15)
        try:j=requests.get('https://www.alphavantage.co/query',params=dict(function='SPLITS',symbol=t,apikey=KEY),timeout=30).json()
        except Exception as e:print('ERR',t,e,flush=True);continue
        if 'Information' in j or 'Note' in j:time.sleep(30);continue
        av[t]=[(pd.Timestamp(x['effective_date']),float(x['split_factor'])) for x in j.get('data',[])];break
rows=[]
for r in c.itertuples():
    best=None
    for ed,f in av.get(r.ticker,[]):
        if f<=0 or abs((ed-r.dt).days)>45:continue
        e=abs(np.log((1/f)/r.obs_ratio))
        if e<np.log(1.3) and (best is None or e<best[0]):best=(e,ed,f)
    if best:fr,to,ad,ok=round(1/best[2]),1,str(best[1].date()),True
    else:fr,to,ad,ok=round(r.obs_ratio),1,None,False
    rows.append(dict(ticker=r.ticker,execution_date=(ad or r.date),jump_date=r.date,split_from=float(fr),split_to=float(to),obs_ratio=r.obs_ratio,vol_ratio=r.vol_ratio,gap_days=int(r.gap_days),confirmed=ok,av_date=ad))
o=pd.DataFrame(rows).sort_values(['ticker','jump_date'])
o.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('rows',len(o),'confirmed',int(o.confirmed.sum()),'av_tickers',len(av),flush=True)

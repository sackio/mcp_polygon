"""exchange_listing_notices_v2: refdata/exchange_listing_notices.parquet (v1, unchanged) + a point-in-time ticker filled from cik
-> refdata/exchange_listing_notices_v2.parquet. All v1 columns kept; adds:
  pit_ticker         filing's own first ticker if it has one, else the cik_ticker_map ticker whose snapshot span
                     [first_snapshot, last_snapshot+31d] covers filedDate (prefer type CS, then the longest span)
  pit_tickers_all    every cik_ticker_map ticker covering filedDate for that cik (share classes), comma-joined
  pit_ticker_source  'filing' | 'cik_map' | '' (no ticker: cik missing or no snapshot covering the date)
v1 leaves `tickers` empty on 95-98% of 2005-18 deficiency rows (EDGAR header has no ticker for most old filers), so keying on
v1 tickers keeps ~3% of pre-2022 history, biased to survivors (thread-tradedesk-20, 10-25). Run after exchange_listing_notices.py."""
import pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
e=pd.read_parquet(D+'exchange_listing_notices.parquet')
m=pd.read_parquet(D+'cik_ticker_map.parquet',columns=['cik','ticker','type','first_snapshot','last_snapshot'])
m['cik']=pd.to_numeric(m.cik,errors='coerce');m=m.dropna(subset=['cik','ticker'])
m['a']=pd.to_datetime(m.first_snapshot);m['b']=pd.to_datetime(m.last_snapshot)+pd.Timedelta(days=31)
m['cs']=m.type.eq('CS');m['span']=m.b-m.a
e['_i']=range(len(e));e['_fd']=pd.to_datetime(e.filedDate,errors='coerce')
j=e.loc[e.cik.notna(),['_i','cik','_fd']].merge(m,on='cik')
j=j[(j._fd>=j.a)&(j._fd<=j.b)].sort_values(['_i','cs','span'],ascending=[True,False,False])
best=j.drop_duplicates('_i').set_index('_i').ticker
allt=j.groupby('_i').ticker.agg(lambda s:','.join(dict.fromkeys(s)))
own=e.tickers.fillna('').astype(str).str.replace(r"[\[\]\"' ]",'',regex=True).str.split(',').str[0]
fill=e._i.map(best)
e['pit_ticker']=own.where(own.ne(''),fill.fillna(''))
e['pit_tickers_all']=e._i.map(allt).fillna('')
e['pit_ticker_source']=pd.Series('',index=e.index).mask(own.eq('')&fill.notna(),'cik_map').mask(own.ne(''),'filing')
e=e.drop(columns=['_i','_fd'])
e.to_parquet(D+'exchange_listing_notices_v2.parquet.part',index=False)
import os;os.replace(D+'exchange_listing_notices_v2.parquet.part',D+'exchange_listing_notices_v2.parquet')
d=e[e.eventType.eq('deficiency')];y=pd.to_datetime(d.filedDate,errors='coerce').dt.year
print('rows',len(e),'deficiency',len(d),'src',e.pit_ticker_source.value_counts().to_dict(),
      'deficiency has ticker by year v1->v2',{int(k):(round(a,2),round(b,2)) for k,(a,b) in pd.DataFrame({'a':d.pit_ticker_source.eq('filing'),'b':d.pit_ticker.ne(''),'y':y}).groupby('y')[['a','b']].mean().iterrows()})

"""exchange_listing_notices_v2: refdata/exchange_listing_notices.parquet (v1, unchanged) + a point-in-time ticker filled from cik
-> refdata/exchange_listing_notices_v2.parquet. All v1 columns kept; adds:
  pit_ticker         filing's own first ticker if it has one, else the cik_ticker_map ticker whose snapshot span
                     [first_snapshot, last_snapshot+31d] covers filedDate (prefer type CS, then the longest span)
  pit_tickers_all    every cik_ticker_map ticker covering filedDate for that cik (share classes), comma-joined
  pit_ticker_source  'filing' | 'cik_map' | '' (no ticker: cik missing or no snapshot covering the date)
v1 leaves `tickers` empty on 95-98% of 2005-18 deficiency rows (EDGAR header has no ticker for most old filers), so keying on
v1 tickers keeps ~3% of pre-2022 history, biased to survivors (thread-tradedesk-20, 10-25). Run after exchange_listing_notices.py.
ELN_SYMBOL=named (on in refresh_misc.py since 2026-12-28, signed quantum-reviewer 9d657a7): delisting rows get the ticker(s) of the security
the notice names instead of the cik's (notice_pit.py; ';'-joined, pit_ticker_source 'security_named' or ''). securityClass of issuer Form 25s
comes from form25_security_class.parquet where v1 has none. Security names used for matching were captured by 2026-11-02
for month-ends through 2026-10-31, later ones at their fetched_at.
ELN_OUT=<path> writes a staged file there; the published file is only read."""
import os,sys
import pandas as pd
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
O=D+'exchange_listing_notices_v2.parquet'
e=pd.read_parquet(D+'exchange_listing_notices.parquet')
m=pd.read_parquet(D+'cik_ticker_map.parquet',columns=['cik','ticker','type','first_snapshot','last_snapshot'])
m['cik']=pd.to_numeric(m.cik,errors='coerce');m=m.dropna(subset=['cik','ticker'])
m['a']=pd.to_datetime(m.first_snapshot);m['b']=pd.to_datetime(m.last_snapshot)+pd.Timedelta(days=31)
m['cs']=m.type.eq('CS');m['span']=m.b-m.a
e['_i']=range(len(e));e['_fd']=pd.to_datetime(e.filedDate,errors='coerce')
j=e.loc[e.cik.notna(),['_i','cik','_fd']].merge(m,on='cik')
j=j[(j._fd>=j.a)&(j._fd<=j.b)].sort_values(['_i','cs','span','ticker'],ascending=[True,False,False,True])   # ticker: ties must not follow the map's row order
best=j.drop_duplicates('_i').set_index('_i').ticker
allt=j.groupby('_i').ticker.agg(lambda s:','.join(dict.fromkeys(s)))
own=e.tickers.fillna('').astype(str).str.replace(r"[\[\]\"' ]",'',regex=True).str.split(',').str[0]
fill=e._i.map(best)
e['pit_ticker']=own.where(own.ne(''),fill.fillna(''))
e['pit_tickers_all']=e._i.map(allt).fillna('')
e['pit_ticker_source']=pd.Series('',index=e.index).mask(own.eq('')&fill.notna(),'cik_map').mask(own.ne(''),'filing')
# A published row keeps its pit fields while its tickers are the same set: spans grow with each map snapshot, so the order moves
# (12-28: 345 rows, the store refused the table). quantum-data 99e038e6. plan:P20
if os.path.exists(O):
    P=['pit_ticker','pit_tickers_all'];w=pd.read_parquet(O,columns=['row_key']+P).fillna('').drop_duplicates('row_key').set_index('row_key')
    ks=lambda s:','.join(sorted(s.split(',')))
    old=w.reindex(e.row_key);oa=old.pit_tickers_all.fillna('').to_numpy();ot=old.pit_ticker.fillna('').to_numpy()
    same=pd.Series([a!=b and ks(a)==ks(b) for a,b in zip(oa,e.pit_tickers_all)],index=e.index)
    mv=pd.Series([a==b or ks(a)==ks(b) for a,b in zip(oa,e.pit_tickers_all)],index=e.index)&e.pit_ticker_source.eq('cik_map')&(ot!='')&(ot!=e.pit_ticker)
    e.loc[same,'pit_tickers_all']=oa[same.to_numpy()];e.loc[mv,'pit_ticker']=ot[mv.to_numpy()]
    print('kept published order on',int(same.sum()),'rows, published first ticker on',int(mv.sum()))
e=e.drop(columns=['_i','_fd'])
if os.environ.get('ELN_SYMBOL')=='named':   # after the keep block, which would bring the old cik tags back
    sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)));import notice_pit
    F=os.environ.get('ELN_CLASS',D+'form25_security_class.parquet')
    if not os.path.exists(F): sys.exit('ELN_SYMBOL=named but no class file '+F+': nothing written')   # without it issuer rows lose their names and tags
    f=pd.read_parquet(F).set_index('row_key').securityClass
    b=e.eventType.eq('delisting')&e.securityClass.fillna('').eq('')&e.row_key.isin(f.index)
    e.loc[b,'securityClass']=e.row_key[b].map(f);print('security class filled on',int(b.sum()),'rows')
    e=notice_pit.apply(e,D)
W=os.environ.get('ELN_OUT',O)
e.to_parquet(W+'.part',index=False);os.replace(W+'.part',W)
d=e[e.eventType.eq('deficiency')];y=pd.to_datetime(d.filedDate,errors='coerce').dt.year
print('rows',len(e),'deficiency',len(d),'src',e.pit_ticker_source.value_counts().to_dict(),
      'deficiency has ticker by year v1->v2',{int(k):(round(a,2),round(b,2)) for k,(a,b) in pd.DataFrame({'a':d.pit_ticker_source.eq('filing'),'b':d.pit_ticker.ne(''),'y':y}).groupby('y')[['a','b']].mean().iterrows()})

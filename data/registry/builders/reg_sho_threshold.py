"""Reg SHO threshold securities (persistent FTDs) via apis reg-sho-threshold-list -> refdata/reg_sho_threshold_vintages.parquet (+ reg_sho_threshold_coverage.json).
One row per (date,symbol,listingMarket): securityName, marketCategory, rule3210. Per-day calls (row cap 500). available_at = 09:00 ET on the next NYSE session after list date D (Nasdaq posts D's list at about 23:00 ET, file trailers of 2026-03-02 and 2026-12-18; our own read is at about 08:01 ET the next weekday). Until 12-29 it said 22:00 ET on D, before the list was out; append-only via _apis_util.merge.
COVERAGE: Nasdaq complete from 2021-01-01. NYSE / NYSE American / NYSE Arca history still backfilling at apis (nyse.com rate limit): probed each run (last 5 days, 1 try) and only appended if rows come back; absence of NYSE-family rows does NOT mean no names were on the list.
Usage: reg_sho_threshold.py [backfill|daily]"""
import sys,json,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/reg_sho_threshold_vintages.parquet'
def avail(d):
    s=pd.read_parquet(P.rsplit('/',1)[0]+'/us_equity_rth_sessions_v2.parquet',columns=['date','session_type','known_at']).sort_values('known_at',kind='stable').drop_duplicates('date',keep='last');s=pd.DatetimeIndex(pd.to_datetime(s[s.session_type.isin(['FULL','HALF_DAY'])].date)).sort_values()
    i=s.searchsorted(pd.DatetimeIndex(d),side='right');assert (i<len(s)).all(),'session calendar ends too early'
    return pd.Series(s[i]+pd.Timedelta(hours=9),index=d.index).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype('datetime64[ns, UTC]')
mode=sys.argv[1] if len(sys.argv)>1 else 'daily'
today=pd.Timestamp.now(tz='America/New_York').normalize().tz_localize(None)
days=pd.bdate_range('2021-01-01' if mode=='backfill' else today-pd.Timedelta(days=7),today)
rows=[];fail=0
for d in days:
    s=d.strftime('%Y-%m-%d');r=u.call('reg-sho-threshold-list',{'startDate':s,'endDate':s,'markets':['Nasdaq'],'maxItems':500})
    if r is None or r.get('truncated'):fail+=1;continue
    rows+=r['items']
nyse=0
for d in days[-5:]:
    s=d.strftime('%Y-%m-%d');r=u.call('reg-sho-threshold-list',{'startDate':s,'endDate':s,'markets':['NYSE','NYSE American','NYSE Arca'],'maxItems':500},tries=1)
    if r and r['items'] and not r.get('truncated'):rows+=r['items'];nyse+=len(r['items'])
x=pd.DataFrame(rows)
if x.empty:print('FAIL',fail);raise SystemExit(1)
x=x.rename(columns={'securityName':'security_name','listingMarket':'listing_market','marketCategory':'market_category'})
x['date']=pd.to_datetime(x.date);x['available_at']=avail(x.date)
n=u.merge(P,x,mode=='backfill');a=pd.read_parquet(P)
cov={m:dict(first=str(g.date.min().date()),last=str(g.date.max().date()),rows=len(g),complete=(m=='Nasdaq')) for m,g in a.groupby('listing_market')}
json.dump(cov,open(P.replace('_vintages.parquet','_coverage.json'),'w'),indent=1)
print('rows',n,'fail_days',fail,'nyse_new',nyse,cov)

"""Reg SHO threshold securities (persistent FTDs) via apis reg-sho-threshold-list -> refdata/reg_sho_threshold_vintages.parquet (+ reg_sho_threshold_coverage.json).
One row per (date,symbol,listingMarket): securityName, marketCategory, rule3210. Per-day calls (row cap 500). available_at = INFERRED: list date D published that evening, stamped D+1 02:00Z (22:00 ET); append-only via _apis_util.merge.
COVERAGE: Nasdaq complete from 2021-01-01. NYSE / NYSE American / NYSE Arca history still backfilling at apis (nyse.com rate limit): probed each run (last 5 days, 1 try) and only appended if rows come back; absence of NYSE-family rows does NOT mean no names were on the list.
Usage: reg_sho_threshold.py [backfill|daily]"""
import sys,json,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/reg_sho_threshold_vintages.parquet'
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
x['date']=pd.to_datetime(x.date);x['available_at']=(x.date+pd.Timedelta(days=1,hours=2)).dt.tz_localize('UTC')
n=u.merge(P,x,mode=='backfill');a=pd.read_parquet(P)
cov={m:dict(first=str(g.date.min().date()),last=str(g.date.max().date()),rows=len(g),complete=(m=='Nasdaq')) for m,g in a.groupby('listing_market')}
json.dump(cov,open(P.replace('_vintages.parquet','_coverage.json'),'w'),indent=1)
print('rows',n,'fail_days',fail,'nyse_new',nyse,cov)

"""Treasury auction calendar+results: Fiscal Data v1/accounting/od/auctions_query (no key) -> refdata/treasury_auctions.parquet. 1979+ as served (all pages).
All source columns kept. available_at = announcemt_date 11:00 ET (INFERRED: Treasury announces ~11:00 ET; the field is a date only) for the announcement fields
(security_type/term, offering_amt, auction_date, issue_date). results_available_at = auction_date 13:30 ET (INFERRED; 10y/30y close ~1pm ET) for result fields
(high_yield, bid_to_cover_ratio, allotments...) - do NOT use result columns before it. Not-yet-held auctions have empty result fields. Full refresh daily (cheap);
append-only vintage on changes: a row is re-appended when any value differs, captured_at = now (take max captured_at <= as-of)."""
import os,requests,pandas as pd
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/treasury_auctions.parquet'
U='https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query'
rows=[];p=1
while True:
    for k in range(4):
        try:
            r=requests.get(U,params={'format':'json','page[size]':10000,'page[number]':p,'sort':'auction_date'},headers={'User-Agent':'ben@sack.io research'},timeout=120);r.raise_for_status();j=r.json();break
        except Exception as e:j=None
    if j is None:print('FAIL page',p);raise SystemExit(1)
    rows+=j['data']
    if p>=j['meta']['total-pages']:break
    p+=1
d=pd.DataFrame(rows).replace({'null':None,'':None})
# auctions_query lags announcements by a week or more (10-28: newest announcemt_date 10-15 while upcoming_auctions had 10-22); add announced
# auctions it does not have yet, keyed (cusip, auction_date). Their result fields stay empty; the auctions_query row re-appends as a new vintage.
try:
    r=requests.get(U.replace('auctions_query','upcoming_auctions'),params={'format':'json','page[size]':1000},headers={'User-Agent':'ben@sack.io research'},timeout=120);r.raise_for_status()
    u=pd.DataFrame(r.json()['data']).replace({'null':None,'':None});u=u[[c for c in u.columns if c in d.columns]]
    k=set(zip(d.cusip,d.auction_date));u=u[[(a,b) not in k for a,b in zip(u.cusip,u.auction_date)]].drop_duplicates(['cusip','auction_date'])
    d['source']='fiscaldata';d=pd.concat([d,u.assign(source='fiscaldata_upcoming')],ignore_index=True);print('upcoming added',len(u))
except Exception as e:print('upcoming FAIL',repr(e)[:200])
# Fiscal Data froze 2026-10 (auctions_query newest 10-22 with no results, upcoming_auctions record_date 10-16 as of 11-08; thread-tradedesk-29:
# upcoming stubs carry no original_security_term/inflation_index_security/floating_rate). TreasuryDirect TA_WS (same Treasury data, current)
# fills every (cusip, auction_date) that Fiscal Data lacks or has without results; source column says which.
try:
    import re as _re
    td=[]
    for ep in ('auctioned?format=json&days=60','upcoming?format=json'):
        r=requests.get('https://www.treasurydirect.gov/TA_WS/securities/'+ep,headers={'User-Agent':'ben@sack.io research'},timeout=120);r.raise_for_status();td+=r.json()
    t=pd.DataFrame(td).replace({'':None})
    ren={'competitiveAuctionCloseDate':'auction_date','announcementDate':'announcemt_date','offeringAmount':'offering_amt','highRate':'high_discnt_rate',
         'investmentRate':'high_investment_rate','interestRate':'int_rate','inflationProtected':'inflation_index_security','cashManagementBill':'cash_management_bill_cmb'}
    t=t.rename(columns={k:ren.get(k,_re.sub(r'(?<!^)(?=[A-Z])','_',k).lower()) for k in t.columns})
    t=t[[c for c in t.columns if c in d.columns and c!='source']].copy()
    for c in t.columns:
        if c.endswith('_date'):t[c]=t[c].astype(str).str[:10].replace({'None':None})
    t['source']='treasurydirect'
    if 'source' not in d:d['source']='fiscaldata'
    t=t.drop_duplicates(['cusip','auction_date'])
    res=d.bid_to_cover_ratio.notna() if 'bid_to_cover_ratio' in d else pd.Series(False,index=d.index)
    full=set(zip(d.cusip[res],d.auction_date[res].astype(str).str[:10]))
    t=t[[(a,b) not in full for a,b in zip(t.cusip,t.auction_date)]]
    tk=set(zip(t.cusip,t.auction_date))
    d=d[[(a,str(b)[:10]) not in tk for a,b in zip(d.cusip,d.auction_date)]]
    d=pd.concat([d,t],ignore_index=True);print('treasurydirect filled',len(t))
except Exception as e:print('treasurydirect FAIL',repr(e)[:200])
for c in d.columns:
    if c.endswith('_date'):d[c]=pd.to_datetime(d[c],errors='coerce')
def et(s,h,m):return (s+pd.Timedelta(hours=h,minutes=m)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
d['available_at']=et(d.announcemt_date,11,0);d['results_available_at']=et(d.auction_date,13,30)
for c in d.columns:
    if c not in('available_at','results_available_at') and d[c].dtype==object and not c.endswith('_date'):
        n=pd.to_numeric(d[c],errors='coerce')
        if n.notna().sum()>=0.5*d[c].notna().sum() and d[c].notna().sum()>0:d[c]=n
d['captured_at']=pd.Timestamp.now('UTC')
old=pd.read_parquet(O) if os.path.exists(O) else None
if old is not None:
    c=[x for x in d.columns if x not in('captured_at','source')]   # source not compared: old rows predate it
    m=d.merge(old[c].drop_duplicates(),how='left',on=c,indicator=True);d=d[(m._merge=='left_only').values]
    d=pd.concat([old,d],ignore_index=True)
d=d.sort_values(['auction_date','security_type','security_term','captured_at']).reset_index(drop=True)
d.to_parquet(O+'.part',index=False);os.replace(O+'.part',O)
print('treasury_auctions',len(d),d.auction_date.min().date(),d.auction_date.max().date(),d.announcemt_date.isna().sum())

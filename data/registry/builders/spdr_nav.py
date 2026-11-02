"""SPDR ETF NAV via apis spdr-etf-nav -> two append-only vintage tables (captured_at = our PIT stamp, hash h, backfill flag):
 refdata/spdr_nav_vintages.parquet   - 'latest' mode: all ~187 SPDR ETFs, NAV/close/premium-discount/returns, one row per (ticker,navDate) at first sight (accrual only, like ishares_nav_vintages).
 refdata/spdr_nav_history_vintages.parquet - 'history' mode: daily nav, sharesOutstanding, netAssets, sharesChange, estimatedFlowUsd per ticker. backfill=True rows (first run, full history per ticker) were NOT observable before captured_at: not PIT before capture.
available_at INFERRED = date 22:00 America/New_York (issuer publishes after the close; not an exact stamp). history pages backwards by endDate past the 500-row cap.
Usage: spdr_nav.py backfill | daily (daily = latest snapshot + last 10 days of history in batches of 25)"""
import sys,datetime as dt,pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
def av(s):return pd.to_datetime(s.astype(str)+' 22:00').dt.tz_localize('America/New_York').dt.tz_convert('UTC')
back=len(sys.argv)>1 and sys.argv[1]=='backfill'
r=u.call('spdr-etf-nav',{'mode':'latest','maxItems':500})
if r is None or r.get('truncated') or not r['items']:print('FAIL latest');raise SystemExit(1)
L=pd.DataFrame(r['items']).drop(columns=['source'],errors='ignore')
tk=sorted(L.ticker);L['available_at']=av(L.navDate)
L=L.rename(columns={'fundName':'fund_name','navDate':'nav_date','netAssetsUsdMillions':'net_assets_usd_mm','closePrice':'close_price','bidAskMid':'bid_ask_mid','premiumDiscountPct':'premium_discount_pct','expenseRatio':'expense_ratio','primaryExchange':'primary_exchange','returnsAsOf':'returns_as_of','inceptionDate':'inception_date'})
print('latest',len(L),L.nav_date.min(),L.nav_date.max(),'merged',u.merge(R+'spdr_nav_vintages.parquet',L,False),flush=True)
rows=[];bad=0
if back:
    for t in tk:
        end=None;n=0
        while True:
            b={'mode':'history','tickers':[t],'maxItems':500}
            if end:b['endDate']=end
            x=u.call('spdr-etf-nav',b)
            if x is None:
                bad+=1;print('FAIL',t,end);break
            it=x['items'];rows+=it;n+=len(it)
            if not x['truncated'] or not it:break
            mn=min(i['date'] for i in it);e=(pd.Timestamp(mn)-pd.Timedelta(days=1)).strftime('%Y-%m-%d')
            if e==end:bad+=1;print('STUCK',t,end);break
            end=e
        print(t,n,flush=True)
else:
    s=(dt.date.today()-dt.timedelta(days=10)).isoformat()
    for i in range(0,len(tk),25):
        x=u.call('spdr-etf-nav',{'mode':'history','tickers':tk[i:i+25],'startDate':s,'maxItems':500})
        if x is None:bad+=1;continue
        if x['truncated']:bad+=1;print('TRUNC batch',i)
        rows+=x['items']
if rows:
    H=pd.DataFrame(rows).drop(columns=['source'],errors='ignore').drop_duplicates(['ticker','date','nav','sharesOutstanding'])
    H['available_at']=av(H.date)
    H=H.rename(columns={'fundName':'fund_name','sharesOutstanding':'shares_outstanding','netAssets':'net_assets','sharesChange':'shares_change','estimatedFlowUsd':'estimated_flow_usd'})
    print('history',len(H),H.date.min(),H.date.max(),'bad',bad,'merged',u.merge(R+'spdr_nav_history_vintages.parquet',H,back))

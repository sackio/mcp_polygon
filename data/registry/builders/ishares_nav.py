"""iShares US ETF NAV snapshot via apis ishares-etf-nav -> refdata/ishares_nav_vintages.parquet. ACCRUAL ONLY (the source has no history; first capture 2026-10-19, navDate 2026-10-16).
One row per (ticker, navDate) at first sight; a later change to the same (ticker, navDate) appends a new vintage (hash h differs). Append-only via _apis_util.merge: captured_at (UTC, ours) is the point-in-time stamp.
available_at INFERRED = navDate 22:00 America/New_York (issuer publishes after the close; not an exact stamp). Run daily after the issuer update (refresh_misc ~07:00 ET covers the prior close).
Usage: ishares_nav.py"""
import pandas as pd,_apis_util as u
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ishares_nav_vintages.parquet'
r=u.call('ishares-etf-nav',{'maxItems':500})
if r is None or r.get('truncated') or not r['items']:print('FAIL',r and r.get('truncated'));raise SystemExit(1)
d=pd.DataFrame(r['items']).drop(columns=['source'],errors='ignore')
d['available_at']=pd.to_datetime(d.navDate+' 22:00').dt.tz_localize('America/New_York').dt.tz_convert('UTC')
d=d.rename(columns={'fundName':'fund_name','navDate':'nav_date','netAssets':'net_assets','netAssetsDate':'net_assets_date','impliedSharesOutstanding':'implied_shares_outstanding','expenseRatio':'expense_ratio'})
print('rows',len(d),'nav_date',d.nav_date.min(),d.nav_date.max(),'merged',u.merge(R,d,False))

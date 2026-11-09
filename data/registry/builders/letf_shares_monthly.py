"""letf_shares_monthly: shares outstanding of 45 leveraged/inverse ETFs at month starts, from Massive /v3/reference/tickers/{t}?date=D
(ticker details as of D). thread-quantum-lab-3 etf-basket 5i, 2026-11-09. D = first trading day of each month 2025-01..2026-10.
Columns: ticker, date, share_class_shares_outstanding, weighted_shares_outstanding, name, active, status (ok|not_found|error:<http>).
Usage: letf_shares_monthly.py  -> refdata/letf_shares_monthly_v1.parquet"""
import re,time,concurrent.futures as cf,requests,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/';K=re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
T='SSO UPRO SPXL SDS SPXU SPXS SH QLD TQQQ QID SQQQ PSQ UWM TNA URTY TZA SRTY TWM RWM DDM UDOW DXD SDOW DOG ROM TECL TECS UYG FAS FAZ SKF DIG ERX DUG ERY RXL CURE UTSL WANT DUSL SOXL SOXS USD SSG'.split()
d=pq.read_table(R+'data/refdata/stock_day_aggs_unadj.parquet',columns=['date','ticker'],filters=[('ticker','==','SPY'),('date','>=','2025-01-01'),('date','<=','2026-10-31')]).to_pandas()
D=sorted(pd.Series(sorted(d.date)).groupby(pd.Series(sorted(d.date)).str[:7]).first())
def one(a):
    t,dd=a
    for k in range(5):
        try:x=requests.get(f'https://api.massive.com/v3/reference/tickers/{t}',params={'date':dd},headers={'Authorization':'Bearer '+K},timeout=30)
        except requests.RequestException:time.sleep(2**k);continue
        if x.status_code==429 or x.status_code>=500:time.sleep(2**k);continue
        if x.status_code==404:return dict(ticker=t,date=dd,status='not_found')
        if x.status_code!=200:return dict(ticker=t,date=dd,status=f'error:{x.status_code}')
        r=x.json().get('results') or {}
        return dict(ticker=t,date=dd,share_class_shares_outstanding=r.get('share_class_shares_outstanding'),weighted_shares_outstanding=r.get('weighted_shares_outstanding'),name=r.get('name'),active=r.get('active'),status='ok')
    return dict(ticker=t,date=dd,status='error:net')
with cf.ThreadPoolExecutor(8) as ex:o=pd.DataFrame(list(ex.map(one,[(t,dd) for t in T for dd in D])))
o.to_parquet(R+'data/refdata/letf_shares_monthly_v1.parquet',index=False)
print('dates',len(D),D[0],D[-1],'rows',len(o),o.status.value_counts().to_dict(),'shares_nonnull',int(o.share_class_shares_outstanding.notna().sum()))

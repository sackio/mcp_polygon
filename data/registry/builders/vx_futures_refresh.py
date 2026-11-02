#!/usr/bin/env python3
"""vx_futures_daily: Cboe VX futures daily history per contract (cdn.cboe.com VX_<expiry>.csv, one file per expiring contract, all Wednesdays 2004-03..+1y
probed; 404 = no contract). Cols: trade_date, expiry (file date), contract (e.g. 'H (Mar 2024)' or weekly label), open,high,low,close,settle,change,volume,efp,open_interest,
dte (calendar days), is_monthly (expiry is 30d before 3rd Friday of next month +/- holiday shift: flagged when file's Futures label has a month name w/o weekly marker).
Plus vx_curve_daily: per trade_date VX1..VX4 (nearest MONTHLY contracts not yet expired, by settle) and the roll yield (VX2-VX1)/VX1.
Refetches contracts expiring within 45d (or all if --full)."""
import sys,os,datetime as dt,io,urllib.request,urllib.error,pandas as pd
from concurrent.futures import ThreadPoolExecutor
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';P=D+'vx_futures_daily.parquet'
B='https://cdn.cboe.com/data/us/futures/market_statistics/historical_data/VX/VX_%s.csv'
def get(d):
    for _ in range(3):
        try:
            return d,urllib.request.urlopen(urllib.request.Request(B%d,headers={'User-Agent':'Mozilla/5.0'}),timeout=60).read().decode()
        except urllib.error.HTTPError as e:
            if e.code in(403,404):return d,None
        except Exception:pass
    return d,None
today=dt.date.today();full='--full' in sys.argv
old=pd.read_parquet(P) if os.path.exists(P) and not full else None
d0=dt.date(2004,3,3);ws=[]
d=d0
while d<=today+dt.timedelta(days=400):
    ws.append(d);d+=dt.timedelta(days=7)
if old is not None:
    have=set(old.expiry.dt.date);ws=[w for w in ws if w not in have or (w-today).days<=45]
with ThreadPoolExecutor(8) as ex:res=list(ex.map(get,[w.isoformat() for w in ws]))
rows=[]
for d,t in res:
    if not t:continue
    x=pd.read_csv(io.StringIO(t));x['expiry']=pd.Timestamp(d);rows.append(x)
n=pd.concat(rows,ignore_index=True)
n=n.rename(columns={'Trade Date':'trade_date','Futures':'contract','Open':'open','High':'high','Low':'low','Close':'close','Settle':'settle','Change':'change','Total Volume':'volume','EFP':'efp','Open Interest':'open_interest'})
n['trade_date']=pd.to_datetime(n.trade_date)
out=n if old is None else pd.concat([old[~old.expiry.isin(n.expiry)],n],ignore_index=True)
out['dte']=(out.expiry-out.trade_date).dt.days
oi=out.groupby(['contract','expiry']).open_interest.sum().reset_index();mon=oi.loc[oi.groupby('contract').open_interest.idxmax()]
out['is_monthly']=out.set_index(['contract','expiry']).index.isin(list(zip(mon.contract,mon.expiry)))  # monthly = expiry with max summed OI per month label; the other Wed files are weeklies (Cboe labels them with the month; weekly settles on the file are NOT reliable)
out=out.sort_values(['trade_date','expiry']).reset_index(drop=True)
out.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
m=out[out.is_monthly&(out.settle>0)&(out.expiry>=out.trade_date)].copy();m['k']=m.groupby('trade_date').cumcount()+1
c=m[m.k<=4].pivot(index='trade_date',columns='k',values='settle');c.columns=[f'vx{k}' for k in c.columns]
e=m[m.k<=4].pivot(index='trade_date',columns='k',values='expiry');e.columns=[f'vx{k}_expiry' for k in e.columns]
c=c.join(e).reset_index();c['roll_yield']=(c.vx2-c.vx1)/c.vx1
c.to_parquet(D+'vx_curve_daily.parquet',index=False)
print(len(out),out.expiry.nunique(),out.trade_date.min().date(),out.trade_date.max().date(),'curve',len(c),c.trade_date.min().date())
print(out.contract.str.slice(0,12).value_counts().head(3).to_dict())

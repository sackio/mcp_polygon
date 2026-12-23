#!/usr/bin/env python3
"""vx_futures_daily: Cboe VX futures daily history per contract (cdn.cboe.com VX_<expiry>.csv, one file per expiring contract, all Wednesdays 2004-03..+1y
probed; 404 = no contract). Cols: trade_date, expiry (file date), contract (e.g. 'H (Mar 2024)' or weekly label), open,high,low,close,settle,change,volume,efp,open_interest,
dte (calendar days), is_monthly (expiry is 30d before 3rd Friday of next month +/- holiday shift: flagged when file's Futures label has a month name w/o weekly marker).
Plus vx_curve_daily: per trade_date VX1..VX4 (nearest MONTHLY contracts not yet expired, by settle) and the roll yield (VX2-VX1)/VX1.
Every contract file is refetched on every run (until 2026-12-23 a held contract was not refetched until 45d before expiry, so Feb-Jul 2027 stopped
in October). Where a Wednesday file is missing the Tuesday before is probed: holiday-shifted expiries, six of them monthlies (2014-03-18, 2019-03-19,
2022-03-15, 2024-06-18, 2025-03-18, 2026-05-19) and 2027-05-18.
check(): refuses to write unless every unexpired monthly contract Cboe serves has a row for the latest trade date and no month is skipped.
--check FILE: only run the check, on a vx_futures_daily* file; writes nothing; exit 1 on failure. --full: ignore the stored file."""
import sys,os,time,datetime as dt,io,urllib.request,urllib.error,pandas as pd
from concurrent.futures import ThreadPoolExecutor
D='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/';P=D+'vx_futures_daily.parquet'
B='https://cdn.cboe.com/data/us/futures/market_statistics/historical_data/VX/VX_%s.csv'
def get(d):
    for i in range(4):
        try:
            return d,urllib.request.urlopen(urllib.request.Request(B%d,headers={'User-Agent':'Mozilla/5.0'}),timeout=60).read().decode()
        except urllib.error.HTTPError as e:
            if e.code in(403,404):return d,None
        except Exception:pass
        time.sleep(2*i)
    return d,'ERR'
def fetch(ws):
    """Files for these Wednesdays; the Tuesday before where a Wednesday has none (2013+). Refuses if an unexpired contract could not be read."""
    with ThreadPoolExecutor(8) as ex:
        res=list(ex.map(get,[w.isoformat() for w in ws]))
        res+=ex.map(get,[(dt.date.fromisoformat(d)-dt.timedelta(1)).isoformat() for d,t in res if t is None and d>='2013'])
    err=[d for d,t in res if t=='ERR'];print('fetch errors',err)
    if any(d>=today.isoformat() for d in err):raise SystemExit(f'REFUSED: could not read unexpired contracts {err}')
    rows=[]
    for d,t in res:
        if not t or t=='ERR':continue
        x=pd.read_csv(io.StringIO(t));x['expiry']=pd.Timestamp(d);rows.append(x)
    return pd.concat(rows,ignore_index=True)
def check(held,served):
    """held: the file under test. served: rows just read from Cboe (cols Trade Date, Futures, Open Interest, expiry). Returns the list of failures."""
    s=served.assign(td=pd.to_datetime(served['Trade Date']));last=s.td.max()
    g=s.groupby(['Futures','expiry'])['Open Interest'].sum().reset_index();mon=g.loc[g.groupby('Futures')['Open Interest'].idxmax()]
    mon=mon[mon.expiry>=last].sort_values('expiry');h=held[held.trade_date==last];bad=[]
    for c,e in zip(mon.Futures,mon.expiry):
        if not ((h.expiry==e)&h.is_monthly&(h.settle>0)).any():
            x=held[held.expiry==e].trade_date.max();bad.append(f'{c} {e.date()}: no monthly row for {last.date()}, last row {x.date() if x==x else None}')
    k=mon.expiry.dt.to_period('M');gap=[str(p) for p in pd.period_range(k.min(),k.max(),freq='M') if p not in set(k)]
    if gap:bad.append(f'months skipped {gap}')
    print('CHECK','FAIL' if bad else 'PASS',f'{len(mon)} unexpired monthlies at Cboe, latest trade date {last.date()}',*bad,sep='\n  ');return bad
today=dt.date.today();full='--full' in sys.argv
old=pd.read_parquet(P) if os.path.exists(P) and not full else None
d0=dt.date(2004,3,3);ws=[]
d=d0
while d<=today+dt.timedelta(days=400):
    ws.append(d);d+=dt.timedelta(days=7)
if '--check' in sys.argv:
    sys.exit(bool(check(pd.read_parquet(sys.argv[sys.argv.index('--check')+1]),fetch([w for w in ws if w>=today-dt.timedelta(days=45)]))))
n=fetch(ws);served=n[n.expiry>=pd.Timestamp(today)-pd.Timedelta(days=45)]  # 45d back: a label's weeklies outlive its monthly, which must be there to be recognized
n=n.rename(columns={'Trade Date':'trade_date','Futures':'contract','Open':'open','High':'high','Low':'low','Close':'close','Settle':'settle','Change':'change','Total Volume':'volume','EFP':'efp','Open Interest':'open_interest'})
n['trade_date']=pd.to_datetime(n.trade_date)
out=n if old is None else pd.concat([old[~old.expiry.isin(n.expiry)],n],ignore_index=True)
out['dte']=(out.expiry-out.trade_date).dt.days
oi=out.groupby(['contract','expiry']).open_interest.sum().reset_index();mon=oi.loc[oi.groupby('contract').open_interest.idxmax()]
out['is_monthly']=out.set_index(['contract','expiry']).index.isin(list(zip(mon.contract,mon.expiry)))  # monthly = expiry with max summed OI per month label; the other Wed files are weeklies (Cboe labels them with the month; weekly settles on the file are NOT reliable)
out=out.sort_values(['trade_date','expiry']).reset_index(drop=True)
if check(out,served):raise SystemExit('REFUSED: nothing written')
out.to_parquet(P+'.part',index=False);os.replace(P+'.part',P)
m=out[out.is_monthly&(out.settle>0)&(out.expiry>=out.trade_date)].copy();m['k']=m.groupby('trade_date').cumcount()+1
c=m[m.k<=4].pivot(index='trade_date',columns='k',values='settle');c.columns=[f'vx{k}' for k in c.columns]
e=m[m.k<=4].pivot(index='trade_date',columns='k',values='expiry');e.columns=[f'vx{k}_expiry' for k in e.columns]
c=c.join(e).reset_index();c['roll_yield']=(c.vx2-c.vx1)/c.vx1
c.to_parquet(D+'vx_curve_daily.parquet.part',index=False);os.replace(D+'vx_curve_daily.parquet.part',D+'vx_curve_daily.parquet')
print(len(out),out.expiry.nunique(),out.trade_date.min().date(),out.trade_date.max().date(),'curve',len(c),c.trade_date.min().date())
print(out.contract.str.slice(0,12).value_counts().head(3).to_dict())

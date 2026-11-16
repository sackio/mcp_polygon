"""apis crypto-perp-funding-rates -> refdata/crypto_perp_funding_history.parquet, crypto_perp_snapshots.parquet, crypto_perp_spreads.parquet. ALL APPEND-ONLY.
history: settled funding per (exchange, base, fundingTime): fundingRate (per interval), fundingIntervalHours, annualizedPct, markPrice. available_at = fundingTime (settlement; INFERRED -- publication lag not in source). REFILL=hyperliquid,dydx re-pulls 365d for those exchanges (fix 2026-10-17 for a window-stepping bug that skipped hourly ranges). Source returns the OLDEST 500 rows of the window, so the builder steps `days` forward until not truncated.
  Coverage as of 2026-10-17: binance/bybit 365d (8h), hyperliquid/dydx up to 365d hourly, okx only ~95d, deribit has no history. Symbols: top 25 bases by open interest in the snapshot (+BTC ETH SOL). Backfill = first run (backfill=True); daily run = last 3 days.
snapshots: per call per exchange the live rate/OI/mark/index/volume (captured_at = fetch time; live values are NOT recoverable later). binance snapshot has NO open interest (null) and is capped at 500 markets (taken by 24h volume); bybit/okx taken by OI (minOI 1e5); hyperliquid/dydx/deribit all. `truncated` column records the cap. spreads: per base widest cross-exchange funding gap (top 500 rows by the source's order), captured_at = fetch.
SNAP_ONLY=1 captures snapshots+spreads only (broker job every 4h, 00/04/08/12/16/20 UTC, approved by Ben 2026-10-17). Daily capture also comes from refresh_misc (one snapshot/day, 07:00 ET). A denser cadence needs a broker schedule; none is armed."""
import os,re,sys,time,json,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
U='https://api.pushbuild.com/crypto-perp-funding-rates/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
def q(**b):
    for k in range(6):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=dict(b,maxItems=500),timeout=280);r.raise_for_status();return r.json()
        except Exception as e:time.sleep(4*(k+1))
    raise RuntimeError('gateway '+str(b))
def app(name,df):
    P=R+name
    if os.path.exists(P):df=pd.concat([pd.read_parquet(P),df],ignore_index=True)
    t=P+'.%d.tmp'%os.getpid();df.to_parquet(t,index=False);os.replace(t,P);return len(df)
now=pd.Timestamp.now(tz='UTC')
rows=[]
for ex,kw in(('binance',dict(sortBy='volume24hUsd')),('bybit',dict(minOpenInterestUsd=100000)),('okx',dict(minOpenInterestUsd=100000)),('hyperliquid',{}),('dydx',{}),('deribit',{})):
    j=q(mode='snapshot',exchanges=[ex],**kw)
    for i in j['items']:i['truncated']=bool(j.get('truncated'))
    rows+=j['items']
s=pd.DataFrame(rows);s['captured_at']=now
for c in('fundingRate','fundingIntervalHours','fundingRate8h','annualizedPct','markPrice','indexPrice','openInterestUsd','volume24hUsd'):
    if c in s:s[c]=pd.to_numeric(s[c],errors='coerce')
n1=app('crypto_perp_snapshots.parquet',s)
j=q(mode='spreads');sp=pd.DataFrame(j['items']);sp['rates']=sp.rates.map(lambda x:json.dumps(x) if isinstance(x,(dict,list)) else x);sp['captured_at']=now;sp['truncated']=bool(j.get('truncated'))
n2=app('crypto_perp_spreads.parquet',sp)
print('snapshots',n1,'spreads',n2,flush=True)
if os.environ.get('SNAP_ONLY'):sys.exit()
H=R+'crypto_perp_funding_history.parquet'
back=not os.path.exists(H)
oi=s.groupby('base').openInterestUsd.sum().sort_values(ascending=False)
bases=list(dict.fromkeys(['BTC','ETH','SOL']+list(oi.head(25).index)))
def hist(a):
    try:return _hist(a)
    except Exception as x:print('WARN hist',a,str(x)[:120],file=sys.stderr,flush=True);return []  # one bad exchange/symbol must not drop the whole history append (10-27 04:05Z: XRP/bybit gateway error)
def _hist(a):
    ex,b=a;out=[];days=365 if (back or os.environ.get('REFILL')) else 3;lm=None
    for _ in range(120):
        j=q(mode='history',symbols=[b],exchanges=[ex],days=days)
        it=j['items']
        for _r in range(3):
            if it or lm is None or (now-lm)<pd.Timedelta(hours=9):break
            time.sleep(5*(_r+1));it=q(mode='history',symbols=[b],exchanges=[ex],days=days)['items']
        out+=it
        if not it:break
        lm=max([x for x in [lm,max(pd.Timestamp(i['fundingTime']) for i in it)] if x is not None])
        if (now-lm)<pd.Timedelta(hours=9):break
        nd=-(-int((now-lm).total_seconds())//86400)+1
        if nd>=days:break
        days=nd
    return out
EX=os.environ.get('REFILL','').split(',') if os.environ.get('REFILL') else ['binance','bybit','okx','hyperliquid','dydx']
tasks=[(e,b) for b in bases for e in EX]
res=[]
with ThreadPoolExecutor(1 if os.environ.get('REFILL') else 3) as ex:
    for a,o in zip(tasks,ex.map(hist,tasks)):
        res+=o
        if os.environ.get('REFILL'):print('hist',a,len(o),flush=True)
h=pd.DataFrame(res)
if h.empty:print('no history');sys.exit()
h['fundingTime']=pd.to_datetime(h.fundingTime,utc=True,format='ISO8601')
for c in('fundingRate','fundingIntervalHours','annualizedPct','markPrice'):h[c]=pd.to_numeric(h[c],errors='coerce')
h=h.drop_duplicates(['exchange','base','fundingTime'])
h['available_at']=h.fundingTime;h['captured_at']=now;h['backfill']=back
if not back:
    old=pd.read_parquet(H);k=set(zip(old.exchange,old.base,old.fundingTime));h=h[[x not in k for x in zip(h.exchange,h.base,h.fundingTime)]];h['backfill']=False;h=pd.concat([old,h],ignore_index=True)
h=h.sort_values(['exchange','base','fundingTime']).reset_index(drop=True)
h.to_parquet(H+'.tmp',index=False);os.replace(H+'.tmp',H)
print('history',len(h),h.groupby('exchange').fundingTime.agg(['min','max','count']).to_string(),flush=True)
# v2 derived view: adds available_at_safe = fundingTime + 5 min (INFERRED conservative publication lag; the vendor gives no publish stamp). Rewritten every run; history file itself stays append-only.
try:
    _h=pd.read_parquet(H);_h['available_at_safe']=pd.to_datetime(_h.fundingTime,utc=True)+pd.Timedelta(minutes=5)
    _h.to_parquet(R+'crypto_perp_funding_history_v2.parquet.part',index=False);os.replace(R+'crypto_perp_funding_history_v2.parquet.part',R+'crypto_perp_funding_history_v2.parquet')
except Exception as _e:print('v2 failed',_e)

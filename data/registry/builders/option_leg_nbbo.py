"""option_leg_nbbo: NBBO at given times for given option contracts OR stock tickers (contract=AAPL -> stock quote), by Massive REST /v3/quotes (tradedesk 2026-11-08: desks send
(date, contract, time) rows per study instead of a full minute table; OPRA quotes exist from 2022-03-07 only).
IN: csv/parquet with columns date (YYYY-MM-DD), contract (O:SPY260116P00600000 or without the O:), time (HH:MM[:SS] America/New_York).
OUT: IN columns + bid, ask, bid_size, ask_size, quote_ts (UTC), quote_age_s (time - quote_ts), status (ok | no_quote | error:<http>).
The quote is the LAST NBBO update at or before the time on that date (timestamp.lte, order desc, limit 1). For stocks, set time to any ET time; quotes are still only looked for from 09:30 ET that day (no pre-market).
It is not looked for before
09:30 ET that day: quote_age_s > (time - 09:30) can't happen, and status=no_quote means no update since the open. quote_age_s is large
for illiquid legs, so filter on it.
Usage: option_leg_nbbo.py IN OUT [--workers 8] [--from HH:MM (default 09:30; e.g. 04:00 for pre-market)]. Key: POLYGON_API_KEY from this repo's .env (never printed)."""
import sys,os,re,time,threading,concurrent.futures as cf,requests,pandas as pd
R='/mnt/nas/data/code/forks/mcp_polygon/'
KEY=re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
IN,OUT=sys.argv[1],sys.argv[2];W=int(sys.argv[sys.argv.index('--workers')+1]) if '--workers' in sys.argv else 8
d=pd.read_parquet(IN) if IN.endswith('.parquet') else pd.read_csv(IN,dtype=str)
d['date']=d['date'].astype(str).str[:10];d['time']=d['time'].astype(str)
if 'contract' not in d.columns and 'ticker' in d.columns:d['contract']=d['ticker']   # stock requests may say ticker
STK=re.compile(r'[A-Z][A-Z.\-]{0,9}')   # plain stock ticker (no digits) -> stock NBBO; else OCC option (11-08 centralization: desks' first_nbbo/quotes)
d['contract']=d['contract'].astype(str).map(lambda c:c if c.startswith('O:') or STK.fullmatch(c) else 'O:'+c)
FROM=sys.argv[sys.argv.index('--from')+1] if '--from' in sys.argv else '09:30'   # 04:00 for pre-market stock quotes
tl=threading.local()
def sess():
    if not hasattr(tl,'s'):tl.s=requests.Session()
    return tl.s
def one(i):
    r=d.loc[i];t=pd.Timestamp(r.date+' '+r.time,tz='America/New_York');o=pd.Timestamp(r.date+' '+FROM,tz='America/New_York')
    if o>=t:o=pd.Timestamp(r.date+' 04:00',tz='America/New_York')   # T at/before the search start (e.g. 09:30:00 MOO legs): prevailing quote is pre-open
    p={'timestamp.lte':t.value,'timestamp.gte':o.value,'order':'desc','sort':'timestamp','limit':1,'apiKey':KEY}
    for k in range(5):
        try:
            x=sess().get('https://api.massive.com/v3/quotes/'+r.contract,params=p,timeout=30)
            if x.status_code==429 or x.status_code>=500:time.sleep(2**k);continue
            if x.status_code!=200:return dict(status='error:%d'%x.status_code)
            q=(x.json().get('results') or [None])[0]
            if not q:return dict(status='no_quote')
            ts=pd.Timestamp(q['sip_timestamp'],unit='ns',tz='UTC')
            return dict(bid=q.get('bid_price'),ask=q.get('ask_price'),bid_size=q.get('bid_size'),ask_size=q.get('ask_size'),quote_ts=ts,
                        quote_age_s=(t-ts).total_seconds(),status='ok')
        except requests.RequestException:time.sleep(2**k)
    return dict(status='error:net')
with cf.ThreadPoolExecutor(W) as ex:res=list(ex.map(one,d.index))
o=pd.concat([d.reset_index(drop=True),pd.DataFrame(res)],axis=1)
(o.to_parquet if OUT.endswith('.parquet') else (lambda f,**k:o.to_csv(f,index=False)))(OUT)
print('rows',len(o),o.status.value_counts().to_dict())

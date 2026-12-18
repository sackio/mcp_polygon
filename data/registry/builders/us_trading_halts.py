"""apis us-trading-halts (Nasdaq Trader halt records, 2006+) -> refdata/us_trading_halts.parquet. APPEND-ONLY.
Key (symbol, haltTime, reasonCode). Columns: symbol, issueName, market, reasonCode (T1 news pending, T12, H10, LUDP=LULD pause, MWC1...), reason, haltTime, resumptionQuoteTime, resumptionTradeTime (all America/New_York wall clock -> *_utc columns), pauseThresholdPrice.
available_at = haltTime (UTC): the halt event itself. resumption_available_at = resumptionTradeTime (UTC): the resumption fields are NOT known at haltTime. Rows appended when the key is new or resumption times changed (captured_at = now; first run backfill=True: captured later than the events, event stamps are real).
Busy days (>500 halts, e.g. 2015-08-24, 2020-03 crash days) are pulled via oldest/newest/excludeLuld/LUDP unions and may still miss rows (log TRUNC lines). REBUILD=1 re-pulls everything. Caveats: haltTime second-resolution; some halts lack resumption times until resolved (null); market is mostly null in older years. Gateway cap 500/call -> date windows split recursively. Daily run = last 5 days. Env START=YYYY-MM-DD for the backfill (default 2006-01-01)."""
import os,re,sys,time,requests,pandas as pd,datetime as dt
O='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_trading_halts.parquet'
U='https://api.pushbuild.com/us-trading-halts/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
def q(a,b):
    for k in range(6):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json={'dateFrom':a.isoformat(),'dateTo':b.isoformat(),'maxItems':500,'sort':'oldest'},timeout=280);r.raise_for_status();return r.json()
        except Exception as e:time.sleep(4*(k+1))
    raise RuntimeError('gateway '+str((a,b)))
def win(a,b,out):
    j=q(a,b);n=len(j['items'])
    if (j.get('truncated') or n>=500) and (b-a).days>=1:
        m=a+(b-a)/2;win(a,m,out);win(m+dt.timedelta(days=1),b,out);return
    if j.get('truncated') or n>=500:
        # single busy day: union oldest-first, newest-first and per-reason pulls; days still capped are logged
        got={}
        for body in({'sort':'oldest'},{'sort':'newest'},{'excludeLuld':True,'sort':'oldest'},{'reasonCodes':['LUDP'],'sort':'oldest'},{'reasonCodes':['LUDP'],'sort':'newest'}):
            for k in range(6):
                try:
                    r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=dict({'dateFrom':a.isoformat(),'dateTo':b.isoformat(),'maxItems':500},**body),timeout=280);r.raise_for_status();break
                except Exception:time.sleep(4*(k+1))
            for i in r.json()['items']:got[(i['symbol'],i['haltTime'],i['reasonCode'],i.get('resumptionTradeTime'))]=i
        print('TRUNC',a,b,'union',len(got),flush=True);out+=list(got.values());return
    out+=j['items']
def stamps(d):
    """served_at / resumption_served_at: when OUR pipeline held the row (quantum-reviewer 09cee59, 12-18). Live rows (backfill False):
    max(event time, captured_at). Backfill rows: the daily capture run after the event (registry-regen 07:00 ET, lands 07:1x-08:2x ET,
    measured on 3,530 live rows) -> the next New York day 12:00 ET. Recomputed from the row's own columns on every run."""
    bf=d['backfill'].astype(bool).values;cap=pd.to_datetime(d['captured_at'],utc=True).astype('datetime64[ns, UTC]')
    def nxt(ts):
        ts=pd.to_datetime(ts,utc=True).astype('datetime64[ns, UTC]')
        return (ts.dt.tz_convert('America/New_York').dt.normalize()+pd.Timedelta(days=1,hours=12)).dt.tz_convert('UTC')
    h=pd.to_datetime(d['halt_utc'],utc=True).astype('datetime64[ns, UTC]');r=pd.to_datetime(d['resumption_available_at'],utc=True).astype('datetime64[ns, UTC]')
    d['served_at']=nxt(h).where(bf,pd.concat([h,cap],axis=1).max(axis=1,skipna=False))
    d['resumption_served_at']=nxt(r).where(bf,pd.concat([r,cap],axis=1).max(axis=1,skipna=False))
    return d
if __name__=='__main__':
    old=pd.read_parquet(O) if os.path.exists(O) and not os.environ.get('REBUILD') else None
    back=old is None;today=dt.date.today()
    a=dt.date.fromisoformat(os.environ.get('START','2006-01-01')) if back else today-dt.timedelta(days=5)
    rows=[]
    s=a
    while s<=today:
        e=min(s+dt.timedelta(days=27),today);win(s,e,rows);print(s,e,len(rows),flush=True);s=e+dt.timedelta(days=1)
    d=pd.DataFrame(rows)
    if d.empty:print('no rows');sys.exit()
    for c in('haltTime','resumptionQuoteTime','resumptionTradeTime'):
        loc=pd.to_datetime(d[c],errors='coerce',format='ISO8601')
        d[c.replace('Time','_utc')]=loc.dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
    d=d.drop_duplicates(['symbol','haltTime','reasonCode','resumptionTradeTime'])
    d['available_at']=d.halt_utc;d['resumption_available_at']=d.resumptionTrade_utc
    d['captured_at']=pd.Timestamp.now(tz='UTC');d['backfill']=back
    if old is not None:
        k=set(zip(old.symbol,old.haltTime,old.reasonCode,old.resumptionTradeTime.astype(str)))
        d=d[[x not in k for x in zip(d.symbol,d.haltTime,d.reasonCode,d.resumptionTradeTime.astype(str))]];d['backfill']=False
        d=pd.concat([old,d],ignore_index=True)
    d=stamps(d)
    d=d.sort_values(['available_at','symbol']).reset_index(drop=True)
    d.to_parquet(O+'.tmp',index=False);os.replace(O+'.tmp',O)
    print('us_trading_halts',len(d),d.available_at.min(),d.available_at.max(),d.reasonCode.value_counts().head(8).to_dict())

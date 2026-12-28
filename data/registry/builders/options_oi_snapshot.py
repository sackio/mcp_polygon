"""options_oi_snapshot: daily pre-open capture of Massive /v3/snapshot/options/{underlying} (open interest, IV, greeks) for the PIT
top-N underlyings by trailing-60d median dollar volume (stock_day_aggs_unadj, ranked on data through the latest session on disk =
same rule as av_historical_options / options_day_top500) + index options I:SPX I:NDX I:RUT I:VIX.
Continues av_historical_options daily OI after the AV key expires 2026-11-21 (quantum-navigator, 11-09).
Output /mnt/overflow/massive/options_oi_snapshot/YYYY/YYYY-MM-DD.parquet (D = capture date, ET), one file per capture, written once.
Columns: contract, underlying, expiration, strike, type, open_interest, implied_volatility, delta, gamma, theta, vega,
underlying_price, day_close, day_volume, captured_at (UTC), oi_session (session the OI is as of = latest session in
stock_day_aggs_unadj at run time = D-1; KEY BY THIS, not by the file date), dv_rank (NaN for index options).
PIT: OPRA open interest is published pre-open and is as of the PREVIOUS session's close; a run at 08:00 ET on D therefore carries
OI for session D-1, IV/greeks are Massive's last computed values (stale pre-open). available_at = captured_at.
Usage: options_oi_snapshot.py [TOP=500] [--workers 8]. Key: MASSIVE_/POLYGON_API_KEY in this repo's .env (never printed)."""
import json,os,re,sys,time,datetime as dt,threading,concurrent.futures as cf,requests,pandas as pd,pyarrow.parquet as pq
R='/mnt/nas/data/code/forks/mcp_polygon/';D=R+'data/refdata/';OUT=os.environ.get('OIS_OUT','/mnt/overflow/massive/options_oi_snapshot/')
KEY=re.search(r'^(?:MASSIVE|POLYGON)_API_KEY=(\S+)',open(R+'.env').read(),re.M).group(1)
a=[x for x in sys.argv[1:] if not x.startswith('--')];TOP=int(a[0]) if a else 500
W=int(sys.argv[sys.argv.index('--workers')+1]) if '--workers' in sys.argv else 8
now=pd.Timestamp.now(tz='America/New_York');day=str(now.date())
out=f'{OUT}{day[:4]}/{day}.parquet'
if os.path.exists(out):print('exists',out);sys.exit(0)
# On a holiday the vendor still serves the open interest of one session earlier (11-26 and 12-25 captures, quantum-data 453b96cf), so
# skip it; the next session's capture holds the right values. A day the calendar doesn't list is still captured.
def holiday(d):return 'HOLIDAY' in pq.read_table(D+'us_equity_rth_sessions_v2.parquet',columns=['session_type'],filters=[('date','=',dt.date.fromisoformat(d))])['session_type'].to_pylist()
if holiday(day):print('market holiday, no capture',day);sys.exit(0)
s=pq.read_table(D+'stock_day_aggs_unadj.parquet',columns=['date','ticker','c','v'],filters=[('date','>=',str((now-pd.Timedelta(days=130)).date()))]).to_pandas()
s['dv']=s.c*s.v
pv=s.pivot_table(index='date',columns='ticker',values='dv').sort_index();OI_SESSION=str(pv.index[-1])[:10]   # latest session on disk = D-1 at 08:00 ET
rk=pv.rolling(60,min_periods=40).median().iloc[-1].rank(ascending=False);del pv
del s
U=[(t,int(r)) for t,r in rk[rk<=TOP].sort_values().items()]+[(i,None) for i in ('I:SPX','I:NDX','I:RUT','I:VIX')]
tl=threading.local()
def sess():
    if not hasattr(tl,'s'):tl.s=requests.Session();tl.s.headers['Authorization']='Bearer '+KEY
    return tl.s
def pull(u):
    t,rank=u;rows=[];url=f'https://api.massive.com/v3/snapshot/options/{t}';p={'limit':250}
    while url:
        for k in range(6):
            try:
                x=sess().get(url,params=p,timeout=60)
                if x.status_code==429 or x.status_code>=500:time.sleep(2**k);continue
                break
            except requests.RequestException:time.sleep(2**k)
        else:return t,rows,'error:net'
        if x.status_code!=200:return t,rows,f'error:{x.status_code}'
        j=x.json();ts=pd.Timestamp.now(tz='UTC')
        for r in j.get('results') or []:
            d=r.get('details') or {};g=r.get('greeks') or {};ua=r.get('underlying_asset') or {};dy=r.get('day') or {}
            rows.append(dict(contract=d.get('ticker'),underlying=t,expiration=d.get('expiration_date'),strike=d.get('strike_price'),type=d.get('contract_type'),
                open_interest=r.get('open_interest'),implied_volatility=r.get('implied_volatility'),delta=g.get('delta'),gamma=g.get('gamma'),theta=g.get('theta'),vega=g.get('vega'),
                underlying_price=ua.get('price',ua.get('value')),day_close=dy.get('close'),day_volume=dy.get('volume'),captured_at=ts,oi_session=OI_SESSION,dv_rank=rank))
        url=j.get('next_url');p={}
    return t,rows,'ok'
t0=time.time();res=[];bad={}
with cf.ThreadPoolExecutor(W) as ex:
    for t,rows,st in ex.map(pull,U):
        res+=rows
        if st!='ok':bad[t]=st
for t in list(bad):   # one serial retry; a chain that still fails is DROPPED, never kept partial (11-20: 10 chains incl SPY/QQQ kept 15-27% of pages)
    t2,rows,st=pull((t,next((r for u,r in U if u==t),None)))
    res=[x for x in res if x['underlying']!=t]
    if st=='ok':res+=rows;del bad[t]
o=pd.DataFrame(res)
if len(o)==0 or len(bad)>len(U)*0.05:sys.exit(f'FAIL rows {len(o)} bad {len(bad)}/{len(U)} {dict(list(bad.items())[:5])}')
# 12-10 (quantum-reviewer 62b54a5): the file lands seconds after its last captured_at, so replay must not see rows
# before the file exists. landed_at = stamped just before the write; available_at = max(captured_at, landed_at + 60 s).
o['captured_at']=pd.to_datetime(o['captured_at'],utc=True)
o['landed_at']=pd.Timestamp.now(tz='UTC')
o['available_at']=o['captured_at'].where(o['captured_at']>o['landed_at']+pd.Timedelta(seconds=60),o['landed_at']+pd.Timedelta(seconds=60))
os.makedirs(os.path.dirname(out),exist_ok=True);o.to_parquet(out+'.part',index=False);os.replace(out+'.part',out)
json.dump({'incomplete':sorted(bad),'basis':'measured: pull failed after retry; rows dropped'},open(out[:-len('.parquet')]+'.incomplete.json','w'),indent=1)
print(f'options_oi_snapshot {day} underlyings {len(U)} rows {len(o)} oi_nonnull {o.open_interest.notna().mean():.3f} bad {bad} {time.time()-t0:.0f}s')

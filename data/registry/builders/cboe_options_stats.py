"""apis cboe-options-stats (Cboe) -> refdata/cboe_putcall_daily.parquet and refdata/cboe_vix_term_structure.parquet. Both APPEND-ONLY with captured_at.
putCall: per (date, product): putCallRatio, call/put/total volume, call/put/total OI, putCallOpenInterestRatio. Source history starts 2019-10-07 (earlier years: refdata/cboe_putcall_2006_2019, to 2019-10-04, different product set -- not spliced). Products as named by the source (e.g. 'SUM OF ALL PRODUCTS', 'EQUITY OPTIONS', 'INDEX OPTIONS', 'SPX + SPXW', 'CBOE VOLATILITY INDEX (VIX)'). Up to 120 trading days per call, ~50-80s per call.
vixTermStructure: per (tradeDate, contract): expiration, daysToExpiry, settle, open/high/low/close, volume, openInterest, vixSpot, premiumToSpotPct, contangoVsPrevPct. Source history starts 2013-01-02 (2012-12-12 and earlier empty). One call per weekday; empty days (holidays) skipped.
available_at = tradeDate/date 23:59 America/New_York (INFERRED: Cboe publishes after the close/settlement; exact publish time not in source). Row appended when its (key,values) hash is new; visible_at = available_at for a key's first version, max(available_at, captured_at) for a revision (read rows with visible_at <= t, newest per key); first run backfill=True (captured later than release, date stamps real).
Daily run: putCall last 10 days, VIX term structure last 5 weekdays. Env START_PC / START_VX override backfill starts."""
import os,re,sys,time,hashlib,requests,pandas as pd,datetime as dt
from concurrent.futures import ThreadPoolExecutor
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
U='https://api.pushbuild.com/cboe-options-stats/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
def q(**b):
    for k in range(6):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=b,timeout=290);r.raise_for_status();return r.json()
        except Exception:time.sleep(5*(k+1))
    raise RuntimeError('gateway '+str(b))
def ts(df,col):
    d=pd.to_datetime(df[col],format='ISO8601')
    return (d+pd.Timedelta(hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
def vis(d,keycols):
    # visible_at (12-03 pd3): the PIT column. First version of a key = available_at (date 23:59 ET, INFERRED);
    # a later version (Cboe revised OI etc.) = max(available_at, captured_at), since we only learned it at capture.
    d=d.sort_values('captured_at',kind='stable');later=d.duplicated(keycols,keep='first')
    d['visible_at']=d['available_at'].where(~later,d[['available_at','captured_at']].max(axis=1));return d
def save(name,new,keycols):
    P=R+name;now=pd.Timestamp.now(tz='UTC');back=not os.path.exists(P)
    new['h']=new.drop(columns=[c for c in new.columns if c=='h']).astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.sha1(s.encode()).hexdigest())
    new['captured_at']=now;new['backfill']=back
    if not back:
        old=pd.read_parquet(P);seen=set(old.h);new=new[~new.h.isin(seen)].drop(columns=['visible_at'],errors='ignore').copy();new['backfill']=False;new=pd.concat([old,new],ignore_index=True)
    new=vis(new,keycols).sort_values(keycols).reset_index(drop=True)
    new.to_parquet(P+'.tmp',index=False);os.replace(P+'.tmp',P);return back,len(new)
today=dt.date.today();first=not os.path.exists(R+'cboe_putcall_daily.parquet')
# putCall
a=dt.date.fromisoformat(os.environ.get('START_PC','2019-10-07')) if (first or os.environ.get('START_PC')) else today-dt.timedelta(days=10)
rows=[];s=a
spans=[]
while s<=today:
    e=min(s+dt.timedelta(days=150),today);spans.append((s,e));s=e+dt.timedelta(days=1)
def pc(sp):
    j=q(mode='putCall',dateFrom=sp[0].isoformat(),dateTo=sp[1].isoformat(),maxItems=500)
    if (j.get('truncated') or j['count']>=500) and sp[1]>sp[0]:
        mid=sp[0]+(sp[1]-sp[0])//2
        return pc((sp[0],mid))+pc((mid+dt.timedelta(days=1),sp[1]))
    if j.get('truncated') or j['count']>=500:print('TRUNC pc',sp,flush=True)
    return j['items']
with ThreadPoolExecutor(2) as ex:
    for sp,o in zip(spans,ex.map(pc,spans)):rows+=o;print('pc',sp[0],len(o),flush=True)
d=pd.DataFrame(rows).drop_duplicates(['date','product'])
if len(d):
    for c in d.columns:
        if c not in('date','product'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=ts(d,'date');b,n=save('cboe_putcall_daily.parquet',d,['date','product']);print('cboe_putcall_daily',n,d.date.min(),d.date.max(),flush=True)
if os.environ.get('PC_ONLY'):print('DONE');sys.exit()
# VIX term structure
a=dt.date.fromisoformat(os.environ.get('START_VX','2013-01-02')) if first else today-dt.timedelta(days=7)
days=[a+dt.timedelta(n) for n in range((today-a).days+1) if (a+dt.timedelta(n)).weekday()<5]
def vx(d):
    j=q(mode='vixTermStructure',date=d.isoformat(),months=12)
    return j['items']
rows=[]
with ThreadPoolExecutor(3) as ex:
    for i,(d_,o) in enumerate(zip(days,ex.map(vx,days))):
        rows+=o
        if i%200==0:print('vx',d_,len(rows),flush=True)
d=pd.DataFrame(rows)
if len(d):
    d=d.drop_duplicates(['tradeDate','contract'])
    for c in d.columns:
        if c not in('tradeDate','contract','expiration'):d[c]=pd.to_numeric(d[c],errors='coerce')
    d['available_at']=ts(d,'tradeDate');b,n=save('cboe_vix_term_structure.parquet',d,['tradeDate','expiration']);print('cboe_vix_term_structure',n,d.tradeDate.min(),d.tradeDate.max(),flush=True)
print('DONE')

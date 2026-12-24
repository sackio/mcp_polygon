"""apis tsa-checkpoint-travel-data -> refdata/tsa_checkpoint_daily.parquet (2019-01-01+) and refdata/bts_monthly.parquet (default BTS series set: airline traffic, on-time, cargo, freight rail, transit, TSI).
APPEND-ONLY: a row is appended when a key (TSA date / BTS month+seriesId) is new or its value changed (revision). captured_at = when WE saw it (exact for backfill=False).
available_at is an INFERRED publish time -- the source carries no publish stamp:
  TSA: next weekday 12:00 America/New_York after the travel date (TSA posts weekdays, prior day, ~morning).
  BTS: month end + 90 days 23:59 ET (series lags differ, ~2-3 months; conservative uniform rule).
Daily run re-pulls TSA last 30d, BTS last 13m. First run (no file) backfills. Gateway cap 500 items -> windows split on truncation."""
import os,re,sys,hashlib,requests,pandas as pd,datetime as dt
R='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
U='https://api.pushbuild.com/tsa-checkpoint-travel-data/run'
v=re.search(r'=\s*(\S+)',open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1).strip('"\'')
def q(body):
    for k in range(5):
        try:
            r=requests.post(U,headers={'X-RapidAPI-Proxy-Secret':v},json=body,timeout=290);r.raise_for_status();return r.json()
        except Exception as e:print('retry',str(e)[:80],flush=True)
def win(ds,a,b,out,fmt):
    j=q({'dataset':ds,'dateFrom':a.strftime(fmt),'dateTo':b.strftime(fmt),'maxItems':500,'newestFirst':False} if ds=='tsaDaily' else {'dataset':ds,'dateFrom':a.strftime(fmt),'dateTo':b.strftime(fmt),'maxItems':500})
    if j is None:print('FAIL',ds,a,b,flush=True);return
    n=len(j['items'])
    if (j.get('truncated') or n>=500) and (b-a).days>31:
        m=a+(b-a)/2;win(ds,a,m,out,fmt);win(ds,(m+pd.Timedelta(days=1)),b,out,fmt);return
    if j.get('truncated') or n>=500:print('TRUNC',ds,a,b,n,flush=True)
    out+=j['items']
def merge(path,d,key,valcols,avail,back):
    now=pd.Timestamp.now(tz='UTC')
    d=d.drop_duplicates(key,keep='last').copy()
    d['value_hash']=d[valcols].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.sha1(s.encode()).hexdigest())
    d['captured_at']=now;d['available_at']=avail(d);d['backfill']=back
    old=pd.read_parquet(path) if os.path.exists(path) else None
    if old is not None:
        seen=set(map(tuple,old[key+['value_hash']].astype(str).values));d=d[[tuple(x) not in seen for x in d[key+['value_hash']].astype(str).values]];d['backfill']=False
    out=d if old is None else pd.concat([old,d],ignore_index=True)
    out=out.sort_values(key+['captured_at']).reset_index(drop=True)
    out.to_parquet(path+'.tmp',index=False);os.replace(path+'.tmp',path)
    return len(out),len(d)
today=pd.Timestamp.today().normalize()
PT=R+'tsa_checkpoint_daily.parquet';PB=R+'bts_monthly.parquet'
# TSA
back=not os.path.exists(PT);a=pd.Timestamp('2019-01-01') if back else today-pd.Timedelta(days=30)
rows=[];win('tsaDaily',a,today,rows,'%Y-%m-%d');d=pd.DataFrame(rows)
def av_t(d):
    # 12:00 ET on the next day that is neither a weekend nor a US federal holiday (TSA does not post on them; quantum-reviewer 1ba01e6)
    from pandas.tseries.holiday import USFederalHolidayCalendar
    from pandas.tseries.offsets import CustomBusinessDay
    nd=pd.to_datetime(d.date)
    nd=nd+CustomBusinessDay(calendar=USFederalHolidayCalendar())
    return (nd+pd.Timedelta(hours=12)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
if len(d):print('tsa',merge(PT,d,['date'],['travelers','yoyChangePct','avg7d'],av_t,back),d.date.min(),d.date.max(),flush=True)
# BTS
back=not os.path.exists(PB);a=pd.Timestamp('2000-01-01') if back else (today-pd.DateOffset(months=13))
rows=[];win('btsMonthly',a,today,rows,'%Y-%m');d=pd.DataFrame(rows)
def av_b(d):
    me=pd.to_datetime(d.month+'-01')+pd.offsets.MonthEnd(0)
    return (me+pd.Timedelta(days=90,hours=23,minutes=59)).dt.tz_localize('America/New_York',nonexistent='shift_forward',ambiguous='NaT').dt.tz_convert('UTC')
if len(d):print('bts',merge(PB,d,['month','seriesId'],['value'],av_b,back),d.month.min(),d.month.max(),d.seriesId.nunique(),flush=True)

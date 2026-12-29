"""Shared helpers for apis-gateway builders (call with retry, append-only vintage merge)."""
import os,sys,time,hashlib,requests,pandas as pd
def __getattr__(n):   # the apis key S is read on first use: a builder that only takes edgar_release needs no key file (sec-merger-filings 12-24 06:17)
    if n!='S':raise AttributeError(n)
    globals()['S']=s=[l.split('=',1)[1].strip() for l in open('/mnt/nas/data/code/apis/jobs-api/.env.secret') if '=' in l][0]
    return s
def call(slug,body,tries=4):
    for i in range(tries):
        try:
            r=requests.post(f'http://192.168.1.168:8091/{slug}/run',json=body,headers={'X-RapidAPI-Proxy-Secret':sys.modules[__name__].S},timeout=300)
            if r.status_code==200:
                j=r.json()
                if isinstance(j,dict) and j.get('truncated'):  # Ben 10-26: no silent caps; every caller's log shows it
                    print('WARNING apis %s truncated at maxItems=%s (count %s)'%(slug,body.get('maxItems'),j.get('count')),file=sys.stderr,flush=True)
                return j
        except Exception:pass
        time.sleep(5*(i+1))
    return None
def merge(path,new,back,valcols=None,copy=None):
    """append rows whose hash (all cols except available_at) is unseen; stamps captured_at/backfill. returns total rows.
    copy = a column numbering identical rows of one pull (1, 2, ...): it is not stored; the 2nd and later copies get h + '-2', '-3', ..."""
    if new.empty:return None
    new=new.copy();new['h']=new[[c for c in new.columns if c not in('available_at',copy)]].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.md5(s.encode()).hexdigest()[:16])
    if copy:n=new.pop(copy).astype(int);new['h']=new.h.where(n<2,new.h+'-'+n.astype(str))
    new['captured_at']=pd.Timestamp.now(tz='UTC');new['backfill']=back
    if os.path.exists(path):
        old=pd.read_parquet(path);new=new[~new.h.isin(set(old.h))]
        if new.empty:open(path+'.checked','a').close();os.utime(path+'.checked');return len(old)  # ran OK, nothing new: build_catalog reads this as fresh
        new=pd.concat([old,new],ignore_index=True)
    new.to_parquet(path+'.part',index=False);os.replace(path+'.part',path);return len(new)
def edgar_utc(s):
    """EDGAR acceptance string -> UTC. Keeps the ET wall clock and DROPS the offset apis attaches: through 2026-10-31 apis emitted
    -04:00 for all of Mar..Nov by month (1 h early after the 1st Sunday of Nov and before the 2nd Sunday of Mar; tradedesk-23 10-31)."""
    w=pd.to_datetime(pd.Series(s,dtype='object').astype(str).str.slice(0,19),errors='coerce')
    return w.dt.tz_localize('America/New_York',ambiguous='NaT',nonexistent='NaT').dt.tz_convert('UTC').set_axis(s.index if hasattr(s,'index') else None)
def edgar_release(acceptance,filing_date):
    """When a live reader can have an EDGAR filing (UTC). Same rule as quantum-feed store_api._sec_release (mcp_polygon 1ca73e8; 9,905 filings
    checked against mind first_seen_at 2026-12-23): SEC filingDate after the ET acceptance date = held overnight -> 06:10 ET on filingDate (this
    carries the form's cutoff, weekends and SEC holidays); accepted before 06:00 ET (EFFECT) -> 06:10 ET that day; else acceptance + 5 min.
    No acceptance -> NaT. filing_date missing -> treated as the acceptance date. A date on which EDGAR is closed (_edgar_calendar: weekends, federal
    holidays, executive-order closures) moves to 06:10 ET on the next open day: until 2019 EDGAR dated held filings on the closed day itself."""
    from _edgar_calendar import open_on_or_after
    a=pd.to_datetime(pd.Series(acceptance),utc=True);et=a.dt.tz_convert('America/New_York');day=et.dt.tz_localize(None).dt.normalize()
    fd=pd.to_datetime(pd.Series(filing_date,index=a.index)).dt.normalize();pub=fd.where(fd>day,day);u={x:pd.Timestamp(open_on_or_after(x.date())) for x in pub.dropna().unique()};pub=pd.to_datetime(pub.map(u));held=pub>day;early=~held&(et.dt.hour<6)
    m=(pub+pd.Timedelta(hours=6,minutes=10)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
    return (a+pd.Timedelta(minutes=5)).where(~(held|early),m).where(a.notna()).astype('datetime64[ns, UTC]')
def check_release(d,avail,acceptance,what):
    """Refuses to write a file whose avail is at or before SEC acceptance on any row (navigator 31a901a2: readers got filings early)."""
    n=int((d[avail]<=d[acceptance]).sum())
    if n:raise SystemExit(f'REFUSED {what}: {avail} <= {acceptance} on {n} of {len(d)} rows; nothing written')

"""Shared helpers for apis-gateway builders (call with retry, append-only vintage merge)."""
import os,sys,time,hashlib,requests,pandas as pd
S=[l.split('=',1)[1].strip() for l in open('/mnt/nas/data/code/apis/jobs-api/.env.secret') if '=' in l][0]
def call(slug,body,tries=4):
    for i in range(tries):
        try:
            r=requests.post(f'http://192.168.1.168:8091/{slug}/run',json=body,headers={'X-RapidAPI-Proxy-Secret':S},timeout=300)
            if r.status_code==200:
                j=r.json()
                if isinstance(j,dict) and j.get('truncated'):  # Ben 10-26: no silent caps; every caller's log shows it
                    print('WARNING apis %s truncated at maxItems=%s (count %s)'%(slug,body.get('maxItems'),j.get('count')),file=sys.stderr,flush=True)
                return j
        except Exception:pass
        time.sleep(5*(i+1))
    return None
def merge(path,new,back,valcols=None):
    """append rows whose hash (all cols except available_at) is unseen; stamps captured_at/backfill. returns total rows."""
    if new.empty:return None
    new=new.copy();new['h']=new[[c for c in new.columns if c!='available_at']].astype(str).agg('|'.join,axis=1).map(lambda s:hashlib.md5(s.encode()).hexdigest()[:16])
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

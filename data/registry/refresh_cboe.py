#!/usr/bin/env python3
"""Refresh Cboe index daily files in data/refdata from cdn.cboe.com (public). Run daily after close (part of registry-daily-regen)."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders') if _o.path.basename(_o.path.dirname(_o.path.abspath(__file__)))!='builders' else _o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import pandas as pd,io,urllib.request,os
D=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','refdata')
M={'vix_daily_cboe':'VIX','vix9d_daily_cboe':'VIX9D','vix3m_daily_cboe':'VIX3M','vix6m_daily_cboe':'VIX6M','cor1m_daily_cboe':'COR1M','cor3m_daily_cboe':'COR3M','cor6m_daily_cboe':'COR6M','vxn_daily_cboe':'VXN','rvx_daily_cboe':'RVX','vvix_daily_cboe':'VVIX','skew_daily_cboe':'SKEW'}
def get(u): return urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'Mozilla/5.0'}),timeout=60).read().decode('utf8','ignore')
RELEASED={'vix_daily_cboe','vix3m_daily_cboe','vix9d_daily_cboe'}   # registry release XNYS bdays 0 at 21:45 ET (quantum-reviewer 12-08)
LAT=f'{D}/_latency_cboe_close_first_seen.tsv'
if not os.path.exists(LAT): open(LAT,'w').write('collection\tsession\tfirst_seen_et\tstatus\n')
for f,s in M.items():
    try:
        t=get(f'https://cdn.cboe.com/api/global/us_indices/daily_prices/{s}_History.csv');i=t.find('DATE');x=pd.read_csv(io.StringIO(t[i:]))
        x.columns=[c.strip().lower() for c in x.columns];x['date']=pd.to_datetime(x.date,format='mixed').dt.strftime('%Y-%m-%d')
        old=pd.read_parquet(f'{D}/{f}.parquet') if os.path.exists(f'{D}/{f}.parquet') else x.iloc[:0];cols=list(old.columns) or list(x.columns);x=x[cols] if all(c in x for c in cols) else x
        new=pd.concat([old[old.date.astype(str)<x.date.min()],x]).drop_duplicates('date').sort_values('date')
        if len(new)>=len(old): new.to_parquet(f'{D}/{f}.parquet',index=False);print(f,old.date.astype(str).max(),'->',new.date.astype(str).max())
        om,nm=str(old.date.astype(str).max()) if len(old) else '',str(new.date.astype(str).max())
        if f in RELEASED and nm>om:   # quantum-reviewer 12-08: record the run that first carries each session's close; FLAG if after the release
            now=pd.Timestamp.now(tz='America/New_York');late=now>pd.Timestamp(nm+' 21:45',tz='America/New_York')
            with open(LAT,'a') as fh: fh.write(f"{f}\t{nm}\t{now.isoformat(timespec='seconds')}\t{'LATE' if late else 'ok'}\n")
            if late: print('FLAG', f, nm, 'close first seen', now, 'after the 21:45 ET release: widen the registry release')
    except Exception as e: print(f,'ERR',str(e)[:80])
try:
    t=get('https://cdn.cboe.com/api/global/us_indices/daily_prices/SPX_History.csv');i=t.find('DATE');x=pd.read_csv(io.StringIO(t[i:]));x.columns=[c.strip().lower() for c in x.columns]
    x['date']=pd.to_datetime(x.date,format='mixed').dt.strftime('%Y-%m-%d');x=x.rename(columns={'spx':'spx'});c=[c for c in x.columns if c not in('date',)][0]
    x=x[['date',c]].rename(columns={c:'spx'});old=pd.read_parquet(f'{D}/spx_daily_cboe.parquet')
    new=pd.concat([old[old.date.astype(str)<x.date.min()],x]).drop_duplicates('date').sort_values('date')
    if len(new)>=len(old): new.to_parquet(f'{D}/spx_daily_cboe.parquet',index=False);print('spx',old.date.astype(str).max(),'->',new.date.astype(str).max())
except Exception as e: print('spx ERR',str(e)[:80])
import subprocess   # last: the point-in-time table of SPX and the VIX family, new values only (plan:P20)
r=subprocess.run([_s.executable,_o.path.join(_o.path.dirname(_o.path.abspath(__file__)),'builders','cboe_index_daily_pit_v1.py')],timeout=120)
if r.returncode: _s.exit(f'cboe_index_daily_pit_v1 FAILED rc={r.returncode}')

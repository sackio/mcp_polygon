"""FAA NAS airport events via apis us-airport-delays (live-only) -> refdata/us_airport_delays_vintages.parquet. RECORDED FORWARD ONLY: no history before the first run.
One row per (type, airport, reason/avg/max/start/reopen) state; a changed state lands as a new row. available_at = the feed's `feedUpdated` (UTC, exact FAA stamp); captured_at = our poll time.
A row means 'this event was active at available_at'; there is NO end-of-event row, so absence of a later row does not mean it ended: use the next snapshot's airport set (poll coverage in captured_at).
Modes: poll (one snapshot) | daily (one snapshot, then ensures a detached poller is running: loops every 10 min, pidfile /tmp/us_airport_delays.pid). Usage: us_airport_delays.py [poll|daily|loop]"""
import sys,os,time,subprocess,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_airport_delays_vintages.parquet';PID='/tmp/us_airport_delays.pid'
def snap():
    r=u.call('us-airport-delays',{'maxItems':500,'includeClosureNotams':True},tries=2)
    if r is None:return 'fail'
    if not r['items']:return 'empty'
    df=pd.DataFrame(r['items']);df['available_at']=pd.to_datetime(df.pop('feedUpdated').str.replace(' GMT',''),utc=True,errors='coerce',format='%a %b %d %H:%M:%S %Y')
    return f"rows={len(df)} trunc={r['truncated']} total={u.merge(P,df,False)}"
mode=sys.argv[1] if len(sys.argv)>1 else 'poll'
if mode=='loop':
    open(PID,'w').write(str(os.getpid()))
    while True:
        try:snap()
        except Exception:pass
        time.sleep(600)
print(snap())
if mode=='daily':
    try:
        pid=int(open(PID).read());ok='us_airport_delays.py' in open(f'/proc/{pid}/cmdline').read()
    except Exception:ok=False
    if not ok:subprocess.Popen(['nice','-n','19',sys.executable,os.path.abspath(__file__),'loop'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True);print('poller started')

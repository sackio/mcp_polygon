"""Backfill driver for sec-filing-events (k8s Job). Runs the apis fevactor in-process-per-window and writes JSON lines to OUT/<group>/<start>_<end>.jsonl.
Resumable (skips existing non-partial files). Windows: weekly (8-K, 13D/13G, effectiveness, late filings), daily (144, offerings). Env: FROM (default 2022-01-03), TO (default today), OUT.
Needs: image with fevactor on PYTHONPATH (/w) and the apify stub (sfe_job/apify_stub_init.py as /x/apify/__init__.py), network to sec.gov, rw OUT on NAS. ~8 req/s, 0.5 cpu."""
import os,sys,json,subprocess,datetime as dt,time
OUT=os.environ.get('OUT','/out');FROM=dt.date.fromisoformat(os.environ.get('FROM','2022-01-03'));TO=dt.date.fromisoformat(os.environ.get('TO') or dt.date.today().isoformat())
G=[('late filings',7),('8-K',7),('offerings',1),('13D/13G',7),('effectiveness',7),('144',1)]  # offerings moved ahead of 13D/G 2026-10-17 (tradedesk-23: dilution study needs 424B*/S-1/S-3 from 2022)
def gate():
    # run only 20:00-05:00 ET (mind's pre-market 8-K poller shares the WAN IP)
    from zoneinfo import ZoneInfo
    while True:
        h=dt.datetime.now(ZoneInfo('America/New_York')).hour
        if h>=20 or h<5:return
        time.sleep(300)
def run(g,a,b):
    p=f'{OUT}/{g.replace("/","")}/{a}_{b}.jsonl'
    if os.path.exists(p) and (b<TO-dt.timedelta(days=3)):return
    os.makedirs(os.path.dirname(p),exist_ok=True)
    gate()
    env=dict(os.environ,FULL='1',INP=json.dumps({'eventTypes':[g],'dateFrom':str(a),'dateTo':str(b),'maxItems':10000}),PYTHONPATH=os.environ.get('PYTHONPATH','/x'))
    for k in range(3):
        try:r=subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'throttle.py')],env=env,capture_output=True,text=True,timeout=3600)
        except subprocess.TimeoutExpired:print('TIMEOUT',g,a,b,flush=True);time.sleep(30*(k+1));continue  # uncaught, this would crash the pod; suspected cause of the 10-19 BackoffLimitExceeded (inferred, no logs survived)
        if r.returncode==0:
            lines=[l for l in r.stdout.splitlines() if l.startswith('{')]
            open(p+'.part','w').write('\n'.join(lines)+('\n' if lines else ''));os.replace(p+'.part',p);print(g,a,b,len(lines),flush=True);return
        time.sleep(30*(k+1))
    print('FAIL',g,a,b,r.stderr[-300:],flush=True)
for g,step in G:
    d=FROM
    while d<=TO:
        e=min(d+dt.timedelta(days=step-1),TO)
        if step==1 and d.weekday()>=5:d+=dt.timedelta(days=1);continue
        run(g,d,e);d=e+dt.timedelta(days=1)
print('DONE',flush=True)

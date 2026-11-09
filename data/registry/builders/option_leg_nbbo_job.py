"""option_leg_nbbo_job: one-shot wrapper for a desk's per-leg NBBO request (agents usage coaching 11-08: one correct output, no LLM turn).
Downloads the request CSV, runs option_leg_nbbo.py, computes QA, uploads the result via ATC files, and DMs the requester as `massive`.
Wakes the massive seat (DM to massive) ONLY on a gate failure: builder error, crossed quotes (zero bids are real and only reported), error:* rows, or stale (>300s) > STALE_PCT of ok rows.
Usage: option_leg_nbbo_job.py <request_csv_url> <requester> [--stale-pct 5] [--from HH:MM] [--workers 8] [--timeout 6000] [--map-time 09:30:00=09:30:01[,..]]"""
import sys,os,json,subprocess,tempfile,shutil,urllib.request,pandas as pd
ATC='http://192.168.1.168:3030';UP='http://192.168.1.168:3031/upload/'
url,who=sys.argv[1],sys.argv[2];SP=float(sys.argv[sys.argv.index('--stale-pct')+1]) if '--stale-pct' in sys.argv else 5.0
def dm(to,text,subj='option_leg_nbbo'):
    b={'to':[to],'from':'massive','subject':subj,'content':text}
    urllib.request.urlopen(urllib.request.Request(ATC+'/messages',json.dumps(b).encode(),{'Content-Type':'application/json'}),timeout=30)
d=tempfile.mkdtemp(prefix='nbbo_',dir='/tmp')
try:
    name=os.path.basename(urllib.request.unquote(url)).replace('_ask.csv','').replace('.csv','')+'.csv'
    i,o=os.path.join(d,'in.csv'),os.path.join(d,name);urllib.request.urlretrieve(url,i)
    MAP=dict(x.split('=') for x in sys.argv[sys.argv.index('--map-time')+1].split(',')) if '--map-time' in sys.argv else {}
    if MAP:   # look up at a shifted time but keep the requester's time column: time=original, query_time=what was looked up
        q=pd.read_csv(i,dtype=str);q['query_time']=q.time.map(lambda t:MAP.get(t,t));q['orig_time']=q.time;q['time']=q.query_time;q.to_csv(i,index=False)
    r=subprocess.run([sys.executable,os.path.join(os.path.dirname(os.path.abspath(__file__)),'option_leg_nbbo.py'),i,o,'--workers',sys.argv[sys.argv.index('--workers')+1] if '--workers' in sys.argv else '8']+(['--from',sys.argv[sys.argv.index('--from')+1]] if '--from' in sys.argv else []),capture_output=True,text=True,timeout=int(sys.argv[sys.argv.index('--timeout')+1]) if '--timeout' in sys.argv else 6000)
    if r.returncode or not os.path.exists(o):
        dm('massive',f'option_leg_nbbo_job FAILED for {who} ({url}): rc={r.returncode} {r.stderr[-400:]}');sys.exit(1)
    x=pd.read_csv(o)
    if MAP:x['time']=x.pop('orig_time');x.to_csv(o,index=False)
    ok=x[x.status=='ok'];vc=x.status.value_counts().to_dict()
    stale=int((ok.quote_age_s>300).sum());bad=int((ok.ask<ok.bid).sum());zb=int((ok.bid<=0).sum());err=sum(v for k,v in vc.items() if str(k).startswith('error'))
    with open(o,'rb') as f:
        u=json.load(urllib.request.urlopen(urllib.request.Request(UP+name,f.read(),method='PUT'),timeout=300))['url']
    msg=(f"{u} — {len(x):,} rows: {vc.get('ok',0):,} ok, {vc.get('no_quote',0):,} no_quote"+(f", {err} error" if err else '')+
         f". Of ok: median quote_age_s {ok.quote_age_s.median():.1f}, {stale} rows >300s; {zb} zero-bid (real: illiquid/OTM, unsellable at bid), {bad} crossed.")
    dm(who,msg)
    pst=100*stale/max(len(ok),1)
    if bad or err or pst>SP:dm('massive',f'option_leg_nbbo_job gate for {who}: {bad} crossed, {err} error rows, stale {pst:.1f}% (>{SP}%?). Sent anyway: {msg}')
    print(msg)
except SystemExit:raise
except Exception as e:
    dm('massive',f'option_leg_nbbo_job CRASHED for {who} ({url}): {e!r}'[:900]);raise
finally:shutil.rmtree(d,ignore_errors=True)

#!/usr/bin/env python3
"""run_quiet: run a deterministic builder from cron and wake the massive seat ONLY when it fails (agents usage coaching 11-08: a broker DM per run
costs an LLM turn even when the output has one correct reading). Replaces the "Run X; silent unless ..." broker jobs.
Usage: run_quiet.py NAME [--ok RE] [--fail RE] [--soft RE] [--consec N] [--timeout S] [--utc-hours 0,4,..] [--route 'who to tell'] -- CMD ...
  hard fail = rc!=0, timeout, --fail RE matches any line, or --ok RE given and matches no line. Alert after --consec consecutive hard fails (default 1).
  soft fail = --soft RE matches (e.g. 'no new days') on a weekday (ET). Alert after 2 consecutive soft fails.
  --utc-hours: exit 0 silently unless the current UTC hour is listed (cron runs hourly; keeps UTC slots fixed across DST).
State + last output: .cache/run_quiet/NAME.{json,last}. Alert = ATC DM to massive (from massive-cron) with the last 20 lines; the seat routes it."""
import sys,os,re,json,subprocess,datetime as dt,urllib.request
a=sys.argv[1:];i=a.index('--');opt,cmd=a[:i],a[i+1:];name=opt[0]
def o(k,d=None):return opt[opt.index(k)+1] if k in opt else d
now=dt.datetime.now(dt.timezone.utc)
if o('--utc-hours') and now.hour not in {int(h) for h in o('--utc-hours').split(',')}:sys.exit(0)
C='/mnt/nas/data/code/forks/mcp_polygon/.cache/run_quiet/';os.makedirs(C,exist_ok=True)
try:
    r=subprocess.run(cmd,capture_output=True,text=True,timeout=int(o('--timeout','1800')));out=(r.stdout+r.stderr);rc=r.returncode
except subprocess.TimeoutExpired as e:out=((e.stdout or b'').decode(errors='replace') if isinstance(e.stdout,bytes) else (e.stdout or ''))+'\nTIMEOUT';rc=-9
L=out.splitlines();open(C+name+'.last','w').write(now.isoformat()+' rc=%d\n'%rc+out[-20000:])
m=lambda rx:rx and any(re.search(rx,l) for l in L)
hard=rc!=0 or m(o('--fail')) or (o('--ok') and not m(o('--ok')))
et=dt.datetime.now(dt.timezone(dt.timedelta(hours=-5)))   # weekday test only; DST hour is irrelevant here
soft=(not hard) and m(o('--soft')) and et.weekday()<5
p=C+name+'.json';s=json.load(open(p)) if os.path.exists(p) else {}
s['hard']=s.get('hard',0)+1 if hard else 0;s['soft']=s.get('soft',0)+1 if soft else 0;s['last']=now.isoformat();s['rc']=rc
alert=(hard and s['hard']==int(o('--consec','1'))) or (soft and s['soft']==2)   # == not >=: one alert per streak
json.dump(s,open(p,'w'))
if alert:
    kind='HARD x%d'%s['hard'] if hard else 'SOFT x2 (%s)'%o('--soft')
    body={'to':['massive'],'from':'massive-cron','subject':'run_quiet %s %s'%(name,kind),
          'content':'run_quiet %s %s rc=%d. ROUTE: %s. cmd: %s\nlast lines:\n%s\nfull: %s'%(name,kind,rc,o('--route','massive decides'),' '.join(cmd)[:300],'\n'.join(L[-20:])[-2500:],C+name+'.last')}
    urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages',json.dumps(body).encode(),{'Content-Type':'application/json'}),timeout=30)

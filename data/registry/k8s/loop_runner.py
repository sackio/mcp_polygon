#!/usr/bin/env python3
"""loop_runner: the massive-loop Deployment's main process. Every minute (ET) runs each jobs.tsv row with kind=loop whose 5-field cron schedule
matches now, as a child process (bash -c cmd). A row whose previous run is still alive is skipped (same as concurrencyPolicy Forbid).
Re-reads jobs.tsv each minute, so editing the spec needs no restart (a change to THIS file needs a pod restart). Supports *, N, a-b, a,b, */N.
Failures (massive 12-17): rows run under `set -o pipefail`, so `python3 x.py | sed` exits with python's status, not sed's, and an ERR trap
keeps the last failing step's code, so `a; b; c` still runs every step but fails if any step failed. A failed run is
DMed to massive (from massive-loop) with its exit code and last output lines. A row with a fixed minute (runs at most hourly) is reported on its
first failure, a more frequent row after 3 consecutive failures; then at most once per 24 h while it keeps failing. fomc_calendar_v3 crashed
on 12-13 behind `| sed` and nobody saw it for 4 days.
Mounts (12-24): data/refdata and .cache are server6 mounts INSIDE the NAS repo mount. When the NAS directory under them is revalidated as
changed, the kernel drops them and every row silently writes the NAS copy instead (04:47-05:47 ET; found only by the backup's CONFLICT lines).
So both are checked before each minute's rows: one missing = DM and exit 1, and the container restarts with its mounts."""
import sys,time,subprocess,datetime as dt,json,urllib.request,collections
from zoneinfo import ZoneInfo
SPEC=sys.argv[1];ET=ZoneInfo('America/New_York');run={};fails=collections.Counter();told={};tail={}
ATC='http://192.168.1.168:3030/messages';TO=sys.argv[2] if len(sys.argv)>2 else 'massive'
REPO='/mnt/nas/data/code/forks/mcp_polygon';NEED=(REPO+'/data/refdata',REPO+'/.cache')
def lost(mounts='/proc/mounts'):
    """The NEED paths that are not server6 (192.168.1.236) mounts now."""
    have={l.split()[1] for l in open(mounts) if l.startswith('192.168.1.236:')}
    return [p for p in NEED if p not in have]
def hit(f,v,lo,hi):
    for part in f.split(','):
        step=1
        if '/' in part:part,s=part.split('/');step=int(s)
        if part=='*':a,b=lo,hi
        elif '-' in part:a,b=map(int,part.split('-'))
        else:a=b=int(part)
        if a<=v<=b and (v-a)%step==0:return True
    return False
def match(s,t):
    m,h,dom,mon,dow=s.split()
    return hit(m,t.minute,0,59) and hit(h,t.hour,0,23) and hit(dom,t.day,1,31) and hit(mon,t.month,1,12) and hit(dow,t.isoweekday()%7,0,6)
def dm(text):
    try:urllib.request.urlopen(urllib.request.Request(ATC,json.dumps({'to':[TO],'from':'massive-loop','subject':'massive-loop job failed','content':text}).encode(),{'Content-Type':'application/json'}),timeout=20)
    except Exception as e:print('dm failed',e,flush=True)
def reap(sched):
    for n,p in list(run.items()):
        rc=p.poll()
        if rc is None or n in tail and tail[n] is None:continue
        try:out=open('/tmp/loop-%s.log'%n,errors='replace').read().splitlines()
        except OSError:out=[]
        if rc==0:fails[n]=0;told.pop(n,None)
        else:
            fails[n]+=1;need=1 if sched.get(n,'*').split()[0].isdigit() else 3
            if fails[n]>=need and time.time()-told.get(n,0)>86400:
                told[n]=time.time();dm('massive-loop row %s exited %d (%d consecutive). Last output:\n%s'%(n,rc,fails[n],'\n'.join(out[-8:])[-1500:]))
        tail[n]=None
while True:
    if (gone:=lost()):
        print('MOUNT LOST',gone,flush=True);dm('MOUNT LOST in the loop pod: %s. Exiting so the container restarts. Compare the NAS and server6 copies of files written in the last minutes.'%', '.join(gone));sys.exit(1)
    now=dt.datetime.now(ET).replace(second=0,microsecond=0)
    try:rows=[l.rstrip('\n').split('\t') for l in open(SPEC).readlines()[1:]]
    except OSError as e:print('spec unreadable',e,flush=True);rows=[]
    sched={r[0]:r[1] for r in rows if len(r)>=6}
    reap(sched)
    for r in rows:
        if len(r)<6 or r[2]!='loop':continue
        n,s,c=r[0],r[1],r[5]
        if match(s,now) and (n not in run or run[n].poll() is not None):
            run[n]=subprocess.Popen(['/bin/bash','-c','set -o pipefail; ( set -E -o pipefail; r=0; trap \'r=$?\' ERR; cd /tmp && %s; exit $r ) 2>&1 | tee /tmp/loop-%s.log'%(c,n)]);tail[n]=''
    time.sleep(max(1,60-dt.datetime.now(ET).second))

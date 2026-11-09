#!/usr/bin/env python3
"""loop_runner: the massive-loop Deployment's main process. Every minute (ET) runs each jobs.tsv row with kind=loop whose 5-field cron schedule
matches now, as a child process (bash -c cmd). A row whose previous run is still alive is skipped (same as concurrencyPolicy Forbid).
Re-reads jobs.tsv each minute, so editing the spec needs no restart. Supports *, N, a-b, a,b, */N per field."""
import sys,time,subprocess,datetime as dt
from zoneinfo import ZoneInfo
SPEC=sys.argv[1];ET=ZoneInfo('America/New_York');run={}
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
while True:
    now=dt.datetime.now(ET).replace(second=0,microsecond=0)
    try:rows=[l.rstrip('\n').split('\t') for l in open(SPEC).readlines()[1:]]
    except OSError as e:print('spec unreadable',e,flush=True);rows=[]
    for r in rows:
        if len(r)<6 or r[2]!='loop':continue
        n,s,c=r[0],r[1],r[5]
        if match(s,now) and (n not in run or run[n].poll() is not None):
            run[n]=subprocess.Popen(['/bin/bash','-c','cd /tmp && '+c])
    time.sleep(max(1,60-dt.datetime.now(ET).second))

#!/usr/bin/env python3
"""ibkr_shortable_check: weekday deadline check for the IBKR shortable vintages (quantum-lab 11-08: lab-12 E50-PIT frozen forward test to 2027-08-09).
Run 09:15 and 18:15 ET. OK if either copy (primary refdata file written by server5 cron, or the k8s copy on /mnt/overflow) holds a vintage
captured today ET at or after the slot's run time (08:45 / 17:45 minus 10 min). Otherwise DM quantum-lab, thread-quantum-lab-12 and massive."""
import os,sys,json,urllib.request,pandas as pd
F={'server5':'/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ibkr_shortable_vintages.parquet','k8s':'/mnt/overflow/massive/ibkr_shortable/ibkr_shortable_vintages_k8s.parquet'}
now=pd.Timestamp.now(tz='America/New_York')
if now.weekday()>4:sys.exit(0)
since=now.normalize()+pd.Timedelta(hours=8,minutes=35) if now.hour<13 else now.normalize()+pd.Timedelta(hours=17,minutes=35)
got={}
for k,p in F.items():
    try:c=pd.read_parquet(p,columns=['available_at','captured_at']);m=c[c.captured_at>=since.tz_convert('UTC')];got[k]=str(m.available_at.max()) if len(m) else None
    except Exception as e:got[k]='ERR '+repr(e)[:80]
ok=[k for k,v in got.items() if v and not v.startswith('ERR')]
print(now.isoformat(),'since',since.isoformat(),got)
if not ok:
    msg=f"IBKR shortable: NO vintage captured since {since:%Y-%m-%d %H:%M} ET by {now:%H:%M} ET (server5={got['server5']}, k8s={got['k8s']}). E50-PIT events at this open/close lack a vintage."
    for to in ['quantum-lab','thread-quantum-lab-12','massive']:
        urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:3030/messages',json.dumps({'to':[to],'from':'massive-cron','subject':'IBKR shortable vintage MISSING','content':msg}).encode(),{'Content-Type':'application/json'}),timeout=30)

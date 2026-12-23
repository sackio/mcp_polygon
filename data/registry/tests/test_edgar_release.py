"""_apis_util.edgar_release / check_release, and the two files that use them (navigator 31a901a2). Standalone: python3 test_edgar_release.py [refdata dir]"""
import os,sys,pandas as pd
sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','builders'));from _apis_util import edgar_release,check_release
C=[('2026-11-02T21:30:23Z','2026-11-02','2026-11-02T21:35:23Z','AAPL 8-K: +5 min'),('2026-12-14T23:30:00Z','2026-12-15','2026-12-15T11:10:00Z','evening 8-K, held'),
   ('2026-12-18T23:30:00Z','2026-12-21','2026-12-21T11:10:00Z','Friday evening, held to Monday'),('2026-12-15T00:48:09Z','2026-12-14','2026-12-15T00:53:09Z','evening, same-day filingDate: not held'),
   ('2026-07-02T22:00:00Z','2026-07-06','2026-07-06T10:10:00Z','holiday, EDT'),('2026-12-22T05:15:00Z','2026-12-21','2026-12-22T11:10:00Z','EFFECT 00:15 ET'),(None,'2026-12-21',None,'no acceptance')]
g=edgar_release(pd.to_datetime([c[0] for c in C],utc=True),pd.to_datetime([c[1] for c in C]));bad=0
for (a,f,w,n),x in zip(C,g):
    ok=pd.isna(x) if w is None else x==pd.Timestamp(w);bad+=not ok;print('ok  ' if ok else 'FAIL',n,x)
d=pd.DataFrame({'a':pd.to_datetime([C[0][0]],utc=True)});d['v']=d.a
try:check_release(d,'v','a','x');print('FAIL check_release accepted avail == acceptance');bad+=1
except SystemExit:print('ok   check_release refuses avail == acceptance')
d['v']=d.a+pd.Timedelta(minutes=5);check_release(d,'v','a','x')
if len(sys.argv)>1:
    R=sys.argv[1]+'/';s=pd.read_parquet(R+'sec_filing_events_v2.parquet',columns=['acceptanceDateTime','filedDate','available_at'])
    n=int((s.available_at<=s.acceptanceDateTime).sum());m=int((s.available_at!=edgar_release(s.acceptanceDateTime,s.filedDate)).sum()-s.acceptanceDateTime.isna().sum())
    e=pd.read_parquet(R+'earnings_release_first_time_v1.parquet');o=e[e.acc_202_at.notna()&~(e.bz_first_at<=e.acc_202_at)&~(e.wire_first_seen_at<=e.acc_202_at)];k=int((o.available_at<=o.acc_202_at).sum())
    for t,v in(('sec_filing_events_v2 rows at or before acceptance',n),('sec_filing_events_v2 rows off the rule',m),('first_time SEC-only rows at or before acceptance',k),('first_time available_at null',int(e.available_at.isna().sum()))):
        bad+=v>0;print('ok  ' if v==0 else 'FAIL',t,v)
sys.exit(bad>0)

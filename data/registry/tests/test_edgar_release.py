"""_apis_util.edgar_release / check_release, and the two files that use them (navigator 31a901a2). Standalone: python3 test_edgar_release.py [refdata dir]"""
import os,sys,pandas as pd
sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','builders'));from _apis_util import edgar_release,check_release
C=[('2026-11-02T21:30:23Z','2026-11-02','2026-11-02T21:35:23Z','AAPL 8-K: +5 min'),('2026-12-14T23:30:00Z','2026-12-15','2026-12-15T11:10:00Z','evening 8-K, held'),
   ('2026-12-18T23:30:00Z','2026-12-21','2026-12-21T11:10:00Z','Friday evening, held to Monday'),('2026-12-15T00:48:09Z','2026-12-14','2026-12-15T00:53:09Z','evening, same-day filingDate: not held'),
   ('2026-07-02T22:00:00Z','2026-07-06','2026-07-06T10:10:00Z','holiday, EDT'),('2026-12-22T05:15:00Z','2026-12-21','2026-12-22T11:10:00Z','EFFECT 00:15 ET'),(None,'2026-12-21',None,'no acceptance'),
   ('2025-12-23T23:30:00Z','2025-12-29','2025-12-29T11:10:00Z','held over the 2025-12-24 and 12-26 closures'),('2025-12-23T23:30:00Z',None,'2025-12-23T23:35:00Z','no filingDate: treated as same day'),
   ('2018-12-21T23:52:00Z','2018-12-24','2018-12-26T11:10:00Z','dated by EDGAR on the closed 2018-12-24'),('2025-01-08T23:30:00Z','2025-01-10','2025-01-10T11:10:00Z','day of mourning 2025-01-09'),('2026-12-24T15:00:00Z','2026-12-24','2026-12-28T11:10:00Z','accepted on a closed day')]
g=edgar_release(pd.to_datetime([c[0] for c in C],utc=True),pd.to_datetime([c[1] for c in C]));bad=0
for (a,f,w,n),x in zip(C,g):
    ok=pd.isna(x) if w is None else x==pd.Timestamp(w);bad+=not ok;print('ok  ' if ok else 'FAIL',n,x)
# _edgar_calendar is a copy of quantum-feed's: same code once that branch is on its master
q='/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline/qfdata/asof/edgar_calendar.py';mine=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','builders','_edgar_calendar.py')).read()
if os.path.exists(q):ok=mine.endswith(open(q).read());bad+=not ok;print('ok  ' if ok else 'FAIL','_edgar_calendar equals quantum-feed edgar_calendar')
else:print('skip quantum-feed edgar_calendar not in the shared checkout yet')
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
    v=pd.read_parquet(R+'sec_filing_events_v2.parquet',columns=['accession','acceptanceDateTime']).drop_duplicates('accession').set_index('accession').acceptanceDateTime
    F={**{n:('acceptedAt','filedDate') for n in('sec_13d_filings','sec_13g_filings','sec_13d_filings_2004_2012_v1')},**{'sec_merger_filings_'+i:('acceptance','filed_date') for i in('v1','v2')},
       **{'sec_8k_item'+i:('acceptance','filed_date') for i in('101_v1','101_v2','103_v1','103_v2','103_2004_2022_v1','301_v1','301_v2','701_2010_2021_v1')},'sec_filing_events':('acceptanceDateTime','filedDate'),'sec_form4_acceptance_v1':('acceptance_datetime','filing_date')}
    for n,(a,fd) in F.items():   # navigator a3d5a408. The three superseded files hold some acceptance times 4/5 h off; there the stamp follows v2's acceptance
        d=pd.read_parquet(R+n+'.parquet',columns=['accession',a,fd,'available_at']);A=pd.to_datetime(d[a],utc=True)
        if n in('sec_filing_events','sec_8k_item103_v1','sec_8k_item301_v1'):o=d.accession.map(v);A=pd.to_datetime(o.where(o.notna()&A.notna(),A),utc=True)
        k=int((pd.to_datetime(d.available_at,utc=True)!=edgar_release(A,d[fd]))[A.notna()].sum());bad+=k>0;print('ok  ' if k==0 else 'FAIL',n,'rows off the rule',k,'of',len(d))
    # massive/m1t: an entry whose event time is the restamped column stores overnight filings of one ticker on top of each other and serves restamped ones twice
    import json;G=json.load(open(os.environ.get('REG') or os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','registry_v0.json')))['datasets']
    for e in G:
        if e['name'] in F or e['name'] in('sec_filing_events_v2','earnings_release_first_time_v1'):
            av=(e.get('stamping') or {}).get('avail_col');k=e.get('event_time_col') in (av if isinstance(av,list) else [av]);bad+=k;print('FAIL' if k else 'ok  ',e['name'],'registry event time',e.get('event_time_col'),'is not the release time')
    d=pd.read_parquet(R+'earnings_release_arrivals_v1.parquet',columns=['acc_202_at','available_at']);k=int((d.available_at<=d.acc_202_at).sum());bad+=k>0;print('ok  ' if k==0 else 'FAIL','arrivals 8-K visible at or before acceptance',k)
sys.exit(bad>0)

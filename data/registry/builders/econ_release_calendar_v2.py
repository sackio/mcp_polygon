#!/usr/bin/env python3
"""econ_release_calendar_v2: CPI / PPI / NFP / GDP release dates 2003-01-01..today from FRED release/dates (release_id 10 CPI, 46 PPI,
50 Employment Situation, 53 GDP; dates with data only). Reproduces econ_release_calendar_2003_2026 exactly on every row through 2026-10-02
(checked 2026-11-14), same columns: event, release_date (ISO str), release_time_et ('08:30' convention, not in data),
gdp_estimate_heuristic (release month mod 3: 1 advance, 2 second, 0 third; GDP only), source.
Daily via refresh_misc.py (registry-daily-regen); full rebuild. FRED_API_KEY read from mind/.env, never printed. OUT env overrides."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,re,urllib.request,pandas as pd
OUT=_o.environ.get('OUT','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/econ_release_calendar_v2.parquet')
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
SRC='FRED release dates (realtime), time = BLS/BEA schedule convention (not in data)'
R=[]
for ev,rid in (('CPI',10),('PPI',46),('NFP',50),('GDP',53)):
    u=f'https://api.stlouisfed.org/fred/release/dates?release_id={rid}&file_type=json&limit=10000&include_release_dates_with_no_data=false&realtime_start=2003-01-01&api_key={fk}'
    d=sorted({x['date'] for x in json.load(urllib.request.urlopen(u,timeout=60))['release_dates'] if x['date']>='2003-01-01'})
    assert len(d)>250,(ev,len(d))
    for x in d: R.append(dict(event=ev,release_date=x,release_time_et='08:30',gdp_estimate_heuristic={1:'advance',2:'second',0:'third'}[int(x[5:7])%3] if ev=='GDP' else None,source=SRC))
# SCHEDULED future releases (thread-quantum-data-4 a7250df2 12-22: no 2027 rows, so from 12-23 a reader had no next release).
# FRED release/dates with data only stops at the last release; the published schedule beyond it comes from BLS's per-release
# schedule pages (CPI/PPI/NFP; 2027 published, measured 12-22) and FRED's own next date for GDP (BEA had no 2027 schedule 12-22).
# Rows after the last FRED date carry source SCHED_* and are SCHEDULED, not released: a move shows only after the next rebuild.
SCHED_BLS='BLS published release schedule (scheduled, not yet released), time from BLS'
SCHED_FRED='FRED release/dates scheduled date (not yet released), time = convention'
last={ev:max(r['release_date'] for r in R if r['event']==ev) for ev in ('CPI','PPI','NFP','GDP')}
def add(ev,x,t,src):
    if x>last[ev] and not any(r['event']==ev and r['release_date']==x for r in R):
        R.append(dict(event=ev,release_date=x,release_time_et=t,gdp_estimate_heuristic={1:'advance',2:'second',0:'third'}[int(x[5:7])%3] if ev=='GDP' else None,source=src))
import html as _h
for ev,page in (('CPI','cpi'),('PPI','ppi'),('NFP','empsit')):
    try:
        t=urllib.request.urlopen(urllib.request.Request(f'https://www.bls.gov/schedule/news_release/{page}.htm',headers={'User-Agent':'Ben Sack ben@sack.io'}),timeout=60).read().decode('utf-8','replace')
        n=0
        for row in re.findall(r'<tr[^>]*>(.*?)</tr>',t,re.S):
            c=[_h.unescape(re.sub('<[^>]+>','',x)).strip() for x in re.findall(r'<t[dh][^>]*>(.*?)</t[dh]>',row,re.S)]
            m=re.fullmatch(r'([A-Z][a-z]{2})\.? (\d{1,2}), (\d{4})',c[1]) if len(c)>=3 else None
            if not m:continue
            d=pd.Timestamp(f'{m.group(1)} {m.group(2)} {m.group(3)}').strftime('%Y-%m-%d');tm=pd.Timestamp(c[2]).strftime('%H:%M')
            add(ev,d,tm,SCHED_BLS);n+=1
        assert n>=6,(ev,n)   # a page whose layout changed must not silently drop the schedule
    except Exception as x:print('BLS schedule',ev,'failed:',type(x).__name__,x)   # FRED rows still written
u=f'https://api.stlouisfed.org/fred/release/dates?release_id=53&file_type=json&limit=1000&include_release_dates_with_no_data=true&realtime_start={last["GDP"]}&realtime_end=9999-12-31&api_key={fk}'
for x in json.load(urllib.request.urlopen(u,timeout=60))['release_dates']:add('GDP',x['date'],'08:30',SCHED_FRED)
o=pd.DataFrame(R).sort_values(['event','release_date'],kind='stable').reset_index(drop=True)
o.to_parquet(OUT,index=False)
print('econ_release_calendar_v2',len(o),o.groupby('event').release_date.max().to_dict())

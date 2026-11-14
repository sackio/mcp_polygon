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
o=pd.DataFrame(R)
o.to_parquet(OUT,index=False)
print('econ_release_calendar_v2',len(o),o.groupby('event').release_date.max().to_dict())

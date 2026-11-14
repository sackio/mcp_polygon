#!/usr/bin/env python3
"""alfred_cpi_ppi_first_print + alfred_cpi_ppi_vintages: first print (as first published) of CPIAUCSL, CPILFESL, PPIFES, PPIFIS per
reference month, and every raw ALFRED vintage row. first_release_date = realtime_start of the first vintage containing the month
(date only; BLS releases 08:30 ET). Columns/dtypes match the 2026-10-09 one-off (all date fields ISO strings).
Daily via refresh_misc.py (registry-daily-regen); full rebuild. FRED_API_KEY read from mind/.env, never printed.
Out: refdata/alfred_cpi_ppi_first_print.parquet, refdata/alfred_cpi_ppi_vintages.parquet. OUT_DIR env overrides (testing)."""
import sys as _s,os as _o;_s.path.insert(0,_o.path.dirname(_o.path.abspath(__file__)));import _atomic  # atomic .parquet writes
import json,re,urllib.request,pandas as pd
D=_o.environ.get('OUT_DIR','/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
fk=re.search(r'^FRED_API_KEY=(.*)$',open('/mnt/nas/data/code/mind/.env').read(),re.M).group(1).strip().strip('"\'')
V=[]
for s in('CPIAUCSL','CPILFESL','PPIFES','PPIFIS'):
    u=f'https://api.stlouisfed.org/fred/series/observations?series_id={s}&file_type=json&realtime_start=1900-01-01&realtime_end=9999-12-31&limit=100000&api_key={fk}'
    v=pd.DataFrame(json.load(urllib.request.urlopen(u,timeout=180))['observations']);v['value']=pd.to_numeric(v.value.replace('.',None));v['series']=s  # '.' (ALFRED missing) kept as NaN, as the 10-09 file did
    V.append(v[['date','realtime_start','realtime_end','value','series']])
v=pd.concat(V,ignore_index=True).sort_values(['series','date','realtime_start']).reset_index(drop=True)
assert len(v)>7000,len(v)
fp=v.groupby(['series','date'],as_index=False).first()  # first non-null per column, as 10-09: Oct-2025 CPI (shutdown, never published) keeps its NaN row
o=fp.rename(columns={'realtime_start':'first_release_date','value':'first_print'})[['series','date','first_release_date','first_print']]
o.to_parquet(D+'alfred_cpi_ppi_first_print.parquet',index=False)
v[['date','realtime_start','realtime_end','value','series']].to_parquet(D+'alfred_cpi_ppi_vintages.parquet',index=False)
for s,g in o.groupby('series'):print(s,len(g),g.date.min(),g.date.max(),'last release',g.first_release_date.max())

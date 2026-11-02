"""US State Dept travel advisories via apis us-travel-advisories (all ~223 countries, no summary) -> refdata/us_travel_advisories_vintages.parquet. ACCRUAL ONLY: append-only vintages (hash h; a change in level/levelText/riskIndicators/published/updated appends a row), captured_at = our PIT stamp.
`updated`/`published` are State's own dates and can be backfilled: they are NOT availability. available_at = captured_at (the earliest we can know the state); first run (backfill=True) carries advisories published earlier, flagged.
Usage: us_travel_advisories.py [backfill]  (run daily)"""
import sys,pandas as pd,_apis_util as u
P='/mnt/nas/data/code/forks/mcp_polygon/data/refdata/us_travel_advisories_vintages.parquet'
import os
r=u.call('us-travel-advisories',{'includeSummary':False,'maxItems':500})
if r is None or r.get('truncated') or not r['items']:print('FAIL');raise SystemExit(1)
d=pd.DataFrame(r['items']).drop(columns=['title'],errors='ignore')
d['riskIndicators']=d.riskIndicators.map(lambda v:'|'.join(v) if isinstance(v,list) else v)
d=d.rename(columns={'fipsCode':'fips','levelText':'level_text','riskIndicators':'risk_indicators','someAreasHigherRisk':'some_areas_higher_risk'})
first=not os.path.exists(P)
d['available_at']=pd.Timestamp.now(tz='UTC')
print('rows',len(d),'levels',d.level.value_counts().sort_index().to_dict(),'merged',u.merge(P,d,first))

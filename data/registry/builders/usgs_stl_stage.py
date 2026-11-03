"""usgs_mississippi_stl_stage_daily_v1 (thread-tradedesk-13, commodities low-water test): USGS site 07010000, Mississippi River at
St. Louis, MO - gage height (ft, parameter 00065) daily value with statistic 30800 = the reading observed at 08:00 local (Central),
2004-01-01..now, from waterservices.usgs.gov dv (no key). qualifier: A = approved, P = provisional, e = estimated, R = revised.
available_at INFERRED = date 09:00 America/Chicago (08:00 reading; USGS real-time posts within ~1 h). Full rebuild each run. Run daily."""
import os, sys, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401
O = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata', 'usgs_mississippi_stl_stage_daily_v1.parquet')
r = requests.get('https://waterservices.usgs.gov/nwis/dv/', params={'format': 'json', 'sites': '07010000', 'parameterCd': '00065',
                 'statCd': '30800', 'startDT': '2004-01-01'}, headers={'User-Agent': 'ben@sack.io research'}, timeout=120)
r.raise_for_status()
v = r.json()['value']['timeSeries'][0]['values'][0]['value']
d = pd.DataFrame({'date': pd.to_datetime([x['dateTime'][:10] for x in v]), 'stage_ft': pd.to_numeric([x['value'] for x in v], errors='coerce'),
                  'qualifier': [','.join(x['qualifiers']) for x in v]})
d = d[d.stage_ft > -999]  # USGS no-data sentinel is -999999
d['available_at'] = (d.date + pd.Timedelta(hours=9)).dt.tz_localize('America/Chicago', nonexistent='shift_forward', ambiguous='NaT').dt.tz_convert('UTC')
d = d.sort_values('date').reset_index(drop=True)
d.to_parquet(O, index=False)
print('stl_stage', len(d), d.date.min().date(), d.date.max().date(), 'min', d.stage_ft.min(), 'provisional', (d.qualifier.str.contains('P')).sum())

"""usda_barge_rates_weekly_v1 (thread-tradedesk-13, commodities Mississippi low-water test): USDA AMS Grain Transportation Report
weekly downbound grain barge rates, % of the 1976 benchmark tariff, 7 locations (Twin Cities, Mid-Mississippi, Lower Illinois,
St. Louis, Cincinnati, Lower Ohio, Cairo-Memphis), 2004-01..now, from agtransport.usda.gov Socrata dataset deqi-uken (no key).
date = the Tuesday the rate week is stamped with. available_at INFERRED = date + 2 days (Thursday, the GTR release day) 16:00
America/New_York: the dataset showed rowsUpdatedAt Thu 2026-10-29 ~12:12 for the 10-27 row; holiday weeks release a day late.
Full rebuild each run (~8k rows). Run daily (refresh_misc)."""
import os, sys, requests, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import _atomic  # noqa: F401
O = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata', 'usda_barge_rates_weekly_v1.parquet')
r = requests.get('https://agtransport.usda.gov/resource/deqi-uken.json', params={'$limit': 50000, '$order': 'date,location'},
                 headers={'User-Agent': 'ben@sack.io research'}, timeout=120)
r.raise_for_status()
d = pd.DataFrame(r.json())
d['date'] = pd.to_datetime(d.date).dt.normalize(); d['rate'] = pd.to_numeric(d.rate, errors='coerce')
d = d[['date', 'location', 'rate']].dropna(subset=['rate']).drop_duplicates(['date', 'location'], keep='last')
d['available_at'] = (d.date + pd.Timedelta(days=2, hours=16)).dt.tz_localize('America/New_York').dt.tz_convert('UTC')
d = d.sort_values(['date', 'location']).reset_index(drop=True)
d.to_parquet(O, index=False)
print('barge', len(d), d.date.min().date(), d.date.max().date(), d.location.nunique())

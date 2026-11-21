"""Append the apis google-trends-pit recorder to refdata/google_trends_pit.parquet, exploded to one row per
(ticker, term, runDate, date). Each run is that day's trailing 3-month daily US series (Trends rescales 0-100 within
every pull, so values are comparable only within one runDate; never splice runs). available_at = the run's
availableAt (MEASURED); the latest point of a run is often isPartial. Coverage is partial (rate-limited upstream).
Key: key + runDate + date. Daily cron.
"""
import os, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/google_trends_pit.parquet'
# 11-21: pull only run dates from the last one held (re-read it: partial days); the full history (350 MB jsonl) blew the 600 s timeout 11-19, 11-20
_since = str(pd.read_parquet(OUT, columns=['run_date']).run_date.max())[:10] if os.path.exists(OUT) else ''
j = u.call('google-trends-pit', {'maxItems': 1000000, **({'runDateFrom': _since} if _since else {})})
if not j:
    raise SystemExit('gateway call failed')
rows = []
for it in j['items']:
    for p in it.get('series') or []:
        v = (p.get('values') or {}).get(it['query'])
        rows.append({'key': it['key'], 'ticker': it.get('ticker'), 'term': it.get('term'), 'article': it.get('article'),
                     'importance': it.get('importance'), 'query': it['query'], 'query_type': it.get('queryType'),
                     'geo': it.get('geo'), 'timeframe': it.get('timeframe'), 'run_date': it['runDate'],
                     'date': pd.to_datetime(p['timestamp'], unit='s').date(), 'value': v,
                     'is_partial': bool(p.get('isPartial')), 'available_at': it['availableAt']})
d = pd.DataFrame(rows)
if d.empty:
    raise SystemExit(0)
d['available_at'] = pd.to_datetime(d.available_at, utc=True)
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
d = d.drop_duplicates(['key', 'run_date', 'date'], keep='first').sort_values(['available_at', 'key', 'date']).reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('google_trends_pit', j['count'], 'runs truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d),
      'terms', d.key.nunique(), 'run_dates', d.run_date.nunique(), flush=True)

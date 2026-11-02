"""Append the apis app-store-chart-ranks recorder (Apple US top-100 free/paid/grossing, overall + 24 genres, every 3h
from 2026-10-26 18:49Z) to refdata/app_store_chart_ranks.parquet. available_at = availableAt (feed update time as seen
by apis). Forward-only. ticker is apis's developer->issuer match (null for most apps).
Key: availableAt + chart + genre + rank. Cron every 3h so a gateway buffer roll cannot drop a snapshot.
"""
import os, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/app_store_chart_ranks.parquet'
j = u.call('app-store-chart-ranks', {'maxItems': 1000000})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
if d.empty:
    raise SystemExit(0)
d['availableAt'] = pd.to_datetime(d.availableAt, utc=True)
d['feedUpdated'] = pd.to_datetime(d.feedUpdated, utc=True, errors='coerce')
d['available_at'] = d.availableAt
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
d = d.drop_duplicates(['availableAt', 'chart', 'genre', 'rank'], keep='first').sort_values(['available_at', 'chart', 'genre', 'rank']).reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('app_store_chart_ranks', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d),
      'snapshots', d.availableAt.nunique(), flush=True)

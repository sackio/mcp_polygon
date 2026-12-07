"""Append the apis app-store-chart-ranks recorder (Apple US top-100 free/paid/grossing, overall + 24 genres, every 3h
from 2026-10-26 18:49Z) to refdata/app_store_chart_ranks.parquet. available_at = availableAt (feed update time as seen
by apis). Forward-only. ticker is apis's developer->issuer match (null for most apps).
Key: availableAt + chart + genre + rank. Cron every 3h.
PAGING (12-07): the recorder returns rows OLDEST-first, capped per call, so a single maxItems call re-read the same first
200k rows (10-26..10-29) on every run from 10-29 to 12-07 and added nothing. Now: dateFrom = max(availableAt) we hold
(inclusive; the boundary snapshot is re-sent and deduped), maxItems 50000 per page (apis: each page is built in gateway
memory), advance dateFrom to the last availableAt received, repeat until truncated is false. Fails if a truncated page
does not advance (no silent stall).
"""
import os, pandas as pd, _apis_util as u

OUT = os.environ.get('OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/app_store_chart_ranks.parquet')
PAGE = 50000
KEY = ['availableAt', 'chart', 'genre', 'rank']
def flush(parts, cur):
    d = pd.concat(parts, ignore_index=True)
    d['feedUpdated'] = pd.to_datetime(d.feedUpdated, utc=True, errors='coerce')
    d['available_at'] = d.availableAt
    d['captured_at'] = pd.Timestamp.now(tz='UTC')
    if cur is not None:
        d = pd.concat([cur, d], ignore_index=True)
    d = d.drop_duplicates(KEY, keep='first').sort_values(['available_at', 'chart', 'genre', 'rank']).reset_index(drop=True)
    d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)   # written every FLUSH pages: memory stays bounded on a backfill
    return d
FLUSH = 4
cur = pd.read_parquet(OUT) if os.path.exists(OUT) else None
n0 = 0 if cur is None else len(cur)
since = None if cur is None else pd.to_datetime(cur.availableAt, utc=True).max()
parts, pages = [], 0
while True:
    body = {'maxItems': PAGE}
    if since is not None:
        body['dateFrom'] = since.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
    j = u.call('app-store-chart-ranks', body)
    if not j:
        raise SystemExit('gateway call failed')
    pages += 1
    p = pd.DataFrame(j.pop('items')); trunc = j.get('truncated'); del j
    if p.empty:
        break
    p['availableAt'] = pd.to_datetime(p.availableAt, utc=True)
    nxt = p.availableAt.max(); parts.append(p)
    if len(parts) >= FLUSH:
        cur = flush(parts, cur); parts = []
    if not trunc:
        break
    if since is not None and nxt <= since:
        raise SystemExit(f'paging stalled at {since}: a full page holds one availableAt; raise PAGE or page by offset')
    since = nxt
if parts:
    cur = flush(parts, cur)
if cur is None:
    print('app_store_chart_ranks no rows', flush=True); raise SystemExit(0)
d = cur
print('app_store_chart_ranks pages', pages, 'new', len(d) - n0, 'total', len(d), 'snapshots', d.availableAt.nunique(),
      'max', d.availableAt.max(), flush=True)

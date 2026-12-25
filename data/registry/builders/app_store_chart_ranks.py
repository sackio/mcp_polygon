"""Append the apis app-store-chart-ranks recorder (Apple US top-100 free/paid/grossing, overall + 24 genres, every 3h
from 2026-10-26 18:49Z) to refdata/app_store_chart_ranks.parquet. available_at = availableAt (feed update time as seen
by apis). Forward-only. ticker is apis's developer->issuer match (null for most apps).
Key: availableAt + chart + genre + rank. Cron every 3h.
PAGING (12-07): the recorder returns rows OLDEST-first, capped per call, so a single maxItems call re-read the same first
200k rows (10-26..10-29) on every run from 10-29 to 12-07 and added nothing. Now: dateFrom = max(availableAt) we hold
(inclusive; the boundary snapshot is re-sent and deduped), maxItems 50000 per page (apis: each page is built in gateway
memory), advance dateFrom to the last availableAt received, repeat until truncated is false. Fails if a truncated page
does not advance (no silent stall).
MEMORY (12-24, OOM at 3Gi): the stored history is never loaded into pandas. The file is sorted by availableAt and new rows are never older
than the newest one held, so row groups before it are copied through one at a time and only that newest snapshot is merged with new rows.
"""
import os, pandas as pd, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq, _apis_util as u

OUT = os.environ.get('OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/app_store_chart_ranks.parquet')
PAGE = 50000
KEY = ['availableAt', 'chart', 'genre', 'rank']
ORDER = ['available_at', 'chart', 'genre', 'rank']
GROUP = 1048576
def flush(parts):
    """Merge parts into OUT; returns the total row count."""
    d = pd.concat(parts, ignore_index=True)
    d['feedUpdated'] = pd.to_datetime(d.feedUpdated, utc=True, errors='coerce')
    d['available_at'] = d.availableAt
    d['captured_at'] = pd.Timestamp.now(tz='UTC')
    tidy = lambda x: x.drop_duplicates(KEY, keep='first').sort_values(ORDER).reset_index(drop=True)
    if not os.path.exists(OUT):
        d = tidy(d); d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT); return len(d)
    f = pq.ParquetFile(OUT); sch = f.schema_arrow; lo = pa.scalar(d.availableAt.min(), sch.field('availableAt').type)
    extra = set(d.columns) - set(sch.names)
    if extra: raise SystemExit(f'recorder sent new columns {sorted(extra)}: add them to the file first')
    n = 0; last = None; held = None
    with pq.ParquetWriter(OUT + '.part', sch) as w:
        for i in range(f.num_row_groups):
            t = f.read_row_group(i); mm = pc.min_max(t['availableAt'])
            if last is not None and mm['min'].value < last: raise SystemExit('stored file is not sorted by availableAt; nothing written')
            last = mm['max'].value; n += t.num_rows
            if held is not None: t = pa.concat_tables([held, t]); held = None
            if i < f.num_row_groups - 1 and mm['max'].value < lo.value: w.write_table(t, row_group_size=GROUP)
            else: held = t
        old = pc.less(held['availableAt'], lo); head = held.filter(old); tail = held.filter(pc.invert(old)).to_pandas(); del held
        n -= len(tail)
        d = tidy(pd.concat([tail, d.reindex(columns=sch.names)], ignore_index=True)) if len(tail) else tidy(d.reindex(columns=sch.names))
        w.write_table(pa.concat_tables([head, pa.Table.from_pandas(d, schema=sch, preserve_index=False)]), row_group_size=GROUP)
    if pq.ParquetFile(OUT + '.part').metadata.num_rows != n + len(d): raise SystemExit('row count check failed; nothing replaced')
    os.replace(OUT + '.part', OUT)   # written every FLUSH pages: memory stays bounded on a backfill
    return n + len(d)
FLUSH = 4
n0 = 0; since = None
if os.path.exists(OUT):
    f0 = pq.ParquetFile(OUT); n0 = f0.metadata.num_rows
    since = max(pd.Timestamp(f0.metadata.row_group(i).column(f0.schema_arrow.names.index('availableAt')).statistics.max) for i in range(f0.num_row_groups))
    since = since.tz_localize('UTC') if since.tzinfo is None else since.tz_convert('UTC')
total = n0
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
        total = flush(parts); parts = []
    if not trunc:
        break
    if since is not None and nxt <= since:
        raise SystemExit(f'paging stalled at {since}: a full page holds one availableAt; raise PAGE or page by offset')
    since = nxt
if parts:
    total = flush(parts)
if not total:
    print('app_store_chart_ranks no rows', flush=True); raise SystemExit(0)
v = pq.read_table(OUT, columns=['availableAt'])['availableAt']
print('app_store_chart_ranks pages', pages, 'new', total - n0, 'total', total, 'snapshots', pc.count_distinct(v).as_py(),
      'max', pd.Timestamp(pc.max(v).as_py()), flush=True)

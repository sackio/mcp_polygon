"""Append the apis google-trends-pit recorder to refdata/google_trends_pit.parquet, exploded to one row per
(ticker, term, runDate, date). Each run is that day's trailing 3-month daily US series (Trends rescales 0-100 within
every pull, so values are comparable only within one runDate; never splice runs). available_at = the run's
availableAt (MEASURED); the latest point of a run is often isPartial. Coverage is partial (rate-limited upstream).
Key: key + runDate + date. Daily cron.
"""
import os, pandas as pd, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq, _apis_util as u

OUT = os.environ.get('GT_OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/google_trends_pit.parquet')
# 11-21: pull only run dates from the last one held (re-read it: partial days); the full history (350 MB jsonl) blew the 600 s timeout 11-19, 11-20
_since = str(pc.max(pq.read_table(OUT, columns=['run_date'])['run_date']))[:10] if os.path.exists(OUT) else ''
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
# 12-16: the whole file in pandas (6.2M rows, ~4 GB of object strings) plus the concat OOM-killed the 5Gi pod.
# Rows with run_date < _since are final and stay in Arrow; only the re-pulled tail goes through pandas.
n0 = 0; keep = None
if os.path.exists(OUT):
    old = pq.read_table(OUT); n0 = old.num_rows
    late = pc.greater_equal(old['run_date'], pa.scalar(_since))
    keep = old.filter(pc.invert(late)); d = pd.concat([old.filter(late).to_pandas(), d], ignore_index=True); del old
d = d.drop_duplicates(['key', 'run_date', 'date'], keep='first').sort_values(['available_at', 'key', 'date']).reset_index(drop=True)
new = pa.Table.from_pandas(d, schema=keep.schema if keep is not None else None, preserve_index=False)
out = pa.concat_tables([keep, new]) if keep is not None else new
pq.write_table(out, OUT + '.part'); os.replace(OUT + '.part', OUT)
n = out.num_rows; nk = pc.count_distinct(out['key']).as_py(); nr = pc.count_distinct(out['run_date']).as_py()
print('google_trends_pit', j['count'], 'runs truncated', j['truncated'], 'new', n - n0, 'total', n,
      'terms', nk, 'run_dates', nr, flush=True)

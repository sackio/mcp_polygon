"""apis cme-futures-settlements (CME Group daily settlements, forward-recorded from 2026-10-19) -> refdata/cme_futures_settlements.parquet.
Full slug buffer each run, upsert. available_at = availableAt (when apis captured the report; the first rows were captured
2026-10-26 for trade dates back to 10-19, so early rows have available_at days after tradeDate). reportType Preliminary vs
Final: both kept (key root+contract+tradeDate+reportType); use Final, or Preliminary only if its available_at is before your as-of.
"""
import os, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/cme_futures_settlements.parquet'
j = u.call('cme-futures-settlements', {'maxItems': 1000000})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
d['available_at'] = pd.to_datetime(d.availableAt, utc=True)
d['tradeDate'] = pd.to_datetime(d.tradeDate).dt.date
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
d = d.sort_values('available_at').drop_duplicates(['root', 'contract', 'tradeDate', 'reportType'], keep='first').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('cme_futures_settlements', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d), 'roots', d.root.nunique(),
      d.tradeDate.min(), d.tradeDate.max(), flush=True)

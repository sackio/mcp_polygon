"""apis sp-index-membership dataset=announcements (S&P DJI press releases from the PR Newswire newsroom, 2012-07+)
-> refdata/sp_dji_index_announcements.parquet, one row per index change (plus non-change releases with index/action null).
available_at = announcedAt (PR Newswire release time, UTC). Full pull + upsert; key url+index+action+company.
"""
import os, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sp_dji_index_announcements.parquet'
j = u.call('sp-index-membership', {'dataset': 'announcements', 'maxItems': 100000, 'oldestFirst': True})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
d = d[~d['index'].eq('Index Name') & ~d.action.eq('Action')]  # table header rows parsed as data
d['announcedAt'] = pd.to_datetime(d.announcedAt, utc=True)
d['effectiveDate'] = pd.to_datetime(d.effectiveDate, errors='coerce').dt.date
d['available_at'] = d.announcedAt
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
k = ['url', 'index', 'action', 'company']
d['captured_at'] = d.groupby(k, dropna=False).captured_at.transform('min')
d = d.drop_duplicates(k, keep='last').sort_values('available_at').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('sp_dji_index_announcements', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d),
      d.announcedAt.min(), d.announcedAt.max(), flush=True)

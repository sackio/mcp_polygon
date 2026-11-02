"""Append the apis federal-new-cases feed (PACER RSS new-case first entries, recording from 2026-10-26 18:09Z) to
refdata/federal_new_cases.parquet. available_at = the feed's availableAt (when apis first saw the case). Forward-only.
Dedup key: court + caseNumber (first sighting kept). Run by cron every 30 min; a missed run only loses rows if the
gateway's buffer rolls past them, so the job logs count/truncated each run.
"""
import os, json, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/federal_new_cases.parquet'
j = u.call('federal-new-cases', {'maxItems': 100000})
if not j:
    raise SystemExit('gateway call failed')
d = pd.DataFrame(j['items'])
if d.empty:
    raise SystemExit(0)
for c in ['parties', 'tickers', 'matchedIssuers']:
    d[c] = d[c].map(lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)
for c in ['courtPublishedAt', 'availableAt']:
    d[c] = pd.to_datetime(d[c], utc=True)
d['available_at'] = d.availableAt
d['captured_at'] = pd.Timestamp.now(tz='UTC')
n0 = 0
if os.path.exists(OUT):
    old = pd.read_parquet(OUT); n0 = len(old)
    d = pd.concat([old, d], ignore_index=True)
d = d.sort_values('available_at').drop_duplicates(['court', 'caseNumber'], keep='first').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('federal_new_cases', j['count'], 'truncated', j['truncated'], 'new', len(d) - n0, 'total', len(d), flush=True)

"""Append the apis federal-new-cases feed (PACER RSS new-case first entries, recording from 2026-10-26 18:09Z) to
refdata/federal_new_cases.parquet. available_at = the feed's availableAt (when apis first saw the case). Forward-only.
Dedup key: court + caseNumber (first sighting kept). Run by cron every 30 min; a missed run loses nothing:
the feed keeps every case since 2026-10-26 and each run asks from two days before the newest row held.
"""
import os, json, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/federal_new_cases.parquet'
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
n0 = 0 if old is None else len(old)
# The feed answers oldest first, so an unbounded request stops at maxItems and never reaches new cases (12-10 to 12-30 2026:
# "new 0" every run). Ask from two days before the newest row held, page by offset, and fail if the end was not reached.
since = '' if old is None else (old.available_at.max() - pd.Timedelta('2D')).strftime('%Y-%m-%dT%H:%M:%SZ')
rows, page = [], 20000
for i in range(50):
    j = u.call('federal-new-cases', {'sinceTs': since, 'maxItems': page, 'offset': i * page})
    if not j:
        raise SystemExit('gateway call failed')
    rows += j['items']
    if len(j['items']) < page:
        break
else:
    raise SystemExit('feed not read to its end: %d rows since %s' % (len(rows), since))
d = pd.DataFrame(rows)
if d.empty:
    raise SystemExit(0)
for c in ['parties', 'tickers', 'matchedIssuers']:
    d[c] = d[c].map(lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)
for c in ['courtPublishedAt', 'availableAt']:
    d[c] = pd.to_datetime(d[c], utc=True)
d['available_at'] = d.availableAt
d['captured_at'] = pd.Timestamp.now(tz='UTC')
if old is not None:
    d = pd.concat([old, d], ignore_index=True)
d = d.sort_values('available_at').drop_duplicates(['court', 'caseNumber'], keep='first').reset_index(drop=True)
d.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('federal_new_cases since', since, 'read', len(rows), 'new', len(d) - n0, 'total', len(d), 'newest', d.available_at.max(), flush=True)

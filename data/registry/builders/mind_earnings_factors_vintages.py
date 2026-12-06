#!/usr/bin/env python3
"""mind_earnings_factors_vintages_v1 (massive/p79, thread-tradedesk-14 intake row 926, plan:P2): append-only revision log of mind's
GET /api/feeds/earnings-factors (server5 :8117, mind/src/mind/feeds.py). Key factor_id (= the feed's after_id, earnings_factor.id).
Every distinct version of a row (factor_id + hash of ALL feed columns) is appended once; rows are never rewritten or dropped.
Why versions: the factor text is insert-once, but voided_at/void_reason are set later by hand, and accepted_at, event_date_source,
event_when_of_day, event_superseded_at (and so pre_print) are JOINED live from edgar_filing / earnings_event and move as those land.
  captured_at = when this run fetched the feed (UTC).
  landed_at   = the instant the version became READABLE in the file: stamped L before the write, the rename is held until the clock
                passes L (restamped if the write overran), and the file's mtime is set after the rename (snapshot capture_at = mtime).
  available_at = landed_at (avail_col). baseline=True marks the first capture (2026-12-06): those versions existed by then, NOT
                published then; mind's created_at is its own write clock for the insert-once factor text (feeds.py docstring).
Measured 12-06: 17,179 rows, 1.5 MB, ~180 new rows/day, full fetch 2.4 s. Usage: mind_earnings_factors_vintages.py"""
import json, os, time, urllib.request
import pandas as pd
URL = os.environ.get('MIND_FEED', 'http://192.168.1.42:8117/api/feeds/earnings-factors')
OUT = os.environ.get('OUT', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/mind_earnings_factors_vintages_v1.parquet')
OWN = ('row_hash', 'baseline', 'captured_at', 'landed_at', 'available_at')   # ours, never hashed
now = pd.Timestamp.now(tz='UTC').floor('s')
rows, a = [], 0
while True:
    d = json.load(urllib.request.urlopen(f'{URL}?after_id={a}&limit=5000', timeout=120))
    rows += d['rows']
    if not d['rows'] or len(d['rows']) < d['limit_applied']: break
    a = d['next_cursor']['after_id']
if not rows: raise SystemExit('feed returned 0 rows: refusing to write (feed down or emptied)')
f = pd.DataFrame(rows).rename(columns={'after_id': 'factor_id'})
f['source_article_ids'] = f['source_article_ids'].map(lambda v: json.dumps(v) if isinstance(v, list) else v)
for c in ('created_at', 'accepted_at', 'voided_at', 'event_superseded_at'):
    f[c] = pd.to_datetime(f[c], utc=True, errors='coerce')
f['importance'] = pd.to_numeric(f['importance'], errors='coerce')
f['pre_print'] = f['pre_print'].astype('boolean')
vc = sorted(c for c in f.columns if c not in OWN)
f['row_hash'] = pd.util.hash_pandas_object(f[vc].astype(str), index=False).astype('uint64')
if os.path.exists(OUT):
    o = pd.read_parquet(OUT); seen = set(zip(o.factor_id, o.row_hash))
    new = f[[(i, h) not in seen for i, h in zip(f.factor_id, f.row_hash)]].copy(); new['baseline'] = False
    gone = set(o.factor_id) - set(f.factor_id)
    if len(gone) > 0.5 * o.factor_id.nunique(): raise SystemExit(f'{len(gone)} factor_ids vanished from the feed: refusing to log (feed truncated?)')
else:
    o = None; new = f.copy(); new['baseline'] = True
new['captured_at'] = now
if len(new):
    while True:
        land = pd.Timestamp.now(tz='UTC').ceil('s') + pd.Timedelta(seconds=30); new['landed_at'] = land; new['available_at'] = land
        z = new if o is None else pd.concat([o, new], ignore_index=True)
        z.to_parquet(OUT + '.part', index=False)
        if pd.Timestamp.now(tz='UTC') < land: break
        print(f'write overran landed_at {land}, restamping')   # never rename a file whose stamp is already past
    time.sleep(max(0.0, (land - pd.Timestamp.now(tz='UTC')).total_seconds()) + 0.5)
    os.replace(OUT + '.part', OUT); os.utime(OUT, None)
tot = len(new) if o is None else len(o) + len(new)
print(f'earnings_factors: feed {len(f)} rows, +{len(new)} versions ({"baseline" if o is None else "new/changed"}), total {tot}')

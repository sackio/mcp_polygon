"""apis usda-crop-progress (NASS weekly Crop Progress & Condition, Quick Stats) -> refdata/usda_crop_progress.parquet.
One row per crop + state (US national is state='US') + weekEnding, 2010+, crops CORN SOYBEANS WHEAT COTTON plus SOIL
MOISTURE and PASTURE. Nested dicts flatten to columns: condition_*, progress_*, progress5YearAvg_*, moisture_*, ...
PIT: available_at = releasedAt, the SCHEDULED release (Monday 16:00 ET; Tuesday after a federal holiday), from apis.
loadTime is NASS's last load and not PIT. Values are first-seen and never overwritten, so a later NASS revision does not
leak backward; first_seen_at is our capture (2026-10-26 for all history).
Usage: usda_crop_progress.py [yearFrom] (default 2010; the cron passes the current year).
"""
import os, sys, pandas as pd, _apis_util as u

OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/usda_crop_progress.parquet'
CROPS = ['CORN', 'SOYBEANS', 'WHEAT', 'COTTON', 'SOIL MOISTURE', 'PASTURE']
NOW = pd.Timestamp.now(tz='UTC').floor('s')
y0 = int(sys.argv[1]) if len(sys.argv) > 1 else 2010
rows, fail = [], []
for c in CROPS:
    for scope in ({'allStates': True}, {}):
        for a in range(y0, NOW.year + 1, 5):
            j = u.call('usda-crop-progress', {'crops': [c], 'yearFrom': a, 'yearTo': min(a + 4, NOW.year),
                                              'maxItems': 200000, 'compareLastYear': False, **scope})
            if not j:  # 11-16: one crop's 502 no longer blocks the others; still exits 1 below so the watchdog flags it
                print(f'gateway call failed {c} {scope} {a}', flush=True); fail.append((c, a)); continue
            if j['truncated']:
                raise SystemExit(f'truncated {c} {scope} {a}')
            rows += j['items']
d = pd.json_normalize(rows, sep='_')
d['releasedAt'] = pd.to_datetime(d.releasedAt, utc=True)
d['weekEnding'] = pd.to_datetime(d.weekEnding)
d['available_at'] = d.releasedAt
d['first_seen_at'] = NOW
key = ['crop', 'state', 'weekEnding']
x = pd.concat([pd.read_parquet(OUT), d], ignore_index=True) if os.path.exists(OUT) else d
x = x.drop_duplicates(key, keep='first').sort_values(key).reset_index(drop=True)
x.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('usda_crop_progress', len(x), 'new', len(d), 'crops', x.crop.nunique(), 'states', x.state.nunique(),
      x.weekEnding.min().date(), x.weekEnding.max().date(), flush=True)
if fail:
    raise SystemExit(f'gateway failures {fail}')

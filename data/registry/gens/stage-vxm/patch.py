#!/usr/bin/env python3
"""stage-vxm: vx_futures_daily_pit_v1 stamping.asof_cadence daily -> minute, revisions immutable -> versioned (quantum-data 7b7f5445). available_at is a
time of day (17:00 ET rule, or our own capture time from trade_date 2026-12-22), and daily cadence held a row captured 08:35 ET until the next
midnight, so the 12-22 settles were not served on 12-23. is_monthly was corrected on 159 stored rows on 2026-12-23, so rows do revise. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
d = next(x for x in ds if x['name'] == 'vx_futures_daily_pit_v1')
assert d['stamping']['asof_cadence'] == 'daily' and d['revisions']['class'] == 'immutable'
d['stamping']['asof_cadence'] = 'minute'; d['revisions']['class'] = 'versioned'
d['frontier']['schedule'] = 'CronJob massive-vx-futures-daily, 08:35 and 18:35 America/New_York, Mon-Sat'
d['provenance']['producer'] += (
    ' 2026-12-23 (mcp_polygon 1788daa1): 1,931 rows recovered for contracts the refresh had missed: Feb-Jul 2027 after 2026-10-13, and Tuesday expiries '
    '(monthlies 2019-03, 2022-03, 2024-06, 2025-03, 2026-05, 2027-05, plus weeklies). Those for trade_date before 2026-12-22 take the backfill stamp, trade_date '
    '17:00 ET: Cboe published them daily, but we did not hold them then. is_monthly is derived (the expiry with the most summed open interest per '
    'contract label), not a vendor value: it was corrected that day on 159 stored rows where a weekly had stood in for a missing monthly, and it can change again. '
    'Prices, volume and open interest did not change on any stored row. The builder now refuses to write unless every unexpired monthly Cboe serves has a row '
    'for the latest trade date.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

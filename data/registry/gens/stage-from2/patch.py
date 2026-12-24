#!/usr/bin/env python3
"""stage-from2: revisions.from = 2026-12-13, the day of the first logged store build, for massive's stores that had none. Rows visible
before it were never observed by a logged build, so the door served them at + the largest later build lag (3-24 h). Same defect as
stage-econfrom. No file or schema change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
NAMES = ('vix_daily_cboe', 'vix3m_daily_cboe', 'vix9d_daily_cboe', 'fx_daily_all', 'fomc_calendar_v3_pit',
         'eia_weekly_consensus', 'iborrowdesk_daily_v1', 'sec_filing_events_v2', 'sec_insider_nonderiv',
         'crypto_perp_funding_history_v2', 'pm_kalshi_walks_v1', 'pm_polymarket_walks_v1')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n in NAMES:
    assert 'from' not in by[n]['revisions'], n
    by[n]['revisions']['from'] = '2026-12-13'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

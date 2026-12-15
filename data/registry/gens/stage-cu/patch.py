#!/usr/bin/env python3
"""stage-cu (v2, after quantum-reviewer b805cb1): crypto_usd_daily_all_pit_v1 gets pit_from 2026-11-18 (the first copy we hold: quantum-data restamp_pit_v1.py 11-18)
so the as-of store builds and serves its versions table; universe:grp:crypto_market reads it. Ben approved via #quantum-navigator
ask quantum-navigator/a0bx 12-15 16:14Z; navigator ASSIGN 16:14Z. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'crypto_usd_daily_all_pit_v1')
assert e['pit_from'] is None, e['pit_from']
e['pit_from'] = '2026-11-18'
# quantum-reviewer b805cb1 REFUSED the file form: available_utc = date+24h is the bar close, but the minute-lane day file lands
# ~10h later. From pit_from the rows come from massive's daily sha256-checked captures of the source file; visible_at =
# max(D 19:01 ET = bar close + 60 s, capture_at) (catalog avail_absent), so never before a capture that held the row.
e['storage'] = {'format': 'snapshots', 'location': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/crypto_usd_daily_all'}
e['schema'] = {k: v for k, v in e['schema'].items() if k != 'available_utc'}
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + '; from pit_from: massive daily captures of crypto_usd_daily_all (_snapshots/_captures.tsv), visible_at = max(D 19:01 ET, capture_at + 60 s)')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

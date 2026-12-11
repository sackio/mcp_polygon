#!/usr/bin/env python3
"""event:congress_trade NOTE ONLY (option D, quantum-reviewer b55afa1d; floor quantum-navigator 154b948a 12-10, plan:P20).
No alias filter and no schema change: congress_trades_v2's pit_from 2026-10-18 already cuts every backfill row, and
quantum-feed build_versions ROW_GATES (4a284d95e) refuses a store with any served row available_at < 2026-10-18Z or
backfill != False. The 40,068 pre-floor rows carry a MODELLED available_at (Senate rule can be early) and are not served."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
a = dict(al['event:congress_trade']); assert a['dataset'] == 'congress_trades_v2'
assert 'pit_from 2026-10-18' in a['note'], a['note']
a['note'] = (a['note'].split('; store pit_from')[0] + '; served rows are live captures only: available_at >= 2026-10-18T00:00Z, backfill false '
             '(store pit_from cut + build gate ROW_GATES); pre-floor backfill rows carry a MODELLED available_at and are not served '
             '(quantum-navigator 154b948a, quantum-reviewer b55afa1d)')
al['event:congress_trade'] = a
assert 'filter' not in a or 'capture_path' not in a['filter'], 'option D: no capture_path filter'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

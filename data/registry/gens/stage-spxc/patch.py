#!/usr/bin/env python3
"""stage-spxc: NEW spx_daily_cboe (S&P 500 index daily close, Cboe SPX_History.csv, 1975+). The Massive plan refuses I:SPX (403 not entitled), and a
replay that needs the index stopped on it (quantum-navigator 56ebead4). Same source, job (refresh_cboe.py) and release rule as vix_daily_cboe: day D is
visible from 00:00 ET of D+1 in the store build (as vix_daily_cboe). Massive has no bar to cross-check it with. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
import copy
v = next(x for x in ds if x['name'] == 'vix_daily_cboe'); assert not any(x['name'] == 'spx_daily_cboe' for x in ds)
d = copy.deepcopy(v); d['name'] = 'spx_daily_cboe'; d['schema'] = {'date': 'string', 'spx': 'float64'}; d['pit_from'] = '1975-01-02'
d['provenance'] = {'kind': 'fact', 'producer': 'Cboe SPX_History.csv (refresh_cboe.py), column spx = daily close, price index without dividends; close only, no open/high/low'}
d['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/spx_daily_cboe'}
ds.insert(ds.index(v), d); ds.sort(key=lambda x: x['name']) if [x['name'] for x in live['datasets'] if x is not d] == sorted(x['name'] for x in live['datasets'] if x is not d) else None
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

#!/usr/bin/env python3
"""stage-btcdom: alias asof:CRYPTO:btc_dominance col dom_excl_stables -> dom_incl_stables. Captured rows (pit_from 2026-12-10
on) carry dom_incl_stables only; dom_excl_stables is NaN on every served row (measured 12-10..12-15), so the alias served no
book. Semantics change: dominance now INCLUDES stablecoins in the total. quantum-navigator 12-17 03:39Z. Serving-only: no
entry changes. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
K = 'asof:CRYPTO:btc_dominance'; a = dict(al[K]); assert a['col'] == 'dom_excl_stables' and a['dataset'] == 'btc_dominance_daily_pit_v1', a
assert any(d['name'] == a['dataset'] and 'dom_incl_stables' in d['schema'] for d in ds)
a['col'] = 'dom_incl_stables'
a['note'] = ("BTC mcap / total mcap of Coin Metrics' covered assets INCLUDING stablecoins (captured rows carry no stablecoin mcap, "
             "so the ex-stables figure is not served); store pit_from 2026-12-10")
al[K] = a
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

#!/usr/bin/env python3
"""universe:* aliases name their weight:* alias (quantum-navigator 3936596e 12-11, plan:P20): cs_agg (qf-library GroupAggregate)
takes weight {store, col} from the universe, never from the compiler. Aliases only; no entry hash moves.
weight:mcap (mcap_daily_pit_v1) covers common stocks only, measured 12-11: 9,685 tickers, AAPL present, XLK/XLE/XLF/SPY and
X:BTCUSD absent. So: every equity-member universe -> weight:mcap; universe:grp:crypto_market and universe:grp:sector_etfs
carry NO weight (no store covers their members; the compiler gaps them as registry-missing:weight-of:<universe>).
Needs quantum-feed qf-data schema with alias `weight` (qd/alias-weight)."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert al['weight:mcap']['dataset'] == 'mcap_daily_pit_v1'
NONE = {'universe:grp:crypto_market', 'universe:grp:sector_etfs'}
for k in sorted(al):
    if k.startswith('universe:') and k not in NONE:
        al[k] = {**al[k], 'weight': 'weight:mcap'}
assert all('weight' not in al[k] for k in NONE)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print('weighted', sorted(k for k in al if al[k].get('weight')))
print(open(f'{G}/entries_to_sign.tsv').read())

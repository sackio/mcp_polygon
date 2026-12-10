#!/usr/bin/env python3
"""Carry the catalog's `conflict` and `unsafe` into each entry's `stamping` (quantum-navigator ASSIGN 12-10, plan:P20), so the gen
file alone holds a dataset's whole as-of rule and a pinned read (visible.py REGISTRY_GEN, qf-data registry::rule_from_gen) freezes
them. Before this gen, split_factors_pit_v1's conflict {ticker, ex_date} on price_divisor came only from the live catalog.
Refuses if catalog and stamping disagree afterwards. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
cat = {x['name'].rstrip('/'): x for x in json.load(open(f'{R}/catalog.json'))['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
for e in ds:
    c = cat.get(e['name'].rstrip('/')) or {}; st = e.setdefault('stamping', {})
    if c.get('conflict'):
        st['conflict'] = {k: c['conflict'][k] for k in ('key', 'field', 'order', 'note') if c['conflict'].get(k)}
    if c.get('unsafe'):
        st['unsafe'] = c['unsafe'] if isinstance(c['unsafe'], str) else 'REPLAY-UNSAFE (catalog)'
    for k in ('conflict', 'unsafe'):
        assert bool(st.get(k)) == bool(c.get(k)), (e['name'], k)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

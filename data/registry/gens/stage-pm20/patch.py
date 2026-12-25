#!/usr/bin/env python3
"""stage-pm20 (plan:P20, strategy 9500105, Ben #quantum-navigator 12-25 11:14): premarket_trades_pit_v1 gains n_trades_median_20. REGISTRY = live registry dir, QF_PIPELINE = qf-data pipeline dir.
Writes registry_v0.json and entries_to_sign.tsv beside this file: one changed entry, every other entry keeps its hash. catalog.json does not change."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'premarket_trades_pit_v1'
live = json.load(open(os.environ['REGISTRY'] + '/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == N); assert 'n_trades_median_20' not in e['schema'], 'already there'
e['schema']['n_trades_median_20'] = 'float64'; p = e['provenance']; k = 'no row = count 0. '; assert p['producer'].count(k) == 1
p['producer'] = p['producer'].replace(k, k + "n_trades_median_20 = the median of the ticker's n_trades over the 20 sessions before the row's date, a session without a row counting as 0; null on the table's first 20 days. ")
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}; Q.validate(out)
ch = [d['name'] for d in ds if old[d['name']] != Q.entry_sha256(d)]; assert ch == [N], ch
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{Q.entry_sha256(e)}\tchanged\n')
print('gen', out['generation'], len(ds)); print(open(f'{G}/entries_to_sign.tsv').read())

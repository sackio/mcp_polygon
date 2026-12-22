#!/usr/bin/env python3
"""stage-sf: split_factors_pit_v1 key ["ticker","ex_date","version"] -> ["ticker","ex_date"] (quantum-data a83a405e). With version in the
key every version is its own key, so the door's latest-per-key never lets a tombstone (deleted=true, version 1) hide version 0:
397 tombstones over 192 tickers were served as live splits (PARA ex 2026-05-08). The conflict rule already keys on [ticker, ex_date].
sec_fsds_pit keeps 'version' in its key: there it is the XBRL taxonomy version of SEC FSDS num.txt, part of the natural key.
plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('368fe9ac8a37'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'split_factors_pit_v1'); assert e['key'] == ['ticker', 'ex_date', 'version'], e['key']
e['key'] = ['ticker', 'ex_date']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

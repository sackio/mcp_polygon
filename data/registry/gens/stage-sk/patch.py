#!/usr/bin/env python3
"""stage-sk (on stage-vt b020ab0db072): split_factors_pit_v1 key [ticker, ex_date] -> [ticker, ex_date, version] (quantum-data
cd7df4ff). quantum-feed chain23 (efd444f00, master) keys a source `version` as src_version only when the registry key names it; with
[ticker, ex_date], INM 2026-11-05's version-1 tombstone deletes the live version-2 0.1 (scratch: v0 2.0, v1 0.1, v2 deleted).
stamping.conflict.key stays [ticker, ex_date]; planted_future.key already carries version. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('b020ab0db072'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'split_factors_pit_v1')
assert e['key'] == ['ticker', 'ex_date'] and 'version' in e['schema'] and 'version' in e['planted_future']['key']
e['key'] = ['ticker', 'ex_date', 'version']
assert e['stamping']['conflict']['key'] == ['ticker', 'ex_date']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

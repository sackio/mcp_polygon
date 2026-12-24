#!/usr/bin/env python3
"""stage-rnblank: ticker_renames_pit_v1 without blank tickers (quantum-reviewer b64e4ddd, massive/p1du). BASE=registry that carries stage-rnfull. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = {d['name']: d for d in ds}['ticker_renames_pit_v1']
p = e['provenance']; assert 'stage-rnfull' in p['producer'] and 'stage-rnblank' not in p['producer'], 'base must carry stage-rnfull and not this gen'
p['producer'] += (' RESTATED (gens/stage-rnblank): a vendor ticker event with an empty ticker is ignored. No link starts or ends at a blank ticker, '
  'and the tickers before and after the blank event link directly at the later one\'s date (same FIGI, e.g. RSTN->GIFT 2024-09-04).')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

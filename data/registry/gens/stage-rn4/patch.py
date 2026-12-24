#!/usr/bin/env python3
"""stage-rn4: ticker_renames_pit_v1 provenance for the four reviewed renames of patch_file.py. Base: stage-fbr. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); e = {d['name']: d for d in ds}['ticker_renames_pit_v1']
e['provenance']['producer'] += (' RESTATED (in-place correction, gens/stage-rn4): 4 more reviewed rows. HEB->AIM 2019-09-03 added (same CIK and share-class FIGI; '
  'the composite FIGIs differ, so the cik route dropped it); PIP->ALT 2017-05-05, GALE->SLS 2018-01-02 and UMRX->COGT 2020-10-06 replace cik rows dated at '
  'that month end. known_at = effective 00:00 ET. Replays before and after this gen differ on exactly those rows.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

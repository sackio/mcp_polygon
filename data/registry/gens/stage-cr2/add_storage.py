#!/usr/bin/env python3
"""Post-step: splice macro_surprise_alfred_v1 storage from this stage scratch build (store rebuilt from the single regated capture, quantum-data fb9cf5e8; was: sentiment, built after the
build started; quantum-data 34b226ac). Requires mode/storage present on it. Recomputes generation and entries_to_sign.tsv.
Usage: add_storage.py SCRATCH_DIR"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = ['macro_surprise_alfred_v1']
sc = {d['name']: d for d in json.load(open(f'{sys.argv[1]}/registry_v0.json'))['datasets']}
r = json.load(open(f'{G}/registry_v0.json'))
for n in N:
    assert sc[n].get('storage'), f'{n}: no storage in scratch build'
    assert Q.entry_sha256(sc[n]) == '170b0a42166e52a8082bd70f938512a95705afe6d734c029b0ffae6a749434fb', 'macro_surprise entry differs from the signed one'
r['datasets'] = sorted([d for d in r['datasets'] if d['name'] not in N] + [sc[n] for n in N], key=lambda d: d['name'])
r['generation'] = Q.generation(r['datasets'], r['aliases']) if r.get('aliases') else Q.generation(r['datasets'])
Q.validate(r); json.dump(r, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'a') as fh:
    for n in N: fh.write(f'{n}\t{Q.entry_sha256(sc[n])}\tchanged\n')
print('gen', r['generation'])

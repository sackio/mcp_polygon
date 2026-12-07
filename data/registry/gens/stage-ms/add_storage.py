#!/usr/bin/env python3
"""Post-step: splice benzinga_news_sentiment_daily from this stage's scratch build (store built on 60e5351c after the
build started; quantum-data 34b226ac). Requires mode/storage present on it. Recomputes generation and entries_to_sign.tsv.
Usage: add_storage.py SCRATCH_DIR"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = ['benzinga_news_sentiment_daily']
sc = {d['name']: d for d in json.load(open(f'{sys.argv[1]}/registry_v0.json'))['datasets']}
r = json.load(open(f'{G}/registry_v0.json'))
for n in N:
    assert sc[n].get('storage'), f'{n}: no storage in scratch build'
r['datasets'] = sorted([d for d in r['datasets'] if d['name'] not in N] + [sc[n] for n in N], key=lambda d: d['name'])
r['generation'] = Q.generation(r['datasets'], r['aliases']) if r.get('aliases') else Q.generation(r['datasets'])
Q.validate(r); json.dump(r, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'a') as fh:
    for n in N: fh.write(f'{n}\t{Q.entry_sha256(sc[n])}\tchanged\n')
print('gen', r['generation'])

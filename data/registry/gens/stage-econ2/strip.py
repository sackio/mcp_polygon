#!/usr/bin/env python3
"""Post-step for stage econ2: drop mode/storage from econ_numbers_benzinga_v1, whose store (no series/surprise columns) quantum-data must REBUILD on this gen. (Was stage fa:
eia_weekly_consensus_snapshots resolved null avail, model_artifacts_pit_v1 cut on event_time). Serving resumes on the next gen
after the rebuilt stores report. Recomputes generation and entries_to_sign.tsv."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); STRIP = ['econ_numbers_benzinga_v1']
r = json.load(open(f'{G}/registry_v0.json'))
for d in r['datasets']:
    if d['name'] in STRIP: d.pop('mode', None); d.pop('storage', None)
r['generation'] = Q.generation(r['datasets'], r['aliases']) if r.get('aliases') else Q.generation(r['datasets'])
Q.validate(r); json.dump(r, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
L = open(f'{G}/entries_to_sign.tsv').read().splitlines(); by = {d['name']: d for d in r['datasets']}
open(f'{G}/entries_to_sign.tsv', 'w').write('\n'.join([L[0]] + [f"{l.split(chr(9))[0]}\t{Q.entry_sha256(by[l.split(chr(9))[0]])}\t{l.split(chr(9))[2]}" for l in L[1:]]) + '\n')
print('gen', r['generation'])

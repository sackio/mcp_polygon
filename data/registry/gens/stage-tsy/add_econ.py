#!/usr/bin/env python3
"""Post-step: splice the signed econ_numbers_benzinga_v1 entry (gens/stage-econ, quantum-reviewer@0190e6d, abbf21ee) onto this
stage, recompute generation, append to entries_to_sign.tsv. Refuses if the entry hash differs from the signed one."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'econ_numbers_benzinga_v1'; SIGNED = 'abbf21ee1a0a05ed3707e9387573dbb01e13ff31b6ada77e5d15edbae5bca801'
e = next(d for d in json.load(open(f'{G}/../stage-econ/registry_v0.json'))['datasets'] if d['name'] == N)
assert Q.entry_sha256(e) == SIGNED, Q.entry_sha256(e)
r = json.load(open(f'{G}/registry_v0.json'))
r['datasets'] = sorted([d for d in r['datasets'] if d['name'] != N] + [e], key=lambda d: d['name'])
r['generation'] = Q.generation(r['datasets'], r['aliases']) if r.get('aliases') else Q.generation(r['datasets'])
Q.validate(r); json.dump(r, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
t = open(f'{G}/entries_to_sign.tsv').read()
if N not in t: open(f'{G}/entries_to_sign.tsv', 'a').write(f'{N}\t{SIGNED}\tnew\n')
print('gen', r['generation'], len(r['datasets']))

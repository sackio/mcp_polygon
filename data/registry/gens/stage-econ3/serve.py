#!/usr/bin/env python3
"""Stage gen econ3 (12-07): turn storage back on for econ_numbers_benzinga_v1 (store rebuilt on 3d7b783f with series/surprise,
quantum-data 4431729d). Takes live registry_v0.json and the entry (with mode/storage) from the econ2 scratch build; asserts the
signed entry hash (6e930878) is unchanged. Usage: serve.py ECON2_SCRATCH_DIR"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'econ_numbers_benzinga_v1'
e = next(d for d in json.load(open(f'{sys.argv[1]}/registry_v0.json'))['datasets'] if d['name'] == N)
assert e.get('storage') and Q.entry_sha256(e) == '6e930878d42773d926104e3c9e1b3cc9c8897ae9398aadff7c74fd58f168ff51'
r = json.load(open(f'{R}/registry_v0.json'))
r['datasets'] = sorted([d for d in r['datasets'] if d['name'] != N] + [e], key=lambda d: d['name'])
r['generation'] = Q.generation(r['datasets'], r['aliases']) if r.get('aliases') else Q.generation(r['datasets'])
Q.validate(r); json.dump(r, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); print('gen', r['generation'])

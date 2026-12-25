#!/usr/bin/env python3
"""stage-ftdkey: sec_ftd_semimonthly alone, from stage-desk13f (thread-quantum-data-12 82b2133c): key ticker + cusip + settlement_date, versions storage.
Signed by quantum-reviewer 3a3d54c. Its file has ticker 'NA' (Nano Labs) on the 595 rows a null had replaced. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); n = 'sec_ftd_semimonthly'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); new = json.load(open(f'{G}/entries.json'))[n]; al = live.get('aliases') or {}
assert sum(d['name'] == n for d in live['datasets']) == 1
ds = [new if d['name'] == n else d for d in live['datasets']]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{n}\t{Q.entry_sha256(new)}\tchanged\n'); print('gen', out['generation'], Q.entry_sha256(new))

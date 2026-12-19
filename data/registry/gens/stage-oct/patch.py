#!/usr/bin/env python3
"""massive_rest_option_contracts provenance names basis opra_tape_listed (contract sizes for 2026-12-01..12-03 from the OPRA tape,
builders/options_contracts_tape.py; quantum-reviewer@3163e5c; quantum-navigator 3ba10b92, plan:P20). Text only: no serving change."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
e = next(d for d in ds if d['name'] == 'massive_rest_option_contracts')
p = e['provenance']; assert 'opra_tape_listed' not in p['producer']
p['producer'] += ('. Basis opra_tape_listed (2026-12-19, builders/options_contracts_tape.py, quantum-reviewer@3163e5c): as_of 2026-12-01..12-03 only, '
    'contracts of the listed underlyings with an OPRA day_aggs trade in 2026 by that day, terms from the vendor as_of value pulled 2026-12-04. visible_at: '
    'standard contract first traded before as_of = as_of 00:00 ET; first traded on as_of = next day 00:00 ET; adjusted contract (digit root, size != 100 or '
    'additional_underlyings) = pulled_at + 60 s. MODELLED, REST-ASOF-UNVERIFIED. Lookup by ticker only, never a chain or universe: a contract with no row has no size, not 100')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())

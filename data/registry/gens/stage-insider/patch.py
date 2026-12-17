#!/usr/bin/env python3
"""stage-insider: drop alias asof:FUNDAMENTAL:insider. It resolved to sec_insider_nonderiv.code, the Form 4 transaction code
(string P/S/A/M...), and its name read as an ownership figure: book sevo-90013-ROIV read it as a number. The dataset has no
ownership-% column, so there is nothing to repoint to. sec:form4_insider (same dataset, col code, named for what it is) stays.
quantum-navigator 12-17 08:43Z. Serving-only: no entry changes. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
K = 'asof:FUNDAMENTAL:insider'; a = al.pop(K); assert a['dataset'] == 'sec_insider_nonderiv' and a['col'] == 'code', a
assert 'sec:form4_insider' in al
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

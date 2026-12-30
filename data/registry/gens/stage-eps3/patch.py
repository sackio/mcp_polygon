#!/usr/bin/env python3
"""stage-eps3 (quantum-data dc3f09d9): adds eps_ttm_pit_v3, new text on eps_ttm_pit_v2. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); S = '/mnt/store/zquantum/qf-data/staging/eps3-1230'
WANT = {'eps_ttm_pit_v2': 'd89d3902a6481923e5b19a2444d28ec1e2cfe296ed63003e440711f2aa2b628f', 'eps_ttm_pit_v3': 'f96bc2b41e8fbf8cd804f791bf09f1d516f7b5b9d36f1862a600da95ec5f0af3'}
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
new = {n: json.load(open(f'{S}/{n}.entry.json')) for n in WANT}
for n, h in WANT.items(): assert Q.entry_sha256(new[n]) == h, n
i = [k for k, x in enumerate(ds) if x['name'] == 'eps_ttm_pit_v2']; assert len(i) == 1
old = ds[i[0]]; print('v2 fields changed:', sorted(k for k in set(old) | set(new['eps_ttm_pit_v2']) if old.get(k) != new['eps_ttm_pit_v2'].get(k)))
ds[i[0]] = new['eps_ttm_pit_v2']
assert not any(x['name'] == 'eps_ttm_pit_v3' for x in ds) and 'eps_ttm_pit_v3' not in al; ds.append(new['eps_ttm_pit_v3'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join(f'{n}\t{h}\t{"new" if n.endswith("v3") else "changed"}\n' for n, h in WANT.items()))
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])

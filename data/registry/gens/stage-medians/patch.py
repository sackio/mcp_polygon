#!/usr/bin/env python3
"""stage-medians (quantum-data 35496021): adds ratio_medians_pit_v1. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'ratio_medians_pit_v1'; H = 'ed5f5666e63ff5bd1f8bf8a4fb92eeabdbd09fc5fc4ad473e01afb10960bd022'
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}
assert not any(x['name'] == N for x in ds) and N not in al, N
d = json.load(open('/mnt/store/zquantum/qf-data/staging/medians-1230/' + N + '.entry.json')); assert Q.entry_sha256(d) == H; ds.append(d)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{H}\tnew\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])

#!/usr/bin/env python3
"""stage-gapswithheld: us_equity_open_gaps_pit_v1 text for the rebuild without split_basis spinoff_assumed (quantum-data/p38w, 73839cc1). Replaces f3c038d8
of stage-symbackfill. Publish in quantum-navigator's next gap together with that rebuild, not before. BASE = registry it goes on. plan:P20"""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'us_equity_open_gaps_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
p = next(d for d in ds if d['name'] == N)['provenance']; s = p['producer']
a = 'split_ratio_today = shares after / before (spin-off factors included), 1 if none:'; assert s.count(a) == 1
s = s.replace(a, 'split_ratio_today = shares after / before, 1 if none, empty where split_basis is withheld:')
s, n = re.subn(r'split_basis spinoff_assumed = .*?a live reader would have had ratio 1\.',
    "split_basis withheld = no usable ratio was known at 09:30 ET: the split store gives none for that day (two opposite splits at once, or no filed ratio fits "
    "the prices), or it is the vendor's price factor for a spin-off, which needs a market price for the spun-off shares and is published after the day: do not "
    "compare prev_close with that day's prices.", s); assert n == 1 and 'spinoff_assumed' not in s
p['producer'] = s
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {N}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation']); print(s[600:1700])

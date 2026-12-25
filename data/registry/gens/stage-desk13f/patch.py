#!/usr/bin/env python3
"""stage-desk13f: sec_13f_institutional_v1, sec_ftd_semimonthly and congress_trades_v2 entries from thread-quantum-data-12 (b057d4fd, 2bb133d3; desk strategies 9500071, 9500091; plan:P20).
entries.json = its two full entries. BASE env = registry to apply on (default live).
On the go: CAPTURES_FROM and BACKFILL_UNTIL env = the real 13F capture's time and one minute later; both change the 13F entry hash."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: d for d in live['datasets']}
new = {**json.load(open(f'{G}/entries.json')), **json.load(open(f'{G}/entry_congress.json'))}; e = new['sec_13f_institutional_v1']
if os.environ.get('CAPTURES_FROM'): e['revisions']['captures_from'] = os.environ['CAPTURES_FROM']; e['stamping']['computed_backfill_until'] = os.environ['BACKFILL_UNTIL']
for n in new:
    assert n in old and new[n]['name'] == n, n
    for k in sorted(set(old[n]) | set(new[n])):
        if old[n].get(k) != new[n].get(k): print(n, k, '\n   old', json.dumps(old[n].get(k)), '\n   new', json.dumps(new[n].get(k)))
ds = [new.get(d['name'], d) for d in live['datasets']]; al = live.get('aliases') or {}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        if Q.entry_sha256(old[x['name']]) != Q.entry_sha256(x): fh.write(f"{x['name']}\t{Q.entry_sha256(x)}\tchanged\n")
print('base', live['generation'][:12], 'gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

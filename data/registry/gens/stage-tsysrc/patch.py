#!/usr/bin/env python3
"""stage-tsysrc: two entry edits (thread-quantum-data-22 19bbce2e, ordered by quantum-navigator 177107bc).
treasury_auctions_pit_v1: `source` withheld until result_ts like the results (before the auction it says whether a result exists).
security_type_monthend_pit_v1: provenance says the one-day delay is assumed, not measured. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); T, M = 'treasury_auctions_pit_v1', 'security_type_monthend_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}; E = {d['name']: d for d in ds}
fa = E[T]['stamping']['field_avail']; (k, v), = fa.items(); assert k.endswith('|has_result)$') and v == 'result_ts'
E[T]['stamping']['field_avail'] = {k[:-2] + '|source)$': v}
a = 'visible at snap+1d 00:00 ET (modelled)'; p = E[M]['provenance']; assert p['producer'].count(a) == 1
p['producer'] = p['producer'].replace(a, a[:-1] + ': the one-day delay is assumed, not measured; quantum-navigator 177107bc 2026-12-27)')
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {T, M}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation'])

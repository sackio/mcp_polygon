#!/usr/bin/env python3
"""stage-w1: stage-tsysrc plus the mcap/ratios install entries (thread-quantum-data-6 f5014dfd, signed quantum-reviewer d9041ae). Publish only after its INSTALL_OK.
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
P = '/mnt/store/zquantum/qf-data/staging/switch-1226/hist/v2/entries/entries.json'; W = {'mcap_daily_pit_v1': '6d59e5577a75ed30be4a0427deeff9569acfc7039863823b28c313901c6df245', 'ratios_pit_v1': 'e3310e63e30d62e37c75dde13ae5581bab437f00b64a528a19f429b829e0aace'}
new = {x['name']: x for x in json.load(open(P))}; assert set(new) == set(W)
for i, d in enumerate(ds):
    if d['name'] in W:
        n = new[d['name']]; a, b = json.loads(json.dumps(d)), json.loads(json.dumps(n)); a['provenance'].pop('producer'); b['provenance'].pop('producer')
        assert a == b, d['name'] + ': more than the producer text differs from live'; assert Q.entry_sha256(n) == W[d['name']]; ds[i] = n
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {T, M} | set(W)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
S = {T: '3363655d3b3b', M: 'fff7355ba95c'}; assert all(r[1].startswith(S.get(r[0], '')) for r in rows)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
for r in rows: print(r[0], old[r[0]][:12], '->', r[1])
print('gen', live['generation'][:12], '->', out['generation'])

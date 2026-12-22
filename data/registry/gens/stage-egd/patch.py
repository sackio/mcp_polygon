#!/usr/bin/env python3
"""stage-egd (on top of live gen 2cb540478943): frontier.expected_gap_days on the store_cadence entries (quantum-feed qfdata.obs.store_cadence,
commit 345926557; /mnt/store/zquantum/qf-data/store_cadence.json derived_at 2026-12-22T13:19:50Z). store_freshness fails a store whose newest
visible_at is older than it. Frozen-by-design entries get no field: dividends_hist_v1 (<=2026-10-31 slice) and every manual/static/one-off
schedule. quantum-data 4a38d9dc, quantum-navigator 17e3c1e8. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('2cb540478943')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
cad = json.load(open('/mnt/store/zquantum/qf-data/store_cadence.json'))
assert cad['derived_at'] == '2026-12-22T13:19:50Z'
FROZEN = {'dividends_hist_v1', 'stock_day_aggs_unadj'}  # stock_day_aggs_unadj retired (quantum-navigator 7341dacb, quantum-data 048098e3)
MANUAL = ('manual', 'static', 'one-off', 'one-shot', 'on demand', 'on request')
skip = []
for n, v in sorted(cad['stores'].items()):
    f = E[n]['frontier']
    if n in FROZEN or any(w in (f.get('schedule') or '').lower() for w in MANUAL): skip.append(n); continue
    g = v['expected_gap_days']; assert isinstance(g, int) and g >= 5
    f['expected_gap_days'] = g
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print('skipped', len(skip), skip)
print('changed', sum(1 for _ in open(f'{G}/entries_to_sign.tsv')) - 1)

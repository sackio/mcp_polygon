#!/usr/bin/env python3
"""stage-ratexcl: ratios_pit_v1 gets mcap_daily_pit_v1's exclude block (thread-quantum-data-7 2a9f6993, quantum-reviewer 6b75ae30); both entries name the 12-25 float
correction in provenance.producer (f3b9050a, quantum-reviewer d7ed33dc). plan:P20. REGISTRY env = registry dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
T = open(f'{R}/gens/stage-fundprov/producer.txt').read().split('=== APPEND')[1]
SAY = {n: next(x for x in T.split(n + ':\n')[1].split('\n') if x) for n in ('mcap_daily_pit_v1', 'ratios_pit_v1')}
E = {d['name']: d for d in ds}
for n, t in SAY.items():
    p = E[n]['provenance']; assert t.startswith('Corrected in place 2026-12-25') and t not in p['producer']
    p['producer'] = p['producer'].rstrip() + ' ' + t
assert 'exclude' not in E['ratios_pit_v1']
E['ratios_pit_v1']['exclude'] = dict(E['mcap_daily_pit_v1']['exclude'])
assert E['ratios_pit_v1']['exclude'] == {"path": "/mnt/nas/data/quantum/refdata/mcap_daily_pit_v1_exclusions/exclusions.parquet", "key": ["ticker"], "on": "date", "from": "date_from", "to": "date_to"}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

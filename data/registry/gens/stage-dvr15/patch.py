#!/usr/bin/env python3
"""stage-dvr15: dollar_volume_rank_pit_v1 from 2015-12-01 (quantum-data 4c522ad1; navigator 0f3c8642 + b440b942; Ben #quantum-navigator
2026-12-22 11:10). Input stock_day_aggs_unadj_pit_v1 is served from 2015-12-01 since 17:2xZ 12-22 (qd-asof-pit-lanes-manual-121419);
the builder is unchanged in rule (RANK_CAP 1000, type from ticker_snapshots_monthend on the snap+1d basis), only its day-bar read is
streamed (load_bars, mcp_polygon@880ceb8). pit_from and revisions.from 2024-01-02 -> 2015-12-01. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('79827aa9cbd2'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1')
assert e['pit_from'] == '2024-01-02' and e['revisions'] == {'class': 'versioned', 'from': '2024-01-02'}, (e['pit_from'], e['revisions'])
e['pit_from'] = '2015-12-01'; e['revisions'] = {'class': 'versioned', 'from': '2015-12-01'}
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'].replace('(mcp_polygon@64765a5)', '(mcp_polygon@880ceb8; from 2015-12-01, the day-bar lane served from then)'))
# quantum-data 1317415a item 2: the two live-only entries that have a served versions store get replay too, so build_versions --all
# builds them (last built by hand 12-10 / 12-15).
for n in ('total_returns_daily_v1', 'crypto_usd_daily_all_pit_v1'):
    x = next(d for d in ds if d['name'] == n); assert x['modes'] == ['live'], (n, x['modes']); x['modes'] = ['live', 'replay']
    if n == 'total_returns_daily_v1' and os.environ.get('GAP_SESSIONS'):
        x['frontier'] = dict(x['frontier'], expected_gap_sessions=1)
# quantum-data de1851e2 (amends p138): the snapshot captures carry no available_utc; serve quantum-data's restamped file instead.
x = next(d for d in ds if d['name'] == 'crypto_usd_daily_all_pit_v1')
assert x['storage'] == {'format': 'snapshots', 'location': '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/crypto_usd_daily_all'}, x['storage']
x['storage'] = {'format': 'file', 'location': '/mnt/nas/data/quantum/refdata', 'glob': 'crypto_usd_daily_all_pit_v1.parquet'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

#!/usr/bin/env python3
"""Signed gen (12-07, reviewer parity ASSIGN fa990c21; quantum-data 2d4e69f2): mcap_daily_pit_v1 and ratios_pit_v1 rebuilt by
quantum-feed SHA (a7fbad8fe + b713e1438 + MODELLED_LANDING_ET 08:45 + chain cron qd-pit-chain-daily 07:45 ET). Modelled mcap
visible_utc moves next weekday 08:00 ET -> 08:45 ET, matching the live chain (store lands ~08:30, frontier declared 08:45), so
replay never sees a day's mcap/ratios before live can. Usage: SHA=<master sha> QF_PIPELINE=... [BASE=...] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
SHA = os.environ['SHA']
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in json.load(open(f'{R}/registry_v0.json'))['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
m = by['mcap_daily_pit_v1']['provenance']
for a, b in (('@a7fbad8fe (CronJob qd-mcap-daily-pit)', f'@{SHA} (CronJob qd-pit-chain-daily 07:45 ET: mcap source -> mcap store -> ratios source -> ratios store)'),
             ('next weekday 08:00 ET after knowable_at', 'next weekday 08:45 ET after knowable_at (was 08:00 before the r3 rebuild; moved to the live chain landing for replay/live parity)')):
    assert a in m['producer'], a; m['producer'] = m['producer'].replace(a, b)
r = by['ratios_pit_v1']['provenance']; assert '@b713e1438' in r['producer']
r['producer'] = r['producer'].replace('@b713e1438', f'@{SHA} (ratios_pit.py b713e1438; chain qd-pit-chain-daily)')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

#!/usr/bin/env python3
"""stage-ab (on stage-se 88f699ec2b25): alpaca_assets_daily + min_trade_increment_basis (quantum-data 8d202817, navigator 09e62204).
Source files rewritten by quantum-feed 4bbb2308f (--fill-assumed-step 2026-11-26); measured 12-22 over all 44 files: measured 1,387,
assumed_from_2026-11-26 1,825, null 633,818. Originals kept in refdata/alpaca_assets/_pre_assumed_step/. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('88f699ec2b25'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'alpaca_assets_daily')
assert 'min_trade_increment_basis' not in e['schema']
e['schema']['min_trade_increment_basis'] = 'string'
e['provenance']['producer'] += (
    '. min_trade_increment_basis: measured (Alpaca returned it), assumed_from_2026-11-26 (crypto rows before 11-26, filled with the '
    "symbol's 11-26 value; quantum-feed 4bbb2308f), or null (no value). min_trade_increment before 2026-11-26 is ASSUMED (Alpaca's "
    'captures lacked the field); drop basis != measured to use only observed values.')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

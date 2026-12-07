#!/usr/bin/env python3
"""Signed gen (12-07, quantum-navigator 4c25ff30): entry.value_unit {numeric column -> unit}, SIGNED (inside entry_sha256),
set from units.json on ratios_pit_v1, mcap_daily_pit_v1, fundamentals_asfiled_v1. Needs the schema field (quantum-feed,
quantum-data) first. Enum: fraction|percent|ratio|usd|usd_per_share|shares|count|number|epoch_ns|days. usd = totals only;
per-share values (close, eps, dividend_cash) are usd_per_share (navigator 1ba5822d). Timestamp-typed and id columns (cik) carry no unit.
Usage: QF_PIPELINE=<qf pipeline with value_unit> [BASE=<reg>] patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n, u in json.load(open(f'{G}/units.json')).items():
    miss = set(u) - set(by[n]['schema']); assert not miss, (n, miss)
    by[n]['value_unit'] = dict(sorted(u.items()))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

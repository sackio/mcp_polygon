#!/usr/bin/env python3
"""stage-pitfrom (quantum-navigator d17eb215): pit_from = the first day the store answers with a row, for the entries of pit_from.tsv (measured 2026-12-29 on the live store).
symphony_ticker_v13 is left out: its build cuts event days before pit_from. BASE = registry it goes on, OUT = where to write. plan:P20"""
import csv, json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__))
live = json.load(open(os.environ['BASE'])); ds = live['datasets']; al = live.get('aliases') or {}; by = {d['name']: d for d in ds}; old = {d['name']: Q.entry_sha256(d) for d in ds}
T = list(csv.DictReader(open(f'{G}/pit_from.tsv'), delimiter='\t'))
for r in T:
    d = by[r['name']]; assert d['pit_from'] == r['pit_from_now'], (r, d['pit_from']); d['pit_from'] = r['pit_from_new']
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {r['name'] for r in T}
# three new entries of quantum-data (6a81f141), signed 9bf3e737: dv20_rth_pit_v1, study_ticker_lists_v1, regime_label_history_v1
for x in json.load(open(f'{G}/entries-3-signed.json')):
    assert x['entry']['name'] not in by; ds.append(x['entry']); rows.append((x['entry']['name'], Q.entry_sha256(x['entry']), 'new'))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(len(rows), 'changed; gen', live['generation'][:12], '->', out['generation'])

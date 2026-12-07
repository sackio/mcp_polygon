#!/usr/bin/env python3
"""Stage gen si (12-07): short_interest_pit_v1 stamping.asof_cadence daily -> minute, so the next-XNYS-open stamp
(navigator-8 a109df0c) stands instead of build_versions rule 3 pushing it to the next 00:00 ET (quantum-data 8ec6fe39).
Moves the entry hash: reviewer re-sign. Storage stays off until quantum-data rebuilds on this gen.
Usage: QF_PIPELINE=<qf pipeline> patch.py  (patches live registry_v0.json and asof_v0.json's entry; writes here)"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'short_interest_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json'))   # BASE: stack on a staged gen
for d in live['datasets']:
    if d['name'] == N:   # 12-07 v2 (quantum-data 2818c732): restamped max(model, FINRA available_at), flat ticker/settlement_date
        d['stamping']['asof_cadence'] = 'minute'; d.pop('storage', None)
        d['schema'].update({'ticker': 'string', 'settlement_date': 'string'}); d['entity_col'] = 'ticker'; d['value_kind'] = {}
        if os.environ.get('SI_STORE'): d['storage'] = {'format': 'versions', 'location': os.environ['SI_STORE']}; d['mode'] = 'reference'   # quantum-data ff8a0fb8
        h = Q.entry_sha256(d)
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(live['datasets'], al) if al else Q.generation(live['datasets']), 'datasets': live['datasets'], **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{h}\tchanged\n')
a = json.load(open(f'{R}/asof_v0.json')); a['datasets'][N]['stamping']['asof_cadence'] = 'minute'; a['datasets'][N].setdefault('schema', {}).update({'ticker': 'string', 'settlement_date': 'string'})
json.dump(a, open(f'{R}/asof_v0.json.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(f'{R}/asof_v0.json.tmp', f'{R}/asof_v0.json')
print('gen', out['generation'], N, h)

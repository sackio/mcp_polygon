#!/usr/bin/env python3
"""conditions_ref_v1 (NEW) + alias ref:conditions: Massive condition codes as vintaged data with a curated halt/SSR role column (quantum-library
b52809f8, agreed quantum-navigator b1fe8041, quantum-data/p1gc; plan:P20). Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'conditions_ref_v1'; assert N not in old
ds.append(dict(name=N, publisher='massive', owner='quantum-data',
    schema={'asset_class': 'string', 'type': 'string', 'id': 'int64', 'name': 'string', 'data_types': 'string', 'exchange': 'float64', 'legacy': 'bool',
            'description': 'string', 'sip_cta': 'string', 'sip_utp': 'string', 'sip_finra_tdds': 'string', 'sip_opra': 'string',
            'cons_updates_high_low': 'bool', 'cons_updates_open_close': 'bool', 'cons_updates_volume': 'bool',
            'mc_updates_high_low': 'bool', 'mc_updates_open_close': 'bool', 'mc_updates_volume': 'bool', 'role': 'string', 'dropped': 'bool',
            'content_sha': 'string', 'known_at': 'timestamp_us_utc'},
    key=['asset_class', 'type', 'id', 'name', 'known_at'], event_time_col='known_at',
    stamping={'asof_cadence': 'minute', 'avail_col': 'known_at', 'latest_per': ['asset_class', 'type', 'id', 'name'], 'stamp_trusted': True},
    frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2026-12-10'}, pit_from='2026-12-10',
    provenance={'kind': 'fact', 'producer': 'data/registry/builders/conditions_ref_v1.py: Massive /v3/reference/conditions pulled whole; a version per key only when its content changes (or it is dropped); known_at = pull time (no vendor history); role curated by quantum-data for the halt/LULD/resume quote conditions and the SSR trade indicators'},
    planted_future={'key': {'asset_class': '__planted__', 'type': '__planted__', 'id': -1, 'name': '__planted__', 'known_at': '2099-01-01T00:00:00Z'}},
    stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference',
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}, market_wide=True,
    market_wide_reason='a vendor code table; id/name are condition codes, not symbols'))
assert 'ref:conditions' not in al
al['ref:conditions'] = {'dataset': N, 'col': 'role', 'event_col': None, 'ticker_col': None, 'note': 'condition code table; filter asset_class/type; update_rules and role on the row'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

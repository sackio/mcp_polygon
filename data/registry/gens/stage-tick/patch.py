#!/usr/bin/env python3
"""tick_size_regime_v1 (NEW) + alias asof:REF:tick_increment: the minimum quoting increment by price band (SEC Rule 612 as published,
compliance 2006-01-31) as data, replacing qf-library tape/big_move.rs:164 (quantum-navigator a6517b1a item 5 + 74b62ec3, memo 8adf009b;
plan:P20). The amended $0.005 increment is not included (not operating; added from exchange designation files). Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'tick_size_regime_v1'; assert N not in old
ds.append(dict(name=N, publisher='massive', owner='quantum-data',
    schema={'band': 'string', 'price_min': 'float64', 'price_max': 'float64', 'increment': 'float64', 'effective_from': 'string',
            'known_at': 'timestamp_us_utc', 'scope': 'string', 'source': 'string'},
    key=['band', 'known_at'], event_time_col='known_at',
    stamping={'asof_cadence': 'minute', 'avail_col': 'known_at', 'latest_per': ['band'], 'stamp_trusted': True},
    frontier={'kind': 'schedule'}, revisions={'class': 'versioned', 'from': '2005-06-29'}, pit_from='2005-06-29',
    provenance={'kind': 'fact', 'producer': 'data/registry/builders/tick_size_regime_v1.py: SEC Rule 612 (Regulation NMS, Release 34-51808, 70 FR 37496, published 2005-06-29; compliance 2005-08-29) and its compliance extension (Release 34-52196, published 2005-08-08: compliance 2006-01-31); known_at = publication day 00:00 ET; effective_from = compliance date. The amended $0.005 increment (Release 34-101070) is added only from exchange designation files; tick_size_halfcent_watch.py checks daily whether it operates'},
    planted_future={'key': {'band': '__planted__', 'known_at': '2099-01-01T00:00:00Z'}},
    stores=[{'store': 'longterm', 'retention_days': None}], modes=['live', 'replay'], mode='reference',
    storage={'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'}, entity_col='band'))
assert 'asof:REF:tick_increment' not in al
al['asof:REF:tick_increment'] = {'dataset': N, 'col': 'increment', 'event_col': 'effective_from', 'ticker_col': None}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

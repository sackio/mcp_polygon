#!/usr/bin/env python3
"""stage-ev (massive p0uc, quantum-navigator go 12-15 18:09Z, Ben ask a0bz; plan:P20): the evolver's books and fitness as two
storage.format "log" stores, written only by driver:evolver through store-data store.put (quantum-feed 9e4374cf4 store_put.py)
and read through the as-of door. received_ns = store-data's receive time (stamped by the store, never the writer); available_at = visible_at = received_ns + 60 s
(avail_offset_s 60; the put is refused late_commit if its rename lands after that, quantum-reviewer 23a52cf).
  evolver_books_v1    key (run, book): generation, parent_ids ["run/book"], rule (sevo-rule/0 JSON), rule_sha256; event_time = receipt
  evolver_fitness_v1  key (run, book, window): metrics JSON + metrics_schema, fills_ref (broker run id + seq high-water);
                      event_time = window_end_ns (refused if after receipt)
Append-only: an identical repeat is a no-op, any different row under a held key is refused."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
A = '/mnt/db/quantum/qf-data/asof'
COMMON = {'publisher': 'massive', 'owner': 'quantum-navigator', 'stamping': {'asof_cadence': 'minute', 'avail_col': 'received_ns', 'avail_unit': 'ns', 'avail_offset_s': 60},
          'frontier': {'kind': 'stream'}, 'revisions': {'class': 'immutable'}, 'pit_from': '2026-12-15',
          'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'], 'mode': 'reference',
          'market_wide': True, 'writer': 'driver:evolver', 'source': {'endpoint': None, 'lane': None, 'class': 'store_put'}}
NEW = [
    dict(COMMON, name='evolver_books_v1',
         schema={'run': 'string', 'book': 'string', 'generation': 'int64', 'parent_ids': 'list<string>', 'rule': 'string',
                 'rule_sha256': 'string', 'written_ns': 'int64', 'received_ns': 'int64'},
         key=['run', 'book'], event_time_col='received_ns',
         provenance={'kind': 'computed', 'producer': 'evolver driver (driver:evolver) via store-data store.put; rule = sevo-rule/0 JSON, '
                     'parent_ids = "run/book"; written_ns = the writer\'s clock, received_ns = store-data\'s receive time; available_at = received_ns + 60 s'},
         planted_future={'key': {'run': '__planted__', 'book': '__planted__'}},
         storage={'format': 'log', 'location': f'{A}/evolver_books_v1'}),
    dict(COMMON, name='evolver_fitness_v1',
         schema={'run': 'string', 'book': 'string', 'window': 'string', 'window_end_ns': 'int64', 'metrics': 'string',
                 'metrics_schema': 'string', 'fills_ref': 'string', 'written_ns': 'int64', 'received_ns': 'int64'},
         key=['run', 'book', 'window'], event_time_col='window_end_ns',
         provenance={'kind': 'computed', 'producer': 'evolver driver (driver:evolver) via store-data store.put; metrics JSON per '
                     'metrics_schema, fills_ref = broker run id + seq high-water; event_time = window_end_ns (refused if after receipt), '
                     'available_at = store-data\'s receive time + 60 s'},
         planted_future={'key': {'run': '__planted__', 'book': '__planted__', 'window': '__planted__'}},
         storage={'format': 'log', 'location': f'{A}/evolver_fitness_v1'}),
]
for e in NEW:
    assert e['name'] not in old, e['name']
    ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

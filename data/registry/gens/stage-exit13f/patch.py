#!/usr/bin/env python3
"""stage-exit13f: NEW entry sec_13f_exiters_pit_v1 (owner quantum-data; thread-quantum-data-12 45b404c3; strategy 9500071). plan:P20
entry_in.json = their entry and catalog row, copied unchanged from /mnt/db/quantum/qf-data/asof/_stage/desk-13f-ftd/exit/entry.json. BASE env = registry to apply on (default live)."""
import json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); x = json.load(open(f'{G}/entry_in.json')); e, c = x['entry'], x['catalog']; n = e['name']
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; assert n not in {d['name'] for d in ds}
f = pq.ParquetFile(c['path']); assert set(f.schema_arrow.names) == set(e['schema']) and f.metadata.num_rows == c['rows']
ds.append(e); al = live.get('aliases') or {}; out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False); json.dump([c], open(f'{G}/external_entries.json', 'w'), indent=1)
print('gen', out['generation'], n, Q.entry_sha256(e))

#!/usr/bin/env python3
"""stage-insline: sec_insider_nonderiv gets line_no (position of the transaction in the filing) in the file; the key is (accession, line_no) (thread-quantum-data-13 7359c67a).
Without it the store took a filing's lots as versions of one row and served the last: 132,652 of 191,953 rows.
A row with a null key column is dropped by the store, so no other column is in the key (quantum-reviewer 695a8d33). plan:P20"""
import json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G)); n = 'sec_insider_nonderiv'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); al = live.get('aliases') or {}; ds = live['datasets']
e, = [d for d in ds if d['name'] == n]; was = Q.entry_sha256(e)
assert 'line_no' not in e['schema'] and e['key'] == ['accession', 'owner_cik', 'security_title', 'trans_date', 'code']
e['schema']['line_no'] = 'int32'; e['key'] = ['accession', 'line_no']; e['planted_future']['key'] = {'accession': '__planted__', 'line_no': 1}
f = pq.read_schema(os.environ.get('FILE') or f'{G}/out/{n}.parquet'); assert set(f.names) == set(e['schema']) and str(f.field('line_no').type) == 'int32'
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{n}\t{Q.entry_sha256(e)}\tchanged\n'); print('gen', out['generation'], was[:12], '->', Q.entry_sha256(e))

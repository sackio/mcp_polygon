#!/usr/bin/env python3
"""stage-listex: security_type_monthend_pit_v1 gains listing_exchange (quantum-data 7c773a09 for quantum-navigator). File staged in out/ (only the column is
added). Also corrects the producer text: bar_no_snap rows have type null since 2026-12-10, not 'unknown'. BASE env = registry to apply on (default live). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'security_type_monthend_pit_v1'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
d = next(x for x in ds if x['name'] == N); assert 'listing_exchange' not in d['schema']
d['schema']['listing_exchange'] = 'int64'; d['value_kind']['listing_exchange'] = 'code'
p = d['provenance']['producer']; a = "are served as type 'unknown' (available_basis bar_no_snap"; assert p.count(a) == 1
d['provenance']['producer'] = p.replace(a, 'have type null (available_basis bar_no_snap') + (" listing_exchange (added 2026-12-27): the vendor's exchange id (/v3/reference/exchanges,"
    " asset_class stocks) whose mic equals primary_exchange, matched on mic only, never operating_mic; null where primary_exchange is null or matches no mic (XCBO, 60 rows)."
    " The id list is the vendor's present one, applied to every snap.")
h = Q.entry_sha256(d); out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{h}\tchanged\n')
print(N, h); print('gen', live['generation'][:12], '->', out['generation'])

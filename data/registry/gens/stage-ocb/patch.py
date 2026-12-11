#!/usr/bin/env python3
"""massive_rest_option_contracts: + vendor as_of backfill (quantum-data p0nh, plan:P20). 179,418 OPRA contracts (quantum-data
opra_nonstd_tickers list: every digit root + 2,000 seeded standard) pulled 2026-12-10 23:02-23:18Z by builders/options_contracts_backfill.py
(mcp_polygon@5dec7a7) from /v3/reference/options/contracts/{ticker}?as_of=<first OPRA day>; 175,004 found, 4,414 HTTP 404.
Rows: data/refdata/options_contracts/_backfill/shard=*/chunk-*.parquet, known_at = pulled_at, basis vendor_as_of_backfill, tag
REST-ASOF-UNVERIFIED. Entry: schema + as_of/basis, producer + revisions text. Patched onto the live gen."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = live.get('aliases') or {}
e = next(d for d in ds if d['name'] == 'massive_rest_option_contracts')
e['schema'] = dict(e['schema'], as_of='string', basis='string')
e['provenance']['producer'] = (e['provenance']['producer'] + '. Backfill (2026-12-10, mcp_polygon@5dec7a7 builders/options_contracts_backfill.py): '
    '/v3/reference/options/contracts/{ticker}?as_of=<contract first OPRA day> for 179,418 contracts (every digit-root contract 2014-06..2026-12 '
    '+ 2,000 seeded standard), files data/refdata/options_contracts/_backfill/shard=*/chunk-*.parquet; basis vendor_as_of_backfill, '
    'visible from pulled_at (2026-12-10 23:02-23:18Z) only: Massive\'s reconstruction today, never shown to a clock before it was pulled.')
# storage (quantum-data 12-10 11c6ec58: no store source until now): versions store built by quantum-data build_versions from the
# catalog source massive_rest_option_contracts_src (external.json: as_of=*/ on-D captures + _backfill/shard=*/ found=True).
MODE = os.environ.get('OCB_AVAIL', 'pending')   # navigator ruling: 'pit' (pulled_at) or 'modelled' (as_of 00:00 ET for backfill rows)
e['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/massive_rest_option_contracts'}; e['mode'] = 'reference'
e['schema'] = dict(e['schema'], visible_at='timestamp_us_utc', stamp='string')
e['stamping'] = dict(e['stamping'], avail_col='visible_at', latest_per=['ticker'])
if MODE == 'modelled': e['stamping']['stamp_trusted'] = True
e['provenance']['producer'] += (' visible_at: on-D captures = pulled_at (no visible_at column in capture files; the store sets it); backfill rows carry visible_at = ' + ('as_of 00:00 ET, found=True only, stamp MODELLED, tag REST-ASOF-UNVERIFIED (a book can exclude them), kept apart from captures (OCC adjustment memo precedes the effective date; quantum-navigator ruling (b) 1dfd7067); found=False rows never served; check: options_contracts_backfill.py --check' if MODE == 'modelled' else 'pulled_at'))
al = dict(al); a = al.get('asof:CONTRACT:shares_per_contract')
if a: al['asof:CONTRACT:shares_per_contract'] = dict(a, note='per OPRA contract ticker; on-D captures from 2026-11-30 (pulled_at), plus the vendor as_of backfill of 179,418 older contracts visible per the stamping rule in the entry producer')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'][:12]); print(open(f'{G}/entries_to_sign.tsv').read())

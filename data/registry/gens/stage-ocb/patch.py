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
e['provenance']['producer'] = (e['provenance']['producer'] + '. Backfill (2026-12-10, mcp_polygon@5dec7a7 builders/options_contracts_backfill.py): '
    '/v3/reference/options/contracts/{ticker}?as_of=<contract first OPRA day> for 179,418 contracts (every digit-root contract 2014-06..2026-12 '
    '+ 2,000 seeded standard), files data/refdata/options_contracts/_backfill/shard=*/chunk-*.parquet; basis vendor_as_of_backfill, '
    'pulled 2026-12-10 23:02-23:18Z (Massive\'s reconstruction today).')
# storage (quantum-data 12-10 11c6ec58/e78a4f41): versions store built by quantum-data build_versions from the catalog path
# refdata/options_contracts_asof_v1.parquet (builders/options_contracts_asof_v1.py: per-source visible_at rules applied there).
MODE = os.environ.get('OCB_AVAIL', 'modelled')   # navigator ruling: 'pit' (pulled_at) or 'modelled' (as_of 00:00 ET for backfill rows)
e['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/massive_rest_option_contracts'}; e['mode'] = 'reference'; e['entity_col'] = 'ticker'
e['schema'] = {'ticker': 'string', 'as_of': 'string', 'underlying_ticker': 'string', 'contract_type': 'string', 'expiration_date': 'string', 'strike_price': 'double', 'exercise_style': 'string', 'shares_per_contract': 'int64', 'primary_exchange': 'string', 'cfi': 'string', 'pulled_at': 'timestamp_us_utc', 'visible_at': 'timestamp_us_utc', 'stamp': 'string', 'basis': 'string', 'tag': 'string'}
e['key'] = ['ticker', 'as_of']
e['stamping'] = dict(e['stamping'], avail_col='visible_at', latest_per=['ticker'])
if MODE == 'modelled': e['stamping']['stamp_trusted'] = True
e['provenance']['producer'] += (' Store input: refdata/options_contracts_asof_v1.parquet (builders/options_contracts_asof_v1.py), key (ticker, as_of). visible_at: CAPTURED rows (change-only per ticker) = max(pulled_at, file mtime + 60 s); MODELLED backfill rows = ' + ('as_of 00:00 ET, found=True only, stamp MODELLED, tag REST-ASOF-UNVERIFIED (a book can exclude them), kept apart from captures (OCC adjustment memo precedes the effective date; quantum-navigator ruling (b) 1dfd7067); found=False rows never served; check: options_contracts_backfill.py --check' if MODE == 'modelled' else 'pulled_at'))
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

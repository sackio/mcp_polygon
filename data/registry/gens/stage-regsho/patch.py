#!/usr/bin/env python3
"""stage-regsho: new entry reg_sho_threshold_vintages (thread-quantum-navigator-1 12-29: nasdaqtrader.com can't be read in replay). BASE = registry it goes on. plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'reg_sho_threshold_vintages'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
assert N not in {d['name'] for d in ds}
e = {
 'name': N, 'publisher': 'massive', 'owner': 'massive',
 'schema': {'date': 'timestamp[ns]', 'symbol': 'string', 'security_name': 'string', 'listing_market': 'string', 'market_category': 'string',
            'rule3210': 'bool', 'h': 'string', 'available_at': 'timestamp_ns_utc', 'captured_at': 'timestamp_us_utc', 'backfill': 'bool'},
 'key': ['symbol', 'listing_market', 'date'], 'event_time_col': 'date',
 'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': ['symbol', 'listing_market', 'date'], 'stamp_trusted': True, 'captured_col': 'captured_at'},
 'frontier': {'kind': 'schedule', 'schedule': 'each weekday about 08:01 ET, the last 7 business days', 'dense': False, 'expected_gap_days': 5},
 'revisions': {'class': 'immutable', 'from': '2026-12-31', 'backfill_at_capture': True},
 'pit_from': '2021-01-05',
 'provenance': {'kind': 'fact', 'producer': 'Reg SHO threshold lists of the listing exchanges (stocks with lasting fails to deliver), read through our apis gateway into refdata/reg_sho_threshold_vintages.parquet, builders/reg_sho_threshold.py. One row per list date, symbol and listing market. Nasdaq posts the list of day D at about 23:00 ET (files of 2026-03-02 and 2026-12-18); we read it the next weekday at about 08:01 ET, so a row is served from 09:00 ET on the next session, or from our own read when that is later. NASDAQ ONLY before 2026-10-14: a missing NYSE, NYSE American or NYSE Arca row before then says nothing. NYSE-family lists since then are partial. Until 2026-12-30 a row is served from 09:00 ET even where our own read came later (1,527 of 4,313 rows since 2026-10-20): the list was public by then. First pull 2026-10-20: older rows are as the source gave them that day.'},
 'planted_future': {'key': {'symbol': '__planted__', 'listing_market': '__planted__', 'date': '2099-01-01T00:00:00Z'}},
 'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'], 'mode': 'reference',
 'storage': {'format': 'versions', 'location': f'/mnt/db/quantum/qf-data/asof/{N}'},
 'entity_col': 'symbol', 'source': {'endpoint': None, 'lane': None, 'class': 'third_party'},
 'coverage_note': 'Nasdaq-listed names from 2021-01-04. Do not read a missing NYSE-family row as "not on the list".'}
ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
h = Q.entry_sha256(e); open(f'{G}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{h}\tnew\n')
print(N, h, '\ngen', live['generation'][:12], '->', out['generation'])

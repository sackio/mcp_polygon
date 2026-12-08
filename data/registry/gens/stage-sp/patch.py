#!/usr/bin/env python3
"""Signed gen (12-08, book-map blocker 2 fda_map; tradedesk f10e887b): sponsor_ticker_map_pit_v1 NEW. Point-in-time sponsor -> issuer map,
matched per month-end listing (builders/sponsor_ticker_map_pit.py, mcp_polygon@d68f868): versions keyed source|source_name|ticker,
mapped True/False; known_at = snap + 1 d 00:00 ET MODELLED through 2026-10-31 (the rule signed for cik_ticker_monthend_pit_v1), fetch time
after. No curated aliases (later mergers). Replaces the frozen FDA_MAP in 7 biotech CronJobs. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
assert 'sponsor_ticker_map_pit_v1' not in by
PF = os.environ['PIT_FROM']
ds.append({'name': 'sponsor_ticker_map_pit_v1', 'publisher': 'massive', 'owner': 'massive',
           'schema': {'source': 'string', 'source_name': 'string', 'ticker': 'string', 'name_norm': 'string', 'cik': 'string', 'issuer_name': 'string',
                      'match_type': 'string', 'confidence': 'string', 'n_candidates': 'int64', 'mapped': 'bool', 'snap': 'string', 'available_at': 'timestamp_us_utc'},
           'key': ['source', 'source_name', 'ticker', 'available_at'], 'event_time_col': 'snap',
           'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'us', 'latest_per': ['source', 'source_name', 'ticker']},
           'frontier': {'kind': 'schedule', 'schedule': 'rebuild on demand after each month-end ticker snapshot (builders/sponsor_ticker_map_pit.py)'},
           'revisions': {'class': 'versioned', 'from': PF}, 'pit_from': PF,
           'provenance': {'kind': 'model', 'producer': 'sponsor names (clinicaltrials, openFDA drug + device) x ticker_snapshots_monthend via builders/sponsor_ticker_map_pit.py (mcp_polygon@d68f868); known_at = snap + 1 d 00:00 ET MODELLED through 2026-10-31, fetch time after; no curated aliases', 'cutoff': '2026-12-08T23:59:59-05:00'},
           'planted_future': {'key': {'source': '__planted__', 'source_name': '__planted__', 'ticker': '__planted__', 'available_at': '2099-01-01T00:00:00Z'}},
           'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay']})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

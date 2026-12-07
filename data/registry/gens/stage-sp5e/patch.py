#!/usr/bin/env python3
"""Stage gen sp5e (12-07): sp500_membership_pit_v1 as_known_from 20080905 (quantum-feed@f64c21de3 on master 1ba3e9b5e) + producer @1ab15e3 + storage ON
(quantum-data qd-sp500-asof-1207h, msg c5f9ca15); NEW ticker_renames_pit_v1 (builders/ticker_renames_pit.py, BAD_FIGI dropped).
Usage: QF_PIPELINE=<qf master pipeline> [BASE=<reg>] patch.py. Writes registry_v0.json + entries_to_sign.tsv here."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = [d for d in live['datasets'] if d['name'] != 'ticker_renames_pit_v1']
for d in ds:
    if d['name'] == 'sp500_membership_pit_v1':
        d['as_known_from'] = '20080905'
        d['provenance']['producer'] = ('data/registry/builders/sp500_membership_pit.py (mcp_polygon@1ab15e3) over sp_index_changes, sp_index_constituents, '
            'sp_dji_index_announcements, Wikipedia revisions 2008-09-03..2012-03-05 (visible at max(edit+24h, next revision)), ticker_renames_pit_v1; '
            'checked vs SPY holdings (gens/stage-sp5d/spy_diff.tsv: median 2.0%, max 4.96%); members without a day bar 0 on 2008-10-01..2024-01-02. '
            'as_known_from 20080905: rows before the first Wikipedia snapshot (2008-09-03) are reconstructed from the changes table only.')
        d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/sp500_membership_pit_v1'}
ds.append({
    'name': 'ticker_renames_pit_v1', 'publisher': 'massive', 'owner': 'massive',
    'schema': {'old_ticker': 'string', 'new_ticker': 'string', 'effective_date': 'date', 'known_at': 'timestamp_us_utc', 'source': 'string', 'composite_figi': 'string', 'cik': 'string'},
    'key': ['old_ticker', 'new_ticker', 'effective_date'], 'event_time_col': 'effective_date',
    'stamping': {'asof_cadence': 'minute', 'avail_col': 'known_at'},
    'frontier': {'kind': 'schedule', 'schedule': 'manual: re-run after ticker_events / cik_ticker_map refresh'},
    'revisions': {'class': 'immutable'}, 'pit_from': '2003-10-01',
    'provenance': {'kind': 'computed', 'producer': 'data/registry/builders/ticker_renames_pit.py over quantum-data ticker_events (Massive ticker_change by composite FIGI; source figi) and cik_ticker_map (same CIK, consecutive month-end tickers within 62 days; source cik, up to a month late). known_at = effective 00:00 ET (announcements not held: late, never early). FIGI rows contradicted by index history and Massive bars dropped: A->AWD, HONI->HON, NWSA->NWSAV.'},
    'planted_future': {'key': {'old_ticker': '__planted__', 'new_ticker': '__planted__', 'effective_date': '2099-01-01'}},
    'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'],
    'entity_col': 'old_ticker', 'value_kind': {}})
ds.sort(key=lambda d: d['name'])
al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al) if al else Q.generation(ds), 'datasets': ds, **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

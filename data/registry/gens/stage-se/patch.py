#!/usr/bin/env python3
"""stage-se (on stage-sz 5a0b5f725d46): NEW sector_etf_pit_v1 (quantum-data fa026bf9, navigator p1sq ruling 8dc1e2c8), owner quantum-data.
File /mnt/store/zquantum/qf-data/refdata/sector_etf_pit_v1/sector_etf_pit_v1.parquet sha 4638bd63dffcc7f5, 79,075 rows, 3,072 tickers
(measured 12-22; restaged after quantum-reviewer cdb6c96 refused first_capture rows stamped 2016-01-01). Key [ticker], avail available_at (ns UTC), revisions versioned from 2026-12-22 (first build: rows before are rule-stamped backfill, served at their own available_at);
superseded_utc -> tombstone versions (17,901). entity_col ticker. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('5a0b5f725d46'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
assert not any(d['name'] == 'sector_etf_pit_v1' for d in ds)
S = {'ticker': 'string', 'visible_at': 'int64', 'sector': 'string', 'sector_etf': 'string', 'basis': 'string', 'index_code': 'string',
     'corr': 'float64', 'n_obs': 'int64', 'window_end': 'timestamp[us]', 'inputs_visible_at': 'int64', 'capture_date': 'timestamp[us]',
     'end_reason': 'string', 'superseded_utc': 'int64', 'event_time': 'int64', 'available_at': 'timestamp_ns_utc'}
ds.append({'name': 'sector_etf_pit_v1', 'publisher': 'massive', 'owner': 'quantum-data', 'schema': S, 'key': ['ticker'],
           'event_time_col': 'event_time', 'stamping': {'asof_cadence': 'daily', 'avail_col': 'available_at', 'latest_per': ['ticker']},
           'frontier': {'kind': 'schedule'}, 'revisions': {'class': 'versioned', 'from': '2026-12-22'}, 'pit_from': '2016-01-01',
           'provenance': {'kind': 'computed', 'producer': (
               'quantum-feed crates/qf-data/pipeline/refdata-scripts/sector_etf_pit.py (qd/sector-etf fcdd336c4); owner quantum-data. '
               'sector_etf is always one of the 11 SPDR sector funds, never SPY. Index rows (basis capture) give the S&P 1500 '
               'GICS sector fund, captured from 2026-10-15 00:00 ET only; before that every row is moves_with; other tickers (and index tickers before their capture) get basis moves_with = the SPDR sector fund with the highest 60-session raw-return rolling_corr, '
               'rows only at corr >= 0.60; below the floor the ticker is ended (tombstone at superseded_utc, end_reason below_floor | '
               'left_universe | left_index) and not served. At the floor moves_with agrees with the index fund on 70.9% of index names '
               '(19,432 of 37,123 pairs); per fund XLE .964 XLK .926 XLP .909 XLU .831 XLRE .702 XLF .691 XLB .685 XLV .605 XLC .593 '
               'XLI .535 XLY .327.')},
           'planted_future': {'key': {'ticker': '__planted__'}},
           'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay'], 'mode': 'reference',
           'storage': {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/sector_etf_pit_v1'},
           'entity_col': 'ticker', 'source': {'endpoint': None, 'lane': None, 'class': 'derived'}})
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

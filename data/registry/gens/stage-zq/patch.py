#!/usr/bin/env python3
"""stage-zq: zq_fed_funds_futures_v1 (CBOT ZQ settlements per contract, Massive /futures/v1/aggs, 2024-12-19..; builder
builders/zq_fed_funds_futures_v1.py, mcp_polygon 13f937c) + aliases asof:MACRO:fed_funds_futures (month_index 1) and _m0/_m3/_m6/_m12,
col implied_rate (100 - settle). Stamping: available_at per row + avail_offset_s 60: fetch rows = fetch time; rule rows (history) =
D+1 06:00 ET, after this builder's own CronJob (05:30 ET Tue-Sat, ~8 min paced) -> rule never precedes our live serve (the form
quantum-reviewer signed for options_oi_underlying_v2, 085d441). pit_from 2024-12-19. Append-only -> revisions versioned.
quantum-navigator ASSIGN 12-18 16:32Z (fed_funds_futures / fed_futures / fed_rate_expectation / ffr_futures families). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'zq_fed_funds_futures_v1'; assert N not in old
SCHEMA = {'date': 'string', 'contract': 'string', 'contract_month': 'string', 'month_index': 'int64', 'settle': 'float64', 'implied_rate': 'float64',
          'open': 'float64', 'high': 'float64', 'low': 'float64', 'close': 'float64', 'volume': 'int64',
          'available_at': 'timestamp_us_utc', 'stamp': 'string', 'fetched_at': 'timestamp_us_utc', 'tenor': 'string'}
import pyarrow.parquet as pq
assert sorted(pq.read_schema(os.path.join(os.path.dirname(R), 'refdata', N + '.parquet')).names) == sorted(SCHEMA)
e = copy.deepcopy(next(d for d in ds if d['name'] == 'options_oi_underlying_v2'))
e.update(name=N, key=['date', 'contract'], entity_col='contract', schema=SCHEMA,
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_offset_s': 60},
         frontier={'kind': 'schedule', 'schedule': 'Tue-Sat 05:30 America/New_York (CronJob massive-zq-fed-funds-futures)'},
         revisions={'class': 'versioned', 'from': '2024-12-19'}, pit_from='2024-12-19',
         provenance={'kind': 'computed', 'producer': 'builders/zq_fed_funds_futures_v1.py (Massive GET /futures/v1/aggs/{ZQ<m><y>}?resolution=1session; '
                     'rows only once settlement_price is present) -> refdata/zq_fed_funds_futures_v1.parquet, append-only, first write kept. '
                     'implied_rate = 100 - settle. available_at: fetch rows = fetch time; rule rows (history) = D+1 06:00 ET, after the builder\'s 05:30 ET run. '
                     'History from 2024-12-19 (account futures history ~2 years). A session with no trade has no row for that contract.'},
         planted_future={'key': {'date': '2099-01-01', 'contract': '__planted__'}, 'payload': {'implied_rate': 1.0}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + N})
e.pop('value_kind', None)
ds.append(e); ds.sort(key=lambda d: d['name'])
for suf, mi in (('', 1), ('_m0', 0), ('_m3', 3), ('_m6', 6), ('_m12', 12)):
    k = f'asof:MACRO:fed_funds_futures{suf}'; assert k not in al
    al[k] = {'dataset': N, 'col': 'implied_rate', 'event_col': 'date', 'ticker_col': None, 'filter': {'tenor': f'm{mi}'},
             'note': f'CBOT ZQ implied average fed funds rate (100 - settle, %) for the contract {mi} month(s) after the session month; from 2024-12-19'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

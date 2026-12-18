#!/usr/bin/env python3
"""stage-halt: us_trading_halts (every US stock halt + LULD pause, Nasdaq Trader via apis us-trading-halts, 2006-01..; builder
builders/us_trading_halts.py daily, append-only) into the store, + aliases event:trading_halt / event:trading_halt_resume.
Stamping v2 (quantum-reviewer refused v1, 09cee59: available_at == halt_utc while our capture lags median 20.7 h): avail_col served_at
(builder stamps(), mcp_polygon builders/us_trading_halts.py): live rows max(halt_utc, captured_at), backfill rows the next New York day
12:00 ET (daily run 07:00 ET lands 07:1x-08:2x ET) + avail_offset_s 60. Resumption fields: field_avail -> resumption_served_at
(same rule on resumptionTrade_utc). Rows re-appended when resumption times change (same key, later captured_at): latest
per key, the resumption fields masked until their own time. Our capture lags the event ~21 h (daily run; first live capture
2026-10-19); the event stamp is the vendor's own, not modelled. evolver all-v36r event:trading_halt 167 rows.
quantum-navigator ASSIGN 12-18 16:32Z (Ben ask quantum-navigator/ac4). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'us_trading_halts'; assert N not in old
SRC = os.path.join(os.path.dirname(R), 'refdata', 'us_trading_halts.parquet')
import pyarrow.parquet as pq, pyarrow as pa
def t(x):
    if pa.types.is_timestamp(x): return f'timestamp_{x.unit}' + ('_utc' if x.tz else '')
    return {'large_string': 'string'}.get(str(x), str(x))
SCHEMA = {f.name: t(f.type) for f in pq.read_schema(SRC)}
RES = ['resumptionQuoteTime', 'resumptionTradeTime', 'resumptionQuote_utc', 'resumptionTrade_utc', 'resumption_available_at']
assert all(c in SCHEMA for c in RES + ['served_at', 'resumption_served_at', 'symbol', 'haltTime', 'reasonCode', 'halt_utc', 'available_at', 'captured_at', 'backfill']), SCHEMA
e = copy.deepcopy(next(d for d in ds if d['name'] == 'options_oi_underlying_daily_v1'))
e.update(name=N, owner='massive', publisher='massive', key=['symbol', 'haltTime', 'reasonCode'], event_time_col='halt_utc', entity_col='symbol',
         schema=SCHEMA,
         stamping={'asof_cadence': 'minute', 'avail_col': 'served_at', 'avail_offset_s': 60, 'latest_per': ['symbol', 'haltTime', 'reasonCode'],
                   'field_avail': {'^resumption': 'resumption_served_at'}},
         frontier={'kind': 'schedule', 'schedule': 'daily (k8s CronJob massive us_trading_halts, last 5 days re-pulled)'},
         revisions={'class': 'versioned', 'from': '2006-01-03'}, pit_from='2006-01-03',
         provenance={'kind': 'computed', 'producer': 'builders/us_trading_halts.py (apis us-trading-halts = Nasdaq Trader halt records) -> '
                     'refdata/us_trading_halts.parquet, append-only. served at served_at + 60 s (live rows max(halt_utc, captured_at), backfill rows next New York day 12:00 ET); '
                     'resumption fields at resumption_served_at + 60 s. TRAP: busy days (>500 halts: 2015-08-24, 2020-03) may miss rows (builder logs TRUNC); '
                     'backfill=True rows were captured later than their events (event stamps are the vendor\'s, not modelled); market mostly null before ~2020.'},
         planted_future={'key': {'symbol': '__planted__', 'haltTime': '2099-01-01 09:30:00', 'reasonCode': 'T1'}, 'payload': {'reasonCode': 'T1'}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + N})
e.pop('value_kind', None)
ds.append(e); ds.sort(key=lambda d: d['name'])
al['event:trading_halt'] = {'dataset': N, 'col': 'reasonCode', 'event_col': 'halt_utc', 'ticker_col': 'symbol',
    'note': 'one row per halt or LULD pause (reasonCode LUDP = LULD pause; T1/T12 news, T3 resume, M/M1 volatility, H10 SEC, MWC1 circuit breaker), 2006+; visible at served_at + 60 s (our capture: daily, ~21 h after the event)'}
al['event:trading_halt_resume'] = {'dataset': N, 'col': 'resumptionTrade_utc', 'event_col': 'resumptionTrade_utc', 'ticker_col': 'symbol',
    'note': 'resumption of trading after a halt/LULD pause; visible at resumption_served_at + 60 s; null until resolved'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

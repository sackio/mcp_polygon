#!/usr/bin/env python3
"""stage-oiv2 (on stage-halt): options_oi_underlying_v2 (Massive /options/v1/open-interest/underlying, all underlyings, 2022-09-01..,
builders/options_oi_underlying_v2.py, mcp_polygon 68fc3fd) into the store; asof:OPTIONS:open_interest_underlying / call_open_interest /
put_open_interest repointed from options_oi_underlying_daily_v1 (snapshot rows, from 2026-11-10) to it.
Stamping: available_at per row. stamp=fetch rows: max(D 08:00 ET, fetch time), real. stamp=rule rows (history, fetched after D):
D 10:00 ET by rule (v2: after this builder's own 09:10 ET run, quantum-reviewer 09cee59), served + avail_offset_s 60; evidence: vendor date-D totals equal our own 08:00 ET snapshot of date D (options_oi_underlying_daily_v1 source
snapshot, available_at = real capture landing) on 14 underlyings 12-10 (SPX/VIX/XLF exact, SPY +6, TSLA +1) and SPY 12-16..12-18 (+6);
those captures land 08:00:55..08:35:44 ET on all 29 days 11-10..12-18, so D 09:00 ET is after every observed publish.
pit_from 2022-09-01 asks quantum-reviewer to accept the rule stamp (quantum-navigator 12-18 16:36Z: yes, provided the reviewer accepts).
Append-only, first write kept -> revisions versioned. quantum-navigator ASSIGN 12-18 16:32Z. plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/gens/stage-halt/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in json.load(open(f'{R}/registry_v0.json'))['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'options_oi_underlying_v2'; assert N not in old
SCHEMA = {'date': 'string', 'underlying': 'string', 'call_oi': 'int64', 'put_oi': 'int64', 'total_oi': 'int64',
          'available_at': 'timestamp_us_utc', 'stamp': 'string', 'fetched_at': 'timestamp_us_utc'}
import pyarrow.parquet as pq
assert list(pq.read_schema(os.path.join(os.path.dirname(R), 'refdata', N + '.parquet')).names) == list(SCHEMA)
e = copy.deepcopy(next(d for d in ds if d['name'] == 'options_oi_underlying_daily_v1'))
e.update(name=N, schema=SCHEMA, stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_offset_s': 60},
         frontier={'kind': 'schedule', 'schedule': 'Mon-Fri 09:10 + 12:10 America/New_York (CronJob massive-options-oi-underlying-daily, step 2)'},
         revisions={'class': 'versioned', 'from': '2022-09-01'}, pit_from='2022-09-01',
         provenance={'kind': 'computed', 'producer': 'builders/options_oi_underlying_v2.py (Massive GET /options/v1/open-interest/underlying, one call per date) -> '
                     'refdata/options_oi_underlying_v2.parquet, append-only, first write kept. date D = OCC open interest from the close of session D-1 '
                     '(vendor date D == our 08:00 ET snapshot date D). available_at: stamp=fetch rows max(D 08:00 ET, fetch time); stamp=rule rows '
                     '(history first fetched after D) D 10:00 ET (the builder 09:10 ET run lands after its v1 step, 09:13:37 ET on 12-18); served +60 s. '
                     'Index tickers bare (SPX, VIX, NDX, RUT). 2022-10-03 vendor-empty. A date is written only at >=80% of the median row count of the last 20 dates.'},
         planted_future={'key': {'date': '2099-01-01', 'underlying': '__planted__'}, 'payload': {'total_oi': 1}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + N})
ds.append(e); ds.sort(key=lambda d: d['name'])
NOTE = ('options open interest summed over every contract on the underlying (all roots), OCC figure from the close of session D-1, '
        'public D ~08:00 ET; 2022-09-01..; index tickers bare (SPX)')
for n, c, what in (('open_interest_underlying', 'total_oi', 'calls + puts'), ('call_open_interest', 'call_oi', 'calls'), ('put_open_interest', 'put_oi', 'puts')):
    k = f'asof:OPTIONS:{n}'; assert al[k]['dataset'] == 'options_oi_underlying_daily_v1'
    al[k] = {'dataset': N, 'col': c, 'event_col': 'date', 'ticker_col': 'underlying', 'note': f'{what}: {NOTE}'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

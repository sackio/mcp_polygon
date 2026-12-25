#!/usr/bin/env python3
"""stage-dvwin: one table for the trade desks' strategies (quantum-navigator 57e18fe3, 50d6d9d9, 9a3ba46d; Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20):
dollar_volume_window_rank_pit_v1 (builders/dollar_volume_window_rank.py).
New entries only. revisions.from (FROM env) = the first day the refresh job keeps them current: earlier rows at their own available_at, later rows at the build floor.
Schemas are read from the files. BASE env = registry to apply on (default live)."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28')
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); tpl = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1')
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns]': 'timestamp_ns', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32', 'bool': 'bool'}
known = {t for d in ds for t in (d.get('schema') or {}).values()}
P = '2099-01-01T00:00:00Z'
N = {
 'dollar_volume_window_rank_pit_v1': dict(f='stage-dvwin', key=['ticker', 'date'], per=['ticker', 'date'], ev='date', pit='2015-12-01', inputs=['stock_day_aggs_unadj_pit_v1', 'ticker_snapshots_monthend', 'levinv_etfs_splice_v1', 'us_equity_rth_sessions_v1'], pk={'ticker': '__planted__', 'date': P},
   prod='data/registry/builders/dollar_volume_window_rank.py: per (date, ticker with a bar) the value (c * v of the first version of each unadjusted day bar, over the window), the bars used and the rank in three pools (cs, all, etf = plain ETFs) for median_20, median_60, mean_20, mean_252, week_sum, mean_63_month_end, median_20_month_end, median_12_month_end. Rank null = not in the pool or too few bars. available_at = max(latest visible_at of that date\'s bars, date + 1 day 00:00 America/New_York), because v counts trades to 20:00 ET while most bars are visible from 17:16 ET; window bars first seen after that latest visible_at count as missing.')}
for n, c in N.items():
    assert n not in old, n; sc = {f.name: TY[str(f.type)] for f in pq.read_schema(next(x for x in (f"{G}/out/{n}.parquet", os.environ.get('FULL', '/mnt/db/quantum/qf-data/asof/_stage/dnd-1225/dvw_final/dollar_volume_window_rank_pit_v1.parquet'), f"{G}/out/sample_2026.parquet") if os.path.exists(x)))}
    print(n, len(sc), 'columns; schema types not used elsewhere:', set(sc.values()) - known)
    e = copy.deepcopy(tpl); e.update(name=n, owner='quantum-data', schema=sc, key=c['key'], event_time_col=c['ev'], pit_from=c['pit'], provenance={'kind': 'derived_asof', 'inputs': c['inputs'], 'producer': c['prod']}, planted_future={'key': c['pk']})
    e['revisions'] = {'class': 'versioned', 'from': FROM}; e['stamping']['latest_per'] = c['per']; e['storage']['location'] = f'/mnt/db/quantum/qf-data/asof/{n}'
    e['frontier'] = {'kind': 'schedule', 'schedule': 'daily refresh by quantum-data', 'expected_gap_days': 5}
    e['market_wide_reason'] = 'one table for the whole market; the reader filters by its key columns'; ds.append(e)
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

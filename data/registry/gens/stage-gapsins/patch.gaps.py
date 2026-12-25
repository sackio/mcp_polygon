#!/usr/bin/env python3
"""stage-gaps: us_equity_open_gaps_pit_v1 + us_equity_open_0930_pit_v1 for strategies 9500077, 80, 102, 103 (thread-quantum-navigator-1 f0758d98; Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20). New entries only.
BASE env = registry to apply on (default live); OUT env = where the parquet is."""
import copy, json, os, sys, pyarrow.parquet as pq
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G)); FROM = os.environ.get('FROM', '2026-12-28')
OUT = os.environ.get('OUT') or f'{G}/out'
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); tpl = next(d for d in ds if d['name'] == 'dollar_volume_rank_pit_v1')
TY = {'timestamp[us]': 'timestamp[us]', 'timestamp[ns]': 'timestamp_ns', 'timestamp[ns, tz=UTC]': 'timestamp_ns_utc', 'timestamp[us, tz=UTC]': 'timestamp_us_utc', 'string': 'string', 'large_string': 'string', 'double': 'float64', 'int64': 'int64', 'int32': 'int32', 'bool': 'bool'}
known = {t for d in ds for t in (d.get('schema') or {}).values()}
P = '2099-01-01T00:00:00Z'
N = {
 'us_equity_open_gaps_pit_v1': dict(inputs=['stock_day_aggs_unadj_pit_v1', 'split_factors_pit_v1', 'dollar_volume_window_rank_pit_v1', 'ticker_snapshots_monthend', 'ticker_ref_snapshots', 'alpaca_assets_daily', 'us_stocks_sip/minute_aggs_v1'], key=['date', 'ticker'], per=['date', 'ticker'], ev='date', pit='2025-10-01', pk={'date': P, 'ticker': '__planted__'},
   prod="quantum-data crates/qf-data/pipeline/refdata-scripts/equity_open_gaps_pit.py: one row per (date, ticker) for every ticker with a bar in the previous session or a premarket bar that day, known 09:30:00 ET. prev_close, prev_volume = stock_day_aggs_unadj_pit_v1 of the previous session only, null without a bar in it; prev_basis assumed = we first held that session's bars after 09:30 ET though the vendor had published them the evening before (only session 2026-11-11). median_dollar_volume_20 = median_20 of dollar_volume_window_rank_pit_v1 at the previous session. split_ratio_today = shares after / before (spin-off factors included), 1 if none: prev_close / split_ratio_today compares with today's prices; split_basis assumed = split_factors_pit_v1 dates the split later than 09:30 ET that day. split_basis spinoff_assumed = the vendor's price factor for a spin-off (1000 or 100 to a whole number, 1.01 or more; 8 rows so far): it needs a market price for the spun-off shares, so it may use that same day's prices, and a live reader would have had ratio 1. type = the newest reference snapshot dated before the day; month-end snapshots are the vendor's answer for that date, first held 2026-11-02. pm_price = close of the last minute bar starting 04:00-09:24 ET; pm_high and pm_dollar_volume (sum of close x volume) over bars starting 04:00-09:29 ET; null without such a bar. easy_to_borrow = the broker's asset list last captured that day before 09:30 ET, held from 2026-10-22, null where none was held. Times are modelled from the minute each bar ends, as a replay reads bars; the rows of a day are built from its day files the next morning, so no live reader at 09:30 has them. Why a table: no source answers for the whole market as of a past minute, and the engine hears at most 64 tickers."),
 'us_equity_open_0930_pit_v1': dict(inputs=['us_stocks_sip/minute_aggs_v1'], key=['date', 'ticker'], per=['date', 'ticker'], ev='date', pit='2025-10-01', pk={'date': P, 'ticker': '__planted__'},
   prod='quantum-data crates/qf-data/pipeline/refdata-scripts/equity_open_gaps_pit.py: one row per (date, ticker) with a minute bar starting 09:30-09:34 ET: the open of the first one and its start, known when that minute ends. A ticker without such a bar has no row. Times are modelled from the minute each bar ends, as a replay reads bars; the rows of a day are built from its day files the next morning, so no live reader at 09:30 has them. Why a table: no source answers for the whole market as of a past minute, and the engine hears at most 64 tickers.'),
}
for n, c in N.items():
    assert n not in old, n; sc = {f.name: TY[str(f.type)] for f in pq.read_schema(f"{OUT}/{n}.parquet")}
    print(n, len(sc), 'columns; schema types not used elsewhere:', set(sc.values()) - known)
    e = copy.deepcopy(tpl); e.update(name=n, owner='quantum-data', schema=sc, key=c['key'], event_time_col=c['ev'], pit_from=c['pit'], provenance={'kind': 'derived_asof', 'producer': c['prod'], 'inputs': c['inputs']}, planted_future={'key': c['pk']})
    e['revisions'] = {'class': 'versioned', 'from': FROM}; e['stamping'] = {'asof_cadence': 'minute', 'avail_col': 'available_at', 'latest_per': c['per']}; e['storage']['location'] = f'/mnt/db/quantum/qf-data/asof/{n}'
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

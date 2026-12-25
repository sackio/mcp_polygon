#!/usr/bin/env python3
"""stage-insider: insider_net_flow_events_pit_v1 for strategy 9500020 (quantum-navigator 0095eddf; Ben #quantum-navigator 12-25 11:14; owner quantum-data, plan:P20). New entry only.
REGISTRY env = live registry dir; BASE = registry to apply on; OUT env = where the parquet is."""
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
 'insider_net_flow_events_pit_v1': dict(inputs=['sec_insider_nonderiv', 'stock_day_aggs_unadj_pit_v1', 'us_equity_rth_sessions_v1', 'sec_form4_acceptance_v1'], key=['ticker', 'filing_day', 'available_at'], per=['ticker', 'filing_day'], ev='filing_day', pit='2006-01-03', pk={'ticker': '__planted__', 'filing_day': P, 'available_at': P},
   prod="quantum-data crates/qf-data/pipeline/refdata-scripts/insider_net_flow_pit.py: one row per (ticker, filing_day) with an open-market purchase (P) or sale (S) in an original Form 4 (no 4/A). buy_usd, sell_usd = sum of shares x price, 0 when that side has none; lots equal in (accession, trans_date, code, shares, price) count once; a lot with a flagged price keeps the row and adds no dollars. ticker = as filed, cleaned of exchange prefixes and brackets. adv_session = the last regular session on or before filing_day; close_raw = its unadjusted close, null without a bar in it; adv21 = mean of unadjusted close x volume over the bars in the 21 sessions ending there, null under 15 (adv21_sessions). No row for a ticker with no bar in those 21 sessions. available_at = the latest of filing_day + 1 day 00:00 America/New_York, EDGAR acceptance + 5 min where held, adv_session + 1 day 00:00 (its volume counts trades to 20:00 ET), and the first sight of that session's bars, so a row holds the whole day's filings. known_basis modelled = that rule; capture = a filing of that day reached us later: a new row with the new totals and the time we first held them, the older row kept. Rows of a day are built the next weekday morning after the Form 4 table's 06:00 ET refresh. Bars before 2015-12-01 come from the same dataset's files, which its store does not serve. Why a table: no source answers for the whole market's Form 4 dollars and average volume as of a past moment."),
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

#!/usr/bin/env python3
"""Signed gen (12-07): NEW ratios_pit_v1 (storage file = source; 13 asof:FUNDAMENTAL ratio aliases) (quantum-data p18c, builder quantum-feed@47b815156 refdata-scripts/ratios_pit.py) with
params {max_filing_age_days: 450} (navigator 54852b88; the builder reads it from this entry and refuses without it).
Serving (unsigned): mode reference, entity_col ticker, storage file = the source until the versions store exists. Built on gens/stage-br (breaks + dense, signed
quantum-reviewer@38d679a, unpublished) and refreshes fundamentals_asfiled_v1's producer sha f308da1a9 -> c332c10d9.
Schema quantum-feed@c332c10d9 (qd/ratios-pit: params, breaks, frontier.dense). Usage: QF_PIPELINE=<pipeline> BASE=<reg> patch.py. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
f = by['fundamentals_asfiled_v1']['provenance']; f['producer'] = f['producer'].replace('@f308da1a9', '@c332c10d9')
N = 'ratios_pit_v1'; assert N not in by
num = ['close', 'shares', 'mcap', 'n_cs_tickers', 'float_shares_est', 'n_div', 'book', 'net_income_ttm', 'revenue_ttm', 'total_assets', 'total_debt',
       'diluted_wavg_shares', 'revenue_ttm_ya', 'eps_ttm_ya', 'dividend_cash', 'short_interest', 'pe', 'ps', 'pb', 'book_to_market', 'roe', 'roa',
       'debt_to_equity', 'profit_margin', 'dividend_yield', 'revenue_growth', 'eps_growth', 'short_interest_pct_float']
sch = {'ticker': 'string', 'date': 'date', 'cik': 'string', 'available_basis': 'string', 'accn': 'string', 'form': 'string', 'period_end': 'date',
       'fund_avail': 'int64', 'si_settlement': 'date', 'book_basis': 'string', 'mcap_basis': 'string', 'eps_basis': 'string', 'visible_utc': 'int64'}
sch.update({c: 'double' for c in num})
e = {'name': N, 'publisher': 'quantum-data', 'owner': 'quantum-data', 'key': ['ticker', 'date'], 'event_time_col': 'date',
     'stamping': {'asof_cadence': 'minute', 'avail_col': 'visible_utc', 'avail_unit': 'ns', 'latest_per': ['ticker', 'date']},
     'frontier': {'kind': 'schedule', 'schedule': 'Mon-Fri 07:40 America/New_York', 'dense': True},
     'revisions': {'class': 'versioned', 'from': '2026-11-27'}, 'pit_from': '2015-01-10', 'as_known_from': '20150110',
     'params': {'max_filing_age_days': 450},
     'provenance': {'kind': 'computed', 'producer': 'quantum-feed refdata-scripts/ratios_pit.py @47b815156 (newest-period filing selection) from the as-of stores only: mcap_daily_pit_v1 (spine; entity shares x class close), '
        'fundamentals_asfiled_v1 (latest filing visible by D 16:00 ET, stale past params.max_filing_age_days; year-ago TTM as first filed), dividends_pit_v1 + split_factors_pit_v1 '
        '(trailing-365d regular cash per share on D\'s share basis), short_interest_pit_v1. book = stockholders_equity, else assets - liabilities (book_basis). '
        'visible_utc = max over every input row used; available_basis = the mcap row\'s: modelled before 2026-11-27 (replay under the mcap modelled licence), measured after.'},
     'planted_future': {'key': {'ticker': '__planted__', 'date': '2099-01-01T00:00:00Z'}}, 'stores': [{'store': 'longterm', 'retention_days': None}],
     'modes': ['live', 'replay'], 'schema': sch,
     'mode': 'reference', 'entity_col': 'ticker', 'value_kind': {c: 'number' for c in num}, 'storage': {'format': 'file', 'location': '/mnt/nas/data/quantum/refdata/ratios_pit_v1', 'glob': '*.parquet'}}   # source <year>.parquet; the versions store replaces this once built (unsigned)
ds.append(e)
for c in ('pe', 'ps', 'pb', 'roe', 'roa', 'debt_to_equity', 'dividend_yield', 'dividend_cash', 'profit_margin', 'book_to_market', 'revenue_growth', 'eps_growth', 'short_interest_pct_float'):
    al['asof:FUNDAMENTAL:' + c] = {'dataset': N, 'col': c, 'event_col': None, 'ticker_col': 'ticker'}
al = dict(sorted(al.items()))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\t{'changed' if d['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

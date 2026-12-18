#!/usr/bin/env python3
"""stage-13f: sec_13f_institutional_v1 (13F-HR institutional ownership per ticker per quarter, 2013-06-30..; builder
builders/sec_13f_institutional_v1.py, mcp_polygon 8b4e97b) + aliases asof:FUNDAMENTAL:institutional (inst_own_pct) and
institutional_ownership_pct / _holders / _shares / _holders_change / _shares_change; + ZQ aliases asof:MACRO:fed_futures,
fed_rate_expectation, fedfunds_futures, ffr_futures, fed_odds, fed_funds_prob (zq_fed_funds_futures_v1 m1 implied_rate; aliases only). Stamping: available_at per row + avail_offset_s 60:
deadline = period_end + 45 days rolled to the next XNYS business day (SEC rolls weekend/holiday deadlines); available_at = deadline + 1 day
12:00 ET. Only filings filed on or before the deadline are counted, sec_13f_daily (06:10 ET daily) has them by deadline+1 06:50 ET and this
builder (08:30 ET daily) lands by ~08:40 ET -> the stamp never precedes our own live serve. pit_from = first available_at date.
Rebuilt in full daily; a quarter's row changes only if SEC restates a counted filing -> revisions versioned.
quantum-navigator ASSIGN 12-18 16:32Z (asof:FUNDAMENTAL:institutional family, 47 rows). plan:P20"""
import json, os, sys, copy
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
N = 'sec_13f_institutional_v1'; assert N not in old
SCHEMA = {'ticker': 'string', 'cusip': 'string', 'period_end': 'string', 'deadline': 'string', 'n_holders': 'int64', 'inst_shares': 'int64',
          'inst_value_usd': 'int64', 'shares_outstanding': 'float64', 'inst_own_pct': 'float64', 'd_inst_shares': 'int64', 'd_n_holders': 'int64',
          'available_at': 'timestamp_us_utc'}
import pyarrow.parquet as pq
P = os.path.join(os.path.dirname(R), 'refdata', N + '.parquet')
assert sorted(pq.read_schema(P).names) == sorted(SCHEMA)
pit = str(pq.read_table(P, columns=['available_at']).column(0).to_pandas().min().tz_convert('America/New_York').date())
e = copy.deepcopy(next(d for d in ds if d['name'] == 'options_oi_underlying_v2'))
e.update(name=N, key=['period_end', 'ticker'], entity_col='ticker', schema=SCHEMA,
         stamping={'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_offset_s': 60},
         frontier={'kind': 'schedule', 'schedule': 'daily 08:30 America/New_York (CronJob massive-sec-13f-institutional)'},
         revisions={'class': 'versioned', 'from': pit}, pit_from=pit,
         provenance={'kind': 'computed', 'producer': 'builders/sec_13f_institutional_v1.py (SEC 13F-HR information tables via refdata/sec_13f_holdings, '
                     'refreshed by sec_13f_daily 06:10 ET) -> refdata/sec_13f_institutional_v1.parquet, rebuilt in full daily. Per manager and quarter the '
                     'latest original 13F-HR filed on or before the deadline (period_end + 45 days rolled to the next XNYS business day); amendments and '
                     'late filers excluded; share positions only. CUSIP -> ticker via cusip_ticker_ftd_v1. inst_own_pct = 100 * inst_shares / '
                     'shares_outstanding (fundamentals_pit_v1 as of available_at; null for multi-class issuers, unknown shares, or ratio > 300%). '
                     'available_at = deadline + 1 day 12:00 ET.'},
         planted_future={'key': {'period_end': '2099-12-31', 'ticker': '__planted__'}, 'payload': {'inst_own_pct': 1.0}},
         storage={'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/' + N})
e.pop('value_kind', None)
ds.append(e); ds.sort(key=lambda d: d['name'])
for k, col, note in (('institutional', 'inst_own_pct', 'institutional (13F) ownership, % of shares outstanding'),
                     ('institutional_ownership_pct', 'inst_own_pct', 'institutional (13F) ownership, % of shares outstanding'),
                     ('institutional_holders', 'n_holders', 'number of 13F managers holding the stock'),
                     ('institutional_shares', 'inst_shares', 'shares held by 13F managers'),
                     ('institutional_holders_change', 'd_n_holders', 'quarter-over-quarter change in 13F holder count'),
                     ('institutional_shares_change', 'd_inst_shares', 'quarter-over-quarter change in 13F-held shares')):
    a = f'asof:FUNDAMENTAL:{k}'; assert a not in al
    al[a] = {'dataset': N, 'col': col, 'event_col': 'period_end', 'ticker_col': 'ticker',
             'note': f'{note}; quarterly, visible the day after the 13F deadline 12:00 ET; from 2013-06-30 quarter'}
for k in ('fed_futures', 'fed_rate_expectation', 'fedfunds_futures', 'ffr_futures', 'fed_odds', 'fed_funds_prob'):   # more evolver names for the ZQ family
    a = f'asof:MACRO:{k}'; assert a not in al
    al[a] = {'dataset': 'zq_fed_funds_futures_v1', 'col': 'implied_rate', 'event_col': 'date', 'ticker_col': None, 'filter': {'tenor': 'm1'},
             'note': 'CBOT ZQ implied average fed funds rate (100 - settle, %) for next month' + (
                 '; a RATE, not a probability: derive odds against the current target range' if 'odds' in k or 'prob' in k else '') + '; from 2024-12-19'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation'], 'pit_from', pit); print(open(f'{G}/entries_to_sign.tsv').read())

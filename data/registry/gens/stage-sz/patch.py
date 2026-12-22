#!/usr/bin/env python3
"""stage-sz (on stage-sf 436f1089a712): (1) ticker_sector_pit_v1 + etf_stated_size (quantum-data 39ed654a, for Symphony's size
letters): small | mid | large | micro, the one size an ETF's name states; the rule table is this entry's signed params etf_size_<size>
(cap words + the index families whose membership rule is size), read by builders/cs_universe_sector_v1.py, never a constant there.
(2) levinv_map_pit_v1 + underlying_basis, underlying_index (quantum-data f7dd4343).
(3) NEW vx_futures_daily_pit_v1 (quantum-data 75b8bd5f, navigator 68c3038d): vx_futures_daily_v2 rows + available_at (trade_date
17:00 ET), fetched_at, available_basis captured | backfill (all 60,371 rows backfill: v2 was fetched in one pass 2026-10-28).
revisions.from 2026-10-28 = capture start, so the door serves the backfill at its own available_at. Key (trade_date, contract, expiry).
plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('436f1089a712'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1'); assert 'etf_stated_size' not in e['schema']
s = dict(e['schema']); s['etf_stated_size'] = 'string'; e['schema'] = s
e['params'] = dict(e.get('params') or {}, **{
    'etf_size_micro': r'\bmicro[- ]?cap\b',
    'etf_size_small': r'\bsmall[- ]?cap\b|\brussell 2000\b|\bs&p small[- ]?cap 600\b',
    'etf_size_mid': r'\bmid[- ]?cap\b|\bs&p mid[- ]?cap 400\b',
    'etf_size_large': r'\b(large|mega)[- ]?cap\b|\brussell 1000\b|\brussell top 200\b|\bs&p 500\b|\bs&p 100\b'})
e['provenance'] = dict(e['provenance'], producer=e['provenance']['producer'] + (
    "; etf_stated_size (quantum-data 39ed654a): small | mid | large | micro, the one size the ETF's name states by params etf_size_<size> "
    "(cap words micro/small/mid/large/mega-cap; Russell 2000 and Microcap, Russell Midcap, Russell 1000 and Top 200, S&P SmallCap 600, "
    "S&P MidCap 400, S&P 500 and 100; CRSP/MSCI US Small/Mid/Large Cap by the cap words), case-insensitive; none, two sizes or levinv -> "
    "null; rows and stamps as etf_stated_factor"))
v = next(d for d in ds if d['name'] == 'levinv_map_pit_v1'); assert 'underlying_index' not in v['schema']
sc = {}
for k, t in v['schema'].items():
    sc[k] = t
    if k == 'underlying_ticker': sc['underlying_basis'] = 'string'; sc['underlying_index'] = 'string'
v['schema'] = sc
v['provenance'] = dict(v['provenance'], producer=v['provenance']['producer'] + (
    "; no name token -> the name's company (quantum-data f7dd4343): the name minus issuer/wrapper/leverage words, equal to a listed "
    "issuer's name minus its corporate suffix in ticker_details_pit_v1 (CS/ADRC, market cap >= 1e9, names visible from 2025-11-28; one "
    "issuer, share classes by best fit), with returns |corr| >= 0.98; underlying_basis name_token | name_company | null; underlying_index "
    "= that residual when no underlying_ticker (SOXL: Semiconductor, with proxy SOXX), null for not_levinv"))
if 'ticker_details_pit_v1' not in v['provenance'].get('inputs', []):
    v['provenance'] = dict(v['provenance'], inputs=list(v['provenance'].get('inputs', [])) + ['ticker_details_pit_v1'])
assert not any(d['name'] == 'vx_futures_daily_pit_v1' for d in ds)
cb = next(d for d in ds if d['name'] == 'cboe_vx_history_pre2013')
vs = {'trade_date': 'timestamp[ns]', 'contract': 'string', 'open': 'float64', 'high': 'float64', 'low': 'float64', 'close': 'float64',
      'settle': 'float64', 'change': 'float64', 'volume': 'int64', 'efp': 'int64', 'open_interest': 'int64', 'expiry': 'timestamp[ns]',
      'is_monthly': 'bool', 'price_rescaled': 'bool', 'source': 'string', 'dte': 'int64', 'available_at': 'timestamp_ns_utc',
      'fetched_at': 'timestamp_ns_utc', 'available_basis': 'string'}
K = ['trade_date', 'contract', 'expiry']
ds.append({'name': 'vx_futures_daily_pit_v1', 'publisher': 'massive', 'owner': 'massive', 'schema': vs, 'key': K,
           'event_time_col': 'trade_date', 'stamping': {'asof_cadence': 'daily', 'avail_col': 'available_at', 'latest_per': K},
           'frontier': {'kind': 'schedule', 'schedule': 'none (one-pass backfill 2026-10-28; refresh on demand)'},
           'revisions': {'class': 'immutable', 'from': '2026-10-28'}, 'pit_from': '2004-03-26',
           'provenance': {'kind': 'computed', 'inputs': ['vx_futures_daily_v2'], 'producer': (
               'builders/vx_futures_daily_pit_v1.py over refdata/vx_futures_daily_v2.parquet (builders/vx_futures_archive.py: Cboe CFE archive '
               'CFE_<M><YY>_VX.csv before 2013-05-20, Cboe historical data from then). available_at = trade_date 17:00 ET (INFERRED: settles '
               'post after the close). fetched_at = source file write time. available_basis = captured when fetched_at <= available_at + 1 day, '
               'else backfill. Prices before 2007-03-26 divided by 10 (price_rescaled). Weeklies from 2015; a weekly and its month\'s monthly '
               'share a contract label. open_interest is the prior session\'s (end-of-D OI posts D+1), null on a contract\'s first row. 2 identical v2 rows dropped. Pre-2013 rows overlap cboe_vx_history_pre2013 (same archive).')},
           'planted_future': {'key': {'trade_date': '2099-01-01T00:00:00Z', 'contract': '__planted__', 'expiry': '2099-01-01T00:00:00Z'}},
           'stores': cb['stores'], 'modes': ['live', 'replay'], 'mode': 'reference',
           'storage': {'format': 'versions', 'location': '/mnt/db/quantum/qf-data/asof/vx_futures_daily_pit_v1'},
           'market_wide': True, 'source': {'endpoint': None, 'lane': None, 'class': 'third_party'}})
ds.sort(key=lambda d: d['name'])
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())

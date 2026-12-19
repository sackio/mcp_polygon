#!/usr/bin/env python3
"""options_contracts_tape: contract sizes for 2026-12-01..12-03, before the first whole-list on-D capture (12-04), for the
underlyings quantum-navigator listed (ATC 3ba10b92). Ruling quantum-reviewer@3163e5c (2026-12-19), plan:P20.
Which contracts exist comes from the OPRA tape (day_aggs trades, stamped on their day), never from the vendor as_of list (refused,
3bc5964; _fallback_hold.json stays). Contract terms are the vendor's as_of=D values, pulled 2026-12-04.
visible_at, per row of as_of D:
  standard, first 2026 trade before D   D 00:00 ET
  standard, first trade on D            D+1 00:00 ET
  adjusted (root ends in a digit, or size != 100, or additional_underlyings)   pulled_at + 60 s
A contract gets a row on the first D where the tape has it, and again on a later D if its terms changed.
Lookup by ticker only: not a chain or a universe; a contract with no row has no size (never a default of 100).
Out: refdata/options_contracts/_tape/rows.parquet, read by options_contracts_asof_v1.py.  Usage: options_contracts_tape.py [--check]
Env: REFDATA, TAPE, UNDERLYINGS override the inputs."""
import glob, os, re, sys
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
R = os.environ.get('REFDATA', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/')
O = R + 'options_contracts/'; OUT = O + '_tape/rows.parquet'
TAPE = os.environ.get('TAPE', '/mnt/store/zpolygon/us_options_opra/day_aggs_v1/')
UND = os.environ.get('UNDERLYINGS', O + '_tape/underlyings.txt')
DAYS = ['2026-12-01', '2026-12-02', '2026-12-03']
F = ['underlying_ticker', 'contract_type', 'expiration_date', 'strike_price', 'exercise_style', 'shares_per_contract', 'primary_exchange', 'cfi']
et = lambda s: pd.to_datetime(s).dt.tz_localize('America/New_York').dt.tz_convert('UTC').astype('datetime64[us, UTC]')
def adjusted(d): return d.ticker.str.match(r'^O:[A-Z.]*\d\d{6}[CP]\d{8}$') | (d.shares_per_contract != 100) | d.additional_underlyings.notna()
def want(d):
    v = et(d.as_of).where(d.first_trade < d.as_of, et((pd.to_datetime(d.as_of) + pd.Timedelta(days=1)).dt.strftime('%Y-%m-%d')))
    return v.where(~adjusted(d), (pd.to_datetime(d.pulled_at, utc=True) + pd.Timedelta(seconds=60)).astype('datetime64[us, UTC]'))
if '--check' in sys.argv:
    d = pd.read_parquet(OUT)
    assert not d.duplicated(['ticker', 'as_of']).any() and d.shares_per_contract.notna().all() and set(d.as_of) <= set(DAYS)
    assert (d.first_trade <= d.as_of).all(), 'a contract with no trade by its day'
    assert (d.visible_at == want(d)).all() and (d.visible_at > et(d.first_trade)).all(), 'visible on or before the first trade day open'
    a = adjusted(d); assert (d.visible_at[a] >= pd.Timestamp('2026-12-04', tz='UTC')).all()
    print('tape check PASS', len(d), 'adjusted', int(a.sum())); raise SystemExit(0)
import duckdb
fs = sorted(f for f in glob.glob(TAPE + '2026/*/*.parquet') if os.path.basename(f)[:10] <= DAYS[-1])
if len(fs) != 232: sys.exit(f'FAIL {len(fs)} tape days, expected 232 (2026-01-02..2026-12-03)')
con = duckdb.connect(config={'threads': 4, 'memory_limit': '3GB', 'temp_directory': '/tmp/duck_oct'})
first = con.execute("select ticker, min(substr(regexp_extract(filename,'[^/]+$'),1,10)) as first_trade from read_parquet(?,filename=true) group by 1", [fs]).df()
U = [x.strip() for x in open(UND) if x.strip()]; out = []; prev = None
for D in DAYS:
    p = [f for f in (O + f'as_of={D}/underlying={u}.parquet' for u in U) if os.path.exists(f)]
    if len(p) < 1600: sys.exit(f'FAIL {D}: only {len(p)} underlying files')
    with ThreadPoolExecutor(16) as e: x = pd.concat(list(e.map(pd.read_parquet, p)), ignore_index=True)
    if (x.groupby('ticker').shares_per_contract.nunique() > 1).any(): sys.exit(f'FAIL {D}: one ticker, two sizes')
    x = x.drop_duplicates('ticker').merge(first, on='ticker'); x = x[x.first_trade <= D].assign(as_of=D)
    sig = pd.util.hash_pandas_object(x[F].astype('string').fillna('\0').astype(object), index=False).values; k = x.assign(sig=sig)
    if prev is not None:
        j = k.merge(prev, on='ticker', how='left', suffixes=('', '_p')); k = j[j.sig != j.sig_p].drop(columns='sig_p')
    out.append(k); new = x.assign(sig=sig)[['ticker', 'sig']]; prev = new if prev is None else pd.concat([prev[~prev.ticker.isin(new.ticker)], new])
o = pd.concat(out, ignore_index=True)
o['visible_at'] = want(o); o['stamp'] = 'MODELLED'; o['basis'] = 'opra_tape_listed'; o['tag'] = 'REST-ASOF-UNVERIFIED'
o = o[['ticker', 'as_of'] + F + ['additional_underlyings', 'first_trade', 'pulled_at', 'visible_at', 'stamp', 'basis', 'tag']]
os.makedirs(os.path.dirname(OUT), exist_ok=True); o.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
print('tape rows', len(o), o.groupby('as_of').size().to_dict(), 'visible', o.visible_at.value_counts().sort_index().to_dict())

"""Planted rows for the bellwether book visible_at rule (quantum-reviewer 11-22 15:26 ET, probe r15_book_clock @ 94b40f6).
Reads the LIVE catalog entry, so it fails if the registry row drifts from the ruling.  python3 data/registry/tests/test_bellwether_book_visible.py"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import pandas as pd
from visible import visible_at

ms = lambda s: int(pd.Timestamp(s, tz='UTC').value // 1_000_000)
N = pd.NA

def kalshi():
    df = pd.DataFrame({
        'market_id':   ['KXBTC15M-26OCT151500-15', 'KXINXU-26OCT15H1300-T7879', 'KXBTC15M-26AUG311500-15', 'KXINXU-26OCT15H1300-T1', 'KXINXU-26NOV20-T1', 'KXARTIST-X26DEC31-950.0M'],
        'ts':          [ms('2026-10-15 15:00:05'), ms('2026-10-15 15:00:05'), ms('2026-08-31 15:00:05'), ms('2026-10-15 15:00:05'), ms('2026-11-20 15:00:05'), ms('2026-10-15 15:00:05')],
        'ts_received': [N, N, N, ms('2026-10-15 15:00:04'), N, N],
        'recv_ts':     [N, N, N, N, ms('2026-11-20 15:00:06'), N]}).astype({'ts_received': 'Int64', 'recv_ts': 'Int64'})
    v = visible_at('bellwether_kalshi_book', df)
    exp = ['2026-10-15 15:00:05', None, None, '2026-10-15 15:00:04', '2026-11-20 15:00:06', None]
    names = ['15M no stamps -> ts', 'non-15M no stamps -> hidden', '08-31 15M no stamps -> hidden',
             'ts_received -> shown on it', 'recv_ts only -> shown on it', 'market ending in M, not a 15M series -> hidden']
    return v, exp, names

def poly():
    df = pd.DataFrame({'market_id': ['a', 'b'], 'ts': [ms('2026-10-15 15:00:00'), ms('2026-10-15 15:00:00')],
                       'ts_received': [ms('2026-10-15 15:00:02'), N]}).astype({'ts_received': 'Int64'})
    return visible_at('bellwether_polymarket_book', df), ['2026-10-15 15:00:02', None], ['ts_received -> shown on it', 'no ts_received -> hidden (no ts fallback)']

bad = 0
for ds, (v, exp, names) in (('kalshi', kalshi()), ('polymarket', poly())):
    for got, want, n in zip(v, exp, names):
        ok = (pd.isna(got) and want is None) or (want is not None and pd.notna(got) and got >= pd.Timestamp(want, tz='UTC') and got <= pd.Timestamp(want, tz='UTC') + pd.Timedelta('1s'))
        bad += not ok; print('PASS' if ok else 'FAIL', ds, n, got)
sys.exit(1 if bad else 0)

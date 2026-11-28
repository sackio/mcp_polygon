#!/usr/bin/env python3
"""load('stock_day_aggs_adj', asof=T) never returns a row rewritten after T (quantum-navigator / quantum-data 11-28, plan:P7).
The live file stock_day_aggs_adj.parquet was rewritten 11-27 17:27 from day_aggs_finalize (vendor final_v1 bars, 11-26 07:17Z
backfill of 5,845 sessions). The as-of reader does not open it: it reads stock_day_aggs_unadj_pit_v1 (one row per version,
visible_utc) re-adjusted with the splits visible at T (visible.adjusted_asof). Case: A 2026-11-16, first print captured
11-16 ~17:30 ET (v 1,753,545) and vendor final visible 11-17 01:00 ET (v 1,825,513).
Usage: python3 tests/test_adj_asof_rewrite.py   (exit 0 = pass)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import load

def row(asof):
    d = load.load('stock_day_aggs_adj', cols=['date', 'ticker', 'c', 'v', 'c_adj', 'v_adj'], filters=[('ticker', '=', 'A')], asof=asof)
    r = d[d.date.astype(str).str[:10] == '2026-11-16']
    return None if r.empty else r.iloc[0]

cases = [('2026-11-16T16:00:00-05:00', None),          # before the first print: not visible
         ('2026-11-16T20:00:00-05:00', 1753545),       # first print only; the final (rewrite) is not visible yet
         ('2026-11-17T12:00:00-05:00', 1825513)]       # final visible from 11-17 01:00 ET
bad = 0
for t, want in cases:
    r = row(t)
    got = None if r is None else round(float(r['v']))
    ok = (got is None) if want is None else (got is not None and abs(got - want) <= 1 and abs(float(r['v_adj']) - float(r['v'])) < 1e-6)
    print('PASS' if ok else 'FAIL', t, 'v', got, 'want', want)
    bad += not ok
sys.exit(1 if bad else 0)

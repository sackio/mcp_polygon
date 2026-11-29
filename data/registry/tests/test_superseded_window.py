#!/usr/bin/env python3
"""load(..., asof=t) serves a versioned row only while visible_utc <= t < coalesce(superseded_utc, retracted_utc)
(quantum-navigator 11-29 7cc8393b, massive/pa5 + pa8, plan:P1). Gate for quantum-data's stock_day_aggs_unadj_pit_v1 restamp:
modelled rows get superseded_utc / retracted_utc and a replacement row is appended.

A synthetic copy of the lane (two per-year files, only the older one carrying the close columns, as the restamp writes them)
is read through the real load() with the real catalog rule of stock_day_aggs_unadj_pit_v1. Each case is read twice: with a
column projection (the path desks use) and without one.
RED on the pre-fix code (load.py at 8a5a826): the projected read drops superseded_utc / retracted_utc on a directory lane, so
the superseded row and its replacement both pass and latest_per keeps whichever is stamped later; and retracted_utc was not
honoured at all. A retracted row is never served (quantum-reviewer 36cbbb12).
Usage: python3 tests/test_superseded_window.py   (exit 0 = pass)"""
import os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import load

N = 'stock_day_aggs_unadj_pit_v1'


def ns(s):
    return int(pd.Timestamp(s, tz='America/New_York').tz_convert('UTC').value)


old = pd.DataFrame([
    # A: modelled row restamped EARLIER (old D+2 03:45, new D+1 14:55:59); old closed at the new stamp -> old never in force
    dict(date='2010-01-04', ticker='A', c=1.0, visible_utc=ns('2010-01-06 03:45'), superseded_utc=ns('2010-01-05 14:55:59'), retracted_utc=None),
    dict(date='2010-01-04', ticker='A', c=2.0, visible_utc=ns('2010-01-05 14:55:59'), superseded_utc=None, retracted_utc=None),
    # B: row replaced LATER (revision): old in force until 01-06 21:00, replacement from then
    dict(date='2010-01-04', ticker='B', c=10.0, visible_utc=ns('2010-01-04 21:00'), superseded_utc=ns('2010-01-06 21:00'), retracted_utc=None),
    dict(date='2010-01-04', ticker='B', c=11.0, visible_utc=ns('2010-01-06 21:00'), superseded_utc=None, retracted_utc=None),
    # C: retracted (superseded_utc NULL): never served, at any t (quantum-reviewer 36cbbb12: serving it over [available, retracted)
    #    is look-ahead in replay)
    dict(date='2010-01-04', ticker='C', c=5.0, visible_utc=ns('2010-01-05 09:00'), superseded_utc=None, retracted_utc=ns('2010-01-07 09:00')),
    dict(date='2010-01-04', ticker='D', c=7.0, visible_utc=ns('2010-01-05 09:00'), superseded_utc=ns('2010-01-05 09:00'), retracted_utc=ns('2010-01-28 09:00')),
])
new = pd.DataFrame([dict(date='2026-01-02', ticker='A', c=3.0, visible_utc=ns('2026-01-03 14:55:59'))])   # newer file: no close columns

cases = [  # (asof ET, ticker, expected c or None)
    ('2010-01-05 12:00', 'A', None), ('2010-01-05 15:30', 'A', 2.0), ('2010-01-08 12:00', 'A', 2.0),
    ('2010-01-05 12:00', 'B', 10.0), ('2010-01-06 20:59', 'B', 10.0), ('2010-01-06 21:01', 'B', 11.0),
    ('2010-01-04 20:00', 'C', None), ('2010-01-06 12:00', 'C', None), ('2010-01-07 12:00', 'C', None),
    # D: retracted the quantum-data way (superseded_utc = its own available): never served
    ('2010-01-06 12:00', 'D', None),
]

with tempfile.TemporaryDirectory() as d:
    for k in ('visible_utc', 'superseded_utc', 'retracted_utc'):
        if k in old: old[k] = old[k].astype('Int64')
    old.to_parquet(os.path.join(d, '2010.parquet'), index=False)
    new.to_parquet(os.path.join(d, '2026.parquet'), index=False)
    load.path = lambda name, _p=load.path: d if name.rstrip('/') == N else _p(name)
    bad = 0
    for cols in (['date', 'ticker', 'c'], None):
        for t, tk, want in cases:
            x = load.load(N, cols=cols, filters=[('ticker', '=', tk)], asof=t)
            x = x[x.date.astype(str).str[:10] == '2010-01-04']
            got = sorted(x.c.tolist())
            ok = got == ([] if want is None else [want])
            bad += not ok
            print('PASS' if ok else 'FAIL', 'cols' if cols else 'all ', t, tk, 'got', got, 'want', want)
sys.exit(1 if bad else 0)

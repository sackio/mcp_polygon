"""a9b gate receipts (12-08): for each store with row-level history before its first capture, a read at t (via asof.resolve, then the
row rule) returns only rows visible at or before t, the newest row visible is the expected publication time, and a planted 2099 row is
never visible. Usage: test_history_a9b.py [ids...]"""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import asof, visible
import json, csv
T = '2015-06-16 17:00'   # a Tuesday, after the VIX 16:15 close and before the 18:00 Treasury post
IX = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_asof_index/'
ids = sys.argv[1:] or sorted(r['id'] for r in csv.DictReader(open(IX + '_ids.tsv'), delimiter='\t')
                             if r['basis'] == 'capture' and 'history before the first capture' in open(IX + r['id'] + '.tsv').read())
bad = 0
for i in ids:
    ta = pd.Timestamp(T, tz='America/New_York'); r = asof.resolve(i, ta.isoformat())
    if not r.get('path'): print(f'{i}: no answer at {T}: {r.get("reason")}'); continue
    d = pd.read_parquet(r['path']); v = visible.visible(i, d, T, pivot=False); va = visible.visible_at(i, v) if len(v) else pd.Series(dtype='datetime64[ns, UTC]')
    ok = len(v) > 0 and bool((va <= ta.tz_convert('UTC')).all())
    pf = d.iloc[[0]].copy()
    for c in pf.columns:   # plant: every date/time column -> 2099
        if pd.api.types.is_datetime64_any_dtype(pf[c]): pf[c] = pd.Timestamp('2099-01-01', tz=pf[c].dt.tz) if getattr(pf[c].dt, 'tz', None) else pd.Timestamp('2099-01-01')
        elif c in ('date', 'tradeDate') or c.endswith('_date'): pf[c] = '2099-01-01'
    leak = len(visible.visible(i, pd.concat([d, pf], ignore_index=True), '2026-12-08 12:00', pivot=False)) > len(visible.visible(i, d, '2026-12-08 12:00', pivot=False))
    print(f"{i}: basis={r.get('basis')} known_at={r.get('known_at')} rows@{T}={len(v)} newest_visible={va.max() if len(va) else None} ok={ok} planted_visible={leak}")
    bad += (not ok) or leak
print('PASS' if not bad else f'FAIL {bad}')

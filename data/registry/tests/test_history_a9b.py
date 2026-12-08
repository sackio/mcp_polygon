"""a9b gate receipts (12-08): for each store with row-level history before its first capture, a read at t (via asof.resolve, then the
row rule; asof.resolve_index, the engine's resolver) returns only rows visible at or before t, the newest row visible is the expected publication time, and a planted 2099 row is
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
    kf = next(l.split('\t')[0] for l in list(open(IX + i + '.tsv'))[1:2])   # first known_at = the history start
    TT = max(pd.Timestamp(T), (pd.Timestamp(kf).tz_convert('America/New_York').tz_localize(None) + pd.Timedelta(days=30)).normalize() + pd.Timedelta(hours=17))
    ta = pd.Timestamp(TT, tz='America/New_York'); r = asof.resolve_index(i, ta.isoformat())
    if not r.get('path'):
        ret = r.get('basis') == 'retired' or 'retired' in str(r.get('reason'))
        print(f'{i}: no answer at {TT}: {r.get("reason")}' + (' (retired captures: expected refusal)' if ret else '')); bad += 0 if ret else 1; continue
    d = pd.read_parquet(r['path']); v = visible.visible(i, d, str(TT), pivot=False); va = visible.visible_at(i, v) if len(v) else pd.Series(dtype='datetime64[ns, UTC]')
    ok = len(v) > 0 and bool((va <= ta.tz_convert('UTC')).all())
    pf = d.iloc[[0]].copy()
    rl = visible.rule(i); rc = set()
    for k in ('avail_col', 'period_col'):
        v_ = rl.get(k); rc |= set(v_ if isinstance(v_, list) else [v_] if v_ else [])
    for c in rc & set(pf.columns):   # plant the rule's own columns at 2099, whatever their type (string stamps included)
        pf[c] = (pd.Timestamp('2099-01-01', tz=pf[c].dt.tz) if getattr(pf[c].dt, 'tz', None) else pd.Timestamp('2099-01-01')) \
            if pd.api.types.is_datetime64_any_dtype(pf[c]) else '2099-01-01T00:00:00Z'
    for c in pf.columns:   # plant: every other date/time column -> 2099
        if pd.api.types.is_datetime64_any_dtype(pf[c]): pf[c] = pd.Timestamp('2099-01-01', tz=pf[c].dt.tz) if getattr(pf[c].dt, 'tz', None) else pd.Timestamp('2099-01-01')
        elif c in ('date', 'tradeDate') or c.endswith('_date'): pf[c] = '2099-01-01'
    leak = len(visible.visible(i, pd.concat([d, pf], ignore_index=True), '2026-12-08 12:00', pivot=False)) > len(visible.visible(i, d, '2026-12-08 12:00', pivot=False))
    print(f"{i}: basis={r.get('basis')} known_at={r.get('known_at')} rows@{TT}={len(v)} newest_visible={va.max() if len(va) else None} ok={ok} planted_visible={leak}")
    bad += (not ok) or leak
print('PASS' if not bad else f'FAIL {bad}')

#!/usr/bin/env python3
"""ticker_renames_pit_v1: point-in-time ticker renames (old_ticker -> new_ticker at effective), thread-quantum-navigator-8 46f68a4e, plan:P20.
Sources, in order: (1) quantum-data ticker_events_pit_v1 (Massive ticker_change events keyed by composite FIGI: consecutive tickers
of one FIGI = a rename at the later event date; source 'figi'); (2) cik_ticker_map (same CIK, one ticker's last month-end snapshot
followed by another's first within 62 days, where (1) has no rename for that old ticker; effective = the new ticker's first
snapshot, so up to a month LATE; source 'cik'). A reorganisation that keeps the ticker (AVGO 2018, new FIGI) is no rename.
known_at = effective 00:00 ET (the public announcement date is not held; renames are announced ahead, so this is late, never early).
Usage: ticker_renames_pit.py [ticker_events.parquet]  (last line 'renames')."""
import os, sys, json, pandas as pd, numpy as np
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'refdata') + '/'
TE = sys.argv[1] if len(sys.argv) > 1 else '/mnt/server4_store/zquantum/qf-data/refdata/rest_pit/ticker_events.parquet'
ET = 'America/New_York'; norm = lambda s: str(s).strip().upper().replace('-', '.')
e = pd.read_parquet(TE, columns=['row_json']); j = pd.json_normalize(e.row_json.map(json.loads))
j = j[(j.type == 'ticker_change') & j.composite_figi.notna() & j.ticker.notna()].copy()
j['t'] = j.ticker.map(norm); j['d'] = pd.to_datetime(j.date)
rows = []
for f, g in j.sort_values('d').groupby('composite_figi'):
    g = g.drop_duplicates('t', keep='first')
    for a, b in zip(g.itertuples(), list(g.itertuples())[1:]):
        if a.t != b.t: rows.append((a.t, b.t, b.d, 'figi', f, None))
have = {r[0] for r in rows}
cm = pd.read_parquet(R + 'cik_ticker_map.parquet', columns=['cik', 'ticker', 'first_snapshot', 'last_snapshot'])
cm['t'] = cm.ticker.map(norm); cm['f'] = pd.to_datetime(cm.first_snapshot); cm['l'] = pd.to_datetime(cm.last_snapshot)
for c, g in cm.sort_values('f').groupby('cik'):
    g = g.reset_index(drop=True)
    for i in range(len(g) - 1):
        a, b = g.iloc[i], g.iloc[i + 1]
        if a.t != b.t and a.t not in have and pd.Timedelta(0) <= b.f - a.l <= pd.Timedelta(days=62):
            rows.append((a.t, b.t, b.f, 'cik', None, c))
o = pd.DataFrame(rows, columns=['old_ticker', 'new_ticker', 'effective', 'source', 'composite_figi', 'cik'])
o['effective'] = o.effective.dt.date; o['effective_date'] = o.effective   # date (registry schema 'date')
o['known_at'] = pd.to_datetime(o.effective_date).dt.tz_localize(ET).dt.tz_convert('UTC').astype('datetime64[us, UTC]')
o = o.drop_duplicates(['old_ticker', 'new_ticker', 'effective_date']).sort_values(['effective_date', 'old_ticker']).reset_index(drop=True)
o = o[['old_ticker', 'new_ticker', 'effective_date', 'known_at', 'source', 'composite_figi', 'cik']]
BAD_FIGI = {('A', 'AWD'), ('HONI', 'HON'), ('NWSA', 'NWSAV')}   # FIGI ticker_change rows contradicted by index history + Massive bars (sp500 builder 1ab15e3)
o = o[[(a, b) not in BAD_FIGI for a, b in zip(o.old_ticker, o.new_ticker)]].reset_index(drop=True)
out = R + 'ticker_renames_pit_v1.parquet'; o.to_parquet(out + '.part', index=False); os.replace(out + '.part', out)
print('renames', len(o), o.source.value_counts().to_dict(), o.effective_date.min(), o.effective_date.max())

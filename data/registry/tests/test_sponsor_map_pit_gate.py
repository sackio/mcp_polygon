"""sponsor_ticker_map_pit_v1 gate receipt (12-08): a read at t returns only versions known by t; CELGENE is never mapped to BMY before
the 2019 merger; CELGENE is not mapped to CELG after its 2019-11-20 delisting; a planted 2099 version is never visible; a read at 2015-06-30 maps no sponsor to a ticker first listed after it."""
import os, sys, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import visible
d = pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/sponsor_ticker_map_pit_v1.parquet')
t = '2015-06-30 12:00'; tu = pd.Timestamp(t, tz='America/New_York').tz_convert('UTC')
v = visible.visible('sponsor_ticker_map_pit_v1', d, t); v = v[v.mapped]
assert len(v) and (v.available_at <= tu).all(); print('read at', t, ':', len(v), 'mapped rows, newest known', v.available_at.max())
cel = v[v.name_norm.str.startswith('CELGENE')]; assert not (cel.ticker == 'BMY').any() and (cel.ticker == 'CELG').any(), cel; print('CELGENE at', t, '->', sorted(set(cel.ticker)) or 'unmapped')
pf = d.iloc[[0]].copy(); pf['source_name'] = '__planted__'; pf['available_at'] = pd.Timestamp('2099-01-01', tz='UTC')
assert (visible.visible('sponsor_ticker_map_pit_v1', pd.concat([d, pf], ignore_index=True), '2026-12-08 12:00').source_name != '__planted__').all(); print('planted 2099 version: not visible')
s = pd.read_parquet('/mnt/nas/data/code/forks/mcp_polygon/data/refdata/ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'active_flag']); s = s[s.active_flag.eq(True)]
first = s.groupby('ticker').snap.min(); late = v[v.ticker.map(first) > '2015-06-30']
assert late.empty, late.head(); print('no mapped ticker first listed after', t[:10])
# a mapping ends the first snap its ticker is not listed (navigator d5597688): CELG delisted 2019-11-20
w = visible.visible('sponsor_ticker_map_pit_v1', d, '2020-06-30 12:00'); w = w[w.mapped]
cel2 = w[w.name_norm.str.startswith('CELGENE')]; assert not (cel2.ticker == 'CELG').any(), cel2; print('CELGENE at 2020-06-30 ->', sorted(set(cel2.ticker)) or 'unmapped')
closed = d[~d.mapped]; print('mappings closed by delisting/absence:', len(closed), 'distinct tickers', closed.ticker.nunique())
assert len(closed) > 0
print('PASS')

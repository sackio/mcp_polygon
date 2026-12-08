"""sponsor_ticker_map_pit_v1 gate receipt (12-08). Reads go through load(name, asof=t), the books' path (it serves the newest capture),
never read_parquet (navigator dad4afcf: a parquet-only gate passed on bytes no reader saw). Asserts: the newest capture IS the current parquet;
a read at t returns only versions known by t; CELGENE -> CELG at 2015-06-30 and never -> BMY before the 2019 merger; CELGENE not -> CELG
after the 2019-11-20 delisting (2020-06-30); mappings close (count); a planted 2099 version is never visible; no mapped ticker first
listed after t."""
import os, sys, hashlib, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import visible, load
N = 'sponsor_ticker_map_pit_v1'; R = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/'
cap = pd.read_csv(R + f'_snapshots/{N}/_captures.tsv', sep='\t', header=None).iloc[-1]
sha = hashlib.sha256(open(R + N + '.parquet', 'rb').read()).hexdigest()
assert cap.iloc[2] == sha, f'newest capture {cap.iloc[1]} {cap.iloc[2][:8]} is not the current parquet {sha[:8]}: capture first'
print('newest capture', cap.iloc[1], cap.iloc[2][:8], '== parquet')
t = '2015-06-30 12:00'; tu = pd.Timestamp(t, tz='America/New_York').tz_convert('UTC')
v = load.load(N, asof=t); v = v[v.mapped]
assert len(v) and (v.available_at <= tu).all(); print('load at', t, ':', len(v), 'mapped rows, newest known', v.available_at.max())
cel = v[v.name_norm.str.startswith('CELGENE')]; assert not (cel.ticker == 'BMY').any() and (cel.ticker == 'CELG').any(), cel; print('CELGENE at', t, '->', sorted(set(cel.ticker)))
w = load.load(N, asof='2020-06-30 12:00'); w = w[w.mapped]
cel2 = w[w.name_norm.str.startswith('CELGENE')]; assert not (cel2.ticker == 'CELG').any(), cel2; print('CELGENE at 2020-06-30 ->', sorted(set(cel2.ticker)) or 'unmapped')
now = load.load(N, asof=pd.Timestamp.now(tz='America/New_York').strftime('%Y-%m-%d %H:%M'))
print('load now:', len(now), 'keys,', int(now.mapped.sum()), 'mapped,', int((~now.mapped).sum()), 'closed'); assert (~now.mapped).sum() > 0
d = pd.read_parquet(R + N + '.parquet')   # planted negative: the rule itself must hide a 2099 version injected into the bytes
pf = d.iloc[[0]].copy(); pf['source_name'] = '__planted__'; pf['available_at'] = pd.Timestamp('2099-01-01', tz='UTC')
assert (visible.visible(N, pd.concat([d, pf], ignore_index=True), '2026-12-08 12:00').source_name != '__planted__').all(); print('planted 2099 version: not visible')
s = pd.read_parquet(R + 'ticker_snapshots_monthend.parquet', columns=['snap', 'ticker', 'active_flag']); s = s[s.active_flag.eq(True)]
first = s.groupby('ticker').snap.min(); late = v[v.ticker.map(first) > '2015-06-30']
assert late.empty, late.head(); print('no mapped ticker first listed after', t[:10])
print('PASS')

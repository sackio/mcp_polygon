"""Builds ticker_renames_pit_v1 in full twice, input rows as stored and shuffled, and compares both with each other and with the live file."""
import os, subprocess, sys, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)) + '/'; RD = H + '../../../refdata/'; REV = H + 'ticker_renames_reviewed.tsv'
os.makedirs('/tmp/sh', exist_ok=True); os.path.exists('/tmp/sh/stock_day_aggs_unadj.parquet') or os.symlink(os.path.realpath(RD + 'stock_day_aggs_unadj.parquet'), '/tmp/sh/stock_day_aggs_unadj.parquet')
pd.read_parquet(RD + 'cik_ticker_monthend_pit_v1.parquet', columns=['snap', 'ticker', 'cik', 'composite_figi', 'active', 'vendor_type', 'available_at']).sample(frac=1, random_state=7).to_parquet('/tmp/sh/cik_ticker_monthend_pit_v1.parquet', index=False)
pd.read_parquet(H + 'out/ticker_events.parquet').sample(frac=1, random_state=11).to_parquet('/tmp/sh/ticker_events.parquet', index=False)   # 12-24: same-day events flipped, only this input shows it
for r, o, te in ((RD, H + 'out/full.parquet', H + 'out/'), ('/tmp/sh/', '/tmp/sh/full.parquet', '/tmp/sh/')):
    subprocess.run([sys.executable, '-u', '-W', 'ignore', H + 'ticker_renames_pit.py', te + 'ticker_events.parquet'], cwd='/tmp', env={**os.environ, 'RN_R': r, 'OUT': o, 'REVIEWED': REV}, check=True)
a, b, l = pd.read_parquet(H + 'out/full.parquet'), pd.read_parquet('/tmp/sh/full.parquet'), pd.read_parquet(RD + 'ticker_renames_pit_v1.parquet')
K = ['old_ticker', 'new_ticker', 'effective_date']
print('ORDER-INDEPENDENT', a.equals(b), len(a), len(b))
m = l.merge(a, on=K, how='outer', suffixes=('_live', ''), indicator=True); m['w'] = m._merge.map({'left_only': 'gone', 'right_only': 'new', 'both': 'kept'}).astype(str)
m['src'] = m.source.fillna(m.source_live); print(m.groupby(['src', 'w']).size().to_string())
k = m[m.w == 'kept']; print('kept rows with another known_at', int((pd.to_datetime(k.known_at, utc=True) != pd.to_datetime(k.known_at_live, utc=True)).sum()))
m[m.w != 'kept'][K + ['src', 'w', 'cik', 'cik_live']].to_csv(H + 'out/diff.tsv', sep='\t', index=False)
g = m[m.src.eq('cik')]; r = __import__('random').Random(3)
for w in ('gone', 'new'):
    x = g[g.w == w]; print(w, sorted(f'{q.old_ticker}>{q.new_ticker}@{q.effective_date}' for q in x.sample(min(60, len(x)), random_state=3).itertuples()))

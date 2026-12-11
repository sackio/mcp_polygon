#!/usr/bin/env python3
"""options_volume_root_daily_v1: US listed-option volume per OPRA root per trading day, call/put split, as DATA (thread-quantum-navigator-1
61af0cf7 items 1 + 6: options:volume 179 genome rows, options:put_call_ratio 96; quantum-data PROMISE 72c668b1; plan:P20).
Source: OPRA day_aggs_v1 flatfiles (OPRA_DAY_ROOT: server7 mirror /mnt/s7disk/n2/massive/zpolygon/us_options_opra/day_aggs_v1), one file per
trading day. Per (date, root): call_volume, put_volume, call_trades, put_trades, n_contracts (contracts with a print).
  root  = the OPRA root as printed (SPXW and SPX are distinct roots; adjusted roots such as AAPL1 are their own root). Mapping a root to its
          underlying is NOT done here.
  known_at = the trade date 16:15 America/New_York (the OPRA close; every print is public on the consolidated tape by then), the same
          basis as options_expiry_calendar_v1.
A put/call ratio is put_volume / call_volume on a row: computation for the reader, not a stored column.
Incremental: a scan state (<out>.scan.json) records the last day folded; a re-run folds only later days. APPEND-ONLY: a day already stored
is never rewritten.  Usage: options_volume_root_daily_v1.py [--through YYYY-MM-DD] [--max-days N]"""
import os, sys, json, glob, argparse, pandas as pd, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
ap = argparse.ArgumentParser(); ap.add_argument('--through'); ap.add_argument('--max-days', type=int); a = ap.parse_args()
RD = os.environ.get('OPTVOL_OUT_DIR') or '/mnt/nas/data/code/forks/mcp_polygon/data/refdata'
SRC = os.environ.get('OPRA_DAY_ROOT') or '/mnt/s7disk/n2/massive/zpolygon/us_options_opra/day_aggs_v1'
OUT = os.path.join(RD, 'options_volume_root_daily_v1.parquet'); SCAN = OUT + '.scan.json'
ET = 'America/New_York'
TICK = r'^O:(?P<r>[A-Z0-9]+?)(?P<e>\d{6})(?P<cp>[CP])\d{8}$'
COLS = ['date', 'root', 'call_volume', 'put_volume', 'call_trades', 'put_trades', 'n_contracts', 'known_at']
old = pd.read_parquet(OUT) if os.path.exists(OUT) else None
scan = json.load(open(SCAN)) if os.path.exists(SCAN) else {'through': None}
files = sorted(glob.glob(os.path.join(SRC, '[12][0-9][0-9][0-9]', '[01][0-9]', '????-??-??.parquet')))
if not files: sys.exit(f'REFUSED: no day files under {SRC}')
days = [(os.path.basename(f)[:10], f) for f in files]
days = [(d, f) for d, f in days if (scan['through'] is None or d > scan['through']) and (a.through is None or d <= a.through)]
if a.max_days: days = days[:a.max_days]
parts = []
for d, f in days:
    have = set(pq.read_schema(f).names); tc = 'transactions' if 'transactions' in have else None
    t = pq.read_table(f, columns=['ticker', 'volume'] + ([tc] if tc else []))
    m = pc.extract_regex(t.column('ticker'), TICK); ok = pc.is_valid(m)
    df = pd.DataFrame({'root': pc.struct_field(pc.filter(m, ok), 'r').to_numpy(zero_copy_only=False),
                       'cp': pc.struct_field(pc.filter(m, ok), 'cp').to_numpy(zero_copy_only=False),
                       'v': pc.filter(t.column('volume'), ok).to_numpy(zero_copy_only=False),
                       'n': pc.filter(t.column(tc), ok).to_numpy(zero_copy_only=False) if tc else 0})
    g = df.groupby(['root', 'cp']).agg(v=('v', 'sum'), n=('n', 'sum'), k=('v', 'size')).unstack('cp', fill_value=0)
    o = pd.DataFrame({'date': d, 'root': g.index,
                      'call_volume': g[('v', 'C')].astype('int64') if ('v', 'C') in g else 0, 'put_volume': g[('v', 'P')].astype('int64') if ('v', 'P') in g else 0,
                      'call_trades': g[('n', 'C')].astype('int64') if ('n', 'C') in g else 0, 'put_trades': g[('n', 'P')].astype('int64') if ('n', 'P') in g else 0})
    o['n_contracts'] = (g[('k', 'C')] if ('k', 'C') in g else 0) + (g[('k', 'P')] if ('k', 'P') in g else 0)
    o['n_contracts'] = o.n_contracts.astype('int64')
    o['known_at'] = pd.Timestamp(d + ' 16:15', tz=ET).tz_convert('UTC')
    parts.append(o.reset_index(drop=True)); print(d, len(o), 'roots', int(len(df)), 'contracts', 'tx' if tc else 'no-tx', flush=True)
if not parts: print('nothing new; through', scan['through']); sys.exit(0)
new = pd.concat(parts, ignore_index=True)[COLS]; new['known_at'] = new.known_at.astype('datetime64[us, UTC]')
if old is not None:
    clash = set(new.date) & set(old.date)
    if clash: sys.exit(f'REFUSED: {len(clash)} days already stored (append-only), e.g. {sorted(clash)[:3]}')
    new = pd.concat([old[COLS], new], ignore_index=True)
new = new.sort_values(['date', 'root']).reset_index(drop=True)
assert not new.duplicated(['date', 'root']).any(), 'duplicate (date, root)'
new.to_parquet(OUT + '.part', index=False); os.replace(OUT + '.part', OUT)
json.dump({'through': days[-1][0], 'src': SRC}, open(SCAN + '.part', 'w')); os.replace(SCAN + '.part', SCAN)
print('options_volume_root_daily rows', len(new), 'days', new.date.nunique(), 'through', days[-1][0])

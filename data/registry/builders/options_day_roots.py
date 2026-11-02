#!/usr/bin/env python3
"""options_day_<name>: same parse and schema as options_day_top500 (date, root, adj, expiry, cp, strike, o,h,l,c,v,n; per-year files),
restricted to an explicit root list instead of the PIT top-500 universe. The root list is snapshotted to <out>/_universe.parquet (col ticker).
Usage: options_day_roots.py <name> <roots.parquet with col root> [YYYY ...]   -> refdata/options_day_<name>/YYYY.parquet
       (default years 2014..now; 2014 starts 2014-06-02 as in top500). Env WORKERS (default 2).
First use: options_day_13d_roots (tradedesk.ma, 2026-10-27), roots from tradedesk/projects/ma/data/opra_roots_13d.parquet."""
import os, sys, glob, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
from multiprocessing import Pool
import options_day_top500 as t

if __name__ == '__main__':
    name, src, yrs = sys.argv[1], sys.argv[2], sys.argv[3:] or [str(y) for y in range(2014, pd.Timestamp.now().year + 1)]
    O = t.D + 'options_day_' + name + '/'; os.makedirs(O, exist_ok=True)
    u = sorted(set(pd.read_parquet(src, columns=['root']).root.dropna()))
    if not os.path.exists(O + '_universe.parquet'):
        pd.DataFrame({'ticker': u}).to_parquet(O + '_universe.parquet', index=False)
    t.U = set(u); print('universe', len(u), flush=True)  # set before the fork so workers inherit it
    with Pool(int(os.environ.get('WORKERS', 2))) as pool:
        for y in yrs:
            fs = sorted(glob.glob(f'{t.R}/{y}/*/*.parquet'))
            if y == '2014': fs = [f for f in fs if os.path.basename(f) >= '2014-06-02']
            if not fs: continue
            w, n, last = None, 0, None  # stream day by day: a year of small-cap chains does not fit a 3Gi pod as one frame
            for o in pool.imap(t.day, fs, chunksize=2):
                if o.empty: continue
                tb = pa.Table.from_pandas(o, preserve_index=False)
                if w is None: w = pq.ParquetWriter(O + y + '.parquet.part', tb.schema)
                w.write_table(tb.cast(w.schema)); n += len(o); last = o.date.max()
            if w is None: continue
            w.close(); os.replace(O + y + '.parquet.part', O + y + '.parquet')
            print(y, len(fs), 'days', n, 'rows', last.date(), flush=True)

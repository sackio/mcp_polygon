#!/usr/bin/env python3
"""day_aggs_finalize: replace each session's first-print rows in stock_day_aggs_unadj.parquet with the vendor's FINAL day bar.
quantum-data 11-25: refdata_refresh._day_aggs appends session D once, ~17:10-17:30 ET, from /v2/aggs/grouped, and never rewrites
it. At that time v/transactions still lack after-hours prints (BRAI 10-26: 4,526,126 stored vs 6,487,900 final; the vendor's
day_aggs_v1 flatfile lands D+1 ~00:54 ET). The 17:30 first print stays as a vintage
(data/refdata/_vintages/stock_day_aggs_unadj_vendor/); this makes the MAIN file hold the final bar.

Default: for every session in the vendor-vintage index whose newest vintage was captured at or after D+1 05:00 UTC, patch the
main file's rows for D to that vintage (o,h,l,c,v,transactions; tickers the vendor added are appended, none are dropped).
--refetch-since YYYY-MM-DD: instead fetch /v2/aggs/grouped for every session >= that date in the main file (one-off backfill
for sessions older than the vintage window). Writes a line per patched session to _vintages/.../finalized.tsv.
Run after vendor_vintage.py stock_day_aggs_unadj (06:40 ET). Usage: day_aggs_finalize.py [--refetch-since D] [--dry-run]"""
import argparse, os, sys, time
import numpy as np, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from vendor_vintage import OUT, REPO, api_key, get
import requests

PATH = os.path.join(REPO, 'data/refdata/stock_day_aggs_unadj.parquet')
ROOT = os.path.join(OUT, 'stock_day_aggs_unadj_vendor')
COLS = ['o', 'h', 'l', 'c', 'v', 'transactions']


def final_from_vintages():
    ix = os.path.join(ROOT, 'index.tsv'); newest = {}
    for l in open(ix):
        f = l.rstrip('\n').split('\t')
        if f[0] != 'captured_utc' and len(f) >= 2:
            newest[f[1]] = f[0]   # index is append-only in capture order
    out = {}
    for d, cap in newest.items():
        if pd.Timestamp(cap, tz='UTC') >= pd.Timestamp(d, tz='UTC') + pd.Timedelta(hours=29):   # D+1 05:00 UTC
            out[d] = pd.read_parquet(os.path.join(ROOT, d, cap + '.parquet'))
    return out


def refetch(since, sessions):
    out = {}
    with requests.Session() as c:
        c.headers['Authorization'] = f'Bearer {api_key()}'
        for d in sessions:
            if d < since or pd.Timestamp(d, tz='America/New_York') + pd.Timedelta(hours=30) > pd.Timestamp.now(tz='America/New_York'):
                continue
            j = get(c, f'https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{d}', {'adjusted': 'false'})
            if j.get('results'): out[d] = pd.DataFrame(j['results'])
    return out


FINAL_V1 = '/mnt/server4_store/zquantum/qf-data/refdata/stock_day_aggs_final_v1/'   # quantum-data qd-sdaf 01:05/02:05/03:05 ET


def from_final_v1(sessions, last):
    # quantum-data 11-25: <YYYY>/<MM>/<YYYY-MM-DD>.parquet, written .part -> replace (whole vendor file once visible);
    # columns ticker,date,o,h,l,c,v,transactions,window_start,available_utc; never read the D@<LastModified>.parquet revisions.
    # Returns {session: path}; files are read lazily per row group (full span = 5,840 sessions, ~50M rows).
    out = {}
    for d in (sessions[-last:] if last else sessions):
        f = f'{FINAL_V1}{d[:4]}/{d[5:7]}/{d}.parquet'
        if os.path.exists(f): out[d] = f
        else: print('FINAL_V1 missing', d, flush=True)
    return out


def prep(v):
    return v.rename(columns={'T': 'ticker', 'n': 'transactions'}).drop_duplicates('ticker', keep='last').set_index('ticker')


class Lazy:
    """session -> prepared frame, loaded on first use; skips a file with fewer than 90% of the main file's rows for that
    session (a truncated vendor file; a fixed 10,000 floor would reject 2003-era sessions)."""
    def __init__(self, paths, counts): self.paths, self.counts, self.c = paths, counts, {}
    def keys(self): return self.paths.keys()
    def __contains__(self, d): return d in self.paths
    def __iter__(self): return iter(self.paths)
    def get(self, d):
        if d not in self.c:
            t = pd.read_parquet(self.paths[d], columns=['ticker', 'o', 'h', 'l', 'c', 'v', 'transactions'])
            fl = int(0.9 * self.counts.get(d, 0))
            if len(t) < fl:
                print('FINAL_V1 short', d, len(t), '< floor', fl, '- skipped', flush=True); self.c[d] = None
            else: self.c[d] = prep(t)
        return self.c[d]
    def keep(self, ds): self.c = {d: v for d, v in self.c.items() if d in ds}


class Eager(dict):
    def get(self, d): return self[d]
    def keep(self, ds): pass


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--refetch-since'); ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--final-v1', type=int, metavar='N', help='take the last N sessions (0 = all) from quantum-data stock_day_aggs_final_v1 (nightly 01:15)')
    a = ap.parse_args()
    pf = pq.ParquetFile(PATH); sch = pf.schema_arrow; st = os.stat(PATH)
    vc = pq.read_table(PATH, columns=['date']).column('date').value_counts().to_pylist()
    counts = {str(x['values'])[:10]: x['counts'] for x in vc}; sessions = sorted(counts)
    fin = (from_final_v1(sessions, a.final_v1) if a.final_v1 is not None else refetch(a.refetch_since, sessions) if a.refetch_since else final_from_vintages())
    fin = Lazy({d: f for d, f in fin.items() if d in sessions}, counts) if a.final_v1 is not None else Eager({d: prep(v) for d, v in fin.items() if d in sessions})
    log, patched, out_parts = [], {}, []
    tmp = PATH + '.finalize.tmp'
    w = None if a.dry_run else pq.ParquetWriter(tmp, sch, compression='zstd')
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g)
        ds = set(t.column('date').unique().to_pylist())
        fin.keep(ds)
        hit = {d for d in ds & set(fin) if fin.get(d) is not None}
        if hit:
            df = t.to_pandas()
            for d in sorted(hit):
                m = df.date == d; v = fin.get(d)
                cur = df.loc[m].set_index('ticker')
                new = v.reindex(cur.index)
                have = new['c'].notna()
                nv = new.loc[have, COLS]; nv['transactions'] = nv['transactions'].fillna(0)
                old = cur.loc[have, COLS]
                chg = ~np.isclose(old.astype('float64').values, nv.astype('float64').values, rtol=1e-9, atol=0, equal_nan=True)
                n = int(chg.any(axis=1).sum()); nvol = int((~np.isclose(old.v.astype('float64'), nv.v.astype('float64'), rtol=1e-9, atol=0, equal_nan=True)).sum())
                cur.loc[have, COLS] = nv.astype({'transactions': 'int64'}).values
                df.loc[m, COLS] = cur[COLS].values
                p = patched.setdefault(d, [0, 0, 0, set()]); p[0] += n; p[1] += nvol; p[2] += int(m.sum()); p[3] |= set(cur.index)
            df['transactions'] = df['transactions'].astype('int64')
            t = pa.Table.from_pandas(df, schema=sch, preserve_index=False)
        if w: w.write_table(t)
    for d, (n, nvol, rows, seen) in sorted(patched.items()):
        fd = fin.get(d); fin.keep({d})
        add = fd.loc[~fd.index.isin(list(seen)) & fd['c'].notna()]
        if len(add):
            x = add.reset_index()[['ticker'] + COLS].assign(date=d); x['transactions'] = x['transactions'].fillna(0).astype('int64')
            x['v'] = x['v'].astype('float64')
            if w: w.write_table(pa.Table.from_pandas(x[['date', 'ticker'] + COLS], schema=sch, preserve_index=False))
        log.append(f"{time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime())}\t{d}\t{rows}\t{n}\t{nvol}\t{len(add)}\t{'final_v1' if a.final_v1 is not None else 'refetch' if a.refetch_since else 'vintage'}\n")
        print('FINALIZE', d, 'rows', rows, 'changed', n, 'volume_changed', nvol, 'added', len(add), flush=True)
    if w:
        w.close()
        if os.stat(PATH).st_mtime != st.st_mtime:
            os.remove(tmp); sys.exit('main file rewritten while finalizing: not replaced, rerun')
        if sum(p[0] for p in patched.values()) == 0 and not any(log_l.split('\t')[5] != '0' for log_l in log):
            os.remove(tmp); print('FINALIZE nothing changed'); return
        os.chmod(tmp, 0o644); os.replace(tmp, PATH)
        fl = os.path.join(ROOT, 'finalized.tsv'); new = not os.path.exists(fl)
        with open(fl, 'a') as f:
            if new: f.write('finalized_utc\tsession\trows\tchanged_rows\tvolume_changed\tadded\tsource\n')
            f.writelines(log)


if __name__ == '__main__':
    main()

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
from concurrent.futures import ThreadPoolExecutor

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
    # Returns {session: path}; read per row group, 8 at a time, vectorised (date,ticker) join (full span = 5,840 sessions, ~50M rows).
    out = {}
    for d in (sessions[-last:] if last else sessions):
        f = f'{FINAL_V1}{d[:4]}/{d[5:7]}/{d}.parquet'
        if os.path.exists(f): out[d] = f
        else: print('FINAL_V1 missing', d, flush=True)
    return out


def prep(v):
    return v.rename(columns={'T': 'ticker', 'n': 'transactions'}).drop_duplicates('ticker', keep='last').set_index('ticker')


def load_final(path, floor):
    """one final_v1 session file -> prepared frame, or None when it has fewer than 90% of the main file's rows for that
    session (a truncated vendor file; a fixed 10,000 floor would reject 2003-era sessions)."""
    t = pd.read_parquet(path, columns=['ticker', 'o', 'h', 'l', 'c', 'v', 'transactions'])
    if len(t) < floor:
        print('FINAL_V1 short', path, len(t), '< floor', floor, '- skipped', flush=True); return None
    return prep(t)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--refetch-since'); ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--final-v1', type=int, metavar='N', help='take the last N sessions (0 = all) from quantum-data stock_day_aggs_final_v1 (nightly 01:15)')
    a = ap.parse_args()
    src = 'final_v1' if a.final_v1 is not None else 'refetch' if a.refetch_since else 'vintage'
    pf = pq.ParquetFile(PATH); sch = pf.schema_arrow; st = os.stat(PATH)
    dates = pq.read_table(PATH, columns=['date']).column('date').to_numpy(zero_copy_only=False)
    vc = pd.Series(dates).value_counts(); counts = {str(k)[:10]: int(v) for k, v in vc.items()}; sessions = sorted(counts)
    # last row group holding each session: added tickers are written right after it
    bounds = np.cumsum([pf.metadata.row_group(g).num_rows for g in range(pf.num_row_groups)])
    last_rg = {}
    for g, (lo, hi) in enumerate(zip(np.r_[0, bounds[:-1]], bounds)):
        for d in pd.unique(dates[lo:hi]): last_rg[str(d)[:10]] = g
    del dates
    if a.final_v1 is not None:
        paths = {d: f for d, f in from_final_v1(sessions, a.final_v1).items() if d in counts}
        def fetch(ds):
            with ThreadPoolExecutor(8) as ex:
                return dict(zip(ds, ex.map(lambda d: load_final(paths[d], int(0.9 * counts[d])), ds)))
        want = set(paths)
    else:
        eager = {d: prep(v) for d, v in (refetch(a.refetch_since, sessions) if a.refetch_since else final_from_vintages()).items() if d in counts}
        fetch = lambda ds: {d: eager[d] for d in ds}; want = set(eager)
    log, seen, cache = [], {}, {}
    tmp = PATH + '.finalize.tmp'
    w = None if a.dry_run else pq.ParquetWriter(tmp, sch, compression='zstd')
    t0 = time.time()
    for g in range(pf.num_row_groups):
        t = pf.read_row_group(g)
        ds = sorted(set(t.column('date').unique().to_pylist()) & want)
        need = [d for d in ds if d not in cache]
        cache.update(fetch(need) if need else {})
        hit = [d for d in ds if cache.get(d) is not None]
        adds = []
        if hit:
            df = t.to_pandas()
            F = pd.concat({d: cache[d][COLS] for d in hit}, names=['date', 'ticker'])
            new = F.reindex(pd.MultiIndex.from_arrays([df['date'], df['ticker']]))
            have = new['c'].notna().values
            nv = new.loc[have, COLS].copy(); nv['transactions'] = nv['transactions'].fillna(0)
            old = df.loc[have, COLS]
            o64, n64 = old.astype('float64').values, nv.astype('float64').values
            chg = (~np.isclose(o64, n64, rtol=1e-9, atol=0, equal_nan=True)).any(axis=1)
            vch = ~np.isclose(o64[:, 4], n64[:, 4], rtol=1e-9, atol=0, equal_nan=True)
            hd = df['date'].values[have]
            st_n = pd.DataFrame({'d': hd, 'n': chg, 'v': vch}).groupby('d').sum()
            rows = df.groupby('date').size()
            df.loc[have, COLS] = nv.astype({'transactions': 'int64'}).values
            df['transactions'] = df['transactions'].astype('int64')
            sub = df[df['date'].isin(hit)]
            for d, tk in sub.groupby('date')['ticker']:
                s = seen.setdefault(d, [0, 0, 0, set()]); s[3] |= set(tk); s[2] += int(rows[d])
                if d in st_n.index: s[0] += int(st_n.at[d, 'n']); s[1] += int(st_n.at[d, 'v'])
            t = pa.Table.from_pandas(df, schema=sch, preserve_index=False)
            for d in hit:
                if last_rg.get(d) != g: continue
                n, nvol, rws, tk = seen.pop(d); fd = cache[d]
                add = fd.loc[~fd.index.isin(list(tk)) & fd['c'].notna()]
                if len(add):
                    x = add.reset_index()[['ticker'] + COLS].assign(date=d); x['transactions'] = x['transactions'].fillna(0).astype('int64')
                    x['v'] = x['v'].astype('float64'); adds.append(pa.Table.from_pandas(x[['date', 'ticker'] + COLS], schema=sch, preserve_index=False))
                log.append(f"{time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime())}\t{d}\t{rws}\t{n}\t{nvol}\t{len(add)}\t{src}\n")
                print('FINALIZE', d, 'rows', rws, 'changed', n, 'volume_changed', nvol, 'added', len(add), flush=True)
        for d in [d for d in cache if last_rg.get(d, -1) <= g]: cache.pop(d)
        if w:
            w.write_table(t)
            for x in adds: w.write_table(x)
        print('RG', g, 'of', pf.num_row_groups, 'sessions', len(hit), f'{time.time() - t0:.0f}s', flush=True)
    if w:
        w.close()
        if os.stat(PATH).st_mtime != st.st_mtime:
            os.remove(tmp); sys.exit('main file rewritten while finalizing: not replaced, rerun')
        if not any(l.split('\t')[3] != '0' or l.split('\t')[5] != '0' for l in log):
            os.remove(tmp); print('FINALIZE nothing changed'); return
        os.chmod(tmp, 0o644); os.replace(tmp, PATH)
        fl = os.path.join(ROOT, 'finalized.tsv'); new = not os.path.exists(fl)
        with open(fl, 'a') as f:
            if new: f.write('finalized_utc\tsession\trows\tchanged_rows\tvolume_changed\tadded\tsource\n')
            f.writelines(log)


if __name__ == '__main__':
    main()

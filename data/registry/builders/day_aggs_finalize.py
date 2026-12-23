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


FINAL_V1 = '/mnt/server5/zquantum/qf-data/refdata/stock_day_aggs_final_v1/'   # quantum-data qd-sdaf 01:05/02:05/03:05 ET; often lands later (12-17 05:34, 12-18 06:40, 12-22 04:18), so the cron tries 01:17..06:17


def from_final_v1(sessions, last):
    # quantum-data 11-25: <YYYY>/<MM>/<YYYY-MM-DD>.parquet, written .part -> replace (whole vendor file once visible);
    # columns ticker,date,o,h,l,c,v,transactions,window_start,available_utc; never read the D@<LastModified>.parquet revisions.
    # Returns {session: path}; joined in DuckDB (full span = 5,840 sessions, ~50M rows).
    out = {}
    for d in (sessions[-last:] if last else sessions):
        f = f'{FINAL_V1}{d[:4]}/{d[5:7]}/{d}.parquet'
        if os.path.exists(f): out[d] = f
        else: print('FINAL_V1 missing', d, flush=True)
    return out


def prep(v):
    return v.rename(columns={'T': 'ticker', 'n': 'transactions'}).drop_duplicates('ticker', keep='last').set_index('ticker')


def chg(a, b):
    # np.isclose(a, b, rtol=1e-9, atol=0, equal_nan=True) negated, NULL treated as NaN
    return (f"(CASE WHEN {a} IS NULL AND {b} IS NULL THEN false WHEN {a} IS NULL OR {b} IS NULL THEN true "
            f"WHEN isnan({a}) AND isnan({b}) THEN false WHEN abs({a} - {b}) <= 1e-9 * abs({b}) THEN false ELSE true END)")


def main():
    """The main file's row groups are ticker-ordered (every row group holds every session), so the patch is one DuckDB
    (date, ticker) join over the whole span, spilling to DUCKDB_TMP under DUCKDB_MEM (default 6GB). Run it as a k8s Job."""
    import duckdb
    ap = argparse.ArgumentParser(); ap.add_argument('--refetch-since'); ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--final-v1', type=int, metavar='N', help='take the last N sessions (0 = all) from quantum-data stock_day_aggs_final_v1 (nightly 01:15)')
    a = ap.parse_args()
    src = 'final_v1' if a.final_v1 is not None else 'refetch' if a.refetch_since else 'vintage'
    st = os.stat(PATH)
    con = duckdb.connect(config={'memory_limit': os.environ.get('DUCKDB_MEM', '6GB'), 'threads': int(os.environ.get('DUCKDB_THREADS', '4')),
                                 'temp_directory': os.environ.get('DUCKDB_TMP', '/tmp/daf_duck'), 'preserve_insertion_order': False})
    con.execute(f"CREATE TEMP TABLE cnt AS SELECT date, count(*)::BIGINT n FROM read_parquet('{PATH}') GROUP BY date")
    counts = dict(con.execute('SELECT date, n FROM cnt').fetchall()); sessions = sorted(counts)
    if a.final_v1 is not None:
        files = list(from_final_v1(sessions, a.final_v1).values())
        if not files: print('FINALIZE nothing to read'); return
        con.execute("CREATE TEMP TABLE raw AS SELECT ticker, date, o, h, l, c, v, transactions, filename, file_row_number FROM read_parquet(?, filename=true, file_row_number=true)", [files])
    else:
        fin = refetch(a.refetch_since, sessions) if a.refetch_since else final_from_vintages()
        parts = [v.rename(columns={'T': 'ticker', 'n': 'transactions'}).assign(date=d) for d, v in fin.items() if d in counts]
        if not parts: print('FINALIZE nothing to read'); return
        df = pd.concat(parts, ignore_index=True)
        for k in ['o', 'h', 'l', 'c', 'v', 'transactions']:
            if k not in df: df[k] = np.nan
        df = df[['ticker', 'date'] + COLS].reset_index(drop=True); df['filename'] = ''; df['file_row_number'] = np.arange(len(df))
        con.register('rawdf', df); con.execute('CREATE TEMP TABLE raw AS SELECT * FROM rawdf')
    # sessions whose vendor file holds >= 90% of the main file's rows (a truncated file is skipped, as before)
    short = con.execute("SELECT r.date, count(*), any_value(c.n) FROM raw r JOIN cnt c USING (date) GROUP BY r.date HAVING count(*) < floor(0.9 * any_value(c.n))").fetchall()
    for d, n, m in short: print('FINAL_V1 short', d, n, '< floor', int(0.9 * m), '- skipped', flush=True)
    con.execute("""CREATE TEMP TABLE fin AS SELECT ticker, date, o, h, l, c, v, transactions FROM raw
                   WHERE date IN (SELECT r.date FROM raw r JOIN cnt c USING (date) GROUP BY r.date HAVING count(*) >= floor(0.9 * any_value(c.n)))
                   QUALIFY row_number() OVER (PARTITION BY date, ticker ORDER BY filename DESC, file_row_number DESC) = 1""")
    con.execute('DROP TABLE raw')
    sel = ', '.join(f'CASE WHEN f.c IS NOT NULL THEN f.{k} ELSE m.{k} END AS {k}' for k in ['o', 'h', 'l', 'c', 'v'])
    joined = f"""SELECT m.date, m.ticker, {sel},
                   CASE WHEN f.c IS NOT NULL THEN coalesce(f.transactions, 0) ELSE m.transactions END::BIGINT AS transactions,
                   f.c IS NOT NULL AS have,
                   f.c IS NOT NULL AND ({' OR '.join(chg('m.' + k, 'f.' + k) for k in ['o', 'h', 'l', 'c', 'v'])} OR m.transactions IS DISTINCT FROM coalesce(f.transactions, 0)) AS changed,
                   f.c IS NOT NULL AND {chg('m.v', 'f.v')} AS vchanged, m.file_row_number AS rn
                 FROM read_parquet('{PATH}', file_row_number=true) m LEFT JOIN fin f USING (date, ticker)"""
    added = """SELECT f.date, f.ticker, f.o, f.h, f.l, f.c, f.v, coalesce(f.transactions, 0)::BIGINT AS transactions FROM fin f
               WHERE f.c IS NOT NULL AND NOT EXISTS (SELECT 1 FROM read_parquet('{p}') m WHERE m.date = f.date AND m.ticker = f.ticker)""".format(p=PATH)
    con.execute(f'CREATE TEMP TABLE j AS {joined}')
    con.execute(f'CREATE TEMP TABLE ad AS {added}')
    stats = con.execute("""SELECT s.date, c.n, s.n_chg, s.n_v, coalesce(x.n_add, 0) FROM
                             (SELECT date, sum(changed::INT) n_chg, sum(vchanged::INT) n_v FROM j WHERE date IN (SELECT DISTINCT date FROM fin) GROUP BY date) s
                             JOIN cnt c USING (date) LEFT JOIN (SELECT date, count(*) n_add FROM ad GROUP BY date) x USING (date) ORDER BY s.date""").fetchall()
    log = []
    for d, rows, n, nvol, nadd in stats:
        log.append(f"{time.strftime('%Y-%m-%dT%H:%MZ', time.gmtime())}\t{d}\t{rows}\t{n}\t{nvol}\t{nadd}\t{src}\n")
        print('FINALIZE', d, 'rows', rows, 'changed', n, 'volume_changed', nvol, 'added', nadd, flush=True)
    if a.dry_run: return
    if not any(l.split('\t')[3] != '0' or l.split('\t')[5] != '0' for l in log):
        print('FINALIZE nothing changed'); return
    tmp = PATH + '.finalize.tmp'
    con.execute(f"""COPY (SELECT date, ticker, o, h, l, c, v, transactions FROM
                    (SELECT date, ticker, o, h, l, c, v, transactions, 0 AS part, rn FROM j
                     UNION ALL SELECT date, ticker, o, h, l, c, v, transactions, 1, 0 FROM ad) ORDER BY part, rn, date, ticker)
                    TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1048576)""")
    got = pq.ParquetFile(tmp); want = sum(counts.values()) + sum(r[4] for r in stats)
    if got.metadata.num_rows != want or got.schema_arrow.types != pq.ParquetFile(PATH).schema_arrow.types:
        os.remove(tmp); sys.exit(f'output check failed: rows {got.metadata.num_rows} vs {want} or schema {got.schema_arrow}')
    if os.stat(PATH).st_mtime != st.st_mtime:
        os.remove(tmp); sys.exit('main file rewritten while finalizing: not replaced, rerun')
    os.chmod(tmp, 0o644); os.replace(tmp, PATH)
    fl = os.path.join(ROOT, 'finalized.tsv'); new = not os.path.exists(fl)
    with open(fl, 'a') as f:
        if new: f.write('finalized_utc\tsession\trows\tchanged_rows\tvolume_changed\tadded\tsource\n')
        f.writelines(log)
    # landing evidence (quantum-reviewer f9e54e5): one stock_day_aggs_unadj@final row per session this run actually changed
    et = pd.Timestamp.now(tz='America/New_York').isoformat(timespec='seconds')
    mt = pd.Timestamp(os.stat(PATH).st_mtime, unit='s', tz='UTC').tz_convert('America/New_York').isoformat(timespec='seconds')
    with open(os.path.join(REPO, 'data/registry/landing_log.tsv'), 'a') as f:
        f.writelines(f"stock_day_aggs_unadj@final\t{l.split(chr(9))[1]}\t{et}\t{mt}\n" for l in log if l.split('\t')[3] != '0' or l.split('\t')[5] != '0')
    # release check (quantum-reviewer 11-26 dbc274e9): a rewrite after D + 2 business days 03:45 ET is a miss: reported, not counted
    now = pd.Timestamp.now(tz='America/New_York'); miss = []
    for l in log:
        f = l.split('\t')
        if f[3] == '0' and f[5] == '0': continue
        rel = (pd.Timestamp(f[1]) + pd.offsets.BDay(2) + pd.Timedelta(hours=3, minutes=45)).tz_localize('America/New_York')
        if now > rel: miss.append(f"stock_day_aggs_unadj\t{f[1]}\t{rel.isoformat(timespec='minutes')}\t{et}\t{f[3]}\n"); print('RELEASE_MISS', f[1], 'rewritten', et, 'after', rel, flush=True)
    if miss:
        mf = os.path.join(REPO, 'data/registry/landing_misses.tsv'); hdr = not os.path.exists(mf)
        with open(mf, 'a') as f:
            if hdr: f.write('dataset\tsession\trelease_et\trewritten_et\tchanged_rows\n')
            f.writelines(miss)


if __name__ == '__main__':
    main()

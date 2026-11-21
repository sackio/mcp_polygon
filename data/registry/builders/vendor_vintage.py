#!/usr/bin/env python3
"""Vendor-answer vintages: re-fetch what the source answers for recent days and keep every distinct answer
(engine plan Track A; quantum-data 11-21: captures of our own append-only file can never show a restatement).

vintage_capture.py copies OUR files when their bytes change. That cannot see a source restating history when our
file is append-only (stock_day_aggs_unadj writes each session once, ~17:28 ET, never again). This one asks the
SOURCE again for each of the last --days sessions and stores the answer whenever it differs from the last answer
kept for that session:
  data/refdata/_vintages/<name>_vendor/<session>/<captured_utc YYYYmmddTHHMMZ>.parquet
  data/refdata/_vintages/<name>_vendor/index.tsv   captured_utc, session, rows, sha256, changed_rows_vs_prev
A vintage is known at its captured_utc, never earlier. The first vintage of a session is our own stored row set
(the file written at first download), so the versions of a session are: ours, then each distinct vendor answer.

Datasets (one method each; add a method before adding a name):
  stock_day_aggs_unadj   /v2/aggs/grouped/locale/us/market/stocks/<D> adjusted=false; sessions = the last --days
                         dates in data/refdata/stock_day_aggs_unadj.parquet.
Usage: vendor_vintage.py stock_day_aggs_unadj [--days 30] [--dry-run]
"""
import argparse, hashlib, io, os, sys, time
import requests
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

REPO = '/mnt/nas/data/code/forks/mcp_polygon'
OUT = os.path.join(REPO, 'data/refdata/_vintages')
COLS = ('T', 'o', 'h', 'l', 'c', 'v', 'vw', 'n', 't')
CMP = ('o', 'h', 'l', 'c', 'v', 'n')


def api_key():
    k = os.environ.get('MASSIVE_API_KEY') or os.environ.get('POLYGON_API_KEY')
    if k:
        return k
    for l in open(os.path.join(REPO, '.env')):
        n, _, v = l.partition('=')
        if n.strip() in ('MASSIVE_API_KEY', 'POLYGON_API_KEY') and v.strip():
            return v.strip().strip('"\'')
    sys.exit('no MASSIVE_API_KEY/POLYGON_API_KEY')


def get(c, url, params):
    for a in range(6):
        r = c.get(url, params=params, timeout=180)
        if r.status_code == 429:
            time.sleep(3 + 3 * a); continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError('rate limited: ' + url)


def canon(df):
    df = df.reindex(columns=list(COLS)).sort_values('T', kind='mergesort').reset_index(drop=True)
    b = io.BytesIO(); df.to_csv(b, index=False, float_format='%.10g')
    return df, hashlib.sha256(b.getvalue()).hexdigest()


def changed_rows(prev, cur):
    a, b = prev.drop_duplicates('T', keep='last').set_index('T'), cur.drop_duplicates('T', keep='last').set_index('T')
    both = a.index.intersection(b.index)
    d = ~np.isclose(a.loc[both, list(CMP)].astype('float64').values, b.loc[both, list(CMP)].astype('float64').values,
                    rtol=1e-9, atol=0, equal_nan=True)
    return int(d.any(axis=1).sum()) + len(a.index.symmetric_difference(b.index))


def stock_day_aggs_unadj(a):
    path = os.path.join(REPO, 'data/refdata/stock_day_aggs_unadj.parquet')
    dates = sorted(pq.read_table(path, columns=['date']).column('date').unique().to_pylist())
    sessions = [str(d)[:10] for d in dates[-a.days:]]
    with requests.Session() as c:
        c.headers["Authorization"] = f"Bearer {api_key()}"
        for d in sessions:
            j = get(c, f'https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{d}', {'adjusted': 'false'})
            yield d, pd.DataFrame(j.get('results') or [])


METHODS = {'stock_day_aggs_unadj': stock_day_aggs_unadj}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('name', choices=sorted(METHODS))
    p.add_argument('--days', type=int, default=30)
    p.add_argument('--dry-run', action='store_true')
    a = p.parse_args()
    root = os.path.join(OUT, a.name + '_vendor'); ix = os.path.join(root, 'index.tsv')
    last, seen = {}, set()
    if os.path.exists(ix):
        for l in open(ix):
            f = l.rstrip('\n').split('\t')
            if f[0] != 'captured_utc' and len(f) >= 4:
                last[f[1]] = (f[0], f[3]); seen.add(f[0])
    now = time.strftime('%Y%m%dT%H%MZ', time.gmtime())
    while now in seen:   # captured_utc is minute-grained: never reuse one, so no vintage is overwritten
        time.sleep(5); now = time.strftime('%Y%m%dT%H%MZ', time.gmtime())
    took = same = empty = 0
    lines = []
    for d, df in METHODS[a.name](a):
        if df.empty:
            empty += 1; print('EMPTY', d); continue
        df, h = canon(df)
        if d in last and last[d][1] == h:
            same += 1; continue
        n_chg = ''
        if d in last:
            n_chg = str(changed_rows(pd.read_parquet(os.path.join(root, d, last[d][0] + '.parquet')), df))
        print('VINTAGE', d, len(df), h[:12], 'changed_vs_prev=' + (n_chg or 'first'))
        took += 1
        if a.dry_run:
            continue
        os.makedirs(os.path.join(root, d), exist_ok=True)
        dst = os.path.join(root, d, now + '.parquet')
        if os.path.exists(dst):
            sys.exit(f'refusing to overwrite {dst}')
        df.to_parquet(dst + '.tmp', index=False); os.chmod(dst + '.tmp', 0o444); os.replace(dst + '.tmp', dst)
        lines.append(f'{now}\t{d}\t{len(df)}\t{h}\t{n_chg}\n')
    if lines:
        new = not os.path.exists(ix)
        with open(ix, 'a') as f:
            if new:
                f.write('captured_utc\tsession\trows\tsha256\tchanged_rows_vs_prev\n')
            f.writelines(lines)
    print(f'VENDOR_VINTAGE name={a.name} captured={took} unchanged={same} empty={empty} days={a.days}')


if __name__ == '__main__':
    main()

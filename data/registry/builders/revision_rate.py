#!/usr/bin/env python3
"""Measured revision rate of a restated dataset (engine plan Track A; spec v26 §3.4 decision 26, R0 gate (f)).

A restated dataset is usable in replay only with a measured revision rate on file that the reviewer has signed as
immaterial. This measures it: the rows we hold (each written once, when first downloaded) against what the source
answers TODAY for the same (key, date). A changed row is one the source restated after we stored it.

Datasets supported (one method each; add a method before adding a name):
  stock_day_aggs_unadj   ours: data/refdata/stock_day_aggs_unadj.parquet (append-only: refdata_refresh adds new
                         sessions, never rewrites old ones). Source: /v2/aggs/grouped/locale/us/market/stocks/<D>
                         adjusted=false. Fields o h l c v transactions. Sample: --per-year dates per year (seeded) plus
                         the last --recent sessions.

Writes one row per run to data/registry/revision_rates.tsv and the per-day detail plus up to 50 example diffs to
data/registry/_revision/<name>/<YYYYmmddTHHMMZ>.json. Prints REVISION_RATE name= days= rows= changed= rate=.
Usage: set -a; . ./.env; set +a; revision_rate.py stock_day_aggs_unadj [--per-year 2] [--recent 20] [--seed 1121]
"""
import argparse, json, os, random, sys, time
import httpx
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

REPO = '/mnt/nas/data/code/forks/mcp_polygon'
OUT_TSV = os.path.join(REPO, 'data/registry/revision_rates.tsv')
OUT_DIR = os.path.join(REPO, 'data/registry/_revision')
FIELDS = ('o', 'h', 'l', 'c', 'v', 'transactions')
RTOL = 1e-9   # float equality up to representation; any real restatement is far larger


def get(c, url, params):
    for a in range(6):
        r = c.get(url, params=params)
        if r.status_code == 429:
            time.sleep(3 + 3 * a); continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError('rate limited: ' + url)


def stock_day_aggs_unadj(a):
    path = os.path.join(REPO, 'data/refdata/stock_day_aggs_unadj.parquet')
    dates = sorted(pq.read_table(path, columns=['date'], read_dictionary=['date']).column('date').unique().to_pylist())
    rng = random.Random(a.seed)
    by_year = {}
    for d in dates[:-a.recent]:
        by_year.setdefault(d[:4], []).append(d)
    sample = sorted({d for ys in by_year.values() for d in rng.sample(ys, min(a.per_year, len(ys)))} | set(dates[-a.recent:]))
    ours = pq.read_table(path, columns=['date', 'ticker', *FIELDS], filters=[('date', 'in', sample)]).to_pandas()
    key = os.environ.get('MASSIVE_API_KEY') or os.environ.get('POLYGON_API_KEY')
    if not key:
        sys.exit('no MASSIVE_API_KEY/POLYGON_API_KEY in env')
    per_day, examples = [], []
    tot = chg = chg_px = only_ours = only_src = 0
    with httpx.Client(timeout=180, headers={'Authorization': f'Bearer {key}'}) as c:
        for d in sample:
            j = get(c, f'https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{d}', {'adjusted': 'false'})
            s = pd.DataFrame(j.get('results') or [])
            o = ours[ours.date == d].drop_duplicates('ticker', keep='last').set_index('ticker')
            if s.empty:
                per_day.append({'date': d, 'ours': len(o), 'src': 0, 'both': 0, 'changed': 0}); only_ours += len(o); continue
            s = s.rename(columns={'T': 'ticker', 'n': 'transactions'}).drop_duplicates('ticker', keep='last').set_index('ticker')
            both = o.index.intersection(s.index)
            oo, ss = o.loc[both, list(FIELDS)].astype('float64'), s.reindex(both)[list(FIELDS)].astype('float64')
            diff = ~np.isclose(oo.values, ss.values, rtol=RTOL, atol=0, equal_nan=True)
            row_chg = diff.any(axis=1)
            px_chg = diff[:, :4].any(axis=1)   # o h l c
            fld = {f: int(diff[:, i].sum()) for i, f in enumerate(FIELDS)}
            per_day.append({'date': d, 'ours': len(o), 'src': len(s), 'both': len(both), 'changed': int(row_chg.sum()), 'changed_price': int(px_chg.sum()),
                            'only_ours': len(o.index.difference(s.index)), 'only_src': len(s.index.difference(o.index)),
                            'by_field': fld})
            tot += len(both); chg += int(row_chg.sum()); chg_px += int(px_chg.sum())
            only_ours += len(o.index.difference(s.index)); only_src += len(s.index.difference(o.index))
            for t in list(both[row_chg])[:max(0, 50 - len(examples))]:
                examples.append({'date': d, 'ticker': t, 'ours': oo.loc[t].to_dict(), 'src_now': ss.loc[t].to_dict()})
    return {'sample_days': len(sample), 'rows_compared': tot, 'rows_changed': chg, 'rows_changed_price': chg_px, 'rows_only_ours': only_ours,
            'rows_only_src': only_src, 'per_day': per_day, 'examples': examples,
            'method': 'ours (append-only, stored at first download) vs /v2/aggs/grouped adjusted=false today; '
                      f'fields {",".join(FIELDS)}; rtol {RTOL}; {a.per_year}/year seeded {a.seed} + last {a.recent} sessions'}


METHODS = {'stock_day_aggs_unadj': stock_day_aggs_unadj}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('name', choices=sorted(METHODS))
    p.add_argument('--per-year', type=int, default=2)
    p.add_argument('--recent', type=int, default=20)
    p.add_argument('--seed', type=int, default=1121)
    a = p.parse_args()
    now = time.strftime('%Y%m%dT%H%MZ', time.gmtime())
    r = METHODS[a.name](a)
    rate = r['rows_changed'] / r['rows_compared'] if r['rows_compared'] else float('nan')
    rate_px = r['rows_changed_price'] / r['rows_compared'] if r['rows_compared'] else float('nan')
    os.makedirs(os.path.join(OUT_DIR, a.name), exist_ok=True)
    detail = os.path.join(OUT_DIR, a.name, now + '.json')
    with open(detail, 'w') as f:
        json.dump({'name': a.name, 'measured_utc': now, 'rate': rate, 'rate_price': rate_px, **r}, f, indent=1, default=str)
    new = not os.path.exists(OUT_TSV)
    with open(OUT_TSV, 'a') as f:
        if new:
            f.write('name\tmeasured_utc\tsample_days\trows_compared\trows_changed\trate\trate_price\trows_only_ours\trows_only_src\tmethod\tdetail\tsigned_by\n')
        f.write(f"{a.name}\t{now}\t{r['sample_days']}\t{r['rows_compared']}\t{r['rows_changed']}\t{rate:.6g}\t{rate_px:.6g}\t"
                f"{r['rows_only_ours']}\t{r['rows_only_src']}\t{r['method']}\t{os.path.relpath(detail, REPO)}\t\n")
    print(f"REVISION_RATE name={a.name} days={r['sample_days']} rows={r['rows_compared']} changed={r['rows_changed']} "
          f"rate={rate:.6g} rate_price={rate_px:.6g} only_ours={r['rows_only_ours']} only_src={r['rows_only_src']} detail={detail}")


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""ticker_details_snapshot refetch: replace named rows of the frozen refdata/ticker_details_snapshot.parquet with Massive's answer
from /v3/reference/tickers/<T>?date=<that row's fetched_at>. Only the snapshot's own columns are taken from the vendor answer; the
row keeps its fetched_at (the as-of date the snapshot asked for), so every other row and the file's schema are unchanged.
Why: the 2026-10-05 snapshot stored preferred/structured-note tickers uppercased (TpC -> TPC, BCpC -> BCPC), and for TPC and BCPC that
uppercased row replaced the listed common stock (Tutor Perini cik 77543, Balchem cik 9326) (quantum-data 881e9819, 12-22).
A ticker whose refetch 404s is left as it is and reported. Writes OUT (default: alongside SRC as .refetch.parquet); installing it is a
separate step. Usage: ticker_details_snapshot_refetch.py SRC OUT TICKER [TICKER ...]"""
import json, re, sys, time, urllib.request, urllib.error
import pyarrow as pa, pyarrow.parquet as pq, pandas as pd
src, out, tickers = sys.argv[1], sys.argv[2], sys.argv[3:]
env = open('/mnt/nas/data/code/forks/mcp_polygon/.env').read()
K = (re.search(r'^MASSIVE_API_KEY=(.*)$', env, re.M) or re.search(r'^POLYGON_API_KEY=(.*)$', env, re.M)).group(1).strip().strip('"\'')
t = pq.read_table(src); d = t.to_pandas()
cols = [c for c in d.columns if c not in ('ticker', 'fetched_at')]

def get(tk, day):
    u = f'https://api.massive.com/v3/reference/tickers/{tk}?date={day}&apiKey={K}'
    for i in range(4):
        try: return json.load(urllib.request.urlopen(u, timeout=30)).get('results') or {}
        except urllib.error.HTTPError as e:
            if e.code == 404: return None
            time.sleep(2 * (i + 1))
        except Exception: time.sleep(2 * (i + 1))
    raise SystemExit(f'{tk}: fetch failed')

for tk in tickers:
    ix = d.index[d.ticker == tk]
    if len(ix) != 1: raise SystemExit(f'{tk}: {len(ix)} rows in {src}')
    i = ix[0]; r = get(tk, d.at[i, 'fetched_at'])
    if r is None: print(tk, 'not_found at', d.at[i, 'fetched_at'], '-> kept'); continue
    before = {c: d.at[i, c] for c in ('type', 'cik', 'sic_code')}
    for c in cols:
        if t.schema.field(c).type != pa.null(): d.at[i, c] = r.get(c)
    print(tk, before, '->', {c: d.at[i, c] for c in ('type', 'cik', 'sic_code')})
pq.write_table(pa.Table.from_pandas(d, schema=t.schema, preserve_index=False), out)
print('wrote', out, len(d), 'rows')

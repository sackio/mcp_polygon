#!/usr/bin/env python3
"""crypto_day_capture: first print of the vendor's crypto day aggs with receipt time (massive, quantum-navigator 11-27 20:14; confirms the
reviewer's provisional crypto day stamp D+1 00:00 UTC + 120 s once 5 overlap days exist; quantum-data diffs).
Every run: GET /v2/aggs/grouped/locale/global/market/crypto/<D> through rest_proxy :24402 for D = the last 2 UTC dates, and append each
pair's bar when it is new or differs from the latest captured row for that pair (o,h,l,c,v,vw,n), stamped recv_ns = receipt time.
out /mnt/overflow/massive/crypto_day_capture_v1/<D>.parquet: T, t (ms, vendor), o, h, l, c, v, vw, n, recv_ns. Never rewrites an earlier row.
Scheduled 19:02/19:05/19:15/19:45/21:00 America/New_York (= 00:02.. UTC in EST; one hour later in EDT, still after the UTC close)."""
import os, json, time, datetime as dt, urllib.request
import pyarrow as pa, pyarrow.parquet as pq

OUT = '/mnt/overflow/massive/crypto_day_capture_v1'
PROXY = os.environ.get('MASSIVE_PROXY', 'http://192.168.1.168:24402')
F = ('o', 'h', 'l', 'c', 'v', 'vw', 'n')


def run(d):
    url = f'{PROXY}/v2/aggs/grouped/locale/global/market/crypto/{d}?adjusted=true'
    with urllib.request.urlopen(url, timeout=60) as r:
        body = json.load(r)
    rn = time.time_ns()
    res = body.get('results') or []
    fp = f'{OUT}/{d}.parquet'
    old = pq.read_table(fp).to_pylist() if os.path.exists(fp) else []
    last = {}
    for x in old:
        last[x['T']] = tuple(x.get(k) for k in F)
    new = [{'T': x['T'], 't': x.get('t'), **{k: x.get(k) for k in F}, 'recv_ns': rn} for x in res
           if x.get('T') and last.get(x['T']) != tuple(x.get(k) for k in F)]
    if new:
        rows = old + new
        t = pa.table({'T': [x['T'] for x in rows], 't': pa.array([x['t'] for x in rows], pa.int64()),
                      **{k: pa.array([None if x[k] is None else float(x[k]) for x in rows], pa.float64()) for k in F if k != 'n'},
                      'n': pa.array([x['n'] for x in rows], pa.int64()), 'recv_ns': pa.array([x['recv_ns'] for x in rows], pa.int64())})
        os.makedirs(OUT, exist_ok=True)
        pq.write_table(t, fp + '.tmp'); os.replace(fp + '.tmp', fp)
    print(f'{d} status={body.get("status")} results={len(res)} appended={len(new)} total={len(old) + len(new)}', flush=True)


if __name__ == '__main__':
    today = dt.datetime.now(dt.timezone.utc).date()
    for k in (1, 2):
        run(today - dt.timedelta(days=k))

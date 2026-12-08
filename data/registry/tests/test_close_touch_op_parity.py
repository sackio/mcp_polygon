"""Parity: staged int64 stock_close_touch shards vs the library op (quantum-feed@b0dd454c6 qf_bindings.close_crosses +
auction_touch_quote), per ticker-day, to the nanosecond on cross_ts_ns and exactly on (mid, spread_bps). massive/p0lg + p0lf, plan:P20.
Usage: test_close_touch_op_parity.py DATE [DATE ...]. Env: CT_STAGE (staged shards dir), QFB_DIR (dir holding qf_bindings.*.so).
Trades: both close windows (13:00 and 16:00 ET, (C-60s, C+120s]) in ts order; quotes: the builder's own window, (min cross - 60s, C+300s].
Exit 0 PASS (0 mismatched rows on every date), 1 FAIL, 2 NO-DATA."""
import os, sys
sys.path.insert(0, os.environ.get('QFB_DIR', '/mnt/nas/data/quantum/ci/receipts/quantum-feed/b0dd454c63238edca04cb675fb3513d4c43e34b0'))
import numpy as np, pandas as pd, pyarrow as pa, qf_bindings as qb
sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/data/registry/builders')
import stock_close_touch as ct
ST = os.environ.get('CT_STAGE', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_stage/close_touch_int64/_shards_close_touch/')
S = ct.S; bad_total = 0; rows_total = 0
print('qf_bindings', qb.__file__, flush=True)
for d in sys.argv[1:]:
    st = pd.read_parquet(ST + d + '.parquet')
    C16 = pd.Timestamp(d + ' 16:00:00', tz='America/New_York').value; C13 = pd.Timestamp(d + ' 13:00:00', tz='America/New_York').value
    ft = ct.tfile(d); cols = ['ticker', 'conditions', 'size', 'sip_timestamp']
    t = pd.concat([ct.rows(ft, cols, C13 - 60 * S, C13 + 120 * S), ct.rows(ft, cols, C16 - 60 * S, C16 + 120 * S)]).sort_values('sip_timestamp', kind='stable')
    tk = [x if isinstance(x, str) else None for x in t.ticker]; cd = [x if isinstance(x, str) else None for x in t.conditions]
    C, m = qb.close_crosses(tk, t.sip_timestamp.astype('int64').tolist(), t['size'].astype('float64').tolist(), cd, C16, C13)
    cross = {k: v for k, v in m.items()}
    lo = min([v[0] for v in cross.values() if v[1]] or [C])
    q = ct.rows(ct.B + f'quotes_v1/{d[:4]}/{d[5:7]}/{d[8:]}.parquet', ct.QC, min(lo, C) - ct.PRE * S, C + 300 * S)
    q = q[q.ticker.notna()].sort_values('sip_timestamp', kind='stable')
    g = {k: v for k, v in q.groupby('ticker')}
    bad = []
    for r in st.itertuples(index=False):
        cx, fp = cross.get(r.ticker, (C, False))
        e = []
        if int(r.cross_ts_ns) != cx: e.append(f'cross_ts {r.cross_ts_ns} vs {cx}')
        if (r.cross_src == 'print') != fp: e.append(f'src {r.cross_src} vs from_print={fp}')
        x = g.get(r.ticker); tq = None
        if x is not None:
            tq = qb.auction_touch_quote(x.sip_timestamp.astype('int64').tolist(), x.bid_price.astype('float64').tolist(), x.ask_price.astype('float64').tolist(), cx)
        if tq is None:
            if pd.notna(r.mid): e.append(f'quote: staged mid {r.mid}, op None')
        elif pd.isna(r.mid) or r.mid != tq[0] or r.spread_bps != tq[1]:
            e.append(f'quote: staged ({r.mid},{r.spread_bps}) vs op {tq}')
        if e: bad.append((r.ticker, '; '.join(e)))
    # row set (quantum-navigator 12-08 DISPUTE): every ticker with a trade in the close window must be a staged row; a staged row with no
    # trade in the window must be cross_src fixed. The staged universe is aggs-unadj tickers | quoted tickers, so staged > traded is expected.
    traded = set(cross); staged = set(st.ticker)
    for k in sorted(traded - staged): bad.append((k, 'missing: op has trades in window, no staged row'))
    xs = st[~st.ticker.isin(traded) & (st.cross_src != 'fixed')]
    for k in xs.ticker: bad.append((k, 'extra: staged print cross, op has no trade in window'))
    print(d, 'tickers staged', len(staged), 'op_traded', len(traded), 'op_print', sum(v[1] for v in cross.values()), 'traded_missing_from_staged', len(traded - staged), 'staged_without_trades', len(staged - traded), flush=True)
    n_print = int((st.cross_src == 'print').sum())
    print(d, 'close_ns', C, 'half_day', C == C13, 'rows', len(st), 'print', n_print, 'quoted', int(st.mid.notna().sum()), 'mismatched', len(bad), flush=True)
    for b in bad[:20]: print('  MISMATCH', *b)
    bad_total += len(bad); rows_total += len(st)
if rows_total == 0: print('VERDICT NO-DATA'); sys.exit(2)
print('VERDICT', 'PASS' if bad_total == 0 else 'FAIL', 'rows', rows_total, 'mismatched', bad_total); sys.exit(0 if bad_total == 0 else 1)

"""Gate (quantum-navigator 12-08, closecross4): on every cross_src='print' row of stock_close_touch_v1, cross_ts_ns must EQUAL, to the
nanosecond, the sip_timestamp of a raw condition-8 trade of that ticker that day in the ts-sorted trades_v1 file (read as int64, never
through float). Usage: test_close_touch_cross.py [--file OUT] DATE... ; exit 1 on any mismatch. RED on the pre-fix builder's output."""
import sys, os, numpy as np, pandas as pd, pyarrow.parquet as pq
B = os.environ.get('CT_B', '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/')
a = sys.argv[1:]; f = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_close_touch_v1.parquet'
if a[:1] == ['--file']: f = a[1]; a = a[2:]
bad = 0
for d in a:
    o = pq.read_table(f, columns=['date', 'ticker', 'cross_ts_ns', 'cross_src'], filters=[('date', '=', pd.Timestamp(d))]).to_pandas()
    o = o[o.cross_src == 'print']
    lo, hi = int(o.cross_ts_ns.min()) - 1, int(o.cross_ts_ns.max()) + 1
    pf = pq.ParquetFile(f'{B}trades_v1/{d[:4]}/{d[5:7]}/{d[8:]}.parquet'); ci = pf.schema_arrow.get_field_index('sip_timestamp')
    rgs = [i for i in range(pf.metadata.num_row_groups) if (lambda s: s is None or not s.has_min_max or (s.max >= lo and s.min <= hi))(pf.metadata.row_group(i).column(ci).statistics)]
    t = pf.read_row_groups(rgs, columns=['ticker', 'conditions', 'sip_timestamp']).to_pandas()
    t = t[(t.sip_timestamp >= lo) & (t.sip_timestamp <= hi) & t.conditions.fillna('').str.contains(r'(?:^|,)8(?:,|$)')]
    raw = set(zip(t.ticker, t.sip_timestamp.astype('int64')))
    miss = [(k, v) for k, v in zip(o.ticker, o.cross_ts_ns.astype('int64')) if (k, v) not in raw]
    bad += len(miss)
    print(d, 'print rows', len(o), 'cross_ts_ns not equal to a raw condition-8 sip ts:', len(miss), miss[:3], flush=True)
print('PASS' if bad == 0 else f'FAIL {bad}'); sys.exit(1 if bad else 0)

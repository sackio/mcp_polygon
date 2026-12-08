"""Gate (quantum-navigator 12-08, closecross4): on every cross_src='print' row of stock_close_touch_v1, cross_ts_ns must EQUAL, to the
nanosecond, the sip_timestamp of a raw condition-8 trade of that ticker that day in the ts-sorted trades_v1 file (read as int64, never
through float). Usage: test_close_touch_cross.py [--file OUT] (DATE... | --year YYYY); exit 1 on any mismatch, 2 (NO-DATA) when no print rows. RED on the pre-fix builder's output."""
import sys, os, numpy as np, pandas as pd, pyarrow.parquet as pq
B = os.environ.get('CT_B', '/mnt/nas/data/quantum/replay/ts-sorted/us_stocks_sip/')
a = sys.argv[1:]; f = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/stock_close_touch_v1.parquet'
if a[:1] == ['--file']: f = a[1]; a = a[2:]
if a[:1] == ['--year']:   # every date of that year present in the file (the full-history gate runs one year per pod)
    y = int(a[1]); dd = pq.read_table(f, columns=['date'], filters=[('date', '>=', pd.Timestamp(f'{y}-01-01')), ('date', '<', pd.Timestamp(f'{y + 1}-01-01'))]).column('date')
    a = sorted({str(x)[:10] for x in dd.to_pylist()})
bad = 0; rows_tot = 0
for d in a:
    o = pq.read_table(f, columns=['date', 'ticker', 'cross_ts_ns', 'cross_src'], filters=[('date', '=', pd.Timestamp(d))]).to_pandas()
    o = o[o.cross_src == 'print']; rows_tot += len(o)
    if o.empty: print(d, 'print rows 0', flush=True); continue
    lo, hi = int(o.cross_ts_ns.min()) - 1, int(o.cross_ts_ns.max()) + 1
    tf = f'{B}trades_v1/{d[:4]}/{d[5:7]}/{d[8:]}.parquet' if d >= '2017-01-03' else os.environ.get('CT_RAW', '/mnt/store/zpolygon/us_stocks_sip/trades_v1/') + f'{d[:4]}/{d[5:7]}/{d}.parquet'   # raw flat files before ts-sorted
    pf = pq.ParquetFile(tf); ci = pf.schema_arrow.get_field_index('sip_timestamp')
    rgs = [i for i in range(pf.metadata.num_row_groups) if (lambda s: s is None or not s.has_min_max or (s.max >= lo and s.min <= hi))(pf.metadata.row_group(i).column(ci).statistics)]
    import pyarrow as pa, pyarrow.compute as pc
    t = pa.concat_tables([x.filter(pc.and_(pc.greater_equal(x['sip_timestamp'], lo), pc.less_equal(x['sip_timestamp'], hi))) for x in (pf.read_row_group(i, columns=['ticker', 'conditions', 'sip_timestamp']) for i in rgs)]).to_pandas()
    t = t[(t.sip_timestamp >= lo) & (t.sip_timestamp <= hi) & t.conditions.fillna('').str.contains(r'(?:^|,)8(?:,|$)')]
    raw = set(zip(t.ticker, t.sip_timestamp.astype('int64')))
    miss = [(k, v) for k, v in zip(o.ticker, o.cross_ts_ns.astype('int64')) if (k, v) not in raw]
    bad += len(miss)
    print(d, 'print rows', len(o), 'cross_ts_ns not equal to a raw condition-8 sip ts:', len(miss), miss[:3], flush=True)
print(f'SUMMARY file={f} dates={len(a)} print_rows={rows_tot} mismatched={bad}'); v = 'FAIL' if bad else 'NO-DATA' if rows_tot == 0 else 'PASS'   # navigator 12-08: a pass over 0 print rows is vacuous (2015-16: no trades_v1, fixed cross only)
print(v if v != 'FAIL' else f'FAIL {bad}'); sys.exit(1 if bad else 2 if v == 'NO-DATA' else 0)

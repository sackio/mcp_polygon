#!/usr/bin/env python3
"""options_oi_landed_backfill: one-off. Adds landed_at + available_at to options_oi_snapshot files written before 9625445 (11-10..12-10).
landed_at = the file's mtime (when it landed; the file was written once by the 08:00 ET CronJob), available_at = max(captured_at, landed_at + 60 s),
the same rule options_oi_snapshot.py applies at write (quantum-reviewer 62b54a5). Values and row order are unchanged; the mtime is restored after
the rewrite so a re-run computes the same landed_at. Skips a file that already has landed_at. Paths given explicitly (NAS listings can be stale).
Usage: options_oi_landed_backfill.py <file.parquet> ...   plan:P20"""
import os, sys, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
for f in sys.argv[1:]:
    st = os.stat(f)
    if 'landed_at' in pq.read_schema(f).names: print('skip', f, 'has landed_at'); continue
    t = pq.read_table(f); o = t.to_pandas()
    landed = pd.Timestamp(st.st_mtime_ns, unit='ns', tz='UTC').floor('us')
    o['landed_at'] = landed
    o['available_at'] = o['captured_at'].where(o['captured_at'] > landed + pd.Timedelta(seconds=60), landed + pd.Timedelta(seconds=60))
    n = pa.Table.from_pandas(o, preserve_index=False)
    n = n.set_column(n.schema.get_field_index('landed_at'), 'landed_at', n['landed_at'].cast(pa.timestamp('us', tz='UTC')))
    n = n.set_column(n.schema.get_field_index('available_at'), 'available_at', n['available_at'].cast(pa.timestamp('ns', tz='UTC')))
    assert n.num_rows == t.num_rows and n.select(t.schema.names).equals(t), f
    pq.write_table(n, f + '.part'); os.replace(f + '.part', f); os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))
    print(f, n.num_rows, 'landed_at', landed, 'avail min/max', o.available_at.min(), o.available_at.max(), flush=True)

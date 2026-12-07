#!/usr/bin/env python3
"""mind_events_backfill_archive: fill mind_events_v1 (mind_relay JetStream MIND_EVENTS dump, builders/mind_events_dump.py) for the
days before its own capture began (2026-12-02) from /mnt/nas/data/mind-relay-archive/<day>/<seqA>-<seqB>.jsonl.gz, the earlier
archive of the SAME stream (same seq space; thread-quantum-navigator-9 35db1b06, plan:P20). Record -> row: seq -> stream_seq,
published_at (JetStream publish time) -> first_seen_ns, data_b64 -> payload (exact bytes), subject. Rows grouped by UTC day of
first_seen_ns; a day file that already exists is merged by stream_seq (existing rows win) and gets .meta.json; days are marked
.done only when complete. approx-mind/ (mind's rebuild before 11-10 20:16 ET) is NOT a capture and is skipped.
Usage: mind_events_backfill_archive.py ARCHIVE_ROOT OUT_DIR   (last line 'backfill')."""
import sys, os, glob, gzip, json, base64, hashlib, pandas as pd, pyarrow as pa, pyarrow.parquet as pq
A, O = sys.argv[1], sys.argv[2]
days = sorted(d for d in os.listdir(A) if d[:2] == '20' and d < '2026-12-03')
sch = pa.schema([('subject', pa.string()), ('payload', pa.binary()), ('first_seen_ns', pa.int64()), ('stream_seq', pa.int64())])
T = os.environ.get('SCRATCH', '/tmp/bf'); os.makedirs(T, exist_ok=True)
for d in days:   # pass 1: one archive folder at a time -> one part, written in 50k-row batches (bounded memory)
    out_p = os.path.join(T, d + '.parquet')
    if os.path.exists(out_p): continue
    w = None; rs = []
    def flush():
        global w, rs
        if not rs: return
        tb = pa.Table.from_pylist([dict(zip(sch.names, x)) for x in rs], schema=sch)
        if w is None: w = pq.ParquetWriter(out_p + '.part', sch)
        w.write_table(tb); rs = []
    for f in sorted(glob.glob(os.path.join(A, d, '*.jsonl.gz'))):
        with gzip.open(f, 'rt') as fh:
            for line in fh:
                r = json.loads(line)
                rs.append((r['subject'], base64.b64decode(r['data_b64']), pd.Timestamp(r['published_at']).value, int(r['seq'])))
                if len(rs) >= 50000: flush()
    flush()
    if w is not None: w.close(); os.replace(out_p + '.part', out_p)
    print('part', d, flush=True)
import pyarrow.compute as pc
parts = sorted(glob.glob(os.path.join(T, '*.parquet')))
utc_days = set()
for f in parts:
    ns = pq.read_table(f, columns=['first_seen_ns']).column(0)
    utc_days |= {pd.Timestamp(x, tz='UTC').strftime('%Y-%m-%d') for x in (pc.min(ns).as_py(), pc.max(ns).as_py())}
first_day = min(utc_days)
rows = {}
tot = 0
for day in sorted(pd.date_range(first_day, '2026-12-01').strftime('%Y-%m-%d')):   # pass 2: one UTC day at a time
    lo = pd.Timestamp(day, tz='UTC').value; hi = lo + 86_400_000_000_000
    near = [f for f in parts if abs((pd.Timestamp(os.path.basename(f)[:10]) - pd.Timestamp(day)).days) <= 1]
    if os.path.exists(os.path.join(O, f'date={day}.parquet.done')): continue   # finished on an earlier run
    t = pa.concat_tables([pq.read_table(f, filters=[('first_seen_ns', '>=', lo), ('first_seen_ns', '<', hi)]) for f in near]) if near else None
    if t is None or t.num_rows == 0: continue
    out = os.path.join(O, f'date={day}.parquet')
    if os.path.exists(out):
        old = pq.read_table(out).cast(sch); seen = set(old.column('stream_seq').to_pylist())
        t = pa.concat_tables([old, t.filter(pa.array([s not in seen for s in t.column('stream_seq').to_pylist()]))])
    t = t.sort_by('stream_seq'); pq.write_table(t, out + '.part'); os.replace(out + '.part', out)
    seq = t.column('stream_seq').to_pylist(); ns = t.column('first_seen_ns').to_pylist()
    json.dump({'rows': t.num_rows, 'sha256': hashlib.sha256(open(out, 'rb').read()).hexdigest(), 'seq_min': min(seq), 'seq_max': max(seq),
               'ns_min': min(ns), 'ns_max': max(ns), 'source': 'mind-relay-archive backfill', 'partial': day == first_day}, open(out + '.meta.json', 'w'))
    if day != first_day: open(out + '.done', 'w').write('backfill from mind-relay-archive\n')
    tot += t.num_rows; print(day, t.num_rows, flush=True)
print('backfill rows', tot)

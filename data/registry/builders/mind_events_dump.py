#!/usr/bin/env python3
"""mind_events_v1: per-UTC-day parquet dump of the mind_relay JetStream streams on server5 :4223
(massive/p73, for thread-quantum-engine-9 G1 replay of mind.events.> + mind.relay.heartbeat).

  OUT/date=YYYY-MM-DD.parquet            MIND_EVENTS   (subjects mind.events.>)
  OUT/heartbeat/date=YYYY-MM-DD.parquet  MIND_HEARTBEAT (mind.relay.heartbeat, captured since 2026-12-06 ~15:00Z)
  columns: subject (str), payload (exact bytes), first_seen_ns (int64, JetStream publish ts UTC), stream_seq (int64)
  rows in stream_seq order. Day = UTC day of first_seen_ns.
  <file>.meta.json: rows, sha256, first/last seq + ns, stream floor at dump time, partial (true when the stream floor
  is inside the day: those rows aged out before the dump).  <file>.done only for a COMPLETE day (not partial, day closed).

Idempotent: a day with .done is skipped; a partial day is rewritten only if still partial and the rewrite adds nothing
lost (never shrinks a written day). Usage: mind_events_dump.py [--out DIR] [--days N]  (N = how many closed days back)."""
import argparse, asyncio, datetime as dt, hashlib, json, os, sys
sys.path.insert(0, '/mnt/nas/data/code/forks/mcp_polygon/.cache/pylib/nats-py-2.14.0')
import nats, nats.js.errors
from nats.js.api import ConsumerConfig, DeliverPolicy, AckPolicy
import pyarrow as pa, pyarrow.parquet as pq

URL = os.environ.get('MIND_RELAY_NATS', 'nats://192.168.1.42:4223')
STREAMS = [('MIND_EVENTS', ''), ('MIND_HEARTBEAT', 'heartbeat')]
SCHEMA = pa.schema([('subject', pa.string()), ('payload', pa.binary()), ('first_seen_ns', pa.int64()), ('stream_seq', pa.int64())])


def ns(t):
    return int(t.timestamp()) * 10**9 + t.microsecond * 1000


async def dump_day(js, stream, day, tmp):
    """Stream day's messages into parquet file tmp in 50k-row groups (bounded memory: a whole day in lists peaked 4.8 GB).
    Returns (rows, first_seq, last_seq, first_ns, last_ns)."""
    t0 = dt.datetime.combine(day, dt.time(), dt.timezone.utc); t1 = t0 + dt.timedelta(days=1)
    lo, hi = ns(t0), ns(t1)
    info = await js.stream_info(stream); first, last = info.state.first_seq, info.state.last_seq
    # first seq with publish time >= lo, by bisection over direct gets (nats-py 2.14 cannot parse a by_start_time echo w/o fraction)
    a, b = first, last + 1
    while a < b:
        m = (a + b) // 2
        try:
            t = ns((await js.get_msg(stream, seq=m)).time)
        except Exception:
            a = m + 1; continue   # deleted/aged seq: move right
        if t < lo: a = m + 1
        else: b = m
    if a > last:
        return 0, None, None, None, None
    sub = await js.pull_subscribe('', durable=None, stream=stream,
                                  config=ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=a,
                                                        ack_policy=AckPolicy.NONE, inactive_threshold=120.0))
    w = None; n = 0; fs = ls = fn = ln = None
    subj, pay, ts, seq = [], [], [], []
    def flush():
        nonlocal w
        if not seq: return
        if w is None: w = pq.ParquetWriter(tmp, SCHEMA, compression='zstd')
        w.write_table(pa.table({'subject': subj, 'payload': pay, 'first_seen_ns': ts, 'stream_seq': seq}, schema=SCHEMA))
        subj.clear(); pay.clear(); ts.clear(); seq.clear()
    done = False
    while not done:
        try:
            msgs = await sub.fetch(2000, timeout=10)
        except nats.errors.TimeoutError:
            break
        for m in msgs:
            md = m.metadata; t = int(m.reply.split('.')[-2])   # exact publish ns from the $JS.ACK reply subject (metadata.timestamp is us)
            if t >= hi:
                done = True; break
            if t >= lo:
                q = md.sequence.stream
                subj.append(m.subject); pay.append(bytes(m.data)); ts.append(t); seq.append(q)
                n += 1; ls, ln = q, t
                if fs is None: fs, fn = q, t
            if md.sequence.stream >= last:
                done = True
        if len(seq) >= 50000: flush()
    flush()
    if w is not None: w.close()
    await sub.unsubscribe()
    return n, fs, ls, fn, ln


async def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--out', default='/mnt/overflow/massive/mind_events_v1'); ap.add_argument('--days', type=int, default=9)
    a = ap.parse_args()
    nc = await nats.connect(URL, max_reconnect_attempts=3); js = nc.jetstream()
    today = dt.datetime.now(dt.timezone.utc).date()
    for stream, sub in STREAMS:
        d_out = os.path.join(a.out, sub) if sub else a.out; os.makedirs(d_out, exist_ok=True)
        try:
            st = (await js.stream_info(stream)).state
        except Exception as e:
            print(f'{stream}: stream_info failed: {e}', flush=True); continue
        # floor = publish time of the oldest retained message; it can age out between stream_info and get_msg (12-19 20:11 failure), so re-read
        first = None
        for _ in range(5):
            try:
                first = await js.get_msg(stream, seq=st.first_seq); break
            except nats.js.errors.NotFoundError:
                st = (await js.stream_info(stream)).state
        if first is None:
            print(f'{stream}: oldest message kept ageing out; skipped this run', flush=True); continue
        floor_ns = ns(first.time)
        for k in range(a.days, 0, -1):
            day = today - dt.timedelta(days=k)
            f = os.path.join(d_out, f'date={day}.parquet')
            if os.path.exists(f + '.done'):
                continue
            day_lo = ns(dt.datetime.combine(day, dt.time(), dt.timezone.utc))
            if floor_ns is not None and floor_ns >= day_lo + 86400 * 10**9:
                continue   # wholly aged out
            tmp = f + '.tmp'
            n, fs, ls, fn, ln = await dump_day(js, stream, day, tmp)
            partial = floor_ns is not None and floor_ns > day_lo
            if not n:
                print(f'{stream} {day}: 0 rows (partial={partial})', flush=True); continue
            if os.path.exists(f + '.meta.json') and json.load(open(f + '.meta.json'))['rows'] > n:
                os.remove(tmp); print(f'{stream} {day}: existing file has more rows; kept', flush=True); continue
            hh = hashlib.sha256()
            with open(tmp, 'rb') as fh:
                for blk in iter(lambda: fh.read(1 << 20), b''): hh.update(blk)
            h = hh.hexdigest(); os.replace(tmp, f)
            meta = {'stream': stream, 'day_utc': str(day), 'rows': n, 'sha256': h, 'first_seq': fs, 'last_seq': ls,
                    'first_ns': fn, 'last_ns': ln, 'stream_floor_ns': floor_ns, 'partial': partial,
                    'dumped_at': dt.datetime.now(dt.timezone.utc).isoformat()}
            json.dump(meta, open(f + '.meta.json', 'w'), indent=1)
            if not partial:
                open(f + '.done', 'w').write(h + '\n')
            print(f'{stream} {day}: {n:,} rows seq {fs}..{ls} partial={partial}', flush=True)
    await nc.close()

asyncio.run(main())
